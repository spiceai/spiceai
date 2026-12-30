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

//! Model-based mutation tests for Cayenne.
//!
//! These tests complement the existing targeted regression coverage with bounded,
//! exhaustive state-machine checks over compact operation domains. They validate
//! that small but adversarial histories of inserts/upserts/deletes always match a
//! simple in-memory model both:
//!
//! 1. immediately after each operation, and
//! 2. after reopening the table provider from catalog metadata.
//!
//! This gives strong coverage for protected-snapshot ordering, deletion cache
//! reloads, insert-record persistence, and mixed single-row / batch mutation
//! histories.
//!
//! The live in-memory read is checked after every step (cheap); the reopen
//! (from catalog metadata) durability check runs once per sequence, after the
//! final step, rather than after every step — reopening is the expensive part
//! of this harness, and a bug that only shows up on reopen after an
//! intermediate step but "heals" itself by the final step would be unusual.
//! This trades a small amount of step-level durability coverage for a
//! substantial reduction in per-sequence reopen cost.

#![allow(clippy::expect_used)]

use crate::common;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use cayenne::{CayenneTableProvider, MetadataCatalog, metadata::CreateTableOptions};
use common::TestFixture;
use datafusion::datasource::TableProvider;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::{Expr, col, lit};
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

type Int64Model = BTreeMap<i64, i64>;
type CompositeKey = (String, i64);
type CompositeModel = BTreeMap<CompositeKey, i64>;

#[derive(Clone, Debug)]
enum Int64MutationOp {
    Upsert { key: i64, value: i64 },
    Delete { key: i64 },
    DeleteAll,
}

#[derive(Clone, Debug)]
enum Int64BatchMutationOp {
    BatchUpsert { value_1: i64, value_2: i64 },
    Delete { key: i64 },
    DeleteAll,
}

#[derive(Clone, Debug)]
enum CompositeMutationOp {
    Upsert {
        region: &'static str,
        id: i64,
        value: i64,
    },
    Delete {
        region: &'static str,
        id: i64,
    },
    DeleteAll,
}

fn create_int64_upsert_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn create_composite_upsert_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn setup_int64_upsert_table(
    fixture: &TestFixture,
    table_name: &str,
) -> TestResult<(Arc<CayenneTableProvider>, SessionContext, Arc<Schema>)> {
    let schema = create_int64_upsert_schema();
    let table_options = CreateTableOptions {
        table_name: table_name.to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec!["id".to_string()],
        on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".to_string(),
        ]))),
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig::default(),
    };

    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create(catalog, ctx.runtime_env(), table_options)
            .await?,
    );
    ctx.register_table(table_name, Arc::clone(&table) as Arc<dyn TableProvider>)?;

    Ok((table, ctx, schema))
}

async fn setup_composite_upsert_table(
    fixture: &TestFixture,
    table_name: &str,
) -> TestResult<(Arc<CayenneTableProvider>, SessionContext, Arc<Schema>)> {
    let schema = create_composite_upsert_schema();
    let table_options = CreateTableOptions {
        table_name: table_name.to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec!["region".to_string(), "id".to_string()],
        on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
            "region".to_string(),
            "id".to_string(),
        ]))),
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig::default(),
    };

    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create(catalog, ctx.runtime_env(), table_options)
            .await?,
    );
    ctx.register_table(table_name, Arc::clone(&table) as Arc<dyn TableProvider>)?;

    Ok((table, ctx, schema))
}

async fn insert_batch(table: &Arc<CayenneTableProvider>, batch: RecordBatch) -> TestResult<u64> {
    common::insert_batch(table.as_ref(), batch)
        .await
        .map_err(Into::into)
}

async fn delete_records(table: &Arc<CayenneTableProvider>, filter: Expr) -> TestResult<u64> {
    let ctx = SessionContext::new();
    let plan = table.delete_from(&ctx.state(), vec![filter]).await?;
    let results = datafusion_physical_plan::collect(plan, ctx.task_ctx()).await?;
    Ok(results
        .first()
        .and_then(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
        })
        .and_then(|a| a.values().first())
        .copied()
        .unwrap_or(0))
}

async fn read_int64_rows(ctx: &SessionContext, table_name: &str) -> TestResult<Vec<(i64, i64)>> {
    let df = ctx
        .sql(&format!("SELECT id, value FROM {table_name} ORDER BY id"))
        .await?;
    let results = df.collect().await?;

    let mut rows = Vec::new();
    for batch in &results {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column should be Int64");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value column should be Int64");

        for idx in 0..batch.num_rows() {
            rows.push((ids.value(idx), values.value(idx)));
        }
    }

    Ok(rows)
}

async fn read_composite_rows(
    ctx: &SessionContext,
    table_name: &str,
) -> TestResult<Vec<(String, i64, i64)>> {
    let df = ctx
        .sql(&format!(
            "SELECT region, id, value FROM {table_name} ORDER BY region, id"
        ))
        .await?;
    let results = df.collect().await?;

    let mut rows = Vec::new();
    for batch in &results {
        let regions = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("region column should be Utf8");
        let ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column should be Int64");
        let values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value column should be Int64");

        for idx in 0..batch.num_rows() {
            rows.push((
                regions.value(idx).to_string(),
                ids.value(idx),
                values.value(idx),
            ));
        }
    }

    Ok(rows)
}

async fn reopen_and_read_int64_rows(
    fixture: &TestFixture,
    table_name: &str,
) -> TestResult<Vec<(i64, i64)>> {
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let provider = fixture
        .data_store
        .open(catalog, ctx.runtime_env(), table_name)
        .await?;
    ctx.register_table(table_name, Arc::new(provider) as Arc<dyn TableProvider>)?;
    read_int64_rows(&ctx, table_name).await
}

async fn reopen_and_read_composite_rows(
    fixture: &TestFixture,
    table_name: &str,
) -> TestResult<Vec<(String, i64, i64)>> {
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let provider = fixture
        .data_store
        .open(catalog, ctx.runtime_env(), table_name)
        .await?;
    ctx.register_table(table_name, Arc::new(provider) as Arc<dyn TableProvider>)?;
    read_composite_rows(&ctx, table_name).await
}

fn expected_int64_rows(model: &Int64Model) -> Vec<(i64, i64)> {
    model.iter().map(|(&key, &value)| (key, value)).collect()
}

fn expected_composite_rows(model: &CompositeModel) -> Vec<(String, i64, i64)> {
    model
        .iter()
        .map(|((region, id), value)| (region.clone(), *id, *value))
        .collect()
}

fn enumerate_sequences<T: Clone>(ops: &[T], depth: usize) -> Vec<Vec<T>> {
    if depth == 0 {
        return vec![Vec::new()];
    }

    let shorter = enumerate_sequences(ops, depth - 1);
    #[expect(
        clippy::cast_possible_truncation,
        reason = "depth is always small in tests"
    )]
    let mut sequences = Vec::with_capacity(ops.len().pow(depth as u32));
    for prefix in shorter {
        for op in ops {
            let mut sequence = prefix.clone();
            sequence.push(op.clone());
            sequences.push(sequence);
        }
    }
    sequences
}

fn int64_single_row_ops() -> Vec<Int64MutationOp> {
    vec![
        Int64MutationOp::Upsert { key: 1, value: 10 },
        Int64MutationOp::Upsert { key: 1, value: 20 },
        Int64MutationOp::Upsert { key: 2, value: 10 },
        Int64MutationOp::Upsert { key: 2, value: 20 },
        Int64MutationOp::Delete { key: 1 },
        Int64MutationOp::Delete { key: 2 },
        Int64MutationOp::DeleteAll,
    ]
}

fn int64_batch_ops() -> Vec<Int64BatchMutationOp> {
    vec![
        Int64BatchMutationOp::BatchUpsert {
            value_1: 10,
            value_2: 10,
        },
        Int64BatchMutationOp::BatchUpsert {
            value_1: 10,
            value_2: 20,
        },
        Int64BatchMutationOp::BatchUpsert {
            value_1: 20,
            value_2: 10,
        },
        Int64BatchMutationOp::BatchUpsert {
            value_1: 20,
            value_2: 20,
        },
        Int64BatchMutationOp::Delete { key: 1 },
        Int64BatchMutationOp::Delete { key: 2 },
        Int64BatchMutationOp::DeleteAll,
    ]
}

fn composite_single_row_ops() -> Vec<CompositeMutationOp> {
    vec![
        CompositeMutationOp::Upsert {
            region: "east",
            id: 1,
            value: 10,
        },
        CompositeMutationOp::Upsert {
            region: "east",
            id: 1,
            value: 20,
        },
        CompositeMutationOp::Upsert {
            region: "west",
            id: 1,
            value: 10,
        },
        CompositeMutationOp::Upsert {
            region: "west",
            id: 1,
            value: 20,
        },
        CompositeMutationOp::Delete {
            region: "east",
            id: 1,
        },
        CompositeMutationOp::Delete {
            region: "west",
            id: 1,
        },
        CompositeMutationOp::DeleteAll,
    ]
}

async fn apply_int64_mutation(
    table: &Arc<CayenneTableProvider>,
    schema: &Arc<Schema>,
    op: &Int64MutationOp,
) -> TestResult<()> {
    match op {
        Int64MutationOp::Upsert { key, value } => {
            let batch = RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(Int64Array::from(vec![*key])),
                    Arc::new(Int64Array::from(vec![*value])),
                ],
            )?;
            let _ = insert_batch(table, batch).await?;
        }
        Int64MutationOp::Delete { key } => {
            let _ = delete_records(table, col("id").eq(lit(*key))).await?;
        }
        Int64MutationOp::DeleteAll => {
            let _ = delete_records(table, lit(true)).await?;
        }
    }

    Ok(())
}

async fn apply_int64_batch_mutation(
    table: &Arc<CayenneTableProvider>,
    schema: &Arc<Schema>,
    op: &Int64BatchMutationOp,
) -> TestResult<()> {
    match op {
        Int64BatchMutationOp::BatchUpsert { value_1, value_2 } => {
            let batch = RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(Int64Array::from(vec![1_i64, 2_i64])),
                    Arc::new(Int64Array::from(vec![*value_1, *value_2])),
                ],
            )?;
            let _ = insert_batch(table, batch).await?;
        }
        Int64BatchMutationOp::Delete { key } => {
            let _ = delete_records(table, col("id").eq(lit(*key))).await?;
        }
        Int64BatchMutationOp::DeleteAll => {
            let _ = delete_records(table, lit(true)).await?;
        }
    }

    Ok(())
}

async fn apply_composite_mutation(
    table: &Arc<CayenneTableProvider>,
    schema: &Arc<Schema>,
    op: &CompositeMutationOp,
) -> TestResult<()> {
    match op {
        CompositeMutationOp::Upsert { region, id, value } => {
            let batch = RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(StringArray::from(vec![*region])),
                    Arc::new(Int64Array::from(vec![*id])),
                    Arc::new(Int64Array::from(vec![*value])),
                ],
            )?;
            let _ = insert_batch(table, batch).await?;
        }
        CompositeMutationOp::Delete { region, id } => {
            let _ = delete_records(
                table,
                col("region").eq(lit(*region)).and(col("id").eq(lit(*id))),
            )
            .await?;
        }
        CompositeMutationOp::DeleteAll => {
            let _ = delete_records(table, lit(true)).await?;
        }
    }

    Ok(())
}

fn apply_int64_model(model: &mut Int64Model, op: &Int64MutationOp) {
    match op {
        Int64MutationOp::Upsert { key, value } => {
            model.insert(*key, *value);
        }
        Int64MutationOp::Delete { key } => {
            model.remove(key);
        }
        Int64MutationOp::DeleteAll => {
            model.clear();
        }
    }
}

fn apply_int64_batch_model(model: &mut Int64Model, op: &Int64BatchMutationOp) {
    match op {
        Int64BatchMutationOp::BatchUpsert { value_1, value_2 } => {
            model.insert(1, *value_1);
            model.insert(2, *value_2);
        }
        Int64BatchMutationOp::Delete { key } => {
            model.remove(key);
        }
        Int64BatchMutationOp::DeleteAll => {
            model.clear();
        }
    }
}

fn apply_composite_model(model: &mut CompositeModel, op: &CompositeMutationOp) {
    match op {
        CompositeMutationOp::Upsert { region, id, value } => {
            model.insert(((*region).to_string(), *id), *value);
        }
        CompositeMutationOp::Delete { region, id } => {
            model.remove(&(((*region).to_string()), *id));
        }
        CompositeMutationOp::DeleteAll => {
            model.clear();
        }
    }
}

async fn assert_int64_live_state(
    ctx: &SessionContext,
    table_name: &str,
    expected: &Int64Model,
    sequence_index: usize,
    step_index: usize,
) -> TestResult<()> {
    let expected_rows = expected_int64_rows(expected);
    let live_rows = read_int64_rows(ctx, table_name).await?;
    assert_eq!(
        live_rows, expected_rows,
        "live state mismatch for {table_name} at sequence {sequence_index}, step {step_index}"
    );
    Ok(())
}

async fn assert_int64_reopened_state(
    fixture: &TestFixture,
    table_name: &str,
    expected: &Int64Model,
    sequence_index: usize,
) -> TestResult<()> {
    let expected_rows = expected_int64_rows(expected);
    let reopened_rows = reopen_and_read_int64_rows(fixture, table_name).await?;
    assert_eq!(
        reopened_rows, expected_rows,
        "reopened state mismatch for {table_name} at sequence {sequence_index} (final step)"
    );
    Ok(())
}

async fn assert_composite_live_state(
    ctx: &SessionContext,
    table_name: &str,
    expected: &CompositeModel,
    sequence_index: usize,
    step_index: usize,
) -> TestResult<()> {
    let expected_rows = expected_composite_rows(expected);
    let live_rows = read_composite_rows(ctx, table_name).await?;
    assert_eq!(
        live_rows, expected_rows,
        "live state mismatch for {table_name} at sequence {sequence_index}, step {step_index}"
    );
    Ok(())
}

async fn assert_composite_reopened_state(
    fixture: &TestFixture,
    table_name: &str,
    expected: &CompositeModel,
    sequence_index: usize,
) -> TestResult<()> {
    let expected_rows = expected_composite_rows(expected);
    let reopened_rows = reopen_and_read_composite_rows(fixture, table_name).await?;
    assert_eq!(
        reopened_rows, expected_rows,
        "reopened state mismatch for {table_name} at sequence {sequence_index} (final step)"
    );
    Ok(())
}

async fn test_exhaustive_int64_single_row_sequences_impl(fixture: TestFixture) -> TestResult<()> {
    let sequences = enumerate_sequences(&int64_single_row_ops(), 3);

    for (sequence_index, sequence) in sequences.iter().enumerate() {
        let table_name = format!("int64_single_model_{sequence_index}");
        let (table, ctx, schema) = setup_int64_upsert_table(&fixture, &table_name).await?;
        let mut expected = Int64Model::new();

        for (step_index, op) in sequence.iter().enumerate() {
            apply_int64_mutation(&table, &schema, op).await?;
            apply_int64_model(&mut expected, op);
            assert_int64_live_state(&ctx, &table_name, &expected, sequence_index, step_index)
                .await?;
        }
        assert_int64_reopened_state(&fixture, &table_name, &expected, sequence_index).await?;
    }

    Ok(())
}

test_on_data_store!(test_exhaustive_int64_single_row_sequences_impl);

async fn test_exhaustive_int64_batch_sequences_impl(fixture: TestFixture) -> TestResult<()> {
    let sequences = enumerate_sequences(&int64_batch_ops(), 3);

    for (sequence_index, sequence) in sequences.iter().enumerate() {
        let table_name = format!("int64_batch_model_{sequence_index}");
        let (table, ctx, schema) = setup_int64_upsert_table(&fixture, &table_name).await?;
        let mut expected = Int64Model::new();

        for (step_index, op) in sequence.iter().enumerate() {
            apply_int64_batch_mutation(&table, &schema, op).await?;
            apply_int64_batch_model(&mut expected, op);
            assert_int64_live_state(&ctx, &table_name, &expected, sequence_index, step_index)
                .await?;
        }
        assert_int64_reopened_state(&fixture, &table_name, &expected, sequence_index).await?;
    }

    Ok(())
}

test_on_data_store!(test_exhaustive_int64_batch_sequences_impl);

/// The entries and stored bytes a table counts for its write buffer, checked
/// against its catalog's own statistics for them. No maintenance pass may be
/// running: a flush between the two reads would move one and not the other.
async fn assert_inline_stored_count(
    catalog: &Arc<dyn MetadataCatalog>,
    table: &CayenneTableProvider,
    when: &str,
) -> TestResult<(i64, i64)> {
    let stats = catalog.get_inlined_data_stats(table.table_id()).await?;
    assert_eq!(
        table.counted_inline_entries_and_stored_bytes(),
        (stats.entry_count, stats.ipc_bytes),
        "the table counts the entries and stored bytes its catalog holds, {when}"
    );
    Ok((stats.entry_count, stats.ipc_bytes))
}

/// `table` with its post-write maintenance held: until the returned guard
/// drops no pass starts, so no pass sets the table's count of its write buffer
/// from the catalog, and the count is what the table's writes moved it to.
async fn hold_maintenance(table: &CayenneTableProvider) -> TestResult<impl Drop + use<>> {
    table.drain_in_flight_maintenance().await?;
    Ok(table
        .hold_post_write_maintenance()
        .expect("no maintenance pass is scheduled once maintenance has drained"))
}

/// How the steps of [`test_inline_stored_count_matches_catalog_impl`] moved the
/// write buffers they wrote: the entries before and after a step, and which
/// way the stored bytes went. The test requires the moves that show its
/// histories add, replace and remove entries.
#[derive(Default)]
struct StoredCountMoves {
    before: (i64, i64),
    seen: std::collections::BTreeSet<(i64, i64, std::cmp::Ordering)>,
}

impl StoredCountMoves {
    fn new_table(&mut self) {
        self.before = (0, 0);
    }

    fn step(&mut self, counted: (i64, i64)) {
        let before = std::mem::replace(&mut self.before, counted);
        self.seen
            .insert((before.0, counted.0, counted.1.cmp(&before.1)));
    }
}

/// A table counts its write buffer's entries and the bytes of their stored
/// payloads between its reads of the catalog, to bound the buffer without a
/// round trip. Over every three-step history of single-row upserts and deletes
/// under two keys and a delete of everything, and every two-step history of
/// two-row upserts of the same two keys, single-key deletes and a delete of
/// everything, the count equals the catalog's own statistics after each step,
/// and a reopened table starts from them. Maintenance is held throughout, so
/// the count is compared as the writes alone moved it.
async fn test_inline_stored_count_matches_catalog_impl(fixture: TestFixture) -> TestResult<()> {
    use std::cmp::Ordering::{Greater, Less};
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let mut moves = StoredCountMoves::default();

    let sequences = enumerate_sequences(&composite_single_row_ops(), 3);
    for (sequence_index, sequence) in sequences.iter().enumerate() {
        let table_name = format!("inline_stored_count_composite_{sequence_index}");
        let (table, _ctx, schema) = setup_composite_upsert_table(&fixture, &table_name).await?;
        let no_pass = hold_maintenance(&table).await?;
        moves.new_table();
        for (step_index, op) in sequence.iter().enumerate() {
            apply_composite_mutation(&table, &schema, op).await?;
            let when = format!("sequence {sequence_index} ({sequence:?}), step {step_index}");
            moves.step(assert_inline_stored_count(&catalog, &table, &when).await?);
        }
        drop(no_pass);
        table.drain_in_flight_maintenance().await?;
        let reopened = fixture
            .data_store
            .open(
                Arc::clone(&catalog),
                SessionContext::new().runtime_env(),
                &table_name,
            )
            .await?;
        reopened.drain_in_flight_maintenance().await?;
        let when = format!("sequence {sequence_index} ({sequence:?}), reopened");
        assert_inline_stored_count(&catalog, &reopened, &when).await?;
    }

    let sequences = enumerate_sequences(&int64_batch_ops(), 2);
    for (sequence_index, sequence) in sequences.iter().enumerate() {
        let table_name = format!("inline_stored_count_{sequence_index}");
        let (table, _ctx, schema) = setup_int64_upsert_table(&fixture, &table_name).await?;
        let no_pass = hold_maintenance(&table).await?;
        moves.new_table();
        for (step_index, op) in sequence.iter().enumerate() {
            apply_int64_batch_mutation(&table, &schema, op).await?;
            let when = format!("sequence {sequence_index} ({sequence:?}), step {step_index}");
            moves.step(assert_inline_stored_count(&catalog, &table, &when).await?);
        }
        drop(no_pass);
    }
    for (required, what) in [
        ((0, 1, Greater), "an append to an empty write buffer"),
        ((1, 2, Greater), "an append beside another entry"),
        ((2, 1, Less), "one of two entries removed"),
        ((1, 0, Less), "the only entry removed"),
        ((2, 0, Less), "both entries removed"),
    ] {
        assert!(
            moves.seen.contains(&required),
            "some step is {what}; the steps moved (entries before, entries after, stored bytes): {:?}",
            moves.seen
        );
    }

    // An entry rewritten in place. A wide batch is one entry; a single-row
    // batch under a new key adds an entry and nothing else, which measures
    // such an entry; the same row under a key the wide entry holds adds an
    // entry of that size and rewrites the wide entry without the replaced
    // row. The rewrite stores a raw stream: smaller than the entry it
    // replaces where that was stored raw, and larger where it was stored
    // compressed, as an object-native table stores an entry from 64 KiB up.
    let (wide, _ctx, wide_schema) =
        setup_composite_upsert_table(&fixture, "inline_stored_count_wide").await?;
    let region = |row: i64| format!("region-{row:04}-{}", "x".repeat(96));
    let single_row = |row: i64| -> TestResult<RecordBatch> {
        Ok(RecordBatch::try_new(
            Arc::clone(&wide_schema),
            vec![
                Arc::new(StringArray::from(vec![region(row)])),
                Arc::new(Int64Array::from(vec![row])),
                Arc::new(Int64Array::from(vec![8_i64])),
            ],
        )?)
    };
    let no_pass = hold_maintenance(&wide).await?;
    let batch = RecordBatch::try_new(
        Arc::clone(&wide_schema),
        vec![
            Arc::new(StringArray::from(
                (0..1_000).map(region).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from((0..1_000_i64).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(vec![7_i64; 1_000])),
        ],
    )?;
    insert_batch(&wide, batch).await?;
    let appended = assert_inline_stored_count(&catalog, &wide, "a wide entry appended").await?;
    assert_eq!(
        appended.0, 1,
        "the wide batch is one entry of the write buffer"
    );
    // The entry's stream is over 100 KiB, so under 64 KiB it is stored compressed.
    let compressed = appended.1 < 64 * 1024;
    if matches!(fixture.backend_type, common::BackendType::ObjectNative) {
        assert!(
            compressed,
            "an object-native table stores an entry of this size compressed, so its rewrite grows the stored bytes: {appended:?}"
        );
    }

    insert_batch(&wide, single_row(5_000)?).await?;
    let beside = assert_inline_stored_count(&catalog, &wide, "a row under a new key").await?;
    insert_batch(&wide, single_row(500)?).await?;
    let rewritten =
        assert_inline_stored_count(&catalog, &wide, "a row under a key of the wide entry").await?;
    assert_eq!(
        (beside.0, rewritten.0),
        (2, 3),
        "each single-row batch is an entry of its own"
    );
    let (entry, with_rewrite) = (beside.1 - appended.1, rewritten.1 - beside.1);
    assert_ne!(
        with_rewrite, entry,
        "the upsert rewrote the wide entry: its step moved the stored bytes by more or less than its own entry"
    );
    assert_eq!(
        with_rewrite > entry,
        compressed,
        "the rewritten entry is a raw stream, larger than a compressed entry and smaller than a raw one: {appended:?}, {beside:?}, {rewritten:?}"
    );
    drop(no_pass);
    Ok(())
}

test_on_data_store!(test_inline_stored_count_matches_catalog_impl);

async fn test_exhaustive_composite_single_row_sequences_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    let sequences = enumerate_sequences(&composite_single_row_ops(), 3);

    for (sequence_index, sequence) in sequences.iter().enumerate() {
        let table_name = format!("composite_model_{sequence_index}");
        let (table, ctx, schema) = setup_composite_upsert_table(&fixture, &table_name).await?;
        let mut expected = CompositeModel::new();

        for (step_index, op) in sequence.iter().enumerate() {
            apply_composite_mutation(&table, &schema, op).await?;
            apply_composite_model(&mut expected, op);
            assert_composite_live_state(&ctx, &table_name, &expected, sequence_index, step_index)
                .await?;
        }
        assert_composite_reopened_state(&fixture, &table_name, &expected, sequence_index).await?;
    }

    Ok(())
}

test_on_data_store!(test_exhaustive_composite_single_row_sequences_impl);

async fn test_sequence_reservation_guard_impl(fixture: TestFixture) -> TestResult<()> {
    let (table, ctx, schema) = setup_int64_upsert_table(&fixture, "reservation_guard").await?;
    apply_int64_mutation(
        &table,
        &schema,
        &Int64MutationOp::Upsert { key: 1, value: 10 },
    )
    .await?;
    let before = fixture
        .catalog
        .get_sequence_number(table.table_id())
        .await?;
    let result = fixture
        .catalog
        .reserve_sequence_numbers(table.table_id(), 0)
        .await;
    assert!(
        result.is_err(),
        "zero-length sequence reservation must fail: {result:?}"
    );
    assert_eq!(
        fixture
            .catalog
            .get_sequence_number(table.table_id())
            .await?,
        before
    );
    assert_eq!(
        read_int64_rows(&ctx, "reservation_guard").await?,
        vec![(1, 10)]
    );
    Ok(())
}
test_on_data_store!(test_sequence_reservation_guard_impl);

async fn test_publication_tombstone_replay_impl(fixture: TestFixture) -> TestResult<()> {
    use cayenne::{catalog::CatalogPublication, metadata::InlinedDelete};
    let (table, _, _) = setup_int64_upsert_table(&fixture, "publication_replay").await?;
    let snapshot_id = uuid::Uuid::now_v7().to_string();
    let tombstone = InlinedDelete {
        inlined_id: uuid::Uuid::now_v7().to_string(),
        table_id: table.table_id().to_string(),
        delete_ipc: vec![1, 2, 3],
        delete_count: 1,
        sequence_number: 1,
        published: false,
        created_at: String::new(),
    };
    let publication = CatalogPublication {
        table_id: table.table_id(),
        snapshot_id: &snapshot_id,
        snapshot_sequence: 1,
        insert_sequence: None,
        delete_files: &[],
        insert_pk_bytes: &[],
        inline_tombstone: Some(&tombstone),
        pending_durable_flips: &[],
        dirty_pk_bytes: std::borrow::Cow::Borrowed(&[]),
        files: &[],
        joins_current_snapshot: false,
        full_text_runs: &[],
        lookup_runs: &[],
    };
    fixture
        .catalog
        .commit_publications(std::slice::from_ref(&publication))
        .await?;
    let before = fixture
        .catalog
        .get_inlined_deletes(table.table_id())
        .await?;
    // Replay in a later millisecond to test timestamp-independent idempotency.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    fixture
        .catalog
        .commit_publications(std::slice::from_ref(&publication))
        .await?;
    let after = fixture
        .catalog
        .get_inlined_deletes(table.table_id())
        .await?;
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].created_at, before[0].created_at);
    assert_eq!(after[0].delete_ipc, vec![1, 2, 3]);
    Ok(())
}
test_on_data_store!(test_publication_tombstone_replay_impl);

async fn test_delete_file_replacement_same_path_impl(fixture: TestFixture) -> TestResult<()> {
    use cayenne::metadata::{DeleteFile, DeletionType};
    let (table, _, _) = setup_int64_upsert_table(&fixture, "replacement_path").await?;
    let file = DeleteFile {
        delete_file_id: String::new(),
        table_id: table.table_id().to_string(),
        source_data_file_path: None,
        path: fixture
            .data_path
            .join("delete.arrow")
            .to_string_lossy()
            .to_string(),
        path_is_relative: false,
        format: "arrow".to_string(),
        delete_count: 1,
        file_size_bytes: 64,
        deletion_type: DeletionType::KeyBased,
        sequence_number: 1,
        reinsert_sequence: None,
        inline: None,
    };
    let id = fixture.catalog.add_delete_file(file.clone()).await?;
    fixture
        .catalog
        .commit_delete_files_with_inlined_rewrite(
            vec![file],
            table.table_id(),
            vec![],
            vec![],
            vec![id],
            cayenne::catalog::RemovedDataFiles::default(),
        )
        .await?;
    let stored = fixture
        .catalog
        .get_table_delete_files(table.table_id())
        .await?;
    assert_eq!(
        stored.len(),
        1,
        "replacement at the same path must stay registered"
    );
    assert_eq!(stored[0].delete_count, 1);
    Ok(())
}
// Hand-made deletion vectors at a local path: SQLite with local data files in every mode.
test_with_backends!(test_delete_file_replacement_same_path_impl);

async fn test_publication_without_reinsert_sequence_impl(fixture: TestFixture) -> TestResult<()> {
    use cayenne::{
        catalog::CatalogPublication,
        metadata::{DeleteFile, DeletionType},
    };
    let (table, _, _) = setup_int64_upsert_table(&fixture, "optional_reinsert").await?;
    let snapshot_id = uuid::Uuid::now_v7().to_string();
    let delete_files = vec![DeleteFile {
        delete_file_id: uuid::Uuid::now_v7().to_string(),
        table_id: table.table_id().to_string(),
        source_data_file_path: None,
        path: fixture
            .data_path
            .join("delete.arrow")
            .to_string_lossy()
            .to_string(),
        path_is_relative: false,
        format: "arrow".to_string(),
        delete_count: 1,
        file_size_bytes: 64,
        deletion_type: DeletionType::KeyBased,
        sequence_number: 1,
        reinsert_sequence: None,
        inline: None,
    }];
    let insert_pk_bytes = vec![vec![1]];
    let publication = CatalogPublication {
        table_id: table.table_id(),
        snapshot_id: &snapshot_id,
        snapshot_sequence: 1,
        insert_sequence: None,
        delete_files: &delete_files,
        insert_pk_bytes: &insert_pk_bytes,
        inline_tombstone: None,
        pending_durable_flips: &[],
        dirty_pk_bytes: std::borrow::Cow::Borrowed(&[]),
        files: &[],
        joins_current_snapshot: false,
        full_text_runs: &[],
        lookup_runs: &[],
    };
    fixture.catalog.commit_publications(&[publication]).await?;
    let files = fixture
        .catalog
        .get_table_delete_files(table.table_id())
        .await?;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].reinsert_sequence, None);
    Ok(())
}
// Hand-made deletion vectors at a local path: SQLite with local data files in every mode.
test_with_backends!(test_publication_without_reinsert_sequence_impl);
