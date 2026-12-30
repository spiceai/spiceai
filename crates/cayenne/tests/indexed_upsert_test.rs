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

//! Differential mutation histories against an independent ordered map.

#[path = "common/indexed_upsert.rs"]
mod fixture;
use crate::common::table_builder_on_store;
use cayenne::CayenneTransaction;
use fixture::{Fixture, TestResult, commit, context, read, rows, seed, stream};
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The table's maintained live-row count, once its pending maintenance ran.
async fn maintained_rows(table: &Arc<cayenne::CayenneTableProvider>) -> TestResult<usize> {
    table.flush_pending_maintenance().await?;
    datafusion::datasource::TableProvider::statistics(table.as_ref())
        .and_then(|statistics| statistics.num_rows.get_value().copied())
        .ok_or_else(|| "the table maintains no live-row count".into())
}

async fn assert_model(
    table: &Arc<cayenne::CayenneTableProvider>,
    model: &BTreeMap<i64, i64>,
) -> TestResult {
    let ctx = context(table)?;
    assert_eq!(
        read(
            &ctx,
            "SELECT \"OrderId\", \"Payload\" FROM t ORDER BY \"OrderId\""
        )
        .await?,
        model.iter().map(|(&k, &v)| vec![k, v]).collect::<Vec<_>>()
    );
    assert_eq!(
        read(&ctx, "SELECT COUNT(*) FROM t").await?,
        vec![vec![i64::try_from(model.len())?]]
    );
    for key in [i64::MIN, 0, 1, 7, 12, 999, i64::MAX] {
        assert_eq!(
            read(
                &ctx,
                &format!("SELECT \"OrderId\", \"Payload\" FROM t WHERE \"OrderId\" = {key}")
            )
            .await?,
            model.get(&key).map_or_default(|v| vec![vec![key, *v]])
        );
    }
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_mutations_compaction_and_reopen_match_model() -> TestResult {
    let fixture = Fixture::new().await?;
    let table = fixture.open("history", true, true, None).await?;
    let initial = (0..128)
        .map(|i| (i, i * 10))
        .chain([(i64::MIN, -1), (i64::MAX, 1)])
        .collect::<Vec<_>>();
    seed(&table, rows(&initial)).await?;
    table.catch_up_lookup_index().await;
    let mut model = initial.into_iter().collect::<BTreeMap<_, _>>();
    for changes in [
        vec![(1, 91), (7, 97), (128, 1280), (i64::MIN, -10)],
        vec![(1, 101), (12, 112), (129, 1290), (i64::MAX, 10)],
    ] {
        let before = table.indexed_upsert_batches();
        commit(&table, rows(&changes)).await?;
        assert!(
            table.indexed_upsert_batches() > before,
            "indexed validation did not run"
        );
        model.extend(changes);
        assert_model(&table, &model).await?;
    }
    let ctx = context(&table)?;
    ctx.sql("DELETE FROM t WHERE \"OrderId\" = 7")
        .await?
        .collect()
        .await?;
    model.remove(&7);
    assert_model(&table, &model).await?;
    let before = table.indexed_upsert_batches();
    commit(&table, rows(&[(7, 707)])).await?;
    assert!(table.indexed_upsert_batches() > before);
    model.insert(7, 707);
    assert_model(&table, &model).await?;
    assert!(
        table.force_full_compaction().await?,
        "compaction must rewrite the fixture"
    );
    assert_model(&table, &model).await?;
    let hold = table.persist_lookup_index_for_snapshot().await;
    drop(hold);
    drop(ctx);
    drop(table);
    let reopened_fixture = Fixture::on_store(Arc::clone(&fixture.store)).await?;
    let reopened = reopened_fixture.open("history", true, true, None).await?;

    commit(&reopened, rows(&[(12, 1212)])).await?;
    assert!(reopened.indexed_upsert_batches() > 0);
    model.insert(12, 1212);
    assert_model(&reopened, &model).await?;
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_declines_absent_and_verifies_hashed_index() -> TestResult {
    let fixture = Fixture::new().await?;
    // An index that covers no file declines; one whose integer words are hashed
    // answers by reading its candidate rows back.
    for (name, indexed, bits, validated) in [
        ("uncovered", false, None, false),
        ("hashed", true, Some(1), true),
    ] {
        let table = fixture.open(name, indexed, true, bits).await?;
        seed(&table, rows(&[(1, 10), (2, 20)])).await?;
        commit(&table, rows(&[(1, 99), (3, 30)])).await?;
        assert_eq!(table.indexed_upsert_batches() > 0, validated, "{name}");
        assert_model(&table, &BTreeMap::from([(1, 99), (2, 20), (3, 30)])).await?;
        // A deleted key's stored row is dead: upserting it again resurrects it
        // once, through a transaction and through a plain append.
        context(&table)?
            .sql("DELETE FROM t WHERE \"Payload\" = 20")
            .await?
            .collect()
            .await?;
        assert_model(&table, &BTreeMap::from([(1, 99), (3, 30)])).await?;
        let before = table.indexed_upsert_batches();
        let live_before = maintained_rows(&table).await?;
        commit(&table, rows(&[(2, 21)])).await?;
        assert_eq!(
            table.indexed_upsert_batches() > before,
            validated,
            "{name}: resurrection"
        );
        assert_model(&table, &BTreeMap::from([(1, 99), (2, 21), (3, 30)])).await?;
        // The deleted key's row is not live, so the resurrection supersedes
        // nothing: it adds one live row.
        assert_eq!(
            maintained_rows(&table).await?,
            live_before + 1,
            "{name}: maintained live rows after a resurrection"
        );
        context(&table)?
            .sql("DELETE FROM t WHERE \"Payload\" = 21")
            .await?
            .collect()
            .await?;
        seed(&table, rows(&[(2, 22)])).await?;
        assert_model(&table, &BTreeMap::from([(1, 99), (2, 22), (3, 30)])).await?;
        table.force_full_compaction().await?;
        assert_model(&table, &BTreeMap::from([(1, 99), (2, 22), (3, 30)])).await?;
    }
    Ok(())
}

async fn data_file(fixture: &Fixture, name: &str) -> TestResult<object_store::path::Path> {
    let files: Vec<_> = fixture.store.list(None).try_collect().await?;
    let mut files = files.into_iter().map(|meta| meta.location).filter(|path| {
        path.as_ref().contains(&format!("/{name}-")) && path.as_ref().ends_with(".vortex")
    });
    let file = files.next().ok_or("no data file")?;
    assert!(files.next().is_none(), "{name}: more than one data file");
    Ok(file)
}

#[tokio::test]
async fn indexed_upsert_refuses_a_changed_data_file() -> TestResult {
    let fixture = Fixture::new().await?;
    let table = fixture.open("changed", true, true, Some(1)).await?;
    seed(&table, rows(&[(1, 10), (2, 20)])).await?;
    let other = fixture.open("other", true, true, Some(1)).await?;
    seed(&other, rows(&[(3, 10), (4, 20)])).await?;

    let replacement = fixture
        .store
        .get(&data_file(&fixture, "other").await?)
        .await?
        .bytes()
        .await?;
    let file = data_file(&fixture, "changed").await?;
    fixture.store.put(&file, replacement.into()).await?;

    let error = commit(&table, rows(&[(1, 99)]))
        .await
        .expect_err("key 1 is stored, but the changed file does not hold it")
        .to_string();
    assert!(error.contains("changed after Spice wrote it"), "{error}");
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_conflicting_transactions_preserve_one_version() -> TestResult {
    let fixture = Fixture::new().await?;
    let table = fixture.open("conflict", true, true, None).await?;
    seed(&table, rows(&[(1, 10), (2, 20)])).await?;
    table.catch_up_lookup_index().await;
    let a = CayenneTransaction::new();
    let b = CayenneTransaction::new();
    let token = table.transaction_write_token().await;
    for txn in [&a, &b] {
        txn.register(
            table.table_id().to_string(),
            token.clone(),
            table.clone_for_write_operations(),
        );
    }
    let first = table
        .begin_staged_upsert_occ(token.clone(), stream(rows(&[(1, 11)])), 1)
        .await?;
    a.set_staged(table.table_id(), first);
    let second = table
        .begin_staged_upsert_occ(token, stream(rows(&[(1, 12)])), 1)
        .await?;
    b.set_staged(table.table_id(), second);
    assert!(table.indexed_upsert_batches() > 0);
    a.commit().await?;
    let error = b
        .commit()
        .await
        .expect_err("same-key transaction must conflict");
    assert!(
        matches!(error, cayenne::provider::Error::WriteConflict { .. }),
        "{error}"
    );
    assert_model(&table, &BTreeMap::from([(1, 11), (2, 20)])).await?;
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_declines_incomplete_file_coverage() -> TestResult {
    use cayenne::MetadataCatalog;
    let fixture = Fixture::new().await?;
    let table = fixture.open("partial", true, true, None).await?;
    seed(&table, rows(&[(1, 10), (2, 20)])).await?;
    seed(&table, rows(&[(3, 30), (4, 40), (5, 50)])).await?;
    let hold = table.persist_lookup_index_for_snapshot().await;
    let runs = fixture.catalog.list_index_runs(table.table_id()).await?;
    assert_eq!(runs.len(), 2, "one persisted run per write: {runs:?}");
    let omitted = runs
        .iter()
        .find(|run| run.row_count == 3)
        .expect("second run");
    fixture
        .catalog
        .remove_index_run(table.table_id(), &omitted.index_key, &omitted.run_name)
        .await?;
    drop(hold);
    drop(table);
    let reopened_fixture = Fixture::on_store(Arc::clone(&fixture.store)).await?;
    let table = reopened_fixture.open("partial", true, true, None).await?;
    let coverage = table.verify_lookup_index_against_read_back().await?;
    assert!(
        coverage.files > 0 && coverage.uncovered_files > 0,
        "must contain covered and uncovered files: {coverage:?}"
    );
    commit(&table, rows(&[(1, 111), (4, 999), (6, 600)])).await?;
    assert_eq!(
        table.indexed_upsert_batches(),
        0,
        "an incomplete index cannot prove absence"
    );
    assert_model(
        &table,
        &BTreeMap::from([(1, 111), (2, 20), (3, 30), (4, 999), (5, 50), (6, 600)]),
    )
    .await?;
    Ok(())
}

fn typed_schema(data_type: arrow_schema::DataType) -> arrow_schema::SchemaRef {
    Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("OrderId", data_type, false),
        arrow_schema::Field::new("Payload", arrow_schema::DataType::Int64, false),
    ]))
}

fn typed_rows(
    schema: &arrow_schema::SchemaRef,
    values: &[(String, i64)],
) -> TestResult<arrow::record_batch::RecordBatch> {
    use arrow::array::{Int64Array, StringArray};
    let keys = StringArray::from_iter_values(values.iter().map(|(key, _)| key.as_str()));
    Ok(arrow::record_batch::RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            arrow::compute::cast(&keys, schema.field(0).data_type())?,
            Arc::new(Int64Array::from_iter_values(
                values.iter().map(|(_, value)| *value),
            )),
        ],
    )?)
}

async fn assert_typed_model(
    table: &Arc<cayenne::CayenneTableProvider>,
    model: &BTreeMap<String, i64>,
) -> TestResult {
    use arrow::array::{AsArray, Int64Array};
    use datafusion::datasource::TableProvider;
    use datafusion_common::{Column, ScalarValue};
    use datafusion_expr::{Expr, lit};
    let ctx = context(table)?;
    let batches = ctx
        .sql("SELECT CAST(\"OrderId\" AS VARCHAR), \"Payload\" FROM t")
        .await?
        .collect()
        .await?;
    let mut actual = BTreeMap::new();
    for batch in batches {
        let key_array = arrow::compute::cast(batch.column(0), &arrow_schema::DataType::Utf8)?;
        let keys = key_array.as_string::<i32>();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("payload");
        for row in 0..batch.num_rows() {
            assert!(
                actual
                    .insert(keys.value(row).to_string(), values.value(row))
                    .is_none(),
                "duplicate key {}",
                keys.value(row)
            );
        }
    }
    assert_eq!(&actual, model);
    // Point lookups exercise the automatically supplied query index, while the
    // unfiltered scan above remains an independent check on ingestion results.
    for (key, value) in model.iter().take(1).chain(model.iter().rev().take(1)) {
        let probe = typed_rows(&table.schema(), &[(key.clone(), *value)])?;
        let scalar = ScalarValue::try_from_array(probe.column(0), 0)?;
        let answer = ctx
            .table("t")
            .await?
            .filter(Expr::Column(Column::new_unqualified("OrderId")).eq(lit(scalar)))?
            .collect()
            .await?;
        assert_eq!(
            answer
                .iter()
                .map(arrow::record_batch::RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
        let returned = answer
            .iter()
            .find(|batch| batch.num_rows() != 0)
            .expect("point answer");
        assert_eq!(
            returned
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("payload")
                .value(0),
            *value
        );
    }
    Ok(())
}

async fn typed_history(
    data_type: arrow_schema::DataType,
    keys: Vec<String>,
    bits: Option<u32>,
) -> TestResult {
    let fixture = Fixture::new().await?;
    let schema = typed_schema(data_type);
    // No explicit index and no optimization opt-in: exercise the production default.
    let table = fixture
        .open_typed("typed", Arc::clone(&schema), false, true, bits, true)
        .await?;
    let initial = keys
        .iter()
        .enumerate()
        .take(keys.len() - 2)
        .map(|(i, key)| (key.clone(), i64::try_from(i).expect("fixture row index")))
        .collect::<Vec<_>>();
    seed(&table, typed_rows(&schema, &initial)?).await?;
    table.catch_up_lookup_index().await;
    let mut model = initial.into_iter().collect::<BTreeMap<_, _>>();
    for round in 0..3 {
        let changes = keys
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 2 == 0 || *i >= keys.len() - 2)
            .map(|(_, key)| (key.clone(), 100 + round))
            .collect::<Vec<_>>();
        let before = table.indexed_upsert_batches();
        commit(&table, typed_rows(&schema, &changes)?).await?;
        assert!(
            table.indexed_upsert_batches() > before,
            "automatic validation did not run for {:?}",
            schema.field(0).data_type()
        );
        model.extend(changes);
        assert_typed_model(&table, &model).await?;
    }
    // Delete by payload to avoid sharing string escaping or integer casts with the index.
    context(&table)?
        .sql("DELETE FROM t WHERE \"Payload\" = 1")
        .await?
        .collect()
        .await?;
    model.remove(&keys[1]);
    assert_typed_model(&table, &model).await?;
    commit(&table, typed_rows(&schema, &[(keys[1].clone(), 777)])?).await?;
    model.insert(keys[1].clone(), 777);
    assert_typed_model(&table, &model).await?;
    table.force_full_compaction().await?;
    assert_typed_model(&table, &model).await?;
    let hold = table.persist_lookup_index_for_snapshot().await;
    drop(hold);
    drop(table);
    let reopened_fixture = Fixture::on_store(Arc::clone(&fixture.store)).await?;
    let reopened = reopened_fixture
        .open_typed("typed", Arc::clone(&schema), false, true, bits, true)
        .await?;
    commit(&reopened, typed_rows(&schema, &[(keys[0].clone(), 999)])?).await?;
    model.insert(keys[0].clone(), 999);
    assert_typed_model(&reopened, &model).await?;
    assert!(
        reopened.indexed_upsert_batches() > 0,
        "persisted automatic index was not reused"
    );
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_automatic_integer_types_match_model() -> TestResult {
    use arrow_schema::DataType;
    for (kind, keys) in [
        (
            DataType::Int32,
            vec![
                i32::MIN.to_string(),
                "-1".into(),
                "0".into(),
                "1".into(),
                i32::MAX.to_string(),
            ],
        ),
        (
            DataType::UInt32,
            vec![
                "0".into(),
                "1".into(),
                "2147483648".into(),
                u32::MAX.to_string(),
            ],
        ),
        (
            DataType::UInt64,
            vec![
                "0".into(),
                "1".into(),
                i64::MAX.to_string(),
                "9223372036854775808".into(),
                u64::MAX.to_string(),
            ],
        ),
    ] {
        typed_history(kind, keys, None).await?;
    }
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_automatic_string_collisions_match_model() -> TestResult {
    use arrow_schema::DataType;
    for kind in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
        // One-bit words force many distinct strings to share candidates.
        let keys = ["", "a", "A", "é", "é", "東京", "a\0b", "position"]
            .into_iter()
            .map(str::to_string)
            .chain(["long".repeat(4096)])
            .chain((0..32).map(|n| format!("collision-{n}")))
            .collect();
        typed_history(kind, keys, Some(1)).await?;
    }
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_legacy_table_backfills_automatically() -> TestResult {
    let fixture = Fixture::new().await?;
    let table = fixture.open("legacy", false, false, None).await?;
    seed(&table, rows(&[(1, 10), (2, 20)])).await?;
    assert!(table.lookup_index_counters().is_none());
    drop(table);
    let reopened_fixture = Fixture::on_store(Arc::clone(&fixture.store)).await?;
    let table = reopened_fixture
        .open_typed("legacy", fixture::schema(), false, true, None, true)
        .await?;
    // An uncovered file must use the ordinary validator, while scheduling backfill.
    commit(&table, rows(&[(1, 11), (3, 30)])).await?;
    assert_model(&table, &BTreeMap::from([(1, 11), (2, 20), (3, 30)])).await?;
    table.catch_up_lookup_index().await;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let coverage = table
                .verify_lookup_index_against_read_back()
                .await
                .expect("read-back coverage");
            if coverage.uncovered_files == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await?;
    let before = table.indexed_upsert_batches();
    commit(&table, rows(&[(2, 22)])).await?;
    assert!(table.indexed_upsert_batches() > before);
    assert_model(&table, &BTreeMap::from([(1, 11), (2, 22), (3, 30)])).await?;
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_string_budget_fallback_keeps_all_rows() -> TestResult {
    let schema = typed_schema(arrow_schema::DataType::Utf8);
    let initial = (0..16384)
        .map(|n| (format!("collision-{n}"), n))
        .collect::<Vec<_>>();
    let changes = vec![("collision-1".to_string(), -1), ("new-key".to_string(), -2)];
    let mut model = initial.iter().cloned().collect::<BTreeMap<_, _>>();
    model.extend(changes.clone());
    // The same history with the default memory takes the indexed path, so only
    // the 1 MiB a validation may take of an 8 MiB pool can turn the second
    // table to the ordinary validator.
    for (pool_mb, indexed) in [(None, true), (Some(8), false)] {
        let mut fixture = Fixture::new().await?;
        if let Some(pool_mb) = pool_mb {
            fixture.limit_memory(pool_mb * 1024 * 1024)?;
        }
        let table = fixture
            .open_typed("budget", Arc::clone(&schema), false, true, Some(1), true)
            .await?;
        seed(&table, typed_rows(&schema, &initial)?).await?;
        table.catch_up_lookup_index().await;
        commit(&table, typed_rows(&schema, &changes)?).await?;
        assert_eq!(
            table.indexed_upsert_batches() > 0,
            indexed,
            "pool {pool_mb:?} MiB: candidate fanout must exceed only the 1 MiB budget"
        );
        assert_typed_model(&table, &model).await?;
    }
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_rollback_releases_abandoned_runs() -> TestResult {
    let fixture = Fixture::new().await?;
    let table = fixture.open("rollback", true, true, None).await?;
    seed(&table, rows(&[(1, 10), (2, 20)])).await?;
    let initial = table.lookup_index_counters().expect("index").index_bytes;
    for value in 0..16 {
        let token = table.transaction_write_token().await;
        let staged = table
            .begin_staged_upsert_occ(token, stream(rows(&[(1, value)])), 1)
            .await?;
        assert!(
            table.lookup_index_counters().expect("index").index_bytes > initial,
            "fixture must publish a staged run"
        );
        staged.rollback().await?;
        let after = table.lookup_index_counters().expect("index").index_bytes;
        assert_eq!(after, initial, "rolled-back write retained index bytes");
    }
    assert_model(&table, &BTreeMap::from([(1, 10), (2, 20)])).await?;
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_ineligible_key_types_keep_ordinary_validation() -> TestResult {
    use arrow_schema::{DataType, Field, Schema};
    let fixture = Fixture::new().await?;
    for (name, kind, nullable) in [
        ("small", DataType::Int16, false),
        ("nullable", DataType::Int64, true),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("OrderId", kind, nullable),
            Field::new("Payload", DataType::Int64, false),
        ]));
        let table = fixture
            .open_typed(name, Arc::clone(&schema), false, true, None, true)
            .await?;
        seed(
            &table,
            typed_rows(&schema, &[("1".into(), 10), ("2".into(), 20)])?,
        )
        .await?;
        commit(
            &table,
            typed_rows(&schema, &[("1".into(), 11), ("3".into(), 30)])?,
        )
        .await?;
        assert_eq!(table.indexed_upsert_batches(), 0);
        assert!(table.lookup_index_counters().is_none());
        assert_typed_model(
            &table,
            &BTreeMap::from([("1".into(), 11), ("2".into(), 20), ("3".into(), 30)]),
        )
        .await?;
    }
    Ok(())
}

/// A table pinned to position deletes never validates through the index, so
/// it gets no automatic one, and its upserts keep the ordinary validation.
#[tokio::test]
async fn indexed_upsert_position_deletes_get_no_automatic_index() -> TestResult {
    let mut fixture = Fixture::new().await?;
    fixture.deletion_mode = cayenne::metadata::DeletionMode::Position;
    let schema = typed_schema(arrow_schema::DataType::Int64);
    let table = fixture
        .open_typed("position", Arc::clone(&schema), false, true, None, true)
        .await?;
    seed(
        &table,
        typed_rows(&schema, &[("1".into(), 10), ("2".into(), 20)])?,
    )
    .await?;
    commit(
        &table,
        typed_rows(&schema, &[("1".into(), 11), ("3".into(), 30)])?,
    )
    .await?;
    assert_eq!(table.indexed_upsert_batches(), 0);
    assert!(table.lookup_index_counters().is_none());
    assert_typed_model(
        &table,
        &BTreeMap::from([("1".into(), 11), ("2".into(), 20), ("3".into(), 30)]),
    )
    .await?;
    Ok(())
}

/// Digesting inline rows charges a bound on their key encoding to the memory
/// pool before it runs. Long inline keys encode to far more than their row
/// count suggests, so a pool with room only for that count must choose the
/// ordinary validator.
#[tokio::test]
async fn indexed_upsert_inline_digests_charge_key_encoding() -> TestResult {
    use datafusion::execution::memory_pool::MemoryConsumer;
    let mut fixture = Fixture::new().await?;
    fixture.inline = true;
    let schema = typed_schema(arrow_schema::DataType::Utf8);
    let table = fixture
        .open_typed(
            "inline_encoding",
            Arc::clone(&schema),
            false,
            true,
            None,
            true,
        )
        .await?;
    let mut model = BTreeMap::from([("small-0".to_string(), 0)]);
    seed(&table, typed_rows(&schema, &[("small-0".to_string(), 0)])?).await?;
    table.catch_up_lookup_index().await;
    // One inline entry of 200 keys of 2 KB each: about 400 KB of key bytes.
    let long: Vec<(String, i64)> = (0..200)
        .map(|n| (format!("{n:04}-{}", "k".repeat(2048)), n))
        .collect();
    let before = table.indexed_upsert_batches();
    seed(&table, typed_rows(&schema, &long)?).await?;
    model.extend(long);
    assert!(
        table.indexed_upsert_batches() > before,
        "the fixture must validate inline writes through the index"
    );
    // Leave the pool 512 KiB: room for 200 digests and 64 bytes a row, not
    // for the bound on the long keys' encoding, four times their bytes.
    let pool = &fixture.runtime.memory_pool;
    let filler = MemoryConsumer::new("test filler").register(pool);
    filler.try_grow(512 * 1024 * 1024 - pool.reserved() - 512 * 1024)?;
    let before = table.indexed_upsert_batches();
    seed(&table, typed_rows(&schema, &[("small-1".to_string(), 1)])?).await?;
    model.insert("small-1".to_string(), 1);
    assert_eq!(
        table.indexed_upsert_batches(),
        before,
        "digesting the long inline keys must not be admitted past the pool"
    );
    drop(filler);
    assert_typed_model(&table, &model).await?;
    Ok(())
}

#[tokio::test]
async fn indexed_upsert_string_view_budget_counts_logical_key_bytes() -> TestResult {
    use arrow::array::{Array, Int64Array, StringViewBuilder};
    let mut fixture = Fixture::new().await?;
    // One validation may take 1 MiB of it.
    fixture.limit_memory(8 * 1024 * 1024)?;
    let schema = typed_schema(arrow_schema::DataType::Utf8View);
    let table = fixture
        .open_typed("shared_views", Arc::clone(&schema), false, true, None, true)
        .await?;
    let backing = "shared".repeat(8192);
    let first = backing[..backing.len() - 128].to_string();
    seed(&table, typed_rows(&schema, &[(first, -1)])?).await?;
    table.catch_up_lookup_index().await;
    // A small batch shows the table takes the indexed path, so only the
    // oversized batch below can choose the ordinary validator.
    commit(&table, typed_rows(&schema, &[("small".to_string(), -2)])?).await?;
    assert_eq!(
        table.indexed_upsert_batches(),
        1,
        "the fixture must be eligible for indexed validation"
    );
    let mut keys = StringViewBuilder::new();
    let block = keys.append_block(arrow::buffer::Buffer::from(backing.as_bytes()));
    let mut model = BTreeMap::from([("small".to_string(), -2)]);
    for i in 0..128 {
        let len = backing.len() - 128 + i;
        keys.try_append_view(block, 0, u32::try_from(len)?)?;
        model.insert(backing[..len].to_string(), i64::try_from(i)?);
    }
    let keys = Arc::new(keys.finish());
    assert!(
        keys.get_array_memory_size() < 1024 * 1024,
        "views must share their backing string"
    );
    assert!(
        model.keys().map(String::len).sum::<usize>() > 1024 * 1024,
        "distinct encoded rows exceed the probe budget"
    );
    let before = table.indexed_upsert_batches();
    let batch = arrow::record_batch::RecordBatch::try_new(
        schema,
        vec![keys, Arc::new(Int64Array::from_iter_values(0..128))],
    )?;
    commit(&table, batch).await?;
    assert_eq!(
        table.indexed_upsert_batches(),
        before,
        "logical string bytes must choose the ordinary validator before encoding probe rows"
    );
    assert_typed_model(&table, &model).await?;
    Ok(())
}

/// A composite `(Time, Series)` key, as OTLP metrics tables declare one.
type CompositeKey = (u64, u64);

fn composite_schema() -> arrow_schema::SchemaRef {
    use arrow_schema::{DataType, Field, Schema};
    Arc::new(Schema::new(vec![
        Field::new("Time", DataType::UInt64, false),
        Field::new("Series", DataType::UInt64, false),
        Field::new("Payload", DataType::Int64, false),
    ]))
}

fn composite_rows(values: &[(CompositeKey, i64)]) -> TestResult<arrow::record_batch::RecordBatch> {
    use arrow::array::{Int64Array, UInt64Array};
    Ok(arrow::record_batch::RecordBatch::try_new(
        composite_schema(),
        vec![
            Arc::new(UInt64Array::from_iter_values(
                values.iter().map(|((time, _), _)| *time),
            )),
            Arc::new(UInt64Array::from_iter_values(
                values.iter().map(|((_, series), _)| *series),
            )),
            Arc::new(Int64Array::from_iter_values(
                values.iter().map(|(_, payload)| *payload),
            )),
        ],
    )?)
}

/// Opens a production-default composite-key upsert table: the automatic
/// primary-key index when `indexed`, optionally the inline tier, and optionally
/// partitioned in one table by a key over `Time`, as an object-native
/// `partition_by` is.
async fn open_composite(
    fixture: &Fixture,
    name: &str,
    indexed: bool,
    partitioned: bool,
    inline: bool,
    word_bits: Option<u32>,
) -> TestResult<Arc<cayenne::CayenneTableProvider>> {
    let inline = if inline {
        Inlining::Default
    } else {
        Inlining::Off
    };
    open_composite_inlining(fixture, name, indexed, partitioned, inline, word_bits).await
}

/// Which writes a composite-key table keeps inline.
#[derive(Clone, Copy)]
enum Inlining {
    Off,
    Default,
    /// Writes of at most this many rows.
    Rows(usize),
}

/// [`open_composite`], keeping inline the writes `inline` names.
async fn open_composite_inlining(
    fixture: &Fixture,
    name: &str,
    indexed: bool,
    partitioned: bool,
    inline: Inlining,
    word_bits: Option<u32>,
) -> TestResult<Arc<cayenne::CayenneTableProvider>> {
    use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
    use cayenne::metastore::object_native::new_dataset_folder;
    use cayenne::provider::CayenneContext;
    use cayenne::provider::partition_key::PartitionKeyField;
    use datafusion_common::Column;
    use datafusion_expr::{Expr, lit};
    use datafusion_table_providers::util::{
        column_reference::ColumnReference, on_conflict::OnConflict,
    };
    let mut config = VortexConfig {
        compaction_background_interval_ms: 0,
        cdc_mem_tier_max_bytes: 0,
        ..Default::default()
    };
    match inline {
        Inlining::Off => {
            config.inline_max_rows = 0;
            config.inline_max_bytes = 0;
            config.inline_max_buffer_bytes = 0;
        }
        Inlining::Rows(rows) => config.inline_max_rows = rows,
        Inlining::Default => {}
    }
    let context = CayenneContext::new(&config, Arc::clone(&fixture.runtime), name);
    let mut builder = table_builder_on_store(
        Arc::clone(&fixture.catalog) as Arc<dyn cayenne::MetadataCatalog>,
        Arc::clone(&fixture.runtime),
        ObjectStoreConfig {
            url: url::Url::parse(&format!(
                "s3://indexed-upsert/{}",
                fixture.catalog.datasets_prefix()
            ))?,
            store: Arc::clone(&fixture.store),
        },
    )
    .with_context(context);
    if indexed {
        builder = builder.with_automatic_primary_key_index();
    }
    if partitioned {
        builder = builder.with_partition_key(vec![PartitionKeyField {
            name: "hour".to_string(),
            expression: "Time / 4".to_string(),
            expr: Expr::Column(Column::new_unqualified("Time")) / lit(4_u64),
        }]);
    }
    if let Some(bits) = word_bits {
        builder = builder.with_index_word_bits(bits);
    }
    let key = vec!["Time".to_string(), "Series".to_string()];
    Ok(Arc::new(
        builder
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: composite_schema(),
                primary_key: key.clone(),
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(key))),
                base_path: format!(
                    "s3://indexed-upsert/{}/{}/data",
                    fixture.catalog.datasets_prefix(),
                    new_dataset_folder(name)
                ),
                partition_column: None,
                vortex_config: config,
            })
            .await?,
    ))
}

async fn assert_composite_model(
    table: &Arc<cayenne::CayenneTableProvider>,
    model: &BTreeMap<CompositeKey, i64>,
) -> TestResult {
    use arrow::array::{AsArray, Int64Array};
    use arrow::datatypes::UInt64Type;
    let ctx = context(table)?;
    let batches = ctx
        .sql("SELECT \"Time\", \"Series\", \"Payload\" FROM t")
        .await?
        .collect()
        .await?;
    let mut actual = BTreeMap::new();
    for batch in batches {
        let times = batch.column(0).as_primitive::<UInt64Type>();
        let series = batch.column(1).as_primitive::<UInt64Type>();
        let payloads = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("payload");
        for row in 0..batch.num_rows() {
            let key = (times.value(row), series.value(row));
            assert!(
                actual.insert(key, payloads.value(row)).is_none(),
                "duplicate key {key:?}"
            );
        }
    }
    assert_eq!(&actual, model);
    assert_eq!(
        read(&ctx, "SELECT COUNT(*) FROM t").await?,
        vec![vec![i64::try_from(model.len())?]]
    );
    Ok(())
}

/// Plain appends (the path OTLP exports take) and staged transactions on a
/// composite key validate through the automatic index, with and without
/// partitions, inline rows and forced word collisions, and keep exactly one
/// row per key through deletes, compaction and a reopen, as a table without
/// the index does.
#[tokio::test]
async fn indexed_upsert_composite_key_appends_match_model() -> TestResult {
    // Series values cover both ends of `UInt64`; times cross several partitions.
    let series = [0, 1, 2, u64::MAX - 1, u64::MAX];
    // The first table has no index: it validates through a keyset.
    for (indexed, partitioned, inline, bits) in [
        (false, false, false, None),
        (true, false, false, None),
        (true, true, false, Some(1)),
        (true, true, true, None),
        (true, false, true, Some(1)),
    ] {
        let case =
            format!("indexed={indexed} partitioned={partitioned} inline={inline} bits={bits:?}");
        let fixture = Fixture::new().await?;
        let table =
            open_composite(&fixture, "composite", indexed, partitioned, inline, bits).await?;
        let mut model = BTreeMap::new();
        let mut payload = 0_i64;
        let mut next = |model: &mut BTreeMap<CompositeKey, i64>, keys: Vec<CompositeKey>| {
            keys.into_iter()
                .map(|key| {
                    payload += 1;
                    model.insert(key, payload);
                    (key, payload)
                })
                .collect::<Vec<_>>()
        };
        let initial = next(
            &mut model,
            (0..12)
                .flat_map(|time| series.iter().map(move |series| (time, *series)))
                .collect(),
        );
        seed(&table, composite_rows(&initial)?).await?;
        table.catch_up_lookup_index().await;
        assert_composite_model(&table, &model).await?;
        for round in 0..4_usize {
            let time = 12 + u64::try_from(round)?;
            // Half the stored keys, the keys the previous round added, and new
            // keys in a later partition.
            let mut keys: Vec<CompositeKey> = model
                .keys()
                .copied()
                .enumerate()
                .filter(|(i, _)| (i + round) % 2 == 0)
                .map(|(_, key)| key)
                .collect();
            keys.extend(series.iter().map(|series| (time, *series)));
            let changes = next(&mut model, keys);
            let before = table.indexed_upsert_batches();
            seed(&table, composite_rows(&changes)?).await?;
            assert_eq!(
                table.indexed_upsert_batches() > before,
                indexed,
                "an append validated through the index only when one is kept ({case}, round {round})"
            );
            assert_composite_model(&table, &model).await?;
        }
        // Delete by payload, so the delete shares no key encoding with the index.
        let (deleted, value) = model
            .iter()
            .nth(1)
            .map(|(key, value)| (*key, *value))
            .expect("a second key");
        context(&table)?
            .sql(&format!("DELETE FROM t WHERE \"Payload\" = {value}"))
            .await?
            .collect()
            .await?;
        model.remove(&deleted);
        assert_composite_model(&table, &model).await?;
        // The deleted key comes back once; a live key is replaced.
        let live = *model.keys().next().expect("a live key");
        let live_before = maintained_rows(&table).await?;
        let changes = next(&mut model, vec![deleted, live]);
        seed(&table, composite_rows(&changes)?).await?;
        assert_composite_model(&table, &model).await?;
        // The deleted key's row is not live, so only the live key's row is
        // superseded: the write adds one live row. A keyset validation counts
        // a key it still holds after the delete as superseded, so only the
        // index is held to this.
        if indexed {
            assert_eq!(
                maintained_rows(&table).await?,
                live_before + 1,
                "maintained live rows after a resurrection ({case})"
            );
        }
        let changes = next(&mut model, vec![deleted, (99, 7)]);
        let before = table.indexed_upsert_batches();
        commit(&table, composite_rows(&changes)?).await?;
        assert_eq!(
            table.indexed_upsert_batches() > before,
            indexed,
            "a transaction validated through the index only when one is kept ({case})"
        );
        assert_composite_model(&table, &model).await?;
        table.force_full_compaction().await?;
        assert_composite_model(&table, &model).await?;
        let hold = table.persist_lookup_index_for_snapshot().await;
        drop(hold);
        drop(table);
        let reopened_fixture = Fixture::on_store(Arc::clone(&fixture.store)).await?;
        let reopened = open_composite(
            &reopened_fixture,
            "composite",
            indexed,
            partitioned,
            inline,
            bits,
        )
        .await?;
        let changes = next(&mut model, vec![deleted, live, (100, 0)]);
        seed(&reopened, composite_rows(&changes)?).await?;
        assert_eq!(
            reopened.indexed_upsert_batches() > 0,
            indexed,
            "a reopened table validated through the index only when one is kept ({case})"
        );
        assert_composite_model(&reopened, &model).await?;
    }
    Ok(())
}

/// A write too large to stay inline replaces an inline row from a data file,
/// which leaves the inline entry that held it without it while the entries
/// around it stay. The key's next upserts, inline and from files, replace the
/// one live row the file holds.
#[tokio::test]
async fn indexed_upsert_file_write_replacing_inline_rows_matches_model() -> TestResult {
    let fixture = Fixture::new().await?;
    let table = open_composite_inlining(
        &fixture,
        "file_replaces_inline",
        true,
        false,
        Inlining::Rows(8),
        None,
    )
    .await?;
    let mut model = BTreeMap::new();
    let mut payload = 0_i64;
    let mut write = |model: &mut BTreeMap<CompositeKey, i64>, keys: &[CompositeKey]| {
        keys.iter()
            .map(|key| {
                payload += 1;
                model.insert(*key, payload);
                (*key, payload)
            })
            .collect::<Vec<_>>()
    };
    // Four inline entries of four keys each.
    for entry in 0..4_u64 {
        let keys: Vec<CompositeKey> = (0..4).map(|series| (entry, series)).collect();
        let rows = write(&mut model, &keys);
        seed(&table, composite_rows(&rows)?).await?;
    }
    table.catch_up_lookup_index().await;
    assert_composite_model(&table, &model).await?;
    // Sixteen rows go to a data file, replacing one key of the second entry.
    let mut keys: Vec<CompositeKey> = (0..15).map(|series| (50, series)).collect();
    keys.push((1, 2));
    let rows = write(&mut model, &keys);
    seed(&table, composite_rows(&rows)?).await?;
    table.catch_up_lookup_index().await;
    assert_composite_model(&table, &model).await?;
    for round in 0..3 {
        let before = table.indexed_upsert_batches();
        let rows = write(&mut model, &[(1, 2), (2, 0)]);
        seed(&table, composite_rows(&rows)?).await?;
        assert!(
            table.indexed_upsert_batches() > before,
            "an inline upsert did not validate through the index (round {round})"
        );
        assert_composite_model(&table, &model).await?;
    }
    Ok(())
}
