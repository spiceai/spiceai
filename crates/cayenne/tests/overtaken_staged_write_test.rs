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

//! A bake that runs while an update is staged, after a later write published (#18647).

#![allow(clippy::expect_used)]

use crate::common;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use cayenne::metadata::{CreateTableOptions, DeletionMode, VortexConfig};
use cayenne::provider::CayenneCdcWrite;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use common::{BackendType, TestFixture};
use datafusion::prelude::*;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct Upserts {
    table: Arc<CayenneTableProvider>,
    expected: BTreeMap<i64, i64>,
}

impl Upserts {
    async fn load(fixture: &TestFixture) -> TestResult<Self> {
        Self::load_with(fixture, false).await
    }

    /// 2,400 keys, three more stored inline if `inline_rows`, then eight updates that
    /// each replace 300 of the first.
    async fn load_with(fixture: &TestFixture, inline_rows: bool) -> TestResult<Self> {
        let never = 1_000_000;
        let options = CreateTableOptions {
            table_name: "t".to_string(),
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Int64, false),
            ])),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: fixture.data_store.base_path("t"),
            partition_column: None,
            vortex_config: VortexConfig {
                deletion_mode: DeletionMode::Key,
                inline_max_rows: 100,
                inline_max_bytes: 1 << 20,
                compaction_trigger_files: never,
                compaction_trigger_protected_snapshots: never,
                compaction_trigger_snapshot_age_ms: 0,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        };
        let table = fixture
            .data_store
            .create_with(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                SessionContext::new().runtime_env(),
                options,
                |builder| builder,
            )
            .await?;
        let mut upserts = Self {
            table: Arc::new(table),
            expected: BTreeMap::new(),
        };
        upserts.write(0..2400, 0).await?;
        if inline_rows {
            upserts.write(2400..2403, 0).await?;
        }
        for i in 0..8 {
            upserts.write(i * 300..(i + 1) * 300, 1).await?;
        }
        Ok(upserts)
    }

    async fn stage(&mut self, ids: Range<i64>, value: i64) -> TestResult<CayenneCdcWrite> {
        let values = Int64Array::from(vec![value; ids.clone().count()]);
        let batch = RecordBatch::try_new(
            self.table.table_schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone())),
                Arc::new(values),
            ],
        )?;
        let staged = self
            .table
            .write_cdc_append_stream(
                common::single_batch_stream(batch),
                &SessionContext::new().task_ctx(),
            )
            .await?;
        self.expected.extend(ids.map(|id| (id, value)));
        Ok(staged)
    }

    async fn write(&mut self, ids: Range<i64>, value: i64) -> TestResult {
        self.stage(ids, value).await?.finish().await?;
        Ok(())
    }

    fn bake(&self) -> JoinHandle<cayenne::provider::Result<bool>> {
        let table = Arc::clone(&self.table);
        tokio::spawn(async move { table.bake_seq_prefix_protected_snapshots().await })
    }

    async fn assert_rows(&self) -> TestResult {
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::clone(&self.table) as _)?;
        let batches = ctx
            .sql("SELECT id, value FROM t ORDER BY id, value")
            .await?
            .collect()
            .await?;
        let mut rows = Vec::new();
        for batch in &batches {
            let column = |i: usize| {
                let column = batch.column(i).as_any().downcast_ref::<Int64Array>();
                column.expect("int64").values().to_vec()
            };
            rows.extend(column(0).into_iter().zip(column(1)));
        }
        let expected: Vec<_> = self.expected.clone().into_iter().collect();
        if rows != expected {
            return Err(format!("{} rows for {} keys", rows.len(), expected.len()).into());
        }
        Ok(())
    }
}

/// `later`: the keys of the write that publishes first, inline when they are few.
async fn overtaken(fixture: TestFixture, later: Range<i64>, in_order: bool) -> TestResult {
    let mut upserts = Upserts::load(&fixture).await?;
    let staged = upserts.stage(300..600, 2).await?;
    if in_order {
        staged.finish().await?;
        upserts.write(later, 3).await?;
        assert!(upserts.bake().await??);
    } else {
        upserts.write(later, 3).await?;
        assert!(upserts.bake().await??);
        staged.finish().await?;
    }
    upserts.assert_rows().await
}

/// Some update is staged at every moment, and bakes still merge the older snapshots.
async fn never_without_a_staged_update(fixture: TestFixture) -> TestResult {
    let mut upserts = Upserts::load(&fixture).await?;
    let mut staged = VecDeque::new();
    let mut baked = 0;
    for round in 0..24 {
        let first = (round * 170) % 2100;
        staged.push_back(upserts.stage(first..first + 300, 10 + round).await?);
        if staged.len() > 2 {
            staged.pop_front().expect("one").finish().await?;
        }
        if round % 4 == 3 {
            baked += i32::from(upserts.bake().await??);
        }
    }
    for update in staged {
        update.finish().await?;
    }
    let table_id = &upserts.table.metadata().table_id;
    println!(
        "STEADY: {baked} of 6 bakes merged, {} snapshots and {} deletes left",
        fixture
            .catalog
            .get_all_snapshot_sequences(table_id)
            .await?
            .len(),
        upserts.table.deletion_index_len(),
    );
    assert_eq!(baked, 6, "every bake merges");
    upserts.assert_rows().await
}

/// 150 tables, each with one bake beside a random order of overlapping updates.
/// Staged updates publish oldest first; the other writes publish at once, so they
/// can overtake a staged one.
async fn random_orders(_: TestFixture) -> TestResult {
    let (mut wrong, mut baked, tables) = (Vec::new(), 0, 150_u64);
    for seed in 0..tables {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut rand = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            i64::try_from(x % n).expect("small")
        };
        let fixture = TestFixture::new(BackendType::ObjectNative).await?;
        let mut upserts = Upserts::load_with(&fixture, true).await?;
        let mut staged = VecDeque::new();
        let bake_at = rand(12);
        let mut running = None;
        for step in 0..12 {
            if step == bake_at {
                running = Some(upserts.bake());
            }
            let value = 10 + step;
            match rand(4) {
                0 => upserts.write(600 + rand(100)..800, value).await?,
                1 => {
                    let one = rand(2400);
                    upserts.write(one..one + 1, value).await?;
                }
                _ => {
                    // One in three replaces an inline row too.
                    let first = if rand(3) == 0 { 2101 } else { rand(2000) };
                    staged.push_back(upserts.stage(first..first + 301, value).await?);
                }
            }
            // The bake ends, or waits for a staged write, before the next step.
            if let Some(running) = &running {
                for _ in 0..60 {
                    if running.is_finished() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            if staged.len() > 2 {
                staged.pop_front().expect("one").finish().await?;
            }
        }
        for write in staged {
            write.finish().await?;
        }
        baked += i32::from(running.expect("a bake").await??);
        if let Err(error) = upserts.assert_rows().await {
            wrong.push(format!("seed {seed}: {error}"));
        }
    }
    println!(
        "{} of {tables} tables wrong, {baked} baked: {wrong:?}",
        wrong.len()
    );
    assert_eq!(baked, 150, "every bake runs");
    assert!(
        wrong.is_empty(),
        "{} of {tables} tables are wrong: {wrong:?}",
        wrong.len()
    );
    Ok(())
}

#[test]
fn random_orders_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, random_orders)
}

#[test]
fn overtaken_by_a_small_inline_write_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |f| overtaken(f, 605..606, false))
}

#[test]
fn overtaken_by_a_large_write_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |f| overtaken(f, 600..900, false))
}

/// Control: the staged update publishes before the later write and the bake.
#[test]
fn in_order_control_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |f| overtaken(f, 605..606, true))
}

#[test]
fn a_steady_stream_of_staged_updates_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, never_without_a_staged_update)
}
