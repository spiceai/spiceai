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

//! Bakes and merges that run while an update is staged, after a later write
//! published (#18647).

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

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Pass {
    Bake,
    SizeTier,
}

struct Upserts {
    table: Arc<CayenneTableProvider>,
    expected: BTreeMap<i64, i64>,
}

impl Upserts {
    /// 2,400 keys, then eight updates that each replace 300 of them.
    async fn load(fixture: &TestFixture) -> TestResult<Self> {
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

    async fn run(&self, pass: Pass) -> TestResult<bool> {
        self.table.flush_pending_maintenance().await?;
        Ok(match pass {
            Pass::Bake => self.table.bake_seq_prefix_protected_snapshots().await?,
            Pass::SizeTier => self.table.compact_protected_snapshots_subset(64).await?,
        })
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
        assert_eq!(rows.len(), expected.len(), "rows");
        assert_eq!(rows, expected);
        Ok(())
    }
}

/// `later`: the keys of the write that publishes first, inline when they are few.
async fn overtaken(fixture: TestFixture, pass: Pass, later: Range<i64>) -> TestResult {
    let mut upserts = Upserts::load(&fixture).await?;
    let staged = upserts.stage(300..600, 2).await?;
    upserts.write(later, 3).await?;
    assert!(upserts.run(pass).await?, "{pass:?} merges");
    staged.finish().await?;
    upserts.assert_rows().await
}

/// Control: the staged update publishes before the later write.
async fn in_order(fixture: TestFixture, pass: Pass) -> TestResult {
    let mut upserts = Upserts::load(&fixture).await?;
    upserts.stage(300..600, 2).await?.finish().await?;
    upserts.write(605..606, 3).await?;
    assert!(upserts.run(pass).await?, "{pass:?} merges");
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
            baked += i32::from(upserts.run(Pass::Bake).await?);
        }
    }
    assert_eq!(baked, 6, "every bake merges");
    for update in staged {
        update.finish().await?;
    }
    upserts.assert_rows().await
}

#[test]
fn a_bake_beside_an_update_overtaken_by_an_inline_write() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| {
        overtaken(fixture, Pass::Bake, 605..606)
    })
}

#[test]
fn a_bake_beside_an_update_overtaken_by_a_write_of_files() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| {
        overtaken(fixture, Pass::Bake, 600..900)
    })
}

#[test]
fn a_size_tier_merge_beside_an_update_overtaken_by_an_inline_write() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| {
        overtaken(fixture, Pass::SizeTier, 605..606)
    })
}

#[test]
fn a_size_tier_merge_beside_an_update_overtaken_by_a_write_of_files() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| {
        overtaken(fixture, Pass::SizeTier, 600..900)
    })
}

#[test]
fn a_bake_after_updates_that_publish_in_order() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| {
        in_order(fixture, Pass::Bake)
    })
}

#[test]
fn a_size_tier_merge_after_updates_that_publish_in_order() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| {
        in_order(fixture, Pass::SizeTier)
    })
}

#[test]
fn bakes_merge_under_a_steady_stream_of_staged_updates() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, never_without_a_staged_update)
}
