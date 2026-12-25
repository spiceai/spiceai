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

//! A point lookup reads the rows a table holds in memory in one partition.
//!
//! A selective scan builds its in-memory branch with one partition. Once that
//! branch holds more rows than one batch, the distribution rule would split
//! its source over the session's partitions, or put a round-robin repartition
//! under its filter, and every lookup would start that many tasks. These tests
//! plan a lookup over such a table, with its rows inline and with its rows in
//! the memory tier, and read the branch back from the plan.

use crate::common;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionConfig, SessionContext};
use std::sync::Arc;

type TestResult = Result<(), Box<dyn std::error::Error>>;

test_on_data_store!(point_lookup_reads_one_large_in_memory_write_in_one_partition);
test_on_data_store!(point_lookup_reads_several_in_memory_writes_in_one_partition);
test_on_data_store!(point_lookup_reads_the_memory_tier_in_one_partition);

/// More partitions than one, and the same on every host.
const TARGET_PARTITIONS: usize = 8;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]))
}

/// `count` rows whose ids start at `first` and go up by `step`, each
/// `(id, id * 10)`.
fn rows(first: i64, count: i64, step: i64) -> RecordBatch {
    let ids: Vec<i64> = (0..count).map(|row| first + row * step).collect();
    let vals: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .expect("rows match the schema")
}

/// Where a table's writes stay in memory. A scan builds one branch for each.
#[derive(Clone, Copy)]
enum Held {
    /// Inline, in a table that writes files: nothing here reaches a flush cap.
    Inline,
    /// In the memory tier of a `mode: memory` table.
    MemoryTier,
}

/// A table keyed by `id` whose writes stay in memory, where `held` says, and
/// which no scheduler compacts.
async fn create_table(
    fixture: &common::TestFixture,
    name: &str,
    held: Held,
) -> Result<(Arc<CayenneTableProvider>, SessionContext, String), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_target_partitions(TARGET_PARTITIONS),
    );
    let vortex_config = match held {
        Held::Inline => VortexConfig {
            inline_max_rows: 100_000,
            inline_max_bytes: 256 * 1024 * 1024,
            inline_max_buffer_bytes: 256 * 1024 * 1024,
            inline_flush_max_rows: 10_000_000,
            inline_flush_max_segments: 4096,
            inline_flush_max_bytes: 1024 * 1024 * 1024,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
        Held::MemoryTier => common::lookup_index::memory_mode_config(),
    };
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    primary_key: vec!["id".to_string()],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(name),
                    partition_column: None,
                    vortex_config,
                },
                |builder| builder,
            )
            .await?,
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let table_id = fixture.catalog.get_table(name).await?.table_id;
    Ok((table, ctx, table_id))
}

/// The physical plan of `sql`, one node a line.
async fn plan_of(ctx: &SessionContext, sql: &str) -> Result<String, Box<dyn std::error::Error>> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    Ok(displayable(plan.as_ref()).indent(true).to_string())
}

/// The `(id, val)` rows `sql` returns, in `id` order.
async fn id_val_rows(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Vec<(i64, i64)>, Box<dyn std::error::Error>> {
    let mut found = Vec::new();
    for batch in ctx.sql(sql).await?.collect().await? {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("id is not Int64")?;
        let vals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("val is not Int64")?;
        found.extend((0..batch.num_rows()).map(|row| (ids.value(row), vals.value(row))));
    }
    found.sort_unstable();
    Ok(found)
}

/// Plans and runs a lookup by key over `table`, which holds `total` rows in
/// memory, and checks that its in-memory branch is read in one partition.
async fn assert_lookup_reads_one_partition(
    fixture: &common::TestFixture,
    ctx: &SessionContext,
    table: &str,
    table_id: &str,
    total: i64,
    held: Held,
) -> TestResult {
    let inline = fixture.catalog.get_inlined_data_count(table_id).await?;
    match held {
        Held::Inline => assert_eq!(inline, total, "every row is held inline"),
        Held::MemoryTier => assert_eq!(inline, 0, "a `mode: memory` table holds no row inline"),
    }

    let lookup = format!("SELECT id, val FROM {table} WHERE id = 4242");
    let plan = plan_of(ctx, &lookup).await?;
    let in_memory: Vec<&str> = plan
        .lines()
        .filter(|line| line.contains("partition_sizes="))
        .collect();
    assert_eq!(
        in_memory.len(),
        1,
        "the lookup reads one in-memory source:\n{plan}"
    );
    assert!(
        in_memory[0].contains("DataSourceExec: partitions=1,"),
        "the lookup's in-memory source was split over partitions:\n{plan}"
    );
    assert!(
        !plan.contains("RepartitionExec"),
        "the lookup repartitions rows it holds in memory:\n{plan}"
    );
    assert!(
        plan.contains("SelectiveFilterExec: id@0 = 4242"),
        "the lookup's in-memory rows are filtered by its key:\n{plan}"
    );
    assert_eq!(id_val_rows(ctx, &lookup).await?, vec![(4242, 42420)]);

    // A sort over the lookup stays above its filter, where it is above the
    // stock one: sorted under the filter, every row held in memory would be
    // sorted before the filter drops all but the key's.
    let ordered = format!("SELECT id, val FROM {table} WHERE id = 4242 ORDER BY val");
    let plan = plan_of(ctx, &ordered).await?;
    let nodes: Vec<&str> = plan.lines().map(str::trim_start).collect();
    let sort = nodes.iter().position(|node| node.starts_with("SortExec"));
    let filter = nodes
        .iter()
        .position(|node| node.starts_with("SelectiveFilterExec: id@0 = 4242"));
    assert!(
        matches!((sort, filter), (Some(sort), Some(filter)) if sort < filter),
        "the lookup's rows are sorted before they are filtered:\n{plan}"
    );
    assert_eq!(id_val_rows(ctx, &ordered).await?, vec![(4242, 42420)]);

    // A scan that is not selective keeps the stock filter, which the
    // distribution rule may feed from every partition.
    let wide = format!("SELECT id, val FROM {table} WHERE val >= 122860");
    let plan = plan_of(ctx, &wide).await?;
    assert!(
        plan.contains("FilterExec: val@1 >= 122860") && !plan.contains("SelectiveFilterExec"),
        "a scan that is not selective filters with the stock node:\n{plan}"
    );
    let expected: Vec<(i64, i64)> = (12286..total).map(|id| (id, id * 10)).collect();
    assert_eq!(id_val_rows(ctx, &wide).await?, expected);
    Ok(())
}

/// One write of more rows than a batch: the branch holds one batch.
async fn point_lookup_reads_one_large_in_memory_write_in_one_partition(
    fixture: common::TestFixture,
) -> TestResult {
    let (table, ctx, table_id) = create_table(&fixture, "lookup_one_write", Held::Inline).await?;
    common::insert_batch(&table, rows(0, 12_288, 1)).await?;
    assert_lookup_reads_one_partition(
        &fixture,
        &ctx,
        "lookup_one_write",
        &table_id,
        12_288,
        Held::Inline,
    )
    .await
}

/// Several writes that together hold more rows than a batch, each spanning
/// the looked-up key so that none is pruned: the branch holds several batches.
async fn point_lookup_reads_several_in_memory_writes_in_one_partition(
    fixture: common::TestFixture,
) -> TestResult {
    let (table, ctx, table_id) =
        create_table(&fixture, "lookup_three_writes", Held::Inline).await?;
    for first in [0, 1, 2] {
        common::insert_batch(&table, rows(first, 4096, 3)).await?;
    }
    assert_lookup_reads_one_partition(
        &fixture,
        &ctx,
        "lookup_three_writes",
        &table_id,
        12_288,
        Held::Inline,
    )
    .await
}

/// A `mode: memory` table, whose rows are in its memory tier: the other
/// in-memory branch a scan builds. Its writes span the looked-up key too.
async fn point_lookup_reads_the_memory_tier_in_one_partition(
    fixture: common::TestFixture,
) -> TestResult {
    let (table, ctx, table_id) =
        create_table(&fixture, "lookup_memory_tier", Held::MemoryTier).await?;
    for first in [0, 1, 2] {
        common::insert_batch(&table, rows(first, 4096, 3)).await?;
    }
    assert_lookup_reads_one_partition(
        &fixture,
        &ctx,
        "lookup_memory_tier",
        &table_id,
        12_288,
        Held::MemoryTier,
    )
    .await
}
