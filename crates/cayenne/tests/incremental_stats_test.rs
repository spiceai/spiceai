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

#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]
#![allow(clippy::cast_precision_loss)]

//! End-to-end tests for incrementally-maintained executor statistics: live
//! `num_rows` nets supersedes under upsert (not the sum of inserts), and
//! per-integer-column NDV (distinct-count) sketches are populated and reasonably
//! accurate — both surfaced via `CayenneTableProvider::optimizer_table_statistics()`
//! and `DataFusion`'s `TableProvider::statistics()` optimizer metadata hook.

use crate::common;

use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};

use datafusion::common::stats::Precision;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};

test_on_data_store!(test_live_num_rows_and_ndv_under_upsert);

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
    ]))
}

/// Build a batch with `id` in `[start, start+count)` and `val = id * mult`.
fn batch(start: i64, count: i64, mult: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + count).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * mult).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .expect("batch")
}

fn distinct_count(stats: &datafusion::common::Statistics, col: usize) -> Option<usize> {
    match stats.column_statistics[col].distinct_count {
        Precision::Exact(n) | Precision::Inexact(n) => Some(n),
        Precision::Absent => None,
    }
}

fn table_provider_statistics(table: &CayenneTableProvider) -> datafusion::common::Statistics {
    datafusion::datasource::TableProvider::statistics(table)
        .expect("table provider statistics present")
}

fn assert_within(actual: usize, expected: usize, rel: f64, what: &str) {
    let diff = (actual as f64 - expected as f64).abs();
    assert!(
        diff <= rel * expected as f64,
        "{what}: {actual} not within {}% of {expected}",
        rel * 100.0
    );
}

async fn count_star(ctx: &SessionContext, table: &str) -> usize {
    let results = ctx
        .sql(&format!("SELECT COUNT(*) AS c FROM {table}"))
        .await
        .expect("count")
        .collect()
        .await
        .expect("collect");
    let col = results[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count col");
    usize::try_from(col.value(0)).unwrap_or(0)
}

async fn test_live_num_rows_and_ndv_under_upsert(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let table = fixture
        .data_store
        .create(
            catalog,
            ctx.runtime_env(),
            CreateTableOptions {
                table_name: "inc_stats".to_string(),
                schema: schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: fixture.data_store.base_path("inc_stats"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
        )
        .await?;
    let table = Arc::new(table);
    ctx.register_table(
        "inc_stats",
        Arc::clone(&table) as Arc<dyn datafusion::datasource::TableProvider>,
    )?;

    // 1. Insert 2000 distinct ids -> num_rows == 2000, NDV(id) ~ 2000.
    common::insert_batch(&table, batch(1, 2000, 10)).await?;
    table.flush_pending_maintenance().await?;
    // NDV is computed lazily — folded only when rows spill from the in-memory
    // inline tier to a persisted Vortex file. Spill the inline memtable before
    // every NDV assertion so small inline inserts/upserts (steps 2-3, ≤ the
    // inline cap) contribute their distinct counts. (Step 1's 2000 rows exceed
    // the inline cap and take the staged file path, which already folds NDV, so
    // this is a no-op here.) `num_rows` is unaffected by the fold timing.
    table.checkpoint_inlined_data().await?;
    // The flush leaves its rows' sketches to the maintenance pass.
    table.flush_pending_maintenance().await?;

    let stats = table
        .optimizer_table_statistics()
        .expect("stats present after insert");
    let table_provider_stats = table_provider_statistics(table.as_ref());
    assert_eq!(
        stats.num_rows.get_value().copied(),
        Some(2000),
        "after first insert, live num_rows should be 2000"
    );
    assert_eq!(
        table_provider_stats.num_rows.get_value().copied(),
        Some(2000),
        "TableProvider::statistics should expose live num_rows after insert"
    );
    assert_within(
        distinct_count(&stats, 0).expect("id NDV"),
        2000,
        0.10,
        "id NDV after insert",
    );
    assert_within(
        distinct_count(&table_provider_stats, 0).expect("id TableProvider NDV"),
        2000,
        0.10,
        "id NDV from TableProvider::statistics after insert",
    );
    assert_within(
        distinct_count(&stats, 1).expect("val NDV"),
        2000,
        0.10,
        "val NDV after insert",
    );

    // 2. Upsert ids 1..=1000 (supersede 1000 existing rows). Live count must
    //    stay 2000 — inserted (1000) - superseded (1000) = 0 net — NOT 3000.
    common::insert_batch(&table, batch(1, 1000, 100)).await?;
    table.flush_pending_maintenance().await?;
    // Spill the inline upsert so its (unchanged id set, new vals) reaches NDV.
    table.checkpoint_inlined_data().await?;
    // The flush leaves its rows' sketches to the maintenance pass.
    table.flush_pending_maintenance().await?;

    assert_eq!(
        count_star(&ctx, "inc_stats").await,
        2000,
        "COUNT(*) after upsert"
    );
    let stats = table
        .optimizer_table_statistics()
        .expect("stats after upsert");
    let table_provider_stats = table_provider_statistics(table.as_ref());
    assert_eq!(
        stats.num_rows.get_value().copied(),
        Some(2000),
        "live num_rows must net supersedes (stay 2000, not grow to 3000)"
    );
    assert_eq!(
        table_provider_stats.num_rows.get_value().copied(),
        Some(2000),
        "TableProvider::statistics live num_rows must net supersedes"
    );
    // No new distinct ids were introduced by the upsert.
    assert_within(
        distinct_count(&stats, 0).expect("id NDV"),
        2000,
        0.10,
        "id NDV after upsert",
    );

    // 3. Insert 1000 brand-new ids -> num_rows == 3000, NDV(id) ~ 3000.
    common::insert_batch(&table, batch(2001, 1000, 10)).await?;
    table.flush_pending_maintenance().await?;
    // Spill the 1000 brand-new inline ids so they are sketched into NDV.
    table.checkpoint_inlined_data().await?;
    // The flush leaves its rows' sketches to the maintenance pass.
    table.flush_pending_maintenance().await?;

    assert_eq!(
        count_star(&ctx, "inc_stats").await,
        3000,
        "COUNT(*) after new insert"
    );
    let stats = table
        .optimizer_table_statistics()
        .expect("stats after new insert");
    let table_provider_stats = table_provider_statistics(table.as_ref());
    assert_eq!(
        stats.num_rows.get_value().copied(),
        Some(3000),
        "live num_rows after inserting 1000 new ids"
    );
    assert_eq!(
        table_provider_stats.num_rows.get_value().copied(),
        Some(3000),
        "TableProvider::statistics should expose live num_rows after new insert"
    );
    assert_within(
        distinct_count(&stats, 0).expect("id NDV"),
        3000,
        0.10,
        "id NDV after new insert",
    );
    assert_within(
        distinct_count(&table_provider_stats, 0).expect("id TableProvider NDV"),
        3000,
        0.10,
        "id NDV from TableProvider::statistics after new insert",
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// Regression tests for inline num_rows double-counting (40a6ffa3dd)
// ---------------------------------------------------------------------------
//
// `add_inlined_rows_to_statistics` in `cached_table_statistics_for_optimizer`
// folded `inlined_row_count` into the optimizer's `num_rows`, but `num_rows`
// was already updated via `live_rows_delta` through `schedule_post_write_maintenance`
// on the inline write path — double-counting every inline row.
//
// Test A: inline upsert superseding file-backed rows — `live_rows_delta` is 0
//         but `inlined_row_count` grew, so `num_rows` overcounted.
// Test B: fresh inline insert (no supersedes) — `live_rows_delta` is N and
//         `inlined_row_count` also grew by N, so `num_rows` overcounted by N.

test_on_data_store!(test_inline_upsert_superseding_file_rows);
test_on_data_store!(test_fresh_inline_after_staged_no_double_count);

/// Regression test A: an inline upsert that supersedes file-backed rows
/// must not inflate `num_rows` — `live_rows_delta` nets the supersedes.
async fn test_inline_upsert_superseding_file_rows(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let table = fixture
        .data_store
        .create(
            catalog,
            ctx.runtime_env(),
            CreateTableOptions {
                table_name: "upsert_file_supersede".to_string(),
                schema: schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: fixture.data_store.base_path("upsert_file_supersede"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
        )
        .await?;
    let table = Arc::new(table);
    ctx.register_table(
        "upsert_file_supersede",
        Arc::clone(&table) as Arc<dyn datafusion::datasource::TableProvider>,
    )?;

    // 1. Insert 2000 rows — exceeds DEFAULT_INLINE_MAX_ROWS (1024) → staged path.
    common::insert_batch(&table, batch(1, 2000, 10)).await?;
    table.flush_pending_maintenance().await?;

    let stats = table
        .optimizer_table_statistics()
        .expect("stats after staged insert");
    assert_eq!(stats.num_rows.get_value().copied(), Some(2000));

    // 2. Upsert 500 rows (ids 1..=500) — fits inline (500 ≤ 1024),
    //    supersedes 500 FILE-BACKED rows. Net delta = 0.
    common::insert_batch(&table, batch(1, 500, 100)).await?;
    table.flush_pending_maintenance().await?;

    assert_eq!(
        count_star(&ctx, "upsert_file_supersede").await,
        2000,
        "COUNT(*) must stay 2000 after upsert"
    );
    let stats = table
        .optimizer_table_statistics()
        .expect("stats after inline upsert");
    assert_eq!(
        stats.num_rows.get_value().copied(),
        Some(2000),
        "num_rows must stay 2000 — inline upsert supersedes must be netted"
    );

    Ok(())
}

/// Regression test B: a fresh inline insert (no supersedes) after a
/// staged insert must not double-count the new rows.
async fn test_fresh_inline_after_staged_no_double_count(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let table = fixture
        .data_store
        .create(
            catalog,
            ctx.runtime_env(),
            CreateTableOptions {
                table_name: "fresh_inline_no_dbl".to_string(),
                schema: schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: fixture.data_store.base_path("fresh_inline_no_dbl"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
        )
        .await?;
    let table = Arc::new(table);
    ctx.register_table(
        "fresh_inline_no_dbl",
        Arc::clone(&table) as Arc<dyn datafusion::datasource::TableProvider>,
    )?;

    // 1. Insert 2000 rows — staged path.
    common::insert_batch(&table, batch(1, 2000, 10)).await?;
    table.flush_pending_maintenance().await?;

    let stats = table
        .optimizer_table_statistics()
        .expect("stats after staged insert");
    assert_eq!(stats.num_rows.get_value().copied(), Some(2000));

    // 2. Insert 200 brand-new rows (ids 2001..=2200) — fits inline (200 ≤ 1024),
    //    no supersedes. num_rows must be 2200, not 2400.
    common::insert_batch(&table, batch(2001, 200, 10)).await?;
    table.flush_pending_maintenance().await?;

    assert_eq!(
        count_star(&ctx, "fresh_inline_no_dbl").await,
        2200,
        "COUNT(*) must be 2200"
    );
    let stats = table
        .optimizer_table_statistics()
        .expect("stats after fresh inline insert");
    assert_eq!(
        stats.num_rows.get_value().copied(),
        Some(2200),
        "num_rows must be 2200 — fresh inline insert must not be double-counted"
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// A column widened in place keeps the whole-table statistics
// ---------------------------------------------------------------------------
//
// Widening `x` from `Float32` to `Float64` leaves the persisted aggregate encoded
// at the old width. The statistics must still describe every row afterwards: the
// rows written before the widening and those written after it, before and after
// the table is opened again. The expected values are the rows the test writes.
// Each way a stored schema widens is covered: a live table's evolution, the
// catalog's update before the table opens (how the runtime widens a dataset when
// it starts), and the table's own evolution as it opens.

macro_rules! widened_float_statistics_tests {
    ($($name:ident: $backend:ident, $widening:ident;)*) => {$(
        #[test]
        fn $name() -> Result<(), String> {
            common::run_with_backend_blocking(common::BackendType::$backend, |fixture| {
                widened_float_statistics(fixture, Widening::$widening)
            })
        }
    )*};
}

widened_float_statistics_tests! {
    a_float_column_widened_live_keeps_the_table_statistics_sqlite: Sqlite, Live;
    a_float_column_widened_live_keeps_the_table_statistics_object_native: ObjectNative, Live;
    a_float_column_widened_by_the_catalog_keeps_the_table_statistics_sqlite: Sqlite, Catalog;
    a_float_column_widened_by_the_catalog_keeps_the_table_statistics_object_native: ObjectNative, Catalog;
    a_float_column_widened_at_open_keeps_the_table_statistics_sqlite: Sqlite, Open;
    a_float_column_widened_at_open_keeps_the_table_statistics_object_native: ObjectNative, Open;
}

fn float_schema(x: DataType) -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", x, true),
    ]))
}

/// The table's whole-table statistics for `x` and its row count, as
/// `(min, max, num_rows)`.
fn x_statistics(
    stats: &datafusion::common::Statistics,
) -> (
    Precision<datafusion::common::ScalarValue>,
    Precision<datafusion::common::ScalarValue>,
    Precision<usize>,
) {
    let x = &stats.column_statistics[1];
    (x.min_value.clone(), x.max_value.clone(), stats.num_rows)
}

/// `MIN(x)`, `MAX(x)`, `SUM(x)` and `COUNT(*)`, answered by a query.
async fn x_aggregates(
    ctx: &SessionContext,
    table: &str,
) -> Result<(f64, f64, f64, i64), Box<dyn std::error::Error>> {
    let batches = ctx
        .sql(&format!(
            "SELECT MIN(x), MAX(x), SUM(x), COUNT(*) FROM {table}"
        ))
        .await?
        .collect()
        .await?;
    let batch = batches.first().ok_or("one row")?;
    let float = |index: usize| -> Result<f64, Box<dyn std::error::Error>> {
        Ok(batch
            .column(index)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .ok_or("a Float64 aggregate")?
            .value(0))
    };
    let count = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("an Int64 count")?
        .value(0);
    Ok((float(0)?, float(1)?, float(2)?, count))
}

/// Checks the statistics and a query of `table` against every row written:
/// `x` in {1.5, 2.5, 100.25, -7.0, 3.0}.
async fn assert_describes_every_row(
    table: &CayenneTableProvider,
    ctx: &SessionContext,
    name: &str,
    context: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    use datafusion::common::ScalarValue;
    assert_eq!(
        x_aggregates(ctx, name).await?,
        (-7.0, 100.25, 100.25, 5),
        "{context}: MIN, MAX, SUM and COUNT of every row"
    );
    let stats = table
        .optimizer_table_statistics()
        .ok_or_else(|| format!("{context}: the table keeps its statistics"))?;
    let (min, max, rows) = x_statistics(&stats);
    assert_eq!(
        min.get_value(),
        Some(&ScalarValue::Float64(Some(-7.0))),
        "{context}: minimum of x over every row ({min:?})"
    );
    assert_eq!(
        max.get_value(),
        Some(&ScalarValue::Float64(Some(100.25))),
        "{context}: maximum of x over every row ({max:?})"
    );
    assert_eq!(
        rows.get_value(),
        Some(&5),
        "{context}: row count ({rows:?})"
    );
    Ok(())
}

/// How a test widens the stored schema.
#[derive(Clone, Copy, Debug)]
enum Widening {
    /// `CayenneTableProvider::evolve_schema_live` on the open table.
    Live,
    /// `MetadataCatalog::update_table_schema` with the table closed, then opened.
    Catalog,
    /// Opened with the wider schema under `SchemaEvolutionMode::Widen`.
    Open,
}

async fn widened_float_statistics(
    fixture: common::TestFixture,
    widening: Widening,
) -> Result<(), Box<dyn std::error::Error>> {
    use arrow::array::{Float32Array, Float64Array};
    use cayenne::metadata::SchemaEvolutionMode;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::TableProvider;

    let narrow = float_schema(DataType::Float32);
    let wide = float_schema(DataType::Float64);
    let files_only = VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        inline_max_buffer_bytes: 0,
        ..VortexConfig::default()
    };
    let catalog = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let mut names = Vec::new();
    for (layout, config) in [("files", files_only), ("inline", VortexConfig::default())] {
        {
            let name = format!("widened_float_{layout}");
            let context = format!("{layout}, {widening:?}");
            let options = |schema: &Arc<Schema>, schema_evolution| CreateTableOptions {
                table_name: name.clone(),
                schema: Arc::clone(schema),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: fixture.data_store.base_path(&name),
                partition_column: None,
                vortex_config: VortexConfig {
                    schema_evolution,
                    ..config.clone()
                },
            };
            let ctx = SessionContext::new();
            let mut table = Arc::new(
                fixture
                    .data_store
                    .create_with(
                        Arc::clone(&catalog),
                        ctx.runtime_env(),
                        options(&narrow, SchemaEvolutionMode::Disabled),
                        cayenne::CayenneTableProviderBuilder::private_to_this_instance,
                    )
                    .await?,
            );
            ctx.register_table(&name, Arc::clone(&table) as Arc<dyn TableProvider>)?;

            common::insert_batch(
                &table,
                RecordBatch::try_new(
                    Arc::clone(&narrow),
                    vec![
                        Arc::new(Int64Array::from(vec![1, 2, 3])),
                        Arc::new(Float32Array::from(vec![1.5, 2.5, 100.25])),
                    ],
                )?,
            )
            .await?;
            settle(&table).await?;
            let stats = table
                .optimizer_table_statistics()
                .ok_or_else(|| format!("{context}: statistics before the widening"))?;
            assert_eq!(
                x_statistics(&stats).1.get_value(),
                Some(&ScalarValue::Float32(Some(100.25))),
                "{context}: the aggregate holds x before the widening, or this test proves nothing"
            );

            let plan = match arrow_tools::schema_evolution::classify(
                &narrow,
                &wide,
                &arrow_tools::schema_evolution::EvolutionContext {
                    constraint_columns: &[],
                },
            ) {
                arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) => plan,
                other => return Err(format!("expected a widening, got {other:?}").into()),
            };
            match widening {
                Widening::Live => table.evolve_schema_live(&plan).await?,
                Widening::Catalog | Widening::Open => {
                    table.drain_in_flight_maintenance().await?;
                    ctx.deregister_table(&name)?;
                    drop(table);
                    let reopened = if matches!(widening, Widening::Catalog) {
                        let table_id = catalog.get_table(&name).await?.table_id;
                        catalog
                            .update_table_schema(&table_id, &plan.evolved_schema)
                            .await?;
                        fixture
                            .data_store
                            .open_with(
                                Arc::clone(&catalog),
                                ctx.runtime_env(),
                                &name,
                                cayenne::CayenneTableProviderBuilder::private_to_this_instance,
                            )
                            .await?
                    } else {
                        fixture
                            .data_store
                            .create_with(
                                Arc::clone(&catalog),
                                ctx.runtime_env(),
                                options(&wide, SchemaEvolutionMode::Widen),
                                cayenne::CayenneTableProviderBuilder::private_to_this_instance,
                            )
                            .await?
                    };
                    assert_eq!(
                        reopened.schema().as_ref(),
                        wide.as_ref(),
                        "{context}: the table opens at the widened schema"
                    );
                    table = Arc::new(reopened);
                    ctx.register_table(&name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
                }
            }

            common::insert_batch(
                &table,
                RecordBatch::try_new(
                    Arc::clone(&wide),
                    vec![
                        Arc::new(Int64Array::from(vec![4, 5])),
                        Arc::new(Float64Array::from(vec![-7.0, 3.0])),
                    ],
                )?,
            )
            .await?;
            settle(&table).await?;
            assert_describes_every_row(&table, &ctx, &name, &format!("{context}, live")).await?;
            table.drain_in_flight_maintenance().await?;
            names.push(name);
        }
    }

    // Opened again from one fresh catalog handle, as a restarted instance does, once
    // the test is done with the fixture's own: on the object-native backend the
    // fresh handle takes the location's registry over.
    let catalog = common::fixture_catalog(fixture.connection_string()).await?;
    catalog.init().await?;
    for name in names {
        let ctx = SessionContext::new();
        let reopened = Arc::new(
            fixture
                .data_store
                .open_with(
                    Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                    ctx.runtime_env(),
                    &name,
                    cayenne::CayenneTableProviderBuilder::private_to_this_instance,
                )
                .await?,
        );
        ctx.register_table(&name, Arc::clone(&reopened) as Arc<dyn TableProvider>)?;
        assert_describes_every_row(&reopened, &ctx, &name, &format!("{name}, reopened")).await?;
    }
    Ok(())
}

/// Writes `table`'s pending rows and statistics through to the catalog.
async fn settle(table: &CayenneTableProvider) -> Result<(), Box<dyn std::error::Error>> {
    table.flush_pending_maintenance().await?;
    table.checkpoint_inlined_data().await?;
    table.flush_pending_maintenance().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Statistics an earlier build left at a column's old type
// ---------------------------------------------------------------------------
//
// A build that widened `x` without restating the table's statistics left them
// encoded at `Float32` under a `Float64` schema, where they do not decode. The
// next write cannot merge into them. Whatever the statistics then claim about
// `x` must still bound every row: the ones that write added, and the stored
// ones the old statistics described. The expected values are the rows written.

#[test]
fn statistics_left_at_a_column_s_old_type_bound_every_row_after_a_write_sqlite()
-> Result<(), String> {
    common::run_with_backend_blocking(common::BackendType::Sqlite, unmergeable_statistics)
}

#[test]
fn statistics_left_at_a_column_s_old_type_bound_every_row_after_a_write_object_native()
-> Result<(), String> {
    common::run_with_backend_blocking(common::BackendType::ObjectNative, unmergeable_statistics)
}

/// Checks a query of `table` against the rows written, and that whatever bounds
/// the statistics claim for `x` hold every one of them: `x` from `lo` to `hi` over
/// `rows` rows.
async fn assert_bounds_hold_every_row(
    table: &CayenneTableProvider,
    ctx: &SessionContext,
    name: &str,
    (lo, hi, sum, rows): (f64, f64, f64, i64),
    context: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    use datafusion::common::ScalarValue;
    use std::cmp::Ordering;
    assert_eq!(
        x_aggregates(ctx, name).await?,
        (lo, hi, sum, rows),
        "{context}: MIN, MAX, SUM and COUNT of every row"
    );
    let stats = table
        .optimizer_table_statistics()
        .ok_or_else(|| format!("{context}: the table serves statistics"))?;
    let (min, max, counted) = x_statistics(&stats);
    assert_eq!(
        counted.get_value(),
        Some(&usize::try_from(rows)?),
        "{context}: row count ({counted:?})"
    );
    let compare =
        |bound: &ScalarValue, value: f64| bound.partial_cmp(&ScalarValue::Float64(Some(value)));
    if let Some(min) = min.get_value() {
        assert!(
            matches!(compare(min, lo), Some(Ordering::Less | Ordering::Equal)),
            "{context}: a minimum of x ({min:?}) above {lo}"
        );
    }
    if let Some(max) = max.get_value() {
        assert!(
            matches!(compare(max, hi), Some(Ordering::Greater | Ordering::Equal)),
            "{context}: a maximum of x ({max:?}) below {hi}"
        );
    }
    Ok(())
}

async fn unmergeable_statistics(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    use arrow::array::{Float32Array, Float64Array};
    use datafusion::datasource::TableProvider;

    let narrow = float_schema(DataType::Float32);
    let wide = float_schema(DataType::Float64);
    let name = "unmergeable_float";
    let catalog = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let files_only = VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        inline_max_buffer_bytes: 0,
        ..VortexConfig::default()
    };
    let ctx = SessionContext::new();
    let table = fixture
        .data_store
        .create_with(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&narrow),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: files_only,
            },
            cayenne::CayenneTableProviderBuilder::private_to_this_instance,
        )
        .await?;
    common::insert_batch(
        &table,
        RecordBatch::try_new(
            Arc::clone(&narrow),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Float32Array::from(vec![1.5, 2.5, 100.25])),
            ],
        )?,
    )
    .await?;
    settle(&table).await?;
    table.drain_in_flight_maintenance().await?;
    drop(table);

    // Widened, then the statistics put back as they were recorded at `Float32`.
    let table_id = catalog.get_table(name).await?.table_id;
    let narrow_record = catalog
        .get_table_statistics(&table_id)
        .await?
        .ok_or("the table recorded statistics")?;
    catalog.update_table_schema(&table_id, &wide).await?;
    catalog.upsert_table_statistics(&narrow_record).await?;

    let open = |catalog: Arc<dyn MetadataCatalog>, ctx: &SessionContext| {
        let runtime_env = ctx.runtime_env();
        let data_store = &fixture.data_store;
        async move {
            data_store
                .open_with(
                    catalog,
                    runtime_env,
                    name,
                    cayenne::CayenneTableProviderBuilder::private_to_this_instance,
                )
                .await
        }
    };
    let table = Arc::new(open(Arc::clone(&catalog), &ctx).await?);
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    assert!(
        table
            .optimizer_table_statistics()
            .is_none_or(|stats| x_statistics(&stats).1.get_value().is_none()),
        "precondition: the statistics left at Float32 do not decode at Float64, or this test proves nothing"
    );

    let append = |ids: Vec<i64>, xs: Vec<f64>| {
        RecordBatch::try_new(
            Arc::clone(&wide),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Float64Array::from(xs)),
            ],
        )
    };
    common::insert_batch(&table, append(vec![4, 5], vec![-7.0, 3.0])?).await?;
    settle(&table).await?;
    let five = (-7.0, 100.25, 100.25, 5);
    assert_bounds_hold_every_row(&table, &ctx, name, five, "first write").await?;

    // The record that write left takes the next one.
    common::insert_batch(&table, append(vec![6], vec![50.5])?).await?;
    settle(&table).await?;
    let six = (-7.0, 100.25, 150.75, 6);
    assert_bounds_hold_every_row(&table, &ctx, name, six, "second write").await?;
    table.drain_in_flight_maintenance().await?;

    // Opened again from a fresh catalog handle, as a restarted instance does.
    let catalog = common::fixture_catalog(fixture.connection_string()).await?;
    catalog.init().await?;
    let ctx = SessionContext::new();
    let reopened = Arc::new(open(catalog as Arc<dyn MetadataCatalog>, &ctx).await?);
    ctx.register_table(name, Arc::clone(&reopened) as Arc<dyn TableProvider>)?;
    assert_bounds_hold_every_row(&reopened, &ctx, name, six, "reopened").await?;
    Ok(())
}
