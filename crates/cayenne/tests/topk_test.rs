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

//! Compare the complete ordered answer with a scan of the input batches. Each
//! timestamp occurs three times with identical payloads, so even a cutoff in
//! the middle of a tie has an unambiguous answer.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BinaryViewArray, Float64Array, Int64Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, TimestampNanosecondArray,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::optimizer_rules::CayenneDynamicFilterSharing;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNode;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::metrics::{Label, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{
    ExecutionPlan, StatisticsArgs, StatisticsContext, collect, displayable,
};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::source::DataSourceExec;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use runtime_datafusion::extension::bytes_processed::BytesProcessedPhysicalOptimizer;
use vortex_datafusion::VortexSource;
use vortex_datafusion::metrics::VortexMetricsFinder;

use crate::common::{self, BackendType, TestFixture};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const RECENT: &str = r#"SELECT "Body", tenant, timestamp, id FROM logs ORDER BY timestamp DESC NULLS LAST LIMIT 100"#;
const BATCH_SIZE: usize = 128;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("Body", DataType::Utf8, true),
        Field::new("tenant", DataType::Utf8, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
        Field::new("id", DataType::Int64, false),
        Field::new("attributes", DataType::Utf8View, true),
        Field::new("resource_attributes", DataType::LargeUtf8, false),
        Field::new("bin", DataType::Binary, false),
        Field::new("bin_view", DataType::BinaryView, false),
        Field::new("large_bin", DataType::LargeBinary, false),
        Field::new("score", DataType::Float64, false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("severity_text", DataType::Utf8, false),
    ]))
}

fn logs(start: i64, len: i64) -> TestResult<RecordBatch> {
    logs_with_ids((0..len).map(|i| start + i / 3))
}

fn logs_with_ids(ids: impl Iterator<Item = i64> + Clone) -> TestResult<RecordBatch> {
    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter(ids.clone().map(|id| {
                (id % 7 != 0).then(|| format!("event {id}: {}", "x".repeat(120)))
            }))),
            Arc::new(StringArray::from_iter_values(
                ids.clone()
                    .map(|id| if id % 5 == 0 { "other" } else { "prod" }),
            )),
            Arc::new(
                TimestampNanosecondArray::from_iter(ids.clone().map(|id| {
                    (id % 313 != 0).then_some(1_767_225_600_000_000_000 + id * 1_000_000_000)
                }))
                .with_timezone("UTC"),
            ),
            Arc::new(Int64Array::from_iter_values(ids.clone())),
            Arc::new(StringViewArray::from_iter(ids.clone().map(|id| {
                (id % 11 != 0).then(|| format!("long attribute {id}"))
            }))),
            Arc::new(LargeStringArray::from_iter_values(
                ids.clone().map(|id| format!("service {id}")),
            )),
            Arc::new(BinaryArray::from_iter_values(
                ids.clone().map(i64::to_le_bytes),
            )),
            Arc::new(BinaryViewArray::from_iter_values(
                ids.clone().map(i64::to_be_bytes),
            )),
            Arc::new(LargeBinaryArray::from_iter_values(
                ids.clone().map(|id| (!id).to_be_bytes()),
            )),
            Arc::new(Float64Array::from_iter_values(
                ids.clone().map(|id| if id % 2 == 0 { -0.0 } else { 0.0 }),
            )),
            Arc::new(StringArray::from_iter_values(
                ids.clone()
                    .map(|id| if id % 3 == 0 { "api" } else { "worker" }),
            )),
            Arc::new(StringArray::from_iter_values(ids.map(|id| {
                match id % 100 {
                    1 => "ERROR",
                    2 => "FATAL",
                    _ => "INFO",
                }
            }))),
        ],
    )?)
}

async fn create_table(
    fixture: &TestFixture,
    partitions: usize,
    primary_key: Vec<String>,
) -> TestResult<(SessionContext, Arc<CayenneTableProvider>)> {
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_config(
                SessionConfig::new()
                    .with_target_partitions(partitions)
                    .with_batch_size(BATCH_SIZE),
            )
            .with_default_features()
            .with_physical_optimizer_rule(Arc::new(CayenneDynamicFilterSharing::new()))
            .with_physical_optimizer_rule(Arc::new(SanityCheckPlan::new()))
            .build(),
    );
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: "logs".into(),
                    schema: schema(),
                    primary_key,
                    on_conflict: None,
                    base_path: fixture.data_store.base_path("logs"),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 100,
                        compaction_background_interval_ms: 0,
                        compaction_trigger_files: 1000,
                        dynamic_tuning: false,
                        ..VortexConfig::default()
                    },
                },
            )
            .await?,
    );
    table.init_scan_view_cache();
    ctx.register_table("logs", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    Ok((ctx, table))
}

async fn setup(
    fixture: &TestFixture,
    partitions: usize,
) -> TestResult<(SessionContext, Arc<CayenneTableProvider>, Vec<RecordBatch>)> {
    let (ctx, table) = create_table(fixture, partitions, vec![]).await?;
    let mut input = vec![];
    for start in [600, 0, 1800, 1200] {
        let batch = logs(start, 1800)?;
        assert_eq!(common::insert_batch(&table, batch.clone()).await?, 1800);
        input.push(batch);
    }
    Ok((ctx, table, input))
}

/// Like `AcceleratedTable`, expose the requested schema over the accelerator's
/// scan. Read the selected fields in storage order so a different public order
/// really does require the cast to move columns.
#[derive(Debug)]
struct AcceleratedScan {
    accelerator: Arc<CayenneTableProvider>,
    schema: SchemaRef,
}

impl AcceleratedScan {
    fn register(
        ctx: &SessionContext,
        accelerator: &Arc<CayenneTableProvider>,
        schema: SchemaRef,
    ) -> TestResult {
        ctx.deregister_table("logs")?;
        ctx.register_table(
            "logs",
            Arc::new(Self {
                accelerator: Arc::clone(accelerator),
                schema,
            }),
        )?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl TableProvider for AcceleratedScan {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        self.accelerator.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        self.accelerator.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let target = match projection {
            Some(indices) => Arc::new(self.schema.project(indices)?),
            None => self.schema(),
        };
        let columns = self
            .accelerator
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(i, field)| target.column_with_name(field.name()).map(|_| i))
            .collect();
        let input = self
            .accelerator
            .scan(state, Some(&columns), filters, limit)
            .await?;
        Ok(Arc::new(SchemaCastScanExec::new(input, target)))
    }
}

fn find<'a>(plan: &'a dyn ExecutionPlan, name: &str) -> Option<&'a dyn ExecutionPlan> {
    if plan.name() == name {
        return Some(plan);
    }
    plan.children()
        .into_iter()
        .find_map(|child| find(child.as_ref(), name))
}

async fn compare(
    ctx: &SessionContext,
    input: &[RecordBatch],
    sql: &str,
    optimized: bool,
) -> TestResult<usize> {
    let actual = ctx.sql(sql).await?.create_physical_plan().await?;
    compare_plan(ctx, input, sql, optimized, actual).await
}

async fn compare_plan(
    ctx: &SessionContext,
    input: &[RecordBatch],
    sql: &str,
    optimized: bool,
    actual: Arc<dyn ExecutionPlan>,
) -> TestResult<usize> {
    let reference = SessionContext::new();
    reference.register_table(
        "logs",
        Arc::new(MemTable::try_new(input[0].schema(), vec![input.to_vec()])?),
    )?;
    // The reference sorts every row, without a heap or threshold. All
    // statements here end with a single literal LIMIT.
    let (query, k) = sql.rsplit_once(" LIMIT ").expect("literal LIMIT");
    let expected = reference.sql(query).await?.create_physical_plan().await?;
    let plan = displayable(actual.as_ref()).indent(true).to_string();
    assert_eq!(actual.schema(), expected.schema(), "{sql}\n{plan}");
    let schema = expected.schema();
    let expected = concat_batches(&schema, &collect(expected, reference.task_ctx()).await?)?;
    let expected = expected.slice(0, expected.num_rows().min(k.parse()?));
    let batches = collect(Arc::clone(&actual), ctx.task_ctx()).await?;
    for batch in &batches {
        assert_eq!(batch.schema(), schema, "{sql}\n{plan}");
    }
    let rows = concat_batches(&schema, &batches)?;
    assert_eq!(rows, expected, "{sql}\n{plan}");
    let gather = find(actual.as_ref(), "CayenneTopKLateMaterializeExec");
    assert_eq!(gather.is_some(), optimized, "{sql}\n{plan}");
    if let Some(gather) = gather {
        assert!(find(gather, "SchemaCastScanExec").is_none(), "{plan}");
        assert!(
            batches.iter().all(|batch| batch.num_rows() <= BATCH_SIZE),
            "{sql}\n{plan}"
        );
        let statistics = StatisticsContext::new().compute(gather, &StatisticsArgs::new())?;
        assert_eq!(
            statistics.column_statistics.len(),
            gather.schema().fields().len()
        );
        let metrics = gather.metrics().expect("gather reports decoded rows");
        assert_eq!(
            metrics.sum_by_name("payload_rows").map(|n| n.as_usize()),
            Some(rows.num_rows()),
            "{sql}\n{plan}"
        );
        let narrow = find(gather, "DataSourceExec").expect("file scan below heap");
        assert!(narrow.schema().index_of("Body").is_err(), "{sql}\n{plan}");
        assert_eq!(
            narrow
                .schema()
                .fields()
                .iter()
                .rev()
                .take(2)
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            ["__vortex_row_index", "__vortex_file_ordinal"],
            "{plan}"
        );
    }
    Ok(rows.num_rows())
}

async fn check_log_fetch(ctx: &SessionContext, input: &[RecordBatch]) -> TestResult {
    // Log-fetch workload with a fixed clock. Fourteen IDs in the seven
    // complete hundreds have severity ERROR or FATAL (42 matching rows).
    for (condition, extra_key, expected) in [
        ("", None, 100),
        (
            " AND severity_text IN ('ERROR', 'FATAL')",
            Some("severity_text"),
            42,
        ),
        (" AND service_name = 'api'", Some("service_name"), 100),
    ] {
        let query = format!(
            r#"SELECT timestamp, tenant, service_name, severity_text, "Body" FROM logs
               WHERE tenant = 'prod' AND timestamp >= TIMESTAMP '2026-01-01 00:28:20'{condition}
               ORDER BY timestamp DESC LIMIT 100"#
        );
        let plan = ctx.sql(&query).await?.create_physical_plan().await?;
        let count = compare_plan(ctx, input, &query, true, Arc::clone(&plan)).await?;
        assert_eq!(count, expected, "{query}");
        let scan = find(plan.as_ref(), "DataSourceExec").expect("log scan below the local heap");
        let schema = scan.schema();
        let mut keys: Vec<_> = schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        keys.sort_unstable();
        let mut expected_keys = vec![
            "timestamp",
            "tenant",
            "__vortex_file_ordinal",
            "__vortex_row_index",
        ];
        expected_keys.extend(extra_key);
        expected_keys.sort_unstable();
        assert_eq!(keys, expected_keys, "{query}");
        eprintln!("log fetch{condition}: {count} rows matched the full sort and payload counter");
    }
    Ok(())
}

async fn check_topk(fixture: TestFixture) -> TestResult {
    let (ctx, table, mut input) = setup(&fixture, 4).await?;
    compare(&ctx, &input, RECENT, true).await?;
    check_log_fetch(&ctx, &input).await?;
    for order in [
        "ASC NULLS LAST",
        "ASC NULLS FIRST",
        "DESC NULLS LAST",
        "DESC NULLS FIRST",
    ] {
        compare(&ctx, &input, &format!(r#"SELECT timestamp AS ts, tenant, "Body" AS message, id FROM logs WHERE tenant = 'prod' ORDER BY ts {order}, id DESC LIMIT 100"#), true).await?;
    }
    for (sql, optimized) in [
        (
            "SELECT * FROM logs WHERE tenant = 'prod' AND id >= 2383 ORDER BY timestamp DESC LIMIT 100",
            true,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs WHERE tenant = 'prod' AND id = 2395 ORDER BY timestamp DESC LIMIT 100"#,
            true,
        ),
        (
            r#"SELECT "Body" AS a, "Body" AS b FROM logs WHERE id >= 1800 AND id < 2000 ORDER BY timestamp DESC NULLS FIRST LIMIT 100"#,
            true,
        ),
        (
            r#"SELECT timestamp, "Body" FROM logs ORDER BY timestamp ASC NULLS LAST LIMIT 1"#,
            true,
        ),
        (
            r#"SELECT timestamp, "Body" FROM logs WHERE tenant = 'prod' AND timestamp >= TIMESTAMP '2026-01-01 00:32:00' ORDER BY timestamp DESC LIMIT 100"#,
            true,
        ),
        (
            r#"SELECT "Body", id FROM logs ORDER BY timestamp DESC NULLS LAST, id LIMIT 8000"#,
            true,
        ),
        (
            r#"SELECT tenant, "Body", id FROM logs ORDER BY tenant ASC, timestamp DESC NULLS LAST, id LIMIT 100"#,
            true,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs ORDER BY timestamp DESC LIMIT 0"#,
            false,
        ),
        (
            "SELECT id, timestamp FROM logs ORDER BY timestamp DESC NULLS LAST LIMIT 100",
            false,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs ORDER BY timestamp DESC, id LIMIT 10001"#,
            false,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs WHERE "Body" LIKE '%event%' ORDER BY timestamp DESC NULLS LAST LIMIT 100"#,
            false,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs ORDER BY "Body" DESC NULLS LAST, id LIMIT 100"#,
            false,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs ORDER BY abs(id - 50), id LIMIT 100"#,
            false,
        ),
        (
            r#"SELECT "Body", id FROM logs WHERE id < 10 ORDER BY score, id LIMIT 12"#,
            false,
        ),
    ] {
        compare(&ctx, &input, sql, optimized).await?;
    }
    let before_delete = ctx.sql(RECENT).await?.create_physical_plan().await?;
    let original = input.clone();
    let delete = table
        .delete_from(&ctx.state(), vec![col("tenant").eq(lit("other"))])
        .await?;
    collect(delete, ctx.task_ctx()).await?;
    let reference = SessionContext::new();
    reference.register_table("logs", Arc::new(MemTable::try_new(schema(), vec![input])?))?;
    input = reference
        .sql("SELECT * FROM logs WHERE tenant <> 'other'")
        .await?
        .collect()
        .await?;
    // Execute two snapshots over the same files concurrently. Only the
    // newer plan must skip deleted positions, including within the cutoff.
    tokio::try_join!(
        Box::pin(compare_plan(&ctx, &original, RECENT, true, before_delete)),
        Box::pin(compare(&ctx, &input, RECENT, true)),
    )?;
    let inline = logs(3000, 12)?;
    assert_eq!(common::insert_batch(&table, inline.clone()).await?, 12);
    input.push(inline);
    let mixed = ctx.sql(RECENT).await?.create_physical_plan().await?;
    assert!(
        mixed.exists(|node| {
            let memory = node
                .downcast_ref::<DataSourceExec>()
                .and_then(|scan| scan.data_source().downcast_ref::<MemorySourceConfig>());
            Ok(memory.is_some_and(|memory| {
                memory
                    .partitions()
                    .iter()
                    .flatten()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>()
                    == 12
            }))
        })?,
        "expected the 12 new rows in the memory branch: {}",
        displayable(mixed.as_ref()).indent(true)
    );
    compare_plan(&ctx, &input, RECENT, false, mixed).await?;
    Ok(())
}

/// The oracle projects the original batches directly. Move the sort key
/// relative to both the payload and id, and widen the non-nullable fields.
fn reordered_logs(input: &[RecordBatch]) -> TestResult<Vec<RecordBatch>> {
    let indices = [3, 2, 11, 0, 1, 10];
    let source = schema();
    let fields = indices
        .into_iter()
        .map(|i| {
            source
                .field(i)
                .clone()
                .with_nullable(true)
                .with_metadata(HashMap::from([("source".into(), format!("field-{i}"))]))
        })
        .collect::<Vec<_>>();
    let target = Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([("dataset".into(), "otel_logs".into())]),
    ));
    input
        .iter()
        .map(|batch| Ok(batch.project(&indices)?.with_schema(Arc::clone(&target))?))
        .collect()
}

#[test]
fn topk_accelerated_identical_schema() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table, input) = setup(&fixture, 4).await?;
        AcceleratedScan::register(&ctx, &table, table.schema())?;
        check_log_fetch(&ctx, &input).await
    })
}

#[test]
fn topk_accelerated_reordered_schema() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table, input) = setup(&fixture, 4).await?;
        let expected = reordered_logs(&input)?;
        AcceleratedScan::register(&ctx, &table, expected[0].schema())?;
        check_log_fetch(&ctx, &expected).await?;
        let sql = "SELECT * FROM logs ORDER BY id DESC, timestamp DESC NULLS LAST LIMIT 100";
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        assert_eq!(plan.schema(), expected[0].schema());
        assert_eq!(compare_plan(&ctx, &expected, sql, true, plan).await?, 100);
        // The null timestamps come from several files and win before the
        // largest non-null timestamp. Sorting on the id slot would miss them.
        let sql =
            "SELECT timestamp, id FROM logs ORDER BY timestamp DESC NULLS FIRST, id ASC LIMIT 100";
        assert_eq!(compare(&ctx, &expected, sql, false).await?, 100);
        let sql = r#"SELECT timestamp, "Body", id FROM logs ORDER BY timestamp DESC NULLS LAST, id DESC LIMIT 10001"#;
        assert_eq!(compare(&ctx, &expected, sql, false).await?, 7200);
        Ok(())
    })
}

#[test]
fn topk_accelerated_cast_or_missing_payload_falls_back() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table, input) = setup(&fixture, 4).await?;
        for name in ["id", "missing"] {
            let target = Arc::new(Schema::new(vec![
                schema().field(0).clone(),
                schema().field(2).clone(),
                Field::new(name, DataType::Utf8, name == "missing"),
            ]));
            AcceleratedScan::register(&ctx, &table, Arc::clone(&target))?;
            let mut expected = Vec::new();
            for batch in &input {
                let values: ArrayRef = if name == "id" {
                    let ids = batch
                        .column(3)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("id");
                    Arc::new(StringArray::from_iter_values(
                        ids.values().iter().map(i64::to_string),
                    ))
                } else {
                    arrow::array::new_null_array(&DataType::Utf8, batch.num_rows())
                };
                expected.push(RecordBatch::try_new(
                    Arc::clone(&target),
                    vec![
                        Arc::clone(batch.column(0)),
                        Arc::clone(batch.column(2)),
                        values,
                    ],
                )?);
            }
            let sql = "SELECT * FROM logs ORDER BY timestamp DESC NULLS LAST LIMIT 100";
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            let cast = find(plan.as_ref(), "SchemaCastScanExec")
                .and_then(|node| node.downcast_ref::<SchemaCastScanExec>())
                .expect("the scan still needs its cast");
            assert_eq!(cast.input_column(2), None);
            // Even the scheduling-only rewrite replaces the sort's input.
            let unchanged = CayenneDynamicFilterSharing::new()
                .optimize(Arc::clone(&plan), ctx.state().config_options())?;
            assert!(Arc::ptr_eq(&plan, &unchanged), "{name}");
            assert_eq!(compare_plan(&ctx, &expected, sql, false, plan).await?, 100);
        }
        Ok(())
    })
}

#[test]
fn topk_accelerated_dropped_or_ambiguous_input() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table, input) = setup(&fixture, 1).await?;
        let scan = table.scan(&ctx.state(), None, &[], None).await?;
        let target = Arc::new(schema().project(&[2, 0])?);
        let order = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new(
            "timestamp",
            0,
        )))
        .desc()
        .nulls_last()])
        .expect("timestamp ordering");
        let sql =
            r#"SELECT timestamp, "Body" FROM logs ORDER BY timestamp DESC NULLS LAST LIMIT 100"#;
        // Construct the input directly since SQL requires unambiguous names.
        // Dropping tenant is safe. A second Body makes the mapping ambiguous,
        // even though these two copies happen to hold the same values.
        for (indices, optimized) in [([0, 1, 2], true), ([0, 0, 2], false)] {
            let projection = ProjectionExprs::from_indices(&indices, &scan.schema());
            let projected = ProjectionExec::try_new(projection.iter().cloned(), Arc::clone(&scan))?;
            let cast = SchemaCastScanExec::new(Arc::new(projected), Arc::clone(&target));
            assert_eq!(cast.input_column(1), optimized.then_some(0));
            let sort: Arc<dyn ExecutionPlan> =
                Arc::new(SortExec::new(order.clone(), Arc::new(cast)).with_fetch(Some(100)));
            let state = ctx.state();
            let plan = CayenneDynamicFilterSharing::new()
                .optimize(Arc::clone(&sort), state.config_options())?;
            assert_eq!(Arc::ptr_eq(&sort, &plan), !optimized);
            let plan = SanityCheckPlan::new().optimize(plan, state.config_options())?;
            assert_eq!(compare_plan(&ctx, &input, sql, optimized, plan).await?, 100);
        }
        Ok(())
    })
}

#[test]
fn topk_accelerated_losing_row_cast_error() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table) = create_table(&fixture, 1, vec![]).await?;
        disable_sort_pushdown(&ctx);
        // Only the last file fails conversion. Its ids are all below the
        // first file's cutoff, so pruning it would silently hide the error.
        for start in [1800, 1200, 600, 0] {
            let mut columns = logs_with_ids(start..start + 600)?.columns().to_vec();
            let value = if start == 0 { "bad-value" } else { "42" };
            columns[0] = Arc::new(StringArray::from(vec![value; 600]));
            let batch = RecordBatch::try_new(schema(), columns)?;
            assert_eq!(common::insert_batch(&table, batch).await?, 600);
        }
        let target = Arc::new(Schema::new(vec![
            Field::new("Body", DataType::Int64, true),
            schema().field(1).clone(),
            schema().field(3).clone(),
        ]));
        AcceleratedScan::register(&ctx, &table, target)?;
        let sql = "SELECT * FROM logs ORDER BY id DESC LIMIT 100";
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            find(plan.as_ref(), "SchemaCastScanExec").is_some(),
            "{shown}"
        );
        let error = collect(plan, ctx.task_ctx())
            .await
            .map(|batches| batches.iter().map(RecordBatch::num_rows).sum::<usize>())
            .expect_err(&shown);
        assert!(
            matches!(
                error.find_root(),
                datafusion_common::DataFusionError::ArrowError(source, _)
                    if matches!(source.as_ref(), arrow::error::ArrowError::CastError(message) if message.contains("bad-value"))
            ),
            "{error:?}"
        );
        Ok(())
    })
}

/// With one worker the first file alone fills the heap. Adjacent ranges
/// can be prefetched, but a live bound must prevent opening the oldest file.
fn assert_newest_file_first(plan: &dyn ExecutionPlan) -> &VortexSource {
    let shown = displayable(plan).indent(true).to_string();
    let scan = find(plan, "DataSourceExec").expect("one file source");
    let (config, source) = scan
        .downcast_ref::<DataSourceExec>()
        .and_then(DataSourceExec::downcast_to_file_source::<VortexSource>)
        .expect("a Vortex scan");
    let files = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 4, "{shown}");
    let maxima = files
        .iter()
        .map(|file| {
            let stats = file.statistics.as_ref().expect("file statistics");
            let bound = stats.column_statistics[2]
                .max_value
                .get_value()
                .expect("timestamp upper bound");
            let datafusion::scalar::ScalarValue::TimestampNanosecond(Some(ts), _) = bound else {
                panic!("wrong bound {bound:?}")
            };
            (*ts - 1_767_225_600_000_000_000) / 1_000_000_000
        })
        .collect::<Vec<_>>();
    assert_eq!(maxima, [2399, 1799, 1199, 599], "{shown}");
    let metrics = VortexMetricsFinder::find_all(plan);
    let read = metrics
        .iter()
        .flat_map(MetricsSet::iter)
        .filter(|m| m.value().name() == "vortex.io.read.total_size" && m.value().as_usize() > 0)
        .flat_map(|m| m.labels())
        .filter(|label| label.name() == "file_path")
        .map(Label::value)
        .collect::<HashSet<_>>();
    assert!(read.contains(files[0].path().as_ref()), "{read:?}\n{shown}");
    assert!(
        !read.contains(files[3].path().as_ref()),
        "{read:?}\n{shown}"
    );
    let visited = files
        .iter()
        .zip(&maxima)
        .filter_map(|(file, max)| read.contains(file.path().as_ref()).then_some(max))
        .collect::<Vec<_>>();
    eprintln!("file maxima {maxima:?}, nonzero reads at {visited:?}");
    source
}

fn disable_sort_pushdown(ctx: &SessionContext) {
    // Isolate the scan rule: DataFusion can independently sort files
    // with complete statistics and would otherwise mask its absence.
    ctx.state_ref()
        .write()
        .config_mut()
        .options_mut()
        .optimizer
        .enable_sort_pushdown = false;
}

#[test]
fn topk_newest_file_fills_heap() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, _table, _) = setup(&fixture, 1).await?;
        disable_sort_pushdown(&ctx);
        let plan = ctx.sql(RECENT).await?.create_physical_plan().await?;
        let bytes = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let emitted = Arc::clone(&bytes);
        let plan = BytesProcessedPhysicalOptimizer::new(Arc::new(Box::new(move |size, _| {
            emitted.lock().push(size);
        })))
        .optimize(plan, ctx.state().config_options())?;
        let rows = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 100);
        assert_newest_file_first(plan.as_ref());
        let gather = find(plan.as_ref(), "CayenneTopKLateMaterializeExec").expect("global Top-K");
        // Both leaf streams must contribute to runtime byte accounting.
        assert!(matches!(bytes.lock().as_slice(), [keys, payload] if *keys > 0 && *payload > 0));
        let metrics = gather.metrics().expect("payload counters");
        assert_eq!(
            metrics.sum_by_name("payload_files").map(|m| m.as_usize()),
            Some(1)
        );
        assert_eq!(
            metrics.sum_by_name("payload_rows").map(|m| m.as_usize()),
            Some(100)
        );
        Ok(())
    })
}

#[test]
fn topk_accelerated_reordered_threshold() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table, input) = setup(&fixture, 1).await?;
        let expected = reordered_logs(&input)?;
        AcceleratedScan::register(&ctx, &table, expected[0].schema())?;
        disable_sort_pushdown(&ctx);
        for (sql, gather) in [
            (
                "SELECT timestamp, id FROM logs ORDER BY timestamp DESC NULLS LAST LIMIT 100",
                false,
            ),
            (
                r#"SELECT timestamp, id, "Body" FROM logs ORDER BY timestamp DESC NULLS LAST LIMIT 100"#,
                true,
            ),
        ] {
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            let rows = compare_plan(&ctx, &expected, sql, gather, Arc::clone(&plan)).await?;
            assert_eq!(rows, 100);
            if !gather {
                let cast = find(plan.as_ref(), "SchemaCastScanExec")
                    .and_then(|node| node.downcast_ref::<SchemaCastScanExec>())
                    .expect("narrow Top-K must retain the cast");
                assert_eq!(cast.schema().index_of("timestamp")?, 1);
                assert_eq!(cast.input_column(1), Some(0));
            }
            let source = assert_newest_file_first(plan.as_ref());
            // The heap's live threshold must still refer to timestamp@2 in
            // the file, even though both the cast and narrow scan move it.
            let filter = source.filter().expect("threshold pushed into Vortex");
            let bound = filter.expression_id().expect("live threshold");
            assert!(
                plan.exists(|node| {
                    Ok(node.is::<SortExec>()
                        && node
                            .dynamic_expressions_produced()
                            .iter()
                            .any(|expr| expr.expression_id() == Some(bound)))
                })?,
                "{sql}"
            );
            let current = filter.snapshot()?.expect("updated threshold");
            let columns = collect_columns(&current);
            assert_eq!(columns.len(), 1, "{current}");
            assert!(columns.contains(&Column::new("timestamp", 2)), "{current}");
        }
        Ok(())
    })
}

#[test]
fn topk_file_scan() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, check_topk)
}

#[test]
fn topk_key_delete_falls_back() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table) = create_table(&fixture, 2, vec!["id".into()]).await?;
        assert_eq!(
            common::insert_batch(&table, logs_with_ids(0..600)?).await?,
            600
        );
        let delete = table
            .delete_from(&ctx.state(), vec![col("id").gt_eq(lit(450_i64))])
            .await?;
        collect(delete, ctx.task_ctx()).await?;
        let plan = ctx.sql(RECENT).await?.create_physical_plan().await?;
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("DeletionFilterExec"), "{shown}");
        let rows = compare_plan(&ctx, &[logs_with_ids(0..450)?], RECENT, false, plan).await?;
        assert_eq!(rows, 100);
        Ok(())
    })
}

/// Each file has half the winners in a different physical order from
/// the output. The stride is odd, so it permutes every offset exactly once.
#[test]
fn topk_interleaves_files_after_position_deletes() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table) = create_table(&fixture, 2, vec![]).await?;
        for parity in [0, 1] {
            let input = logs_with_ids((0..16_384).map(|i| 2 * (i * 971 % 16_384) + parity))?;
            assert_eq!(common::insert_batch(&table, input).await?, 16_384);
        }
        let delete = table
            .delete_from(&ctx.state(), vec![col("service_name").eq(lit("api"))])
            .await?;
        collect(delete, ctx.task_ctx()).await?;
        let oracle = logs_with_ids((0..32_768).filter(|id| id % 3 != 0))?;
        let query = r#"SELECT "Body", timestamp, id, severity_text FROM logs
                       WHERE tenant = 'prod' ORDER BY timestamp DESC NULLS LAST, id DESC LIMIT 100"#;
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        let count = compare_plan(&ctx, &[oracle], query, true, Arc::clone(&plan)).await?;
        assert_eq!(count, 100);
        let metrics = find(plan.as_ref(), "CayenneTopKLateMaterializeExec")
            .and_then(ExecutionPlan::metrics)
            .expect("global payload counters");
        assert_eq!(
            metrics.sum_by_name("payload_files").map(|m| m.as_usize()),
            Some(2)
        );
        Ok(())
    })
}

#[test]
fn topk_object_store() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, check_topk)
}
