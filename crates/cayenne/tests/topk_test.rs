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

//! Top-K queries over Cayenne files. The oracle sorts every inserted row in a
//! `MemTable`, without a heap, a threshold or a file, and the complete ordered
//! answers are compared. Each timestamp occurs three times with identical
//! payloads, so even a cutoff in the middle of a tie has one answer.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{
    BinaryArray, BinaryViewArray, Float64Array, Int64Array, LargeBinaryArray, LargeStringArray,
    RecordBatch, StringArray, StringViewArray, TimestampNanosecondArray,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::optimizer_rules::CayenneDynamicFilterSharing;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::catalog::Session;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::metrics::{Label, MetricsSet};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use datafusion_common::ScalarValue;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::source::DataSourceExec;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::utils::collect_columns;
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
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

async fn compare(ctx: &SessionContext, input: &[RecordBatch], sql: &str) -> TestResult<usize> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    compare_plan(ctx, input, sql, plan).await
}

async fn compare_plan(
    ctx: &SessionContext,
    input: &[RecordBatch],
    sql: &str,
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
    Ok(rows.num_rows())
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

/// The one Vortex file scan of `plan`: its source and its files.
fn file_scan(
    plan: &dyn ExecutionPlan,
) -> (&VortexSource, Vec<datafusion_datasource::PartitionedFile>) {
    let scan = find(plan, "DataSourceExec").expect("one file source");
    let (config, source) = scan
        .downcast_ref::<DataSourceExec>()
        .and_then(DataSourceExec::downcast_to_file_source::<VortexSource>)
        .expect("a Vortex scan");
    let files = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .cloned()
        .collect();
    (source, files)
}

/// Whether the scan of `plan` drops rows by the live threshold of its sort.
fn threshold_reaches_scan(plan: &dyn ExecutionPlan) -> bool {
    fn thresholds(plan: &dyn ExecutionPlan, ids: &mut Vec<u64>) {
        if plan.is::<SortExec>() {
            ids.extend(
                plan.dynamic_expressions_produced()
                    .iter()
                    .filter_map(|filter| filter.expression_id()),
            );
        }
        for child in plan.children() {
            thresholds(child.as_ref(), ids);
        }
    }
    let mut ids = Vec::new();
    thresholds(plan, &mut ids);
    let (source, _) = file_scan(plan);
    source.filter().is_some_and(|filter| {
        datafusion_physical_expr::split_conjunction(&filter)
            .iter()
            .any(|conjunct| conjunct.expression_id().is_some_and(|id| ids.contains(&id)))
    })
}

/// The files `plan`, already executed with one partition, was given in the order
/// it visits them, as the seconds of their latest timestamp, each with whether
/// it was read. Reads are the ones the files' own readers counted.
fn visited(plan: &dyn ExecutionPlan) -> Vec<(i64, bool)> {
    let (source, files) = file_scan(plan);
    let metrics = VortexMetricsFinder::find_all(plan);
    let read = metrics
        .iter()
        .flat_map(MetricsSet::iter)
        .filter(|m| m.value().name() == "vortex.io.read.total_size" && m.value().as_usize() > 0)
        .flat_map(|m| m.labels())
        .filter(|label| label.name() == "file_path")
        .map(Label::value)
        .collect::<HashSet<_>>();
    source
        .reorder_files(files)
        .iter()
        .map(|file| {
            let stats = file.statistics.as_ref().expect("file statistics");
            let bound = stats.column_statistics[2]
                .max_value
                .get_value()
                .expect("timestamp upper bound");
            let ScalarValue::TimestampNanosecond(Some(ts), _) = bound else {
                panic!("wrong bound {bound:?}")
            };
            (
                (*ts - 1_767_225_600_000_000_000) / 1_000_000_000,
                read.contains(file.path().as_ref()),
            )
        })
        .collect()
}

/// The file holding the first rows fills the heap, so the file whose rows all
/// lose to it is never read, whichever end of the time range comes first.
#[test]
fn topk_reads_the_most_promising_files_first() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, _table, input) = setup(&fixture, 1).await?;
        disable_sort_pushdown(&ctx);
        for (direction, order) in [
            ("DESC", [2399, 1799, 1199, 599]),
            ("ASC", [599, 1199, 1799, 2399]),
        ] {
            let sql = format!(
                r#"SELECT "Body", timestamp FROM logs ORDER BY timestamp {direction} NULLS LAST LIMIT 100"#
            );
            let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
            assert_eq!(
                compare_plan(&ctx, &input, &sql, Arc::clone(&plan)).await?,
                100
            );
            assert!(threshold_reaches_scan(plan.as_ref()), "{sql}");
            let visited = visited(plan.as_ref());
            eprintln!("{direction}: {visited:?}");
            assert_eq!(
                visited.iter().map(|(max, _)| *max).collect::<Vec<_>>(),
                order
            );
            assert!(visited[0].1, "{visited:?}");
            assert!(!visited[3].1, "{visited:?}");
        }
        Ok(())
    })
}

/// Without the shared queue of files, each partition's own group is ordered.
#[test]
fn topk_orders_each_group_without_work_stealing() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, _table, input) = setup(&fixture, 1).await?;
        disable_sort_pushdown(&ctx);
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .enable_file_stream_work_stealing = false;
        let plan = ctx.sql(RECENT).await?.create_physical_plan().await?;
        assert_eq!(
            compare_plan(&ctx, &input, RECENT, Arc::clone(&plan)).await?,
            100
        );
        let (source, files) = file_scan(plan.as_ref());
        let paths = |files: &[datafusion_datasource::PartitionedFile]| {
            files.iter().map(|f| f.path().clone()).collect::<Vec<_>>()
        };
        assert_eq!(paths(&files), paths(&source.reorder_files(files.clone())));
        let visited = visited(plan.as_ref());
        assert!(visited[0].1 && !visited[3].1, "{visited:?}");
        Ok(())
    })
}

async fn check_topk(fixture: TestFixture) -> TestResult {
    let (ctx, table, mut input) = setup(&fixture, 4).await?;
    for order in [
        "ASC NULLS LAST",
        "ASC NULLS FIRST",
        "DESC NULLS LAST",
        "DESC NULLS FIRST",
    ] {
        compare(&ctx, &input, &format!(r#"SELECT timestamp AS ts, tenant, "Body" AS message, id FROM logs WHERE tenant = 'prod' ORDER BY ts {order}, id DESC LIMIT 100"#)).await?;
    }
    for (sql, rows) in [
        (RECENT, 100),
        // No row, fewer rows than the limit, and exactly the limit.
        (
            r#"SELECT "Body", timestamp FROM logs WHERE tenant = 'nobody' ORDER BY timestamp DESC LIMIT 100"#,
            0,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs WHERE tenant = 'prod' AND id = 2399 ORDER BY timestamp DESC LIMIT 100"#,
            3,
        ),
        (
            r#"SELECT timestamp, "Body" FROM logs ORDER BY timestamp ASC NULLS LAST LIMIT 1"#,
            1,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs ORDER BY timestamp DESC LIMIT 0"#,
            0,
        ),
        // Strings, a string payload that is also filtered, and a computed key.
        (
            r#"SELECT tenant, "Body", id FROM logs ORDER BY tenant ASC, timestamp DESC NULLS LAST, id LIMIT 100"#,
            100,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs WHERE "Body" LIKE '%event%' ORDER BY timestamp DESC NULLS LAST LIMIT 100"#,
            100,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs ORDER BY "Body" DESC NULLS LAST, id LIMIT 100"#,
            100,
        ),
        (
            r#"SELECT "Body", timestamp FROM logs ORDER BY abs(id - 50), id LIMIT 100"#,
            100,
        ),
    ] {
        assert_eq!(compare(&ctx, &input, sql).await?, rows, "{sql}");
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
        Box::pin(compare_plan(&ctx, &original, RECENT, before_delete)),
        Box::pin(compare(&ctx, &input, RECENT)),
    )?;
    // Rows held in memory join the files through a union.
    let inline = logs(3000, 12)?;
    assert_eq!(common::insert_batch(&table, inline.clone()).await?, 12);
    input.push(inline);
    compare(&ctx, &input, RECENT).await?;
    Ok(())
}

#[test]
fn topk_file_scan() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, check_topk)
}

#[test]
fn topk_object_store() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, check_topk)
}

/// The sort orders `-0.0` before `0.0`, which a comparison in the scan may call
/// equal, so a float key keeps its threshold out of the open files.
#[test]
fn topk_float_key_keeps_the_total_order() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table) = create_table(&fixture, 1, vec![]).await?;
        // More than one block, with every `0.0` in the first and every `-0.0`,
        // which must win, after it.
        let batch = logs_with_ids(
            (0..10_000)
                .map(|i| 2 * i + 1)
                .chain((0..10_000).map(|i| 2 * i)),
        )?;
        assert_eq!(common::insert_batch(&table, batch.clone()).await?, 20_000);
        for direction in ["ASC", "DESC"] {
            let sql = format!("SELECT score, id FROM logs ORDER BY score {direction}, id LIMIT 12");
            assert_eq!(compare(&ctx, std::slice::from_ref(&batch), &sql).await?, 12);
        }
        Ok(())
    })
}

/// A Top-K stops evaluating a filter once its threshold rules the rest of a file
/// out. What the predicate cache then remembers of that filter covers only the
/// rows evaluated, so a later query must still find the matches in the others.
#[test]
fn topk_leaves_the_partial_predicate_cache_exact() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        const ROWS: i64 = 40_960;
        let (ctx, table) = create_table(&fixture, 1, vec![]).await?;
        // Newest first, so the threshold rules out everything after the first block.
        let batch = logs_with_ids((1..=ROWS).rev())?;
        assert_eq!(
            common::insert_batch(&table, batch.clone()).await?,
            u64::try_from(ROWS)?
        );
        let input = std::slice::from_ref(&batch);
        // Descending until the cache holds part of the file, then ascending, which
        // starts from the part it does not hold.
        for (order, limits) in [
            ("DESC", [1, 1, 1, 100, 30_000]),
            ("ASC", [1, 100, 30_000, 40_000, 1]),
            ("DESC", [40_000, 100, 1, 30_000, 1]),
        ] {
            for limit in limits {
                compare(
                    &ctx,
                    input,
                    &format!(
                        r#"SELECT id, "Body" FROM logs WHERE "Body" LIKE '%event%9%' ORDER BY timestamp {order} NULLS LAST, id LIMIT {limit}"#
                    ),
                )
                .await?;
            }
        }
        let counters = table.predicate_cache_counters();
        eprintln!("{counters:?}");
        assert!(counters.rows_reused > 0, "{counters:?}");
        Ok(())
    })
}

/// A primary-key equality is answered from the key's own index, whose selection
/// of rows the scan must keep beneath a Top-K.
#[test]
fn topk_over_a_key_lookup() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table) = create_table(&fixture, 2, vec!["id".into()]).await?;
        let mut input = Vec::new();
        for start in [0, 20_000] {
            let batch = logs_with_ids(start..start + 20_000)?;
            assert_eq!(common::insert_batch(&table, batch.clone()).await?, 20_000);
            input.push(batch);
        }
        for (condition, rows) in [
            ("id = 12345", 1),
            ("id = 99999", 0),
            ("id IN (7, 12345, 39999)", 3),
            ("id = 12345 AND tenant = 'prod'", 0),
        ] {
            for _ in 0..3 {
                let sql = format!(
                    r#"SELECT id, "Body" FROM logs WHERE {condition} ORDER BY timestamp DESC, id LIMIT 100"#
                );
                assert_eq!(compare(&ctx, &input, &sql).await?, rows, "{sql}");
            }
        }
        Ok(())
    })
}

/// The losing row's file would be pruned, so its cast error must still surface.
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

/// The heap's threshold must still refer to `timestamp@2` in the file, though the
/// scan's projection and the cast each move it.
#[test]
fn topk_accelerated_reordered_threshold() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| async move {
        let (ctx, table, input) = setup(&fixture, 1).await?;
        let expected = reordered_logs(&input)?;
        AcceleratedScan::register(&ctx, &table, expected[0].schema())?;
        disable_sort_pushdown(&ctx);
        let sql = "SELECT timestamp, id FROM logs ORDER BY timestamp DESC NULLS LAST LIMIT 100";
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        assert_eq!(
            compare_plan(&ctx, &expected, sql, Arc::clone(&plan)).await?,
            100
        );
        let cast = find(plan.as_ref(), "SchemaCastScanExec")
            .and_then(|node| node.downcast_ref::<SchemaCastScanExec>())
            .expect("the scan keeps its cast");
        assert_eq!(cast.schema().index_of("timestamp")?, 1);
        assert_eq!(cast.input_column(1), Some(0));
        assert!(threshold_reaches_scan(plan.as_ref()));
        let (source, _) = file_scan(plan.as_ref());
        let current = source
            .filter()
            .expect("threshold pushed into Vortex")
            .snapshot()?
            .expect("updated threshold");
        let columns = collect_columns(&current);
        assert_eq!(columns.len(), 1, "{current}");
        assert!(columns.contains(&Column::new("timestamp", 2)), "{current}");
        let visited = visited(plan.as_ref());
        assert!(visited[0].1 && !visited[3].1, "{visited:?}");
        Ok(())
    })
}
