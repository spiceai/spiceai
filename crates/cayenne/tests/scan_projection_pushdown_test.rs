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

//! A query's projection reaches the Vortex scan of a Cayenne table read through
//! the runtime's schema cast, so a filtered scan decodes only the columns the
//! query outputs while the filter pushed into the scan keeps selecting rows.
//!
//! The runtime reads an accelerated table through `SchemaCastScanExec`:
//! `AcceleratedTable` passes the query's projection and filters to the
//! accelerator's scan and wraps the plan in a cast to the projected schema.
//! [`AcceleratedScan`] here does the same.
//!
//! Every statement filters on columns it does not output: a `LIKE` on a
//! string, a string equality, a timestamp range, `IS NULL`. Each answer is
//! compared, rows and order, with the same SQL over a plain
//! `DataFusion` `MemTable` holding the same rows: an oracle that shares neither
//! the Vortex scan nor the cast. The statements run with in-memory (unflushed)
//! rows absent and then present, over a table with a secondary index (whose scan
//! a join's keys narrow when it starts) and one without, three times in each
//! state so the predicate cache and the per-file aggregate cache fill and then
//! answer through the narrowed scan.
//!
//! The plan checks make the comparison non-vacuous: the Vortex scan's projection
//! holds exactly the columns the query outputs, its predicate still holds the
//! filter, no projection is left above the cast, the indexed table's scan is the
//! runtime-narrowed one, and the in-memory branch exists exactly when rows are
//! unflushed.

use crate::common;

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::util::display::array_value_to_string;
use cayenne::CayenneTableProvider;
use cayenne::metadata::VortexConfig;
use cayenne::optimizer_rules::CayenneFileAggregateCacheRewriter;
use common::lookup_index::{TableSpec, open_table, until_covered};
use common::{BackendType, TestFixture};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::catalog::Session;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// 2026-01-01T00:00:00Z in nanoseconds; row `id` is `id` half-seconds later,
/// plus a quarter second so no row lies on a whole-second window edge.
const T0_NANOS: i64 = 1_767_225_600_000_000_000;
/// Rows per file insert. Three of them are the table's fifteen minutes of files.
const FILE_ROWS: i64 = 600;
const FILE_INSERTS: i64 = 3;
/// Rows of the insert that stays in memory (under `inline_max_rows`).
const INLINE_ROWS: i64 = 40;

/// The statements, each filtering on at least one column it does not output.
const STATEMENTS: &[&str] = &[
    "SELECT count(*) AS n FROM logs WHERE body LIKE '%timeout%'",
    "SELECT count(*) AS n FROM logs WHERE body LIKE '%timeout%' \
     AND timestamp > TIMESTAMP '2026-01-01T00:05:00Z'",
    "SELECT count(*) AS n FROM logs WHERE severity_text = 'ERROR'",
    "SELECT count(*) AS n FROM logs WHERE timestamp >= TIMESTAMP '2026-01-01T00:03:00Z' \
     AND timestamp < TIMESTAMP '2026-01-01T00:12:00Z'",
    "SELECT severity_text, count(*) AS n FROM logs WHERE body LIKE '%timeout%' \
     GROUP BY severity_text ORDER BY severity_text",
    "SELECT service, count(*) AS n, min(timestamp) AS first, max(timestamp) AS last \
     FROM logs WHERE severity_text = 'WARN' AND timestamp > TIMESTAMP '2026-01-01T00:04:00Z' \
     GROUP BY service ORDER BY service",
    "SELECT count(*) AS n FROM logs WHERE body IS NULL AND severity_text <> 'DEBUG'",
    "SELECT count(*) AS n FROM logs WHERE attributes IS NOT NULL \
     AND body NOT LIKE '%timeout%'",
    "SELECT timestamp, service FROM logs WHERE body LIKE '%timeout%' \
     AND severity_text = 'INFO' ORDER BY timestamp, service LIMIT 25",
    "SELECT count(*) AS n FROM keys k JOIN logs l ON k.service = l.service \
     WHERE l.body LIKE '%timeout%'",
    "SELECT l.service, count(*) AS n FROM keys k JOIN logs l ON k.service = l.service \
     WHERE l.severity_text = 'ERROR' GROUP BY l.service ORDER BY l.service",
];

/// The statement no row passes: its count must be 0, not the table's row count,
/// which is what a scan that dropped the filter with the column would return.
const NO_ROW_PASSES: &str = "SELECT count(*) AS n FROM logs WHERE body LIKE '%no such text%'";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("service", DataType::Int64, false),
        Field::new("severity_text", DataType::Utf8, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, true),
    ]))
}

/// Rows `ids`, each a function of its id.
fn rows(ids: std::ops::Range<i64>) -> TestResult<RecordBatch> {
    const SEVERITIES: [&str; 9] = [
        "DEBUG", "INFO", "INFO", "INFO", "WARN", "INFO", "WARN", "ERROR", "INFO",
    ];
    let ids: Vec<i64> = ids.collect();
    let severity = |id: i64| SEVERITIES[usize::try_from(id % 9).unwrap_or(0)];
    let body = |id: i64| {
        if id % 17 == 0 {
            None
        } else if id % 6 == 1 {
            Some(format!("upstream timeout after {}ms", id % 1000))
        } else if id % 11 == 3 {
            Some(format!("request TIMEOUT on {id}"))
        } else {
            Some(format!("served request {id}"))
        }
    };
    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(
                TimestampNanosecondArray::from(
                    ids.iter()
                        .map(|id| T0_NANOS + id * 500_000_000 + 250_000_000)
                        .collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| id % 7).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter().map(|id| severity(*id)).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter().map(|id| body(*id)).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|id| (id % 4 != 0).then(|| format!(r#"{{"k":"v{}"}}"#, id % 3)))
                    .collect::<Vec<_>>(),
            )),
        ],
    )?)
}

/// The join's build side: two of the seven services.
fn keys() -> TestResult<MemTable> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "service",
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![2, 5]))],
    )?;
    Ok(MemTable::try_new(schema, vec![vec![batch]])?)
}

/// A Cayenne table read the way `AcceleratedTable` reads its accelerator: the
/// query's projection and filters go to the Cayenne scan, whose filter pushdown
/// answers for the table, and the plan is cast to the projected table schema.
#[derive(Debug)]
struct AcceleratedScan {
    accelerator: Arc<CayenneTableProvider>,
}

#[async_trait::async_trait]
impl TableProvider for AcceleratedScan {
    fn schema(&self) -> SchemaRef {
        self.accelerator.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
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
        let plan = self
            .accelerator
            .scan(state, projection, filters, limit)
            .await?;
        let schema = self.schema();
        let target = match projection {
            Some(indices) => Arc::new(schema.project(indices)?),
            None => schema,
        };
        Ok(Arc::new(SchemaCastScanExec::new(plan, target)))
    }
}

/// A session as the runtime builds one for Cayenne's file aggregates.
fn session() -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(CayenneFileAggregateCacheRewriter::new()))
        .build();
    SessionContext::new_with_state(state)
}

/// Every row rendered, in the answer's order.
async fn rendered(ctx: &SessionContext, sql: &str) -> TestResult<Vec<Vec<String>>> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                values.push(if column.is_null(row) {
                    "NULL".to_string()
                } else {
                    array_value_to_string(column, row)?
                });
            }
            rows.push(values);
        }
    }
    Ok(rows)
}

/// What a statement's physical plan reads, collected over every node.
#[derive(Debug, Default)]
struct ScanShape {
    /// Each Vortex file scan's projected column names.
    vortex_projections: Vec<BTreeSet<String>>,
    /// Each Vortex file scan's pushed-down predicate, rendered.
    vortex_predicates: Vec<String>,
    /// In-memory scans: the table's unflushed rows.
    memory_scans: usize,
    /// Scans the runtime narrows by a join's keys when they start.
    restricted_scans: usize,
    /// Each schema cast's output column names.
    cast_columns: Vec<BTreeSet<String>>,
    /// Projections whose input is a schema cast: the shape the pushdown removes.
    projections_over_cast: usize,
}

impl ScanShape {
    fn of(plan: &Arc<dyn ExecutionPlan>) -> Self {
        let mut shape = Self::default();
        shape.visit(plan);
        shape
    }

    fn visit(&mut self, plan: &Arc<dyn ExecutionPlan>) {
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
            if let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() {
                let source = config.file_source();
                self.vortex_projections.push(
                    FileSource::projection(source.as_ref())
                        .map(|projection| {
                            projection
                                .iter()
                                .map(|projected| projected.alias.clone())
                                .collect()
                        })
                        .unwrap_or_default(),
                );
                self.vortex_predicates.push(
                    source
                        .filter()
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                );
            } else if scan
                .data_source()
                .downcast_ref::<MemorySourceConfig>()
                .is_some()
            {
                self.memory_scans += 1;
            }
        }
        if plan.name() == "RuntimeRestrictedScanExec" {
            self.restricted_scans += 1;
        }
        if let Some(cast) = plan.downcast_ref::<SchemaCastScanExec>() {
            self.cast_columns.push(
                cast.schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect(),
            );
        }
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>()
            && projection.input().is::<SchemaCastScanExec>()
        {
            self.projections_over_cast += 1;
        }
        for child in plan.children() {
            self.visit(child);
        }
    }
}

fn names(columns: &[&str]) -> BTreeSet<String> {
    columns.iter().map(|column| (*column).to_string()).collect()
}

/// A Cayenne table read through the schema cast, beside an oracle holding the
/// same rows.
struct Fixture {
    table: Arc<CayenneTableProvider>,
    ctx: SessionContext,
    oracle_rows: Vec<RecordBatch>,
    indexed: bool,
}

impl Fixture {
    async fn new(fixture: &TestFixture, name: &str, indexes: &[&[&str]]) -> TestResult<Self> {
        let config = VortexConfig {
            // A 600-row insert writes a file of its own; a 40-row insert stays
            // in memory, the rows every scan unions with its files.
            inline_max_rows: 100,
            compaction_background_interval_ms: 0,
            compaction_trigger_files: 1000,
            dynamic_tuning: false,
            ..common::lookup_index::file_mode_config()
        };
        let table = open_table(
            fixture,
            Arc::new(RuntimeEnv::default()),
            TableSpec::new(name, schema(), indexes).config(config),
        )
        .await;
        let ctx = session();
        ctx.register_table(
            "logs",
            Arc::new(AcceleratedScan {
                accelerator: Arc::clone(&table),
            }),
        )?;
        ctx.register_table("keys", Arc::new(keys()?))?;
        Ok(Self {
            table,
            ctx,
            oracle_rows: Vec::new(),
            indexed: !indexes.is_empty(),
        })
    }

    async fn insert(&mut self, batch: RecordBatch) -> TestResult {
        common::insert_batch(self.table.as_ref(), batch.clone()).await?;
        self.oracle_rows.push(batch);
        Ok(())
    }

    fn oracle(&self) -> TestResult<SessionContext> {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        ctx.register_table(
            "logs",
            Arc::new(MemTable::try_new(schema(), vec![self.oracle_rows.clone()])?),
        )?;
        ctx.register_table("keys", Arc::new(keys()?))?;
        Ok(ctx)
    }

    async fn shape(&self, sql: &str) -> TestResult<ScanShape> {
        let plan = self.ctx.sql(sql).await?.create_physical_plan().await?;
        Ok(ScanShape::of(&plan))
    }

    /// Runs every statement three times and requires the oracle's answer each
    /// time. The oracle's answer must not be empty or a zero count, which two
    /// scans that both dropped every row would agree on. Then the statement no
    /// row passes.
    async fn check_answers(&self, label: &str) -> TestResult {
        let oracle = self.oracle()?;
        for sql in STATEMENTS {
            let expected = rendered(&oracle, sql).await?;
            if expected.is_empty() || expected == vec![vec!["0".to_string()]] {
                return Err(format!(
                    "{label}: the oracle's answer to {sql} must find rows: {expected:?}"
                )
                .into());
            }
            for run in 0..3 {
                let actual = rendered(&self.ctx, sql).await?;
                if actual != expected {
                    let plan = rendered(&self.ctx, &format!("EXPLAIN {sql}")).await?;
                    return Err(format!(
                        "{label}: run {run} of {sql} answered\n{actual:?}\nbut the oracle answered\n{expected:?}\nplan: {plan:?}"
                    )
                    .into());
                }
            }
        }
        let expected = rendered(&oracle, NO_ROW_PASSES).await?;
        assert_eq!(expected, vec![vec!["0".to_string()]], "{label}: oracle");
        for _ in 0..3 {
            assert_eq!(
                rendered(&self.ctx, NO_ROW_PASSES).await?,
                expected,
                "{label}: {NO_ROW_PASSES}"
            );
        }
        Ok(())
    }

    /// The projection of each statement reaches the Vortex scan: its columns
    /// are the output's, the filter stays in its predicate, nothing is left
    /// above the cast.
    async fn check_plans(&self, label: &str, unflushed: bool) -> TestResult {
        for (sql, scanned, filtered) in [
            (
                "SELECT count(*) AS n FROM logs WHERE body LIKE '%timeout%' \
                 AND timestamp > TIMESTAMP '2026-01-01T00:05:00Z'",
                names(&[]),
                &["body", "LIKE", "timestamp"][..],
            ),
            (
                "SELECT count(*) AS n FROM logs WHERE severity_text = 'ERROR'",
                names(&[]),
                &["severity_text", "ERROR"][..],
            ),
            (
                "SELECT severity_text, count(*) AS n FROM logs WHERE body LIKE '%timeout%' \
                 GROUP BY severity_text ORDER BY severity_text",
                names(&["severity_text"]),
                &["body", "LIKE"][..],
            ),
            (
                "SELECT timestamp, service FROM logs WHERE body LIKE '%timeout%' \
                 AND severity_text = 'INFO' ORDER BY timestamp, service LIMIT 25",
                names(&["timestamp", "service"]),
                &["body", "LIKE", "severity_text", "INFO"][..],
            ),
        ] {
            let shape = self.shape(sql).await?;
            let context = format!("{label}: {sql}: {shape:?}");
            assert!(!shape.vortex_projections.is_empty(), "{context}");
            for projection in &shape.vortex_projections {
                assert_eq!(
                    projection, &scanned,
                    "the Vortex scan must read only the output's columns: {context}"
                );
            }
            for predicate in &shape.vortex_predicates {
                for part in filtered {
                    assert!(
                        predicate.contains(part),
                        "the Vortex scan's predicate must keep filtering on `{part}`: {context}"
                    );
                }
            }
            assert_eq!(
                shape.cast_columns,
                vec![scanned.clone()],
                "the cast must carry only the output's columns: {context}"
            );
            assert_eq!(
                shape.projections_over_cast, 0,
                "no projection may be left above the cast: {context}"
            );
            assert_eq!(
                shape.restricted_scans > 0,
                self.indexed,
                "an indexed table's scan is the runtime-narrowed one: {context}"
            );
            assert_eq!(
                shape.memory_scans > 0,
                unflushed,
                "the in-memory branch exists exactly when rows are unflushed: {context}"
            );
        }
        Ok(())
    }

    /// The predicate cache and the per-file aggregate cache both answered files
    /// of this table's narrowed scans.
    fn check_caches_answered(&self, label: &str) {
        let predicate = self.table.predicate_cache_counters();
        assert!(
            predicate.hits > 0,
            "{label}: the predicate cache must answer files: {predicate:?}"
        );
        let aggregate = self.table.file_aggregate_cache_counters();
        assert!(
            aggregate.hits > 0,
            "{label}: the per-file aggregate cache must answer files: {aggregate:?}"
        );
    }
}

async fn files_then_unflushed_rows(name: &str, indexes: &[&[&str]]) -> TestResult {
    let fixture = TestFixture::new(BackendType::Sqlite)
        .await
        .map_err(|e| e.to_string())?;
    let mut table = Fixture::new(&fixture, name, indexes).await?;
    for part in 0..FILE_INSERTS {
        table
            .insert(rows(part * FILE_ROWS..(part + 1) * FILE_ROWS)?)
            .await?;
    }
    if table.indexed {
        let ctx = table.ctx.clone();
        until_covered(&table.table, async || {
            let _ = rendered(&ctx, "SELECT count(*) FROM logs WHERE service = 3").await;
        })
        .await;
    }

    table.check_answers("files only").await?;
    table.check_plans("files only", false).await?;

    let end = FILE_INSERTS * FILE_ROWS;
    table.insert(rows(end..end + INLINE_ROWS)?).await?;
    table.check_answers("files and unflushed rows").await?;
    table.check_plans("files and unflushed rows", true).await?;

    table.check_caches_answered(name);
    Ok(())
}

/// The plain table: the cast over the Cayenne scan and its in-memory branch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_projection_reaches_the_vortex_scan_through_the_cast() -> TestResult {
    files_then_unflushed_rows("logs_plain", &[]).await
}

/// The indexed table: the runtime-narrowed scan between the cast and the
/// Vortex scan, and a join whose keys narrow it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_projection_reaches_the_vortex_scan_through_the_narrowed_scan() -> TestResult {
    files_then_unflushed_rows("logs_indexed", &[&["service"]]).await
}
