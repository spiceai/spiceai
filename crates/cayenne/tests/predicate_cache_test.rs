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

//! The predicate cache answers a repeated expensive filter conjunct from the
//! row positions it remembered per data file, and must return exactly what
//! evaluating the filter returns.
//!
//! Every query here runs three times against Cayenne (the first use, the use
//! that admits and fills, the use that hits) and each answer is compared, rows
//! and order, with the same SQL over a plain `DataFusion` `MemTable` holding the
//! same rows: an oracle that shares neither the Vortex scan nor the cache. The
//! table's cache counters prove the cache was actually used, so a test cannot
//! pass by falling back to an ordinary scan.

use crate::common;

use std::fmt::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::pretty::pretty_format_batches;
use cayenne::predicate_cache::PredicateCacheCounters;
use cayenne::{
    CayenneCatalog, CayenneTableProvider, MetadataCatalog,
    metadata::{CreateTableOptions, DeletionMode},
};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::memory_pool::UnboundedMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::prelude::{Expr, SessionConfig, SessionContext, col, lit};
use tempfile::TempDir;
use vortex_datafusion::metrics::VortexMetricsFinder;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("sev", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("attrs", DataType::Utf8, true),
    ]))
}

/// The body of row `id`: NULL, a timeout in either case, or an ordinary line.
fn body(id: i64) -> Option<String> {
    if id % 7 == 0 {
        None
    } else if id % 5 == 0 {
        Some(format!("request timeout after {id}ms"))
    } else if id % 11 == 0 {
        Some(format!("TimeOut on retry {id}"))
    } else if id % 13 == 0 {
        Some(format!("time-out {id}"))
    } else {
        Some(format!("ok {id} done"))
    }
}

/// Rows `ids`, deterministic in the id.
fn rows(ids: std::ops::Range<i64>) -> TestResult<RecordBatch> {
    let ids: Vec<i64> = ids.collect();
    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(
                ids.iter().map(|id| body(*id)).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|id| ["INFO", "WARN", "ERROR"][usize::try_from(id % 3).unwrap_or(0)])
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|id| (id % 4 != 0).then(|| format!(r#"{{"k":"v{}"}}"#, id % 3)))
                    .collect::<Vec<_>>(),
            )),
        ],
    )?)
}

fn session() -> TestResult<SessionContext> {
    let mut state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_default_features()
        .build();
    datafusion_functions_json::register_all(&mut state)?;
    Ok(SessionContext::new_with_state(state))
}

/// A Cayenne table whose every insert lands in a Vortex file of its own, next
/// to an oracle holding the same rows.
struct Fixture {
    _data: TempDir,
    _metadata: TempDir,
    data_path: std::path::PathBuf,
    table: Arc<CayenneTableProvider>,
    ctx: SessionContext,
    oracle_rows: Vec<RecordBatch>,
}

impl Fixture {
    async fn new(name: &str) -> TestResult<Self> {
        Self::with_schema(name, schema(), vec![]).await
    }

    async fn with_schema(
        name: &str,
        schema: SchemaRef,
        primary_key: Vec<String>,
    ) -> TestResult<Self> {
        let deletion_mode = if primary_key.is_empty() {
            DeletionMode::Position
        } else {
            DeletionMode::Key
        };
        let data = TempDir::new()?;
        let metadata = TempDir::new()?;
        let catalog = Arc::new(CayenneCatalog::new(format!(
            "sqlite://{}/test.db",
            metadata.path().display()
        ))?);
        catalog.init().await?;
        let ctx = session()?;
        let table = Arc::new(
            CayenneTableProvider::create_table(
                catalog,
                CreateTableOptions {
                    table_name: name.to_string(),
                    schema,
                    primary_key,
                    on_conflict: None,
                    base_path: data.path().to_string_lossy().to_string(),
                    partition_column: None,
                    vortex_config: cayenne::metadata::VortexConfig {
                        // Every insert writes a Vortex file: the cache serves files.
                        deletion_mode,
                        inline_max_rows: 0,
                        compaction_background_interval_ms: 0,
                        write_concurrency: Some(1),
                        segment_cache_mb: 0,
                        ..cayenne::metadata::VortexConfig::default()
                    },
                },
                ctx.runtime_env(),
            )
            .await?,
        );
        ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
        Ok(Self {
            data_path: data.path().to_path_buf(),
            _data: data,
            _metadata: metadata,
            table,
            ctx,
            oracle_rows: Vec::new(),
        })
    }

    async fn insert(&mut self, batch: RecordBatch) -> TestResult {
        common::insert_batch(self.table.as_ref(), batch.clone()).await?;
        self.oracle_rows.push(batch);
        Ok(())
    }

    /// Deletes the rows `predicate` is TRUE for, from the table and the oracle;
    /// `sql` is the same predicate in SQL.
    async fn delete(&mut self, predicate: Expr, sql: &str) -> TestResult {
        let plan = self
            .table
            .delete_from(&self.ctx.state(), vec![predicate])
            .await?;
        datafusion::physical_plan::collect(plan, self.ctx.task_ctx()).await?;
        let predicate = sql;
        let oracle = self.oracle()?;
        self.oracle_rows = oracle
            .sql(&format!("SELECT * FROM t WHERE ({predicate}) IS NOT TRUE"))
            .await?
            .collect()
            .await?;
        Ok(())
    }

    fn oracle(&self) -> TestResult<SessionContext> {
        let ctx = session()?;
        let table = MemTable::try_new(self.table.schema(), vec![self.oracle_rows.clone()])?;
        ctx.register_table("t", Arc::new(table))?;
        Ok(ctx)
    }

    async fn cayenne(&self, sql: &str) -> TestResult<String> {
        let batches = self.ctx.sql(sql).await?.collect().await?;
        Ok(pretty_format_batches(&batches)?.to_string())
    }

    /// A LIMIT can return while other partitions are still unwinding. Each
    /// Cayenne file scan holds its query pool until its stream drops. Give
    /// this query its own pool so we can wait for cancellation before checking
    /// the cache or shutting down the test runtime.
    async fn limited(&self, sql: &str) -> TestResult<Vec<RecordBatch>> {
        let pool = Arc::new(UnboundedMemoryPool::default());
        let live = Arc::downgrade(&pool);
        let runtime = RuntimeEnvBuilder::from_runtime_env(&self.ctx.runtime_env())
            .with_memory_pool(pool)
            .build_arc()?;
        let frame = self.ctx.sql(sql).await?;
        let task = Arc::new(frame.task_ctx().with_runtime(runtime));
        let batches = collect(frame.create_physical_plan().await?, task).await?;
        tokio::time::timeout(Duration::from_secs(10), async {
            while live.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        Ok(batches)
    }

    async fn expected(&self, sql: &str) -> TestResult<String> {
        let batches = self.oracle()?.sql(sql).await?.collect().await?;
        Ok(pretty_format_batches(&batches)?.to_string())
    }

    /// Runs `sql` against Cayenne and requires the oracle's exact answer, which
    /// must not be empty: two empty answers compare nothing.
    async fn check(&self, sql: &str) -> TestResult<String> {
        let expected = self.expected(sql).await?;
        assert!(
            expected.lines().count() > 4,
            "the oracle's answer to {sql} must not be empty"
        );
        let actual = self.cayenne(sql).await?;
        assert_eq!(actual, expected, "{sql}");
        Ok(actual)
    }

    fn counters(&self) -> PredicateCacheCounters {
        self.table.predicate_cache_counters()
    }

    async fn vortex_files(&self) -> TestResult<usize> {
        count_vortex_files(&self.data_path).await
    }
}

async fn count_vortex_files(dir: &Path) -> TestResult<usize> {
    let mut count = 0;
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let mut entries = tokio::fs::read_dir(&dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if entry.file_type().await?.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "vortex") {
                count += 1;
            }
        }
    }
    Ok(count)
}

const LIKE: &str = "SELECT id, body FROM t WHERE body LIKE '%timeout%' ORDER BY id";
const NOT_LIKE: &str = "SELECT id, body FROM t WHERE body NOT LIKE '%timeout%' ORDER BY id";

const TENANT_ROWS: i64 = 8192;

/// Every tenant has matches, nonmatches and NULLs. The varying suffix keeps
/// the body in multiple data blocks so reading all tenants is observable.
/// One tenant fills a zone and exceeds the writer's 1 MiB data block target.
fn tenant_rows() -> TestResult<RecordBatch> {
    let ids = 0..32 * TENANT_ROWS;
    let scopes = StringArray::from_iter_values(
        ids.clone()
            .map(|id| format!("tenant-{:02}", id / TENANT_ROWS)),
    );
    let payload = "service=gateway operation=read ".repeat(4);
    let bodies = StringArray::from_iter(ids.clone().map(|id| {
        let message = match id % 64 {
            0 => return None,
            1 => "retry_1",
            2 => "retry-2",
            _ => "ok",
        };
        let suffix = id.wrapping_mul(6_364_136_223_846_793_005);
        Some(format!("{message} {suffix:016x} {id:016x} {payload}"))
    }));
    Ok(RecordBatch::try_from_iter([
        (
            "RowId",
            Arc::new(Int64Array::from_iter_values(ids.clone())) as _,
        ),
        ("ScopeName", Arc::new(scopes) as _),
        ("Body", Arc::new(bodies) as _),
        (
            "CreatedAt",
            Arc::new(TimestampMillisecondArray::from_iter_values(ids)) as _,
        ),
    ])?)
}

/// Compare actual rows with the in-memory oracle and measure the reads made
/// by this query, including any made while opening a file for a cache fill.
async fn checked_read_bytes(fixture: &Fixture, sql: &str) -> TestResult<usize> {
    let plan = fixture.ctx.sql(sql).await?.create_physical_plan().await?;
    let batches = collect(Arc::clone(&plan), fixture.ctx.task_ctx()).await?;
    let expected = fixture.expected(sql).await?;
    assert!(expected.lines().count() > 4, "empty oracle for {sql}");
    assert_eq!(
        pretty_format_batches(&batches)?.to_string(),
        expected,
        "{sql}"
    );
    let bytes = VortexMetricsFinder::find_all(plan.as_ref())
        .iter()
        .flat_map(MetricsSet::iter)
        .filter(|metric| metric.value().name() == "vortex.io.read.total_size")
        .map(|metric| metric.value().as_usize())
        .sum();
    assert!(bytes > 0, "the scan must report data reads for {sql}");
    Ok(bytes)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selective_misses_read_only_the_queried_tenant() -> TestResult {
    let batch = tenant_rows()?;
    let mut fixture = Fixture::with_schema("pc_tenants", batch.schema(), vec![]).await?;
    fixture.insert(batch).await?;
    assert_eq!(fixture.vortex_files().await?, 1);

    let sql = r#"SELECT "RowId" FROM t WHERE "ScopeName" = 'tenant-16'
                 AND "Body" LIKE '%retry%' ORDER BY "RowId""#;
    // A distinct, unadmitted term with no tenant filter reads all body blocks.
    let full = checked_read_bytes(
        &fixture,
        r#"SELECT "RowId" FROM t WHERE "Body" LIKE '%retry-2%' ORDER BY "RowId""#,
    )
    .await?;
    let ordinary = checked_read_bytes(&fixture, sql).await?;
    assert!(
        ordinary < full,
        "the ordinary filter must prune body blocks: {ordinary} vs {full}"
    );
    for scan in 2..=3 {
        // Force another miss without forgetting admission.
        fixture.table.drop_predicate_cache_entries();
        let before = fixture.counters();
        let bytes = checked_read_bytes(&fixture, sql).await?;
        let entries = fixture.table.predicate_cache_entries();
        assert_eq!(entries.len(), 1);
        let positions = &entries[0].3;
        eprintln!(
            "scan {scan}: whole file {full} bytes, ordinary {ordinary} bytes, miss {bytes} bytes, {} cached matches",
            positions.len()
        );
        assert!(
            bytes <= ordinary,
            "scan {scan} read {bytes} bytes, ordinary scan read {ordinary}"
        );
        let start = u64::try_from(16 * TENANT_ROWS)?;
        let expected: Vec<_> = (start..start + u64::try_from(TENANT_ROWS)?)
            .filter(|id| matches!(id % 64, 1 | 2))
            .collect();
        assert_eq!(positions, &expected, "only tenant-16 was evaluated");
        assert_eq!(
            fixture.counters().rows_evaluated - before.rows_evaluated,
            u64::try_from(TENANT_ROWS)?,
            "even the non-matching input rows must belong to tenant-16"
        );
    }
    let one = sql.replace("tenant-16", "tenant-01");
    let seventeen = sql.replace("tenant-16", "tenant-17");
    let before = fixture.counters();
    tokio::try_join!(
        fixture.check(&one),
        fixture.check(&seventeen),
        fixture.check(sql)
    )?;
    let merged = fixture.counters();
    assert_eq!(
        merged.rows_evaluated - before.rows_evaluated,
        u64::try_from(2 * TENANT_ROWS)?
    );
    assert_eq!(
        merged.rows_reused - before.rows_reused,
        u64::try_from(TENANT_ROWS)?
    );
    assert_eq!(merged.files_decided, before.files_decided);
    for query in [&one, &seventeen] {
        fixture.check(query).await?;
    }
    assert_eq!(fixture.counters().rows_evaluated, merged.rows_evaluated);
    assert_eq!(
        fixture.counters().rows_reused - merged.rows_reused,
        u64::try_from(2 * TENANT_ROWS)?
    );
    Ok(())
}

/// The first window has no matches. Its empty bitmap must not suppress the
/// next window's escaped underscore, including the exact lower boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_partial_answer_keeps_unseen_rows_unknown() -> TestResult {
    let batch = tenant_rows()?;
    let mut fixture = Fixture::with_schema("pc_window", batch.schema(), vec![]).await?;
    fixture.insert(batch).await?;
    let window = |start: u16, end: u16| {
        format!(
            r#"SELECT "RowId" FROM t WHERE "ScopeName" = 'tenant-16'
                 AND "CreatedAt" >= TIMESTAMP '1970-01-01 00:02:11.{start:03}'
                 AND "CreatedAt" < TIMESTAMP '1970-01-01 00:02:11.{end:03}'
                 AND "Body" LIKE '%retry\_%' ESCAPE '\' ORDER BY "RowId""#
        )
    };
    let sql = window(74, 137);
    let empty = fixture.expected(&sql).await?;
    for _ in 0..3 {
        assert_eq!(fixture.cayenne(&sql).await?, empty);
    }
    let entries = fixture.table.predicate_cache_entries();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].3, Vec::<u64>::new());
    let before = fixture.counters();
    assert_eq!(before.rows_evaluated, 63);
    assert_eq!(before.rows_reused, 63);
    assert_eq!(before.files_decided, 0);

    // Include the first matching row (131073) and exclude the next (131137).
    fixture.check(&window(73, 137)).await?;
    assert_eq!(fixture.table.predicate_cache_entries()[0].3, [131_073]);
    let after = fixture.counters();
    assert_eq!(after.rows_evaluated - before.rows_evaluated, 1);
    assert_eq!(after.rows_reused - before.rows_reused, 63);
    fixture.check(&window(73, 138)).await?;
    assert_eq!(
        fixture.table.predicate_cache_entries()[0].3,
        [131_073, 131_137]
    );

    // Both scans can observe the same old snapshot. Their intersection may
    // be evaluated twice, but the next scan must reuse the entire union.
    let left = window(137, 267);
    let right = window(201, 331);
    tokio::try_join!(fixture.check(&left), fixture.check(&right))?;
    assert_eq!(
        fixture.table.predicate_cache_entries()[0].3,
        [131_073, 131_137, 131_201, 131_265, 131_329],
    );
    let merged = fixture.counters();
    fixture.check(&window(73, 331)).await?;
    let reused = fixture.counters();
    assert_eq!(reused.rows_evaluated, merged.rows_evaluated);
    assert_eq!(reused.rows_reused - merged.rows_reused, 258);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_first_conjunct_stops_the_second_like() -> TestResult {
    let mut fixture = Fixture::new("pc_empty").await?;
    fixture.insert(rows(0..4096)?).await?;
    let sql = "SELECT id FROM t WHERE body LIKE '%absent%' AND body LIKE '%timeout%'";
    let empty = fixture.expected(sql).await?;
    for _ in 0..2 {
        assert_eq!(fixture.cayenne(sql).await?, empty);
    }
    let entries = fixture.table.predicate_cache_entries();
    assert_eq!(entries.len(), 1, "the second LIKE must never be evaluated");
    assert!(entries[0].2.contains("absent") && entries[0].3.is_empty());
    assert_eq!(fixture.counters().rows_evaluated, 4096);
    // Even with both answers resident, the first empty bitmap ends the lookup.
    fixture.check(LIKE).await?;
    let cached = fixture.counters();
    assert_eq!(cached.resident_entries, 2);
    assert_eq!(fixture.cayenne(sql).await?, empty);
    assert_eq!(fixture.counters().hits, cached.hits + 1);
    Ok(())
}

/// A cacheable conjunct is evaluated on its first use, admitted and filled on
/// its second, and answered from the cache from then on; every answer is the
/// oracle's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_like_is_filled_once_then_answered_from_the_cache() -> TestResult {
    let mut fixture = Fixture::new("pc_like").await?;
    for part in 0..3 {
        fixture
            .insert(rows(part * 2_000..(part + 1) * 2_000)?)
            .await?;
    }
    let files = fixture.vortex_files().await?;
    assert_eq!(files, 3, "precondition: one data file per insert");

    let before = fixture.counters();
    fixture.check(LIKE).await?;
    let first = fixture.counters();
    assert_eq!(first.scans_observed, before.scans_observed + 1);
    assert_eq!(
        (first.conjuncts_admitted, first.fills, first.files_decided),
        (
            before.conjuncts_admitted,
            before.fills,
            before.files_decided
        ),
        "a first use admits nothing and evaluates nothing extra"
    );

    fixture.check(LIKE).await?;
    let second = fixture.counters();
    assert_eq!(second.conjuncts_admitted, first.conjuncts_admitted + 1);
    assert_eq!(second.fills, first.fills + 3, "each file is evaluated once");
    assert_eq!(second.inserts, first.inserts + 3);
    assert_eq!(
        second.files_decided, first.files_decided,
        "the admitting scan still filters"
    );
    assert_eq!(second.rows_evaluated - first.rows_evaluated, 6_000);
    assert_eq!(second.hits, first.hits);

    fixture.check(LIKE).await?;
    let third = fixture.counters();
    assert_eq!(third.fills, second.fills, "nothing is evaluated again");
    assert_eq!(
        third.hits,
        second.hits + 3,
        "every file is answered from the cache"
    );
    assert_eq!(third.files_decided, second.files_decided + 3);
    assert_eq!(third.resident_entries, 3);
    assert_eq!(third.rows_evaluated, second.rows_evaluated);
    Ok(())
}

/// Each shape the cache admits, combined with other conjuncts, and the shapes
/// it must leave alone, all return the oracle's rows on every run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cached_and_uncached_predicates_return_the_oracle_rows() -> TestResult {
    let mut fixture = Fixture::new("pc_shapes").await?;
    for part in 0..3 {
        fixture
            .insert(rows(part * 1_500..(part + 1) * 1_500)?)
            .await?;
    }
    // Cached: a conjunct of the scan's predicate with a leading or inner wildcard.
    let cached = [
        "SELECT id FROM t WHERE body ILIKE '%TIMEOUT%' AND ts > 1000 ORDER BY id",
        // NULL bodies are neither LIKE nor NOT LIKE anything.
        "SELECT id, body FROM t WHERE body NOT LIKE '%timeout%' ORDER BY id",
        "SELECT id FROM t WHERE body LIKE '%time_out%' AND sev = 'WARN' ORDER BY id",
        "SELECT count(*) AS n FROM t WHERE body LIKE '%timeout%' AND ts > 10",
        "SELECT sev, count(*) AS n FROM t WHERE body LIKE '%timeout%' GROUP BY sev ORDER BY sev",
        "SELECT id FROM t WHERE body LIKE '%timeout%' AND body LIKE '%after 1%' ORDER BY id",
        // Row 1 matches the second term alone. A partial answer accumulated
        // behind the first term must not hide it on the following scan.
        "SELECT id FROM t WHERE body LIKE '%timeout%' AND body LIKE '%1%' ORDER BY id",
        "SELECT id FROM t WHERE body LIKE '%1%' ORDER BY id",
    ];
    for sql in cached {
        fixture.check(sql).await?;
        fixture.check(sql).await?;
        let before = fixture.counters();
        fixture.check(sql).await?;
        let after = fixture.counters();
        assert!(
            after.hits > before.hits || after.rows_reused > before.rows_reused,
            "{sql} must be answered from the cache: {before:?} -> {after:?}"
        );
        assert_eq!(after.fills, before.fills, "{sql}");
        assert_eq!(after.rows_evaluated, before.rows_evaluated, "{sql}");
    }

    // Not cached: a LIKE inside an OR is not a conjunct of the scan's
    // predicate, a prefix LIKE is cheap, and a regular expression or a
    // `json_get_str` comparison is evaluated above the scan.
    let uncached = [
        "SELECT id FROM t WHERE (body LIKE '%timeout%' OR sev = 'ERROR') AND ts < 4000 ORDER BY id",
        "SELECT id FROM t WHERE (body LIKE '%timeout%' OR body LIKE '%time_out%') AND ts < 4000 ORDER BY id",
        "SELECT id FROM t WHERE body LIKE 'request%' ORDER BY id",
        "SELECT id FROM t WHERE body ~ 'time.?out' ORDER BY id",
        "SELECT id FROM t WHERE json_get_str(attrs, 'k') = 'v1' AND body LIKE 'ok%' ORDER BY id",
    ];
    for sql in uncached {
        let before = fixture.counters();
        for _ in 0..3 {
            fixture.check(sql).await?;
        }
        let after = fixture.counters();
        assert_eq!(
            (
                after.files_decided,
                after.fills,
                after.rows_reused,
                after.rows_evaluated
            ),
            (
                before.files_decided,
                before.fills,
                before.rows_reused,
                before.rows_evaluated
            ),
            "{sql} must not be answered from the cache"
        );
    }

    // The first LIMIT can stop the scan early. An unrestricted read must
    // still find all rows, and the following LIMITs can use the full answers.
    fixture.table.drop_predicate_cache_entries();
    let limited = "SELECT id FROM t WHERE body LIKE '%timeout%' LIMIT 7";
    let all = fixture.expected(LIKE).await?;
    for scan in 0..3 {
        let batches = fixture.limited(limited).await?;
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .map(|ids| ids.values().to_vec())
                    .unwrap_or_default()
            })
            .collect();
        assert_eq!(ids.len(), 7, "{limited}: {ids:?}");
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 7, "a unique id was returned twice");
        for id in ids {
            assert!(
                all.contains(&format!("| {id} ")),
                "{limited} returned {id}, which does not match"
            );
        }
        if scan == 0 {
            assert!(fixture.counters().resident_entries > 0);
            fixture.check(LIKE).await?;
            assert_eq!(fixture.counters().resident_entries, 3);
        }
    }
    Ok(())
}

/// A row deleted after its file's positions were cached is still excluded:
/// the deletion vector is intersected with the cached selection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_deleted_after_the_positions_were_cached_stay_excluded() -> TestResult {
    check_deletes(Fixture::new("pc_delete").await?).await?;
    check_deletes(Fixture::with_schema("pc_key_delete", schema(), vec!["id".to_string()]).await?)
        .await
}

async fn check_deletes(mut fixture: Fixture) -> TestResult {
    fixture.insert(rows(0..3_000)?).await?;
    fixture.insert(rows(3_000..6_000)?).await?;
    for _ in 0..3 {
        fixture.check(LIKE).await?;
    }
    let partial = "SELECT id FROM t WHERE sev = 'WARN' AND body LIKE '%after%' ORDER BY id";
    for _ in 0..2 {
        let answer = fixture.check(partial).await?;
        assert!(
            answer.contains("| 10 "),
            "row 10 must match before deletion"
        );
    }
    let cached = fixture.counters();
    assert_eq!(
        cached.resident_entries, 4,
        "both files have a complete entry and a partial entry"
    );

    // Removes every tenth timeout row, among others.
    fixture
        .delete((col("id") % lit(10_i64)).eq(lit(0_i64)), "id % 10 = 0")
        .await?;
    let answer = fixture.check(LIKE).await?;
    assert!(
        !answer.contains("| 10 "),
        "a deleted row came back: {answer}"
    );
    let after = fixture.counters();
    assert_eq!(
        after.hits,
        cached.hits + 2,
        "the files the delete left in place are still answered from the cache"
    );
    let answer = fixture.check(partial).await?;
    assert!(
        !answer.contains("| 10 "),
        "a partial hit revived a deleted row"
    );
    let reused = fixture.counters();
    assert!(reused.rows_reused > after.rows_reused);
    assert_eq!(reused.rows_evaluated, after.rows_evaluated);
    Ok(())
}

/// Neither an append nor a rewrite evaluates admitted predicates. Only the
/// new files need evaluation on the next scan, even for NOT LIKE over NULLs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_and_compaction_leave_predicates_to_the_next_scan() -> TestResult {
    let mut fixture = Fixture::new("pc_lifecycle").await?;
    fixture.insert(rows(0..2_000)?).await?;
    fixture.insert(rows(2_000..4_000)?).await?;
    for _ in 0..2 {
        fixture.check(LIKE).await?;
        fixture.check(NOT_LIKE).await?;
    }
    let admitted = fixture.counters();
    assert_eq!(admitted.fills, 4, "two files, two predicates");
    let entries = fixture.table.predicate_cache_entries();
    fixture.insert(rows(4_000..6_000)?).await?;
    assert_eq!(fixture.counters(), admitted, "append must not fill");
    assert_eq!(fixture.table.predicate_cache_entries(), entries);

    fixture.check(LIKE).await?;
    fixture.check(NOT_LIKE).await?;
    let grown = fixture.counters();
    assert_eq!(grown.fills, admitted.fills + 2);
    assert_eq!(grown.rows_evaluated - admitted.rows_evaluated, 4_000);
    assert_eq!(
        grown.hits,
        admitted.hits + 4,
        "the two older files hit twice"
    );

    assert!(
        fixture.table.force_full_compaction().await?,
        "precondition: compaction rewrites the files"
    );
    assert_eq!(fixture.counters(), grown, "compaction must not fill");
    fixture.check(LIKE).await?;
    fixture.check(NOT_LIKE).await?;
    let compacted = fixture.counters();
    assert_eq!(compacted.rows_evaluated - grown.rows_evaluated, 12_000);
    assert_eq!(compacted.hits, grown.hits, "each new file must miss");
    let new_entries = compacted.fills - grown.fills;
    assert!(new_entries > 0 && new_entries.is_multiple_of(2));

    fixture.check(LIKE).await?;
    fixture.check(NOT_LIKE).await?;
    let hot = fixture.counters();
    assert_eq!(hot.hits, compacted.hits + new_entries);
    assert_eq!(hot.rows_evaluated, compacted.rows_evaluated);
    Ok(())
}

/// Two disjoint scans must collectively produce exactly the positions of an
/// unfiltered scan, even for NOT LIKE over NULLs. Each scan is also checked
/// independently against the in-memory oracle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_coverage_and_a_complete_scan_agree_on_every_position() -> TestResult {
    let mut fixture = Fixture::new("pc_partial").await?;
    for ids in [0..2_000, 2_000..5_000, 5_000..9_000] {
        fixture.insert(rows(ids)?).await?;
    }
    for sql in [LIKE, NOT_LIKE] {
        let info = sql.replace("WHERE", "WHERE sev = 'INFO' AND");
        let rest = sql.replace("WHERE", "WHERE sev <> 'INFO' AND");
        let before = fixture.counters();
        fixture.check(&info).await?;
        fixture.check(&info).await?;
        let partial = fixture.counters();
        assert_eq!(partial.rows_evaluated - before.rows_evaluated, 3_000);
        fixture.check(&rest).await?;
        assert_eq!(
            fixture.counters().rows_evaluated - partial.rows_evaluated,
            6_000
        );
    }
    let merged = fixture.counters();
    assert_eq!(merged.fills, 6, "three files, two predicates");
    assert_eq!(merged.rows_evaluated, 18_000, "each row once per predicate");
    let accumulated = fixture.table.predicate_cache_entries();
    assert_eq!(accumulated.len(), 6);
    fixture.check(LIKE).await?;
    fixture.check(NOT_LIKE).await?;
    assert_eq!(fixture.counters().hits, merged.hits + 6);

    fixture.table.drop_predicate_cache_entries();
    fixture.check(LIKE).await?;
    fixture.check(NOT_LIKE).await?;
    let rescanned = fixture.counters();
    assert_eq!(rescanned.fills, merged.fills + 6);
    let by_scan = fixture.table.predicate_cache_entries();
    assert_eq!(accumulated, by_scan);
    assert!(
        by_scan
            .iter()
            .all(|(_, _, _, positions)| !positions.is_empty()),
        "every file holds rows of both answers"
    );
    Ok(())
}

/// A file large enough to be read as several byte-range splits: each split
/// contributes its own absolute positions and reuses the combined result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_split_of_a_file_reads_its_own_cached_rows() -> TestResult {
    let mut fixture = Fixture::new("pc_splits").await?;
    // High-entropy bodies, so the one file is well over the size below which a
    // scan keeps a file in one piece.
    let ids: Vec<i64> = (0..400_000).collect();
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let bodies: Vec<Option<String>> = ids
        .iter()
        .map(|id| {
            let mut text = String::with_capacity(80);
            for _ in 0..4 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                write!(text, "{state:016x}").expect("writing to a String cannot fail");
            }
            match id % 9 {
                0 => None,
                4 => Some(format!("{text} timeout")),
                _ => Some(text),
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(vec!["INFO"; ids.len()])),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(vec![None::<&str>; ids.len()])),
        ],
    )?;
    fixture.insert(batch).await?;
    let files = u64::try_from(fixture.vortex_files().await?)?;

    let sql = "SELECT id FROM t WHERE body LIKE '%timeout%' AND id % 2 = 0 ORDER BY id";
    let plan = fixture.ctx.sql(sql).await?.create_physical_plan().await?;
    let rendered = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert!(
        rendered.contains(".vortex:"),
        "precondition: the file is read as byte-range splits:\n{rendered}"
    );

    let before = fixture.counters();
    fixture.check(sql).await?;
    let unfiltered = "SELECT id FROM t WHERE body LIKE '%timeout%' ORDER BY id";
    fixture.check(unfiltered).await?;
    let filled = fixture.counters();
    assert_eq!(filled.fills, before.fills + files, "one entry per file");
    assert_eq!(filled.rows_evaluated - before.rows_evaluated, 400_000);
    fixture.check(sql).await?;
    fixture.check(unfiltered).await?;
    let after = fixture.counters();
    assert_eq!(after.rows_evaluated, filled.rows_evaluated);
    assert_eq!(after.fills, filled.fills);
    assert!(
        after.hits - filled.hits > 2 * files
            && after.files_decided - filled.files_decided > 2 * files,
        "the splits are answered from the cache: {filled:?} -> {after:?}"
    );
    Ok(())
}
