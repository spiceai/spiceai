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

//! The per-file aggregate cache answers a repeated sliding-window aggregate
//! from the partial states of files it aggregated before, and must return
//! exactly what aggregating every row returns.
//!
//! The statements are a logs dashboard's: counts by severity, by time bucket,
//! by service, by JSON attribute, a `LIKE` search, and a 99th percentile, each
//! over a window `TIMESTAMP '<now>' - INTERVAL '15 minutes'` (the dashboard's
//! `now()`, fixed so the oracle sees the same window). Beside them, statements
//! that put every other function the cache admits through the same sequence:
//! `sum`, `min`, `max`, `bool_and`, `bool_or` and `approx_distinct` (exact),
//! `avg`, `stddev`, `var` and their population forms (within a relative 1e-9,
//! since floating-point sums round with the order states are merged in) and
//! `approx_median` (an estimate, within 20 ms); a group whose values are all
//! NULL; and a filter no row passes, so every file's state is an empty one. Every answer is compared
//! with the same SQL over a plain `DataFusion` `MemTable` holding the same rows:
//! an oracle that shares neither the Vortex scan, the stored JSON key columns,
//! nor the cache. Rows compare exactly and in order (each `ORDER BY` names a
//! tie-breaker so a `LIMIT` keeps the same rows); the 99th percentile, which
//! `approx_percentile_cont` estimates from digests merged in an order that
//! depends on how rows are split, compares within 20 ms, 2% of the 1..=1000 ms
//! range of the durations.
//!
//! The table's cache counters prove each phase took states from the cache and
//! filled it, so a test cannot pass by running every query unchanged.

use crate::common;

use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit};
use arrow::util::display::array_value_to_string;
use cayenne::json_shred::CayenneJsonKeyRewrite;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::optimizer_rules::CayenneFileAggregateCacheRewriter;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use common::{BackendType, TestFixture};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{Accumulator, Volatility, create_udaf, ident};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use datafusion::scalar::ScalarValue;
use datafusion_table_providers::util::column_reference::ColumnReference;
use datafusion_table_providers::util::on_conflict::OnConflict;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// 2026-01-01T00:00:00Z, the start of the first file's rows.
const T0_SECONDS: i64 = 1_767_225_600;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
/// Rows per file: one every 500 ms over five minutes.
const FILE_ROWS: i64 = 600;
const ROW_INTERVAL_NANOS: i64 = 500_000_000;
/// Rows are 250 ms into their slot, so no row lies on a whole-minute window
/// edge and a file's first row is strictly inside a window starting at its
/// slot's minute.
const ROW_OFFSET_NANOS: i64 = 250_000_000;

/// The statements, with `{now}` the window's end.
const STATEMENTS: &[(&str, &str)] = &[
    (
        "errors_5m",
        "SELECT count(*) AS n FROM otel_logs WHERE severity_text = 'ERROR' \
         AND timestamp > TIMESTAMP '{now}' - INTERVAL '5 minutes'",
    ),
    (
        "warnings_15m",
        "SELECT count(*) AS n FROM otel_logs WHERE severity_text = 'WARN' \
         AND timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes'",
    ),
    (
        "buckets",
        "SELECT date_bin(INTERVAL '10 seconds', timestamp) AS bucket, count(*) AS n \
         FROM otel_logs WHERE timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes' \
         GROUP BY 1 ORDER BY 1",
    ),
    (
        "services",
        "SELECT service_name, count(*) AS n FROM otel_logs \
         WHERE timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes' \
         GROUP BY 1 ORDER BY n DESC, service_name NULLS FIRST LIMIT 10",
    ),
    (
        "paths",
        "SELECT json_get_str(attributes, 'url.path') AS path, \
         json_get_int(attributes, 'http.response.status_code') AS status, count(*) AS n \
         FROM otel_logs WHERE timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes' \
         GROUP BY 1, 2 ORDER BY n DESC, path NULLS FIRST, status NULLS FIRST LIMIT 20",
    ),
    (
        "error_pods",
        "SELECT json_get_str(resource_attributes, 'k8s.pod.name') AS pod, count(*) AS n \
         FROM otel_logs WHERE severity_text = 'ERROR' \
         AND timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes' \
         GROUP BY 1 ORDER BY n DESC, pod NULLS FIRST LIMIT 10",
    ),
    (
        "timeouts",
        "SELECT count(*) AS n FROM otel_logs WHERE body LIKE '%timeout%' \
         AND timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes'",
    ),
    (
        "p99",
        "SELECT service_name, approx_percentile_cont(0.99) WITHIN GROUP \
         (ORDER BY json_get_int(attributes, 'duration_ms')) AS p99_ms \
         FROM otel_logs WHERE timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes' \
         GROUP BY 1 ORDER BY p99_ms DESC",
    ),
    (
        "durations",
        "SELECT service_name, count(d) AS n, sum(d) AS total, min(d) AS lo, max(d) AS hi, \
         bool_and(d > 1) AS all_over_1, bool_or(d > 999) AS any_over_999, \
         approx_distinct(d) AS distinct_d \
         FROM (SELECT service_name, json_get_int(attributes, 'duration_ms') AS d FROM otel_logs \
         WHERE timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes') \
         GROUP BY 1 ORDER BY service_name NULLS FIRST",
    ),
    (
        "moments",
        "SELECT service_name, avg(d) AS mean, stddev(d) AS sd, stddev_pop(d) AS sd_pop, \
         var(d) AS v, var_pop(d) AS v_pop, approx_median(d) AS median \
         FROM (SELECT service_name, json_get_int(attributes, 'duration_ms') AS d FROM otel_logs \
         WHERE timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes') \
         GROUP BY 1 ORDER BY service_name NULLS FIRST",
    ),
    (
        "nulls",
        "SELECT severity_text, count(*) AS n, count(m) AS n_values, sum(m) AS total, \
         min(m) AS lo, max(m) AS hi, avg(m) AS mean, bool_or(m > 0) AS any_positive \
         FROM (SELECT severity_text, CASE WHEN severity_text = 'ERROR' THEN NULL \
         ELSE json_get_int(attributes, 'duration_ms') END AS m FROM otel_logs \
         WHERE timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes') \
         GROUP BY 1 ORDER BY severity_text NULLS FIRST",
    ),
    (
        "empty",
        "SELECT count(*) AS n, count(d) AS n_values, sum(d) AS total, min(d) AS lo, \
         max(d) AS hi, avg(d) AS mean, bool_and(d > 0) AS all_positive, \
         approx_distinct(d) AS distinct_d \
         FROM (SELECT json_get_int(attributes, 'duration_ms') AS d FROM otel_logs \
         WHERE body LIKE '%no such text%' \
         AND timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes')",
    ),
];

/// The statement whose answer is an estimate, compared within a tolerance.
const ESTIMATED: &str = "p99";

/// How far the estimated 99th percentile may differ from the oracle's.
const P99_TOLERANCE_MS: f64 = 20.0;

/// How one column of an answer is compared with the oracle's.
#[derive(Debug, Clone, Copy)]
enum Tolerance {
    /// The same rendered value.
    Exact,
    /// Both NULL, or numbers within this fraction of the oracle's.
    Relative(f64),
    /// Both NULL, or numbers within this distance of the oracle's.
    Absolute(f64),
}

/// The statements compared column by column within a tolerance, with each
/// column's tolerance: the service exactly, the floating-point moments within
/// a relative 1e-9, the estimated median like the 99th percentile.
const TOLERANT: &[(&str, &[Tolerance])] = &[(
    "moments",
    &[
        Tolerance::Exact,
        Tolerance::Relative(1e-9),
        Tolerance::Relative(1e-9),
        Tolerance::Relative(1e-9),
        Tolerance::Relative(1e-9),
        Tolerance::Relative(1e-9),
        Tolerance::Absolute(P99_TOLERANCE_MS),
    ],
)];

/// The statements whose answers hold a zero by design (a group of NULL values,
/// a filter no row passes), exempt from the check that an answer holds no zero
/// count; each still has to return rows, and the cache counters still have to
/// show its files were filled and answered.
const ZERO_BY_DESIGN: &[&str] = &["nulls", "empty"];

/// The statements whose 15-minute window holds whole files to cache.
const FIFTEEN_MINUTE_STATEMENTS: u64 = 11;
/// Those among them whose files' states are small by their form: `warnings_15m`,
/// `buckets` and `timeouts`.
const SMALL_STATEMENTS: u64 = 3;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("severity_text", DataType::Utf8, true),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
    ]))
}

/// `TIMESTAMP` literal text for `minutes` and `seconds` after `T0`.
fn at(minutes: i64, seconds: i64) -> String {
    let total = minutes * 60 + seconds;
    format!(
        "2026-01-01 {:02}:{:02}:{:02}",
        total / 3600,
        total % 3600 / 60,
        total % 60
    )
}

fn nanos(minutes: i64) -> i64 {
    (T0_SECONDS + minutes * 60) * NANOS_PER_SECOND
}

/// Rows `ids`, deterministic in the id: row `i` is at `T0 + i * 500 ms + 250 ms`,
/// so rows `600 k .. 600 (k + 1)` span minutes `5 k .. 5 (k + 1)`.
fn rows(ids: std::ops::Range<i64>) -> TestResult<RecordBatch> {
    const SERVICES: [&str; 5] = ["checkout", "cart", "auth", "search", "payments"];
    const PATHS: [&str; 4] = ["/api/cart", "/api/pay", "/login", "/search"];
    const STATUSES: [i64; 6] = [200, 200, 200, 404, 500, 503];
    let ids: Vec<i64> = ids.collect();
    let index = |value: i64, len: usize| usize::try_from(value).unwrap_or(0) % len;
    let timestamps: Vec<i64> = ids
        .iter()
        .map(|id| T0_SECONDS * NANOS_PER_SECOND + id * ROW_INTERVAL_NANOS + ROW_OFFSET_NANOS)
        .collect();
    let severity: Vec<Option<&str>> = ids
        .iter()
        .map(|id| match id % 7 {
            0 => Some("ERROR"),
            1 => Some("WARN"),
            2 => Some("DEBUG"),
            6 if id % 5 == 0 => None,
            _ => Some("INFO"),
        })
        .collect();
    let service: Vec<Option<&str>> = ids
        .iter()
        .map(|id| (id % 37 != 0).then(|| SERVICES[index(id * 3 + id / 11, SERVICES.len())]))
        .collect();
    let body: Vec<Option<String>> = ids
        .iter()
        .map(|id| match id % 9 {
            0 => Some(format!("request timeout after {}ms", id % 1000)),
            4 if id % 2 == 0 => None,
            _ => Some(format!("ok {id}")),
        })
        .collect();
    let attributes: Vec<Option<String>> = ids
        .iter()
        .map(|id| {
            if id % 29 == 0 {
                return None;
            }
            let duration = (id * 37) % 1000 + 1;
            let status = STATUSES[index(*id, STATUSES.len())];
            Some(if id % 11 == 0 {
                format!(r#"{{"http.response.status_code":{status},"duration_ms":{duration}}}"#)
            } else {
                let path = PATHS[index(id / 3, PATHS.len())];
                format!(
                    r#"{{"url.path":"{path}","http.response.status_code":{status},"duration_ms":{duration}}}"#
                )
            })
        })
        .collect();
    let resource_attributes: Vec<Option<String>> = ids
        .iter()
        .map(|id| {
            (id % 17 != 0).then(|| {
                format!(
                    r#"{{"k8s.pod.name":"pod-{}","service.name":"svc"}}"#,
                    (id * 7) % 13
                )
            })
        })
        .collect();
    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(TimestampNanosecondArray::from(timestamps).with_timezone("UTC")),
            Arc::new(StringArray::from(severity)),
            Arc::new(StringArray::from(service)),
            Arc::new(StringArray::from(body)),
            Arc::new(StringArray::from(attributes)),
            Arc::new(StringArray::from(resource_attributes)),
        ],
    )?)
}

/// The rows of five-minute file `k`.
fn file_rows(k: i64) -> TestResult<RecordBatch> {
    rows(k * FILE_ROWS..(k + 1) * FILE_ROWS)
}

/// The runtime the table is created with and the session queries it with, as
/// `spiced` shares one between Cayenne and its queries.
fn shared_runtime_env() -> Arc<RuntimeEnv> {
    static RUNTIME_ENV: LazyLock<Arc<RuntimeEnv>> =
        LazyLock::new(|| Arc::new(RuntimeEnv::default()));
    Arc::clone(&RUNTIME_ENV)
}

/// A session as the runtime builds one for Cayenne: the JSON functions, the
/// JSON key rewrite, and the per-file aggregate cache rule; or, for the
/// oracle, only the JSON functions.
fn session(cayenne: bool) -> TestResult<SessionContext> {
    let mut builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_runtime_env(shared_runtime_env())
        .with_default_features();
    if cayenne {
        builder = builder
            .with_optimizer_rule(Arc::new(CayenneJsonKeyRewrite::new()))
            .with_physical_optimizer_rule(Arc::new(CayenneFileAggregateCacheRewriter::new()));
    }
    let mut state = builder.build();
    datafusion_functions_json::register_all(&mut state)?;
    Ok(SessionContext::new_with_state(state))
}

/// Every row rendered as `a|b|…`, in the answer's order.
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

/// The Cayenne table, the session over it, and the rows an oracle holds.
struct Fixture {
    table: Arc<CayenneTableProvider>,
    ctx: SessionContext,
    oracle_rows: Vec<RecordBatch>,
}

impl Fixture {
    async fn new(fixture: &TestFixture) -> TestResult<Self> {
        Self::with_config(
            fixture,
            VortexConfig {
                // A 600-row insert writes a file of its own; a
                // 40-row insert stays inline, the in-memory rows a
                // run always reads.
                inline_max_rows: 100,
                compaction_background_interval_ms: 0,
                compaction_trigger_files: 1000,
                dynamic_tuning: false,
                ..VortexConfig::default()
            },
        )
        .await
    }

    async fn with_config(fixture: &TestFixture, vortex_config: VortexConfig) -> TestResult<Self> {
        Self::with_key(fixture, vortex_config, Vec::new()).await
    }

    /// A table whose primary key is `primary_key`; none when it is empty.
    async fn with_key(
        fixture: &TestFixture,
        vortex_config: VortexConfig,
        primary_key: Vec<String>,
    ) -> TestResult<Self> {
        let name = "otel_logs";
        let table = Arc::new(
            fixture
                .data_store
                .create(
                    Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                    shared_runtime_env(),
                    CreateTableOptions {
                        table_name: name.to_string(),
                        schema: schema(),
                        primary_key,
                        on_conflict: None,
                        base_path: fixture.data_store.base_path(name),
                        partition_column: None,
                        vortex_config,
                    },
                )
                .await?,
        );
        // As the accelerator does: without the evictor, the last scan's cached view
        // keeps its snapshot directory from the sweep for as long as the table lives.
        table.init_scan_view_cache();
        let ctx = session(true)?;
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
        Ok(Self {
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

    /// Deletes the DEBUG rows after minute `after`, from the table and the
    /// oracle.
    async fn delete_debug_after(&mut self, after: i64) -> TestResult {
        let bound = ScalarValue::TimestampNanosecond(Some(nanos(after)), Some("UTC".into()));
        let predicate = col("severity_text")
            .eq(lit("DEBUG"))
            .and(col("timestamp").gt(lit(bound)));
        let plan = self
            .table
            .delete_from(&self.ctx.state(), vec![predicate])
            .await?;
        datafusion::physical_plan::collect(plan, self.ctx.task_ctx()).await?;
        let oracle = self.oracle()?;
        self.oracle_rows = oracle
            .sql(&format!(
                "SELECT * FROM otel_logs WHERE (severity_text = 'DEBUG' \
                 AND timestamp > TIMESTAMP '{}') IS NOT TRUE",
                at(after, 0)
            ))
            .await?
            .collect()
            .await?;
        Ok(())
    }

    fn oracle(&self) -> TestResult<SessionContext> {
        let ctx = session(false)?;
        let table = MemTable::try_new(schema(), vec![self.oracle_rows.clone()])?;
        ctx.register_table("otel_logs", Arc::new(table))?;
        Ok(ctx)
    }

    /// Requires every 15-minute statement's plan to wrap its partial aggregate
    /// in the node that serves it from the cache. (The five-minute window
    /// holds no file yet, so the optimizer answers it without a scan.)
    async fn assert_wrapped(&self, now: &str) -> TestResult {
        for (name, statement) in STATEMENTS.iter().filter(|(name, _)| *name != "errors_5m") {
            let sql = statement.replace("{now}", now);
            let plan = rendered(&self.ctx, &format!("EXPLAIN {sql}"))
                .await?
                .into_iter()
                .map(|row| row.join(" | "))
                .collect::<Vec<_>>()
                .join("\n");
            if !plan.contains("CayenneFileAggregateExec") {
                return Err(format!(
                    "{name}: the partial aggregate is not served by the per-file aggregate cache:\n{plan}"
                )
                .into());
            }
        }
        Ok(())
    }

    /// Runs every statement over the window ending at `now` and compares each
    /// answer with the oracle's. Returns the cache counters' change over the
    /// fifteen-minute statements, the ones with whole files in their window.
    async fn run(&self, now: &str, label: &str) -> TestResult<Phase> {
        let oracle = self.oracle()?;
        let mut fifteen = Phase::default();
        for (name, statement) in STATEMENTS {
            let sql = statement.replace("{now}", now);
            let before = self.table.file_aggregate_cache_counters();
            let actual = rendered(&self.ctx, &sql).await?;
            let after = self.table.file_aggregate_cache_counters();
            let expected = rendered(&oracle, &sql).await?;
            // The five-minute window holds no row until the fifth file lands;
            // every other statement must find rows.
            let vacuous = expected.is_empty()
                || (!ZERO_BY_DESIGN.contains(name)
                    && expected.iter().any(|row| row.iter().any(|v| v == "0")));
            if vacuous && *name != "errors_5m" {
                return Err(format!(
                    "{label}: {name} over the window ending {now} must find rows, so the comparison is not vacuous; the oracle answered {expected:?}"
                )
                .into());
            }
            if *name == ESTIMATED {
                compare_estimates(label, name, &actual, &expected)?;
            } else if let Some((_, tolerances)) = TOLERANT.iter().find(|(n, _)| n == name) {
                compare_within(label, name, tolerances, &actual, &expected)?;
            } else if actual != expected {
                let plan = rendered(&self.ctx, &format!("EXPLAIN {sql}")).await?;
                return Err(format!(
                    "{label}: {name} over the window ending {now} answered\n{actual:?}\nbut the oracle answered\n{expected:?}\nplan: {plan:?}"
                )
                .into());
            }
            if *name != "errors_5m" {
                fifteen.runs += after.runs - before.runs;
                fifteen.hits += after.hits - before.hits;
                fifteen.fills += after.fills - before.fills;
                fifteen.inserts += after.inserts - before.inserts;
                fifteen.unproven_files += after.unproven_files - before.unproven_files;
                fifteen.fresh_files += after.fresh_files - before.fresh_files;
                fifteen.proofs += after.proofs - before.proofs;
                fifteen.statements.push(format!(
                    "{name}: hits {} fills {} fresh {} unproven {}",
                    after.hits - before.hits,
                    after.fills - before.fills,
                    after.fresh_files - before.fresh_files,
                    after.unproven_files - before.unproven_files
                ));
            }
        }
        Ok(fifteen)
    }
}

/// How the 15-minute statements of one run used the cache, in all and each.
#[derive(Debug, Default)]
struct Phase {
    runs: u64,
    hits: u64,
    fills: u64,
    inserts: u64,
    unproven_files: u64,
    fresh_files: u64,
    /// Files opened to prove the window's bound on them.
    proofs: u64,
    statements: Vec<String>,
}

/// The estimated percentile per service: the same services, each within
/// [`P99_TOLERANCE_MS`] of the oracle's estimate.
fn compare_estimates(
    label: &str,
    name: &str,
    actual: &[Vec<String>],
    expected: &[Vec<String>],
) -> TestResult {
    let by_service = |rows: &[Vec<String>]| -> TestResult<Vec<(String, f64)>> {
        let mut values = rows
            .iter()
            .map(|row| match row.as_slice() {
                [service, value] => Ok((service.clone(), value.parse::<f64>()?)),
                other => Err(format!("unexpected row {other:?}").into()),
            })
            .collect::<TestResult<Vec<_>>>()?;
        values.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(values)
    };
    let actual = by_service(actual)?;
    let expected = by_service(expected)?;
    let services =
        |values: &[(String, f64)]| values.iter().map(|v| v.0.clone()).collect::<Vec<_>>();
    if services(&actual) != services(&expected) {
        return Err(format!(
            "{label}: {name} answered services {actual:?}, the oracle {expected:?}"
        )
        .into());
    }
    for ((service, value), (_, oracle)) in actual.iter().zip(&expected) {
        if (value - oracle).abs() > P99_TOLERANCE_MS {
            return Err(format!(
                "{label}: {name} estimated {value} for service {service}, the oracle {oracle}: more than {P99_TOLERANCE_MS} apart"
            )
            .into());
        }
    }
    Ok(())
}

/// Each row of `actual` against the same row of `expected`, each column within
/// its [`Tolerance`].
fn compare_within(
    label: &str,
    name: &str,
    tolerances: &[Tolerance],
    actual: &[Vec<String>],
    expected: &[Vec<String>],
) -> TestResult {
    if actual.len() != expected.len() {
        return Err(format!(
            "{label}: {name} answered {} rows, the oracle {}: {actual:?} vs {expected:?}",
            actual.len(),
            expected.len()
        )
        .into());
    }
    for (row, (got, want)) in actual.iter().zip(expected).enumerate() {
        if got.len() != tolerances.len() || want.len() != tolerances.len() {
            return Err(format!(
                "{label}: {name} row {row} has {} columns, the oracle's {}, the tolerances {}",
                got.len(),
                want.len(),
                tolerances.len()
            )
            .into());
        }
        for ((value, oracle), tolerance) in got.iter().zip(want).zip(tolerances) {
            let close = match tolerance {
                Tolerance::Exact => value == oracle,
                _ if value == "NULL" || oracle == "NULL" => value == oracle,
                Tolerance::Relative(fraction) => {
                    let (value, oracle) = (value.parse::<f64>()?, oracle.parse::<f64>()?);
                    (value - oracle).abs() <= fraction * oracle.abs()
                }
                Tolerance::Absolute(distance) => {
                    (value.parse::<f64>()? - oracle.parse::<f64>()?).abs() <= *distance
                }
            };
            if !close {
                return Err(format!(
                    "{label}: {name} row {row} answered {got:?}, the oracle {want:?}: {value} and {oracle} differ beyond {tolerance:?}"
                )
                .into());
            }
        }
    }
    Ok(())
}

/// The sequence a dashboard drives: two runs (the first fills the small
/// statements' files, the second admits the others and fills theirs),
/// new files, compaction, a window that cuts a file, and position deletes;
/// every answer exact.
async fn sliding_window_aggregates_match_the_oracle(fixture: TestFixture) -> TestResult {
    let mut table = Fixture::new(&fixture).await?;
    for k in 0..4 {
        table.insert(file_rows(k)?).await?;
    }

    // Window (10:00, 25:00]: files 2 and 3 lie inside, 0 and 1 outside.
    let window_a = at(25, 0);
    table.assert_wrapped(&window_a).await?;
    let first = table.run(&window_a, "first run").await?;
    assert_eq!(
        (first.runs, first.hits, first.fills, first.inserts),
        (
            SMALL_STATEMENTS,
            0,
            2 * SMALL_STATEMENTS,
            2 * SMALL_STATEMENTS
        ),
        "only a small shape's first run consults the cache, and fills files 2 and 3: {first:?}"
    );
    let second = table.run(&window_a, "second run").await?;
    assert_eq!(
        second.runs, FIFTEEN_MINUTE_STATEMENTS,
        "every 15-minute statement consults the cache from its second run: {second:?}"
    );
    assert_eq!(
        second.hits,
        2 * SMALL_STATEMENTS,
        "only the small statements' files were cached before: {second:?}"
    );
    assert_eq!(
        second.fills,
        2 * (FIFTEEN_MINUTE_STATEMENTS - SMALL_STATEMENTS),
        "the second run fills files 2 and 3 for every other 15-minute statement: {second:?}"
    );
    assert_eq!(
        second.inserts, second.fills,
        "every fill is kept: {second:?}"
    );

    // A new file inside the window, and in-memory rows.
    table.insert(file_rows(4)?).await?;
    table.insert(rows(2880..2920)?).await?;
    let third = table.run(&window_a, "after new files").await?;
    assert_eq!(
        third.hits,
        2 * FIFTEEN_MINUTE_STATEMENTS,
        "files 2 and 3 are answered from the cache: {third:?}"
    );
    assert_eq!(
        third.fills, FIFTEEN_MINUTE_STATEMENTS,
        "only the new file 4 is filled: {third:?}"
    );

    // Compaction rewrites every file under new names; its output spans the
    // window's edge, so nothing is cached and every answer is still exact.
    assert!(
        table.table.force_full_compaction().await?,
        "precondition: the compaction must commit"
    );
    table.table.drain_in_flight_maintenance().await?;
    let compacted = table.run(&window_a, "after compaction").await?;
    assert_eq!(
        compacted.hits, 0,
        "compaction left no file cached: {compacted:?}"
    );

    // Window (27:30, 42:30]: the compacted file lies outside, file 5 is cut by
    // the window's edge, file 6 lies inside.
    table.insert(file_rows(5)?).await?;
    table.insert(file_rows(6)?).await?;
    let window_c = at(42, 30);
    let edge_fill = table.run(&window_c, "window cuts a file, filling").await?;
    let edge_hit = table.run(&window_c, "window cuts a file").await?;
    assert_eq!(
        edge_hit.hits, FIFTEEN_MINUTE_STATEMENTS,
        "file 6 is answered from the cache: fill run {edge_fill:?}, hit run {edge_hit:?}"
    );
    assert!(
        edge_hit.unproven_files >= FIFTEEN_MINUTE_STATEMENTS,
        "file 5, cut by the window's edge, is read by every run: {edge_hit:?}"
    );
    assert_eq!(
        [&second, &third, &compacted, &edge_fill, &edge_hit].map(|phase| phase.proofs),
        [0; 5],
        "the statistics each file was listed with decide the window's bound, so no file is opened to prove it"
    );

    // Position deletes in files 5 and 6: file 6's entry no longer matches its
    // deleted rows, so it is filled again under its new deletions.
    table.delete_debug_after(31).await?;
    let deleted_fill = table.run(&window_c, "after deletes, filling").await?;
    assert_eq!(
        deleted_fill.hits, 0,
        "a file whose deleted rows changed is not answered from its old entry: {deleted_fill:?}"
    );
    let deleted_hit = table.run(&window_c, "after deletes").await?;
    assert_eq!(
        deleted_hit.hits, FIFTEEN_MINUTE_STATEMENTS,
        "file 6 is answered from its entry under the new deletions: {deleted_hit:?}"
    );
    // Deletes leave a listed null count an estimate, which proves nothing.
    assert!(
        deleted_hit.proofs >= FIFTEEN_MINUTE_STATEMENTS,
        "file 6's own footer proves the window's bound on it: {deleted_hit:?}"
    );
    Ok(())
}

#[test]
fn sliding_window_aggregates_match_the_oracle_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        sliding_window_aggregates_match_the_oracle,
    )
}

#[test]
fn sliding_window_aggregates_match_the_oracle_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        sliding_window_aggregates_match_the_oracle,
    )
}

/// A `sum` over `Int64` built with [`create_udaf`], so a test can register it
/// under the built-in's name with a volatility of its choosing.
#[derive(Debug, Default)]
struct Int64Sum(Option<i64>);

impl Accumulator for Int64Sum {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
        if let Some(sum) = values
            .first()
            .and_then(|values| arrow::compute::sum(values.as_primitive::<Int64Type>()))
        {
            self.0 = Some(self.0.unwrap_or(0) + sum);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::error::Result<()> {
        self.update_batch(states)
    }

    fn state(&mut self) -> datafusion::error::Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(self.0)])
    }

    fn evaluate(&mut self) -> datafusion::error::Result<ScalarValue> {
        Ok(ScalarValue::Int64(self.0))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

/// A shape one of whose files holds a state too large to keep stops consulting
/// the cache: its first run executes the aggregate directly, its second fills
/// and gives the shape up, and every later run executes the aggregate directly
/// again, without splitting or opening the scan's files first. Every answer is
/// the oracle's.
async fn an_oversized_shape_stops_consulting_the_cache(fixture: TestFixture) -> TestResult {
    let mut table = Fixture::new(&fixture).await?;
    table.insert(rows(0..100_000)?).await?;
    // Tens of thousands of (body, attributes) groups of ~100 bytes each: far
    // more than one file's state may hold.
    let sql = "SELECT body, attributes, count(*) AS n FROM otel_logs GROUP BY body, attributes \
               ORDER BY body NULLS FIRST, attributes NULLS FIRST";
    let plan = rendered(&table.ctx, &format!("EXPLAIN {sql}"))
        .await?
        .into_iter()
        .map(|row| row.join(" | "))
        .collect::<Vec<_>>()
        .join("\n");
    if !plan.contains("CayenneFileAggregateExec") {
        return Err(format!("precondition: the partial aggregate must be wrapped:\n{plan}").into());
    }
    let expected = rendered(&table.oracle()?, sql).await?;
    if expected.len() < 50_000 {
        return Err(format!(
            "precondition: the grouping must be high-cardinality, the oracle has {} groups",
            expected.len()
        )
        .into());
    }
    let mut runs = Vec::new();
    for run in 1..=3 {
        let before = table.table.file_aggregate_cache_counters();
        let actual = rendered(&table.ctx, sql).await?;
        let after = table.table.file_aggregate_cache_counters();
        if actual != expected {
            return Err(format!(
                "run {run} answered {} rows, the oracle {}; first difference at row {:?}",
                actual.len(),
                expected.len(),
                actual.iter().zip(&expected).position(|(a, e)| a != e)
            )
            .into());
        }
        runs.push((
            after.runs - before.runs,
            after.fills - before.fills,
            after.hits - before.hits,
            after.oversized - before.oversized,
        ));
    }
    assert_eq!(
        runs[0],
        (0, 0, 0, 0),
        "(consulted, fills, hits, oversized) of the first run: it executes the aggregate directly"
    );
    assert!(
        runs[1].0 == 1 && runs[1].1 >= 1 && runs[1].3 >= 1,
        "(consulted, fills, hits, oversized) of the second run: it consults the cache, fills, and gives the shape up: {:?}",
        runs[1]
    );
    assert_eq!(
        runs[2],
        (0, 0, 0, 0),
        "(consulted, fills, hits, oversized) of the third run: a given-up shape executes the aggregate directly"
    );
    Ok(())
}

#[test]
fn an_oversized_shape_stops_consulting_the_cache_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        an_oversized_shape_stops_consulting_the_cache,
    )
}

/// (consulted, proofs, unproven files, fills, hits): what one run did, from
/// the cache's counters.
type RunCounts = (u64, u64, u64, u64, u64);

/// A range no file's statistics prove is proven once per file: the shape's
/// first consulting run finds every file unproven, later runs execute the
/// aggregate directly, a run after an insert proves only the new file, and a
/// range of the same shape that every file proves is still answered from the
/// cache. With files listed without statistics, each of those proofs opens its
/// file; with statistics, none does. Every answer is the oracle's.
async fn a_range_no_file_proves_is_proven_once_per_file(
    fixture: TestFixture,
    listed_statistics: bool,
) -> TestResult {
    let mut table = Fixture::new(&fixture).await?;
    table
        .ctx
        .sql(&format!(
            "SET datafusion.execution.collect_statistics = {listed_statistics}"
        ))
        .await?
        .collect()
        .await?;
    for k in 0..3 {
        table.insert(file_rows(k)?).await?;
    }
    // Every file holds `DEBUG` rows, below 'E', and NULL ones, so no file's
    // statistics prove the range.
    let unproven = "SELECT service_name, count(*) AS n FROM otel_logs \
                    WHERE severity_text >= 'E' \
                    GROUP BY service_name ORDER BY service_name NULLS FIRST"
        .to_string();
    // Every row is after the bound, so every file proves it.
    let proven = format!(
        "SELECT service_name, count(*) AS n FROM otel_logs \
         WHERE timestamp > TIMESTAMP '{}' \
         GROUP BY service_name ORDER BY service_name NULLS FIRST",
        at(0, 0)
    );
    for sql in [&unproven, &proven] {
        let plan = rendered(&table.ctx, &format!("EXPLAIN {sql}"))
            .await?
            .into_iter()
            .map(|row| row.join(" | "))
            .collect::<Vec<_>>()
            .join("\n");
        if !plan.contains("CayenneFileAggregateExec") {
            return Err(
                format!("precondition: the partial aggregate must be wrapped:\n{plan}").into(),
            );
        }
    }

    // (statement, files inserted before it, what the run did when each proof
    // opens its file)
    let steps: [(&String, i64, RunCounts); 9] = [
        // The shape's first run executes the aggregate directly.
        (&unproven, 0, (0, 0, 0, 0, 0)),
        // Its second proves the range on every file and finds none proven.
        (&unproven, 0, (1, 3, 3, 0, 0)),
        // Every file is known unproven: the aggregate runs directly.
        (&unproven, 0, (0, 0, 0, 0, 0)),
        // Only the new file is proven.
        (&unproven, 1, (1, 1, 4, 0, 0)),
        (&unproven, 0, (0, 0, 0, 0, 0)),
        // The same shape under another range consults the cache and fills it.
        (&proven, 0, (1, 4, 0, 4, 0)),
        (&proven, 0, (1, 4, 0, 0, 4)),
        // That run replaced the shape's unproven files: proven again, once.
        (&unproven, 0, (1, 4, 4, 0, 0)),
        (&unproven, 0, (0, 0, 0, 0, 0)),
    ];
    let mut next_file = 3;
    for (step, (sql, inserts, expected)) in steps.into_iter().enumerate() {
        for _ in 0..inserts {
            table.insert(file_rows(next_file)?).await?;
            next_file += 1;
        }
        let oracle = rendered(&table.oracle()?, sql).await?;
        let before = table.table.file_aggregate_cache_counters();
        let actual = rendered(&table.ctx, sql).await?;
        let after = table.table.file_aggregate_cache_counters();
        assert_eq!(actual, oracle, "step {step}: the answer is the oracle's");
        assert!(!oracle.is_empty(), "step {step}: the oracle has rows");
        let observed = (
            after.runs - before.runs,
            after.proofs - before.proofs,
            after.unproven_files - before.unproven_files,
            after.fills - before.fills,
            after.hits - before.hits,
        );
        let (runs, opened, unproven_files, fills, hits) = expected;
        let opened = if listed_statistics { 0 } else { opened };
        assert_eq!(
            observed,
            (runs, opened, unproven_files, fills, hits),
            "step {step}: (consulted, proofs, unproven files, fills, hits) of {sql}"
        );
    }
    Ok(())
}

#[test]
fn a_range_no_file_proves_is_proven_once_per_file_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| {
        a_range_no_file_proves_is_proven_once_per_file(fixture, true)
    })
}

#[test]
fn a_range_no_listed_file_proves_is_proven_once_per_footer_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, |fixture| {
        a_range_no_file_proves_is_proven_once_per_file(fixture, false)
    })
}

/// Rows `ids` of a table whose `n` is an `Int32`, or, once `widened`, an
/// `Int64` beside an added `Float64` column `ratio`, `ratio(id)` in each row.
fn measured_rows(
    ids: std::ops::Range<i32>,
    widened: bool,
    ratio: impl Fn(i32) -> Option<f64>,
) -> TestResult<RecordBatch> {
    let service: StringArray = ids.clone().map(|id| Some(format!("s{}", id % 5))).collect();
    let columns: Vec<ArrayRef> = if widened {
        vec![
            Arc::new(service),
            Arc::new(Int64Array::from_iter_values(ids.clone().map(i64::from))),
            Arc::new(ids.map(ratio).collect::<Float64Array>()),
        ]
    } else {
        vec![
            Arc::new(service),
            Arc::new(Int32Array::from_iter_values(ids)),
        ]
    };
    Ok(RecordBatch::try_new(measured_schema(widened), columns)?)
}

fn measured_schema(widened: bool) -> SchemaRef {
    let mut fields = vec![Field::new("service", DataType::Utf8, true)];
    if widened {
        fields.push(Field::new("n", DataType::Int64, true));
        fields.push(Field::new("ratio", DataType::Float64, true));
    } else {
        fields.push(Field::new("n", DataType::Int32, true));
    }
    Arc::new(Schema::new(fields))
}

/// Files listed with statistics that say nothing of the filter's column — it
/// was added after they were written, or holds a NaN, which leaves its bounds
/// out — are opened and stay unproven, while a file whose type was widened, one
/// with a NULL and one the statistics prove are decided without being opened.
/// Every answer is the oracle's.
async fn ranges_over_evolved_columns_match_the_oracle(fixture: TestFixture) -> TestResult {
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                shared_runtime_env(),
                CreateTableOptions {
                    table_name: "measured".to_string(),
                    schema: measured_schema(false),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path("measured"),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 0,
                        compaction_background_interval_ms: 0,
                        compaction_trigger_files: 1000,
                        dynamic_tuning: false,
                        ..VortexConfig::default()
                    },
                },
            )
            .await?,
    );
    common::insert_batch(table.as_ref(), measured_rows(0..600, false, |_| None)?).await?;
    let evolution = arrow_tools::schema_evolution::EvolutionContext {
        constraint_columns: &[],
    };
    let arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) =
        arrow_tools::schema_evolution::classify(
            &measured_schema(false),
            &measured_schema(true),
            &evolution,
        )
    else {
        return Err("widening `n` and adding a nullable column must classify as a widening".into());
    };
    table.evolve_schema_live(&plan).await?;
    let ratio = |id: i32| Some(f64::from(id) / 1000.0);
    let evolved = [
        measured_rows(600..1200, true, ratio)?,
        measured_rows(1200..1800, true, |id| {
            if id == 1500 {
                Some(f64::NAN)
            } else {
                ratio(id)
            }
        })?,
        measured_rows(1800..2400, true, |id| {
            (id != 2000).then(|| ratio(id)).flatten()
        })?,
    ];
    for batch in &evolved {
        common::insert_batch(table.as_ref(), batch.clone()).await?;
    }
    let ctx = session(true)?;
    ctx.register_table("measured", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let oracle = session(false)?;
    let mut oracle_rows = vec![measured_rows(0..600, true, |_| None)?];
    oracle_rows.extend(evolved);
    oracle.register_table(
        "measured",
        Arc::new(MemTable::try_new(measured_schema(true), vec![oracle_rows])?),
    )?;

    // A scan learns which columns each file stores as dictionaries, which the
    // shape of every later plan includes.
    let services = "SELECT count(DISTINCT service) AS n FROM measured";
    assert_eq!(
        rendered(&ctx, services).await?,
        rendered(&oracle, services).await?
    );

    // (range, what its second run did): four files, of which the first was
    // written before the widening, the third holds a NaN and the fourth a NULL.
    let cases: [(&str, RunCounts); 4] = [
        // Every file proves it, the first by its widened bounds.
        ("n >= 0", (1, 0, 0, 4, 0)),
        // The first file straddles it, the others prove it.
        ("n > 300", (1, 0, 1, 0, 3)),
        // The first file has no `ratio` and the third no bounds for it, so both
        // are opened; neither they nor the fourth, with a NULL, prove it.
        ("ratio >= 0", (1, 2, 3, 0, 1)),
        ("ratio < 100", (1, 2, 3, 0, 1)),
    ];
    for (range, expected) in cases {
        let sql = format!(
            "SELECT service, count(*) AS n FROM measured WHERE {range} \
             GROUP BY service ORDER BY service"
        );
        let answer = rendered(&oracle, &sql).await?;
        assert!(!answer.is_empty(), "{range}: the oracle has rows");
        let plan = rendered(&ctx, &format!("EXPLAIN {sql}")).await?;
        assert!(
            format!("{plan:?}").contains("CayenneFileAggregateExec"),
            "{range}: the partial aggregate is not served by the per-file aggregate cache: {plan:#?}"
        );
        // `n` and `ratio` ranges alike share one shape, which consults the
        // cache from its second run.
        if table.file_aggregate_cache_counters().runs == 0 {
            assert_eq!(rendered(&ctx, &sql).await?, answer, "{range}, first run");
        }
        let before = table.file_aggregate_cache_counters();
        assert_eq!(rendered(&ctx, &sql).await?, answer, "{range}");
        let after = table.file_aggregate_cache_counters();
        assert_eq!(
            (
                after.runs - before.runs,
                after.proofs - before.proofs,
                after.unproven_files - before.unproven_files,
                after.fills - before.fills,
                after.hits - before.hits,
            ),
            expected,
            "(consulted, proofs, unproven files, fills, hits) of {range}"
        );
    }
    Ok(())
}

#[test]
fn ranges_over_evolved_columns_match_the_oracle_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        ranges_over_evolved_columns_match_the_oracle,
    )
}

#[test]
fn ranges_over_evolved_columns_match_the_oracle_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        ranges_over_evolved_columns_match_the_oracle,
    )
}

/// An aggregate that declares repeated evaluation may change its result is
/// never answered from the cache: its partial aggregate is left unwrapped,
/// while the same aggregate declared immutable is wrapped.
async fn a_volatile_aggregate_is_not_cached(fixture: TestFixture) -> TestResult {
    let mut table = Fixture::new(&fixture).await?;
    for k in 0..4 {
        table.insert(file_rows(k)?).await?;
    }
    let sql = format!(
        "EXPLAIN SELECT service_name, sum(d) AS total \
         FROM (SELECT service_name, json_get_int(attributes, 'duration_ms') AS d FROM otel_logs \
         WHERE timestamp > TIMESTAMP '{}' - INTERVAL '15 minutes') GROUP BY 1",
        at(25, 0)
    );
    for (volatility, wrapped) in [(Volatility::Immutable, true), (Volatility::Volatile, false)] {
        table.ctx.register_udaf(create_udaf(
            "sum",
            vec![DataType::Int64],
            Arc::new(DataType::Int64),
            volatility,
            Arc::new(|_| Ok(Box::new(Int64Sum::default()))),
            Arc::new(vec![DataType::Int64]),
        ));
        let plan = rendered(&table.ctx, &sql)
            .await?
            .into_iter()
            .map(|row| row.join(" | "))
            .collect::<Vec<_>>()
            .join("\n");
        if plan.contains("CayenneFileAggregateExec") != wrapped {
            return Err(format!(
                "a {volatility:?} sum must {}be served by the per-file aggregate cache:\n{plan}",
                if wrapped { "" } else { "not " }
            )
            .into());
        }
    }
    Ok(())
}

#[test]
fn a_volatile_aggregate_is_not_cached_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, a_volatile_aggregate_is_not_cached)
}

/// Rows `ids` as [`rows`] makes them, each `body` but the timeouts given 48
/// hexadecimal digits of noise, so a file's size follows its row count rather
/// than how well its values compress.
fn noisy_rows(ids: std::ops::Range<i64>) -> TestResult<RecordBatch> {
    let batch = rows(ids.clone())?;
    let body: StringArray = batch
        .column(3)
        .as_string::<i32>()
        .iter()
        .zip(ids)
        .map(|(body, id)| {
            body.map(|body| {
                if body.contains("timeout") {
                    return body.to_string();
                }
                let u = id.cast_unsigned();
                format!(
                    "{body} {:016x}{:016x}{:016x}",
                    u.wrapping_mul(0x9E37_79B9_7F4A_7C15),
                    u.wrapping_mul(0xC2B2_AE3D_27D4_EB4F),
                    u.wrapping_mul(0x1656_67B1_9E37_79F9)
                )
            })
        })
        .collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    columns[3] = Arc::new(body);
    Ok(RecordBatch::try_new(schema(), columns)?)
}

/// Paths of the `.vortex` files under `dir`, at any depth, with their link
/// counts. A directory or a file that is removed while this walks, as the
/// sweep of a retired directory removes them, is left out: it is no longer
/// under `dir`.
#[cfg(unix)]
fn vortex_links(dir: &std::path::Path) -> TestResult<Vec<(std::path::PathBuf, u64)>> {
    use std::os::unix::fs::MetadataExt;
    let removed = |source: &std::io::Error| source.kind() == std::io::ErrorKind::NotFound;
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(source) if removed(&source) => continue,
            Err(source) => return Err(source.into()),
        };
        for entry in entries {
            let path = match entry {
                Ok(entry) => entry.path(),
                Err(source) if removed(&source) => continue,
                Err(source) => return Err(source.into()),
            };
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "vortex") {
                match std::fs::metadata(&path) {
                    Ok(metadata) => found.push((path, metadata.nlink())),
                    Err(source) if removed(&source) => {}
                    Err(source) => return Err(source.into()),
                }
            }
        }
    }
    Ok(found)
}

/// The statements of the carried-files check: the window holds every row, so
/// every file is cacheable. The first two are aggregates the per-file
/// aggregate cache answers; the third selects rows, so only the predicate
/// cache's positions serve it.
const CARRY_STATEMENTS: &[&str] = &[
    "SELECT count(*) AS n FROM otel_logs WHERE body LIKE '%timeout%' \
     AND timestamp > TIMESTAMP '2025-12-31 00:00:00'",
    "SELECT service_name, count(*) AS n FROM otel_logs \
     WHERE timestamp > TIMESTAMP '2025-12-31 00:00:00' \
     GROUP BY 1 ORDER BY n DESC, service_name NULLS FIRST",
    "SELECT timestamp, service_name FROM otel_logs WHERE body LIKE '%timeout%' \
     ORDER BY timestamp, service_name NULLS FIRST",
];

/// The aggregates among [`CARRY_STATEMENTS`].
const CARRY_AGGREGATES: u64 = 2;

impl Fixture {
    /// Runs [`CARRY_STATEMENTS`] and compares each answer with the oracle's.
    async fn run_carry_statements(&self, label: &str) -> TestResult {
        let oracle = self.oracle()?;
        for sql in CARRY_STATEMENTS {
            let actual = rendered(&self.ctx, sql).await?;
            let expected = rendered(&oracle, sql).await?;
            if expected.is_empty() {
                return Err(format!("{label}: the oracle found no rows for {sql}").into());
            }
            if actual != expected {
                return Err(format!(
                    "{label}: {sql} answered\n{actual:?}\nbut the oracle answered\n{expected:?}"
                )
                .into());
            }
        }
        Ok(())
    }

    fn cached_file_names(&self) -> HashSet<String> {
        self.table
            .file_aggregate_cache_entries()
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }
}

/// A subset compaction rewrites the small files and hard-links the others,
/// unchanged, into the new snapshot's directory; the sweep of the retired
/// directory then unlinks their old names. They are the same files, so the
/// next run must still answer them from the per-file aggregate cache and the
/// predicate cache, and compute only the file the compaction wrote.
#[cfg(unix)]
async fn a_subset_compaction_keeps_the_cache_entries_of_the_files_it_carries(
    fixture: TestFixture,
) -> TestResult {
    let mut table = Fixture::with_config(
        &fixture,
        VortexConfig {
            // Small below 256 KiB, settled from 1 MiB: an 8,000-row file sits
            // between them, so a compaction of the small files leaves it out.
            target_vortex_file_size_mb: 1,
            compaction_trigger_files: 4,
            compaction_max_files_per_pick: 4,
            inline_max_rows: 100,
            compaction_background_interval_ms: 0,
            dynamic_tuning: false,
            ..VortexConfig::default()
        },
    )
    .await?;
    for k in 0..3 {
        table
            .insert(noisy_rows(k * 8_000..(k + 1) * 8_000)?)
            .await?;
    }
    table.table.drain_in_flight_maintenance().await?;
    let table_dir = std::path::PathBuf::from(fixture.data_store.base_path("otel_logs"));
    let sizes: Vec<u64> = vortex_links(&table_dir)?
        .iter()
        .map(|(path, _)| std::fs::metadata(path).map(|m| m.len()))
        .collect::<Result<_, _>>()?;
    assert!(
        sizes.len() == 3
            && sizes
                .iter()
                .all(|&size| (256 * 1024..1024 * 1024).contains(&size)),
        "precondition: three files between the small and settled sizes, so no compaction picks them: {sizes:?}"
    );

    // The second run admits and fills; the third is answered from the caches.
    for run in ["first", "second", "third"] {
        table.run_carry_statements(run).await?;
    }
    let cached = table.cached_file_names();
    assert_eq!(
        cached.len(),
        3,
        "precondition: all three files cached: {cached:?}"
    );

    // Four small files: a compaction of the small tier, which leaves the
    // three larger files as they are.
    for k in 0..4 {
        let start = 24_000 + k * 2_000;
        table.insert(noisy_rows(start..start + 2_000)?).await?;
    }
    for _ in 0..20 {
        if table.table.last_small_file_compact_path() == cayenne::LastSmallFileCompactPath::Subset {
            break;
        }
        table.table.maybe_compact_small_files().await?;
    }
    table.table.drain_in_flight_maintenance().await?;
    assert_eq!(
        table.table.last_small_file_compact_path(),
        cayenne::LastSmallFileCompactPath::Subset,
        "precondition: a subset compaction ran"
    );
    let linked = vortex_links(&table_dir)?
        .into_iter()
        .filter(|(_, links)| *links >= 2)
        .count();
    assert!(
        linked >= 2,
        "precondition: the compaction hard-linked the files it left unchanged ({linked} names with a second link)"
    );
    // The compaction scheduled the sweep of the directory it retired; that sweep
    // defers a directory inside the cleanup grace and comes back after it.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let still_linked = loop {
        let still_linked: Vec<_> = vortex_links(&table_dir)?
            .into_iter()
            .filter(|(_, links)| *links >= 2)
            .collect();
        if still_linked.is_empty() || std::time::Instant::now() >= deadline {
            break still_linked;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    assert!(
        still_linked.is_empty(),
        "precondition: within 60 s the sweep unlinked the retired directory's names: {still_linked:?}"
    );
    table.table.drain_in_flight_maintenance().await?;

    let aggregates = table.table.file_aggregate_cache_counters();
    let positions = table.table.predicate_cache_counters();
    table.run_carry_statements("after the sweep").await?;
    let aggregates = (table.table.file_aggregate_cache_counters(), aggregates);
    let positions = (table.table.predicate_cache_counters(), positions);
    let now = table.cached_file_names();
    let carried = now.intersection(&cached).count();
    let written = u64::try_from(now.difference(&cached).count())?;
    assert!(
        written >= 1,
        "precondition: the compaction's output is cached too: before {cached:?}, after {now:?}"
    );
    // Both caches keep the three carried files. Only the compaction's new
    // files need their aggregates and predicate positions computed on read.
    assert_eq!(
        (
            carried,
            aggregates.0.hits - aggregates.1.hits,
            aggregates.0.fills - aggregates.1.fills,
            positions.0.fills - positions.1.fills,
        ),
        (3, 3 * CARRY_AGGREGATES, written * CARRY_AGGREGATES, written),
        "(carried files, aggregate hits, aggregate fills, filter fills) on the run after the sweep: \
         aggregates {aggregates:?}, positions {positions:?}, before {cached:?}, after {now:?}"
    );
    table
        .run_carry_statements("repeated after the sweep")
        .await?;
    let hot = table.table.predicate_cache_counters();
    assert_eq!(hot.fills, positions.0.fills);
    assert_eq!(hot.hits - positions.0.hits, 3 + written);
    Ok(())
}

/// Rows of the file a subset compaction leaves where it is: 8,000 rows, which
/// [`merge_config`] puts between the small and the settled sizes, spanning
/// minutes 0 to 66:40.
const UNPICKED_ROWS: i64 = 8_000;

/// Rows of each of the four small files a compaction merges: 3:45 of rows, so
/// the four together span minutes 66:40 to 81:40.
const MERGED_FILE_ROWS: i64 = 450;
/// Rows of one write the table keeps in memory: under `merge_config`'s `inline_max_rows`.
const ROWS_IN_MEMORY: i64 = 60;

/// Small below 256 KiB, settled from 1 MiB; a pass merges four small files.
fn merge_config() -> VortexConfig {
    VortexConfig {
        target_vortex_file_size_mb: 1,
        compaction_trigger_files: 4,
        compaction_max_files_per_pick: 4,
        inline_max_rows: 100,
        compaction_background_interval_ms: 0,
        dynamic_tuning: false,
        ..VortexConfig::default()
    }
}

impl Fixture {
    /// A table, keyed by `primary_key` when that is not empty, of one file no
    /// compaction picks and four small files, the only files inside the window
    /// ending at the returned time, with every 15-minute statement's state of
    /// each small file cached. No compaction runs until the returned guard is
    /// dropped.
    async fn with_cached_small_files(
        fixture: &TestFixture,
        primary_key: Vec<String>,
    ) -> TestResult<(Self, String, tokio::sync::OwnedRwLockWriteGuard<()>)> {
        let mut table = Self::with_key(fixture, merge_config(), primary_key).await?;
        table.insert(noisy_rows(0..UNPICKED_ROWS)?).await?;
        table.table.drain_in_flight_maintenance().await?;
        let hold = table.table.hold_compaction().await;
        for k in 0..4 {
            let start = UNPICKED_ROWS + k * MERGED_FILE_ROWS;
            table.insert(rows(start..start + MERGED_FILE_ROWS)?).await?;
        }
        // Window (66:40, 81:40]: the four small files and nothing else.
        let now = at(81, 40);
        let first = table.run(&now, "first run").await?;
        let second = table.run(&now, "second run").await?;
        let third = table.run(&now, "third run").await?;
        assert_eq!(
            (first.fills, second.fills, third.hits, third.fills),
            (
                4 * SMALL_STATEMENTS,
                4 * (FIFTEEN_MINUTE_STATEMENTS - SMALL_STATEMENTS),
                4 * FIFTEEN_MINUTE_STATEMENTS,
                0
            ),
            "precondition: the first run fills the four small files for the small statements, the \
             second for every other 15-minute statement, and the third answers them all from the \
             cache: first {first:?}, second {second:?}, third {third:?}"
        );
        Ok((table, now, hold))
    }

    /// The rows the table holds in memory, not in a data file.
    async fn rows_in_memory(&self, fixture: &TestFixture) -> TestResult<i64> {
        let entries = fixture
            .catalog
            .get_inlined_data(self.table.table_id())
            .await?;
        Ok(entries.iter().map(|entry| entry.record_count).sum())
    }

    /// Runs small-file compaction until a subset pass has committed.
    async fn merge_small_files(&self) -> TestResult {
        for _ in 0..20 {
            if self.table.last_small_file_compact_path()
                == cayenne::LastSmallFileCompactPath::Subset
            {
                break;
            }
            self.table.maybe_compact_small_files().await?;
        }
        self.table.drain_in_flight_maintenance().await?;
        assert_eq!(
            self.table.last_small_file_compact_path(),
            cayenne::LastSmallFileCompactPath::Subset,
            "precondition: a subset compaction ran"
        );
        Ok(())
    }
}

/// A compaction that merges small files writes their rows under a new name.
/// The states the cache holds for the merged files, merged group by group, are
/// that file's states, so the run after the compaction aggregates no data
/// file again, and every answer still equals the oracle's.
async fn a_compaction_hands_its_output_the_states_of_the_files_it_merged(
    fixture: TestFixture,
) -> TestResult {
    let (table, now, hold) = Fixture::with_cached_small_files(&fixture, Vec::new()).await?;
    let cached = table.cached_file_names();
    let before = table.table.file_aggregate_cache_counters();
    drop(hold);
    table.merge_small_files().await?;
    let carried = table.table.file_aggregate_cache_counters().carried - before.carried;

    let after = table.run(&now, "after the compaction").await?;
    let now_cached = table.cached_file_names();
    let written = now_cached.difference(&cached).count();
    // One entry for each 15-minute statement; the five-minute statement holds
    // no state for the files its window's edge leaves out, so it has none.
    assert_eq!(
        (written, carried, after.hits, after.fills),
        (1, FIFTEEN_MINUTE_STATEMENTS, FIFTEEN_MINUTE_STATEMENTS, 0),
        "(files the compaction wrote, entries it handed them, hits, fills) on the run after the \
         compaction: {after:?}, before {cached:?}, after {now_cached:?}"
    );
    Ok(())
}

#[test]
fn a_compaction_hands_its_output_the_states_of_the_files_it_merged_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        a_compaction_hands_its_output_the_states_of_the_files_it_merged,
    )
}

#[test]
fn a_compaction_hands_its_output_the_states_of_the_files_it_merged_object_native()
-> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        a_compaction_hands_its_output_the_states_of_the_files_it_merged,
    )
}

/// Rows the table still holds in memory stay there through a compaction: its
/// output holds the merged files' rows and no others, so it is handed their
/// states, and the run after it reads the rows in memory beside that file.
/// Every answer still equals the oracle's.
async fn a_compaction_beside_rows_in_memory_hands_its_output_the_merged_files_states(
    fixture: TestFixture,
) -> TestResult {
    let (mut table, now, hold) = Fixture::with_cached_small_files(&fixture, Vec::new()).await?;
    // Fewer rows than `inline_max_rows`, inside the window.
    let first = UNPICKED_ROWS + 4 * MERGED_FILE_ROWS - 100;
    table.insert(rows(first..first + ROWS_IN_MEMORY)?).await?;
    let held_before = table.rows_in_memory(&fixture).await?;
    table.run(&now, "with rows in memory").await?;
    let before = table.table.file_aggregate_cache_counters();
    drop(hold);
    table.merge_small_files().await?;
    let carried = table.table.file_aggregate_cache_counters().carried - before.carried;
    let held_after = table.rows_in_memory(&fixture).await?;

    let after = table.run(&now, "after the compaction").await?;
    assert_eq!(
        (held_before, held_after, carried, after.hits, after.fills),
        (
            ROWS_IN_MEMORY,
            ROWS_IN_MEMORY,
            FIFTEEN_MINUTE_STATEMENTS,
            FIFTEEN_MINUTE_STATEMENTS,
            0
        ),
        "(rows in memory before and after the compaction, entries it handed its output, hits, \
         fills) on the run after the compaction: {after:?}"
    );
    Ok(())
}

#[test]
fn a_compaction_beside_rows_in_memory_hands_its_output_the_merged_files_states_sqlite()
-> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        a_compaction_beside_rows_in_memory_hands_its_output_the_merged_files_states,
    )
}

#[test]
fn a_compaction_beside_rows_in_memory_hands_its_output_the_merged_files_states_object_native()
-> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        a_compaction_beside_rows_in_memory_hands_its_output_the_merged_files_states,
    )
}

/// A compaction that applies position deletes drops the deleted rows, so its
/// output does not hold the rows the merged files' cached states describe: it
/// is handed none, and the next run computes it.
async fn a_compaction_that_drops_deleted_rows_hands_its_output_no_state(
    fixture: TestFixture,
) -> TestResult {
    let (mut table, now, hold) = Fixture::with_cached_small_files(&fixture, Vec::new()).await?;
    // DEBUG rows after minute 70: rows of the small files only. Deleted while
    // no compaction runs, so the pass below is the one that meets the delete:
    // a pass the delete overtook would give way to a full rewrite instead.
    table.delete_debug_after(70).await?;
    table.run(&now, "after the delete").await?;
    let before = table.table.file_aggregate_cache_counters();
    drop(hold);
    table.merge_small_files().await?;
    let carried = table.table.file_aggregate_cache_counters().carried - before.carried;

    // Compared with the oracle before the counters are looked at: a state
    // handed over here would count the deleted rows.
    let after = table.run(&now, "after the compaction").await?;
    assert_eq!(
        (carried, after.hits, after.fills),
        (0, 0, FIFTEEN_MINUTE_STATEMENTS),
        "(entries the compaction handed its output, hits, fills) on the run after the \
         compaction: {after:?}"
    );
    Ok(())
}

#[test]
fn a_compaction_that_drops_deleted_rows_hands_its_output_no_state_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        a_compaction_that_drops_deleted_rows_hands_its_output_no_state,
    )
}

#[test]
fn a_compaction_that_drops_deleted_rows_hands_its_output_no_state_object_native()
-> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        a_compaction_that_drops_deleted_rows_hands_its_output_no_state,
    )
}

/// A table with a primary key hides a deleted row behind a key deletion until
/// a rewrite drops it. A compaction that runs beside one may drop rows of the
/// files it merges, so it hands its output no state.
async fn a_compaction_beside_a_key_deletion_hands_its_output_no_state(
    fixture: TestFixture,
) -> TestResult {
    // Every row has its own timestamp.
    let key = vec!["timestamp".to_string()];
    let (mut table, now, hold) = Fixture::with_cached_small_files(&fixture, key).await?;
    // DEBUG rows after minute 70: rows of the small files only. Deleted while
    // no compaction runs, so the pass below is the one that meets the delete.
    table.delete_debug_after(70).await?;
    table.run(&now, "after the delete").await?;
    let before = table.table.file_aggregate_cache_counters();
    drop(hold);
    table.merge_small_files().await?;
    let carried = table.table.file_aggregate_cache_counters().carried - before.carried;

    let after = table.run(&now, "after the compaction").await?;
    assert_eq!(
        carried, 0,
        "entries the compaction handed its output; the run after it: {after:?}"
    );
    Ok(())
}

#[test]
fn a_compaction_beside_a_key_deletion_hands_its_output_no_state_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        a_compaction_beside_a_key_deletion_hands_its_output_no_state,
    )
}

#[test]
fn a_compaction_beside_a_key_deletion_hands_its_output_no_state_object_native() -> Result<(), String>
{
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        a_compaction_beside_a_key_deletion_hands_its_output_no_state,
    )
}

#[cfg(unix)]
#[test]
fn a_subset_compaction_keeps_the_cache_entries_of_the_files_it_carries_sqlite() -> Result<(), String>
{
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        a_subset_compaction_keeps_the_cache_entries_of_the_files_it_carries,
    )
}

/// `count(*)` of the rows `filter` keeps in the 15 minutes before `now`.
fn total(filter: &str, now: &str) -> String {
    format!(
        "SELECT count(*) AS n FROM otel_logs WHERE {filter} \
         AND timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes'"
    )
}

/// `counted` per `bucket` of the rows [`total`] counts.
fn chart(bucket: &str, counted: &str, filter: &str, now: &str) -> String {
    format!(
        "SELECT {bucket} AS bucket, {counted} AS n FROM otel_logs WHERE {filter} \
         AND timestamp > TIMESTAMP '{now}' - INTERVAL '15 minutes' GROUP BY 1 ORDER BY 1 NULLS FIRST"
    )
}

/// (files aggregated to fill an entry, entries kept, files answered from an
/// entry) in one run.
type FileCounts = (u64, u64, u64);

/// Runs `sql` on `ctx` and `oracle`, requires the same answer, and returns how
/// the run used `table`'s cache.
async fn counted_run(
    table: &CayenneTableProvider,
    ctx: &SessionContext,
    oracle: &SessionContext,
    label: &str,
    sql: &str,
) -> TestResult<FileCounts> {
    let expected = rendered(oracle, sql).await?;
    let before = table.file_aggregate_cache_counters();
    let actual = rendered(ctx, sql).await?;
    let after = table.file_aggregate_cache_counters();
    assert_eq!(
        actual, expected,
        "{label}: the answer is the oracle's: {sql}"
    );
    Ok((
        after.fills - before.fills,
        after.inserts - before.inserts,
        after.hits - before.hits,
    ))
}

const MINUTE: &str = "date_trunc('minute', timestamp)";
const TIMEOUTS: &str = "body LIKE '%timeout%'";

/// The first run of a chart keeps each file's counts per time bucket. Those
/// answer the same chart over another window and the total over the same
/// filter, and nothing else: not another time unit or zone, another filter, or
/// a count of a column's values. Every answer is the oracle's, over a window
/// that cuts a file.
async fn a_charts_file_states_answer_its_total(fixture: TestFixture) -> TestResult {
    let mut table = Fixture::new(&fixture).await?;
    for k in 0..4 {
        table.insert(file_rows(k)?).await?;
    }
    let oracle = table.oracle()?;
    // Both windows hold files 2 and 3 whole; the second cuts file 1.
    let (now, earlier) = (at(25, 0), at(22, 0));
    let narrower = format!("{TIMEOUTS} AND severity_text = 'ERROR'");
    let kolkata = "date_trunc('day', timestamp AT TIME ZONE 'Asia/Kolkata')";
    let warnings = "severity_text = 'WARN'";
    let nothing = "body LIKE '%no such text%'";
    let steps: Vec<(&str, String, FileCounts)> = vec![
        (
            "a chart's first run keeps its files' states",
            chart(MINUTE, "count(*)", TIMEOUTS, &now),
            (2, 2, 0),
        ),
        ("its total takes them", total(TIMEOUTS, &now), (0, 0, 2)),
        (
            "the chart over another window takes them",
            chart(MINUTE, "count(*)", TIMEOUTS, &earlier),
            (0, 0, 2),
        ),
        (
            "the total over another window takes them",
            total(TIMEOUTS, &earlier),
            (0, 0, 2),
        ),
        (
            "a chart by the hour does not",
            chart("date_trunc('hour', timestamp)", "count(*)", TIMEOUTS, &now),
            (2, 2, 0),
        ),
        (
            "a chart in another time zone does not",
            chart(kolkata, "count(*)", TIMEOUTS, &now),
            (2, 2, 0),
        ),
        (
            "a total under a narrower filter does not",
            total(&narrower, &now),
            (2, 2, 0),
        ),
        (
            "a count of a column's values does not",
            total(TIMEOUTS, &now).replace("count(*)", "count(service_name)"),
            (2, 2, 0),
        ),
        (
            "a chart that counts a column's values",
            chart(MINUTE, "count(service_name)", warnings, &now),
            (2, 2, 0),
        ),
        (
            "leaves nothing for a total of rows",
            total(warnings, &now),
            (2, 2, 0),
        ),
        (
            "a chart under a narrower filter",
            chart(
                MINUTE,
                "count(*)",
                "service_name = 'cart' AND severity_text = 'INFO'",
                &now,
            ),
            (2, 2, 0),
        ),
        (
            "leaves nothing for a total under a wider one",
            total("service_name = 'cart'", &now),
            (2, 2, 0),
        ),
        (
            "a chart no row passes",
            chart(MINUTE, "count(*)", nothing, &now),
            (2, 2, 0),
        ),
        ("leaves its total zeros", total(nothing, &now), (0, 0, 2)),
    ];
    for (label, sql, expected) in steps {
        let counts = counted_run(&table.table, &table.ctx, &oracle, label, &sql).await?;
        assert_eq!(
            counts, expected,
            "{label}: (files filled, entries kept, files answered from the cache) of {sql}"
        );
    }

    // Deletes leave the files under new selections, which the old states do not
    // describe; the chart's next run keeps new ones and its total takes those.
    table.delete_debug_after(11).await?;
    let oracle = table.oracle()?;
    for (label, sql, expected) in [
        ("a total after deletes", total(warnings, &now), (2, 2, 0)),
        (
            "a chart after deletes",
            chart(MINUTE, "count(*)", TIMEOUTS, &now),
            (2, 2, 0),
        ),
        ("its total after deletes", total(TIMEOUTS, &now), (0, 0, 2)),
        // Deletes leave the listed statistics estimates, which prove nothing.
        (
            "a new total's first run opens no file to prove the window on it",
            total("body LIKE '%time%'", &now),
            (0, 0, 0),
        ),
        (
            "its second run does",
            total("body LIKE '%time%'", &now),
            (2, 2, 0),
        ),
    ] {
        let counts = counted_run(&table.table, &table.ctx, &oracle, label, &sql).await?;
        assert_eq!(counts, expected, "{label}: {sql}");
    }
    Ok(())
}

#[test]
fn a_charts_file_states_answer_its_total_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, a_charts_file_states_answer_its_total)
}

#[test]
fn a_charts_file_states_answer_its_total_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        a_charts_file_states_answer_its_total,
    )
}

/// A compaction hands its output a chart's states like any other shape's, and a
/// total takes them there as it does on any file: the merged buckets' counts
/// still add up to the file's rows. So after the compaction neither the chart
/// nor its total aggregates a data file, the total never having held a state of
/// its own. Every answer is the oracle's.
async fn a_total_takes_the_chart_states_a_compaction_handed_its_output(
    fixture: TestFixture,
) -> TestResult {
    let (table, now, hold) = Fixture::with_cached_small_files(&fixture, Vec::new()).await?;
    let oracle = table.oracle()?;
    // A filter no statement of the fixture uses, so only this chart counts its
    // rows.
    let filter = "service_name = 'cart'";
    let (chart, total) = (chart(MINUTE, "count(*)", filter, &now), total(filter, &now));
    assert_ne!(
        rendered(&oracle, &total).await?,
        vec![vec!["0".to_string()]],
        "precondition: the window holds rows the filter keeps"
    );
    for (label, sql, expected) in [
        (
            "the chart's first run keeps the four small files' states",
            &chart,
            (4, 4, 0),
        ),
        (
            "its second run, after which a compaction hands them on",
            &chart,
            (0, 0, 4),
        ),
        ("the total takes them", &total, (0, 0, 4)),
    ] {
        let counts = counted_run(&table.table, &table.ctx, &oracle, label, sql).await?;
        assert_eq!(counts, expected, "{label}: {sql}");
    }

    let before = table.table.file_aggregate_cache_counters();
    drop(hold);
    table.merge_small_files().await?;
    let carried = table.table.file_aggregate_cache_counters().carried - before.carried;
    assert_eq!(
        carried,
        FIFTEEN_MINUTE_STATEMENTS + 1,
        "the compaction's output is handed the states of the fixture's statements and of the \
         chart, and none for the total, which holds none"
    );
    for (label, sql) in [
        ("the total after the compaction", &total),
        ("the chart after the compaction", &chart),
    ] {
        let counts = counted_run(&table.table, &table.ctx, &oracle, label, sql).await?;
        assert_eq!(
            counts,
            (0, 0, 1),
            "{label} answers the one file the compaction wrote from the state it was handed: {sql}"
        );
    }
    Ok(())
}

#[test]
fn a_total_takes_the_chart_states_a_compaction_handed_its_output_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        a_total_takes_the_chart_states_a_compaction_handed_its_output,
    )
}

#[test]
fn a_total_takes_the_chart_states_a_compaction_handed_its_output_object_native()
-> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        a_total_takes_the_chart_states_a_compaction_handed_its_output,
    )
}

/// A state larger than a first run may keep is kept from the second run, as is
/// every state of a grouping whose size its form does not bound.
async fn a_first_run_keeps_only_small_states(fixture: TestFixture) -> TestResult {
    let mut table = Fixture::new(&fixture).await?;
    for k in 0..4 {
        table.insert(file_rows(k)?).await?;
    }
    let oracle = table.oracle()?;
    let now = at(25, 0);
    // 300 buckets a file: more than 4 KiB.
    let seconds = chart(
        "date_trunc('second', timestamp)",
        "count(*)",
        "severity_text IS NOT NULL",
        &now,
    );
    let services = chart("service_name", "count(*)", TIMEOUTS, &now);
    for (sql, runs) in [
        (&seconds, [(2, 0, 0), (2, 2, 0), (0, 0, 2)]),
        (&services, [(0, 0, 0), (2, 2, 0), (0, 0, 2)]),
    ] {
        for (run, expected) in runs.into_iter().enumerate() {
            let label = format!("run {}", run + 1);
            let counts = counted_run(&table.table, &table.ctx, &oracle, &label, sql).await?;
            assert_eq!(counts, expected, "{label}: {sql}");
        }
    }
    Ok(())
}

#[test]
fn a_first_run_keeps_only_small_states_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, a_first_run_keeps_only_small_states)
}

/// Rows of a keyed table whose `ts` is NULL in every fourth row: `body` says
/// "timeout" for ids `matching` holds.
fn keyed_rows(
    ids: std::ops::Range<i64>,
    matching: impl Fn(i64) -> bool,
) -> TestResult<RecordBatch> {
    let ts: Vec<Option<i64>> = ids
        .clone()
        .map(|id| (id % 4 != 0).then_some(nanos(0) + id * NANOS_PER_SECOND))
        .collect();
    let body: StringArray = ids
        .clone()
        .map(|id| Some(if matching(id) { "timeout" } else { "ok" }))
        .collect();
    Ok(RecordBatch::try_new(
        keyed_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(TimestampNanosecondArray::from(ts).with_timezone("UTC")),
            Arc::new(body),
        ],
    )?)
}

fn keyed_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
        Field::new("body", DataType::Utf8, false),
    ]))
}

/// A chart's group of rows whose time is NULL counts toward its total. Rows an
/// upsert replaces leave both: while their deletion is pending, when no state
/// answers either, and after a compaction applies it.
async fn null_times_and_upserts_keep_a_shared_total_exact(fixture: TestFixture) -> TestResult {
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                shared_runtime_env(),
                CreateTableOptions {
                    table_name: "keyed".to_string(),
                    schema: keyed_schema(),
                    primary_key: vec!["id".to_string()],
                    on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                        "id".to_string(),
                    ]))),
                    base_path: fixture.data_store.base_path("keyed"),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 0,
                        compaction_background_interval_ms: 0,
                        compaction_trigger_files: 1000,
                        dynamic_tuning: false,
                        ..VortexConfig::default()
                    },
                },
            )
            .await?,
    );
    let ctx = session(true)?;
    ctx.register_table("keyed", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let oracle = |rows: Vec<RecordBatch>| -> TestResult<SessionContext> {
        let ctx = session(false)?;
        let table = MemTable::try_new(keyed_schema(), vec![rows])?;
        ctx.register_table("keyed", Arc::new(table))?;
        Ok(ctx)
    };
    // A table with a primary key consults the cache only once a compaction has
    // merged what was written.
    let compact = async || -> TestResult {
        assert!(
            table.force_full_compaction().await?,
            "precondition: the compaction must commit"
        );
        table.drain_in_flight_maintenance().await?;
        Ok(())
    };
    let chart = "SELECT date_trunc('minute', ts) AS bucket, count(*) AS n FROM keyed \
                 WHERE body LIKE '%timeout%' GROUP BY 1 ORDER BY 1 NULLS FIRST";
    let total = "SELECT count(*) AS n FROM keyed WHERE body LIKE '%timeout%'";
    // The chart keeps the state of every file the compaction wrote, and the
    // total takes them all.
    let chart_then_total = async |oracle: &SessionContext, when: &str| -> TestResult {
        let (files, kept, hits) = counted_run(&table, &ctx, oracle, when, chart).await?;
        assert!(files > 0, "{when}: the chart fills the table's files");
        assert_eq!((kept, hits), (files, 0), "{when}: the chart");
        let counts = counted_run(&table, &ctx, oracle, when, total).await?;
        assert_eq!(counts, (0, 0, files), "{when}: its total");
        Ok(())
    };

    let first = keyed_rows(0..600, |id| id % 3 == 0)?;
    common::insert_batch(table.as_ref(), first.clone()).await?;
    compact().await?;
    let inserted = oracle(vec![first])?;
    let nulls = rendered(&inserted, chart).await?;
    assert_eq!(
        nulls.first().map(Vec::as_slice),
        Some(&["NULL".to_string(), "50".to_string()][..]),
        "precondition: 50 of the 200 matching rows have no time"
    );
    chart_then_total(&inserted, "with rows of no time").await?;

    // Ids 0 to 299 are written again and none of them matches.
    let replaced = keyed_rows(0..300, |_| false)?;
    common::insert_batch(table.as_ref(), replaced.clone()).await?;
    let upserted = oracle(vec![replaced, keyed_rows(300..600, |id| id % 3 == 0)?])?;
    for sql in [total, chart, total] {
        let counts = counted_run(&table, &ctx, &upserted, "after the upsert", sql).await?;
        assert_eq!(counts, (0, 0, 0), "after the upsert: {sql}");
    }
    compact().await?;
    chart_then_total(&upserted, "after the compaction").await
}

#[test]
fn null_times_and_upserts_keep_a_shared_total_exact_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        null_times_and_upserts_keep_a_shared_total_exact,
    )
}

/// A staged log file contributes to the rollup only once it appears in the
/// scan. A tenant that never queried it before can use both grouped counts
/// and filtered totals, even as the cutoff crosses the preceding file.
#[tokio::test]
async fn staged_window_counts_are_maintained_across_tenants() -> TestResult {
    use cayenne::provider::partition_key::PartitionKeyField;
    use cayenne::provider::{StagedBatchId, StagedCommit};
    use datafusion::functions::expr_fn::date_trunc;

    let fixture = TestFixture::new(BackendType::ObjectNative).await?;
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "EventTime",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("Severity", DataType::Utf8, true),
        Field::new("Service", DataType::Utf8, true),
        Field::new("Scope", DataType::Utf8, true),
    ]));
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                shared_runtime_env(),
                CreateTableOptions {
                    table_name: "logs".into(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path("logs"),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 4,
                        sort_columns: vec!["Scope".into(), "EventTime".into()],
                        compaction_background_interval_ms: 0,
                        compaction_trigger_files: 1000,
                        ..VortexConfig::default()
                    },
                },
                |builder| {
                    builder.with_partition_key(vec![PartitionKeyField {
                        name: "hour".into(),
                        expression: "date_trunc('hour', \"EventTime\")".into(),
                        expr: date_trunc(lit("hour"), ident("EventTime")),
                    }])
                },
            )
            .await?,
    );
    let ctx = session(true)?;
    ctx.register_table("logs", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let logs = |start: i64, step: i64| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(
                    TimestampNanosecondArray::from(
                        (0..8).map(|i| start + step * i).collect::<Vec<_>>(),
                    )
                    .with_timezone("UTC"),
                ),
                Arc::new(StringArray::from(vec![
                    Some("WARN"),
                    Some("ERROR"),
                    Some("INFO"),
                    None,
                    Some("ERROR"),
                    Some("ERROR"),
                    Some("WARN"),
                    Some("INFO"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("x"),
                    Some("y"),
                    None,
                    Some("z"),
                    Some("z"),
                    Some("x"),
                    Some("y"),
                    Some("x"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("b"),
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    None,
                    Some("b"),
                    Some("b"),
                    Some("a"),
                ])),
            ],
        )
    };
    let first = logs(nanos(50), 60 * NANOS_PER_SECOND)?;
    let second = logs(nanos(60), 60 * NANOS_PER_SECOND)?;
    common::insert_batch(table.as_ref(), first.clone()).await?;
    let queries = |scope: &str, cutoff: &str| {
        let from = format!(r#"FROM logs WHERE "Scope" = '{scope}' AND "EventTime" >= {cutoff}"#);
        [
            format!(r#"SELECT "Severity", count(*) AS cnt {from} GROUP BY 1 ORDER BY cnt DESC, 1"#),
            format!(
                r#"SELECT "Service", count(*) AS cnt {from} GROUP BY 1 ORDER BY cnt DESC, 1 LIMIT 20"#
            ),
            format!(r#"SELECT count(*) AS cnt {from} AND "Severity" IN ('ERROR','WARN')"#),
        ]
    };
    for sql in queries("a", "TIMESTAMP '2026-01-01 00:49:00'") {
        for _ in 0..2 {
            rendered(&ctx, &sql).await?;
        }
    }
    // This unbounded query has the same cache key as its bounded counterpart.
    rendered(&ctx, r#"SELECT "Severity", count(*) AS cnt FROM logs WHERE "Scope" = 'aa' GROUP BY 1 ORDER BY cnt DESC, 1"#).await?;
    let staged = table
        .stage_append_files(
            common::single_batch_stream(second.clone()),
            StagedBatchId {
                slice: "logs".into(),
                number: 1,
            },
        )
        .await?;
    let oracle = session(false)?;
    oracle.register_table(
        "logs",
        Arc::new(MemTable::try_new(
            Arc::clone(&schema),
            vec![vec![first.clone()]],
        )?),
    )?;
    for sql in queries("b", "TIMESTAMP '2026-01-01 00:55:00'") {
        counted_run(&table, &ctx, &oracle, "uncommitted", &sql).await?;
    }
    assert_eq!(
        table.commit_staged_files(staged).await?,
        StagedCommit::Committed { rows: 8 }
    );
    let oracle = session(false)?;
    oracle.register_table(
        "logs",
        Arc::new(MemTable::try_new(
            Arc::clone(&schema),
            vec![vec![first, second]],
        )?),
    )?;
    for tenant in ["b", "aa"] {
        for sql in queries(tenant, "TIMESTAMP '2026-01-01 00:55:00'") {
            let counts = counted_run(&table, &ctx, &oracle, "committed", &sql).await?;
            assert_eq!(
                counts,
                (0, 0, 1),
                "only the new file lies wholly inside the window: {sql}"
            );
        }
    }
    // The sink reports completed files in a burst. A single multi-hour
    // write must preserve all of the counts, including those of early files.
    let hours = (0..32)
        .map(|hour| logs(nanos((24 + hour) * 60), NANOS_PER_SECOND))
        .collect::<Result<Vec<_>, _>>()?;
    let staged = table
        .stage_append_files(
            common::single_batch_stream(arrow::compute::concat_batches(&schema, &hours)?),
            StagedBatchId {
                slice: "backfill".into(),
                number: 1,
            },
        )
        .await?;
    assert_eq!(
        table.commit_staged_files(staged).await?,
        StagedCommit::Committed { rows: 256 }
    );
    let backfill = session(false)?;
    backfill.register_table(
        "logs",
        Arc::new(MemTable::try_new(Arc::clone(&schema), vec![hours])?),
    )?;
    for sql in queries("b", "TIMESTAMP '2026-01-02 00:00:00'") {
        let counts = counted_run(&table, &ctx, &backfill, "backfill", &sql).await?;
        assert_eq!(counts, (0, 0, 32), "one file per hour: {sql}");
    }

    // A deletion changes which rows of a retained file are live. A count
    // built for the whole file would overstate every result here.
    let delete = table
        .delete_from(&ctx.state(), vec![ident("Scope").eq(lit("b"))])
        .await?;
    datafusion::physical_plan::collect(delete, ctx.task_ctx()).await?;
    for sql in queries("b", "TIMESTAMP '2026-01-01 00:55:00'") {
        let expected = rendered(&oracle, &sql.replace("= 'b'", "= 'aa'")).await?;
        assert_eq!(
            rendered(&ctx, &sql).await?,
            expected,
            "deleted tenant: {sql}"
        );
    }

    // Exercise the runner's moving bounds with both stored and inline rows.
    // Align to a minute so the staged file never spans two hour partitions.
    let start = (chrono::Utc::now().timestamp().div_euclid(60) - 2) * 60 * NANOS_PER_SECOND;
    let recent = logs(start, NANOS_PER_SECOND)?;
    let inline = recent.slice(0, 2);
    for (number, batch, form) in [
        (2, recent.clone(), cayenne::provider::StageAs::Files),
        (3, inline.clone(), cayenne::provider::StageAs::Rows),
    ] {
        let staged = table
            .stage_append(
                common::single_batch_stream(batch),
                StagedBatchId {
                    slice: "logs".into(),
                    number,
                },
                form,
                usize::MAX,
            )
            .await?;
        table.commit_staged_files(staged).await?;
    }
    let oracle = session(false)?;
    oracle.register_table(
        "logs",
        Arc::new(MemTable::try_new(schema, vec![vec![recent, inline]])?),
    )?;
    for (i, sql) in queries("b", "now() - INTERVAL '1 hour'").iter().enumerate() {
        let sql = if i == 2 {
            sql.replace("1 hour", "15 minutes")
        } else {
            sql.clone()
        };
        let counts = counted_run(&table, &ctx, &oracle, "moving window", &sql).await?;
        assert_eq!(
            counts,
            (0, 0, 1),
            "only the file can be answered by maintained counts: {sql}"
        );
    }
    Ok(())
}

/// An oversized dimension must not publish a prefix of its groups or
/// suppress the other dimension. A second provider opening the same files
/// starts cold, even as the writer consumes its own maintained counts.
#[tokio::test]
async fn window_counts_fall_back_independently_per_dimension_and_provider() -> TestResult {
    let fixture = TestFixture::new(BackendType::ObjectNative).await?;
    let mut writer = Fixture::new(&fixture).await?;
    writer.insert(file_rows(0)?).await?;
    let query = |group: &str, severity: &str, since: i64| {
        format!(
            "SELECT {group}, COUNT(*) FROM otel_logs WHERE severity_text = '{severity}' \
             AND timestamp >= TIMESTAMP '{}' GROUP BY 1 ORDER BY 1 NULLS FIRST",
            at(since, 0)
        )
    };
    for group in ["body", "service_name"] {
        for _ in 0..2 {
            rendered(&writer.ctx, &query(group, "ERROR", 0)).await?;
        }
    }
    // Each body includes the row id. The service column has only five
    // distinct non-null values across the same rows.
    writer.insert(rows(FILE_ROWS..FILE_ROWS + 8192)?).await?;
    let oracle = writer.oracle()?;
    let reader = Arc::new(
        fixture
            .data_store
            .open(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                shared_runtime_env(),
                "otel_logs",
            )
            .await?,
    );
    let cold = session(true)?;
    cold.register_table("otel_logs", Arc::clone(&reader) as Arc<dyn TableProvider>)?;
    for (group, severity) in [("service_name", "WARN"), ("body", "ERROR")] {
        let sql = query(group, severity, 5);
        let (warm_counts, cold_counts) = tokio::try_join!(
            counted_run(&writer.table, &writer.ctx, &oracle, "writer", &sql),
            counted_run(&reader, &cold, &oracle, "reader", &sql),
        )?;
        assert_eq!(cold_counts, (0, 0, 0), "cold reader: {sql}");
        if group == "service_name" {
            assert_eq!(warm_counts, (0, 0, 1), "small view: {sql}");
        } else {
            assert_eq!(warm_counts, (1, 1, 0), "oversized view: {sql}");
        }
    }
    Ok(())
}
