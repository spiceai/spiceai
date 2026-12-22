/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use super::{RowCounts, get_dataset_app_and_start_request, load_app};
use crate::{
    args::{DatasetTestArgs, Runs, SourceType},
    health::HealthMonitor,
    spiced_metrics::MetricsScraper,
};
use chbench_driver::ChBenchDriver as _;
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use test_framework::{
    TestType, anyhow,
    app::App,
    arrow::util::pretty::print_batches,
    git,
    metrics::{MetricCollector, NoExtendedMetrics, QueryMetrics, QueryStatus},
    opentelemetry::KeyValue,
    opentelemetry_sdk::Resource,
    snapshot::SnapshotMode,
    spiced::SpicedInstance,
    spicepod::acceleration::{Acceleration, Mode},
    spicetest::{SpiceTest, datasets::NotStarted},
    tokio_util::sync::CancellationToken,
    utils::{observe_memory, recursively_get_dir_size},
};

/// Where a spicepod's `runtime.state.location` keeps its files, for measuring them.
#[derive(Debug, PartialEq, Eq)]
enum StateLocation {
    /// A `file://` location: a folder on this machine.
    Local(PathBuf),
    /// An object store location (`s3://`, `abfs://`, ...), which is not measured.
    Remote(String),
}

impl StateLocation {
    /// Parses `location` after resolving its `${ env:NAME }` references with `lookup`, as
    /// testoperator does before it starts `spiced`.
    fn parse(location: &str, lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
        let resolved = super::resolve_env_references(location, lookup)?;
        let url = url::Url::parse(&resolved)
            .map_err(|e| anyhow::anyhow!("'{resolved}' is not a URL: {e}"))?;
        if url.scheme() != "file" {
            return Ok(Self::Remote(resolved));
        }
        let path = url
            .to_file_path()
            .map_err(|()| anyhow::anyhow!("'{resolved}' is not an absolute local path"))?;
        Ok(Self::Local(path))
    }
}

/// Records `acceleration_size_bytes`: the bytes on disk under the app's `.spice` folder,
/// plus those under a local `runtime.state.location` outside it. Cayenne keeps its data
/// files there when the spicepod sets a state location, and its native full-text index
/// beside them. Only for apps with a Cayenne file acceleration on a dataset or a view.
///
/// A state location that cannot be measured is reported and left out; it never fails the
/// benchmark.
pub(crate) fn emit_acceleration_size_if_applicable(
    app: &App,
    app_path: &Path,
) -> anyhow::Result<()> {
    let is_cayenne_file = |accel: &Acceleration| {
        matches!(accel.mode, Mode::File | Mode::FileCreate | Mode::FileUpdate)
            && accel.enabled
            && accel.engine_name() == "cayenne"
    };
    let has_cayenne_file = app
        .datasets
        .iter()
        .filter_map(|ds| ds.acceleration.as_ref())
        .chain(
            app.views
                .iter()
                .filter_map(|view| view.acceleration.as_ref()),
        )
        .any(is_cayenne_file);
    if !has_cayenne_file {
        return Ok(());
    }

    let spice_dir = app_path.join(".spice");
    let spice_size = recursively_get_dir_size(&spice_dir)?;
    println!(
        "Acceleration size under {}: {spice_size} bytes",
        spice_dir.display()
    );

    let state_size = match app
        .runtime
        .state
        .as_ref()
        .map(|state| StateLocation::parse(&state.location, |name| std::env::var(name).ok()))
    {
        None => 0,
        Some(Ok(StateLocation::Local(dir))) => {
            if is_within(&dir, &spice_dir) {
                // Already counted with `.spice`.
                0
            } else {
                let size = recursively_get_dir_size(&dir)?;
                println!(
                    "Acceleration size under runtime.state.location {}: {size} bytes",
                    dir.display()
                );
                size
            }
        }
        Some(Ok(StateLocation::Remote(location))) => {
            println!(
                "runtime.state.location {location} is not on local disk; its size is not measured"
            );
            0
        }
        Some(Err(e)) => {
            println!("Could not measure runtime.state.location: {e}");
            0
        }
    };

    let total_size = spice_size + state_size;
    println!("Total acceleration size on disk: {total_size} bytes");

    crate::metrics::ACCELERATION_SIZE_BYTES.record(total_size.try_into().unwrap_or_default(), &[]);

    Ok(())
}

/// Whether `path` is `dir` or inside it, comparing canonical paths when both exist.
fn is_within(path: &Path, dir: &Path) -> bool {
    match (path.canonicalize(), dir.canonicalize()) {
        (Ok(path), Ok(dir)) => path.starts_with(dir),
        _ => path.starts_with(dir),
    }
}

pub(crate) async fn run(args: &DatasetTestArgs, runs: Runs) -> anyhow::Result<RowCounts> {
    super::ensure_shared_client_connections(args, "bench")?;
    super::ensure_layout_applies(args)?;
    // Two SUT acquisition paths: when a system adapter is configured, delegate
    // setup() to it over JSON-RPC; otherwise spawn a local `spiced` as before.
    // The rest of the benchmark flow is identical apart from a few
    // local-spawn-only side metrics (process memory, on-disk acceleration size)
    // that we skip when the SUT lives elsewhere.
    let (app, spiced_instance, system_adapter_session) = if args.common.is_system_adapter() {
        let app = load_app(&args.common).await?;
        let (instance, session) = crate::system_adapter::acquire(&args.common).await?;
        (app, instance, Some(session))
    } else {
        let (app, start_request) = get_dataset_app_and_start_request(args).await?;

        // For chbench, prepare the Postgres source database (schema + seed data) before starting spiced.
        let query_set = args.load_query_set()?;
        if query_set == test_framework::queries::QuerySet::ChBench {
            let scale_factor = args.scale_factor.unwrap_or(1.0);
            #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let terminals = (scale_factor * 10.0) as usize;
            prepare_chbench_source(scale_factor, terminals, None, false, args.source_type).await?;
        }

        let instance = SpicedInstance::start(start_request).await?;
        (app, instance, None)
    };

    // From here on, we may early-return on errors but must still run adapter
    // teardown if one was opened. Wrap the rest of the run in an inner helper
    // whose `Result` we hold onto, run teardown unconditionally, then return.
    let result = run_inner(args, runs, app, spiced_instance).await;

    if let Some(session) = system_adapter_session {
        session.teardown().await;
    }

    result
}

async fn run_inner(
    args: &DatasetTestArgs,
    runs: Runs,
    app: App,
    mut spiced_instance: SpicedInstance,
) -> anyhow::Result<RowCounts> {
    let ready_wait_start = Instant::now();

    // Process-memory tracking is only meaningful when testoperator owns the
    // spiced subprocess. For SUTs acquired via a system adapter, the
    // adapter's `metrics()` RPC is the canonical source of SUT-side resource
    // usage, so we skip the local watcher entirely.
    let memory_token = CancellationToken::new();
    let memory_readings = spiced_instance
        .process()
        .map(|process| process.watch_memory(&memory_token));

    spiced_instance
        .wait_for_ready(Duration::from_secs(args.common.ready_wait))
        .await?;

    let ready_wait_duration = ready_wait_start.elapsed();

    // Build resource with attributes known upfront, before creating telemetry.
    // This ensures the SdkMeterProvider is created with the correct resource,
    // so all metrics (including HealthMonitor) have proper resource attributes.
    let spiced_version = spiced_instance.version().to_string();
    let spiced_commit_sha =
        std::env::var("SPICED_COMMIT").unwrap_or_else(|_| "unknown".to_string());
    let testoperator_commit_sha = git::get_commit_sha();
    let branch_name = git::get_branch_name();

    let query_set = args.load_query_set()?;
    let mut benchmark_attributes = vec![
        KeyValue::new("service.name", "testoperator"),
        KeyValue::new("type", "benchmark_query"),
        KeyValue::new("name", app.name.clone()),
        KeyValue::new("spiced_version", spiced_version),
        KeyValue::new("query_set", query_set.to_string()),
        KeyValue::new("testoperator_commit_sha", testoperator_commit_sha),
        KeyValue::new("spiced_commit_sha", spiced_commit_sha),
        KeyValue::new("branch_name", branch_name),
        KeyValue::new("scale_factor", args.scale_factor.unwrap_or(1.0).to_string()),
    ];
    benchmark_attributes.extend(super::run_mode_attributes(&args.common, args));
    let benchmark_resource = Resource::builder_empty()
        .with_attributes(benchmark_attributes)
        .build();

    // Create telemetry with resource upfront, before any metrics calls
    let telemetry = super::create_telemetry_with_resource(&args.common, benchmark_resource);

    let health_monitor = HealthMonitor::spawn(spiced_instance.http_base_url())?;

    // Start metrics scraper if enabled
    let metrics_scraper = if args.common.scrape_spiced_metrics {
        Some(MetricsScraper::spawn()?)
    } else {
        None
    };

    // baseline run
    println!(
        "Running benchmark test: {runs:?}, {} concurrent client(s)",
        args.concurrency
    );

    // Create the appropriate query executor based on args
    let executor = super::create_query_executor(args, &spiced_instance).await?;

    let (_, test_builder) = super::build_test_with_validation(
        args,
        &app,
        NotStarted::new()
            .with_parallel_count(args.concurrency)
            .with_end_condition(runs.into())
            .with_validate(args.validate)
            .with_scale_factor(args.scale_factor.unwrap_or(1.0))
            .with_query_executor(executor),
        Some(&spiced_instance),
    )
    .await?;

    let benchmark_test = SpiceTest::new(app.name.clone(), test_builder)
        .with_spiced_instance(spiced_instance)
        .with_progress_bars(!args.common.disable_progress_bars);
    // A layout run's answers are checked by `--validate` against the unaccelerated
    // oracle, and its plans legitimately differ from the default layout's (index
    // lookups, sorts), so it records no result or explain-plan snapshots.
    let benchmark_test = if args.layout.is_some() || !args.snapshots {
        benchmark_test
    } else {
        benchmark_test
            .with_results_snapshot(snapshot_predicate)
            .with_explain_plan_snapshot()
    };

    let benchmark_test = benchmark_test.start()?;

    let test = match benchmark_test.wait().await {
        Ok(test) => test,
        Err(e) => {
            // Best-effort memory drain on failure, mirroring `wait_test_and_memory!`
            // for the local-spawn case. For adapter-acquired SUTs there's no local
            // process being watched, so skip the call entirely.
            if let Some(handle) = memory_readings {
                let _ = observe_memory(memory_token, handle).await;
            }
            return Err(e);
        }
    };

    let row_counts = test.validate_returned_row_counts()?;
    let metrics: QueryMetrics<_, NoExtendedMetrics> = test.collect(TestType::Benchmark)?;
    let test_succeeded = test.succeeded();
    let mut spiced_instance = test.end()?;
    // Only present when a local spiced subprocess is being watched. For
    // adapter-acquired SUTs we deliberately leave this as `None` rather than
    // recording a misleading 0.0 — the adapter's own metrics RPC is the right
    // source of SUT-side resource numbers.
    let memory_usage = match memory_readings {
        Some(handle) => Some(observe_memory(memory_token, handle).await?),
        None => None,
    };

    let mut failures = Vec::new();
    for query in &metrics.metrics {
        let query_name = &query.query_name;
        let row_count = row_counts.get(query_name).unwrap_or(&0);
        let attributes = vec![KeyValue::new("query_name", query_name.to_string())];

        let status: u64 = u64::from(match &query.query_status {
            QueryStatus::Passed => true,
            QueryStatus::Failed(reason) => {
                if let Some(reason) = reason {
                    failures.push(format!("{query_name}: {reason}"));
                } else {
                    failures.push(format!("{query_name}: failed with an undetermined error"));
                }
                false
            }
        });

        crate::metrics::QUERY_STATUS.record(status, &attributes);
        crate::metrics::MEDIAN_DURATION.record(query.median_duration_ms, &attributes);
        crate::metrics::MIN_DURATION.record(query.min_duration_ms, &attributes);
        crate::metrics::MAX_DURATION.record(query.max_duration_ms, &attributes);
        crate::metrics::ITERATIONS.record(query.iterations.try_into()?, &attributes);
        crate::metrics::P90_DURATION.record(query.percentile_90_duration_ms, &attributes);
        crate::metrics::P95_DURATION.record(query.percentile_95_duration_ms, &attributes);
        crate::metrics::P99_DURATION.record(query.percentile_99_duration_ms, &attributes);
        crate::metrics::ROW_COUNT.record((*row_count).try_into()?, &attributes);
    }

    crate::metrics::READY_DURATION.record(ready_wait_duration.as_millis().try_into()?, &[]);
    crate::metrics::TEST_DURATION
        .record((metrics.finished_at - metrics.started_at).try_into()?, &[]);
    if let Some((max_memory, median_memory)) = memory_usage {
        crate::metrics::PEAK_MEMORY_USAGE.record(max_memory * 1024.0, &[]);
        crate::metrics::MEDIAN_MEMORY_USAGE.record(median_memory * 1024.0, &[]);
    }

    // On-disk acceleration size only applies to the local-spawn path (the SUT
    // tempdir is testoperator's own). When the SUT lives elsewhere there's
    // nothing to measure from here.
    if let Ok(tempdir_path) = spiced_instance.get_tempdir_path() {
        emit_acceleration_size_if_applicable(&app, &tempdir_path)?;
    }

    let metrics = match memory_usage {
        Some((max_memory, _)) => metrics.with_memory_usage(max_memory),
        None => metrics,
    };
    let records = metrics.build_records()?;
    print_batches(&records)?;

    let health_report = health_monitor.stop().await;

    // Stop and process metrics scraper if enabled
    super::process_spiced_metrics(metrics_scraper, args.common.metrics, &[]).await;

    telemetry.emit().await?;

    spiced_instance.stop()?;

    let health_report = health_report?;
    let mut error_messages = Vec::new();

    if !test_succeeded {
        error_messages.push(format!(
            "Benchmark test failed due to failed queries:\n{}",
            failures.join("\n")
        ));
    }

    if let Some(message) = health_report.failure_message() {
        eprintln!("Warning: {message}");
    }

    if !error_messages.is_empty() {
        return Err(anyhow::anyhow!(error_messages.join("\n")));
    }

    Ok(row_counts)
}

/// List of query results that should not be snapshotted because they don't return deterministic results
const DISABLED_SNAPSHOT_QUERIES: &[&str] = &[
    "tpcds_q65", // The ORDER BY clause specifies columns that have multiple matches, so the order is unspecified between those rows
    "tpcds_q71", // The ORDER BY clause specifies columns that have multiple matches, so the order is unspecified between those rows
    "tpcds_q77", // The ORDER BY clause specifies columns that have multiple matches, so the order is unspecified between those rows
];

/// The `ClickBench` queries whose recorded rows are the same however the engine
/// breaks ties, so they can be snapshotted.
///
/// `ClickBench` needs an allow-list where TPC-H and TPC-DS need a deny-list. Most of
/// its set ranks by a metric with no unique tiebreaker (`ORDER BY COUNT(*) DESC
/// LIMIT 10`), and q18 has no `ORDER BY` at all, so which rows reach the top N —
/// and in what order — follows partitioning and aggregation order rather than the
/// query. The snapshot keeps the first ten rows as returned, so those queries would
/// record a plan detail rather than an answer.
///
/// `AVG` rules out two more. `avg` coerces its integer argument to `Float64` before
/// aggregating — the plan for q4 is `avg(CAST(hits.UserID AS Float64))` — and the
/// summed `UserID` magnitudes exceed 2^53, so the partial sums round, and combining
/// them in partition-completion order moves the low bits with the runner's core
/// count. `ClickBench` scenarios assert exact rendered results (they are not in
/// [`FLOAT_SOURCE_SCENARIO_PREFIXES`]), so q3 and q4 would record the shape of the
/// machine that ran them.
///
/// What is left still answers the question a result snapshot is here to ask — did
/// the table load, and do the aggregates over it come out right. Every query below
/// returns one exactly-computed aggregate row, except q20 and q26, which project a
/// column holding the same value in every row that could be selected.
const SNAPSHOTTED_CLICKBENCH_QUERIES: &[&str] = &[
    "clickbench_q1",  // COUNT(*)
    "clickbench_q2",  // COUNT(*) with a filter
    "clickbench_q5",  // COUNT(DISTINCT)
    "clickbench_q6",  // COUNT(DISTINCT)
    "clickbench_q7",  // MIN and MAX over a timestamp conversion
    "clickbench_q20", // Projects only the literal the filter pins
    "clickbench_q21", // COUNT(*) over a LIKE filter
    "clickbench_q26", // Ordered by the only projected column
    "clickbench_q30", // 90 integer SUMs
];

const IGNORED_SNAPSHOT_RESULT_QUERIES: &[(&str, &[&str])] = {
    &[
        // This scenario has refresh_sql with limit - which makes these queries non-deterministic
        (
            "s3[parquet]-cayenne[file]-partitioned",
            &[
                "clickbench_q2",
                "clickbench_q5",
                "clickbench_q6",
                "clickbench_q21",
                "clickbench_q26",
                "clickbench_q30",
            ],
        ),
    ]
};

/// Scenario-name prefixes whose data sources surface numeric columns as floats
/// (`DynamoDB` has no decimal type; Glue CSV and Iceberg Hadoop schema inference
/// yield doubles), so their aggregates sum `Float64` partial sums across
/// partitions and the low bits differ per machine. Result snapshots for these
/// scenarios round float columns to a fixed number of significant digits
/// ([`SnapshotMode::RoundedFloats`]); every other scenario asserts exact rendered
/// results. Scenarios whose sources keep exact numerics (parquet → `Decimal128`)
/// derive their float output columns from exact aggregates in a single division,
/// which is deterministic — a scenario belongs on this list only when its float
/// *inputs* are summed, the signature being result snapshots that re-record with
/// last-digit float drift on a different machine.
const FLOAT_SOURCE_SCENARIO_PREFIXES: &[&str] = &[
    "dynamodb",
    "glue[csv]",
    "iceberg[hadoop]",
    "iceberg[hadoop[catalog]]",
];

/// Only snapshot query sets whose recorded rows are reproducible: the official TPC-H
/// and TPC-DS queries — not the "simple" extensions, which don't return consistent
/// results — and the `ClickBench` queries listed in [`SNAPSHOTTED_CLICKBENCH_QUERIES`].
/// Scenarios listed in [`FLOAT_SOURCE_SCENARIO_PREFIXES`] snapshot with float
/// columns rounded; all others assert the exact rendered results.
fn snapshot_predicate(scenario_name: &str, query_name: &str) -> SnapshotMode {
    let snapshotted = if query_name.starts_with("clickbench_q") {
        SNAPSHOTTED_CLICKBENCH_QUERIES.contains(&query_name)
            && !IGNORED_SNAPSHOT_RESULT_QUERIES
                .iter()
                .any(|(scenario, queries)| {
                    *scenario == scenario_name && queries.contains(&query_name)
                })
    } else {
        (query_name.starts_with("tpch_q") || query_name.starts_with("tpcds_q"))
            && !DISABLED_SNAPSHOT_QUERIES.contains(&query_name)
    };
    if !snapshotted {
        return SnapshotMode::Skip;
    }

    if FLOAT_SOURCE_SCENARIO_PREFIXES
        .iter()
        .any(|prefix| scenario_name.starts_with(prefix))
    {
        SnapshotMode::RoundedFloats
    } else {
        SnapshotMode::Exact
    }
}

/// Build CH-benCH Postgres source config from environment variables.
///
/// | Variable | Default |
/// |----------|---------|
/// | `CHBENCH_PG_HOST` | `127.0.0.1` |
/// | `CHBENCH_PG_PORT` | `5432` |
/// | `CHBENCH_PG_DB` | `chbench` |
/// | `CHBENCH_PG_USER` | `bench` |
/// | `CHBENCH_PG_PASS` | `bench` |
pub(crate) fn chbench_source_from_env() -> anyhow::Result<chbench_driver::PostgresSourceConfig> {
    let mut source = chbench_driver::PostgresSourceConfig::default();
    if let Ok(v) = std::env::var("CHBENCH_PG_HOST") {
        source.host = v;
    }
    if let Ok(v) = std::env::var("CHBENCH_PG_PORT") {
        source.port = v.parse().map_err(|e| {
            anyhow::anyhow!("CHBENCH_PG_PORT={v:?} is not a valid port number: {e}")
        })?;
    }
    if let Ok(v) = std::env::var("CHBENCH_PG_DB") {
        source.db = v;
    }
    if let Ok(v) = std::env::var("CHBENCH_PG_USER") {
        source.user = v;
    }
    if let Ok(v) = std::env::var("CHBENCH_PG_PASS") {
        source.pass = v;
    }
    Ok(source)
}

/// Build CH-benCH `MySQL` source config from environment variables.
///
/// | Variable | Default |
/// |----------|---------|
/// | `CHBENCH_MYSQL_HOST` | `127.0.0.1` |
/// | `CHBENCH_MYSQL_PORT` | `3306` |
/// | `CHBENCH_MYSQL_DB` | `chbench` |
/// | `CHBENCH_MYSQL_USER` | `bench` |
/// | `CHBENCH_MYSQL_PASS` | `bench` |
fn chbench_mysql_source_from_env() -> anyhow::Result<chbench_driver::MysqlSourceConfig> {
    let mut source = chbench_driver::MysqlSourceConfig::default();
    if let Ok(v) = std::env::var("CHBENCH_MYSQL_HOST") {
        source.host = v;
    }
    if let Ok(v) = std::env::var("CHBENCH_MYSQL_PORT") {
        source.port = v.parse().map_err(|e| {
            anyhow::anyhow!("CHBENCH_MYSQL_PORT={v:?} is not a valid port number: {e}")
        })?;
    }
    if let Ok(v) = std::env::var("CHBENCH_MYSQL_DB") {
        source.db = v;
    }
    if let Ok(v) = std::env::var("CHBENCH_MYSQL_USER") {
        source.user = v;
    }
    if let Ok(v) = std::env::var("CHBENCH_MYSQL_PASS") {
        source.pass = v;
    }
    Ok(source)
}

/// Validate scale factor, build the CH-benCH config, and connect to the source
/// database (`Postgres` or `MySQL`, per `source_type`). Unless `skip_prepare` is
/// set, also create the schema and load seed data.
///
/// `scale_factor` maps to TPC-C warehouses (must be a positive integer >= 1).
/// `terminals` specifies the target number of terminals.
/// `rate` optionally caps the workload-wide transaction rate (txn/s); `None` runs the OLTP workload closed-loop at maximum throughput.
/// `skip_prepare` connects to an already-prepared source (e.g. one restored from a
/// template) WITHOUT creating the schema or loading seed data — the caller is
/// responsible for ensuring the source already matches `scale_factor`.
pub(crate) async fn prepare_chbench_source(
    scale_factor: f64,
    terminals: usize,
    rate: Option<u32>,
    skip_prepare: bool,
    source_type: SourceType,
) -> anyhow::Result<std::sync::Arc<dyn chbench_driver::ChBenchDriver>> {
    if scale_factor < 1.0 || scale_factor.fract() != 0.0 {
        anyhow::bail!(
            "CH-benCH --scale-factor must be a positive integer (>= 1), got {scale_factor}. \
             Scale factor maps directly to TPC-C warehouse count."
        );
    }

    // Scale factor is validated >= 1.0 and integer above, so the cast is safe.
    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let warehouses = scale_factor as usize;
    let config = chbench_driver::ChBenchConfig {
        warehouses,
        terminals,
        rate,
        ..Default::default()
    };

    println!(
        "Preparing CH-benCHmark source ({source_type:?}), SF{scale_factor}: {warehouses} warehouse(s), {terminals} terminal(s)"
    );

    // `verify_prepared`/`prepare` are inherent methods on the concrete driver, so
    // run the prepare/verify step before erasing the type to `dyn ChBenchDriver`.
    let driver: std::sync::Arc<dyn chbench_driver::ChBenchDriver> = match source_type {
        SourceType::Postgres => {
            let source = chbench_source_from_env()?;
            let driver = chbench_driver::PostgresChBenchDriver::connect(config, source).await?;
            if skip_prepare {
                // Source is assumed already populated (e.g. restored from a template).
                // Verify it actually is — and matches the requested scale factor —
                // before running against it; a missing/mismatched source would otherwise
                // yield silently-wrong results instead of a clear error.
                driver.verify_prepared().await?;
                println!("Skipping CH-benCHmark seed (--skip-prepare): verified existing source");
            } else {
                driver.prepare().await?;
            }
            std::sync::Arc::new(driver)
        }
        SourceType::Mysql => {
            let source = chbench_mysql_source_from_env()?;
            let driver = chbench_driver::MysqlChBenchDriver::connect(config, source).await?;
            if skip_prepare {
                driver.verify_prepared().await?;
                println!("Skipping CH-benCH seed (--skip-prepare): verified existing source");
            } else {
                driver.prepare().await?;
            }
            std::sync::Arc::new(driver)
        }
    };

    println!("CH-benCHmark source is ready");
    Ok(driver)
}

#[cfg(test)]
mod tests {
    use super::{
        IGNORED_SNAPSHOT_RESULT_QUERIES, SNAPSHOTTED_CLICKBENCH_QUERIES, SnapshotMode,
        StateLocation, snapshot_predicate,
    };
    use std::path::PathBuf;

    #[test]
    fn state_location_resolves_env_and_reads_local_paths() {
        let lookup = |name: &str| match name {
            "RUNNER_TEMP" => Some("/home/runner/_work/_temp".to_string()),
            "GITHUB_RUN_ID" => Some("42".to_string()),
            _ => None,
        };
        assert_eq!(
            StateLocation::parse(
                "file://${env:RUNNER_TEMP}/state/${env:GITHUB_RUN_ID}/",
                lookup
            )
            .expect("parses"),
            StateLocation::Local(PathBuf::from("/home/runner/_work/_temp/state/42/"))
        );
        assert_eq!(
            StateLocation::parse("s3://benchmarks/state/${env:GITHUB_RUN_ID}/", lookup)
                .expect("parses"),
            StateLocation::Remote("s3://benchmarks/state/42/".to_string())
        );
        // A host in a `file://` URL is not a local path.
        assert!(StateLocation::parse("file://relative/state", lookup).is_err());
        // An unset variable is an error, as when testoperator starts `spiced`.
        assert!(StateLocation::parse("file:///tmp/${env:UNSET}/", lookup).is_err());
    }

    /// A decimal-source scenario: asserts exact rendered results.
    const EXACT_SCENARIO: &str = "s3[parquet]-federated";

    #[test]
    fn snapshots_the_official_tpch_and_tpcds_queries() {
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "tpch_q1"),
            SnapshotMode::Exact
        );
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "tpcds_q1"),
            SnapshotMode::Exact
        );
        // The "simple" extensions are not part of either spec.
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "tpch_simple_q4"),
            SnapshotMode::Skip
        );
        // Deny-listed for an unspecified order between equal rows.
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "tpcds_q77"),
            SnapshotMode::Skip
        );
    }

    #[test]
    fn float_source_scenarios_round_their_float_columns() {
        for scenario in [
            "dynamodb-federated",
            "dynamodb-cayenne[file]",
            "dynamodb-scylladb-alternator-federated",
            "glue[csv]-federated",
            "iceberg[hadoop]-federated",
            "iceberg[hadoop[catalog]]-federated",
        ] {
            assert_eq!(
                snapshot_predicate(scenario, "tpch_q1"),
                SnapshotMode::RoundedFloats,
                "{scenario} sums float source columns and must round"
            );
        }
        // The deny-list still wins over rounding.
        assert_eq!(
            snapshot_predicate("dynamodb-cayenne[file]", "tpcds_q77"),
            SnapshotMode::Skip
        );
    }

    /// Parquet-backed variants of the same connectors keep exact numerics, so
    /// the prefix list must not swallow them.
    #[test]
    fn decimal_source_scenarios_assert_exact_results() {
        for scenario in [
            "glue[parquet]-federated",
            "glue[catalog]-federated",
            "iceberg[catalog]-federated",
            "iceberg-cayenne[file]",
            "s3[parquet]-cayenne[file]",
        ] {
            assert_eq!(
                snapshot_predicate(scenario, "tpch_q1"),
                SnapshotMode::Exact,
                "{scenario} has exact numeric sources and must assert exactly"
            );
        }
    }

    #[test]
    fn snapshots_only_the_reproducible_clickbench_queries() {
        for query in SNAPSHOTTED_CLICKBENCH_QUERIES {
            assert_eq!(
                snapshot_predicate(EXACT_SCENARIO, query),
                SnapshotMode::Exact,
                "{query} should be snapshotted"
            );
        }
        // Ranks by a metric with no unique tiebreaker.
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "clickbench_q13"),
            SnapshotMode::Skip
        );
        // No ORDER BY at all.
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "clickbench_q18"),
            SnapshotMode::Skip
        );
        // Averages in Float64 whose sums exceed 2^53, so the low bits follow
        // the partition count.
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "clickbench_q3"),
            SnapshotMode::Skip
        );
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "clickbench_q4"),
            SnapshotMode::Skip
        );
    }

    /// Scenarios in [`IGNORED_SNAPSHOT_RESULT_QUERIES`] skip only the queries
    /// listed for them, whose source data no longer matches their previously
    /// recorded rows; every other scenario sharing the same allow-list keeps
    /// asserting them.
    #[test]
    fn stale_data_scenarios_skip_their_unreliable_clickbench_queries() {
        for (scenario, queries) in IGNORED_SNAPSHOT_RESULT_QUERIES {
            for query in *queries {
                assert_eq!(
                    snapshot_predicate(scenario, query),
                    SnapshotMode::Skip,
                    "{query} should not be snapshotted for {scenario}"
                );
                assert_eq!(
                    snapshot_predicate(EXACT_SCENARIO, query),
                    SnapshotMode::Exact,
                    "{query} should still be snapshotted for {EXACT_SCENARIO}"
                );
            }
            // Queries not on the scenario's exclusion list are unaffected.
            assert_eq!(
                snapshot_predicate(scenario, "clickbench_q1"),
                SnapshotMode::Exact
            );
            assert_eq!(
                snapshot_predicate(scenario, "clickbench_q7"),
                SnapshotMode::Exact
            );
            assert_eq!(
                snapshot_predicate(scenario, "clickbench_q20"),
                SnapshotMode::Exact
            );
        }
    }

    /// The allow-list matches whole names, so a listed query must not also enable
    /// the queries it is a prefix of.
    #[test]
    fn clickbench_allow_list_matches_whole_query_names() {
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "clickbench_q1"),
            SnapshotMode::Exact
        );
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "clickbench_q11"),
            SnapshotMode::Skip
        );
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "clickbench_q2"),
            SnapshotMode::Exact
        );
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "clickbench_q22"),
            SnapshotMode::Skip
        );
    }

    #[test]
    fn does_not_snapshot_other_query_sets() {
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "chbench_q1"),
            SnapshotMode::Skip
        );
        assert_eq!(
            snapshot_predicate(EXACT_SCENARIO, "scenario_q1"),
            SnapshotMode::Skip
        );
    }
}
