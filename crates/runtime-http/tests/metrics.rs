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

//! Metrics must reach the operator's metrics pipeline, whatever the config says.
//!
//! Recording a metric on the wrong meter — the anonymous-telemetry one instead of
//! the `OpenTelemetry` global provider that `init_metrics` installs behind
//! `/metrics` and OTLP — still compiles and still looks correct at the call site.
//! The gauge simply never appears on the dashboard. Asserting on a scraped
//! Prometheus registry is what distinguishes the two.
//!
//! Metrics live in their own test binary because the install order is global: the
//! metric handles are `LazyLock`s over `global::meter(..)`, so an instrument first
//! touched before the `MeterProvider` is installed binds to the no-op meter for the
//! whole process. Tests are grouped by what drives the metric rather than one per
//! family, so the surface needs only two runtimes between them.

#![recursion_limit = "256"]
#![expect(
    clippy::expect_used,
    reason = "set-up and helpers outside `#[test]` functions fail fast with `expect`"
)]

// Accelerator engines are their own crates and self-register through a linkme slice. Each
// integration test is a separate binary that links independently, and the linker drops an
// unreferenced slice static, so a binary exercising Cayenne must name the crate itself.
use accelerator_cayenne as _;

// Accelerator engines are their own crates and self-register through a linkme slice. A
// dev-dependency alone does not put an entry in a test binary — the linker drops the
// unreferenced static — and every integration binary links separately, so each one that
// exercises an engine needs its own reference. `integration.rs`'s
// `accelerator_crates_register_their_engines` guards the mechanism.

use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, LazyLock},
    time::Duration,
};

use app::AppBuilder;
use arrow_flight::{FlightClient, FlightDescriptor, Ticket};
use cache::{
    metrics::CacheMetrics,
    result::{
        CacheStatus, embeddings::CachedEmbeddingResult, query::CachedQueryResult,
        search::CachedSearchResult,
    },
};
use futures::{StreamExt, TryStreamExt};
use opentelemetry::global;
use opentelemetry_sdk::{Resource, metrics::SdkMeterProvider};
use runtime::{Runtime, auth::EndpointAuth, config::Config, datafusion::query::QueryBuilder};
use runtime_auth::{HttpAuth, api_key::ApiKeyAuth};
use spicepod::param::Params;
use spicepod::{
    acceleration::{Acceleration, Mode, RefreshMode},
    component::caching::{Caching, SQLResultsCacheConfig},
    component::dataset::{Dataset, TimeFormat},
    component::runtime::{Query, Runtime as SpicepodRuntime, TaskHistory},
};
use tonic::transport::Channel;

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Metrics every query must report, whatever `runtime.task_history.enabled` is set
/// to. `query_processed_bytes` needs a real table: the bytes-processed optimizer
/// only wraps a plan that scans something.
const EXPECTED_QUERY_METRICS: &[&str] = &[
    "query_duration_ms",
    "query_execution_duration_ms",
    "query_executions",
    "query_failures",
    "query_returned_rows",
    "query_returned_bytes",
    "query_processed_bytes",
    "query_active_count",
    "query_produced_spills",
    "query_spilled_bytes",
    "query_spilled_rows",
];

/// Series a loaded, refreshed dataset must report. The `max_timestamp` and `lag`
/// series are off by default: they need `runtime.metrics` to name them and the
/// dataset to declare a `time_column`.
const EXPECTED_DATASET_METRICS: &[&str] = &[
    "dataset_active_count",
    "dataset_acceleration_refresh_duration_ms",
    "dataset_acceleration_last_refresh_unix_time_ms",
    "dataset_acceleration_max_timestamp_before_refresh_ms",
    "dataset_acceleration_max_timestamp_after_refresh_ms",
    "dataset_acceleration_refresh_lag_ms",
    "dataset_acceleration_ingestion_lag_ms",
];

/// Gauges the startup registrations record, all on the global meter.
///
/// The per-worker tokio gauges (`tokio_runtime_worker_busy_seconds`,
/// `..._park_count`, `..._steal_count`) are deliberately absent: they need
/// `RUSTFLAGS="--cfg tokio_unstable"`, which no Spice build sets.
const EXPECTED_RUNTIME_GAUGES: &[&str] = &[
    "process_resident_memory_bytes",
    "process_resident_anon_bytes",
    "process_resident_file_bytes",
    "query_memory_pool_used_bytes",
    "cayenne_compaction_memory_pool_used_bytes",
    "cayenne_compaction_memory_pool_bytes",
    "spiced_cpu_budget_cores",
    "spiced_cpu_budget_millicores",
    "spiced_cpu_limit_millicores",
    "spiced_cpu_request_millicores",
    "tokio_runtime_alive_tasks",
    "tokio_runtime_workers",
    "tokio_runtime_global_queue_depth",
];

/// Counters `publish_component_counters_at_zero` must emit.
const EXPECTED_COMPONENT_COUNTERS: &[&str] = &[
    "dataset_load_errors",
    "catalog_load_errors",
    "view_load_errors",
    "model_load_errors",
    "embeddings_load_errors",
    "rerankers_load_errors",
    "tool_load_errors",
    "component_metric_registered_count",
];

/// The caches `Runtime::init_cache_metrics` publishes, by exported name prefix.
/// `results` rather than `sql_results` is the shipped prefix — see
/// <https://github.com/spiceai/spiceai/issues/6128>.
const CACHE_PREFIXES: &[&str] = &["results", "search_results", "embeddings"];

/// Every family `generate_cache_metrics!` declares, minus the prefix.
const CACHE_SUFFIXES: &[&str] = &[
    "size_bytes",
    "max_size_bytes",
    "requests",
    "hits",
    "misses",
    "hit_ratio",
    "items_count",
    "evictions",
    "stale_rejections",
    "stale_swr_count",
    "swr_background_query_count",
];

/// Small enough that the sort below cannot fit, large enough that the runtime
/// still starts.
const QUERY_MEMORY_LIMIT: &str = "16MiB";

/// A `TopK` cannot spill, so it refuses while batches are polled — the path under
/// test. `fetch` is deliberately larger than the limit can hold.
const EXHAUSTING_QUERY: &str =
    "SELECT value FROM generate_series(1, 5000000) ORDER BY value DESC LIMIT 4000000";

/// The epoch second the fixture's first generation of rows carries.
const FIXTURE_EPOCH_SECONDS: i64 = 1_700_000_000;

/// How much later the second generation is stamped. Large enough that a lag
/// computed in the wrong unit lands nowhere near it.
const FIXTURE_EPOCH_STEP_SECONDS: i32 = 3_600;

/// The one `MeterProvider` for this binary. Every test that asserts on a metric
/// forces this first, so the install wins the race under either test harness.
///
/// The registry is shared, so an assertion must not depend on what siblings
/// recorded: presence is safe, a count must compare a before/after delta — see
/// [`a_mid_stream_pool_refusal_is_counted_as_resources_exhausted`].
static PROMETHEUS: LazyLock<prometheus::Registry> =
    LazyLock::new(install_prometheus_meter_provider);

/// Installs a `MeterProvider` backed by a scrapable Prometheus registry, as
/// `spiced` does for the `--metrics` endpoint.
///
/// The reader comes from [`runtime::prometheus_reader`] so the test and `spiced`
/// cannot drift on exposition naming.
fn install_prometheus_meter_provider() -> prometheus::Registry {
    let registry = prometheus::Registry::new();

    let provider = SdkMeterProvider::builder()
        .with_resource(Resource::builder().build())
        .with_reader(
            runtime::prometheus_reader(registry.clone()).expect("to build the prometheus reader"),
        )
        .build();
    global::set_meter_provider(provider);

    registry
}

fn reported_metric_names(registry: &prometheus::Registry) -> HashSet<String> {
    registry
        .gather()
        .iter()
        .map(|family| family.name().to_string())
        .collect()
}

fn sorted(reported: &HashSet<String>) -> Vec<&String> {
    let mut names: Vec<&String> = reported.iter().collect();
    names.sort();
    names
}

/// Fails naming every metric in `expected` that `reported` does not carry.
fn assert_all_reported(reported: &HashSet<String>, expected: &[&str], what: &str) {
    let missing: Vec<&str> = expected
        .iter()
        .copied()
        .filter(|metric| !reported.contains(*metric))
        .collect();
    assert!(
        missing.is_empty(),
        "{what}: {missing:?} did not reach the metrics pipeline. Reported: {:?}",
        sorted(reported)
    );
}

/// The value of the gauge `name`, which must carry exactly one series.
///
/// Taking the first of several would silently pick a winner, so a second dataset
/// in the fixture app has to fail here rather than assert against an arbitrary one.
fn gauge_value(registry: &prometheus::Registry, name: &str) -> Option<f64> {
    let family = registry
        .gather()
        .into_iter()
        .find(|family| family.name() == name)?;
    let series = family.get_metric();
    assert_eq!(
        series.len(),
        1,
        "{name} carries {} series, so there is no single value to assert on",
        series.len()
    );
    series.first().map(|m| m.get_gauge().value())
}

/// The count recorded on `query_failures` for each `err_code` label.
fn failures_by_err_code(registry: &prometheus::Registry) -> HashMap<String, f64> {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "query_failures")
        .flat_map(|family| {
            family.get_metric().iter().map(|metric| {
                let err_code = metric
                    .get_label()
                    .iter()
                    .find(|label| label.name() == "err_code")
                    .map_or_else(String::new, |label| label.value().to_string());
                (err_code, metric.get_counter().value())
            })
        })
        .collect()
}

/// How much `query_failures{err_code}` grew between two snapshots.
fn increment(before: &HashMap<String, f64>, after: &HashMap<String, f64>, err_code: &str) -> f64 {
    let at = |counts: &HashMap<String, f64>| counts.get(err_code).copied().unwrap_or(0.0);
    at(after) - at(before)
}

fn expected_cache_metrics() -> Vec<String> {
    CACHE_PREFIXES
        .iter()
        .flat_map(|prefix| {
            CACHE_SUFFIXES
                .iter()
                .map(move |suffix| format!("{prefix}_cache_{suffix}"))
        })
        .collect()
}

/// The acceleration metrics the fixture enables. They are off unless named here.
///
/// This is `runtime.metrics`, not the dataset's own `metrics:` — the latter gates
/// connector component metrics, and setting it here would silently do nothing.
fn opt_in_acceleration_metrics() -> spicepod::metric::Metrics {
    let metrics = [
        runtime_metrics::acceleration::METRIC_MAX_TIMESTAMP_BEFORE_REFRESH_MS,
        runtime_metrics::acceleration::METRIC_MAX_TIMESTAMP_AFTER_REFRESH_MS,
        runtime_metrics::acceleration::METRIC_REFRESH_LAG_MS,
        runtime_metrics::acceleration::METRIC_INGESTION_LAG_MS,
    ]
    .into_iter()
    .map(|name| spicepod::metric::Metric {
        enabled: true,
        name: name.to_string(),
    })
    .collect();
    spicepod::metric::Metrics { metrics }
}

fn fixture_csv(dir: &std::path::Path, name: &str) -> std::path::PathBuf {
    dir.join(format!("{name}.csv"))
}

fn write_fixture_csv(path: &std::path::Path, base_epoch_seconds: i64) {
    use std::fmt::Write as _;

    let mut csv = String::from("id,score,ts\n");
    for i in 0..3 {
        let _ = writeln!(csv, "{},{},{}", i + 1, (i + 1) * 10, base_epoch_seconds + i);
    }
    std::fs::write(path, csv).expect("to write the fixture csv");
}

/// A local file and the built-in `arrow` accelerator need no cargo feature and no
/// connector registration — `file` self-registers through
/// `register_data_connector!` — so this works in the gate's feature-less build.
/// `ts` is a Unix-seconds integer because CSV inference types it as `Int64`.
fn csv_backed_dataset(dir: &std::path::Path, name: &str) -> Dataset {
    let csv = fixture_csv(dir, name);
    write_fixture_csv(&csv, FIXTURE_EPOCH_SECONDS);

    let mut dataset = Dataset::new(format!("file://{}", csv.display()), name);
    dataset.time_column = Some("ts".to_string());
    dataset.time_format = Some(TimeFormat::UnixSeconds);
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(Mode::Memory),
        refresh_mode: Some(RefreshMode::Full),
        ..Acceleration::default()
    });
    dataset
}

/// A Cayenne file-mode dataset whose background maintenance tick fires fast
/// enough for a test to observe one pass.
///
/// The footprint sample runs on that tick, so the interval has to be short; its
/// own 30-second floor does not suppress the FIRST sample, which is the one this
/// test reads.
fn cayenne_backed_dataset(dir: &std::path::Path, name: &str) -> Dataset {
    let csv = fixture_csv(dir, name);
    write_fixture_csv(&csv, FIXTURE_EPOCH_SECONDS);

    let mut dataset = Dataset::new(format!("file://{}", csv.display()), name);
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(Mode::File),
        refresh_mode: Some(RefreshMode::Full),
        params: Some(Params::from_string_map(
            [
                (
                    "cayenne_file_path".to_string(),
                    dir.join(format!("{name}-cayenne")).display().to_string(),
                ),
                (
                    "cayenne_compaction_background_interval_ms".to_string(),
                    "250".to_string(),
                ),
            ]
            .into_iter()
            .collect(),
        )),
        ..Acceleration::default()
    });
    dataset
}

/// Cayenne's maintenance and footprint families that a loaded dataset reports
/// with no workload at all — every one reachable from the background sample or a
/// decision the fixture's own tick makes.
///
/// Presence is the whole assertion: each is emitted from a decision point or a
/// sample that had no instrumentation at all, so a refactor that drops the call
/// site leaves the operator back where they started — reading debug logs — with
/// nothing failing. The list is therefore exhaustive over the always-sampled
/// families; the ones that need a specific event are in
/// [`EVENT_GATED_CAYENNE_MAINTENANCE_METRICS`], and the test asserts they are
/// *absent* so neither list can silently go stale.
const EXPECTED_CAYENNE_MAINTENANCE_METRICS: &[&str] = &[
    "cayenne_compaction_outcome_total",
    "cayenne_maintenance_outcome_total",
    "cayenne_maintenance_reclaimed_files_total",
    "cayenne_maintenance_reclaimed_bytes_total",
    "cayenne_maintenance_reclaimed_rows_total",
    // Deliberately a family of its own: it counts rows a pass MARKED deleted,
    // the opposite event to the tombstone removal `reclaimed_rows` counts, so
    // one summable series cannot hold both. Registered at zero with the reclaim
    // family, so its absence here means the call site or the registration went
    // missing rather than that no retention pass has run.
    "cayenne_maintenance_tombstoned_rows_total",
    "cayenne_deletion_index_len",
    "cayenne_deletion_index_reinserts",
    "cayenne_deletion_index_bytes",
    "cayenne_pk_index_format",
    "cayenne_pk_index_keys",
    "cayenne_pk_index_bytes",
    "cayenne_pk_index_budget_bytes",
    "cayenne_storage_files",
    "cayenne_storage_bytes",
    "cayenne_storage_rows",
    "cayenne_snapshot_manifest_rows",
    "cayenne_metastore_table_rows",
    "cayenne_memory_account_bytes",
    "cayenne_mem_tier_bytes",
    "cayenne_scan_file_statistics_entries",
    "cayenne_memory_account_reserved_bytes",
    "cayenne_inline_cache_bytes",
    "cayenne_inline_cache_batches",
    "cayenne_data_dir_bytes",
    "cayenne_data_dir_files",
    "cayenne_data_dir_snapshot_dirs",
    "cayenne_metastore_db_bytes",
    "cayenne_metastore_wal_bytes",
    "cayenne_autotune_bake_deletion_index_trigger",
    // Zeroed rather than skipped while the index is exact, which is what makes
    // them readable against `cayenne_pk_index_format` instead of retaining a
    // stale bloom shape.
    "cayenne_pk_bloom_bits",
    "cayenne_pk_bloom_insertions",
    "cayenne_pk_bloom_bits_per_insertion",
];

/// Families that need an event a freshly-loaded, unwritten dataset cannot
/// produce, with what each one waits for.
///
/// Kept as a list rather than a comment because the test asserts they are absent:
/// if one starts arriving without a workload it has become always-sampled, and
/// leaving it here would mean nothing ever checks that its call site survives.
const EVENT_GATED_CAYENNE_MAINTENANCE_METRICS: &[&str] = &[
    // Recorded when a threshold actually fires. This fixture holds one inline
    // file, so every pass declines before any trigger is evaluated.
    "cayenne_compaction_trigger_total",
    // Recorded at an encode decision; the fixture's write takes the inline path.
    "cayenne_write_shape_shards",
    // Require a keyset to be dropped or carried across a compaction.
    "cayenne_pk_index_discard_total",
    "cayenne_pk_index_preserved_total",
    // Requires a bloom-mode apply to split a batch.
    "cayenne_pk_bloom_split_rows_total",
];

/// The value of counter `name` on the series carrying every label in `labels`,
/// or `None` when no series does.
fn counter_value(
    registry: &prometheus::Registry,
    name: &str,
    labels: &[(&str, &str)],
) -> Option<f64> {
    registry
        .gather()
        .into_iter()
        .filter(|family| family.name() == name)
        .flat_map(|family| family.get_metric().to_vec())
        .find(|series| {
            labels.iter().all(|(key, value)| {
                series
                    .get_label()
                    .iter()
                    .any(|label| label.name() == *key && label.value() == *value)
            })
        })
        .map(|series| series.get_counter().value())
}

async fn wait_until<F, Fut>(timeout: Duration, mut f: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if f().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Startup must publish every counter a dashboard panel reads, at zero.
///
/// These are exactly the calls `init_cache_metrics` and `init_component_metrics`
/// make, and nothing else here touches a cache or component instrument, so a
/// series present afterwards was published by startup rather than by a real event.
#[test]
fn startup_publishes_the_cache_and_component_counters_at_zero() {
    let registry = &*PROMETHEUS;

    CachedQueryResult::init();
    CachedSearchResult::init();
    CachedEmbeddingResult::init();
    runtime_metrics::publish_component_counters_at_zero();

    let reported = reported_metric_names(registry);

    let cache_metrics = expected_cache_metrics();
    let cache_metrics: Vec<&str> = cache_metrics.iter().map(String::as_str).collect();
    assert_all_reported(
        &reported,
        &cache_metrics,
        "cache metrics were not exported after the caches were initialised, so an operator \
         scraping a healthy runtime cannot tell them from a broken exporter",
    );

    assert_all_reported(
        &reported,
        EXPECTED_COMPONENT_COUNTERS,
        "component counters were not published at zero, so a dashboard panel on a healthy \
         runtime reads \"No data\" rather than zero",
    );
}

/// The startup registrations must land on the operator's provider.
///
/// `register_cpu_budget_metrics` and `register_tokio_runtime_metrics` both require
/// that `init_metrics` has run; forcing [`PROMETHEUS`] first is that ordering.
#[tokio::test]
async fn startup_registrations_export_the_process_and_runtime_gauges() {
    let registry = &*PROMETHEUS;

    telemetry::track_process_resident_memory_bytes(1_024, &[]);
    telemetry::track_process_resident_split(640, 384, &[]);
    telemetry::cayenne::track_query_memory_pool_used_bytes(2_048, &[]);
    telemetry::cayenne::track_compaction_memory_pool_used_bytes(4_096, &[]);
    telemetry::cayenne::track_compaction_memory_pool_bytes(8_192, &[]);

    // Both optional arms are `Some`: a `None` records nothing at all, so the limit
    // and request gauges would simply be absent.
    telemetry::register_cpu_budget_metrics(4, 4_000, "test", Some(4_000), Some(2_000));
    telemetry::register_tokio_runtime_metrics(vec![("main", tokio::runtime::Handle::current())]);

    assert_all_reported(
        &reported_metric_names(registry),
        EXPECTED_RUNTIME_GAUGES,
        "process and runtime gauges were recorded but not exported to the Prometheus registry \
         (a gauge on the anonymous-telemetry meter never reaches /metrics)",
    );
}

/// A gauge recorded before the provider is installed must still reach `/metrics`.
///
/// `tokio::time::interval` fires its first tick immediately, so the mem-tier
/// sampler records before `init_metrics` installs the Prometheus provider. An
/// instrument cached at that moment binds to the startup noop provider for the life
/// of the process, which kept `query_memory_pool_used_bytes` and
/// `cayenne_compaction_memory_pool_used_bytes` off `/metrics` entirely — regression
/// test for #12667.
///
/// Only meaningful under `cargo nextest`, where this test gets its own process. In
/// a shared process a sibling may have installed the provider already, which costs
/// the test its teeth but not its safety.
#[test]
fn a_gauge_recorded_before_the_provider_is_installed_still_reaches_metrics() {
    // Deliberately ahead of `&*PROMETHEUS`: this is the sampler's first tick.
    telemetry::track_process_resident_memory_bytes(1_024, &[]);
    telemetry::cayenne::track_query_memory_pool_used_bytes(2_048, &[]);
    telemetry::cayenne::track_compaction_memory_pool_used_bytes(4_096, &[]);

    // `init_metrics` installing the operator's provider, then declaring it final.
    let registry = &*PROMETHEUS;
    telemetry::seal_operator_meter_provider();

    // The sampler's next tick, two seconds later in production.
    telemetry::track_process_resident_memory_bytes(8_192, &[]);
    telemetry::cayenne::track_query_memory_pool_used_bytes(16_384, &[]);
    telemetry::cayenne::track_compaction_memory_pool_used_bytes(32_768, &[]);

    assert_all_reported(
        &reported_metric_names(registry),
        &[
            "process_resident_memory_bytes",
            "query_memory_pool_used_bytes",
            "cayenne_compaction_memory_pool_used_bytes",
        ],
        "memory gauges were recorded before the meter provider was installed and never \
         recovered; a gauge cached against the startup noop provider never reaches /metrics",
    );
}

/// Reads the resident set size directly and touches no instrument, so it needs no
/// meter provider.
#[test]
fn resident_memory_is_a_plausible_reading() {
    let rss = runtime::resource_monitor::process_resident_memory_bytes()
        .expect("resident set size to be readable on a supported platform");

    // A live test process holds more than a page and less than a terabyte. A
    // kB-vs-bytes mix-up on either arm lands far outside this band.
    assert!(
        rss > 1_048_576,
        "resident set size {rss} B is below 1 MiB, which suggests a kB value was reported as bytes"
    );
    assert!(
        rss < 1_099_511_627_776,
        "resident set size {rss} B exceeds 1 TiB, which suggests a bytes value was scaled again"
    );
}

/// A refreshed, accelerated dataset must report the query and refresh families.
///
/// `task_history` is disabled because the query metrics must not depend on it.
#[tokio::test]
async fn an_accelerated_dataset_reports_the_query_and_refresh_families() {
    let registry = &*PROMETHEUS;

    let dir = tempfile::tempdir().expect("a temporary directory for the fixture");
    let app = AppBuilder::new("metrics_accelerated_dataset")
        .with_dataset(csv_backed_dataset(dir.path(), "scores"))
        .with_runtime(SpicepodRuntime {
            task_history: TaskHistory {
                enabled: false,
                ..Default::default()
            },
            metrics: Some(opt_in_acceleration_metrics()),
            ..Default::default()
        })
        .build();

    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );

    tokio::time::timeout(Duration::from_mins(1), Arc::clone(&rt).load_components())
        .await
        .expect("the dataset to load within a minute");
    assert!(
        wait_until(Duration::from_mins(1), || async { rt.status().is_ready() }).await,
        "the runtime never reported ready, so the dataset never loaded"
    );

    // Move the source forward before refreshing. An unchanged file lets the
    // connector answer "nothing to fetch" and return before any lag metric is
    // recorded, and identical timestamps would make a lag of zero indistinguishable
    // from a lag never computed.
    write_fixture_csv(
        &fixture_csv(dir.path(), "scores"),
        FIXTURE_EPOCH_SECONDS + i64::from(FIXTURE_EPOCH_STEP_SECONDS),
    );

    let notifier = rt
        .datafusion()
        .refresh_table(&datafusion::common::TableReference::from("scores"), None)
        .await
        .expect("the refresh request to be accepted")
        .expect("an accelerated table to return a refresh notifier");
    tokio::time::timeout(Duration::from_mins(1), notifier.wait())
        .await
        .expect("the refresh to complete within a minute");

    let mut result = QueryBuilder::new("SELECT id, score FROM scores", rt.datafusion())
        .build()
        .run()
        .await
        .expect("query to run");

    // The metrics are recorded when the result stream terminates, so drain it.
    let mut rows = 0;
    while let Some(batch) = result.data.next().await {
        rows += batch.expect("batch to stream without error").num_rows();
    }
    assert_eq!(rows, 3, "the fixture csv holds three rows");

    let failed = QueryBuilder::new("SELECT * FROM does_not_exist", rt.datafusion())
        .build()
        .run()
        .await;
    assert!(failed.is_err(), "a query on a missing table must fail");

    let reported = reported_metric_names(registry);
    assert_all_reported(
        &reported,
        EXPECTED_QUERY_METRICS,
        "query metrics were not reported with task history disabled",
    );
    assert_all_reported(
        &reported,
        EXPECTED_DATASET_METRICS,
        "a loaded and refreshed dataset did not report its acceleration metrics",
    );
    // Presence is not enough for a lag gauge: a unit or sign slip leaves the series
    // on the dashboard and the number wrong.
    let refresh_lag_ms = gauge_value(registry, "dataset_acceleration_refresh_lag_ms")
        .expect("the refresh-lag gauge to carry a value");
    let expected_lag_ms = f64::from(FIXTURE_EPOCH_STEP_SECONDS * 1_000);
    assert!(
        (refresh_lag_ms - expected_lag_ms).abs() < f64::EPSILON,
        "the source moved {FIXTURE_EPOCH_STEP_SECONDS}s forward, so the refresh lag must be \
         {expected_lag_ms}ms, not {refresh_lag_ms}ms"
    );
}

/// Cayenne's maintenance and footprint families must reach `/metrics`.
///
/// They are emitted from decision points and a background sample that had no
/// instrumentation at all, and the failure mode is silent: drop the call site
/// and the operator is back to reading debug logs with nothing failing. So this
/// asserts the families arrive, which is the one thing a unit test on the label
/// vocabulary cannot cover.
///
/// The dataset sets a 250 ms compaction interval because the footprint sample
/// rides that tick. Its own 30-second floor does not suppress the first sample,
/// which is the one read here.
#[tokio::test]
async fn a_cayenne_dataset_reports_its_maintenance_and_footprint_families() {
    let registry = &*PROMETHEUS;

    let dir = tempfile::tempdir().expect("a temporary directory for the fixture");
    let app = AppBuilder::new("metrics_cayenne_dataset")
        .with_dataset(cayenne_backed_dataset(dir.path(), "cayenne_scores"))
        .with_runtime(SpicepodRuntime {
            task_history: TaskHistory {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        })
        .build();

    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );
    tokio::time::timeout(Duration::from_mins(1), Arc::clone(&rt).load_components())
        .await
        .expect("the dataset to load within a minute");
    assert!(
        wait_until(Duration::from_mins(1), || async { rt.status().is_ready() }).await,
        "the runtime never reported ready, so the dataset never loaded"
    );

    // Poll for the families rather than sleeping the tick out: the sample fires
    // on a background wake whose exact timing is not ours to predict, and a
    // fixed sleep would either flake or be needlessly slow.
    let arrived = wait_until(Duration::from_mins(1), || async {
        let reported = reported_metric_names(registry);
        EXPECTED_CAYENNE_MAINTENANCE_METRICS
            .iter()
            .all(|metric| reported.contains(*metric))
    })
    .await;
    let reported = reported_metric_names(registry);
    assert!(
        arrived,
        "a loaded Cayenne dataset did not report its maintenance and footprint families"
    );
    assert_all_reported(
        &reported,
        EXPECTED_CAYENNE_MAINTENANCE_METRICS,
        "a loaded Cayenne dataset did not report its maintenance and footprint families",
    );

    // The other half of completeness: every family this PR's instrumentation can
    // emit is classified as either always-sampled (above) or event-gated (below),
    // and an event-gated family appearing here means the classification has gone
    // stale — the family is now always-sampled and belongs in the asserted set,
    // where a dropped call site would fail.
    let unexpectedly_present: Vec<&&str> = EVENT_GATED_CAYENNE_MAINTENANCE_METRICS
        .iter()
        .filter(|metric| reported.contains(**metric))
        .collect();
    assert!(
        unexpectedly_present.is_empty(),
        "these families are documented as needing an event this fixture cannot produce, but \
         arrived anyway — move them into EXPECTED_CAYENNE_MAINTENANCE_METRICS so a dropped \
         call site fails: {unexpectedly_present:?}"
    );

    // Presence of the family is not enough for the decision telemetry: its whole
    // value is the `outcome` label, and a call site rewritten to emit a bare
    // counter would still satisfy the check above. This fixture's background tick
    // deterministically declines the current-snapshot pass (one inline file, no
    // Vortex files to compact), so assert that exact decline is what arrives.
    let outcomes = compaction_outcomes(registry);
    let declines = outcomes
        .get(&(
            "cayenne_scores".to_string(),
            "subset_current".to_string(),
            "declined_below_trigger".to_string(),
        ))
        .copied()
        .unwrap_or(0.0);
    assert!(
        declines > 0.0,
        "the background tick must report WHY it declined, not just that it ran: this fixture \
         holds one inline file and no Vortex files, so every pass declines below trigger. \
         Observed: {outcomes:?}"
    );
    // Nothing in this fixture can commit a compaction, so a `committed` sample
    // would mean the outcome labels are being attached to the wrong exits.
    assert!(
        !outcomes
            .keys()
            .any(|(_, _, outcome)| outcome == "committed"),
        "no compaction can commit against a single inline file. Observed: {outcomes:?}"
    );
}

/// `cayenne_compaction_outcome_total` counts, keyed by `(table, kind, outcome)`.
///
/// The table label is part of the key because the registry is shared across the
/// tests in this file, so a sibling fixture's series must not satisfy an
/// assertion about this one.
fn compaction_outcomes(registry: &prometheus::Registry) -> HashMap<(String, String, String), f64> {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "cayenne_compaction_outcome_total")
        .flat_map(|family| {
            family.get_metric().iter().map(|metric| {
                let label = |name: &str| {
                    metric
                        .get_label()
                        .iter()
                        .find(|l| l.name() == name)
                        .map(|l| l.value().to_string())
                        .unwrap_or_default()
                };
                (
                    (label("table"), label("kind"), label("outcome")),
                    metric.get_counter().value(),
                )
            })
        })
        .collect()
}

/// `query_failures{err_code}` must name the condition that failed.
///
/// A memory-pool refusal is characteristically mid-stream, and that path used to
/// finish the tracker with a hardcoded `QueryExecutionError`.
#[tokio::test]
async fn a_mid_stream_pool_refusal_is_counted_as_resources_exhausted() {
    let registry = &*PROMETHEUS;

    let app = AppBuilder::new("query_failure_err_code")
        .with_runtime(SpicepodRuntime {
            query: Some(Query {
                memory_limit: Some(QUERY_MEMORY_LIMIT.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .build();

    let rt = Runtime::builder()
        .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
        .with_app(app)
        .build()
        .await;

    // Other tests share this registry and also record failures, so bracket the
    // query and attribute only the change to it.
    let before = failures_by_err_code(registry);

    let result = QueryBuilder::new(EXHAUSTING_QUERY, rt.datafusion())
        .build()
        .run()
        .await;

    // The refusal can surface from `run()` or from the stream, depending on how
    // eagerly the plan is polled. Both must reach the same label.
    let error = match result {
        Ok(mut result) => {
            let mut stream_error = None;
            while let Some(batch) = result.data.next().await {
                if let Err(e) = batch {
                    stream_error = Some(e.to_string());
                    break;
                }
            }
            stream_error.expect("the query must not succeed within the memory limit")
        }
        Err(e) => e.to_string(),
    };
    assert!(
        error.contains("Resources exhausted"),
        "the query must fail for want of memory, not for another reason: {error}"
    );

    let after = failures_by_err_code(registry);
    assert!(
        increment(&before, &after, "ResourcesExhausted") > 0.0,
        "a memory-pool refusal must be counted as err_code=\"ResourcesExhausted\"; \
         counts went from {before:?} to {after:?}"
    );
    // A counter grows by whole failures, so anything below one is no failure at all.
    assert!(
        increment(&before, &after, "QueryExecutionError") < 1.0,
        "capacity must not also be counted as a generic execution failure; \
         counts went from {before:?} to {after:?}"
    );
}

/// Whether a series was recorded for a request with user agent `token`.
///
/// Each test that counts a delta on this binary's shared registry sends a user
/// agent of a different known Spice client and reads only that `client` label's
/// series, so a sibling running in the same process cannot move its count.
fn sent_by(metric: &prometheus::proto::Metric, token: &str) -> bool {
    let client = token.split('/').next().unwrap_or(token);
    metric
        .get_label()
        .iter()
        .any(|label| label.name() == "client" && label.value() == client)
}

/// The user agent `each_flight_rpc_records_exactly_one_request` sends.
const FLIGHT_RPC_COUNT_USER_AGENT: &str = "spice-rs/1.0";

/// Every `flight_requests` increment the client with user agent `token` caused,
/// summed across label sets.
///
/// Summed rather than read per-series because a sample's labels depend on where
/// it is recorded: the handler that knows the command adds a `command` label the
/// `FlightService` impl cannot. A per-series read would pass a duplicate off as a
/// relabelling.
fn flight_requests_total(registry: &prometheus::Registry, token: &str) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "flight_requests")
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .filter(|metric| sent_by(metric, token))
        .map(|metric| metric.get_counter().value())
        .sum()
}

/// Asserts `rpc` recorded exactly one `flight_requests` increment.
///
/// `#[track_caller]` so a failure names the RPC rather than this line.
#[track_caller]
fn assert_recorded_once(registry: &prometheus::Registry, before: f64, rpc: &str) {
    let recorded = flight_requests_total(registry, FLIGHT_RPC_COUNT_USER_AGENT) - before;
    assert!(
        (recorded - 1.0).abs() < f64::EPSILON,
        "{rpc} must record exactly one flight_requests increment, recorded {recorded}"
    );
}

/// Starts a runtime with no datasets and returns a channel to its Flight server.
///
/// No dataset is needed: every RPC below either fails before planning or runs a
/// literal query, and a dataset load would only add series to the registry.
async fn start_flight_server() -> Result<Channel, anyhow::Error> {
    let (_http_port, channel) = start_servers(FLIGHT_RPC_COUNT_USER_AGENT).await?;
    Ok(channel)
}

/// Starts a runtime with no datasets and returns its HTTP port and a channel to
/// its Flight server that sends `user_agent`.
async fn start_servers(user_agent: &str) -> Result<(u16, Channel), anyhow::Error> {
    start_servers_with_auth(user_agent, EndpointAuth::default()).await
}

/// [`start_servers`], with the HTTP and Flight endpoints guarded by `auth`.
async fn start_servers_with_auth(
    user_agent: &str,
    auth: EndpointAuth,
) -> Result<(u16, Channel), anyhow::Error> {
    // Both listeners are bound before either is dropped, so the two ports are
    // guaranteed to differ — freeing the first before binding the second would let
    // the OS hand back the same ephemeral port.
    let flight_listener = std::net::TcpListener::bind(SocketAddr::new(LOCALHOST, 0))?;
    let http_listener = std::net::TcpListener::bind(SocketAddr::new(LOCALHOST, 0))?;
    let flight_port = flight_listener.local_addr()?.port();
    let http_port = http_listener.local_addr()?.port();
    drop(flight_listener);
    drop(http_listener);

    let app = AppBuilder::new("flight_request_metrics").build();
    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );
    Arc::clone(&rt).load_components().await;

    let api_config = Config::new()
        .with_http_bind_address(SocketAddr::new(LOCALHOST, http_port))
        .with_flight_bind_address(SocketAddr::new(LOCALHOST, flight_port));

    tokio::spawn(async move { Box::pin(rt.start_servers(api_config, None, auth)).await });

    // Poll for the bind rather than sleeping: the server binds asynchronously and a
    // connection refused before it does is not a failure.
    let endpoint =
        Channel::from_shared(format!("http://127.0.0.1:{flight_port}"))?.user_agent(user_agent)?;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match endpoint.clone().connect().await {
            Ok(channel) => return Ok((http_port, channel)),
            Err(e) if std::time::Instant::now() >= deadline => {
                return Err(anyhow::anyhow!(
                    "Flight server did not accept a connection on port {flight_port} within 30s: {e}"
                ));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}

/// One Flight RPC records exactly one `flight_requests` increment.
///
/// Two ways of getting that wrong are invisible to the compiler and to lints, and
/// asserting the *delta* per RPC is what separates them — a duplicate reads as
/// `2`, a lost sample as `0`, where an assertion that the series merely exists
/// passes under both:
///
/// - A timer in the `FlightService` impl on top of the one in the handler it
///   delegates to counts the RPC twice. The two are not interchangeable: the
///   handler's spans the response stream, the outer one ends when the stream is
///   constructed, so the histogram also mixes each real latency with a shorter
///   prefix of itself.
/// - `let _start = track_flight_request(..)` without `.await` binds the future
///   rather than the measurement, and a future dropped unpolled records nothing at
///   all. Naming the binding suppresses `unused_must_use`, and
///   `clippy::let_underscore_future` only fires on the `let _` form.
///
/// Regression test for <https://github.com/spiceai/spiceai/issues/12844>.
///
/// The delta assertions are safe on this binary's shared registry because they
/// count only the series this test's own user agent produced.
#[tokio::test]
async fn each_flight_rpc_records_exactly_one_request() -> Result<(), anyhow::Error> {
    let registry = &*PROMETHEUS;
    let channel = start_flight_server().await?;
    let mut client = FlightClient::new(channel);

    // One increment, under one method name: the service impl labelled this
    // `do_handshake` while the handler labels it `handshake`.
    let before = flight_requests_total(registry, FLIGHT_RPC_COUNT_USER_AGENT);
    client
        .handshake("flight_request_metrics")
        .await
        .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
    assert_recorded_once(registry, before, "handshake");

    // A ticket that is not a FlightSQL command is served by `do_get_simple`. The
    // stream is drained because the handler's measurement spans the drain; the
    // counter increments before it, so this pins the ordering the histogram
    // depends on.
    let before = flight_requests_total(registry, FLIGHT_RPC_COUNT_USER_AGENT);
    let stream = client
        .do_get(Ticket::new("SELECT 1"))
        .await
        .map_err(|e| anyhow::anyhow!("do_get: {e}"))?;
    let batches: Vec<_> = stream
        .try_collect()
        .await
        .map_err(|e| anyhow::anyhow!("do_get stream: {e}"))?;
    assert_eq!(batches.len(), 1, "SELECT 1 returns a single batch");
    assert_recorded_once(registry, before, "do_get");

    let before = flight_requests_total(registry, FLIGHT_RPC_COUNT_USER_AGENT);
    client
        .get_schema(FlightDescriptor::new_cmd("SELECT 1"))
        .await
        .map_err(|e| anyhow::anyhow!("get_schema: {e}"))?;
    assert_recorded_once(registry, before, "get_schema");

    let before = flight_requests_total(registry, FLIGHT_RPC_COUNT_USER_AGENT);
    let actions: Vec<_> = client
        .list_actions()
        .await
        .map_err(|e| anyhow::anyhow!("list_actions: {e}"))?
        .try_collect()
        .await
        .map_err(|e| anyhow::anyhow!("list_actions stream: {e}"))?;
    assert!(
        !actions.is_empty(),
        "list_actions advertises the FlightSQL actions"
    );
    assert_recorded_once(registry, before, "list_actions");

    // A rejection reached before any command-specific handler runs must still be
    // counted. These are the paths that recorded nothing, so a re-dropped future
    // reads as zero here rather than as a duplicate.
    let before = flight_requests_total(registry, FLIGHT_RPC_COUNT_USER_AGENT);
    let empty = futures::stream::empty::<arrow_flight::error::Result<arrow_flight::FlightData>>();
    let refused = async { client.do_put(empty).await?.try_collect::<Vec<_>>().await }
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("do_put with no flight data must be refused"))?
        .to_string();
    assert!(
        refused.contains("No flight data provided"),
        "do_put with no flight data must be refused for the reason under test, got: {refused}"
    );
    assert_recorded_once(registry, before, "do_put with no flight data");

    Ok(())
}

/// The value of the series of counter `name` whose `label` is `value`, or 0 when it
/// is not exported.
fn counter_with_label(
    registry: &prometheus::Registry,
    name: &str,
    label: &str,
    value: &str,
) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|pair| pair.name() == label && pair.value() == value)
        })
        .map(|metric| metric.get_counter().value())
        .sum()
}

/// Asserts a counter moved by exactly `expected`. Counter values are whole numbers
/// held in an `f64`, so the comparison is exact up to rounding.
fn assert_counter_delta(recorded: f64, expected: f64, what: &str) {
    assert!(
        (recorded - expected).abs() < f64::EPSILON,
        "{what}: recorded {recorded}, expected {expected}"
    );
}

/// The sum of every series of a counter family.
fn counter_total(registry: &prometheus::Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .map(|metric| metric.get_counter().value())
        .sum()
}

/// A runtime serving the `scores` fixture, with the SQL results cache on and task
/// history off, loaded and ready.
async fn runtime_with_results_cache(dir: &std::path::Path, app_name: &str) -> Arc<Runtime> {
    runtime_with_results_cache_ttls(dir, app_name, "10m", None).await
}

/// [`runtime_with_results_cache`] with an explicit `item_ttl` and
/// `stale_while_revalidate_ttl`.
async fn runtime_with_results_cache_ttls(
    dir: &std::path::Path,
    app_name: &str,
    item_ttl: &str,
    stale_while_revalidate_ttl: Option<&str>,
) -> Arc<Runtime> {
    let app = AppBuilder::new(app_name)
        .with_dataset(csv_backed_dataset(dir, "scores"))
        .with_runtime(SpicepodRuntime {
            caching: Caching {
                sql_results: Some(SQLResultsCacheConfig {
                    item_ttl: Some(item_ttl.to_string()),
                    stale_while_revalidate_ttl: stale_while_revalidate_ttl.map(str::to_string),
                    ..Default::default()
                }),
                ..Default::default()
            },
            task_history: TaskHistory {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        })
        .build();

    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );
    tokio::time::timeout(Duration::from_mins(1), Arc::clone(&rt).load_components())
        .await
        .expect("the dataset to load within a minute");
    assert!(
        wait_until(Duration::from_mins(1), || async { rt.status().is_ready() }).await,
        "the runtime never reported ready, so the dataset never loaded"
    );
    rt
}

/// A query looks the results cache up once, however it is answered.
///
/// The lookup happens before anything is planned, and a miss found there is handed
/// to the planned path so it does not look the same key up again. Getting that
/// handoff wrong changes no response — every query still returns the right rows —
/// and shows only here, as each miss counted twice.
///
/// The early lookup is made under SQL keys from a query's first run, but under plan
/// keys only once the plan is cached, so each is exercised where it looks up: a
/// SQL-keyed query from its first run, and a plan-keyed query whose result was
/// invalidated while its plan stayed cached.
///
/// Counts compare before/after deltas, which only `cargo nextest` isolates by giving
/// the test its own process.
#[tokio::test]
async fn a_query_counts_one_results_cache_lookup() {
    use runtime_request_context::{CacheControl, CacheKeyType, Protocol, RequestContext};

    let registry = &*PROMETHEUS;

    let dir = tempfile::tempdir().expect("a temporary directory for the fixture");
    let rt = runtime_with_results_cache(dir.path(), "metrics_results_cache_lookups").await;
    let context = |key_type| {
        Arc::new(
            RequestContext::builder(Protocol::Http)
                .with_cache_control(CacheControl::Cache(key_type))
                .build(),
        )
    };
    let miss_then_hit = [
        (CacheStatus::CacheMiss, [1.0, 0.0, 1.0]),
        (CacheStatus::CacheHit, [1.0, 1.0, 0.0]),
    ];

    // SQL keys: looked up early from the query's first run.
    let sql_keyed = context(CacheKeyType::Raw);
    for (status, recorded) in miss_then_hit {
        assert_lookups(
            registry,
            &rt,
            &sql_keyed,
            "SELECT id, score FROM scores WHERE id >= 0",
            status,
            recorded,
        )
        .await;
    }

    // Plan keys: looked up early only once the plan is cached. The first run caches the
    // plan and the result; invalidating the result keeps the plan, so the runs after it
    // look up early.
    let plan_keyed = context(CacheKeyType::Default);
    let sql = "SELECT id, score FROM scores";
    assert_lookups(
        registry,
        &rt,
        &plan_keyed,
        sql,
        CacheStatus::CacheMiss,
        [1.0, 0.0, 1.0],
    )
    .await;
    rt.datafusion()
        .results_cache_provider()
        .expect("the results cache is configured")
        .invalidate_for_table(datafusion::common::TableReference::bare("scores"))
        .await
        .expect("the cached result to be invalidated");
    for (status, recorded) in miss_then_hit {
        assert_lookups(registry, &rt, &plan_keyed, sql, status, recorded).await;
    }
}

/// A request whose `max-stale` is narrower than the entry's age gets a miss, and the
/// lookup is counted as one: a hit there would claim a result the request never got.
///
/// The entry is older than `item_ttl` (1s) plus the request's `max-stale` (1s) but
/// well inside the server's stale window (60s), so only the request's own bound turns
/// it away. The sleep is the entry's age, which is what is under test.
#[tokio::test]
async fn a_request_max_stale_narrower_than_the_entry_age_counts_one_miss() {
    use runtime_request_context::{CacheControl, CacheKeyType, Protocol, RequestContext};

    let registry = &*PROMETHEUS;
    let dir = tempfile::tempdir().expect("a temporary directory for the fixture");
    let rt = runtime_with_results_cache_ttls(
        dir.path(),
        "metrics_results_cache_request_max_stale",
        "1s",
        Some("60s"),
    )
    .await;
    let sql = "SELECT id, score FROM scores WHERE id >= 0";
    let populate = Arc::new(
        RequestContext::builder(Protocol::Http)
            .with_cache_control(CacheControl::Cache(CacheKeyType::Raw))
            .build(),
    );
    assert_lookups(
        registry,
        &rt,
        &populate,
        sql,
        CacheStatus::CacheMiss,
        [1.0, 0.0, 1.0],
    )
    .await;

    tokio::time::sleep(Duration::from_millis(2_500)).await;

    let narrow = Arc::new(
        RequestContext::builder(Protocol::Http)
            .with_cache_control(CacheControl::MaxStale(
                CacheKeyType::Raw,
                Some(Duration::from_secs(1)),
            ))
            .build(),
    );
    assert_lookups(
        registry,
        &rt,
        &narrow,
        sql,
        CacheStatus::CacheMiss,
        [1.0, 0.0, 1.0],
    )
    .await;
}

/// SQL results record only hard invalidations and table-clock rejections.
/// The Caching API makes the write/refresh sequence deterministic; the fixture
/// still runs a real accelerated dataset and exports through the runtime reader.
#[tokio::test]
async fn results_cache_invalidation_metrics_contract() {
    use cache::key::RawCacheKey;
    use datafusion::common::TableReference;

    let registry = &*PROMETHEUS;
    let dir = tempfile::tempdir().expect("a temporary directory for the fixture");
    let rt = runtime_with_results_cache(dir.path(), "metrics_invalidation_contract").await;
    let df = rt.datafusion();
    let provider = df
        .results_cache_provider()
        .expect("SQL results cache configured");
    let table = TableReference::bare("scores");
    let mut query = QueryBuilder::new("SELECT id, score FROM scores", Arc::clone(&df))
        .build()
        .run()
        .await
        .expect("query the accelerated fixture");
    assert_eq!(query.cache_status, CacheStatus::CacheMiss);
    let mut batches = Vec::new();
    while let Some(batch) = query.data.next().await {
        batches.push(batch.expect("read the fixture batch"));
    }
    let schema = batches.first().expect("fixture returns a batch").schema();
    let key = RawCacheKey::new(u64::MAX);
    let read_started_at = std::time::Instant::now();
    let captured = CachedQueryResult::new_raw(
        batches,
        schema,
        Arc::new(HashSet::from([table.clone()])),
        read_started_at,
        read_started_at,
    );
    provider
        .put_raw_key(&key, captured.clone())
        .await
        .expect("store captured result");
    assert_eq!(
        provider
            .get_raw_key(&key)
            .await
            .expect("lookup captured result")
            .expect("captured result is initially servable")
            .read_started_at,
        read_started_at
    );

    let invalidations_before = counter_total(registry, "results_cache_table_invalidations");
    let evicted_before =
        counter_with_label(registry, "results_cache_evictions", "reason", "invalidated");
    let rejections_before = counter_total(registry, "results_cache_stale_rejections");
    df.caching()
        .invalidate_for_table(table.clone())
        .await
        .expect("invalidate for client write");
    assert_counter_delta(
        counter_total(registry, "results_cache_table_invalidations") - invalidations_before,
        1.0,
        "a client write records exactly one eviction invalidation",
    );
    // Two entries read `scores`: the result the fixture query above stored, and the
    // captured one. Each is counted as its own eviction.
    assert_counter_delta(
        counter_with_label(registry, "results_cache_evictions", "reason", "invalidated")
            - evicted_before,
        2.0,
        "every entry a client write drops is counted as an eviction with reason `invalidated`",
    );
    df.caching()
        .invalidate_for_refresh(table)
        .await
        .expect("invalidate for accelerated refresh");
    assert_counter_delta(
        counter_total(registry, "results_cache_table_invalidations") - invalidations_before,
        1.0,
        "an accelerated refresh must not record a SQL results invalidation",
    );

    // Publish the pre-write read after eviction, reproducing an in-flight read
    // that completes after a client write. Lookup must reject it by the clock.
    provider
        .put_raw_key(&key, captured)
        .await
        .expect("publish pre-write read");
    assert!(
        provider
            .get_raw_key(&key)
            .await
            .expect("lookup invalidated read")
            .is_none()
    );
    assert_counter_delta(
        counter_total(registry, "results_cache_stale_rejections") - rejections_before,
        1.0,
        "a read published after a client write is rejected once as `write_during_read`",
    );
    for (name, label_name, expected_value) in [
        ("results_cache_table_invalidations", "mode", "evict"),
        (
            "results_cache_stale_rejections",
            "reason",
            "write_during_read",
        ),
    ] {
        let families = registry.gather();
        let family = families
            .iter()
            .find(|family| family.name() == name)
            .expect("the metric family is exported");
        assert_eq!(
            family.get_metric().len(),
            1,
            "only the current contract series exists for {name}"
        );
        let labels: Vec<_> = family.get_metric()[0]
            .get_label()
            .iter()
            .filter(|label| label.name() == label_name)
            .map(prometheus::proto::LabelPair::value)
            .collect();
        assert_eq!(
            labels,
            [expected_value],
            "{name} exports the exact label value"
        );
    }
    assert!(
        registry
            .gather()
            .iter()
            .all(|family| family.name() != "results_cache_invalidation_stale_hits")
    );
}

/// Runs `sql` under `request_context`, reads its whole result, and asserts how it was
/// answered and the `[requests, hits, misses]` it added to the results cache counters.
async fn assert_lookups(
    registry: &prometheus::Registry,
    rt: &Arc<Runtime>,
    request_context: &Arc<runtime_request_context::RequestContext>,
    sql: &str,
    expected_status: CacheStatus,
    expected: [f64; 3],
) {
    let lookups = || {
        [
            "results_cache_requests",
            "results_cache_hits",
            "results_cache_misses",
        ]
        .map(|name| counter_total(registry, name))
    };

    let before = lookups();
    let status = Arc::clone(request_context)
        .scope(async {
            let mut result = QueryBuilder::new(sql, rt.datafusion())
                .build()
                .run()
                .await
                .expect("query to run");
            while let Some(batch) = result.data.next().await {
                batch.expect("batch to stream without error");
            }
            result.cache_status
        })
        .await;
    let after = lookups();

    assert_eq!(status, expected_status, "{sql}");
    let recorded = [
        after[0] - before[0],
        after[1] - before[1],
        after[2] - before[2],
    ];
    assert!(
        recorded
            .iter()
            .zip(expected)
            .all(|(got, want)| (got - want).abs() < f64::EPSILON),
        "a {expected_status:?} of {sql} must be one results cache request, recorded [requests, hits, misses] = {recorded:?}, expected {expected:?}"
    );
}

/// The number of cache hits `query_duration_ms` has recorded, and the milliseconds
/// they add up to, over every series.
fn cache_hit_query_durations(registry: &prometheus::Registry) -> (u64, f64) {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "query_duration_ms")
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.name() == "tags" && label.value() == "cache-hit")
        })
        .fold((0, 0.0), |(count, sum), metric| {
            let histogram = metric.get_histogram();
            (
                count + histogram.get_sample_count(),
                sum + histogram.get_sample_sum(),
            )
        })
}

/// How long a slow caller waits before reading a cache hit it has been served.
const SLOW_READER_DELAY: Duration = Duration::from_millis(250);

/// The number of observations and the sum of a histogram family.
fn histogram_count_and_sum(registry: &prometheus::Registry, name: &str) -> (u64, f64) {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .fold((0, 0.0), |(count, sum), metric| {
            let histogram = metric.get_histogram();
            (
                count + histogram.get_sample_count(),
                sum + histogram.get_sample_sum(),
            )
        })
}

/// A cache hit's duration and returned-output counters are recorded when the
/// result stream is consumed, matching a miss.
///
/// Finalizing at serve time would change `query_duration_ms` and the
/// task-history duration, and would add every cached batch to
/// `query_returned_rows` / `query_returned_bytes` before HTTP or Flight read
/// them. Both are user-facing contracts; neither changes without an Enhancement.
///
/// Counts compare before/after deltas, which only `cargo nextest` isolates by giving
/// the test its own process.
#[tokio::test]
async fn a_cache_hit_is_recorded_when_the_stream_is_consumed() {
    let registry = &*PROMETHEUS;

    let dir = tempfile::tempdir().expect("a temporary directory for the fixture");
    let rt = runtime_with_results_cache(dir.path(), "metrics_served_cache_hit").await;
    let run = || {
        QueryBuilder::new("SELECT id, score FROM scores", rt.datafusion())
            .build()
            .run()
    };

    let mut miss = run().await.expect("query to run");
    assert_eq!(miss.cache_status, CacheStatus::CacheMiss);
    while let Some(batch) = miss.data.next().await {
        batch.expect("batch to stream without error");
    }

    let (hits_before, ms_before) = cache_hit_query_durations(registry);
    let (rows_before, rows_sum_before) = histogram_count_and_sum(registry, "query_returned_rows");
    let bytes_before = counter_total(registry, "query_returned_bytes");
    let mut hit = run().await.expect("query to run");
    assert_eq!(hit.cache_status, CacheStatus::CacheHit);
    let (hits_served, _) = cache_hit_query_durations(registry);
    let (rows_served, _) = histogram_count_and_sum(registry, "query_returned_rows");
    let bytes_served = counter_total(registry, "query_returned_bytes");
    assert_eq!(
        hits_served - hits_before,
        0,
        "a cache hit must not record query_duration_ms until its stream is consumed"
    );
    assert_eq!(
        rows_served - rows_before,
        0,
        "a cache hit must not record query_returned_rows until its stream is consumed"
    );
    assert!(
        (bytes_served - bytes_before).abs() < f64::EPSILON,
        "a cache hit must not record query_returned_bytes until its stream is consumed"
    );

    // The caller's delay is the behavior under test, so it is a fixed sleep.
    tokio::time::sleep(SLOW_READER_DELAY).await;
    let mut rows = 0;
    while let Some(batch) = hit.data.next().await {
        rows += batch.expect("batch to stream without error").num_rows();
    }
    assert!(rows > 0, "the hit must return the fixture's rows");

    let (hits_read, ms_read) = cache_hit_query_durations(registry);
    let (rows_read, rows_sum_read) = histogram_count_and_sum(registry, "query_returned_rows");
    let bytes_read = counter_total(registry, "query_returned_bytes");
    assert_eq!(
        hits_read - hits_before,
        1,
        "consuming a cache hit must record query_duration_ms once"
    );
    assert!(
        rows_read > rows_before,
        "consuming a cache hit must record query_returned_rows"
    );
    assert!(
        rows_sum_read - rows_sum_before
            >= f64::from(u32::try_from(rows).expect("the fixture's row count fits in a u32")),
        "query_returned_rows recorded {} rows, expected at least the {rows} the caller read",
        rows_sum_read - rows_sum_before
    );
    assert!(
        bytes_read - bytes_before > 0.0,
        "consuming a cache hit must record query_returned_bytes"
    );
    let recorded_ms = ms_read - ms_before;
    assert!(
        recorded_ms >= SLOW_READER_DELAY.as_secs_f64() * 1000.0,
        "the hit recorded {recorded_ms}ms, missing the {SLOW_READER_DELAY:?} its caller took to read it"
    );
}

/// A Cayenne refresh reports the rows it received but did not keep — each copy
/// of a key settled by arrival, identical or not — as `arrival`, while
/// `rows_written` counts every row received. A dataset with a primary key
/// publishes `arrival` at zero at load, before its first repeated key; one
/// without a primary key publishes no series.
#[tokio::test(flavor = "multi_thread")]
async fn a_cayenne_refresh_reports_the_rows_it_supersedes_by_reason() {
    let registry = &*PROMETHEUS;
    let dir = tempfile::tempdir().expect("a temporary directory for the fixture");
    let keyed = |name: &str, primary_key: Option<&str>, csv: &str| {
        let path = dir.path().join(format!("{name}.csv"));
        std::fs::write(&path, csv).expect("write the fixture CSV");
        let mut dataset = Dataset::new(format!("file://{}", path.display()), name);
        dataset.acceleration = Some(Acceleration {
            enabled: true,
            engine: Some("cayenne".to_string()),
            mode: Some(Mode::File),
            refresh_mode: Some(RefreshMode::Full),
            params: Some(Params::from_string_map(
                [(
                    "cayenne_file_path".to_string(),
                    dir.path()
                        .join(format!("{name}-cayenne"))
                        .display()
                        .to_string(),
                )]
                .into_iter()
                .collect(),
            )),
            primary_key: primary_key.map(ToString::to_string),
            ..Acceleration::default()
        });
        dataset
    };
    // 8,192 distinct keys fill the first record batch; the second repeats key 0
    // unchanged and key 1 with a new value.
    let repeated: String = std::iter::once("id,v\n".to_string())
        .chain((0..8_192).map(|id| format!("{id},first\n")))
        .chain(["0,first\n".to_string(), "1,second\n".to_string()])
        .collect();
    let app = AppBuilder::new("metrics_superseded_rows")
        .with_dataset(keyed("superseded_arrival", Some("id"), &repeated))
        .with_dataset(keyed("superseded_unique", Some("id"), "id,v\n1,a\n2,b\n"))
        .with_dataset(keyed("superseded_keyless", None, "id,v\n1,a\n1,a\n"))
        .with_runtime(SpicepodRuntime {
            task_history: TaskHistory {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        })
        .build();
    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );
    tokio::time::timeout(Duration::from_mins(1), Arc::clone(&rt).load_components())
        .await
        .expect("the datasets to load within a minute");
    assert!(
        wait_until(Duration::from_mins(1), || async { rt.status().is_ready() }).await,
        "the runtime never reported ready, so the datasets never loaded"
    );

    let superseded = |dataset: &str, reason: &str| {
        counter_value(
            registry,
            "dataset_acceleration_rows_superseded",
            &[("dataset", dataset), ("reason", reason)],
        )
    };
    assert_eq!(superseded("superseded_arrival", "arrival"), Some(2.0));
    assert_eq!(
        counter_value(
            registry,
            "dataset_acceleration_refresh_rows_written",
            &[("dataset", "superseded_arrival")],
        ),
        Some(8_194.0)
    );
    assert_eq!(superseded("superseded_unique", "arrival"), Some(0.0));
    assert_eq!(superseded("superseded_keyless", "arrival"), None);
}

/// A user's statement reports the rows it received but did not keep: an `INSERT`
/// repeating a key counts the copy that arrived first as `arrival`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cayenne_statement_reports_the_rows_it_supersedes() {
    use runtime_request_context::{Protocol, RequestContext};
    use spicepod::acceleration::OnConflictBehavior;
    use spicepod::component::access::AccessMode;

    let registry = &*PROMETHEUS;
    let dir = tempfile::tempdir().expect("a temporary directory for the fixture");
    let path = dir.path().join("statement.csv");
    std::fs::write(&path, "id,v\n1,seed\n").expect("write the fixture CSV");
    let mut dataset = Dataset::new(format!("file://{}", path.display()), "superseded_statement");
    dataset.access = AccessMode::ReadWrite;
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(Mode::File),
        refresh_mode: Some(RefreshMode::Full),
        params: Some(Params::from_string_map(
            [(
                "cayenne_file_path".to_string(),
                dir.path().join("cayenne").display().to_string(),
            )]
            .into_iter()
            .collect(),
        )),
        primary_key: Some("id".to_string()),
        // Keeps the statement's writes in the acceleration.
        on_conflict: HashMap::from([("id".to_string(), OnConflictBehavior::Upsert)]),
        write_mode: spicepod::acceleration::WriteMode::Acceleration,
        ..Acceleration::default()
    });
    let app = AppBuilder::new("metrics_superseded_statement")
        .with_dataset(dataset)
        .with_runtime(SpicepodRuntime {
            task_history: TaskHistory {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        })
        .build();
    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );
    tokio::time::timeout(Duration::from_mins(1), Arc::clone(&rt).load_components())
        .await
        .expect("the dataset to load within a minute");
    assert!(
        wait_until(Duration::from_mins(1), || async { rt.status().is_ready() }).await,
        "the runtime never reported ready, so the dataset never loaded"
    );

    Arc::new(RequestContext::builder(Protocol::Http).build())
        .scope(async {
            let mut result = QueryBuilder::new(
                "INSERT INTO superseded_statement VALUES (2, 'a'), (2, 'b'), (3, 'c')",
                rt.datafusion(),
            )
            .build()
            .run()
            .await
            .expect("the insert to run");
            while let Some(batch) = result.data.next().await {
                batch.expect("the insert to complete");
            }
        })
        .await;

    assert_eq!(
        counter_value(
            registry,
            "dataset_acceleration_rows_superseded",
            &[("dataset", "superseded_statement"), ("reason", "arrival")],
        ),
        Some(1.0)
    );
}

/// The milliseconds in a `Server-Timing` value, which must be `total;dur=<ms>`.
#[track_caller]
fn server_timing_total(value: &str) -> f64 {
    value
        .strip_prefix("total;dur=")
        .and_then(|duration| duration.parse::<f64>().ok())
        .unwrap_or_else(|| panic!("expected `total;dur=<ms>`, got `{value}`"))
}

/// The `(count, sum)` of histogram `name` over the series the user agent
/// carrying `token` produced whose labels include every pair in `labels`.
fn histogram_sent_by(
    registry: &prometheus::Registry,
    name: &str,
    token: &str,
    labels: &[(&str, &str)],
) -> (u64, f64) {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .filter(|metric| sent_by(metric, token))
        .filter(|metric| {
            labels.iter().all(|(name, value)| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.name() == *name && label.value() == *value)
            })
        })
        .fold((0, 0.0), |(count, sum), metric| {
            let histogram = metric.get_histogram();
            (
                count + histogram.get_sample_count(),
                sum + histogram.get_sample_sum(),
            )
        })
}

/// The largest difference rounding a sample to the field's three decimals makes.
const SERVER_TIMING_ROUNDING_MS: f64 = 0.0005 + 1e-9;

/// `Server-Timing` reports durations the runtime already recorded, never a
/// second clock, so the field and the dashboards agree: the head of a buffered
/// `/v1/sql` response carries its `http_requests_duration_ms` sample, a
/// streamed one's trailer its `http_responses_duration_ms` sample, and a Flight
/// query's `DoGet` trailer the `flight_request_duration_ms` samples of its
/// `GetFlightInfo` and `DoGet` added together.
///
/// Each request sends its own user agent and only its own series are read, so
/// siblings on this binary's shared registry cannot move the counts.
#[tokio::test]
async fn server_timing_reports_the_recorded_duration_samples() -> Result<(), anyhow::Error> {
    const BUFFERED: &str = "spicepy/1.0";
    const STREAMED: &str = "gospice/1.0";
    const FLIGHT: &str = "spice-java/1.0";

    let registry = &*PROMETHEUS;
    let (http_port, channel) = start_servers(FLIGHT).await?;
    let sql = "SELECT 1 AS n";

    // A buffered format: the head carries the response-head sample.
    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{http_port}/v1/sql"))
        .header("user-agent", BUFFERED)
        .header("accept", "text/plain")
        .body(sql)
        .send()
        .await?;
    let header = response
        .headers()
        .get("server-timing")
        .ok_or_else(|| anyhow::anyhow!("a buffered response must carry `Server-Timing`"))?
        .to_str()?
        .to_string();
    response.bytes().await?;
    let (count, sample) = histogram_sent_by(
        registry,
        "http_requests_duration_ms",
        BUFFERED,
        &[("path", "/v1/sql")],
    );
    assert_eq!(
        count, 1,
        "one request, one http_requests_duration_ms sample"
    );
    let reported = server_timing_total(&header);
    assert!(
        (reported - sample).abs() <= SERVER_TIMING_ROUNDING_MS,
        "the header reports {reported} ms but http_requests_duration_ms recorded {sample} ms"
    );

    // The streamed JSON body: the trailer carries the end-of-body sample.
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", http_port)).await?;
    tokio::io::AsyncWriteExt::write_all(
        &mut stream,
        format!(
            "POST /v1/sql HTTP/1.1\r\nHost: 127.0.0.1:{http_port}\r\nUser-Agent: {STREAMED}\r\nContent-Type: text/plain\r\nTE: trailers\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{sql}",
            sql.len()
        )
        .as_bytes(),
    )
    .await?;
    let mut raw = String::new();
    tokio::io::AsyncReadExt::read_to_string(&mut stream, &mut raw).await?;
    let trailer = raw
        .rsplit("\r\n0\r\n")
        .next()
        .and_then(|trailers| {
            trailers
                .lines()
                .find_map(|line| line.strip_prefix("server-timing: "))
        })
        .ok_or_else(|| anyhow::anyhow!("no `server-timing` trailer in `{raw}`"))?
        .to_string();
    let (count, sample) = histogram_sent_by(
        registry,
        "http_responses_duration_ms",
        STREAMED,
        &[("path", "/v1/sql"), ("outcome", "complete")],
    );
    assert_eq!(
        count, 1,
        "one response, one http_responses_duration_ms sample"
    );
    let reported = server_timing_total(&trailer);
    assert!(
        (reported - sample).abs() <= SERVER_TIMING_ROUNDING_MS,
        "the trailer reports {reported} ms but http_responses_duration_ms recorded {sample} ms"
    );

    // A Flight query: the DoGet trailer adds the GetFlightInfo sample to its own.
    let mut client = FlightClient::new(channel);
    let info = client
        .get_flight_info(FlightDescriptor::new_cmd(sql.to_string()))
        .await?;
    let ticket = info
        .endpoint
        .first()
        .and_then(|endpoint| endpoint.ticket.clone())
        .ok_or_else(|| anyhow::anyhow!("GetFlightInfo returned no ticket"))?;
    let mut results = client.do_get(ticket).await?;
    while results.try_next().await?.is_some() {}
    let trailer = results
        .trailers()
        .and_then(|trailers| {
            trailers
                .get("server-timing")
                .and_then(|value| value.to_str().ok().map(str::to_string))
        })
        .ok_or_else(|| anyhow::anyhow!("a query DoGet must end with a `server-timing` trailer"))?;
    let (planned, get_flight_info) = histogram_sent_by(
        registry,
        "flight_request_duration_ms",
        FLIGHT,
        &[("method", "get_flight_info")],
    );
    let (ran, do_get) = histogram_sent_by(
        registry,
        "flight_request_duration_ms",
        FLIGHT,
        &[("method", "do_get")],
    );
    assert_eq!((planned, ran), (1, 1), "one sample for each RPC");
    let reported = server_timing_total(&trailer);
    assert!(
        (reported - (get_flight_info + do_get)).abs() <= SERVER_TIMING_ROUNDING_MS,
        "the trailer reports {reported} ms but GetFlightInfo recorded {get_flight_info} ms and \
         DoGet {do_get} ms"
    );
    assert!(
        reported > do_get,
        "the trailer must include the GetFlightInfo time, not only DoGet's {do_get} ms"
    );

    Ok(())
}

/// Requests that differ only in their `User-Agent` and `baggage` headers share
/// one series: header values a caller chooses never become metric labels, so
/// the series count cannot grow with them.
#[tokio::test]
async fn request_header_values_do_not_add_metric_series() -> Result<(), anyhow::Error> {
    const REQUESTS: u32 = 20;

    let registry = &*PROMETHEUS;
    let (http_port, _channel) = start_servers("spice-dotnet/1.0").await?;
    let client = reqwest::Client::new();
    for i in 0..REQUESTS {
        client
            .get(format!("http://127.0.0.1:{http_port}/health"))
            .header("user-agent", format!("probe-{i}/{i} (system-{i})"))
            .header("baggage", format!("request-{i}={i}"))
            .send()
            .await?
            .error_for_status()?;
    }

    let series: Vec<_> = registry
        .gather()
        .iter()
        .filter(|family| family.name() == "http_requests")
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.name() == "path" && label.value() == "/health")
        })
        .cloned()
        .collect();
    assert_eq!(
        series.len(),
        1,
        "{REQUESTS} requests with distinct header values must share one series, got {series:?}"
    );
    let labels: HashMap<&str, &str> = series[0]
        .get_label()
        .iter()
        .map(|label| (label.name(), label.value()))
        .collect();
    assert_eq!(labels.get("client"), Some(&"other"));
    assert!(
        (series[0].get_counter().value() - f64::from(REQUESTS)).abs() < f64::EPSILON,
        "every request must still be counted"
    );

    Ok(())
}

/// The API key [`unauthenticated_requests_carry_no_client_dimension`] accepts.
const METRICS_401_API_KEY: &str = "metrics-401-key";

/// The labels of every `http_requests` series recorded for `path`, keyed by `status`.
fn http_requests_series_for(
    registry: &prometheus::Registry,
    path: &str,
) -> Vec<(HashMap<String, String>, f64)> {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "http_requests")
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.name() == "path" && label.value() == path)
        })
        .map(|metric| {
            let labels = metric
                .get_label()
                .iter()
                .map(|label| (label.name().to_string(), label.value().to_string()))
                .collect();
            (labels, metric.get_counter().value())
        })
        .collect()
}

/// A request that fails authentication is recorded with only the labels the
/// runtime defines: no `client` (or `runtime*`) dimension derived from headers
/// the caller chose before proving who it is.
///
/// Sends 5,000 requests to an authenticated route, each with a unique
/// `User-Agent` and `baggage`, half without an API key. The `401`s must share one
/// series with no `client` label, the authenticated half one series, no series
/// may overflow the SDK's cardinality limit, and a later authenticated request
/// must still be recorded under its own `path` and `status`.
#[tokio::test]
async fn unauthenticated_requests_carry_no_client_dimension() -> Result<(), anyhow::Error> {
    const REQUESTS: u32 = 5_000;
    const CONCURRENCY: usize = 64;
    // Only this test hits this route, so its series are this test's alone.
    const PATH: &str = "/v1/datasets";

    let registry = &*PROMETHEUS;
    let api_key_auth = Arc::new(ApiKeyAuth::new(vec![
        spicepod::component::runtime::ApiKey::parse_str(METRICS_401_API_KEY),
    ])) as Arc<dyn HttpAuth + Send + Sync>;
    let (http_port, _channel) = start_servers_with_auth(
        "spice-dotnet/1.0",
        EndpointAuth::default().with_http_auth(api_key_auth),
    )
    .await?;
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{http_port}{PATH}");

    let statuses: Vec<u16> = futures::stream::iter(0..REQUESTS)
        .map(|i| {
            let mut request = client
                .get(&url)
                .header("user-agent", format!("probe-{i}/{i} (system-{i})"))
                .header("baggage", format!("request-{i}={i}"));
            if i % 2 == 1 {
                request = request.header("X-API-Key", METRICS_401_API_KEY);
            }
            async move {
                request
                    .send()
                    .await
                    .map(|response| response.status().as_u16())
            }
        })
        .buffer_unordered(CONCURRENCY)
        .try_collect()
        .await?;
    let unauthenticated = REQUESTS / 2;
    assert_eq!(
        statuses.iter().filter(|&&status| status == 401).count(),
        usize::try_from(unauthenticated)?,
        "every request without the API key must be rejected"
    );

    let series = http_requests_series_for(registry, PATH);
    let rejected: Vec<_> = series
        .iter()
        .filter(|(labels, _)| labels.get("status").map(String::as_str) == Some("401"))
        .collect();
    assert_eq!(
        rejected.len(),
        1,
        "{unauthenticated} rejected requests with unique headers must share one series, got {rejected:?}"
    );
    let (labels, count) = rejected[0];
    for header_derived in ["client", "runtime", "runtime_version", "runtime_system"] {
        assert!(
            !labels.contains_key(header_derived),
            "a 401 must not carry the `{header_derived}` label: {labels:?}"
        );
    }
    assert!(
        (count - f64::from(unauthenticated)).abs() < f64::EPSILON,
        "every rejected request must still be counted, got {count}"
    );

    let accepted: Vec<_> = series
        .iter()
        .filter(|(labels, _)| labels.get("status").map(String::as_str) != Some("401"))
        .collect();
    assert_eq!(
        accepted.len(),
        1,
        "authenticated requests with unique headers must share one series, got {accepted:?}"
    );
    assert_eq!(
        accepted[0].0.get("client").map(String::as_str),
        Some("other")
    );

    let overflowed: Vec<_> = registry
        .gather()
        .iter()
        .filter(|family| family.name().starts_with("http_"))
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.name() == "otel_metric_overflow")
        })
        .cloned()
        .collect();
    assert!(
        overflowed.is_empty(),
        "no http_* series may overflow the cardinality limit: {overflowed:?}"
    );

    let before = accepted[0].1;
    client
        .get(&url)
        .header("user-agent", "spice-dotnet/1.0")
        .header("X-API-Key", METRICS_401_API_KEY)
        .send()
        .await?
        .error_for_status()?;
    let after: f64 = http_requests_series_for(registry, PATH)
        .iter()
        .filter(|(labels, _)| labels.get("status").map(String::as_str) != Some("401"))
        .map(|(_, count)| count)
        .sum();
    assert!(
        (after - before - 1.0).abs() < f64::EPSILON,
        "a later authenticated request must be recorded under path {PATH}"
    );

    Ok(())
}

/// How long [`start_slow_openai_stub`] takes to answer. A duration recorded in seconds
/// instead of milliseconds lands three orders of magnitude below it.
#[cfg(feature = "models")]
const STUB_PROVIDER_DELAY: Duration = Duration::from_millis(200);

/// An `OpenAI`-compatible provider that answers every chat completion and embedding
/// request after [`STUB_PROVIDER_DELAY`].
#[cfg(feature = "models")]
async fn start_slow_openai_stub() -> SocketAddr {
    use axum::{Json, Router, routing::post};
    use serde_json::{Value, json};

    async fn chat_completions(Json(body): Json<Value>) -> Json<Value> {
        tokio::time::sleep(STUB_PROVIDER_DELAY).await;
        Json(json!({
            "id": "chatcmpl-stub",
            "object": "chat.completion",
            "created": 0,
            "model": body["model"],
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "ok"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        }))
    }

    async fn embeddings(Json(body): Json<Value>) -> Json<Value> {
        tokio::time::sleep(STUB_PROVIDER_DELAY).await;
        let inputs = body["input"].as_array().map_or(1, Vec::len);
        let data: Vec<Value> = (0..inputs)
            .map(|index| json!({"object": "embedding", "index": index, "embedding": [0.1, 0.2, 0.3]}))
            .collect();
        Json(json!({
            "object": "list",
            "model": body["model"],
            "data": data,
            "usage": {"prompt_tokens": 1, "total_tokens": 1}
        }))
    }

    let listener = tokio::net::TcpListener::bind((LOCALHOST, 0))
        .await
        .expect("to bind the stub provider");
    let addr = listener.local_addr().expect("the stub provider's address");
    let router = Router::new()
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/embeddings", post(embeddings));
    tokio::spawn(async move { axum::serve(listener, router).await });
    addr
}

/// The sample count and sum of histogram `name`, over all of its series.
#[cfg(feature = "models")]
fn histogram_totals(registry: &prometheus::Registry, name: &str) -> (u64, f64) {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .fold((0, 0.0), |(count, sum), metric| {
            let histogram = metric.get_histogram();
            (
                count + histogram.get_sample_count(),
                sum + histogram.get_sample_sum(),
            )
        })
}

/// `llm_internal_request_duration_ms` and `embeddings_internal_request_duration_ms`
/// record milliseconds, as their names and units say: a request the provider takes
/// [`STUB_PROVIDER_DELAY`] to answer records at least that many milliseconds.
#[cfg(feature = "models")]
#[tokio::test]
async fn model_request_durations_are_recorded_in_milliseconds() {
    use spicepod::component::{embeddings::Embeddings, model::Model};

    let registry = &*PROMETHEUS;

    let endpoint = format!("http://{}/v1", start_slow_openai_stub().await);
    let provider_params = || {
        HashMap::from([
            ("endpoint".to_string(), endpoint.clone().into()),
            (
                "openai_api_key".to_string(),
                "sk-not-a-real-key".to_string().into(),
            ),
        ])
    };
    let mut model = Model::new("openai:stub-chat", "stub_chat");
    model.params = provider_params();
    let mut embedding = Embeddings::new("openai:stub-embed", "stub_embed");
    embedding.params = provider_params();
    let app = AppBuilder::new("metrics_model_request_durations")
        .with_model(model)
        .with_embedding(embedding)
        .with_runtime(SpicepodRuntime {
            task_history: TaskHistory {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        })
        .build();
    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );
    tokio::time::timeout(Duration::from_mins(1), Arc::clone(&rt).load_components())
        .await
        .expect("the model and embedding to load within a minute");
    assert!(
        wait_until(Duration::from_mins(1), || async { rt.status().is_ready() }).await,
        "the runtime never reported ready, so the model or embedding never loaded"
    );

    let chat = rt
        .completion_llms()
        .read()
        .await
        .get("stub_chat")
        .cloned()
        .expect("the chat model to be loaded");
    let embed = rt
        .embeds()
        .read()
        .await
        .get("stub_embed")
        .cloned()
        .expect("the embedding model to be loaded");

    let llm_before = histogram_totals(registry, "llm_internal_request_duration_ms");
    chat.chat_request(
        serde_json::from_value(serde_json::json!({
            "model": "stub_chat",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .expect("a chat completion request"),
    )
    .await
    .expect("the stub to answer the chat completion");
    let llm_after = histogram_totals(registry, "llm_internal_request_duration_ms");

    let embeddings_before = histogram_totals(registry, "embeddings_internal_request_duration_ms");
    embed
        .embed(llms::embeddings::EmbeddingInput::String(
            "a text no other request embeds".to_string(),
        ))
        .await
        .expect("the stub to answer the embedding request");
    let embeddings_after = histogram_totals(registry, "embeddings_internal_request_duration_ms");

    let floor_ms = STUB_PROVIDER_DELAY.as_secs_f64() * 1000.0;
    for (name, before, after) in [
        ("llm_internal_request_duration_ms", llm_before, llm_after),
        (
            "embeddings_internal_request_duration_ms",
            embeddings_before,
            embeddings_after,
        ),
    ] {
        let (samples, recorded) = (after.0 - before.0, after.1 - before.1);
        assert_eq!(samples, 1, "{name}: one request records one sample");
        assert!(
            (floor_ms..60_000.0).contains(&recorded),
            "{name} recorded {recorded} for a request the provider took {floor_ms} ms to answer, \
             so it is not in milliseconds"
        );
    }
}
