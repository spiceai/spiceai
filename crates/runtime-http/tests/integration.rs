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

//! The integration tests that serve the runtime's HTTP API, so they need this
//! crate. They share `runtime`'s test helpers (`utils`, `docker`) by path.

// The runtime's async call graph nests deeply enough that computing the layout of a test's
// top-level future exceeds rustc's default 128-deep query limit.
#![recursion_limit = "256"]
#![expect(
    clippy::expect_used,
    reason = "set-up and helpers outside `#[test]` functions fail fast with `expect`"
)]

use arrow::array::RecordBatch;
use futures::TryStreamExt;
use runtime::Runtime;
use runtime::datafusion::builder::DEFAULT_DATAFUSION_CONFIG;
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::EnvFilter;

mod acceleration {
    mod cron;
}
mod cayenne;
mod cayenne_catalog_tuning;
#[cfg(feature = "debezium")]
mod cdc_ingest;
mod cluster;
mod cluster_task_history;
mod cors;
mod datasets_api;
#[path = "../../runtime/tests/docker/mod.rs"]
mod docker;
mod endpoint_auth;
#[cfg(feature = "postgres")]
mod federation_differential;
mod flight;
mod http;
mod iceberg_api;
#[path = "../../runtime/tests/iceberg/fixtures.rs"]
mod iceberg_fixtures;
mod management;
mod mtls_connector;
mod mtls_public;
mod podswatcher;
#[cfg(feature = "postgres")]
mod postgres {
    #[expect(
        dead_code,
        reason = "shared with `runtime`'s tests; these use only some of it"
    )]
    #[path = "../../../runtime/tests/postgres/common.rs"]
    pub mod common;
    mod federation_differential;
}
mod result_correctness;
mod results_cache {
    mod stale_while_revalidate;
}
mod shutdown;
mod tls;
mod tls_reload;
#[path = "../../runtime/tests/utils/mod.rs"]
mod utils;

/// The CPU entitlement every test in this binary is pinned to.
///
/// Sizing derived from the CPU budget — `target_partitions` above all, but also
/// worker-thread counts and encode permits — would otherwise follow the host and
/// make explain-plan snapshots machine-dependent.
const TEST_CPU_CORES: usize = 3;

/// Modifies the `DataFusion` configuration to make test results reproducible across all machines.
///
/// 1) Pins the CPU budget, and with it `target_partitions`, to [`TEST_CPU_CORES`].
/// 2) Disables coalesce batches and repartition joins for terser plans.
fn configure_test_datafusion() {
    pin_test_cpu_budget();

    match DEFAULT_DATAFUSION_CONFIG.write() {
        Ok(mut config) => {
            config.options_mut().execution.coalesce_batches = false;

            config.options_mut().optimizer.repartition_joins = false;
        }
        _ => panic!("Must obtain write lock to defaults"),
    }
}

/// Pin the process-wide CPU budget to [`TEST_CPU_CORES`].
///
/// Every session sizes `target_partitions` from the CPU budget, so pinning the
/// budget is what makes plans reproducible across machines.
///
/// Installing is idempotent by intent — the budget is a process-wide `OnceLock`
/// and every caller asks for the same value, so each call after the first
/// is an expected no-op rather than an error worth surfacing.
fn pin_test_cpu_budget() {
    let config = cpu_budget::CpuConfig::from_sources(None, None, Some(&TEST_CPU_CORES.to_string()));
    match cpu_budget::CpuBudget::resolve(&config, &cpu_budget::HostReadings::detect()) {
        Ok(budget) => drop(budget.install()),
        Err(e) => panic!("{TEST_CPU_CORES} must be a valid CPU quantity: {e}"),
    }
}

fn init_tracing(default_level: Option<&str>) -> DefaultGuard {
    let filter = match (default_level, std::env::var("SPICED_LOG").ok()) {
        (_, Some(log)) => EnvFilter::new(log),
        (Some(level), None) => EnvFilter::new(level),
        _ => EnvFilter::new("runtime=TRACE,datafusion-federation=TRACE"),
    };

    let subscriber = tracing_subscriber::FmtSubscriber::builder()
        .with_env_filter(filter)
        .with_ansi(true)
        .finish();
    tracing::subscriber::set_default(subscriber)
}

/// Starts the runtime's HTTP and Flight servers on ports the operating system
/// reports free, waits until the HTTP server answers `/health`, and returns its
/// port.
///
/// A port drawn at random can already be taken: `50000..60000` lies inside
/// Linux's ephemeral port range, so an outgoing connection may hold it. The
/// servers then fail to bind inside a spawned task, and a test that drops that
/// task's result sees only an HTTP server that never answers. This returns the
/// bind error instead.
async fn start_servers_on_free_ports(rt: &std::sync::Arc<Runtime>) -> Result<u16, anyhow::Error> {
    let localhost = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
    let [http_port, flight_port] = utils::free_ports();
    tracing::debug!("Ports: http: {http_port}, flight: {flight_port}");

    let api_config = runtime::config::Config::new()
        .with_http_bind_address(std::net::SocketAddr::new(localhost, http_port))
        .with_flight_bind_address(std::net::SocketAddr::new(localhost, flight_port));

    let servers_rt = std::sync::Arc::clone(rt);
    let mut servers = tokio::spawn(async move {
        Box::pin(servers_rt.start_servers(api_config, None, runtime::auth::EndpointAuth::no_auth()))
            .await
    });

    // The deadline covers each request too: a listener that accepts a connection
    // and never answers would otherwise hold a single `/health` request forever.
    let health_url = format!("http://{localhost}:{http_port}/health");
    let serving = async {
        while reqwest::get(&health_url).await.is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    };
    tokio::select! {
        // A bind error ends the server task at once; report it before any answer
        // on that port, which would come from another process.
        biased;
        outcome = &mut servers => {
            return match outcome? {
                Ok(()) => Err(anyhow::anyhow!(
                    "The runtime's servers stopped before the test could use them"
                )),
                Err(e) => Err(anyhow::anyhow!("The runtime's servers failed to start: {e}")),
            };
        }
        answered = tokio::time::timeout(std::time::Duration::from_secs(10), serving) => {
            if answered.is_err() {
                servers.abort();
                anyhow::bail!(
                    "The HTTP server on port {http_port} did not answer /health within 10 seconds"
                );
            }
        }
    }

    Ok(http_port)
}

type ValidateFn = dyn FnOnce(Vec<RecordBatch>);

async fn run_query_and_check_results<F>(
    rt: &mut Runtime,
    snapshot_name: &str,
    query: &str,
    snapshot_plan: bool,
    validate_result: Option<F>,
) -> Result<(), String>
where
    F: FnOnce(Vec<RecordBatch>),
{
    // Check the plan
    let query_results = rt
        .datafusion()
        .query_builder(&format!("EXPLAIN {query}"))
        .build()
        .run()
        .await
        .map_err(|e| format!("query `{query}` to plan: {e}"))?;

    let plan_results: Vec<RecordBatch> = query_results
        .data
        .try_collect::<Vec<RecordBatch>>()
        .await
        .map_err(|e| format!("query `{query}` to results: {e}"))?;

    println!("Query: {query}");

    let Ok(explain_plan) = arrow::util::pretty::pretty_format_batches(&plan_results) else {
        panic!("Failed to format plan");
    };

    if snapshot_plan {
        insta::with_settings!({
            description => format!("Query: {query}"),
            omit_expression => true,
            filters => vec![
                // Normalize HTTP server ports: http://127.0.0.1:12345 → http://127.0.0.1:<PORT>
                (r"http://127\.0\.0\.1:\d+", "http://127.0.0.1:<PORT>"),
                // Docker assigns fixture ports independently for each test instance.
                (r"(compute_context=host=localhost,port=)\d+(,db=)", "$1<PORT>$2"),
                // Spark Connect plans include Databricks connection details. Those identify
                // the test fixture, not the plan being asserted.
                (r"compute_context=sc://[^ ]+", "compute_context=<DATABRICKS_SPARK_CONNECT>"),
            ],
        }, {
            insta::assert_snapshot!(snapshot_name, explain_plan);
        });
    }

    // Check the result
    if let Some(validate_result) = validate_result {
        let result_batches = rt
            .datafusion()
            .query_builder(query)
            .build()
            .run()
            .await
            .map_err(|e| format!("query `{query}` failed to run: {e}"))?
            .data
            .try_collect()
            .await
            .map_err(|e| format!("query `{query}` to results: {e}"))?;

        validate_result(result_batches);
    }

    Ok(())
}
