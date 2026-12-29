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

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use crate::args::{CommonArgs, DatasetTestArgs};
use test_framework::{
    anyhow,
    app::{App, AppBuilder},
    layout::{Layout, apply_layout, benchmark_tables},
    opentelemetry_sdk::Resource,
    queries::{Query, QuerySet},
    spiced::{SpicedInstance, StartRequest},
    spicepod::Spicepod,
    spicepod::component::dataset::CheckAvailability,
    spicepod_utils::from_app,
    spicetest::datasets::NotStarted,
    telemetry::{OtlpExporterConfig, Telemetry},
};

const AUTOMATIC_REFERENCE_SCHEMA: &str = "__test_reference";

#[cfg(feature = "append")]
pub(crate) mod append;
pub(crate) mod bench;
pub(crate) mod cold_start;
pub(crate) mod data_consistency;
pub(crate) mod dispatch;
pub(crate) mod htap;
pub(crate) mod load;
pub(crate) mod query;
pub(crate) mod schema;
pub(crate) mod search;
pub(crate) mod streaming;
pub(crate) mod text_to_sql;
pub(crate) mod throughput;
pub(crate) type RowCounts = BTreeMap<Arc<str>, usize>;

/// The error for a run whose queries failed, listing them by phase, or `None` when none did.
pub(crate) fn failed_queries_message(test: &str, phases: &[(&str, Vec<String>)]) -> Option<String> {
    let failures: Vec<_> = phases
        .iter()
        .flat_map(|(phase, failures)| failures.iter().map(move |f| format!("[{phase}] {f}")))
        .collect();
    (!failures.is_empty()).then(|| {
        format!(
            "{test} test failed due to failed queries:\n{}",
            failures.join("\n")
        )
    })
}

/// Create telemetry with resource attributes known upfront.
///
/// This ensures the `SdkMeterProvider` is created with the correct resource,
/// so metrics recorded after this call will have the proper resource attributes.
#[must_use]
pub(crate) fn create_telemetry_with_resource(common: &CommonArgs, resource: Resource) -> Telemetry {
    if let Some(endpoint) = &common.otlp_endpoint {
        return Telemetry::with_otlp_resource(
            OtlpExporterConfig {
                endpoint: endpoint.clone().into(),
                headers: common.otlp_header.clone(),
                timeout: Duration::from_secs(10),
            },
            resource,
        );
    }

    Telemetry::new_with_resource(&resource, "SPICEAI_BENCHMARK_METRICS_KEY")
}

/// Build a test configuration with validation data if applicable
///
/// This is a common helper for bench, throughput, load, and query tests that:
/// 1. Loads the query set from args
/// 2. Applies query overrides if specified
/// 3. Adds validation data for scenario queries when validation is enabled
/// 4. Adds reference schema for validation against known good tables
/// 5. Fails closed when `--validate` is set but no result oracle can be resolved
///
/// # Returns
/// Tuple of (`QuerySet`, `NotStarted` builder)
pub(crate) async fn build_test_with_validation(
    args: &DatasetTestArgs,
    app: &App,
    test_builder: NotStarted,
    parameters_from: Option<&test_framework::spiced::SpicedInstance>,
) -> anyhow::Result<(QuerySet, NotStarted)> {
    let query_set = args.load_query_set()?;
    let query_overrides = args
        .query_overrides
        .clone()
        .map(test_framework::queries::QueryOverrides::from);
    let mut queries = query_set
        .get_queries(query_overrides, None, None, args.scale_factor)
        .await?;
    // Scenario `parameters_from` templates become one query per parameter row. Without a running
    // instance they stay templates, and the test refuses to start.
    if let Some(instance) = parameters_from {
        let client = std::sync::Arc::new(instance.spice_client(None, true).await?);
        queries =
            test_framework::queries::scenario::expand_parameter_rows(queries, &client).await?;
    }
    let reference_schema = validation_reference_schema(args, app, &query_set, &queries, false);

    let mut test_builder = test_builder
        .with_query_set(queries)
        .with_query_set_type(query_set.clone())
        .with_query_overrides(query_overrides);

    let mut has_scenario_validation_data = false;
    // Add validation data if this is a scenario query set with validation enabled
    if args.validate
        && let Some(validation_data) =
            query_set.get_validation_data(args.scenario_query_file.as_deref())?
    {
        has_scenario_validation_data = !validation_data.is_empty();
        test_builder = test_builder.with_validation_data(validation_data);
    }

    // Add reference schema for validation against known good tables
    if let Some(ref_schema) = reference_schema.clone() {
        println!("Validating query results against {ref_schema}.* tables");
        test_builder = test_builder.with_reference_schema(Some(ref_schema));
    }

    ensure_validation_oracle(
        args,
        &query_set,
        reference_schema.as_deref(),
        has_scenario_validation_data,
    )?;

    Ok((query_set, test_builder))
}

fn has_static_answer_oracle(query_set: &QuerySet, scale_factor: f64) -> bool {
    matches!(query_set, QuerySet::Tpch | QuerySet::ParameterizedTpch)
        && (scale_factor - 1.0).abs() < f64::EPSILON
}

/// `--validate` without an oracle would otherwise fall through to TPC-H gold
/// files and fail every TPC-DS (or TPC-H SF≠1) query with `NoExpectedAnswer`.
/// Fail at start with the action that actually produces a comparison.
fn ensure_validation_oracle(
    args: &DatasetTestArgs,
    query_set: &QuerySet,
    reference_schema: Option<&str>,
    has_scenario_validation_data: bool,
) -> anyhow::Result<()> {
    if !args.validate {
        return Ok(());
    }
    if has_scenario_validation_data
        || has_static_answer_oracle(query_set, args.scale_factor.unwrap_or(1.0))
        || reference_schema.is_some()
    {
        return Ok(());
    }

    anyhow::bail!(
        "--validate is set for query set '{query_set}' but no result oracle is available, so query results cannot be checked. \
TPC-H has static answers at scale factor 1 only; TPC-DS has none. \
Compare against unaccelerated clones under a reference schema: start spiced via testoperator (`-s <spiced-binary>`) so it can inject `{AUTOMATIC_REFERENCE_SCHEMA}.*` datasets, \
or add those clones to the spicepod (`scripts/add_test_reference_datasets.py`) and pass `--reference-schema {AUTOMATIC_REFERENCE_SCHEMA}`."
    )
}

fn supports_automatic_reference_validation(query_set: &QuerySet) -> bool {
    matches!(
        query_set,
        QuerySet::Tpch
            | QuerySet::ParameterizedTpch
            | QuerySet::Tpcds
            | QuerySet::Clickbench
            | QuerySet::ChBench
    )
}

fn validation_reference_schema(
    args: &DatasetTestArgs,
    app: &App,
    query_set: &QuerySet,
    queries: &[Query],
    allow_generated_reference_schema: bool,
) -> Option<String> {
    if let Some(reference_schema) = &args.reference_schema {
        return Some(reference_schema.clone());
    }

    if !args.validate {
        return None;
    }

    if !supports_automatic_reference_validation(query_set) {
        return None;
    }

    let table_names = reference_table_names(queries);
    if table_names.is_empty() {
        return None;
    }

    if let Some(reference_schema) = detect_reference_schema(app, &table_names) {
        return Some(reference_schema);
    }

    if args.common.is_external_instance() || args.common.is_system_adapter() {
        return None;
    }

    if allow_generated_reference_schema && has_unqualified_datasets(app, &table_names) {
        Some(AUTOMATIC_REFERENCE_SCHEMA.to_string())
    } else {
        None
    }
}

fn reference_table_names(queries: &[Query]) -> BTreeSet<String> {
    let mut table_names = BTreeSet::new();

    for query in queries {
        // Best-effort: a query that DataFusion's PostgreSQL dialect can't parse
        // (e.g. vendor-specific SQL) shouldn't abort automatic reference-schema
        // detection for the whole benchmark — it just doesn't contribute tables.
        // Strict parsing still applies where the query is actually executed.
        match query.unqualified_table_names() {
            Ok(names) => table_names.extend(names),
            Err(error) => {
                eprintln!(
                    "Skipping unparseable query {:?} when computing the automatic reference schema: {error}",
                    query.name
                );
            }
        }
    }

    table_names
}

fn detect_reference_schema(app: &App, table_names: &BTreeSet<String>) -> Option<String> {
    let mut schemas = BTreeMap::<&str, BTreeSet<&str>>::new();

    for dataset in &app.datasets {
        let Some((schema_name, table_name)) = dataset.name.split_once('.') else {
            continue;
        };

        if table_names.contains(table_name) {
            schemas.entry(schema_name).or_default().insert(table_name);
        }
    }

    schemas
        .into_iter()
        .find(|(_, tables)| {
            table_names
                .iter()
                .all(|table| tables.contains(table.as_str()))
        })
        .map(|(schema_name, _)| schema_name.to_string())
}

fn has_unqualified_datasets(app: &App, table_names: &BTreeSet<String>) -> bool {
    let unqualified_datasets = app
        .datasets
        .iter()
        .filter(|dataset| !dataset.name.contains('.'))
        .map(|dataset| dataset.name.as_str())
        .collect::<BTreeSet<_>>();

    table_names
        .iter()
        .all(|table_name| unqualified_datasets.contains(table_name.as_str()))
}

async fn benchmark_queries(
    args: &DatasetTestArgs,
    query_set: &QuerySet,
) -> anyhow::Result<Vec<Query>> {
    let query_overrides = args
        .query_overrides
        .clone()
        .map(test_framework::queries::QueryOverrides::from);
    query_set
        .get_queries(query_overrides, None, None, args.scale_factor)
        .await
}

async fn add_automatic_reference_datasets(
    args: &DatasetTestArgs,
    app: &mut App,
) -> anyhow::Result<()> {
    let query_set = args.load_query_set()?;
    let queries = benchmark_queries(args, &query_set).await?;
    if validation_reference_schema(args, app, &query_set, &queries, true).as_deref()
        != Some(AUTOMATIC_REFERENCE_SCHEMA)
    {
        return Ok(());
    }

    let table_names = reference_table_names(&queries);

    let existing_dataset_names = app
        .datasets
        .iter()
        .map(|dataset| dataset.name.clone())
        .collect::<BTreeSet<_>>();

    let reference_datasets = app
        .datasets
        .iter()
        .filter(|dataset| !dataset.name.contains('.'))
        .filter(|dataset| table_names.contains(dataset.name.as_str()))
        .filter_map(|dataset| {
            let reference_name = format!("{AUTOMATIC_REFERENCE_SCHEMA}.{}", dataset.name);
            if existing_dataset_names.contains(reference_name.as_str()) {
                return None;
            }

            let mut reference_dataset = dataset.clone();
            reference_dataset.name = reference_name;
            // A reference dataset is a minimal known-good source for validating
            // query results, so strip acceleration and every optional dataset
            // feature that adds startup/runtime overhead or failure modes
            // unrelated to that validation.
            reference_dataset.acceleration = None;
            reference_dataset.depends_on.clear();
            reference_dataset.embeddings.clear();
            reference_dataset.vectors = None;
            reference_dataset.full_text_search = None;
            reference_dataset.replication = None;
            reference_dataset.metrics = None;
            reference_dataset.check_availability = CheckAvailability::Disabled;
            Some(reference_dataset)
        })
        .collect::<Vec<_>>();

    if !reference_datasets.is_empty() {
        println!(
            "Adding {} unaccelerated reference datasets under {AUTOMATIC_REFERENCE_SCHEMA}.* for benchmark validation",
            reference_datasets.len()
        );
        app.datasets.extend(reference_datasets);
    }

    Ok(())
}

pub(crate) async fn run_or_connect_spiced(
    args: &CommonArgs,
) -> anyhow::Result<(App, SpicedInstance)> {
    let (app, mut instance) = if args.is_external_instance() {
        println!(
            "Connecting to external spiced instance at: {}",
            args.spiced_path
        );
        let spicepod = Spicepod::load_exact(args.spicepod_path.clone()).await?;
        let app = AppBuilder::new(spicepod.name.clone())
            .with_spicepod(spicepod)
            .build();
        let instance = SpicedInstance::external(&args.spiced_path);
        (app, instance)
    } else {
        let (app, start_request) = get_app_and_start_request(args).await?;
        let instance = SpicedInstance::start(start_request).await?;
        (app, instance)
    };
    instance
        .wait_for_ready(std::time::Duration::from_secs(args.ready_wait))
        .await?;

    Ok((app, instance))
}

/// Load the test [`App`] from the configured spicepod (and its declared
/// dependencies). Shared by both the local-spawn and system-adapter SUT paths,
/// since testoperator always needs the spicepod-derived dataset info for query
/// construction regardless of where the SUT actually runs.
/// Build resource attributes that describe how this run acquired its SUT and
/// which query transport it exercised. Lets downstream dashboards distinguish
/// cluster benchmarks (via a system adapter) from the traditional single-node
/// `spiced` runs, and split the cluster results by query path (Flight SQL for
/// distributed accelerations vs HTTP `/v1/queries` for Ballista).
pub(crate) fn run_mode_attributes(
    common: &CommonArgs,
    dataset_args: &DatasetTestArgs,
) -> Vec<test_framework::opentelemetry::KeyValue> {
    use test_framework::opentelemetry::KeyValue;

    let mut attrs = Vec::with_capacity(4);

    let (mode, transport) = if common.is_system_adapter() {
        let transport = if dataset_args.distributed {
            "http_v1_queries"
        } else if dataset_args.http_clients {
            "http_v1_sql"
        } else {
            "flightsql"
        };
        ("cluster", transport)
    } else if common.is_external_instance() {
        ("external", "flightsql")
    } else {
        ("single_node", "flightsql")
    };

    attrs.push(KeyValue::new("mode", mode));
    attrs.push(KeyValue::new("query_transport", transport));

    if common.is_system_adapter() {
        attrs.push(KeyValue::new(
            "system_adapter_name",
            common.system_adapter_name.clone(),
        ));
        // Mirror any executor-count hint the user passed via
        // --system-adapter-param so dashboards can group runs by cluster size
        // without inspecting the spicepod or the adapter's reply.
        if let Some(replicas) = common
            .system_adapter_param
            .iter()
            .find(|(k, _)| k == "executor_replicas")
            .map(|(_, v)| v.clone())
        {
            attrs.push(KeyValue::new("cluster_executor_replicas", replicas));
        }
    }

    attrs
}

pub(crate) async fn load_app(args: &CommonArgs) -> anyhow::Result<App> {
    let mut spicepod = Spicepod::load_exact(args.spicepod_path.clone()).await?;

    // Resolve dependencies up-front from the original list, then strip them
    // before handing the spicepod to the builder — otherwise the App carries a
    // dangling `dependencies:` list that no longer matches what got loaded.
    let mut dependencies = Vec::new();
    if let Some(dependencies_root) = &args.spicepod_dependencies {
        for dependency in &spicepod.dependencies {
            dependencies.push(Spicepod::load(&dependencies_root.join(dependency.from())).await?);
        }
    }
    spicepod.dependencies = vec![];

    let mut app_builder = AppBuilder::new(spicepod.name.clone()).with_spicepod(spicepod);
    for dependent_spicepod in dependencies {
        app_builder = app_builder.with_spicepod_dependency(dependent_spicepod);
    }
    Ok(app_builder.build())
}

/// `text` with each `${ env:NAME }` replaced by `lookup(NAME)`. `spiced` reads
/// `runtime.state.location` as written, so testoperator resolves these there: a
/// CI spicepod scopes its state to the run with `${ env:GITHUB_RUN_ID }`. Any
/// other reference, or an unset or empty variable, is an error, never left in place.
fn resolve_env_references(
    text: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<String> {
    let mut resolved = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        resolved.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find('}')
            .ok_or_else(|| anyhow::anyhow!("unclosed `${{` in '{text}'"))?;
        let reference = after[..end].trim();
        let name = reference
            .strip_prefix("env:")
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "only `${{ env:NAME }}` references are resolved here, not `${{{reference}}}`"
                )
            })?;
        let value = lookup(name)
            .ok_or_else(|| anyhow::anyhow!("environment variable `{name}` is not set"))?;
        // An empty value would collapse the run's own prefix into one every run shares.
        anyhow::ensure!(
            !value.is_empty(),
            "environment variable `{name}` is set but empty"
        );
        resolved.push_str(&value);
        rest = &after[end + 1..];
    }
    resolved.push_str(rest);
    Ok(resolved)
}

pub(crate) async fn get_app_and_start_request(
    args: &CommonArgs,
) -> anyhow::Result<(App, StartRequest)> {
    // When metrics are disabled, no Telemetry is created, so METER_PROVIDER_ONCE
    // remains unset and all metric operations are no-ops.

    let app = load_app(args).await?;
    let start_request = start_request_from_app(args, app.clone()).await?;

    Ok((app, start_request))
}

pub(crate) async fn get_dataset_app_and_start_request(
    args: &DatasetTestArgs,
) -> anyhow::Result<(App, StartRequest)> {
    let app = prepare_dataset_app(args).await?;
    let start_request = start_request_from_app(&args.common, app.clone()).await?;

    Ok((app, start_request))
}

/// The app and start request an HTAP run starts `spiced` with: the spicepod
/// under its `--layout`. HTAP checks Spice's answers against the source
/// database itself, so it adds no reference datasets.
pub(crate) async fn get_htap_app_and_start_request(
    args: &DatasetTestArgs,
) -> anyhow::Result<(App, StartRequest)> {
    ensure_layout_applies(args)?;
    let mut app = load_app(&args.common).await?;
    apply_layout_option(args, &mut app)?;
    let start_request = start_request_from_app(&args.common, app.clone()).await?;
    Ok((app, start_request))
}

/// The app a dataset test starts `spiced` with: the spicepod, the
/// `__test_reference.*` clones `--validate` needs, and the `--layout`.
pub(crate) async fn prepare_dataset_app(args: &DatasetTestArgs) -> anyhow::Result<App> {
    let mut app = load_app(&args.common).await?;
    add_automatic_reference_datasets(args, &mut app).await?;
    apply_layout_option(args, &mut app)?;
    Ok(app)
}

/// Configure `--layout` on the app's accelerated datasets. The reference clones
/// added before it carry no acceleration, so the layout never reaches them.
fn apply_layout_option(args: &DatasetTestArgs, app: &mut App) -> anyhow::Result<()> {
    let Some(layout) = &args.layout else {
        return Ok(());
    };
    let query_set = args.load_query_set()?;
    let tables = benchmark_tables(&query_set).ok_or_else(|| {
        anyhow::anyhow!(
            "--layout needs a benchmark query set with layout keys (tpch, tpch[parameterized], tpcds, clickbench or chbench), not {query_set:?}"
        )
    })?;
    let applied = apply_layout(&mut app.datasets, tables, layout)?;
    // A layout run is a different test of the same spicepod: its own name keeps
    // its timings and plans out of the default layout's metric series and
    // snapshots.
    app.name = layout_test_name(&app.name, layout);
    println!(
        "Configured layout '{layout}' on {} accelerated datasets of '{}':",
        applied.len(),
        app.name
    );
    for dataset in &applied {
        println!("  {dataset}");
    }
    Ok(())
}

async fn start_request_from_app(args: &CommonArgs, app: App) -> anyhow::Result<StartRequest> {
    let mut spicepod = from_app(app);
    // `from_app` writes the newest spicepod version, which releases before 2.0
    // reject; `spiced` gets the version the spicepod file declares.
    spicepod.version = Spicepod::load_exact(args.spicepod_path.clone())
        .await?
        .version;
    if let Some(state) = spicepod.runtime.state.as_mut() {
        state.location = resolve_env_references(&state.location, |name| std::env::var(name).ok())
            .map_err(|e| {
            anyhow::anyhow!(
                "Failed to resolve `runtime.state.location` of '{}': {e}",
                spicepod.name
            )
        })?;
    }
    let mut start_request =
        StartRequest::new(args.spiced_path_buf(), spicepod)?.with_ports(args.spiced_ports());

    if let Some(ref data_dir) = args.data_dir {
        start_request = start_request.with_data_dir(data_dir.clone());
    }

    // If scrape_spiced_metrics is enabled, add --metrics flag to spiced
    if args.scrape_spiced_metrics {
        start_request = start_request
            .with_additional_args(vec!["--metrics".to_string(), "0.0.0.0:9090".to_string()]);
    }

    Ok(start_request)
}

pub(crate) async fn env_export(args: &CommonArgs) -> anyhow::Result<()> {
    let (_, mut start_request) = get_app_and_start_request(args).await?;

    start_request.prepare()?;
    let tempdir_path = start_request.get_tempdir_path();

    println!(
        "Exported spicepod environment to: {}",
        tempdir_path.to_string_lossy()
    );

    // Wait for input before exiting
    println!("Press Enter to exit...");
    std::io::stdin().read_line(&mut String::new())?;

    Ok(())
}

/// Create the appropriate query executor based on command-line arguments
///
/// This helper function centralizes the executor creation logic to avoid duplication
/// across different test commands (bench, throughput, load, query).
pub(crate) async fn create_query_executor(
    args: &DatasetTestArgs,
    spiced_instance: &test_framework::spiced::SpicedInstance,
) -> anyhow::Result<Box<dyn test_framework::execution::QueryExecutor>> {
    let executor: Box<dyn test_framework::execution::QueryExecutor> = if args.distributed {
        let http_client = spiced_instance.http_client()?;
        let base_url = spiced_instance.http_base_url().to_string();
        Box::new(test_framework::execution::DistributedExecutor::new(
            http_client,
            base_url,
        ))
    } else if args.http_clients {
        let http_client = spiced_instance.http_client()?;
        let base_url = spiced_instance.http_base_url().to_string();
        Box::new(test_framework::execution::HttpExecutor::new(
            http_client,
            base_url,
        ))
    } else {
        let spice_client = spiced_instance
            .spice_client(None, args.disable_caching)
            .await?;
        Box::new(test_framework::execution::FlightExecutor::new(
            std::sync::Arc::new(spice_client),
        ))
    };

    Ok(executor)
}

/// Build the per-worker executor list that realizes the requested connection
/// topology. The returned `Vec` has one entry per concurrent query thread, so
/// the test framework hands each worker exactly the connection it should use.
/// An empty `Vec` means the default shared mode, where callers fall back to the
/// single [`create_query_executor`] executor.
///
/// Three topologies are expressible:
/// * shared — every thread multiplexes one connection.
/// * `per-client` — one dedicated connection per thread.
/// * a fleet (`--clients`/`--connections-per-client`/`--queries-per-client`) —
///   `clients * connections_per_client` connections total, with each client's
///   threads confined to that client's own pool, the way an application
///   server's pool is private to its process. Flight only: sharing one executor
///   between threads is only a shared *connection* on a multiplexed HTTP/2
///   channel, so [`DatasetTestArgs::validate_fleet`] rejects a fleet over the
///   `reqwest`-backed executors.
///
/// Connections are established lazily on each worker's first query, so building
/// a large number up-front is cheap.
pub(crate) async fn create_client_executors(
    args: &DatasetTestArgs,
    spiced_instance: &test_framework::spiced::SpicedInstance,
    concurrency: usize,
) -> anyhow::Result<Vec<Box<dyn test_framework::execution::QueryExecutor>>> {
    use crate::args::ClientConnectionsArg;

    args.validate_fleet()?;

    if let Some(fleet) = args.fleet() {
        // Open every connection first, then map threads onto them. Cloning an
        // executor shares its connection; distinct entries are distinct
        // connections.
        let mut connections = Vec::with_capacity(fleet.total_connections());
        for _ in 0..fleet.total_connections() {
            connections.push(create_query_executor(args, spiced_instance).await?);
        }
        let mut per_worker = Vec::with_capacity(fleet.total_queries());
        for worker in 0..fleet.total_queries() {
            per_worker.push(connections[fleet.connection_for_worker(worker)].clone());
        }
        return Ok(per_worker);
    }

    match args.client_connections {
        ClientConnectionsArg::Shared => Ok(Vec::new()),
        ClientConnectionsArg::PerClient => {
            let mut executors = Vec::with_capacity(concurrency);
            for _ in 0..concurrency {
                executors.push(create_query_executor(args, spiced_instance).await?);
            }
            Ok(executors)
        }
    }
}

/// Print the connection topology a test is about to drive, so the log records
/// what was actually exercised rather than just a thread count.
pub(crate) fn announce_connection_topology(args: &DatasetTestArgs, concurrency: usize) {
    if let Some(fleet) = args.fleet() {
        println!(
            "Client fleet: {} clients x {} connections each = {} connections; \
             {} query threads each = {} concurrent queries",
            fleet.clients,
            fleet.connections_per_client,
            fleet.total_connections(),
            fleet.queries_per_client,
            fleet.total_queries(),
        );
        return;
    }
    if args.client_connections == crate::args::ClientConnectionsArg::PerClient {
        println!("Using a dedicated connection per client ({concurrency} clients)");
    }
}

/// Reject connection-topology flags on commands whose clients all share one
/// connection, rather than silently ignoring them.
pub(crate) fn ensure_shared_client_connections(
    args: &DatasetTestArgs,
    command: &str,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        args.client_connections == crate::args::ClientConnectionsArg::Shared
            && args.fleet().is_none(),
        "'{command}' does not support connection-topology flags \
         (--client-connections per-client, or --clients/--connections-per-client/\
         --queries-per-client); they apply to 'run throughput' and 'run load'"
    );
    Ok(())
}

/// The test name of `name`'s spicepod run under `layout`, following the spicepod
/// naming convention's test-variant suffix.
fn layout_test_name(name: &str, layout: &Layout) -> String {
    format!("{name}-layout[{layout}]")
}

/// `--layout` rewrites the spicepod testoperator starts `spiced` with, so it
/// cannot reach an instance testoperator does not start; refuse it there rather
/// than report results for a layout that was never configured.
pub(crate) fn ensure_layout_applies(args: &DatasetTestArgs) -> anyhow::Result<()> {
    anyhow::ensure!(
        args.layout.is_none()
            || !(args.common.is_system_adapter() || args.common.is_external_instance()),
        "--layout configures the spicepod testoperator starts spiced with, so it cannot apply to an external spiced instance or a system adapter; drop --layout, or let testoperator start spiced"
    );
    Ok(())
}

pub(crate) fn duration_millis_between(end: Instant, start: Instant) -> anyhow::Result<u64> {
    let duration = end
        .checked_duration_since(start)
        .ok_or_else(|| anyhow::anyhow!("End time was earlier than start time"))?;
    Ok(u64::try_from(duration.as_millis())?)
}

#[macro_export]
macro_rules! wait_test_and_memory {
    ($test:expr, $memory_token:expr, $memory_readings:expr) => {
        match $test.wait().await {
            Ok(test) => test,
            Err(e) => {
                if let Some(memory_readings) = $memory_readings {
                    observe_memory($memory_token, memory_readings).await?;
                }
                return Err(e);
            }
        }
    };
}

/// Process and display metrics from the spiced metrics scraper
///
/// # Arguments
/// * `scraper` - Optional metrics scraper to stop and process
/// * `emit_to_telemetry` - Whether to emit metrics to OpenTelemetry
/// * `attributes` - Optional attributes to attach to emitted metrics (e.g., test name)
///
/// # Returns
/// The collected `SpicedMetrics` if scraper was present, None otherwise
pub(crate) async fn process_spiced_metrics(
    scraper: Option<crate::spiced_metrics::MetricsScraper>,
    emit_to_telemetry: bool,
    attributes: &[test_framework::opentelemetry::KeyValue],
) -> Option<crate::spiced_metrics::SpicedMetrics> {
    let scraper = scraper?;

    match scraper.stop().await {
        Ok(metrics) => {
            println!("\n{}", vec!["="; 30].join(""));
            println!("Spiced Runtime Metrics:");
            println!("{}", vec!["="; 30].join(""));

            // Display and optionally emit key metrics
            // Note: Prometheus exporter appends _total to counter metrics
            if let Some(query_count) = metrics.get_counter_value("query_executions_total") {
                println!("Total Queries Executed: {query_count}");

                if emit_to_telemetry {
                    crate::metrics::SPICED_QUERY_COUNT.record(query_count, attributes);
                }
            }

            if let Some(cache_hits) = metrics.get_counter_value("results_cache_hits_total")
                && let Some(cache_requests) =
                    metrics.get_counter_value("results_cache_requests_total")
                && cache_requests > 0.0
            {
                let hit_rate = cache_hits / cache_requests;
                println!("Cache Hit Rate: {:.2}%", hit_rate * 100.0);

                if emit_to_telemetry {
                    crate::metrics::SPICED_CACHE_HIT_RATE.record(hit_rate, attributes);
                }
            }

            if let Some(active_conns) = metrics.get_gauge_max("query_active_count") {
                println!("Peak Active Connections: {active_conns}");

                if emit_to_telemetry {
                    crate::metrics::SPICED_ACTIVE_CONNECTIONS.record(active_conns, attributes);
                }
            }

            println!("{}", vec!["="; 30].join(""));
            Some(metrics)
        }
        Err(e) => {
            println!("Warning: Failed to collect spiced metrics: {e}");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use clap::Parser;
    use test_framework::{
        gh_utils::map_numbers_to_strings, spicepod::component::dataset::Dataset,
        utils::scan_directory_for_yamls,
    };

    use super::*;
    use crate::args::dispatch::DispatchTestFile;

    #[test]
    fn resolves_env_references_and_refuses_anything_else() {
        let lookup = |name: &str| match name {
            "RUN" => Some("42".to_string()),
            "ATTEMPT" => Some("1".to_string()),
            "EMPTY" => Some(String::new()),
            _ => None,
        };
        assert_eq!(
            resolve_env_references("s3://b/state/${env:RUN}-${env:ATTEMPT}/", lookup)
                .expect("resolves"),
            "s3://b/state/42-1/"
        );
        assert_eq!(
            resolve_env_references("s3://b/state/${env:RUN}/", lookup).expect("resolves"),
            "s3://b/state/42/"
        );
        assert_eq!(
            resolve_env_references("s3://b/${ env:RUN }/${env: RUN}", lookup).expect("resolves"),
            "s3://b/42/42"
        );
        assert_eq!(
            resolve_env_references("file:///tmp/state", lookup).expect("no references"),
            "file:///tmp/state"
        );
        for (text, error) in [
            (
                "s3://b/${env:MISSING}/",
                "environment variable `MISSING` is not set",
            ),
            (
                "s3://b/${env:EMPTY}/",
                "environment variable `EMPTY` is set but empty",
            ),
            (
                "s3://b/${secrets:RUN}/",
                "only `${ env:NAME }` references are resolved here, not `${secrets:RUN}`",
            ),
            (
                "s3://b/${env:}/",
                "only `${ env:NAME }` references are resolved here, not `${env:}`",
            ),
            ("s3://b/${env:RUN", "unclosed `${` in 's3://b/${env:RUN'"),
        ] {
            let err = resolve_env_references(text, lookup).expect_err(text);
            assert_eq!(err.to_string(), error, "{text}");
        }
    }

    fn validation_args(query_set: &str) -> DatasetTestArgs {
        validation_args_at_scale(query_set, "100")
    }

    fn validation_args_at_scale(query_set: &str, scale_factor: &str) -> DatasetTestArgs {
        DatasetTestArgs::parse_from([
            "testoperator",
            "--query-set",
            query_set,
            "--validate",
            "--scale-factor",
            scale_factor,
        ])
    }

    async fn validation_context(query_set_name: &str) -> (DatasetTestArgs, QuerySet, Vec<Query>) {
        let args = validation_args(query_set_name);
        let query_set = args.load_query_set().expect("should load query set");
        let queries = benchmark_queries(&args, &query_set)
            .await
            .expect("should load benchmark queries");

        (args, query_set, queries)
    }

    fn add_unqualified_datasets(app: &mut App, table_names: &BTreeSet<String>) {
        for table_name in table_names {
            app.datasets.push(Dataset::new(
                format!("s3://bucket/{table_name}.parquet"),
                table_name.as_str(),
            ));
        }
    }

    #[tokio::test]
    async fn automatic_reference_datasets_clone_base_datasets() {
        let (args, _, queries) = validation_context("tpch").await;
        let table_names = reference_table_names(&queries);

        let mut app = App::default();
        add_unqualified_datasets(&mut app, &table_names);
        app.datasets.push(Dataset::new(
            "s3://bucket/lineitem.parquet",
            "existing.lineitem",
        ));

        add_automatic_reference_datasets(&args, &mut app)
            .await
            .expect("should add reference datasets");

        assert!(
            app.datasets
                .iter()
                .any(|dataset| dataset.name == "__test_reference.customer")
        );
        assert!(
            app.datasets
                .iter()
                .all(|dataset| dataset.name != "__test_reference.existing.lineitem")
        );
    }

    #[tokio::test]
    async fn tpcds_validate_without_reference_is_an_error() {
        let (args, query_set, _) = validation_context("tpcds").await;
        let err = ensure_validation_oracle(&args, &query_set, None, false)
            .expect_err("tpcds --validate with no reference must fail closed");
        let message = err.to_string();
        assert!(
            message.contains("no result oracle"),
            "error must name the missing oracle: {message}"
        );
        assert!(
            message.contains("__test_reference"),
            "error must name the reference schema to inject: {message}"
        );
    }

    #[tokio::test]
    async fn tpcds_validate_with_reference_schema_is_ok() {
        let (args, query_set, _) = validation_context("tpcds").await;
        ensure_validation_oracle(&args, &query_set, Some("__test_reference"), false)
            .expect("a resolved reference schema is a TPC-DS oracle");
    }

    #[tokio::test]
    async fn tpch_sf1_validate_without_reference_is_ok() {
        let args = validation_args_at_scale("tpch", "1");
        let query_set = args.load_query_set().expect("should load query set");
        ensure_validation_oracle(&args, &query_set, None, false)
            .expect("TPC-H SF-1 has static answers");
    }

    #[tokio::test]
    async fn tpch_sf100_validate_without_reference_is_an_error() {
        let (args, query_set, _) = validation_context("tpch").await;
        let err = ensure_validation_oracle(&args, &query_set, None, false)
            .expect_err("TPC-H SF-100 has no static answers");
        assert!(
            err.to_string().contains("no result oracle"),
            "error must name the missing oracle: {err}"
        );
    }

    #[tokio::test]
    async fn automatic_tpcds_reference_datasets_can_be_generated() {
        let (args, query_set, queries) = validation_context("tpcds").await;
        let table_names = reference_table_names(&queries);
        assert!(table_names.contains("store_sales"));

        let mut app = App::default();
        add_unqualified_datasets(&mut app, &table_names);

        assert_eq!(
            validation_reference_schema(&args, &app, &query_set, &queries, false),
            None
        );

        add_automatic_reference_datasets(&args, &mut app)
            .await
            .expect("should add TPC-DS reference datasets");

        assert!(
            app.datasets
                .iter()
                .any(|dataset| dataset.name == "__test_reference.store_sales")
        );
        assert_eq!(
            validation_reference_schema(&args, &app, &query_set, &queries, false),
            Some("__test_reference".to_string())
        );

        ensure_validation_oracle(&args, &query_set, Some("__test_reference"), false)
            .expect("generated TPC-DS references are an oracle");
    }

    #[tokio::test]
    async fn existing_tpcds_reference_schema_is_detected() {
        let (args, query_set, queries) = validation_context("tpcds").await;
        let table_names = reference_table_names(&queries);
        assert!(table_names.contains("store_sales"));
        assert!(!table_names.contains("customer_total_return"));

        let mut app = App::default();

        for table_name in &table_names {
            app.datasets.push(Dataset::new(
                format!("s3://bucket/{table_name}.parquet"),
                format!("arrow.{table_name}"),
            ));
        }

        assert_eq!(
            validation_reference_schema(&args, &app, &query_set, &queries, false),
            Some("arrow".to_string())
        );

        add_automatic_reference_datasets(&args, &mut app)
            .await
            .expect("should not add generated references");

        assert!(
            app.datasets
                .iter()
                .all(|dataset| !dataset.name.starts_with("__test_reference."))
        );
    }

    #[tokio::test]
    async fn clickbench_reference_datasets_use_query_table_names() {
        let (args, _, queries) = validation_context("clickbench").await;
        let table_names = reference_table_names(&queries);
        assert!(table_names.contains("hits"));
        assert!(!table_names.contains("hits_delayed"));

        let mut app = App::default();
        app.datasets
            .push(Dataset::new("s3://bucket/hits.parquet", "hits"));

        add_automatic_reference_datasets(&args, &mut app)
            .await
            .expect("should add reference datasets");

        assert!(
            app.datasets
                .iter()
                .any(|dataset| dataset.name == "__test_reference.hits")
        );
    }

    #[tokio::test]
    async fn chbench_reference_datasets_can_be_generated() {
        let (args, query_set, queries) = validation_context("chbench").await;
        let table_names = reference_table_names(&queries);
        assert!(table_names.contains("order_line"));
        assert!(!table_names.contains("revenue0"));

        let mut app = App::default();
        add_unqualified_datasets(&mut app, &table_names);

        assert_eq!(
            validation_reference_schema(&args, &app, &query_set, &queries, false),
            None
        );

        add_automatic_reference_datasets(&args, &mut app)
            .await
            .expect("should add CH-benCH reference datasets");

        assert!(
            app.datasets
                .iter()
                .any(|dataset| dataset.name == "__test_reference.order_line")
        );
        assert_eq!(
            validation_reference_schema(&args, &app, &query_set, &queries, false),
            Some("__test_reference".to_string())
        );
    }

    /// Scale factor 1 benchmarks that keep an explicit `validate_results: false`,
    /// each with its reason in its dispatch file:
    ///
    /// - `glue[csv]` and `iceberg[hadoop]`: TPC-H Q6 returns a wrong answer. Both
    ///   sources type `l_discount` as a double, and Spice types the literal
    ///   `0.06 + 0.01` as a `Float64` just below 0.07, so Q6's `BETWEEN` drops
    ///   every row at 0.07.
    /// - `mssql`, `mssql[catalog]` and `odbc[athena]`: their TPC-H tables hold
    ///   different text columns than the parquet the TPC-H answer files were
    ///   computed from, so no answer file is their oracle.
    /// - The TPC-H sources that hold `DuckDB` 1.x data — Glue, Spice Cloud,
    ///   Snowflake and `BigQuery`: `DuckDB` 1.x writes
    ///   different free-text columns than `dbgen`, so Q2, Q10, Q13 and Q20 cannot
    ///   match the answer files.
    ///
    /// - The two `ClickBench` arms whose acceleration holds only part of the
    ///   source, because a runner cannot hold all of it: their `refresh_sql` keeps
    ///   a subset, while the `__test_reference.*` clone drops acceleration and
    ///   reads every row, so it answers a different question. A `LIMIT` subset
    ///   also keeps unspecified rows, so no reference could be built for it.
    ///
    /// Every other scale factor 1 TPC-H, TPC-DS and `ClickBench` dispatch must
    /// validate against an oracle.
    const BENCH_DISPATCHES_THAT_SKIP_RESULT_VALIDATION: &[&str] = &[
        "clickbench/sf1/accelerated/s3[parquet]-cayenne[file]-partitioned.yaml",
        "clickbench/sf1/accelerated/s3[parquet]-cayenne[memory].yaml",
        "tpch/sf1/federated/adbc[bigquery].yaml",
        "tpch/sf1/federated/glue[catalog].yaml",
        "tpch/sf1/federated/glue[csv].yaml",
        "tpch/sf1/federated/glue[parquet].yaml",
        "tpch/sf1/federated/iceberg[hadoop].yaml",
        "tpch/sf1/federated/mssql.yaml",
        "tpch/sf1/federated/mssql[catalog].yaml",
        "tpch/sf1/federated/odbc[athena].yaml",
        "tpch/sf1/federated/snowflake[catalog].yaml",
        "tpch/sf1/federated/spicecloud.yaml",
        "tpch/sf1/federated/spicecloud[catalog].yaml",
    ];

    /// rustc `--test` names this module's tests `commands::tests::<fn>`.
    /// nextest's `test(=…)` matches that string exactly, so the leaf name
    /// selects nothing and `make nextest` would stay green after a dispatch
    /// dropped validation.
    fn oracle_dispatch_guard_rustc_test_name() -> String {
        format!(
            "{}::benchmark_dispatches_validate_results_against_an_oracle",
            module_path!()
                .strip_prefix(concat!(env!("CARGO_PKG_NAME"), "::"))
                .expect("unit-test module_path starts with the crate name")
        )
    }

    fn makefile_nextest_filter() -> String {
        let makefile =
            std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Makefile"))
                .expect("should read the repository Makefile");
        makefile
            .lines()
            .find(|line| line.starts_with("NEXTEST_FILTER :="))
            .expect("Makefile should define NEXTEST_FILTER")
            .to_string()
    }

    #[test]
    fn nextest_filter_selects_the_oracle_dispatch_guard_by_its_rustc_name() {
        let rustc_test_name = oracle_dispatch_guard_rustc_test_name();
        assert_eq!(
            rustc_test_name,
            "commands::tests::benchmark_dispatches_validate_results_against_an_oracle",
            "this function's rustc --test name is what nextest's test(=…) must match"
        );
        let filter = makefile_nextest_filter();
        let needle = format!("test(={rustc_test_name})");
        assert!(
            filter.contains(&needle),
            "NEXTEST_FILTER must select the oracle dispatch guard with `{needle}`; a leaf-only test(=…) matches no test. filter={filter}"
        );
    }

    /// Whether `testoperator_run_bench.yml` starts a local `PostgreSQL` whose
    /// version `postgres_version` sets: its `postgres_tpch` service (the
    /// condition on that service's image), or the CH-benCH source.
    fn reads_the_local_postgres_source(
        query_set: &str,
        scale_factor: &str,
        spicepod: &str,
    ) -> bool {
        query_set == "chbench"
            || (spicepod.contains("postgres")
                && !spicepod.contains("ducklake")
                && (query_set.starts_with("tpch") || query_set == "tpcds")
                && (scale_factor == "1" || scale_factor == "10"))
    }

    /// Every CH-benCH HTAP dispatch config names source versions its source
    /// lists, so a weekly source-version run cannot start an unsupported or
    /// retired server.
    #[test]
    fn htap_dispatches_expand_to_listed_source_versions() {
        let dispatch_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("dispatch/chbench");
        let mut runs = 0;
        for dispatch_path in
            scan_directory_for_yamls(&dispatch_root).expect("should scan the dispatch directory")
        {
            let dispatch_file =
                std::fs::File::open(&dispatch_path).expect("should open the dispatch file");
            let dispatch: DispatchTestFile =
                yaml::from_reader(dispatch_file).expect("should parse the dispatch file");
            for htap in &dispatch.tests.htap {
                runs += htap
                    .expand_runs()
                    .unwrap_or_else(|e| panic!("{}: {e}", dispatch_path.display()))
                    .len();
            }
        }
        assert!(runs > 0, "should find CH-benCH HTAP dispatches");
    }

    /// Every scale factor 1 TPC-H, TPC-DS, `ClickBench` and CH-benCH benchmark
    /// dispatch validates its results against an oracle it can actually resolve,
    /// except those in `BENCH_DISPATCHES_THAT_SKIP_RESULT_VALIDATION`. Benchmarks
    /// at larger scale factors measure performance and leave `validate_results`
    /// unset.
    ///
    /// Each `bench` entry is resolved the way `testoperator_run_bench.yml` runs
    /// it — the inputs `testoperator dispatch` sends (one run per layout and
    /// `PostgreSQL` line it expands to), the spicepod under
    /// `test/spicepods/<query set>/sf<scale factor>/` (`test/spicepods/chbench/`
    /// for CH-benCH), `spiced` started by testoperator — through the same calls a
    /// run makes before its first query, layout included.
    /// `--validate` stops a run that has no oracle, so a dispatch that could not
    /// be validated fails here instead of in the scheduled run.
    #[tokio::test]
    async fn benchmark_dispatches_validate_results_against_an_oracle() {
        nextest_filter_selects_the_oracle_dispatch_guard_by_its_rustc_name();
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let dispatch_root = repo_root.join("tools/testoperator/dispatch");
        let mut checked = 0;
        let mut seen_opt_outs = BTreeSet::new();
        for query_set_directory in ["tpch", "tpcds", "clickbench", "chbench"] {
            let dispatch_directory = dispatch_root.join(query_set_directory);
            for dispatch_path in scan_directory_for_yamls(&dispatch_directory)
                .expect("should scan the dispatch directory")
            {
                let dispatch_file =
                    std::fs::File::open(&dispatch_path).expect("should open the dispatch file");
                let dispatch: DispatchTestFile =
                    yaml::from_reader(dispatch_file).expect("should parse the dispatch file");
                let relative = dispatch_path
                    .strip_prefix(&dispatch_root)
                    .expect("dispatch file is under the dispatch directory")
                    .to_string_lossy()
                    .replace('\\', "/");
                if BENCH_DISPATCHES_THAT_SKIP_RESULT_VALIDATION.contains(&relative.as_str()) {
                    seen_opt_outs.insert(relative);
                    for bench in &dispatch.tests.bench {
                        let dispatch_name = dispatch_path.display();
                        assert_eq!(
                            bench.validate_results,
                            Some(false),
                            "{dispatch_name} is opted out of result validation for the reason in its dispatch file; keep `validate_results: false`"
                        );
                        checked += 1;
                    }
                    continue;
                }
                for throughput in &dispatch.tests.throughput {
                    throughput
                        .ensure_only_bench_settings_unset("throughput")
                        .unwrap_or_else(|e| panic!("{}: {e}", dispatch_path.display()));
                }
                for load in &dispatch.tests.load {
                    load.bench_args
                        .ensure_only_bench_settings_unset("load")
                        .unwrap_or_else(|e| panic!("{}: {e}", dispatch_path.display()));
                }
                let runs = dispatch
                    .tests
                    .bench
                    .iter()
                    .flat_map(|bench| {
                        bench
                            .expand_runs()
                            .unwrap_or_else(|e| panic!("{}: {e}", dispatch_path.display()))
                    })
                    .collect::<Vec<_>>();
                for bench in &runs {
                    let dispatch_name = dispatch_path.display();

                    // The workflow inputs, exactly as `testoperator dispatch` sends them.
                    let inputs = map_numbers_to_strings(
                        serde_json::to_value(bench).expect("should serialize the bench inputs"),
                    );
                    let query_set = inputs["query_set"]
                        .as_str()
                        .expect("query_set should serialize as a string");
                    let scale_factor = inputs["scale_factor"].as_str().unwrap_or("1");
                    if scale_factor != "1" {
                        assert_eq!(
                            bench.validate_results, None,
                            "{dispatch_name} benchmarks scale factor {scale_factor}, which measures performance; results are validated at scale factor 1, so leave `validate_results` unset"
                        );
                        checked += 1;
                        continue;
                    }
                    assert_eq!(
                        bench.validate_results,
                        Some(true),
                        "{dispatch_name} must set `validate_results: true` on its scale factor 1 bench test"
                    );
                    if bench.postgres_version.is_some() {
                        assert!(
                            reads_the_local_postgres_source(
                                query_set,
                                scale_factor,
                                &bench.spicepod_path.to_string_lossy()
                            ),
                            "{dispatch_name} sets `postgres_version`, but testoperator_run_bench.yml starts its local postgres_tpch service only for a `postgres` spicepod (not DuckLake) on TPC-H or TPC-DS at scale factor 1 or 10, so the version would not apply"
                        );
                    }
                    // testoperator_run_bench.yml's path: CH-benCH spicepods carry no
                    // scale-factor directory, since the scale factor sets the source.
                    let spicepod_path = if query_set == "chbench" {
                        repo_root
                            .join("test/spicepods/chbench")
                            .join(&bench.spicepod_path)
                    } else {
                        repo_root
                            .join("test/spicepods")
                            .join(query_set.split('[').next().unwrap_or(query_set))
                            .join(format!("sf{scale_factor}"))
                            .join(&bench.spicepod_path)
                    };
                    let spicepod_path = spicepod_path.to_string_lossy();

                    let mut command_line = vec![
                        "testoperator",
                        "--spicepod-path",
                        spicepod_path.as_ref(),
                        "--query-set",
                        query_set,
                        "--scale-factor",
                        scale_factor,
                        "--validate",
                    ];
                    if let Some(query_overrides) = inputs["query_overrides"].as_str() {
                        command_line.extend(["--query-overrides", query_overrides]);
                    }
                    if let Some(layout) = inputs["layout"].as_str() {
                        command_line.extend(["--layout", layout]);
                    }
                    let args = DatasetTestArgs::try_parse_from(command_line).unwrap_or_else(|e| {
                        panic!("{dispatch_name} should translate to testoperator arguments: {e}")
                    });

                    let app = prepare_dataset_app(&args).await.unwrap_or_else(|e| {
                        panic!("{dispatch_name} should load its spicepod, add its reference datasets and configure its layout: {e:#}")
                    });
                    if let Err(e) =
                        build_test_with_validation(&args, &app, NotStarted::new(), None).await
                    {
                        panic!("{dispatch_name} cannot validate its results: {e}");
                    }
                    checked += 1;
                }
            }
        }
        assert_eq!(
            seen_opt_outs,
            BENCH_DISPATCHES_THAT_SKIP_RESULT_VALIDATION
                .iter()
                .map(|path| (*path).to_string())
                .collect::<BTreeSet<_>>(),
            "every listed result-validation opt-out must exist as a dispatch file"
        );
        assert!(
            checked > 0,
            "should find TPC-H, TPC-DS and ClickBench benchmark dispatches"
        );
    }
}
