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

use std::path::PathBuf;

use clap::{ArgAction, Parser, Subcommand};
use test_framework::spiced::SpicedPorts;

mod runs;
pub use runs::{BenchArgs, DurationArgs, Runs, ThroughputArgs};

mod dataset;
pub use dataset::{
    ClientConnectionsArg, DataConsistencyArgs, DatasetTestArgs, LoadTestArgs, SourceType,
};

#[cfg(feature = "append")]
mod append;
#[cfg(feature = "append")]
pub use append::AppendTestArgs;

pub mod dispatch;
use dispatch::DispatchArgs;

mod search;
pub use search::SearchTestArgs;
pub(crate) use search::SqlPipelineArg;

mod text_to_sql;
pub use text_to_sql::TextToSqlArgs;

mod schema;
pub use schema::SchemaTestArgs;

mod cold_start;
pub use cold_start::ColdStartArgs;

mod htap;
pub use htap::HtapArgs;

mod streaming;
pub use streaming::{StreamingDynamodbArgs, StreamingDynamodbCorrectnessArgs};

#[derive(Subcommand)]
pub enum Commands {
    /// Run a test
    #[command(subcommand)]
    Run(TestCommands),
    /// Export the spicepod environment that would run for a test
    #[command(subcommand)]
    Export(TestCommands),
    /// Dispatch a number of tests in GitHub Actions
    Dispatch(DispatchArgs),
    /// Run scenario scripts: YAML files that start their sources and spiced,
    /// change things while it runs, and check every answer against an oracle
    /// (see tools/spicescript/README.md). Unix only.
    #[cfg(unix)]
    Script(spicescript::Args),
    /// Start a script's `rustfs` object store, optionally behind its latency
    /// proxy, print the `S3_*` variables a spicepod reads to reach it, and
    /// serve until interrupted. Unix only.
    #[cfg(unix)]
    ObjectStore(spicescript::ObjectStoreArgs),
}

#[derive(Subcommand)]
pub enum TestCommands {
    /// Run a throughput test
    Throughput(ThroughputArgs),
    /// Run an extended load test
    Load(LoadTestArgs),
    /// Run a single-run benchmark
    Bench(BenchArgs),
    /// Measure how long a fresh spiced takes to load its accelerations and report ready
    ColdStart(ColdStartArgs),
    /// Run a data consistency test
    DataConsistency(DataConsistencyArgs),
    #[cfg(feature = "append")]
    Append(AppendTestArgs),
    Search(SearchTestArgs),
    /// Execute benchmark queries against a pre-existing spiced instance
    Query(BenchArgs),
    /// Run a text-to-sql test
    TextToSql(TextToSqlArgs),
    /// Run a streaming ingestion performance benchmark for `DynamoDB` Streams
    StreamingDynamodb(StreamingDynamodbArgs),
    /// Run a streaming `DynamoDB` data correctness test (multi-round CDC verification)
    StreamingDynamodbCorrectness(StreamingDynamodbCorrectnessArgs),
    /// Validate catalog connector schema discovery via `information_schema`
    Schema(SchemaTestArgs),
    /// Run an HTAP test: concurrent TPC-C OLTP workload + CH-benCH analytical queries
    Htap(HtapArgs),
}

/// Arguments Common to all [`TestCommands`].
#[derive(Parser, Debug, Clone)]
pub struct CommonArgs {
    /// Path to the spicepod.yaml file
    #[arg(short('p'), long, default_value = "spicepod.yaml")]
    pub(crate) spicepod_path: PathBuf,

    #[arg(short('z'), long)]
    pub(crate) spicepod_dependencies: Option<PathBuf>,

    /// Path to the spiced binary, or URL to an already-running spiced instance's Flight endpoint
    /// (e.g., `http://localhost:50051` to connect to an external instance)
    #[arg(short, long, default_value = "spiced")]
    pub(crate) spiced_path: String,

    /// The port the spawned spiced serves HTTP on, so that several runs can share one host.
    /// Defaults to the spiced default (8090).
    #[arg(long)]
    pub(crate) spiced_http_port: Option<u16>,

    /// The port the spawned spiced serves Arrow Flight on, so that several runs can share one
    /// host. Defaults to the spiced default (50051).
    #[arg(long)]
    pub(crate) spiced_flight_port: Option<u16>,

    /// The number of seconds to wait for the spiced instance to become ready
    #[arg(long, default_value = "30")]
    pub(crate) ready_wait: u64,

    /// Whether to disable progress bars, for CI or non-interactive environments
    #[arg(long)]
    pub(crate) disable_progress_bars: bool,

    /// Address testoperator serves its own `/health` and `/v1/ready` on, so a
    /// harness watching the run can tell "seeding the source" from "applying
    /// load" from "wedged" (see `src/probe.rs`). `off` (or an empty value)
    /// disables them. Loopback by default: they are unauthenticated, and the
    /// harness that reads them runs on this host.
    ///
    /// Served by `run htap` — the command long-lived enough to be worth
    /// watching, and the only one whose phases are reported today.
    #[arg(long, env = "TESTOPERATOR_HEALTH_LISTEN", default_value = crate::probe::DEFAULT_LISTEN)]
    pub(crate) health_listen: String,

    /// An optional data directory, to symlink into the spiced instance
    #[arg(short, long)]
    pub(crate) data_dir: Option<PathBuf>,

    /// Whether to enable metrics collection
    #[arg(long)]
    pub(crate) metrics: bool,

    /// Whether to enable scraping spiced metrics (automatically enables --metrics for spiced)
    #[arg(long)]
    pub(crate) scrape_spiced_metrics: bool,

    /// OTLP metrics collector endpoint (HTTP or gRPC). If unset, falls back to Arrow telemetry.
    #[arg(long)]
    pub(crate) otlp_endpoint: Option<String>,

    /// Additional OTLP headers in key=value form. Can be repeated.
    #[arg(long, value_parser = parse_key_val, action = ArgAction::Append, requires = "otlp_endpoint", value_name = "KEY=VALUE")]
    pub(crate) otlp_header: Vec<(String, String)>,

    /// Logical name for the system adapter connection. Surfaced as a metric
    /// attribute and to the adapter via setup metadata.
    #[arg(long, default_value = "system_adapter", env = "SYSTEM_ADAPTER")]
    pub(crate) system_adapter_name: String,

    /// Command to run for a stdio JSON-RPC system adapter. When set, testoperator
    /// acquires its SUT through the adapter's `setup()` response instead of spawning
    /// a local spiced or connecting via `--spiced-path`. Mutually exclusive with
    /// `--system-adapter-http-url`.
    #[arg(long, group = "system_adapter_option")]
    pub(crate) system_adapter_stdio_cmd: Option<String>,

    /// Space-delimited argument string passed to the stdio system adapter command.
    #[arg(long, requires = "system_adapter_stdio_cmd")]
    pub(crate) system_adapter_stdio_args: Option<String>,

    /// HTTP URL for a remote JSON-RPC system adapter.
    #[arg(
        long,
        conflicts_with = "system_adapter_stdio_cmd",
        group = "system_adapter_option"
    )]
    pub(crate) system_adapter_http_url: Option<String>,

    /// Additional system adapter parameters in key=value form. Forwarded to the
    /// adapter inside the `setup()` metadata map. Can be repeated.
    #[arg(long, value_parser = parse_key_val, action = ArgAction::Append, value_name = "KEY=VALUE", requires = "system_adapter_option")]
    pub(crate) system_adapter_param: Vec<(String, String)>,

    /// Environment variables for stdio system adapter in key=value form. Can be
    /// repeated. Only applies when --system-adapter-stdio-cmd is set.
    #[arg(long, value_parser = parse_key_val, action = ArgAction::Append, value_name = "KEY=VALUE", requires = "system_adapter_stdio_cmd")]
    pub(crate) system_adapter_env: Vec<(String, String)>,
}

impl CommonArgs {
    /// Check if `spiced_path` is a URL to an external instance
    #[must_use]
    pub fn is_external_instance(&self) -> bool {
        self.spiced_path.starts_with("http://") || self.spiced_path.starts_with("https://")
    }

    /// Check whether a system adapter has been configured to acquire the SUT.
    ///
    /// When true, testoperator drives `setup()` / `teardown()` over JSON-RPC and
    /// uses the returned Flight URL instead of spawning a local spiced or honoring
    /// `--spiced-path`.
    #[must_use]
    pub fn is_system_adapter(&self) -> bool {
        self.system_adapter_stdio_cmd.is_some() || self.system_adapter_http_url.is_some()
    }

    /// Get the spiced path as a `PathBuf` (only valid when not an external instance)
    #[must_use]
    pub fn spiced_path_buf(&self) -> PathBuf {
        PathBuf::from(&self.spiced_path)
    }

    /// The ports a spawned spiced listens on.
    #[must_use]
    pub fn spiced_ports(&self) -> SpicedPorts {
        SpicedPorts {
            http: self.spiced_http_port,
            flight: self.spiced_flight_port,
        }
    }
}

fn parse_key_val(s: &str) -> Result<(String, String), String> {
    let pos = s
        .find('=')
        .ok_or_else(|| "expected KEY=VALUE formatted header".to_string())?;
    Ok((s[..pos].to_string(), s[pos + 1..].to_string()))
}
