/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Test harness for Spice cluster (scheduler + executor) integration tests.
//!
//! # Usage
//!
//! ```rust
//! let harness = ClusterHarness::builder()
//!     .scheduler(scheduler_app)
//!     .executors(2)
//!     .start()
//!     .await?;
//!
//! harness.wait_for_executors(Duration::from_secs(15)).await?;
//! sleep(Duration::from_secs(5)).await; // wait for acceleration
//!
//! let results = harness.query("SELECT * FROM my_table ORDER BY id").await?;
//! insta::assert_snapshot!(pretty_format(&results));
//!
//! let plan = harness.explain("SELECT * FROM my_table ORDER BY id").await?;
//! insta::assert_snapshot!(pretty_format(&plan));
//!
//! harness.shutdown().await;
//! ```
//!
//! Each `ClusterHarness` automatically:
//! - Initialises a per-harness PKI (CA + per-node mTLS certs)
//! - Allocates unique, non-overlapping ports for every node
//! - Starts each node's servers and waits until they are ready

use app::{App, AppBuilder};
use arrow::array::RecordBatch;
use ballista_scheduler::state::executor_manager::ExecutorManager;
use futures::TryStreamExt;
use runtime::Runtime;
use runtime::cluster::ExecutorRegistry;
use runtime::cluster::ResolvedClusterConfig;
use runtime::config::{ClusterConfig, Config, Role};
use runtime::datafusion::query::QueryBuilder;
use runtime::{Result as RuntimeResult, auth::EndpointAuth};
use rustls::crypto::{CryptoProvider, aws_lc_rs};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener};
use std::sync::Arc;
use std::time::Duration;
use test_framework::pki::init_pki;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

// ---------------------------------------------------------------------------
// Port allocation
// ---------------------------------------------------------------------------

/// Allocate `n` free TCP ports on localhost.
///
/// Binds to port 0, reads back the OS-assigned port, then drops the listener.
/// There is an inherent time-of-check to time-of-us race, but in practice this is safe for local
/// integration tests where no other process is racing for the same ports.
fn allocate_ports(n: usize) -> Vec<u16> {
    let listeners: Vec<TcpListener> = (0..n)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("failed to bind to port 0"))
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().expect("no local addr").port())
        .collect();
    drop(listeners);
    ports
}

// ---------------------------------------------------------------------------
// Node ports
// ---------------------------------------------------------------------------

/// The three ports each cluster node needs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NodePorts {
    http: u16,
    flight: u16,
    cluster: u16,
}

impl NodePorts {
    pub(crate) fn allocate() -> Self {
        let ports = allocate_ports(3);
        Self {
            http: ports[0],
            flight: ports[1],
            cluster: ports[2],
        }
    }

    pub(crate) fn http_addr(self) -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.http))
    }

    pub(crate) fn flight_addr(self) -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.flight))
    }

    pub(crate) fn cluster_addr(self) -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.cluster))
    }

    pub(crate) fn cluster_advertise(self) -> String {
        format!("127.0.0.1:{}", self.cluster)
    }
}

// ---------------------------------------------------------------------------
// ClusterHarness
// ---------------------------------------------------------------------------

/// A running Spice cluster (scheduler + N executors) for integration tests.
///
/// Drop aborts background server handles. Call [`shutdown`](ClusterHarness::shutdown)
/// for an orderly teardown that waits for runtimes to stop.
pub struct ClusterHarness {
    /// The scheduler runtime.
    pub scheduler: Arc<Runtime>,
    /// All executor runtimes, in the order they were added.
    pub executors: Vec<Arc<Runtime>>,
    /// Background server handles — aborted on drop.
    handles: Vec<JoinHandle<RuntimeResult<()>>>,
    executor_manager: ExecutorManager,
    /// Executor registry for checking flight SQL client readiness.
    executor_registry: Option<Arc<ExecutorRegistry>>,
    /// PKI infrastructure for creating new executor certs (late-join support).
    pki: Option<test_framework::pki::PkiConfig>,
    /// Scheduler's cluster advertise address.
    scheduler_cluster_addr: String,
    /// Keep the temp directory alive for the harness lifetime.
    _tempdir: Arc<tempfile::TempDir>,
    /// Counter for naming dynamically added executors.
    next_executor_index: usize,
}

impl Drop for ClusterHarness {
    fn drop(&mut self) {
        for h in &self.handles {
            h.abort();
        }
    }
}

impl ClusterHarness {
    /// Start building a harness.
    pub fn builder() -> ClusterHarnessBuilder {
        ClusterHarnessBuilder::new()
    }

    /// The `host:port` the scheduler serves its internal cluster port at, as
    /// another node connects to it.
    #[must_use]
    pub fn scheduler_cluster_address(&self) -> &str {
        &self.scheduler_cluster_addr
    }

    /// The cluster PKI the harness issues node certificates from, so a test can
    /// mint one node's identity and connect as it. `None` on a `without_mtls`
    /// harness.
    #[must_use]
    pub fn cluster_pki(&self) -> Option<&test_framework::pki::PkiConfig> {
        self.pki.as_ref()
    }

    /// The scheduler's executor registry, which records who is registered.
    #[must_use]
    pub fn scheduler_executor_registry(&self) -> Option<&Arc<ExecutorRegistry>> {
        self.executor_registry.as_ref()
    }

    /// Block until exactly `n` executors have registered with the scheduler,
    /// or return an error after `timeout`.
    pub async fn wait_for_executors(&self, timeout: Duration) -> Result<(), anyhow::Error> {
        self.wait_until_executor_count(self.executors.len(), timeout)
            .await
    }

    /// Per-executor partition counts for `table`, read from the scheduler's
    /// authoritative accelerations partition store. Keyed by executor id; the
    /// value is how many of the table's partitions that executor owns.
    ///
    /// Returns an empty map if the scheduler has no executor registry or has no
    /// cached partition metadata for the table yet.
    #[must_use]
    pub fn partition_owner_counts(&self, table: &str) -> std::collections::HashMap<String, usize> {
        let mut counts = std::collections::HashMap::new();
        let Some(registry) = self.executor_registry.as_ref() else {
            return counts;
        };
        let table_ref = datafusion::common::TableReference::parse_str(table);
        let Some(metadata) = registry
            .accelerations_partition_store()
            .get_cached_table_metadata(&table_ref)
        else {
            return counts;
        };
        for partition in &metadata.partitions {
            for executor in &partition.assigned_executors {
                *counts.entry(executor.clone()).or_default() += 1;
            }
        }
        counts
    }

    /// Block until exactly `expected` executors are registered with the scheduler,
    /// or return an error after `timeout`.
    ///
    /// Unlike [`wait_for_executors`], this accepts an arbitrary target count — useful
    /// for waiting after an executor has been shut down.
    pub async fn wait_until_executor_count(
        &self,
        expected: usize,
        timeout: Duration,
    ) -> Result<(), anyhow::Error> {
        let start = Instant::now();
        loop {
            sleep(Duration::from_millis(200)).await;
            let count = self
                .executor_manager
                .get_executors_state()
                .await
                .map_err(|e| anyhow::Error::msg(e.to_string()))?
                .len();

            // Also verify flight SQL clients are ready — an executor may be in
            // `connections` but not yet in `flight_sql_clients` during initial
            // connection setup, which causes INSERT forwarding to fail.
            let flight_clients_ready = if let Some(ref registry) = self.executor_registry {
                registry.flight_sql_clients_count().await >= expected
            } else {
                true
            };

            if count == expected && flight_clients_ready {
                return Ok(());
            }
            if start.elapsed() > timeout {
                return Err(anyhow::Error::msg(format!(
                    "Timed out waiting for {expected} executors; found {count}"
                )));
            }
        }
    }

    /// The executors the scheduler's Ballista state holds, as `(id, host:port)`
    /// sorted by id.
    pub async fn registered_executors(&self) -> Result<Vec<(String, String)>, anyhow::Error> {
        let mut executors: Vec<(String, String)> = self
            .executor_manager
            .get_executors_state()
            .await
            .map_err(|e| anyhow::Error::msg(e.to_string()))?
            .into_iter()
            .map(|(metadata, _, _)| (metadata.id, format!("{}:{}", metadata.host, metadata.port)))
            .collect();
        executors.sort();
        Ok(executors)
    }

    /// The `host:port` the scheduler reaches each executor's Flight service at,
    /// sorted.
    #[must_use]
    pub fn executor_flight_endpoints(&self) -> Vec<String> {
        let mut endpoints = self
            .executor_registry
            .as_ref()
            .map(|registry| registry.ready_executor_addresses_sync())
            .unwrap_or_default();
        endpoints.sort();
        endpoints
    }

    /// Run a SQL query through the scheduler and collect all result batches.
    pub async fn query(&self, sql: &str) -> Result<Vec<RecordBatch>, anyhow::Error> {
        QueryBuilder::new(sql, self.scheduler.datafusion())
            .build()
            .run()
            .await
            .map_err(|e| anyhow::Error::msg(format!("query failed: {e}")))?
            .data
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| anyhow::Error::msg(format!("query stream failed: {e}")))
    }

    /// Run `sql` as a Ballista job and collect all result batches. Unlike
    /// [`query`](Self::query), which runs on the scheduler alone, the plan is
    /// serialized and its tasks run on the executors.
    pub async fn query_distributed(
        &self,
        sql: &str,
        job_id: &str,
    ) -> Result<Vec<RecordBatch>, anyhow::Error> {
        QueryBuilder::new(sql, self.scheduler.datafusion())
            .build()
            .submit_distributed(job_id)
            .await
            .map_err(|e| anyhow::Error::msg(format!("submitting {job_id} failed: {e}")))?
            .into_stream()
            .await
            .map_err(|e| anyhow::Error::msg(format!("{job_id} failed: {e}")))?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| anyhow::Error::msg(format!("{job_id} stream failed: {e}")))
    }

    /// Run `EXPLAIN <sql>` through the scheduler and collect all result batches.
    pub async fn explain(&self, sql: &str) -> Result<Vec<RecordBatch>, anyhow::Error> {
        self.query(&format!("EXPLAIN {sql}")).await
    }

    /// Start and register a new executor after the cluster is already running.
    ///
    /// This is used to test late-join scenarios (e.g. DDL replay on join).
    /// The executor is added to `self.executors` and its server handle to `self.handles`.
    pub async fn add_executor(&mut self, app: Option<App>) -> Result<(), anyhow::Error> {
        self.add_executor_on(app, None, NODE_ADVERTISE_ADDRESS)
            .await
    }

    /// Start and register a new executor configured with `cluster_port` as its
    /// cluster port, which may already be taken.
    pub async fn add_executor_with_cluster_port(
        &mut self,
        cluster_port: u16,
    ) -> Result<(), anyhow::Error> {
        self.add_executor_on(None, Some(cluster_port), NODE_ADVERTISE_ADDRESS)
            .await
    }

    /// Start a new executor that advertises `advertise_address` as its
    /// `--node-advertise-address`, which its certificate may not name.
    pub async fn add_executor_advertising(
        &mut self,
        advertise_address: &str,
    ) -> Result<(), anyhow::Error> {
        self.add_executor_on(None, None, advertise_address).await
    }

    async fn add_executor_on(
        &mut self,
        app: Option<App>,
        cluster_port: Option<u16>,
        advertise_address: &str,
    ) -> Result<(), anyhow::Error> {
        let i = self.next_executor_index;
        self.next_executor_index += 1;
        let label = format!("executor{i}");

        let executor_app = app.unwrap_or_else(|| AppBuilder::new(format!("test_{label}")).build());

        let (executor_rt, executor_handle) = start_executor(
            &label,
            executor_app,
            self.pki.as_ref(),
            &self.scheduler_cluster_addr,
            cluster_port,
            advertise_address,
        )
        .await?;

        self.executors.push(executor_rt);
        self.handles.push(executor_handle);
        Ok(())
    }

    /// Orderly shutdown: shut down every runtime then abort server handles.
    pub async fn shutdown(mut self) {
        // Shut down executors first so the scheduler sees them deregister.
        for rt in self.executors.drain(..) {
            rt.shutdown().await;
        }
        self.scheduler.shutdown().await;
        for h in self.handles.drain(..) {
            h.abort();
        }
    }
}

// ---------------------------------------------------------------------------
// ClusterHarnessBuilder
// ---------------------------------------------------------------------------

/// Builder for [`ClusterHarness`].
pub struct ClusterHarnessBuilder {
    scheduler_app: Option<App>,
    executor_apps: Vec<Option<App>>,
    allow_insecure_connections: bool,
    scheduler_advertise_address: String,
}

impl ClusterHarnessBuilder {
    fn new() -> Self {
        Self {
            scheduler_app: None,
            executor_apps: Vec::new(),
            allow_insecure_connections: false,
            scheduler_advertise_address: NODE_ADVERTISE_ADDRESS.to_string(),
        }
    }

    /// Have the scheduler advertise `address` as its `--node-advertise-address`,
    /// which its certificate may not name.
    pub fn scheduler_advertise_address(mut self, address: &str) -> Self {
        self.scheduler_advertise_address = address.to_string();
        self
    }

    /// Set the scheduler's `App` (datasets, runtime config, etc.).
    pub fn scheduler(mut self, app: App) -> Self {
        self.scheduler_app = Some(app);
        self
    }

    /// Start nodes with `--allow-insecure-connections` and no cluster certificates.
    pub fn without_mtls(mut self) -> Self {
        self.allow_insecure_connections = true;
        self
    }

    /// Add `n` executors with empty apps.
    pub fn executors(mut self, n: usize) -> Self {
        for _ in 0..n {
            self.executor_apps.push(None);
        }
        self
    }

    /// Add a single executor with a specific `App` configuration.
    pub fn executor_with_app(mut self, app: App) -> Self {
        self.executor_apps.push(Some(app));
        self
    }

    /// Start all cluster nodes and return a [`ClusterHarness`] ready for queries.
    ///
    /// This:
    /// 1. Creates a shared temporary directory
    /// 2. Initialises a PKI (CA + per-node mTLS certs)
    /// 3. Allocates free ports for every node
    /// 4. Builds and starts the scheduler, then all executors in order
    /// 5. Waits for each executor to become ready (object stores bound / slots open)
    ///    via `cluster:executor` Ready — not a concurrent `load_components`, which
    ///    races Fix B's bind path.
    pub async fn start(self) -> Result<ClusterHarness, anyhow::Error> {
        let _ = CryptoProvider::install_default(aws_lc_rs::default_provider());

        let tempdir = Arc::new(tempfile::tempdir().expect("should create temp dir"));

        let pki = if self.allow_insecure_connections {
            None
        } else {
            Some(init_pki(tempdir.path()).map_err(anyhow::Error::msg)?)
        };

        let n_executors = self.executor_apps.len();

        // --- Scheduler ---

        let scheduler_ports = NodePorts::allocate();

        let scheduler_app = self
            .scheduler_app
            .unwrap_or_else(|| AppBuilder::new("test_scheduler").build());

        let scheduler_config = Config {
            http_bind_address: scheduler_ports.http_addr(),
            flight_bind_address: scheduler_ports.flight_addr(),
            cluster: ClusterConfig {
                role: Some(Role::Scheduler),
                node_bind_address: scheduler_ports.cluster_addr(),
                node_advertise_address: Some(self.scheduler_advertise_address.clone()),
                ..node_tls_config(pki.as_ref(), "scheduler")?
            },
            ..Default::default()
        };

        let scheduler_rt = Arc::new(
            Runtime::builder()
                .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                .with_runtime_config(scheduler_config.clone())
                .with_resolved_cluster_config(
                    ResolvedClusterConfig::try_new(scheduler_config.cluster.clone())
                        .map_err(|e| anyhow::Error::msg(format!("cluster config: {e}")))?
                        .with_instance_id("scheduler"),
                )
                .with_app(scheduler_app)
                .build()
                .await,
        );

        let mut handles: Vec<JoinHandle<RuntimeResult<()>>> = Vec::new();

        let cloned = Arc::clone(&scheduler_rt);
        let mut scheduler_handle = tokio::spawn(async move {
            Box::pin(cloned.start_servers(scheduler_config, None, EndpointAuth::no_auth())).await
        });

        tokio::select! {
            () = tokio::time::sleep(Duration::from_mins(1)) => {
                scheduler_handle.abort();
                return Err(anyhow::Error::msg("Timed out waiting for scheduler to start"));
            }
            result = &mut scheduler_handle => return Err(scheduler_stopped(result)),
            () = Arc::clone(&scheduler_rt).load_components() => {}
        }

        // Don't gate on `runtime_ready_check(&scheduler_rt)` here: the
        // scheduler now only flips accelerated datasets to `Ready` after
        // executors confirm their partition loads via `PartitionsLoaded`,
        // so `is_ready()` will legitimately stay false until at least one
        // executor has connected and acked. Tests that need full
        // cluster-level readiness should wait via `wait_for_executors` +
        // `wait_for_row_count` (or `is_ready` after the executor harness
        // has loaded its data).

        // Wait for the scheduler's cluster port to be reachable, unless the
        // scheduler stops first (it refuses to start on a misconfiguration).
        let scheduler_cluster_port = format!("127.0.0.1:{}", scheduler_ports.cluster);
        tokio::select! {
            result = &mut scheduler_handle => return Err(scheduler_stopped(result)),
            () = wait_for_tcp(&scheduler_cluster_port, Duration::from_secs(30)) => {}
        }
        handles.push(scheduler_handle);

        let scheduler_cluster_addr = scheduler_ports.cluster_advertise();

        // --- Executors ---

        let mut executor_rts: Vec<Arc<Runtime>> = Vec::with_capacity(n_executors);

        for (i, maybe_app) in self.executor_apps.into_iter().enumerate() {
            let label = format!("executor{i}");
            let executor_app =
                maybe_app.unwrap_or_else(|| AppBuilder::new(format!("test_{label}")).build());

            let (executor_rt, executor_handle) = start_executor(
                &label,
                executor_app,
                pki.as_ref(),
                &scheduler_cluster_addr,
                None,
                NODE_ADVERTISE_ADDRESS,
            )
            .await?;

            executor_rts.push(executor_rt);
            handles.push(executor_handle);
        }

        // Extract the executor manager from the now-running scheduler.
        let executor_manager = scheduler_rt
            .datafusion()
            .scheduler_server
            .read()
            .expect("scheduler server lock")
            .clone()
            .expect("scheduler server should be set after start_servers")
            .state
            .executor_manager
            .clone();

        let executor_registry = scheduler_rt.datafusion().executor_registry().cloned();

        Ok(ClusterHarness {
            scheduler: scheduler_rt,
            executors: executor_rts,
            handles,
            executor_manager,
            executor_registry,
            pki,
            scheduler_cluster_addr,
            _tempdir: tempdir,
            next_executor_index: n_executors,
        })
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Why the scheduler's server task ended while the harness was starting it.
fn scheduler_stopped(result: Result<RuntimeResult<()>, tokio::task::JoinError>) -> anyhow::Error {
    anyhow::Error::msg(match result {
        Ok(Ok(())) => "scheduler server thread finished unexpectedly".to_string(),
        Ok(Err(e)) => format!("scheduler server failed to start: {e}"),
        Err(e) => format!("scheduler server thread panicked: {e}"),
    })
}

/// The address nodes advertise unless a test chooses another; every
/// harness-issued certificate names it.
const NODE_ADVERTISE_ADDRESS: &str = "127.0.0.1";

fn node_tls_config(
    pki: Option<&test_framework::pki::PkiConfig>,
    label: &str,
) -> Result<ClusterConfig, anyhow::Error> {
    let Some(pki) = pki else {
        return Ok(ClusterConfig {
            allow_insecure_connections: true,
            ..Default::default()
        });
    };
    let cert = pki.create_client_cert(label).map_err(anyhow::Error::msg)?;
    Ok(ClusterConfig {
        node_mtls_ca_certificate_file: Some(pki.ca_cert_path.to_string_lossy().to_string()),
        node_mtls_certificate_file: Some(cert.cert_path.to_string_lossy().to_string()),
        node_mtls_key_file: Some(cert.key_path.to_string_lossy().to_string()),
        ..Default::default()
    })
}

/// Build, start, and wait for one executor node.
///
/// Shared by [`ClusterHarnessBuilder::start`] (initial executors) and
/// [`ClusterHarness::add_executor`] (late-joining executors).
async fn start_executor(
    label: &str,
    app: App,
    pki: Option<&test_framework::pki::PkiConfig>,
    scheduler_cluster_addr: &str,
    cluster_port: Option<u16>,
    advertise_address: &str,
) -> Result<(Arc<Runtime>, JoinHandle<RuntimeResult<()>>), anyhow::Error> {
    let mut executor_ports = NodePorts::allocate();
    if let Some(cluster_port) = cluster_port {
        executor_ports.cluster = cluster_port;
    }

    tracing::warn!("{label}: Ports: {executor_ports:?}. Scheduler: {scheduler_cluster_addr}");
    let executor_config = Config {
        http_bind_address: executor_ports.http_addr(),
        flight_bind_address: executor_ports.flight_addr(),
        cluster: ClusterConfig {
            role: Some(Role::Executor),
            node_bind_address: executor_ports.cluster_addr(),
            scheduler_address: Some(scheduler_cluster_addr.to_string()),
            node_advertise_address: Some(advertise_address.to_string()),
            ..node_tls_config(pki, label)?
        },
        ..Default::default()
    };

    let executor_rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_runtime_config(executor_config.clone())
            .with_resolved_cluster_config(
                ResolvedClusterConfig::try_new(executor_config.cluster.clone())
                    .map_err(|e| anyhow::Error::msg(format!("cluster config: {e}")))?
                    .with_instance_id(label),
            )
            .with_app(app)
            .build()
            .await,
    );

    let cloned = Arc::clone(&executor_rt);
    let mut executor_handle = tokio::spawn(async move {
        Box::pin(cloned.start_servers(executor_config, None, EndpointAuth::no_auth())).await
    });

    // Do not call `load_components` on executors. Fix B gates `cluster:executor`
    // Ready (and task slots) on `executor_bind_app` + `executor_bind_object_stores`
    // inside the startup future. A concurrent `load_components` races that path
    // (double-loading datasets/catalogs) and can prevent Ready from ever being
    // set — which is what `runtime_ready_check` waits for. Datasets come from
    // the scheduler via `executor_bind_app`.
    tokio::select! {
        () = tokio::time::sleep(Duration::from_mins(2)) => {
            executor_handle.abort();
            let _ = executor_handle.await;
            return Err(anyhow::Error::msg(format!(
                "Timed out waiting for {label} to become ready (object stores bound / task slots open)"
            )));
        }
        result = &mut executor_handle => {
            return Err(anyhow::Error::msg(match result {
                Ok(Ok(())) => format!("{label} server thread finished unexpectedly"),
                Ok(Err(e)) => format!("{label} server failed to start: {e}"),
                Err(e)    => format!("{label} server thread panicked: {e}"),
            }));
        }
        () = async {
            while !executor_rt.status().is_ready() {
                sleep(Duration::from_millis(100)).await;
            }
        } => {}
    }

    Ok((executor_rt, executor_handle))
}

async fn wait_for_tcp(addr: &str, timeout: Duration) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
}
