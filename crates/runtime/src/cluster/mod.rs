/*
Copyright 2025 The Spice.ai OSS Authors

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

use crate::Error::{self, FailedToStartClusterExecutor};
use crate::cluster::datafusion::datafusion_and_cluster_physical_optimizers;
use crate::cluster::partition::{
    executor_request_initial_partitions,
    scheduler_task::{PartitionAssignmentConfig, PartitionAssignmentTask},
};
use crate::config::{ClusterConfig, ClusterRole, Role};
use crate::jobs::JobExecutor;
use crate::{
    CLUSTER_INTERNAL_SERVER, CLUSTER_PARTITION_ASSIGNMENT_TASK, CLUSTER_SCHEDULER_REGISTRY,
    FailedToRegisterSchedulerSnafu, FailedToStartClusterExecutorSnafu,
    FailedToStartClusterSchedulerSnafu, LogErrors, Runtime, UnableToStartClusterServerSnafu,
};
use ::datafusion::common::ResolvedTableReference;
use ::datafusion::optimizer::AnalyzerRule;
use ::datafusion::prelude::SessionConfig;
use app::App;
use ballista_core::config::ShuffleFormat as BallistaShuffleFormat;
use ballista_core::extension::SessionConfigExt;
use ballista_core::extension::SessionConfigHelperExt;
use ballista_core::optimizer::with_ballista_optimizer_rules;
use ballista_core::registry::BallistaFunctionRegistry;
use ballista_core::serde::BallistaCodec;
use ballista_core::serde::protobuf::executor_resource::Resource;
use ballista_core::serde::protobuf::scheduler_grpc_client::SchedulerGrpcClient;
use ballista_core::serde::protobuf::{
    ExecutorRegistration, ExecutorResource, ExecutorSpecification,
};
use ballista_core::utils::{GrpcClientConfig, create_grpc_client_endpoint};
use ballista_core::{ConfigProducer, RuntimeProducer};
use ballista_executor::execution_loop;
use ballista_executor::executor::Executor;
use ballista_scheduler::cluster::memory::{InMemoryClusterState, InMemoryJobState};
use ballista_scheduler::cluster::{BallistaCluster, ClusterState, JobState};
use ballista_scheduler::config::{OnCancelTasksFn, SchedulerConfig, WorkAvailableReason};
use ballista_scheduler::scheduler_process;
use ballista_scheduler::scheduler_server::SchedulerServer;
use ballista_scheduler::state::execution_graph::RunningTaskInfo;
use datafusion::codec::spice_logical_codec::SpiceLogicalCodec;
use datafusion::codec::spice_physical_codec::SpicePhysicalCodec;
use datafusion_expr::Expr;
use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
use futures::future::try_join_all;
use runtime_datafusion::config::cluster_config::SpiceClusterConfig;
use runtime_datafusion::config::request_context_config::SpiceRequestContextConfig;
use runtime_object_store::registry::default_runtime_env;
use runtime_proto::cluster_service_client::ClusterServiceClient;
use runtime_proto::{
    GetAppDefinitionRequest, GetDdlCatchupRequest, GetSchedulersRequest, TaskCancelInfo,
};
use runtime_secrets::Secrets;
use runtime_status::ComponentStatus;
use snafu::ResultExt;
use std::collections::{HashMap, HashSet};
use std::env;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{Notify, RwLock, oneshot};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use url::Url;
use util::fibonacci_backoff::{Backoff, FibonacciBackoffBuilder};
use util::session_state::builder_from_existing;
const SCHEDULER_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
/// How long an executor waits for the TLS handshake with a scheduler address
/// when it reads the certificate the scheduler presents there.
const OBSERVE_SCHEDULER_TIMEOUT: Duration = Duration::from_secs(5);
const SCHEDULER_BACKOFF_MAX: Duration = Duration::from_secs(5);

const OBJECT_STORE_KEY_VERSION: u32 = 1;
const STORE_VERSION_HEADER: &str = "x-spice-object-store-key-version";

fn incompatible_store_version() -> tonic::Status {
    tonic::Status::failed_precondition(
        "Incompatible object-store key version. Run the same Spice release on all schedulers and executors.",
    )
}

// A channel can reconnect to a different scheduler without reloading the
// app. Check each reply before Ballista can decode and run the returned work.
fn check_poll_response(
    response: tonic::codegen::http::Response<tonic::body::Body>,
) -> tonic::codegen::http::Response<tonic::body::Body> {
    let headers = response.headers();
    if !response.status().is_success()
        || headers
            .get("grpc-status")
            .is_some_and(|status| status != "0")
        || headers.get(STORE_VERSION_HEADER)
            == Some(&tonic::codegen::http::HeaderValue::from(
                OBJECT_STORE_KEY_VERSION,
            ))
    {
        return response;
    }
    incompatible_store_version().into_http()
}

fn require_object_store_key_version(version: u32) -> crate::Result<()> {
    if version != OBJECT_STORE_KEY_VERSION {
        return Err(FailedToStartClusterExecutor {
            source: format!(
                "Scheduler object-store key version {version} does not match executor version {OBJECT_STORE_KEY_VERSION}. Run the same Spice release on all schedulers and executors before resuming object-store queries."
            )
            .into(),
        });
    }
    Ok(())
}

/// Upper bound on retries when the scheduler returns `Unavailable` to
/// `allocate_initial_partitions` (i.e. its `load_datasets()` hasn't finished
/// registering all accelerated tables yet). At ~5s per attempt this gives a
/// few minutes of patience before the executor startup hard-fails.
const ALLOCATE_INITIAL_PARTITIONS_MAX_RETRIES: usize = 60;

const CLUSTER_GRPC_HTTP2_KEEP_ALIVE_INTERVAL_SECONDS_PARAM: &str =
    "cluster_grpc_http2_keep_alive_interval_seconds";
const CLUSTER_GRPC_KEEP_ALIVE_TIMEOUT_SECONDS_PARAM: &str =
    "cluster_grpc_keep_alive_timeout_seconds";
const CLUSTER_GRPC_TIMEOUT_SECONDS_PARAM: &str = "cluster_grpc_timeout_seconds";
const CLUSTER_GRPC_TCP_KEEP_ALIVE_SECONDS_PARAM: &str = "cluster_grpc_tcp_keep_alive_seconds";
const CLUSTER_GRPC_CONNECT_TIMEOUT_SECONDS_PARAM: &str = "cluster_grpc_connect_timeout_seconds";

/// `runtime.params` keys with a `cluster_grpc_` prefix that the runtime
/// recognizes, so they don't false-warn as unknown at startup.
pub(crate) const CLUSTER_GRPC_RUNTIME_PARAMS: &[&str] = &[
    CLUSTER_GRPC_HTTP2_KEEP_ALIVE_INTERVAL_SECONDS_PARAM,
    CLUSTER_GRPC_KEEP_ALIVE_TIMEOUT_SECONDS_PARAM,
    CLUSTER_GRPC_TIMEOUT_SECONDS_PARAM,
    CLUSTER_GRPC_TCP_KEEP_ALIVE_SECONDS_PARAM,
    CLUSTER_GRPC_CONNECT_TIMEOUT_SECONDS_PARAM,
];

/// gRPC client tuning for internal cluster communication — the executor's
/// `poll_work` calls to the scheduler and the cluster-service channels built by
/// [`cluster_service_endpoint`] — read from the `cluster_grpc_*` keys in
/// `runtime.params`. The defaults detect a silently-dropped connection within
/// (ping interval + ping timeout) so it is torn down and reconnected well under
/// `executor_timeout`. Without this, a stale connection hangs each `poll_work`
/// for the request timeout, which gaps the `poll_work`-carried heartbeat and
/// flaps the executor.
#[derive(Debug, Clone, PartialEq, Eq)]
// Every field is a duration in seconds; the shared `_seconds` postfix names the unit.
#[expect(clippy::struct_field_names)]
struct ClusterGrpcClientConfig {
    /// HTTP/2 keep-alive ping interval, in seconds.
    http2_keep_alive_interval_seconds: u64,
    /// HTTP/2 keep-alive ping timeout, in seconds: how long to wait for a ping
    /// ack before declaring the connection dead.
    keep_alive_timeout_seconds: u64,
    /// Per-request timeout, in seconds, for cluster gRPC calls.
    timeout_seconds: u64,
    /// TCP keep-alive interval, in seconds.
    tcp_keep_alive_seconds: u64,
    /// Connection-establishment timeout, in seconds.
    connect_timeout_seconds: u64,
}

impl Default for ClusterGrpcClientConfig {
    fn default() -> Self {
        Self {
            http2_keep_alive_interval_seconds: 5,
            keep_alive_timeout_seconds: 5,
            timeout_seconds: 10,
            tcp_keep_alive_seconds: 60,
            connect_timeout_seconds: 20,
        }
    }
}

impl ClusterGrpcClientConfig {
    fn from_params(params: &HashMap<String, String>) -> Self {
        let defaults = Self::default();
        Self {
            http2_keep_alive_interval_seconds: parse_cluster_grpc_param(
                params,
                CLUSTER_GRPC_HTTP2_KEEP_ALIVE_INTERVAL_SECONDS_PARAM,
                defaults.http2_keep_alive_interval_seconds,
            ),
            keep_alive_timeout_seconds: parse_cluster_grpc_param(
                params,
                CLUSTER_GRPC_KEEP_ALIVE_TIMEOUT_SECONDS_PARAM,
                defaults.keep_alive_timeout_seconds,
            ),
            timeout_seconds: parse_cluster_grpc_param(
                params,
                CLUSTER_GRPC_TIMEOUT_SECONDS_PARAM,
                defaults.timeout_seconds,
            ),
            tcp_keep_alive_seconds: parse_cluster_grpc_param(
                params,
                CLUSTER_GRPC_TCP_KEEP_ALIVE_SECONDS_PARAM,
                defaults.tcp_keep_alive_seconds,
            ),
            connect_timeout_seconds: parse_cluster_grpc_param(
                params,
                CLUSTER_GRPC_CONNECT_TIMEOUT_SECONDS_PARAM,
                defaults.connect_timeout_seconds,
            ),
        }
    }
}

/// Function registry a cluster executor decodes task plans against.
///
/// Ballista resolves each function in a serialized plan by name in this
/// registry before it asks the codec. The scheduler plans `sum` as checked
/// integer `SUM` (partial state `Decimal128(38, 0)`); the default registry
/// would decode it as the built-in (partial state `Int64`), and the stage
/// would fail its own output schema. The checked scalar kernels are added too
/// so they resolve here rather than through the codec fallback.
fn executor_function_registry() -> BallistaFunctionRegistry {
    let mut registry = BallistaFunctionRegistry::default();
    for udf in runtime_datafusion::checked_arithmetic::checked_scalar_udfs() {
        registry
            .scalar_functions
            .insert(udf.name().to_string(), udf);
    }
    let sum = runtime_datafusion::checked_arithmetic::checked_sum_udaf();
    for name in std::iter::once(sum.name()).chain(sum.aliases().iter().map(String::as_str)) {
        registry
            .aggregate_functions
            .insert(name.to_string(), Arc::clone(&sum));
    }
    registry
}

fn parse_cluster_grpc_param(params: &HashMap<String, String>, key: &str, default: u64) -> u64 {
    match params.get(key) {
        None => default,
        Some(raw) => match raw.trim().parse::<u64>() {
            Ok(0) => {
                tracing::warn!(
                    "runtime.params.{key}={raw:?} must be a positive number of seconds; using default {default}"
                );
                default
            }
            Ok(value) => value,
            Err(e) => {
                tracing::warn!(
                    "runtime.params.{key}={raw:?} is not a valid number of seconds ({e}); using default {default}"
                );
                default
            }
        },
    }
}

#[derive(Clone)]
pub enum DistributedNode {
    Scheduler {
        peers: Arc<RwLock<SchedulerPeers>>,

        /// Job executor for async SQL query jobs (only available in cluster mode with scheduler config)
        job_executor: Arc<RwLock<Option<Arc<JobExecutor>>>>,

        /// Registry of connected executors for `FlightSQL`.
        executor_registry: Arc<ExecutorRegistry>,

        /// Shared cluster state document (cluster.json) for partition metadata and scheduler registry.
        cluster_state: Arc<ClusterStateStore>,

        /// Heartbeat store for this scheduler.
        heartbeats: Arc<SchedulerHeartbeatStore>,

        /// Partition store for accelerated table partition metadata.
        accelerations_partitions_store: Arc<AccelerationsPartitions>,

        /// Partition store for catalog/federated table partition metadata.
        catalog_partitions_store: Arc<CatalogPartitions>,

        /// Partition service for discovery, assignment, and executor notification.
        partition_service: Arc<PartitionService>,

        /// Tracks which (table, partition) pairs each executor has reported
        /// as loaded; used to drive accelerated-dataset readiness on the
        /// scheduler.
        ///
        /// Starts empty when the scheduler boots. A scheduler that joins
        /// after executors are already running won't have ack state until
        /// the next refresh-driven broadcast, so `/v1/ready` stays at 503
        /// on that scheduler until then. Acceptable simplification: this
        /// path is multi-scheduler HA, not the steady-state.
        partition_load_tracker: Arc<runtime_cluster::PartitionLoadTracker>,
    },
    Executor {
        /// Partition assignments for this runtime (executor) for each table.
        ///
        /// This is populated during startup when the executor registers with the scheduler.
        /// It contains the list of partition filters (expressions) that this executor is responsible for.
        partition_assignments: Arc<RwLock<HashMap<ResolvedTableReference, Vec<Expr>>>>,

        /// Held while an assignment change from any scheduler is applied, so
        /// changes that arrive together on different schedulers' streams
        /// apply one after another rather than overwrite each other.
        assignment_updates: Arc<tokio::sync::Mutex<()>>,

        /// Shared map of per-scheduler outbound senders. Lets the runtime
        /// broadcast unsolicited messages (e.g. `PartitionsLoaded`) without
        /// owning the [`ControlStreamManager`] directly.
        outbound_broadcaster: ExecutorOutboundBroadcaster,

        /// The models the scheduler placed on this executor, which load with the placement's
        /// rank and peers.
        model_placements: Arc<model_placement::ModelPlacements>,
    },
}

impl DistributedNode {
    #[must_use]
    pub fn is_scheduler(&self) -> bool {
        matches!(self, DistributedNode::Scheduler { .. })
    }

    #[must_use]
    pub fn is_executor(&self) -> bool {
        matches!(self, DistributedNode::Executor { .. })
    }
}

type SchedulerEndpointOverride = Arc<
    dyn Fn(Endpoint) -> Result<Endpoint, Box<dyn std::error::Error + Send + Sync>> + Send + Sync,
>;

struct SchedulerPollHandle {
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

/// The addresses an executor knows the scheduler by: the configured scheduler
/// address and each scheduler's advertise address from the membership.
fn scheduler_addresses_with(scheduler_url: &Url, members: &[String]) -> Vec<String> {
    let mut addresses = Vec::with_capacity(members.len() + 1);
    addresses.push(scheduler_url.to_string());
    for member in members {
        if !addresses.contains(member) {
            addresses.push(member.clone());
        }
    }
    addresses
}

/// The host and port of a scheduler address given as a URL or as `host:port`,
/// as an executor connects to it.
fn scheduler_host_and_port(address: &str) -> Option<(String, u16)> {
    let url = Url::parse(&normalize_scheduler_endpoint(address, true)).ok()?;
    Some((url.host_str()?.to_string(), url.port_or_known_default()?))
}

fn normalize_scheduler_endpoint(address: &str, tls_enabled: bool) -> String {
    if address.starts_with("http://") || address.starts_with("https://") {
        return address.to_string();
    }

    let scheme = if tls_enabled { "https" } else { "http" };
    format!("{scheme}://{address}")
}

/// Represents the connection state machine for the scheduler poll loop.
///
/// This enum tracks progress through connection establishment, avoiding redundant
/// work when only later stages fail (e.g., retrying `connect()` without recreating
/// the endpoint).
#[expect(clippy::large_enum_variant)]
enum SchedulerConnectionState {
    /// Initial state: need to create endpoint URL and gRPC endpoint
    NeedsEndpoint,
    /// Endpoint created and TLS configured, ready to connect
    ReadyToConnect {
        endpoint: Endpoint,
        endpoint_url: String,
    },
}

#[expect(clippy::too_many_arguments)]
fn spawn_scheduler_poll_loop(
    scheduler_address: String,
    client_tls_config: Option<ClientTlsConfig>,
    executor: Arc<Executor>,
    codec: BallistaCodec<LogicalPlanNode, PhysicalPlanNode>,
    readiness_sender: Arc<Mutex<Option<oneshot::Sender<String>>>>,
    poll_now_notify: Option<Arc<Notify>>,
    available_task_slots: Arc<tokio::sync::Semaphore>,
    grpc_client: &ClusterGrpcClientConfig,
) -> SchedulerPollHandle {
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let tls_enabled = client_tls_config.is_some();
    let grpc_client = grpc_client.clone();

    let task = tokio::spawn(async move {
        let mut backoff = FibonacciBackoffBuilder::new()
            .max_duration(Some(SCHEDULER_BACKOFF_MAX))
            .build();

        let mut state = SchedulerConnectionState::NeedsEndpoint;

        loop {
            if token.is_cancelled() {
                tracing::debug!("Stopping scheduler poll loop for {scheduler_address} (cancelled)");
                break;
            }

            // Build the endpoint if we don't have one yet
            let (endpoint, endpoint_url) = match state {
                SchedulerConnectionState::NeedsEndpoint => {
                    let endpoint_url =
                        normalize_scheduler_endpoint(&scheduler_address, tls_enabled);
                    let grpc_config = GrpcClientConfig {
                        connect_timeout_seconds: grpc_client.connect_timeout_seconds,
                        timeout_seconds: grpc_client.timeout_seconds,
                        tcp_keepalive_seconds: grpc_client.tcp_keep_alive_seconds,
                        http2_keepalive_interval_seconds: grpc_client
                            .http2_keep_alive_interval_seconds,
                        ..Default::default()
                    };
                    let scheduler_endpoint =
                        match create_grpc_client_endpoint(endpoint_url.clone(), Some(&grpc_config))
                        {
                            // Override ballista's hardcoded 20s keep-alive ping timeout so a
                            // dropped connection is detected within (ping interval + this) and
                            // reconnected before the scheduler's executor-timeout reap window.
                            Ok(endpoint) => endpoint.keep_alive_timeout(Duration::from_secs(
                                grpc_client.keep_alive_timeout_seconds,
                            )),
                            Err(err) => {
                                tracing::warn!(
                                    "Failed to create scheduler endpoint {endpoint_url}: {err}"
                                );
                                if let Some(delay) = backoff.next_duration() {
                                    tokio::select! {
                                        () = token.cancelled() => break,
                                        () = tokio::time::sleep(delay) => {}
                                    }
                                }
                                continue;
                            }
                        };

                    let scheduler_endpoint = if let Some(tls_config) = client_tls_config.clone() {
                        match scheduler_endpoint.tls_config(tls_config) {
                            Ok(endpoint) => endpoint,
                            Err(err) => {
                                tracing::warn!(
                                    "Failed to configure TLS for scheduler endpoint {endpoint_url}: {err}"
                                );
                                if let Some(delay) = backoff.next_duration() {
                                    tokio::select! {
                                        () = token.cancelled() => break,
                                        () = tokio::time::sleep(delay) => {}
                                    }
                                }
                                continue;
                            }
                        }
                    } else {
                        scheduler_endpoint
                    };

                    // Cache the endpoint for future retries
                    state = SchedulerConnectionState::ReadyToConnect {
                        endpoint: scheduler_endpoint.clone(),
                        endpoint_url: endpoint_url.clone(),
                    };
                    (scheduler_endpoint, endpoint_url)
                }
                SchedulerConnectionState::ReadyToConnect {
                    ref endpoint,
                    ref endpoint_url,
                } => (endpoint.clone(), endpoint_url.clone()),
            };

            let scheduler_connection = match endpoint.connect().await {
                Ok(connection) => connection,
                Err(err) => {
                    tracing::warn!("Unable to connect to scheduler at {endpoint_url}: {err}");
                    if let Some(delay) = backoff.next_duration() {
                        tokio::select! {
                            () = token.cancelled() => break,
                            () = tokio::time::sleep(delay) => {}
                        }
                    }
                    continue;
                }
            };

            backoff.reset();
            let poll_channel = tower::ServiceBuilder::new()
                .map_request(
                    |mut request: tonic::codegen::http::Request<tonic::body::Body>| {
                        request
                            .headers_mut()
                            .insert(STORE_VERSION_HEADER, OBJECT_STORE_KEY_VERSION.into());
                        request
                    },
                )
                .map_response(check_poll_response)
                .service(scheduler_connection);
            let scheduler = SchedulerGrpcClient::new(poll_channel)
                .max_encoding_message_size(usize::MAX)
                .max_decoding_message_size(usize::MAX);

            let (tx_ready, rx_ready) = oneshot::channel();
            let readiness_sender = Arc::clone(&readiness_sender);
            let readiness_task = tokio::spawn(async move {
                if let Ok(executor_id) = rx_ready.await {
                    let sender = if let Ok(mut sender) = readiness_sender.lock() {
                        sender.take()
                    } else {
                        tracing::warn!(
                            "Readiness sender lock poisoned while handling executor readiness"
                        );
                        None
                    };
                    if let Some(sender) = sender {
                        let _ = sender.send(executor_id);
                    }
                }
            });

            let poll_future = execution_loop::poll_loop(
                scheduler,
                Arc::clone(&executor),
                codec.clone(),
                Some(tx_ready),
                poll_now_notify.clone(),
                Some(Arc::clone(&available_task_slots)),
                // Ballista's executor health feeds its own health endpoint, which Spice does
                // not serve; the runtime reports executor health through its own checks.
                ballista_executor::health::ExecutorHealth::new(),
            );

            tokio::select! {
                () = token.cancelled() => {
                    readiness_task.abort();
                    tracing::debug!(
                        "Stopping scheduler poll loop for {scheduler_address} (cancelled)"
                    );
                    break;
                }
                result = poll_future => {
                    readiness_task.abort();
                    if let Err(err) = result {
                        tracing::warn!(
                            "Scheduler poll loop ended for {scheduler_address}: {err}"
                        );
                    }
                    if let Some(delay) = backoff.next_duration() {
                        tokio::select! {
                            () = token.cancelled() => break,
                            () = tokio::time::sleep(delay) => {}
                        }
                    }
                }
            }
        }
    });

    SchedulerPollHandle { cancel, task }
}

async fn fetch_scheduler_membership(
    scheduler_url: &Url,
    client_tls_config: Option<ClientTlsConfig>,
    grpc_client: &ClusterGrpcClientConfig,
) -> Option<Vec<String>> {
    let mut cluster_client =
        match create_cluster_service_client(scheduler_url, client_tls_config.clone(), grpc_client)
            .await
        {
            Ok(client) => client,
            Err(err) => {
                tracing::warn!("Failed to create scheduler membership client: {err}");
                return None;
            }
        };

    match cluster_client.get_schedulers(GetSchedulersRequest {}).await {
        Ok(response) => {
            let schedulers = response.into_inner().schedulers;
            let scheduler_addresses = schedulers
                .iter()
                .map(|scheduler| scheduler.advertise_address.clone())
                .collect::<Vec<_>>();
            Some(scheduler_addresses)
        }
        Err(status) => {
            tracing::warn!("Failed to get scheduler membership from scheduler: {status}");
            None
        }
    }
}

/// How long a scheduler must be continuously absent from the registry before
/// its poller is cancelled. Registry entries can flap when a scheduler's
/// heartbeat write stalls briefly (e.g. an object-store blip): the entry goes
/// stale and reappears seconds later. Cancelling the poller on the first
/// missed observation destroys its undelivered task-status buffer and kills
/// its in-flight tasks, which leaves completed stages unreported and wedges
/// the running job. Polling a genuinely-dead scheduler for the grace period is
/// harmless (the poll fails and backs off), so err on the side of keeping the
/// poller alive.
const SCHEDULER_POLLER_REMOVAL_GRACE: Duration = Duration::from_mins(1);

#[expect(clippy::too_many_arguments)]
fn update_scheduler_pollers(
    pollers: &mut HashMap<String, SchedulerPollHandle>,
    known_schedulers: &mut HashSet<String>,
    scheduler_missing_since: &mut HashMap<String, Instant>,
    addresses: Vec<String>,
    client_tls_config: Option<&ClientTlsConfig>,
    executor: &Arc<Executor>,
    codec: &BallistaCodec<LogicalPlanNode, PhysicalPlanNode>,
    readiness_sender: &Arc<Mutex<Option<oneshot::Sender<String>>>>,
    poll_now_notify: Option<&Arc<Notify>>,
    available_task_slots: &Arc<tokio::sync::Semaphore>,
    grpc_client: &ClusterGrpcClientConfig,
) {
    let next_schedulers: HashSet<String> = addresses.into_iter().collect();

    // A scheduler observed in the registry again is no longer missing.
    scheduler_missing_since.retain(|address, _| !next_schedulers.contains(address));

    let added: Vec<String> = next_schedulers
        .difference(known_schedulers)
        .cloned()
        .collect();

    let mut removed: Vec<String> = Vec::new();
    let mut still_in_grace: Vec<String> = Vec::new();
    for address in known_schedulers.difference(&next_schedulers) {
        let missing_since = scheduler_missing_since
            .entry(address.clone())
            .or_insert_with(Instant::now);
        if missing_since.elapsed() >= SCHEDULER_POLLER_REMOVAL_GRACE {
            removed.push(address.clone());
        } else {
            still_in_grace.push(address.clone());
        }
    }
    for address in &removed {
        scheduler_missing_since.remove(address);
    }

    if !added.is_empty() || !removed.is_empty() {
        let added_list = added.join(",");
        let removed_list = removed.join(",");
        tracing::debug!(
            "Scheduler membership updated; added=[{added_list}], removed=[{removed_list}]"
        );
    }

    for address in added {
        let handle = spawn_scheduler_poll_loop(
            address.clone(),
            client_tls_config.cloned(),
            Arc::clone(executor),
            codec.clone(),
            Arc::clone(readiness_sender),
            poll_now_notify.cloned(),
            Arc::clone(available_task_slots),
            grpc_client,
        );
        pollers.insert(address, handle);
    }

    for address in removed {
        if let Some(handle) = pollers.remove(&address) {
            handle.cancel.cancel();
            tokio::spawn(async move {
                let _ = handle.task.await;
            });
        }
    }

    *known_schedulers = next_schedulers;
    // Schedulers still within the removal grace keep their pollers and remain
    // "known" so a registry re-appearance is not treated as a new scheduler.
    known_schedulers.extend(still_in_grace);
}

pub(crate) mod accelerated_partition_provider;
pub(crate) use runtime_cluster::cluster_state;
mod composite_flight_service;
pub mod datafusion;
mod heartbeat;
#[cfg(feature = "models")]
pub(crate) mod model_forward;
pub mod model_placement;
#[cfg(feature = "models")]
mod model_placer;
pub mod partition;
pub(crate) mod peer;
mod reaper;
mod scheduler_grpc;
pub(crate) mod scheduler_registry;
mod servers;
mod service;
pub(crate) mod split_query;

use crate::cluster::partition::service::PartitionService;
pub use accelerated_partition_provider::AcceleratedPartitionProvider;
pub use cluster_state::{ClusterStateStore, SchedulerEntry};
pub use heartbeat::{SchedulerHeartbeat, SchedulerHeartbeatStore};
pub use partition::{PartitionMetadata, PartitionStore, TablePartitionMetadata};
pub use reaper::{Reaper, ReaperOutcome};
pub use runtime_cluster::ControlStreamManager;
pub use runtime_cluster::ExecutorOutboundBroadcaster;
use runtime_cluster::peer::SchedulerIdentities;
use runtime_cluster::store::{AccelerationsPartitions, CatalogPartitions};
pub use runtime_cluster::{ExecutorRegistry, FederatedPartitionProvider, TablePartitions};
// Moved to `runtime-cluster`; re-exported so `runtime::cluster::{metrics_collector, pki}` still resolve.
pub use runtime_cluster::{metrics_collector, pki};
pub use scheduler_registry::start_scheduler_registry;
pub use scheduler_registry::{SchedulerPeers, remote_scheduler_addresses};
#[cfg(test)]
pub(crate) use servers::serve_publisher;
pub use servers::{
    start_executor_flight_server, start_internal_cluster_server, start_internal_publisher_server,
};
pub(crate) use service::discover_cayenne_tables;
pub use service::{ClusterServiceImpl, ExecutorControlStreamRegistry};

/// mTLS configuration for cluster communications.
///
/// Holds reloadable server identity + client-CA verifier (for accepting
/// inbound mTLS connections) plus the on-disk paths required to
/// reconstruct a `tonic::transport::ClientTlsConfig` on demand for
/// outbound connections.
///
/// Hot-reload behavior:
///
/// * All three pieces (server cert, client verifier, outbound
///   `ClientTlsConfig`) live in a single
///   [`pki::ClusterPkiBundle`] backed by one
///   `ArcSwap<ClusterPkiSnapshot>`. When any of CA / cert / key change
///   on disk we re-parse and validate the **whole** bundle; if anything
///   is invalid the previous snapshot is kept (last-known-good).
///   Successful rotations swap all three pointers in one operation, so
///   the runtime can never observe a partial rotation (e.g., new server
///   cert paired with stale verifier).
///
/// * Server side: the `rustls::ServerConfig` returned by
///   [`Self::server_config`] installs the bundle as both
///   `ResolvesServerCert` and `ClientCertVerifier`, so a single Arc
///   serves both rustls slots.
///
/// * Client side: [`Self::client_tls_config`] returns a fresh
///   `ClientTlsConfig` clone each call. tonic bakes the TLS config into
///   a `Channel` at connect time, so live rotation requires the
///   consumer to reconnect — the connection-rebuild loops in this
///   module already do so on every transient error.
#[derive(Debug, Clone)]
pub struct ClusterTlsConfig {
    inner: Arc<ClusterTlsConfigInner>,
}

#[derive(Debug)]
struct ClusterTlsConfigInner {
    /// Paths kept around for diagnostics / tests.
    ca_path: PathBuf,
    cert_path: PathBuf,
    key_path: PathBuf,
    /// rustls server config (h2 ALPN, mandatory client cert). The
    /// resolver + verifier inside both delegate to `bundle`, so this
    /// `ServerConfig` is built once and never rebuilt on rotation.
    server_config: Arc<rustls::ServerConfig>,
    /// Atomic bundle of (server cert+key, client verifier, outbound
    /// `ClientTlsConfig`). All three rotate together via a single
    /// `ArcSwap` swap inside the bundle.
    bundle: Arc<pki::ClusterPkiBundle>,
    /// On an executor, the identities the scheduler presents, observed by
    /// connecting to the scheduler's addresses. Empty on a scheduler.
    schedulers: Arc<SchedulerIdentities>,
    /// Drop-guard for the watcher. In the centralized path the binary
    /// owns the [`runtime_tls::TlsControl`] for the whole process; this
    /// `Arc` is purely a safety net so the watcher dispatcher outlives
    /// us if the caller drops their `TlsControl` first (notably the
    /// test path that constructs a transient one).
    #[expect(
        dead_code,
        reason = "drop-guard only; never read, but extends the watcher dispatcher's lifetime to match this struct"
    )]
    watcher_keepalive: Arc<runtime_tls::CertWatcher>,
}

impl ClusterTlsConfig {
    /// Creates a new `ClusterTlsConfig` by loading the CA, certificate, and key files,
    /// validating their lineage, and registering them for hot-reload on
    /// the supplied process-wide [`runtime_tls::TlsControl`].
    ///
    /// # Errors
    ///
    /// Returns an error if any of the files cannot be read, the certificates
    /// fail to parse / validate, or the watcher refuses the registration.
    pub fn try_new(
        ca_cert_path: &str,
        cert_path: &str,
        key_path: &str,
        control: &runtime_tls::TlsControl,
    ) -> std::io::Result<Self> {
        let ca_path_buf = PathBuf::from(ca_cert_path);
        let cert_path_buf = PathBuf::from(cert_path);
        let key_path_buf = PathBuf::from(key_path);

        // Build + register the atomic bundle. `try_new` performs the
        // initial parse + chain validation before returning, so any
        // bad starting state surfaces here as an `io::Error`.
        let bundle = pki::ClusterPkiBundle::try_new(
            &pki::ClusterPkiPaths {
                ca: ca_path_buf.clone(),
                cert: cert_path_buf.clone(),
                key: key_path_buf.clone(),
            },
            control.watcher(),
        )?;

        // The bundle implements both `ResolvesServerCert` and
        // `ClientCertVerifier`, so a single `Arc<ClusterPkiBundle>` can
        // be installed in both slots. Server-side reads from the same
        // snapshot as outbound — no half-rotation window.
        let mut server_config = rustls::ServerConfig::builder()
            .with_client_cert_verifier(Arc::clone(&bundle) as Arc<_>)
            .with_cert_resolver(Arc::clone(&bundle) as Arc<_>);
        // Cluster gRPC is h2-only.
        server_config.alpn_protocols = vec![b"h2".to_vec()];
        let server_config = Arc::new(server_config);

        Ok(Self {
            inner: Arc::new(ClusterTlsConfigInner {
                ca_path: ca_path_buf,
                cert_path: cert_path_buf,
                key_path: key_path_buf,
                server_config,
                bundle,
                schedulers: Arc::new(SchedulerIdentities::new()),
                watcher_keepalive: Arc::clone(control.watcher()),
            }),
        })
    }

    /// The identities the scheduler presents, as this executor last observed
    /// them at the scheduler's addresses.
    #[must_use]
    pub fn scheduler_identities(&self) -> &Arc<SchedulerIdentities> {
        &self.inner.schedulers
    }

    /// Whether this node's own certificate is valid for `host` — the host it
    /// advertises to its peers. A node advertises only an address its
    /// certificate names.
    #[must_use]
    pub fn self_certificate_names_host(&self, host: &str) -> bool {
        self.inner.bundle.self_certificate_names_host(host)
    }

    /// The subject of this node's own certificate, for messages.
    #[must_use]
    pub fn self_subject(&self) -> String {
        self.inner.bundle.self_subject()
    }

    /// Records how this node is reached by its peers, so a later certificate
    /// reload that drops the advertise host is rejected (see
    /// [`pki::ClusterPkiBundle::set_advertise_identity`]).
    pub fn set_advertise_identity(&self, node_kind: &str, node_id: &str, host: &str) {
        self.inner
            .bundle
            .set_advertise_identity(node_kind, node_id, host);
    }

    /// Connects to each of the scheduler addresses `addresses` (URLs or
    /// `host:port`) and records the identity the scheduler presents at each, so
    /// requests this executor serves can be told to come from the scheduler.
    /// An address that cannot be reached keeps the identity last observed there.
    pub async fn observe_schedulers(&self, addresses: &[String]) {
        let observations = addresses.iter().map(|address| async move {
            let (host, port) = scheduler_host_and_port(address)?;
            match self
                .inner
                .bundle
                .observe_peer_identity(&host, port, OBSERVE_SCHEDULER_TIMEOUT)
                .await
            {
                Ok(identity) => Some((address.clone(), identity)),
                Err(err) => {
                    tracing::debug!(
                        "Failed to read the certificate of the scheduler at '{address}': {err}"
                    );
                    None
                }
            }
        });
        let observed = futures::future::join_all(observations)
            .await
            .into_iter()
            .flatten()
            .collect();
        self.inner.schedulers.record(addresses, observed);
    }

    /// Reloadable `rustls::ServerConfig` for accepting inbound mTLS
    /// connections (h2 ALPN, mandatory client cert).
    #[must_use]
    pub fn server_config(&self) -> Arc<rustls::ServerConfig> {
        Arc::clone(&self.inner.server_config)
    }

    /// Snapshot of the current outbound `ClientTlsConfig`. Cheap to call
    /// per connection — callers should prefer doing so over caching, since
    /// only fresh snapshots reflect on-disk rotation.
    #[must_use]
    pub fn client_tls_config(&self) -> ClientTlsConfig {
        (*self.inner.bundle.client_tls_config()).clone()
    }

    /// Paths the watcher is monitoring — exposed for tests.
    #[must_use]
    #[doc(hidden)]
    pub fn watched_paths_for_tests(&self) -> (PathBuf, PathBuf, PathBuf) {
        (
            self.inner.ca_path.clone(),
            self.inner.cert_path.clone(),
            self.inner.key_path.clone(),
        )
    }

    /// Atomic PKI bundle backing this cluster TLS config. Exposed for
    /// tests that introspect the bundle (e.g. fingerprint comparisons).
    #[must_use]
    #[doc(hidden)]
    pub fn bundle_for_tests(&self) -> Arc<pki::ClusterPkiBundle> {
        Arc::clone(&self.inner.bundle)
    }
}

/// Logged when a cluster node is started with `--allow-insecure-connections`.
const INSECURE_CONNECTIONS_WARNING: &str = "Cluster connections are not authenticated or encrypted because `--allow-insecure-connections` is set. Use only on a trusted network for local development and testing. For secure clusters, create certificates with `spice cluster tls init` and `spice cluster tls add <node-name>` and set the `--node-mtls-*` flags.";

fn io_other<E: std::fmt::Display>(err: E) -> io::Error {
    io::Error::other(err.to_string())
}

/// Cluster configuration with eagerly loaded TLS config.
///
/// This struct wraps `ClusterConfig` and caches the `ClusterTlsConfig` on creation
/// to avoid reading certificate files repeatedly.
#[derive(Debug, Default)]
pub struct ResolvedClusterConfig {
    config: ClusterConfig,
    /// Cached cluster TLS config for mTLS when configured.
    tls_config: Option<ClusterTlsConfig>,
    /// Pre-computed scheduler URL string for Ballista configuration.
    scheduler_url: Option<String>,
    /// Resolved scheduler address URL (with scheme inferred if omitted).
    scheduler_address_url: Option<Url>,
    /// Advertise address with port stripped (if present in the original input).
    node_advertise_host: Option<String>,
    /// Instance identity set for this runtime instead of the process-wide one.
    instance_id: Option<String>,
    /// The commit this process was built from.
    build_commit: Option<&'static str>,
}

impl ResolvedClusterConfig {
    /// Creates a new `ResolvedClusterConfig` from the given `ClusterConfig`, eagerly loading
    /// the TLS configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Cluster mode is set but TLS certificates are not fully specified
    /// - Cluster mode is set but advertise address is not specified
    /// - Certificate files cannot be read
    pub fn try_new(config: ClusterConfig) -> std::io::Result<Self> {
        Self::try_new_with_tls(config, None)
    }

    /// Like [`Self::try_new`] but takes the process-wide
    /// [`runtime_tls::TlsControl`] so cluster mTLS reload events flow
    /// through the same watcher as public TLS. Production callers
    /// should always go through this constructor; the no-arg
    /// `try_new` is preserved for tests that don't need centralization.
    pub fn try_new_with_tls(
        config: ClusterConfig,
        control: Option<&runtime_tls::TlsControl>,
    ) -> std::io::Result<Self> {
        // Cluster mTLS configuration must be complete when provided
        let tls_config = match (
            &config.node_mtls_ca_certificate_file,
            &config.node_mtls_certificate_file,
            &config.node_mtls_key_file,
        ) {
            (Some(ca_path), Some(cert_path), Some(key_path)) => {
                // Use the shared TlsControl when available; otherwise
                // (test path) spin up a private one whose lifetime is
                // tied to the resulting `ClusterTlsConfig` via the
                // bundle's registered callback.
                let owned_control;
                let control_ref = if let Some(c) = control {
                    c
                } else {
                    owned_control =
                        runtime_tls::TlsControl::new().map_err(|e| io_other(e.to_string()))?;
                    &owned_control
                };
                Some(ClusterTlsConfig::try_new(
                    ca_path,
                    cert_path,
                    key_path,
                    control_ref,
                )?)
            }
            (None, None, None) => None,
            _ => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "Cluster mTLS requires all of: --node-mtls-ca-certificate-file, --node-mtls-certificate-file, --node-mtls-key-file",
                ));
            }
        };

        // A scheduler or executor, explicit or implied by `--scheduler-address`.
        let is_cluster_role = config.cluster_role().is_some();

        // Validate all cluster role requirements at once
        if is_cluster_role {
            let mut missing_flags = Vec::new();

            if tls_config.is_none() && !config.allow_insecure_connections {
                missing_flags.push(
                    "--node-mtls-ca-certificate-file, --node-mtls-certificate-file, --node-mtls-key-file",
                );
            }
            if config.node_advertise_address.is_none() {
                missing_flags.push("--node-advertise-address");
            }

            if !missing_flags.is_empty() {
                let certificate_hint = if tls_config.is_none() {
                    " Create cluster certificates with `spice cluster tls init` and `spice cluster tls add <node-name>`, or use `--allow-insecure-connections` for local development and testing."
                } else {
                    ""
                };
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "Cluster mode requires the following flags: {}.{certificate_hint}",
                        missing_flags.join(", ")
                    ),
                ));
            }

            if tls_config.is_none() && config.allow_insecure_connections {
                tracing::warn!("{INSECURE_CONNECTIONS_WARNING}");
            }
        }

        // Determine the scheme based on TLS config or insecure flag
        let inferred_scheme = if tls_config.is_some() {
            "https"
        } else {
            "http"
        };

        // Pre-compute scheduler URL from advertise address
        let bind_port = config.node_port();
        let node_advertise_host = config.node_advertise_address.as_ref().map(|addr| {
            // Extract just the host, ignoring any port - always use bind_port
            if let Ok(socket_addr) = addr.parse::<SocketAddr>() {
                // Full socket address - strip the port with deprecation warning
                tracing::warn!("Port in --node-advertise-address will be ignored. Using port {bind_port} from --node-bind-address.");
                socket_addr.ip().to_string()
            } else if let Some((host_part, port_part)) = addr.rsplit_once(':') {
                // Check if this looks like host:port
                if port_part.parse::<u16>().is_ok() && !host_part.is_empty() {
                    tracing::warn!("Port in --node-advertise-address will be ignored. Using port {bind_port} from --node-bind-address.");
                    host_part.trim_matches(['[', ']']).to_string()
                } else {
                    // Not a valid port, use as-is (e.g. IPv6 without brackets)
                    addr.clone()
                }
            } else {
                // No colon - just a hostname
                addr.clone()
            }
        });
        let scheduler_url = node_advertise_host
            .as_ref()
            .map(|host| format!("{inferred_scheme}://{host}:{bind_port}"));

        // Resolve scheduler address URL, inferring scheme if omitted and default port if not provided
        let scheduler_address_url = config
            .scheduler_address
            .as_ref()
            .map(|addr| {
                // Check if scheme is already present
                let url = if addr.starts_with("http://") || addr.starts_with("https://") {
                    Url::parse(addr)
                } else {
                    // Infer scheme from TLS config
                    Url::parse(&format!("{inferred_scheme}://{addr}"))
                }?;

                // If no port is specified, use the default cluster port (50052)
                if url.port().is_none() {
                    let mut url_with_port = url;
                    url_with_port
                        .set_port(Some(50052))
                        .map_err(|()| url::ParseError::InvalidPort)?;
                    Ok(url_with_port)
                } else {
                    Ok(url)
                }
            })
            .transpose()
            .map_err(|e: url::ParseError| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("Invalid --scheduler-address URL: {e}"),
                )
            })?;

        Ok(Self {
            config,
            tls_config,
            scheduler_url,
            scheduler_address_url,
            node_advertise_host,
            instance_id: None,
            build_commit: None,
        })
    }

    /// Sets the commit this process was built from; `unknown` for a build
    /// outside a Git checkout.
    #[must_use]
    pub fn with_build_commit(mut self, commit: &'static str) -> Self {
        self.build_commit = (commit != "unknown").then_some(commit);
        self
    }

    /// The version and commit of this build. Instances exchange query plans only
    /// with their own build, as the version alone does not tell two builds of an
    /// unreleased version apart. `None` when the commit is not known.
    #[must_use]
    pub(crate) fn build(&self) -> Option<String> {
        self.build_commit
            .map(|commit| format!("{}+{commit}", env!("CARGO_PKG_VERSION")))
    }

    /// Sets the instance identity of this runtime, for processes that run several
    /// cluster nodes, such as integration tests.
    #[must_use]
    pub fn with_instance_id(mut self, instance_id: impl Into<String>) -> Self {
        self.instance_id = Some(instance_id.into());
        self
    }

    /// The identity this node registers under in shared cluster state:
    /// [`util::instance_id::instance_id`] unless set with [`Self::with_instance_id`].
    /// Distinct from the advertise address, which is how other nodes reach it.
    #[must_use]
    pub fn instance_id(&self) -> &str {
        match &self.instance_id {
            Some(instance_id) => instance_id,
            None => util::instance_id::instance_id(),
        }
    }

    /// The role this runtime runs as, including the executor role implied by
    /// `--scheduler-address`.
    #[must_use]
    pub fn role(&self) -> Role {
        self.config.effective_role()
    }

    /// Returns the fully qualified URL that this node advertises to other
    /// cluster nodes for its Flight service, which listens on `port`.
    fn node_advertise_url(&self, port: u16) -> String {
        let protocol = if self.tls_enabled() { "https" } else { "http" };
        format!(
            "{}://{}:{}",
            protocol,
            self.node_advertise_address()
                .unwrap_or(&self.config.node_bind_address.ip().to_string()),
            port
        )
    }

    /// Returns the effective cluster role, `None` for a server or sidecar.
    ///
    /// This accounts for the implicit executor role: if `--scheduler-address` is set
    /// but no explicit `--role` is specified, this returns `ClusterRole::Executor`.
    #[must_use]
    pub fn effective_role(&self) -> Option<ClusterRole> {
        self.config.cluster_role()
    }

    /// Returns the cluster bind address.
    #[must_use]
    pub fn node_bind_address(&self) -> SocketAddr {
        self.config.node_bind_address
    }

    /// Returns the scheduler URL (for executors).
    /// The scheme is inferred from TLS configuration if omitted in the original input.
    #[must_use]
    pub fn scheduler_address(&self) -> Option<&Url> {
        self.scheduler_address_url.as_ref()
    }

    /// Returns the scheduler URL as a string for use in Ballista configuration.
    ///
    /// This is constructed from the advertise address during initialization.
    /// Returns `None` if advertise address was not configured.
    #[must_use]
    pub fn scheduler_url_string(&self) -> Option<&str> {
        self.scheduler_url.as_deref()
    }

    /// Returns the advertise address (host only, with any port stripped).
    #[must_use]
    pub fn node_advertise_address(&self) -> Option<&str> {
        self.node_advertise_host.as_deref()
    }

    /// Returns the cluster TLS config if configured.
    #[must_use]
    pub fn tls_config(&self) -> Option<&ClusterTlsConfig> {
        self.tls_config.as_ref()
    }

    /// Returns whether cluster mTLS is enabled.
    #[must_use]
    pub fn tls_enabled(&self) -> bool {
        self.tls_config.is_some()
    }

    /// Returns whether this node allows insecure cluster communication.
    #[must_use]
    pub fn allow_insecure_connections(&self) -> bool {
        self.config.allow_insecure_connections
    }

    /// Returns a fresh `ClientTlsConfig` snapshot for connecting to other
    /// cluster nodes. Reflects on-disk rotation each call.
    #[must_use]
    pub fn client_tls_config(&self) -> Option<ClientTlsConfig> {
        self.tls_config
            .as_ref()
            .map(ClusterTlsConfig::client_tls_config)
    }

    /// Reloadable rustls server config for accepting inbound mTLS
    /// connections (h2 ALPN). `None` if cluster mTLS is disabled.
    #[must_use]
    pub fn cluster_server_config(&self) -> Option<Arc<rustls::ServerConfig>> {
        self.tls_config
            .as_ref()
            .map(ClusterTlsConfig::server_config)
    }

    /// Get the node's advertise address for node identification
    pub fn node_id(&self) -> String {
        self.scheduler_url_string()
            .or_else(|| self.node_advertise_address())
            .map_or_else(|| self.node_bind_address().to_string(), str::to_string)
    }

    /// Returns the canonical `<host>:<port>` form used as the `node_id`
    /// attribute on cluster metrics. Strips any URL scheme from the
    /// configured advertise value and pairs the advertise host with the
    /// configured bind port, so series line up with the executor identity
    /// registered in the cluster control plane.
    ///
    /// Note: if an executor fell back to a dynamic port at flight-server
    /// bind time, the configured port here may diverge from the actually
    /// bound port. That edge case is not corrected by this helper.
    #[must_use]
    pub fn metrics_node_id(&self) -> String {
        let port = self.node_bind_address().port();
        if let Some(host) = self.node_advertise_address() {
            return format!("{host}:{port}");
        }
        self.node_bind_address().to_string()
    }
}

/// Creates & binds a Ballista scheduler to the Runtime handle, then updates status
/// Checks that this node's own cluster certificate names `advertise_host`, the
/// address other cluster nodes connect to it at, and arms the same check for
/// later certificate reloads, which keep the current certificate on a mismatch
/// (spiceai/spiceai#16481). On a mismatch, logs and returns the startup message.
fn ensure_certificate_names_advertise_address(
    tls: &ClusterTlsConfig,
    node_kind: &str,
    node_id: &str,
    advertise_host: &str,
) -> Result<(), String> {
    tls.set_advertise_identity(node_kind, node_id, advertise_host);
    if tls.self_certificate_names_host(advertise_host) {
        return Ok(());
    }
    let message = runtime_cluster::peer::advertise_address_mismatch_message(
        runtime_cluster::peer::MismatchSite::Startup,
        node_kind,
        node_id,
        &tls.self_subject(),
        advertise_host,
    );
    tracing::error!("{message}");
    Err(message)
}

pub async fn initialize_cluster_scheduler(rt: &Arc<Runtime>) -> crate::Result<()> {
    // Executors connect to a scheduler at the address it advertises, so a
    // scheduler whose certificate does not name that address is unreachable:
    // refuse to start rather than serve a cluster no executor can join.
    if let (Some(tls), Some(advertise_host)) = (
        rt.df.cluster_config.tls_config(),
        rt.df.cluster_config.node_advertise_address(),
    ) {
        ensure_certificate_names_advertise_address(
            tls,
            "scheduler",
            rt.df.cluster_config.instance_id(),
            advertise_host,
        )
        .map_err(|message| crate::Error::FailedToStartClusterScheduler {
            source: message.into(),
        })?;
    }

    let (scheduler, executor_stream_registry) = create_scheduler_server(rt).await?;

    rt.df
        .bind_scheduler_server(Arc::new(scheduler))
        .boxed()
        .context(FailedToStartClusterSchedulerSnafu)?;

    rt.df
        .bind_executor_stream_registry(executor_stream_registry)
        .boxed()
        .context(FailedToStartClusterSchedulerSnafu)?;

    rt.status
        .update_cluster("scheduler", ComponentStatus::Ready);

    Ok(())
}

pub(crate) async fn initialize_cluster_scheduler_future(
    rt: &Arc<Runtime>,
    scheduler_executor_registry: Arc<ExecutorRegistry>,
    scheduler_peers: Arc<RwLock<SchedulerPeers>>,
) -> crate::Result<Option<Pin<Box<dyn Future<Output = crate::Result<()>> + Send + 'static>>>> {
    initialize_cluster_scheduler(rt).await?;
    // Start internal cluster server for scheduler on separate port
    let internal_server_shutdown = CancellationToken::new();
    let cloned_shutdown = internal_server_shutdown.clone();
    let internal_server_rt = Arc::clone(rt);
    let internal_server_peers = Arc::clone(&scheduler_peers);
    let scheduler_executor_registry_clone = Arc::clone(&scheduler_executor_registry);
    let internal_server_fut = async move {
        start_internal_cluster_server(
            internal_server_rt,
            Some(cloned_shutdown),
            scheduler_executor_registry_clone,
            internal_server_peers,
        )
        .await
        .context(UnableToStartClusterServerSnafu)
    };
    let self_for_task = Arc::clone(rt);
    #[expect(clippy::type_complexity)]
    let mut futures: Vec<Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'static>>> =
        vec![Box::pin(
            self_for_task
                .start_runtime_task(
                    CLUSTER_INTERNAL_SERVER,
                    Some(internal_server_shutdown),
                    internal_server_fut,
                )
                .await,
        )];

    #[cfg(feature = "models")]
    {
        let placer_shutdown = CancellationToken::new();
        let placer = model_placer::ModelPlacer::new(
            Arc::clone(rt),
            Arc::clone(&scheduler_executor_registry),
            Arc::clone(&scheduler_peers),
        );
        let placer_cancel = placer_shutdown.clone();
        futures.push(Box::pin(
            self_for_task
                .start_runtime_task(
                    crate::CLUSTER_MODEL_PLACER,
                    Some(placer_shutdown),
                    placer.run(placer_cancel),
                )
                .await,
        ));
    }

    let Some(app) = rt.read_app().await else {
        tracing::warn!(
            "No app found in runtime during cluster scheduler initialization; skipping scheduler registry and partition manager setup"
        );
        return Ok(None);
    };

    if let Some(config) = app.runtime.resolved_scheduler() {
        if rt.partition_store().is_some() {
            // Only accelerations with `partition_by` are partition-sharded across
            // executors. Each executor loads an acceleration without it whole, and a
            // query reads it from one executor, so it is not a startup error.
            let unpartitioned = partition::unpartitioned_accelerated_components(&app);
            if !unpartitioned.is_empty() {
                tracing::info!(
                    components = ?unpartitioned,
                    "Accelerated components without `partition_by` are loaded whole by each executor and each query reads them from one executor (not partition-sharded; async queries reject them)"
                );
            }

            // Seed partition metadata for all accelerated tables. Requires the
            // PartitionService to have been wired onto `DataFusion` during
            // builder setup.
            let df = rt.datafusion();
            if let Some(partition_service) = df.partition_service.as_ref()
                && let Err(err) =
                    partition::initialize_partition_metadata(partition_service, &df, &app).await
            {
                tracing::warn!(
                    "Failed to initialize partition metadata during scheduler startup: {err}"
                );
            } else if df.partition_service.is_none() {
                tracing::warn!(
                    "PartitionService not initialized on DataFusion; skipping partition metadata seeding"
                );
            }

            // Start partition assignment task
            let pa_shutdown = CancellationToken::new();
            let pa_config = match PartitionAssignmentConfig::try_from(config.clone()) {
                Ok(cfg) => cfg,
                Err(err) => {
                    tracing::warn!(
                        "Failed to parse partition assignment config, partition assignment task will not be started: {err}"
                    );
                    return Ok(None);
                }
            };
            // Register partition_metadata as Initializing so `/v1/ready`
            // waits for metadata seeding to complete before reporting ready.
            rt.status
                .update_component_status("partition_metadata", ComponentStatus::Initializing);

            let pa_task = PartitionAssignmentTask::new(
                rt.datafusion(),
                Arc::clone(&rt.status),
                pa_config.interval,
                pa_shutdown.clone(),
            );

            futures.push(Box::pin(
                self_for_task
                    .start_runtime_task(
                        CLUSTER_PARTITION_ASSIGNMENT_TASK,
                        Some(pa_shutdown),
                        async move {
                            pa_task
                                .run()
                                .await
                                .boxed()
                                .context(FailedToRegisterSchedulerSnafu)
                        },
                    )
                    .await,
            ));
        }

        let registry_shutdown = CancellationToken::new();
        let registry_shutdown_for_task = registry_shutdown.clone();
        let peers = Arc::clone(&scheduler_peers);
        let self_ref = Arc::clone(rt);
        let cluster_state = rt.cluster_state();
        let heartbeats = rt.scheduler_heartbeats();
        let scheduler_state = app.runtime.scheduler_state();
        let scheduler_registry_fut = self_for_task
            .start_runtime_task(
                CLUSTER_SCHEDULER_REGISTRY,
                Some(registry_shutdown_for_task),
                async move {
                    let (Some(cluster_state), Some(heartbeats)) = (cluster_state, heartbeats)
                    else {
                        return Err(crate::Error::FailedToRegisterScheduler {
                            source: Box::new(std::io::Error::other(
                                "cluster state store not initialized for scheduler role",
                            )),
                        });
                    };
                    start_scheduler_registry(
                        self_ref,
                        scheduler_state.as_ref(),
                        registry_shutdown.clone(),
                        peers,
                        cluster_state,
                        heartbeats,
                    )
                    .await
                    .map_err(|err| crate::Error::FailedToRegisterScheduler {
                        source: Box::new(err),
                    })
                },
            )
            .await;
        futures.push(Box::pin(scheduler_registry_fut));
    }

    Ok(Some(Box::pin(async move {
        try_join_all(futures).await.map(|_| ())
    })))
}

/// Creates a Ballista executor, binds it to the `Runtime` handle, and returns its configured
/// work loop as a future
pub async fn initialize_cluster_executor(
    rt: Arc<Runtime>,
    shutdown_token: CancellationToken,
) -> crate::Result<impl Future<Output = crate::Result<()>>> {
    // Register as Initializing immediately so `Runtime::status().is_ready()`
    // (and harness `runtime_ready_check`) cannot return true from dataset-only
    // readiness while task slots are still closed. Flipped to Ready only after
    // object-store bind opens slots in the startup future below.
    rt.status
        .update_cluster("executor", ComponentStatus::Initializing);

    let runtime_handle = Arc::clone(&rt);

    let runtime_producer: RuntimeProducer =
        Arc::new(move |_cfg| Ok(Arc::clone(&runtime_handle.df.ctx.runtime_env())));

    // Get scheduler URL - required for executors
    let Some(scheduler_url) = rt.df.cluster_config.scheduler_address() else {
        return Err(FailedToStartClusterExecutor {
            source: "--scheduler-address is required for executor mode"
                .to_string()
                .into(),
        });
    };

    let client_tls_config = rt.df.cluster_config.client_tls_config();
    let tls_enabled = client_tls_config.is_some();

    // Use the configured node_bind_address for the executor flight server.
    // Fall back to dynamic port assignment if binding fails (e.g., port already in use).
    let cluster_bind_addr = rt.df.cluster_config.node_bind_address();
    let bind_addr = if let Ok(bound_addr) = TcpListener::bind(cluster_bind_addr)
        .await
        .and_then(|l| l.local_addr())
    {
        bound_addr
    } else if let Ok(dynamic_addr) = TcpListener::bind((cluster_bind_addr.ip(), 0))
        .await
        .and_then(|l| l.local_addr())
    {
        tracing::warn!(
            "Unable to bind executor flight server to {cluster_bind_addr}, using dynamic port {dynamic_addr}"
        );
        dynamic_addr
    } else {
        return Err(FailedToStartClusterExecutor {
            source: format!(
                "Unable to bind executor Flight service to configured address ({cluster_bind_addr}) or fallback"
            )
            .into(),
        });
    };

    // Determine the advertise host and port for executor registration
    // node_advertise_address() returns host-only (port already stripped during config resolution)
    let (advertise_host, advertise_port) =
        if let Some(advertise_host) = rt.df.cluster_config.node_advertise_address() {
            (advertise_host.to_string(), bind_addr.port())
        } else {
            // Fall back to hostname and bind_addr port
            let hostname = gethostname::gethostname().into_string().map_err(|_| {
                FailedToStartClusterExecutor {
                    source: "Unable to determine executor hostname".to_string().into(),
                }
            })?;
            (hostname, bind_addr.port())
        };

    // Where schedulers reach this executor's Flight service.
    let flight_url = rt.df.cluster_config.node_advertise_url(advertise_port);

    let executor_id = rt.df.cluster_config.instance_id().to_string();
    // Tells the scheduler this process apart from an earlier run under the same
    // id. A UUIDv7 sorts by creation time, so a later run's id compares greater.
    let process_id = uuid::Uuid::now_v7().to_string();

    // Before this executor registers, check its own certificate names the
    // address it advertises. The scheduler would otherwise refuse the
    // registration; failing here puts the error in this executor's own log, where
    // the operator who just deployed it is looking.
    if let Some(tls) = rt.df.cluster_config.tls_config() {
        ensure_certificate_names_advertise_address(tls, "executor", &executor_id, &advertise_host)
            .map_err(|message| FailedToStartClusterExecutor {
                source: message.into(),
            })?;
    }

    // Fetch the app definition from the scheduler to get temp_directory for the work_dir.
    // This ensures shuffle files are written to the configured directory.
    //
    // The app definition this client fetches is what carries the `cluster_grpc_*`
    // params, so this one channel necessarily uses the defaults.
    let mut cluster_client = create_cluster_service_client(
        scheduler_url,
        client_tls_config.clone(),
        &ClusterGrpcClientConfig::default(),
    )
    .await?;

    let initial_scheduler_addresses =
        match cluster_client.get_schedulers(GetSchedulersRequest {}).await {
            Ok(response) => {
                let schedulers = response.into_inner().schedulers;
                let scheduler_addresses = schedulers
                    .iter()
                    .map(|scheduler| scheduler.advertise_address.clone())
                    .collect::<Vec<_>>();
                tracing::info!("Scheduler membership: {:?}", scheduler_addresses);
                scheduler_addresses
            }
            Err(status) => {
                tracing::warn!("Failed to get scheduler membership from scheduler: {status}");
                Vec::new()
            }
        };

    // Read the certificate the scheduler presents at each of its addresses before
    // this executor registers, so its Flight server tells the scheduler's requests
    // from other nodes' from the first one.
    if let Some(tls) = rt.df.cluster_config.tls_config() {
        tls.observe_schedulers(&scheduler_addresses_with(
            scheduler_url,
            &initial_scheduler_addresses,
        ))
        .await;
    }

    let app_definition_request = GetAppDefinitionRequest {
        object_store_key_version: OBJECT_STORE_KEY_VERSION,
        executor_id: executor_id.clone(),
    };

    let response = cluster_client
        .get_app_definition(app_definition_request)
        .await
        .map_err(|status| FailedToStartClusterExecutor {
            source: format!("Failed to get app definition from scheduler: {status}").into(),
        })?;

    let get_app_response = response.into_inner();
    require_object_store_key_version(get_app_response.object_store_key_version)?;
    let app_json = get_app_response.app_json;
    let ddl_statements = get_app_response.ddl_statements;
    let ddl_version = get_app_response.ddl_version;

    let app_def: App = serde_json::from_str(&app_json)
        .boxed()
        .context(FailedToStartClusterExecutorSnafu)?;

    let scheduler_grpc_client_for_manager =
        ClusterGrpcClientConfig::from_params(&app_def.runtime.params);

    // Resolve executor settings from the scheduler's app definition before the
    // executor Flight server starts.
    rt.rate_limits.set_flight_write_enabled(
        app_def
            .runtime
            .flight
            .clone()
            .unwrap_or_default()
            .do_put_rate_limit_enabled,
    );

    // Get shuffle_location from app params; if set to a path (not "memory"), use it as work_dir
    // Otherwise fall back to temp_directory from query config or system temp dir
    // Note: shuffle_memory_mode and object store config is set via the scheduler's override_session_builder
    let shuffle_location = app_def.runtime.params.get("shuffle_location");

    // Determine work_dir for executor:
    // - For "memory" mode or object store paths (s3://, abfs://), use temp_directory as fallback
    // - For local disk paths, use the specified path
    let work_dir = match shuffle_location.map(String::as_str) {
        Some("memory") => {
            // Memory mode: use temp_directory as fallback for any local work
            app_def
                .runtime
                .query
                .as_ref()
                .and_then(|q| q.temp_directory.clone())
                .unwrap_or_else(|| env::temp_dir().to_string_lossy().to_string())
        }
        Some(loc)
            if loc.starts_with("s3://")
                || loc.starts_with("abfs://")
                || loc.starts_with("az://") =>
        {
            // Object store mode: shuffle data goes to object store, but executor still needs local work_dir
            app_def
                .runtime
                .query
                .as_ref()
                .and_then(|q| q.temp_directory.clone())
                .unwrap_or_else(|| env::temp_dir().to_string_lossy().to_string())
        }
        Some(loc) => {
            // Local disk mode with explicit path. Ensure it exists: the executor
            // mounts its data volume (e.g. `/data`) but a configured shuffle
            // subdirectory (e.g. `/data/ballista-shuffle/<run>`) will not exist
            // yet, and Ballista uses the work_dir as-is without creating it — so
            // shuffle writes would fail. Create it (idempotent) rather than only
            // warning.
            let path = std::path::Path::new(loc);
            if !path.exists() {
                match std::fs::create_dir_all(path) {
                    Ok(()) => tracing::info!("Created shuffle_location directory '{}'", loc),
                    Err(e) => tracing::warn!(
                        "shuffle_location '{}' does not exist and could not be created: {e}. Ensure it is writable by the executor process.",
                        loc
                    ),
                }
            }
            loc.to_string()
        }
        None => {
            // Default: use temp_directory
            app_def
                .runtime
                .query
                .as_ref()
                .and_then(|q| q.temp_directory.clone())
                .unwrap_or_else(|| env::temp_dir().to_string_lossy().to_string())
        }
    };

    // Log shuffle configuration
    // Normalize shuffle_format based on feature availability
    let raw_shuffle_format = app_def
        .runtime
        .params
        .get("shuffle_format")
        .map_or("arrow_ipc", String::as_str);

    #[cfg(feature = "vortex")]
    let shuffle_format = raw_shuffle_format;

    #[cfg(not(feature = "vortex"))]
    let shuffle_format = {
        if raw_shuffle_format == "vortex" {
            tracing::warn!(
                "Vortex shuffle format requested but 'vortex' feature is not enabled. Executor will use ArrowIpc."
            );
            "arrow_ipc"
        } else {
            raw_shuffle_format
        }
    };
    let shuffle_location_display = shuffle_location.map_or("disk (temp_directory)", String::as_str);
    tracing::info!(
        "Executor shuffle configuration: shuffle_format={}, shuffle_location={}, work_dir={}",
        shuffle_format,
        shuffle_location_display,
        work_dir
    );

    let app_def = Arc::new(app_def);

    // The CPU budget is always at least one core, so this only saturates on a
    // machine with more than 4 billion of them.
    let concurrent_tasks =
        u32::try_from(cpu_budget::cpu_budget().cluster_executor_concurrent_tasks())
            .unwrap_or(u32::MAX);

    let executor_meta = ExecutorRegistration {
        id: executor_id.clone(),
        // flight service - use advertise address for scheduler to contact this executor
        host: Some(advertise_host.clone()),
        port: u32::from(advertise_port),
        // grpc_port is used only for push mode, and not initialized for pull mode (default)
        grpc_port: 0,
        specification: Some(ExecutorSpecification {
            resources: vec![ExecutorResource {
                resource: Some(Resource::Vcores(concurrent_tasks)),
            }],
        }),
        os_info: None,
        ballista_protocol_version: ballista_core::BALLISTA_PROTOCOL_VERSION,
    };

    // Use advertise address as node_id for metrics
    let metrics_node_id = format!("{advertise_host}:{advertise_port}");

    // Configure executor session config with shuffle locality metrics callback
    let config_producer_tls = client_tls_config.clone();
    let config_producer_node_id = metrics_node_id.clone();
    let config_producer: ConfigProducer = Arc::new(move || {
        let mut config = SessionConfig::new_with_ballista()
            .with_option_extension(SpiceClusterConfig::default())
            .with_option_extension(SpiceRequestContextConfig::default())
            .with_ballista_use_tls(tls_enabled)
            // Use 100MB max message size to match other gRPC configurations in the codebase.
            // The default Ballista config is 16MB which is too small for shuffle operations
            // with large batches.
            .with_ballista_grpc_client_max_message_size(100 * 1024 * 1024)
            // Enable shuffle locality metrics callback to track local vs remote shuffle reads
            .with_ballista_shuffle_read_metrics_callback(
                metrics_collector::OtelShuffleReadMetricsCallback::new_arc(
                    config_producer_node_id.clone(),
                ),
            );

        if let Some(tls_config) = config_producer_tls.clone() {
            config = config.with_ballista_override_create_grpc_client_endpoint({
                Arc::new(move |ep| ep.tls_config(tls_config.clone()).boxed())
            });
        }

        config
    });

    let metrics_collector =
        metrics_collector::OtelExecutorMetricsCollector::new(metrics_node_id.clone());

    // Record task slots capacity for utilization metrics
    runtime_metrics::cluster::set_executor_task_slots(
        &metrics_node_id,
        u64::from(concurrent_tasks),
    );

    let executor = Arc::new(Executor::new(
        executor_meta,
        &work_dir,
        runtime_producer,
        config_producer,
        Arc::new(executor_function_registry()),
        Arc::new(metrics_collector),
        concurrent_tasks as usize,
        None,
    ));

    let codec: BallistaCodec<LogicalPlanNode, PhysicalPlanNode> = BallistaCodec::new(
        SpiceLogicalCodec::new_codec(),
        SpicePhysicalCodec::new(Arc::clone(&rt))
            .boxed()
            .context(FailedToStartClusterExecutorSnafu)?,
    );

    rt.df
        .bind_executor(Arc::clone(&executor))
        .boxed()
        .context(FailedToStartClusterExecutorSnafu)?;

    let (tx_ready, rx_ready) = oneshot::channel::<String>();
    let readiness_sender = Arc::new(Mutex::new(Some(tx_ready)));

    // Shared semaphore for task slot management across all scheduler poll loops.
    // Start with 0 permits so the executor heartbeats/registers but accepts no
    // tasks until object stores are bound (poll loops report num_free_slots=0
    // in the meantime). Permits are added in the startup future after
    // `executor_bind_object_stores` succeeds.
    let available_task_slots = Arc::new(tokio::sync::Semaphore::new(0));
    let available_task_slots_for_startup = Arc::clone(&available_task_slots);

    let scheduler_url_for_manager = scheduler_url.clone();
    let client_tls_config_for_manager = client_tls_config.clone();
    let executor_for_manager = Arc::clone(&executor);
    let codec_for_manager = codec;
    let initial_scheduler_addresses_for_manager = initial_scheduler_addresses.clone();
    let cluster_tls_for_manager = rt.df.cluster_config.tls_config().cloned();
    let available_task_slots_for_manager = Arc::clone(&available_task_slots);

    let control_stream_executor_id = executor_id.clone();
    let control_stream_process_id = process_id.clone();
    let control_stream_ballista_id = executor_id.clone();
    let control_stream_tls_config = client_tls_config.clone();
    let control_stream_initial_schedulers = initial_scheduler_addresses.clone();
    let control_stream_metrics_reader = rt.metrics_reader().cloned();
    let shutdown_token_for_manager = shutdown_token.clone();

    // Stamp the executor id onto the broadcaster that was created at builder
    // time (when executor_id wasn't yet known) so outbound messages carry the
    // right identifier.
    let outbound_broadcaster = rt.executor_outbound_broadcaster();
    if let Some(b) = outbound_broadcaster.as_ref() {
        b.set_executor_id(executor_id.clone()).await;
    }

    let partition_update_handler_rt = Arc::clone(&rt);
    let partition_update_handler: Option<
        runtime_cluster::control_stream_client::PartitionUpdateHandler,
    > = Some(Arc::new(move |new_partitions, removed_partitions| {
        let rt = Arc::clone(&partition_update_handler_rt);
        Box::pin(async move {
            rt.update_partition_assignments(new_partitions, removed_partitions)
                .await
                .map_err(|e| e.to_string())
        })
    }));

    let refresh_dataset_handler_rt = Arc::clone(&rt);
    let refresh_dataset_handler: Option<
        runtime_cluster::control_stream_client::RefreshDatasetHandler,
    > = Some(Arc::new(move |dataset_name, overrides_json| {
        let rt = Arc::clone(&refresh_dataset_handler_rt);
        Box::pin(async move {
            let dataset_ref = ::datafusion::common::TableReference::parse_str(&dataset_name);
            let overrides = overrides_json.and_then(|json| {
                serde_json::from_str(&json)
                    .map_err(|e| {
                        tracing::warn!(
                            "Failed to deserialize refresh overrides for {dataset_name}: {e}"
                        );
                        e
                    })
                    .ok()
            });

            match rt.datafusion().refresh_table(&dataset_ref, overrides).await {
                Ok(_) => {
                    tracing::info!("Successfully triggered refresh for dataset '{dataset_name}'");
                }
                Err(e) => {
                    tracing::error!("Failed to refresh dataset '{dataset_name}': {e}");
                }
            }
        })
    }));

    let place_model_rt = Arc::clone(&rt);
    let place_model_handler: runtime_cluster::control_stream_client::PlaceModelHandler =
        Arc::new(move |placement| {
            let rt = Arc::clone(&place_model_rt);
            Box::pin(async move { rt.place_model(placement).await })
        });
    let list_gpus_rt = Arc::clone(&rt);
    let list_gpus_handler: runtime_cluster::control_stream_client::ListGpusHandler =
        Arc::new(move |request| {
            list_gpus_rt.list_gpus(request);
            Box::pin(std::future::ready(()))
        });

    // Thread to handle:
    //  - periodic refresh of scheduler membership
    //  - spawning/stopping scheduler poll loops as membership changes
    //  - managing control streams for metrics and PollNow commands
    let poll_manager = tokio::spawn(async move {
        let mut pollers: HashMap<String, SchedulerPollHandle> = HashMap::new();
        let mut known_schedulers: HashSet<String> = HashSet::new();
        let mut scheduler_missing_since: HashMap<String, Instant> = HashMap::new();

        // Initialize control stream manager for metrics collection
        let mut control_stream_manager = ControlStreamManager::new(
            control_stream_executor_id,
            control_stream_process_id,
            control_stream_ballista_id,
            control_stream_tls_config,
            control_stream_metrics_reader,
            Some(Arc::clone(&executor_for_manager)),
            runtime_cluster::control_stream_client::SchedulerCommandHandlers {
                partition_update: partition_update_handler,
                refresh_dataset: refresh_dataset_handler,
                place_model: Some(place_model_handler),
                list_gpus: Some(list_gpus_handler),
            },
            outbound_broadcaster,
        );

        // Get the shared poll_now notify handle from the control stream manager.
        // When any scheduler sends a PollNow command, this will wake the poll loops.
        let poll_now_notify = control_stream_manager.poll_now_notify();

        let mut current_addresses = initial_scheduler_addresses_for_manager;
        if current_addresses.is_empty() {
            current_addresses.push(scheduler_url_for_manager.to_string());
        }

        let control_stream_addresses = if control_stream_initial_schedulers.is_empty() {
            vec![scheduler_url_for_manager.to_string()]
        } else {
            control_stream_initial_schedulers
        };
        control_stream_manager.update_schedulers(control_stream_addresses);

        update_scheduler_pollers(
            &mut pollers,
            &mut known_schedulers,
            &mut scheduler_missing_since,
            current_addresses,
            client_tls_config_for_manager.as_ref(),
            &executor_for_manager,
            &codec_for_manager,
            &readiness_sender,
            Some(&poll_now_notify),
            &available_task_slots_for_manager,
            &scheduler_grpc_client_for_manager,
        );

        let mut refresh = tokio::time::interval(SCHEDULER_REFRESH_INTERVAL);
        loop {
            tokio::select! {
                () = shutdown_token_for_manager.cancelled() => {
                    control_stream_manager
                        .notify_shutdown("runtime shutdown")
                        .await;
                    control_stream_manager.shutdown();
                    for (_, handle) in pollers.drain() {
                        handle.cancel.cancel();
                        let _ = handle.task.await;
                    }
                    break;
                }
                _ = refresh.tick() => {
                    if let Some(addresses) = fetch_scheduler_membership(
                        &scheduler_url_for_manager,
                        client_tls_config_for_manager.clone(),
                        &scheduler_grpc_client_for_manager,
                    )
                    .await
                    {
                        if addresses.is_empty() {
                            tracing::warn!(
                                "Scheduler membership refresh returned empty list; keeping existing schedulers"
                            );
                            continue;
                        }
                        // Before a new scheduler learns this executor's endpoint,
                        // so its first request is recognized as the scheduler's.
                        if let Some(tls) = cluster_tls_for_manager.as_ref() {
                            tls.observe_schedulers(&scheduler_addresses_with(
                                &scheduler_url_for_manager,
                                &addresses,
                            ))
                            .await;
                        }
                        // Update control streams with new scheduler membership
                        control_stream_manager.update_schedulers(addresses.clone());

                        update_scheduler_pollers(
                            &mut pollers,
                            &mut known_schedulers,
                            &mut scheduler_missing_since,
                            addresses,
                            client_tls_config_for_manager.as_ref(),
                            &executor_for_manager,
                            &codec_for_manager,
                            &readiness_sender,
                            Some(&poll_now_notify),
                            &available_task_slots_for_manager,
                            &scheduler_grpc_client_for_manager,
                        );
                    }
                }
            }
        }
    });

    Ok(async move {
        let _ = rx_ready
            .await
            .boxed()
            .context(FailedToStartClusterExecutorSnafu)?;

        // Bind app + object stores and open task slots before partition
        // allocation / DDL. `allocate_initial_partitions` can retry for a long
        // time while the scheduler finishes loading accelerated tables; if
        // slots stay at 0 through that window the executor is already
        // registered (heartbeats) but cannot accept recovered or queued work.
        // Pre-Fix-B behavior opened slots at process start; Fix B only needs
        // to gate on object-store bind.
        let executor_id_for_catchup = executor_id.clone();
        executor_bind_app(&rt, executor_id, app_def, client_tls_config).await?;

        // Bind object stores before DDL replay/catch-up so replayed DDL that
        // touches S3-backed catalogs cannot poison the registry with a bare
        // env-default store. Task slots stay closed until bind succeeds.
        executor_bind_object_stores(Arc::clone(&rt)).await?;

        available_task_slots_for_startup.add_permits(concurrent_tasks as usize);
        tracing::info!("Object stores bound; opening {concurrent_tasks} task slots");
        rt.status.update_cluster("executor", ComponentStatus::Ready);

        // Get initial allocation of Accelerated table partitions.
        // This also provides scheduler with executor_id to connect over FlightSQL to fetch partitions during SQL queries.
        //
        // This must be done after executor's flight service is ready to accept connections. Otherwise the scheduler will attempt to make connection and fail. Waiting until after `rx_ready` (which is done after the executor has established a network connection to the Scheduler's control plane), should give enough time for executor to bind locally for flight.
        //
        // The scheduler can legitimately return Unavailable during its own
        // startup window — while load_datasets() is still registering the
        // accelerated tables, partition expressions can't be serialized.
        // Retry with fibonacci backoff on Unavailable; surface any other error.
        let initial_partitions = {
            let mut backoff = FibonacciBackoffBuilder::new()
                .max_duration(Some(SCHEDULER_BACKOFF_MAX))
                .max_retries(Some(ALLOCATE_INITIAL_PARTITIONS_MAX_RETRIES))
                .build();
            let task_ctx = rt.datafusion().ctx.task_ctx();
            loop {
                match executor_request_initial_partitions(
                    cluster_client.clone(),
                    flight_url.clone(),
                    rt.datafusion().cluster_config.instance_id().to_string(),
                    process_id.clone(),
                    task_ctx.as_ref(),
                )
                .await
                {
                    Ok(p) => break p,
                    Err(crate::cluster::partition::Error::PartitionAllocationRequest {
                        source,
                    }) if source.code() == tonic::Code::Unavailable => {
                        let Some(delay) = backoff.next_duration() else {
                            return Err(FailedToStartClusterExecutor {
                                source: format!(
                                    "Failed to allocate initial partitions from scheduler after exhausting retries: {source}"
                                )
                                .into(),
                            });
                        };
                        tracing::debug!(
                            delay_ms = delay.as_millis(),
                            status = %source.message(),
                            "Scheduler not ready for allocate_initial_partitions; retrying"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    Err(other) => {
                        return Err(FailedToStartClusterExecutor {
                            source: format!(
                                "Failed to allocate initial partitions from scheduler: {other}"
                            )
                            .into(),
                        });
                    }
                }
            }
        };
        tracing::debug!(
            "For executor={:?}, initial accelerated table partitions={:?}",
            flight_url,
            initial_partitions.clone()
        );

        // The scheduler that allocated the partitions now holds this executor's
        // Flight endpoint. Every other scheduler, and each scheduler again after
        // its control stream reconnects, gets it over the control stream.
        if let Some(broadcaster) = rt.executor_outbound_broadcaster() {
            broadcaster
                .announce_flight_endpoint(flight_url.clone())
                .await;
            rt.report_gpus().await;
        }
        rt.set_partition_assignments(initial_partitions).await;

        // Replay DDL statements from the scheduler to create tables/schemas
        // that were added via DDL after cluster start (e.g. CREATE TABLE on a Cayenne catalog).
        if !ddl_statements.is_empty() {
            tracing::info!(
                "Replaying {} DDL statement(s) from scheduler (version {ddl_version})",
                ddl_statements.len(),
            );
            replay_ddl_statements(&rt, &ddl_statements).await;
        }

        // Catch up any DDL created between GetAppDefinition and now (TOCTOU window).
        match cluster_client
            .get_ddl_catchup(GetDdlCatchupRequest {
                executor_id: executor_id_for_catchup,
                since_version: ddl_version,
            })
            .await
        {
            Ok(response) => {
                let catchup = response.into_inner().ddl_statements;
                if !catchup.is_empty() {
                    tracing::info!(
                        "Replaying {} DDL catch-up statement(s) from scheduler",
                        catchup.len()
                    );
                    replay_ddl_statements(&rt, &catchup).await;
                }
            }
            Err(e) => {
                tracing::warn!("Failed to get DDL catch-up from scheduler: {e}");
            }
        }

        poll_manager
            .await
            .boxed()
            .context(FailedToStartClusterExecutorSnafu)?;

        Ok(())
    })
}

async fn create_scheduler_server(
    rt: &Arc<Runtime>,
) -> crate::Result<(
    SchedulerServer<LogicalPlanNode, PhysicalPlanNode>,
    ExecutorControlStreamRegistry,
)> {
    let bind_addr = rt.df.cluster_config.node_bind_address();

    // Bind Spice Datafusion configuration incl SpiceQueryPlanner as bound in `DataFusionBuilder`
    let current_context = Arc::clone(&rt.df.ctx);
    let io_runtime = rt.tokio_io_runtime();

    // Get shuffle format from spicepod runtime params
    let shuffle_format: String = {
        let app_ref = rt.app();
        let app_guard = app_ref.read().await;
        app_guard
            .as_ref()
            .and_then(|app| app.runtime.params.get("shuffle_format"))
            .cloned()
            .unwrap_or_else(|| "arrow_ipc".to_string())
    };

    // Get shuffle_location from spicepod runtime params
    // "memory" = in-memory shuffle, otherwise path for disk shuffle (defaults to temp_directory)
    let shuffle_location: Option<String> = {
        let app_ref = rt.app();
        let app_guard = app_ref.read().await;
        app_guard
            .as_ref()
            .and_then(|app| app.runtime.params.get("shuffle_location"))
            .cloned()
    };
    let shuffle_memory_mode = shuffle_location.as_deref() == Some("memory");

    // Determine shuffle storage type and URL from shuffle_location
    // - "memory" -> in-memory shuffle (no storage_type/storage_url needed)
    // - "s3://..." -> S3 object store
    // - "abfs://..." or "az://..." -> Azure object store
    // - other path or None -> local disk storage
    let (shuffle_storage_type, shuffle_storage_url): (Option<String>, Option<String>) =
        match shuffle_location.as_deref() {
            Some("memory") | None => (None, None), // Memory mode or default - handled separately
            Some(loc) if loc.starts_with("s3://") => {
                (Some("s3".to_string()), Some(loc.to_string()))
            }
            Some(loc) if loc.starts_with("abfs://") || loc.starts_with("az://") => {
                (Some("azure".to_string()), Some(loc.to_string()))
            }
            Some(loc) => (Some("local".to_string()), Some(loc.to_string())), // Explicit local path
        };

    let client_tls_config = rt.df.cluster_config.client_tls_config();
    let use_tls = client_tls_config.is_some();
    let override_create_grpc_client_endpoint: Option<SchedulerEndpointOverride> =
        client_tls_config.clone().map(|tls_config| {
            Arc::new(move |ep: Endpoint| {
                ep.tls_config(tls_config.clone())
                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
            }) as _
        });

    // Convert shuffle_format param to ballista ShuffleFormat
    #[cfg(feature = "vortex")]
    let ballista_shuffle_format = match shuffle_format.as_str() {
        "vortex" => BallistaShuffleFormat::Vortex,
        _ => BallistaShuffleFormat::ArrowIpc,
    };

    #[cfg(not(feature = "vortex"))]
    let ballista_shuffle_format = {
        if shuffle_format.as_str() == "vortex" {
            tracing::warn!(
                "Vortex shuffle format requested but 'vortex' feature is not enabled. Falling back to ArrowIpc."
            );
        }
        BallistaShuffleFormat::ArrowIpc
    };

    // Create metrics collector with the scheduler's advertise address as node_id
    let metrics_node_id = rt
        .df
        .cluster_config
        .scheduler_url_string()
        .map_or_else(|| bind_addr.to_string(), ToString::to_string);
    let scheduler_metrics_collector = Arc::new(
        metrics_collector::OtelSchedulerMetricsCollector::new(metrics_node_id.clone()),
    );

    // Create the executor stream registry for PollNow broadcasts.
    // This registry will be shared with the ClusterServiceImpl.
    let executor_stream_registry = ExecutorControlStreamRegistry::new();

    // Create callback that broadcasts PollNow to all connected executors when work is available.
    let registry_for_callback = executor_stream_registry.clone();
    let on_work_available: ballista_scheduler::config::OnWorkAvailableFn =
        Arc::new(move |reason: WorkAvailableReason| {
            let reason = match reason {
                WorkAvailableReason::JobSubmitted { job_id } => format!("job_submitted:{job_id}"),
                WorkAvailableReason::NewStagesRunnable { .. } => {
                    "tasks_completed:new_stages_runnable".to_string()
                }
            };
            registry_for_callback.broadcast_poll_now(&reason);
        });

    let registry_for_cancel = executor_stream_registry.clone();
    let on_cancel_tasks: OnCancelTasksFn =
        Arc::new(move |executor_id: &str, tasks: Vec<RunningTaskInfo>| {
            let tasks_to_cancel = tasks
                .into_iter()
                .filter_map(|task| {
                    let Ok(task_id) = u32::try_from(task.task_id) else {
                        tracing::warn!(
                            executor_id,
                            task_id = task.task_id,
                            "Skipping cancel task with out-of-range task_id"
                        );
                        return None;
                    };

                    let Ok(stage_id) = u32::try_from(task.stage_id) else {
                        tracing::warn!(
                            executor_id,
                            stage_id = task.stage_id,
                            "Skipping cancel task with out-of-range stage_id"
                        );
                        return None;
                    };

                    Some(TaskCancelInfo {
                        task_id,
                        job_id: task.job_id.to_string(),
                        stage_id,
                    })
                })
                .collect::<Vec<_>>();

            if !registry_for_cancel.send_cancel_tasks(executor_id, tasks_to_cancel) {
                tracing::warn!(
                    "Failed to send cancel tasks to executor {executor_id}: no control stream"
                );
            }
        });

    // Create InMemoryClusterState first so we can reference it in the config_producer
    let cluster_state: Arc<dyn ClusterState> = Arc::new(InMemoryClusterState::default());

    // Create an atomic counter for total executor slots, updated by a background task
    // This allows session_builder to read the value synchronously without blocking
    let total_executor_slots = Arc::new(AtomicUsize::new(0));

    // Spawn background task to periodically update total executor slots from cluster state
    let cluster_state_for_slots = Arc::clone(&cluster_state);
    let slots_counter = Arc::clone(&total_executor_slots);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            interval.tick().await;
            let metadata = cluster_state_for_slots.registered_executor_metadata().await;
            let total: usize = metadata
                .iter()
                .map(|m| m.specification.vcores as usize)
                .sum();
            let prev = slots_counter.swap(total, Ordering::Relaxed);
            if total != prev {
                tracing::info!(
                    executor_count = metadata.len(),
                    total_slots = total,
                    "Cluster executor slots updated"
                );
            }
        }
    });

    // Create the session builder that will build SessionState from SessionConfig
    // Uses the dynamic total_executor_slots to set target_partitions
    let slots_for_session = Arc::clone(&total_executor_slots);
    let session_builder: ballista_scheduler::scheduler_server::SessionBuilder =
        Arc::new(move |incoming_cfg| {
            // Get dynamic target_partitions based on cluster capacity
            let total_slots = slots_for_session.load(Ordering::Relaxed);
            let target_partitions = if total_slots > 0 { total_slots } else { 16 };

            tracing::debug!(
                total_slots,
                target_partitions,
                "Cluster session_builder: setting target_partitions based on cluster capacity"
            );

            // Inherit any `SpiceRequestContextConfig` set on the incoming
            // per-job session config (populated by
            // `Query::submit_distributed_internal`). The session builder
            // otherwise rebuilds the session config from
            // `current_context.copied_config()`, which is a shared
            // background context with no request-specific trace ids.
            let incoming_request_context = incoming_cfg
                .options()
                .extensions
                .get::<SpiceRequestContextConfig>()
                .cloned()
                .unwrap_or_default();

            let cfg = current_context
                .copied_config()
                .with_target_partitions(target_partitions)
                .with_option_extension(SpiceClusterConfig::default())
                .with_option_extension(incoming_request_context)
                // Task props carry this config to executors and replace their own
                // `use_tls`, so it decides whether shuffle fetches between executors
                // use cluster mTLS.
                .with_ballista_use_tls(use_tls)
                .with_ballista_shuffle_format(ballista_shuffle_format)
                .with_ballista_shuffle_memory_mode(shuffle_memory_mode);

            // Apply the DataFusion configuration that distributed (Ballista) execution
            // requires for correctness. The session builder rebuilds from
            // `current_context.copied_config()` (the local single-node config), and
            // this config is serialized into the task props sent to executors, so it
            // governs both the distributed plan and its execution.
            let mut cfg = apply_distributed_execution_config(cfg);

            // Apply object store shuffle configuration if specified
            if let Some(ref storage_type) = shuffle_storage_type {
                cfg = cfg.with_ballista_shuffle_storage_type(storage_type);
            }
            if let Some(ref storage_url) = shuffle_storage_url {
                cfg = cfg.with_ballista_shuffle_storage_url(storage_url);
            }

            // Filter out PartitionedTableScanRewrite from analyzer rules.
            // That rule rewrites TableScans into UNION ALL of FlightSQL partitions
            // for sync query distribution; Ballista handles distribution natively
            // for async queries, and FlightSqlExec has no codec support.
            let spice_state = current_context.as_ref().state();
            let distributed_analyzer_rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> = spice_state
                .analyzer()
                .rules
                .iter()
                .filter(|r| r.name() != "PartitionedTableScanRewrite")
                .map(Arc::clone)
                .collect();

            // Ballista's logical rules rewrite `NOT IN (subquery)` into a plain anti
            // join. Without them it plans as a null-aware anti join, which Ballista runs
            // in one task and refuses once its build side is over
            // `ballista.optimizer.broadcast_join_threshold_bytes`.
            let distributed_optimizer_rules =
                with_ballista_optimizer_rules(spice_state.optimizers());

            Ok(builder_from_existing(&spice_state)
                .with_config(cfg)
                .with_runtime_env(default_runtime_env(io_runtime.clone()))
                .with_analyzer_rules(distributed_analyzer_rules)
                .with_optimizer_rules(distributed_optimizer_rules)
                .with_physical_optimizer_rules(datafusion_and_cluster_physical_optimizers())
                .build())
        });

    // Create config_producer that dynamically sets target_partitions based on cluster capacity
    // Reads from the atomic counter updated by the background task above
    let slots_for_config = Arc::clone(&total_executor_slots);
    let config_producer: ConfigProducer = Arc::new(move || {
        let total_slots = slots_for_config.load(Ordering::Relaxed);

        // Use total slots if executors have registered, otherwise fall back to default
        let target_partitions = if total_slots > 0 { total_slots } else { 16 };

        tracing::debug!(
            total_slots,
            target_partitions,
            "Cluster config_producer: setting target_partitions based on cluster capacity"
        );

        SessionConfig::new_with_ballista()
            .with_target_partitions(target_partitions)
            .with_option_extension(SpiceClusterConfig::default())
            .with_option_extension(SpiceRequestContextConfig::default())
            .with_ballista_use_tls(use_tls)
            .with_ballista_shuffle_format(ballista_shuffle_format)
            .with_ballista_shuffle_memory_mode(shuffle_memory_mode)
    });

    // Back job state with shared object storage when a scheduler state location is
    // configured, so in-flight jobs survive scheduler loss and any scheduler can
    // resume them; otherwise keep job state in memory.
    //
    // The spicepod loads asynchronously after the runtime is built. Wait for it with
    // a fibonacci backoff and keep retrying until it loads (warning periodically)
    // rather than giving up — when a state location is configured we must honor it,
    // not silently degrade to in-memory.
    let scheduler_state = {
        let mut backoff = util::fibonacci_backoff::FibonacciBackoffBuilder::new()
            .max_retries(None)
            .build();
        let started = std::time::Instant::now();
        let mut last_warn = std::time::Instant::now();
        // Keep retrying until the spicepod loads (a configured state location must
        // be honored, never silently degraded), but stay responsive to shutdown so
        // a process told to stop while the app is still loading can't deadlock here.
        let shutdown = crate::shutdown_signal();
        tokio::pin!(shutdown);
        loop {
            if let Some(app) = rt.read_app().await {
                break app.runtime.scheduler_state();
            }
            if last_warn.elapsed() >= std::time::Duration::from_secs(30) {
                tracing::warn!(
                    "still waiting for the spicepod to load before configuring the \
                     scheduler's job state ({}s elapsed)",
                    started.elapsed().as_secs()
                );
                last_warn = std::time::Instant::now();
            }
            let delay = backoff
                .next_duration()
                .unwrap_or_else(|| std::time::Duration::from_secs(30))
                .min(std::time::Duration::from_secs(30));
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                () = &mut shutdown => {
                    return Err(crate::Error::FailedToStartClusterScheduler {
                        source: "shutdown requested while waiting for the spicepod to load".into(),
                    });
                }
            }
        }
    };
    let job_state: Arc<dyn JobState> = if let Some(scheduler_state) = scheduler_state {
        tracing::info!(
            state_location = %scheduler_state.location,
            "Scheduler using shared object-store job state"
        );
        let (store, base_prefix) =
            scheduler_registry::build_object_store(rt.as_ref(), &scheduler_state)
                .await
                .map_err(|e| crate::Error::FailedToStartClusterScheduler {
                    source: Box::new(e),
                })?;
        let codec: BallistaCodec<LogicalPlanNode, PhysicalPlanNode> = BallistaCodec::new(
            SpiceLogicalCodec::new_codec(),
            SpicePhysicalCodec::new(Arc::clone(rt))
                .boxed()
                .context(FailedToStartClusterSchedulerSnafu)?,
        );
        Arc::new(runtime_cluster::shared_job_state::SharedJobState::new(
            metrics_node_id,
            store,
            base_prefix,
            codec,
            session_builder,
            config_producer,
        ))
    } else {
        Arc::new(InMemoryJobState::new(
            metrics_node_id,
            session_builder,
            config_producer,
        ))
    };
    let cluster = BallistaCluster::new(cluster_state, job_state);

    let scheduler_config = SchedulerConfig {
        bind_host: bind_addr.ip().to_string(),
        bind_port: bind_addr.port(),

        override_logical_codec: Some(SpiceLogicalCodec::new_with_runtime(Arc::clone(rt))),
        override_physical_codec: Some(
            SpicePhysicalCodec::new(Arc::clone(rt))
                .boxed()
                .context(FailedToStartClusterSchedulerSnafu)?,
        ),

        grpc_server_max_decoding_message_size: u32::try_from(
            servers::SCHEDULER_MAX_DECODING_MESSAGE_SIZE,
        )
        .unwrap_or(u32::MAX),
        grpc_server_max_encoding_message_size: u32::MAX,

        override_create_grpc_client_endpoint,
        override_metrics_collector: Some(scheduler_metrics_collector),
        on_work_available: Some(on_work_available),
        on_cancel_tasks: Some(on_cancel_tasks),

        // Mark an executor dead after 30s without a heartbeat (heartbeats every 10s).
        executor_timeout_seconds: 30,

        // The Spice executor uses pull-based polling (execution_loop::poll_loop),
        // so the scheduler must use PullStaged to register executors via PollWork RPCs.
        scheduling_policy: ballista_core::config::TaskSchedulingPolicy::PullStaged,
        ..Default::default()
    };

    rt.status
        .update_cluster("scheduler", ComponentStatus::Ready);

    let shuffle_location_display = shuffle_location
        .as_deref()
        .unwrap_or("disk (temp_directory)");
    tracing::info!(
        "Starting Ballista scheduler on {} (shuffle_format={}, shuffle_location={})",
        bind_addr,
        shuffle_format,
        shuffle_location_display
    );

    let scheduler = scheduler_process::create_scheduler::<LogicalPlanNode, PhysicalPlanNode>(
        cluster,
        scheduler_config.into(),
    )
    .await
    .boxed()
    .context(FailedToStartClusterSchedulerSnafu)?;

    Ok((scheduler, executor_stream_registry))
}

/// Builds the endpoint for the scheduler's internal cluster service.
///
/// The keepalive settings are what let a channel built here survive an idle
/// period. The secret-expansion channel is created once at executor bring-up and
/// then sits idle between secret resolutions, so without HTTP/2 pings a load
/// balancer reaps the connection silently and the reset only surfaces when the
/// next `ExpandSecret` is written — failing that lookup. Pinging while idle keeps
/// the connection from being reaped in the first place. The poll, control-stream
/// and metrics channels get the same treatment from
/// [`create_grpc_client_endpoint`].
fn cluster_service_endpoint(
    endpoint_url: String,
    grpc_client: &ClusterGrpcClientConfig,
) -> std::result::Result<Endpoint, tonic::transport::Error> {
    let endpoint = Endpoint::from_shared(endpoint_url)?;
    Ok(endpoint
        // Bound connect so a unreachable/misconfigured scheduler fails the
        // executor startup future instead of hanging until the harness ready
        // timeout (OS TCP timeouts can exceed several minutes). The scheduler
        // poll loop bounds its own connect from the same setting, so the two
        // paths to the same scheduler agree.
        .connect_timeout(Duration::from_secs(grpc_client.connect_timeout_seconds))
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(
            grpc_client.tcp_keep_alive_seconds,
        )))
        .http2_keep_alive_interval(Duration::from_secs(
            grpc_client.http2_keep_alive_interval_seconds,
        ))
        .keep_alive_timeout(Duration::from_secs(grpc_client.keep_alive_timeout_seconds))
        .keep_alive_while_idle(true))
}

/// Creates a gRPC client for the scheduler's internal cluster service.
async fn create_cluster_service_client(
    scheduler_url: &Url,
    client_tls_config: Option<ClientTlsConfig>,
    grpc_client: &ClusterGrpcClientConfig,
) -> crate::Result<ClusterServiceClient<Channel>> {
    let endpoint_url = scheduler_url.to_string();
    let mut endpoint = cluster_service_endpoint(endpoint_url.clone(), grpc_client)
        .boxed()
        .context(FailedToStartClusterExecutorSnafu)?;
    if let Some(tls_config) = client_tls_config {
        endpoint = endpoint
            .tls_config(tls_config)
            .map_err(|e| FailedToStartClusterExecutor {
                source: Box::new(e),
            })?;
    }

    let channel = endpoint
        .connect()
        .await
        .map_err(|e| FailedToStartClusterExecutor {
            source: format!(
                "Unable to connect to scheduler cluster service at {endpoint_url}: {e}"
            )
            .into(),
        })?;

    Ok(ClusterServiceClient::new(channel))
}

/// Wrapper struct that implements `ClusterSecretExpander` for the gRPC cluster client.
pub struct ClusterSecretExpanderImpl {
    client: ClusterServiceClient<Channel>,
}

impl ClusterSecretExpanderImpl {
    #[must_use]
    pub fn new(client: ClusterServiceClient<Channel>) -> Self {
        Self { client }
    }
}

#[async_trait::async_trait]
impl runtime_secrets::ClusterSecretExpander for ClusterSecretExpanderImpl {
    async fn expand_secret(
        &self,
        executor_id: &str,
        store: &str,
        key: &str,
    ) -> Result<Option<secrecy::SecretString>, String> {
        let request = runtime_proto::ExpandSecretRequest {
            executor_id: executor_id.to_string(),
            key: key.to_string(),
            store: store.to_string(),
        };

        match self.client.clone().expand_secret(request).await {
            // Wrap at the earliest point we own the plaintext so downstream code
            // cannot accidentally stash it in a non-zeroizing buffer.
            Ok(response) => Ok(Some(secrecy::SecretString::from(
                response.into_inner().value,
            ))),
            Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
            Err(status) => Err(format!("Failed to expand secret from scheduler: {status}")),
        }
    }
}

/// Why an executor must not join a scheduler, if it must not: the two must run with the same
/// retention. A standard executor keeps request content its zero-retention scheduler keeps out.
/// A zero executor loads the scheduler's components, which were not checked against zero, and
/// reports zero for a cluster that runs standard.
fn executor_data_retention_conflict(
    scheduler: spicepod::component::runtime::ZeroDataRetention,
    executor: spicepod::component::runtime::ZeroDataRetention,
) -> Option<String> {
    (scheduler != executor).then(|| {
        format!(
            "The scheduler runs with runtime.zero_data_retention: {scheduler}, and this executor has runtime.zero_data_retention: {executor}. Start the executor with a Spicepod that sets runtime.zero_data_retention: {scheduler}."
        )
    })
}

/// - Binds the pre-fetched `App` to the runtime
/// - Initializes and binds `SchedulerRPCSecretStore`
/// - Ensures `runtime.task_history` exists when task history is enabled
///   (normally created by `load_components`); fails closed if init fails
/// - Loads catalogs, embeddings, models, and tools
async fn executor_bind_app(
    rt: &Arc<Runtime>,
    executor_id: String,
    app_def: Arc<App>,
    client_tls_config: Option<ClientTlsConfig>,
) -> crate::Result<()> {
    let Some(scheduler_url) = rt.df.cluster_config.scheduler_address() else {
        return Err(FailedToStartClusterExecutor {
            source: "--scheduler-address is required for executor mode"
                .to_string()
                .into(),
        });
    };

    if let Some(message) = executor_data_retention_conflict(
        app_def.runtime.zero_data_retention,
        rt.zero_data_retention(),
    ) {
        return Err(FailedToStartClusterExecutor {
            source: message.into(),
        });
    }

    let grpc_client = ClusterGrpcClientConfig::from_params(&app_def.runtime.params);
    let telemetry = app_def.runtime.telemetry.clone();
    // The address resolves from this pod's environment, so a scheduler that
    // started cleanly does not prove it.
    if let Some(exporter) = &telemetry.otel_exporter {
        crate::otel_push_exporter::validate_exporter(exporter).map_err(|message| {
            FailedToStartClusterExecutor {
                source: message.into(),
            }
        })?;
    }
    rt.df.set_runtime_state_location(
        app_def
            .runtime
            .state
            .as_ref()
            .map(|state| state.location.clone()),
    );
    let secret_store_names: Vec<String> = app_def.secrets.iter().map(|s| s.name.clone()).collect();
    // On a `file://` state location the executors keep their own copies on
    // SQLite, so neither the object-native metastore's features nor the
    // location's check apply to them.
    let state = app_def
        .runtime
        .state
        .clone()
        .filter(crate::state_location::executors_share_location);
    rt.set_cayenne_vnext(
        state.is_some()
            && app_def
                .runtime
                .params
                .get(crate::builder::CAYENNE_VNEXT_PARAM)
                .is_some_and(|value| value == "enabled"),
    );
    // Create a cluster client for secrets. This channel outlives every secret
    // resolution on the executor, so it is the one that most needs the keepalive
    // settings the app's `cluster_grpc_*` params carry.
    let secrets_cluster_client =
        create_cluster_service_client(scheduler_url, client_tls_config, &grpc_client).await?;
    // The models load below, and one this executor does not serve sends its requests here.
    if let Some(placements) = rt.model_placements() {
        placements.link_scheduler(model_placement::SchedulerLink {
            executor_id: executor_id.clone(),
            client: secrets_cluster_client.clone(),
        });
    }

    let expander = Box::new(ClusterSecretExpanderImpl::new(secrets_cluster_client));
    *rt.secrets.write().await =
        Secrets::new_for_cluster_executor(expander, executor_id, secret_store_names);

    // Datasets that keep state in `runtime.state.location` wait for its check,
    // which reads the location through the secrets bound above.
    // It is installed before the Spicepod is published, so no dataset a
    // concurrent load builds from the Spicepod misses it.
    if let Some(state) = &state {
        crate::state_location::install_executor_check(rt, state);
    }
    *rt.app.write().await = Some(app_def);
    rt.search_primary_keys.update(Arc::clone(&rt.app)).await;
    rt.declare_location_state().await;

    // Published once the scheduler's secrets are bound, which the log exporter
    // resolves its header templates through, and before the components below
    // load: a catalog that cannot be reached retries for as long as it takes,
    // and the executor's log should reach the endpoint while it does.
    if let Some(ref telemetry_config) = rt.telemetry_config {
        let _ = telemetry_config.set(telemetry);
    }

    // Task history is created by `load_components` on a normal bring-up, but
    // Fix B Ready/slots gate on this bind path — and the test harness skips
    // concurrent `load_components` to avoid racing dataset load. Ensure the
    // table exists here so federated `runtime.task_history` queries from the
    // scheduler don't fail with "table not found" on the executor.
    //
    // Concurrent with `load_components` is fine: if we lose the race,
    // `init_task_history` fails with "table already exists" and we re-check.
    // Fail closed if init fails and the table is still absent — otherwise the
    // executor can report Ready while scheduler federated queries break.
    if rt.df.task_history_enabled {
        let task_history_ref = ::datafusion::common::TableReference::partial(
            crate::datafusion::SPICE_RUNTIME_SCHEMA,
            crate::task_history::DEFAULT_TASK_HISTORY_TABLE,
        );
        if rt.df.get_table(&task_history_ref).await.is_none() {
            match Arc::clone(rt).init_task_history().await {
                Ok(()) => {}
                Err(err) if rt.df.get_table(&task_history_ref).await.is_some() => {
                    tracing::debug!(
                        "task_history already initialized by concurrent load_components: {err}"
                    );
                }
                Err(err) => {
                    return Err(FailedToStartClusterExecutor {
                        source: Box::new(err),
                    });
                }
            }
        }
    }

    Arc::clone(rt).load_catalogs().await;
    rt.load_embeddings().await;
    rt.load_rerankers().await;
    Arc::clone(rt).load_models().await;
    Arc::clone(rt).load_datasets().await;

    Ok(())
}

/// This executor's GPUs, for the schedulers to place models on, with `listed_for`: the highest
/// `ListGpus` request it got before this listing. No GPUs in a build without local
/// models. Listing them starts the inference engine's backend, which can block.
#[cfg_attr(
    not(feature = "models"),
    expect(clippy::unused_async, reason = "the same signature as with models")
)]
pub(crate) async fn local_gpu_inventory(listed_for: u64) -> runtime_proto::GpuInventory {
    #[cfg(feature = "models")]
    let gpus = tokio::task::spawn_blocking(llms::chat::engine::gpus)
        .await
        .unwrap_or_else(|e| {
            tracing::warn!(
                "Could not list this executor's GPUs, so the scheduler places no model on them: {e}"
            );
            Vec::new()
        })
        .into_iter()
        .map(|gpu| runtime_proto::Gpu {
            description: gpu.description,
            total_bytes: gpu.total_bytes,
            free_bytes: gpu.free_bytes,
        })
        .collect();
    #[cfg(not(feature = "models"))]
    let gpus = Vec::new();
    runtime_proto::GpuInventory { gpus, listed_for }
}

/// Replays DDL SQL statements on the executor's local `DataFusion` context.
///
/// Statements are replayed in order. If any statement fails, remaining
/// statements are skipped because later DDL may depend on earlier ones
/// (e.g. `CREATE TABLE` depends on `CREATE SCHEMA`).
///
/// Uses the Spice `QueryBuilder` path (not `ctx.sql()` directly) so that
/// `DdlAnalyzerRule` runs — routing DDL through the correct Cayenne/Iceberg
/// physical-plan handlers rather than `DataFusion`'s built-in DDL handlers,
/// which don't know about custom catalogs and would fail with errors like
/// "failed to resolve schema" or "Registering new schemas is not supported".
///
/// Returns the number of successfully replayed statements.
async fn replay_ddl_statements(rt: &Runtime, statements: &[String]) -> usize {
    use futures::TryStreamExt as _;
    let df = rt.datafusion();
    for (i, sql) in statements.iter().enumerate() {
        let error: Option<String> = match df.query_builder(sql).build().run().await {
            Err(e) => Some(e.to_string()),
            Ok(query_result) => query_result
                .data
                .try_collect::<Vec<_>>()
                .await
                .err()
                .map(|e| e.to_string()),
        };
        if let Some(e) = error {
            if rt.zero_data_retention().is_enabled() {
                // The statement and its error can quote request data.
                tracing::warn!(
                    "Failed to replay DDL statement ({}/{}), so the remaining statements are skipped. runtime.zero_data_retention is enabled, so the statement and its error are not logged.",
                    i + 1,
                    statements.len()
                );
            } else {
                tracing::warn!(
                    sql,
                    "Failed to replay DDL statement ({}/{}) — skipping remaining: {e}",
                    i + 1,
                    statements.len()
                );
            }
            return i;
        }
    }
    statements.len()
}

/// For each registered dataset on the cluster executor, asks its data
/// connector to register any object stores it needs against the executor's
/// runtime env.
///
/// On the executor, decoded `ParquetSource` (and other file-source) plans
/// arrive without their `parquet_file_reader_factory`, so `DataFusion` falls
/// back to `runtime_env().object_store(url)`. This function gives each
/// connector a chance to populate that registry using the dataset's
/// already-secret-expanded params.
async fn executor_bind_object_stores(rt: Arc<Runtime>) -> crate::Result<()> {
    let app = rt.app();
    let app = app.read().await;
    let Some(ref app) = *app else {
        return Err(FailedToStartClusterExecutor {
            source: "Runtime did not bind an App.".into(),
        });
    };
    let runtime_env = rt.df.ctx.runtime_env();
    // Fail closed: task slots stay at 0 until every dataset's object stores are
    // bound. Warn-and-continue would open slots with a partially empty registry,
    // letting bare file-scan lookups permanently cache the wrong-region default.
    for dataset in Arc::clone(&rt).get_valid_datasets(app, LogErrors(true)) {
        let connector = Arc::clone(&rt)
            .get_dataconnector_from_dataset(Arc::clone(&dataset))
            .await
            .map_err(|error| {
                tracing::error!(
                    dataset = %dataset.name,
                    "Failed to resolve data connector while binding object stores: {error}"
                );
                FailedToStartClusterExecutor {
                    source: Box::new(error),
                }
            })?;

        connector
            .register_object_stores(&dataset, &runtime_env)
            .await
            .map_err(|error| {
                tracing::error!(
                    dataset = %dataset.name,
                    "Failed to register object stores: {error}"
                );
                FailedToStartClusterExecutor {
                    source: Box::new(error),
                }
            })?;
    }

    Ok(())
}

/// Apply the `DataFusion` configuration that distributed (Ballista) execution requires
/// for correctness, returning the adjusted [`SessionConfig`].
///
/// This is the same set the executor applies via `new_with_ballista`, applied here so
/// the scheduler-side plan and the config serialized into executor task props agree.
fn apply_distributed_execution_config(cfg: SessionConfig) -> SessionConfig {
    // `ballista_restricted_configuration` enforces the settings that distributed
    // execution requires — among other things it disables CollectLeft broadcast joins
    // (whose left child must be a single partition, invalid once the input is a
    // multi-partition shuffle) and round-robin repartition.
    let mut cfg = cfg
        .ballista_restricted_configuration()
        // The adaptive planner plans with its own physical rules, without the
        // cluster rules that refuse scans an executor cannot read correctly.
        .with_ballista_adaptive_query_planner(false);

    // These optimizations rely on shared mutable state within a single process and are
    // incorrect (or fatal) once a plan is split into stages that run in separate
    // executor processes; `ballista_restricted_configuration` does not cover them all.
    {
        let opts = cfg.options_mut();

        // The hash-join dynamic filter builds a min/max filter from the build side at
        // runtime and pushes it into the probe-side scan via shared plan state; across
        // a stage boundary it can never be populated, and its serialized form carries
        // probe-side column indices that don't resolve against the receiving stage's
        // schema. (TopK and aggregate dynamic filters are off too:
        // `ballista_restricted_configuration` disables every dynamic filter.)
        opts.optimizer.enable_join_dynamic_filter_pushdown = false;

        // An uncorrelated scalar subquery is otherwise executed by a
        // `ScalarSubqueryExec` that evaluates it eagerly on one node into a shared
        // results container; a shuffle boundary between the exec and its dependent
        // `ScalarSubqueryExpr`s leaves a child stage unable to decode the expr.
        // Disabling this rewrites them to left joins via `ScalarSubqueryToJoin`
        // (DataFusion's documented escape hatch for distributed execution frameworks),
        // which distribute correctly.
        opts.optimizer.enable_physical_uncorrelated_scalar_subquery = false;

        // Under memory pressure a nested loop join that emits unmatched left rows spills
        // with state its partitions share. Each task polls one partition of its own copy,
        // so the partitions never all finish and the join would hang; without the fallback
        // it fails with a resource error instead.
        opts.execution.enable_nlj_coordinated_fallback = false;
    }

    cfg
}

#[cfg(test)]
mod eager_merge_tests;

#[cfg(test)]
mod tests {
    use super::ClusterTlsConfig;

    #[test]
    fn executor_rejects_scheduler_without_scoped_object_store_keys() {
        super::require_object_store_key_version(1)
            .expect("matching scheduler key version must be accepted");
        let error = super::require_object_store_key_version(0)
            .expect_err("a scheduler without dataset-specific keys must be rejected");
        assert!(
            error
                .to_string()
                .contains("Scheduler object-store key version 0")
        );
        let future = super::require_object_store_key_version(2)
            .expect_err("an unknown scheduler key version must be rejected");
        assert!(
            future
                .to_string()
                .contains("Scheduler object-store key version 2")
        );
    }

    #[test]
    fn poll_rejects_unversioned_work_after_reconnect() {
        use tonic::codegen::http::Response;
        let legacy = super::check_poll_response(Response::new(tonic::body::Body::empty()));
        assert_eq!(legacy.headers()["grpc-status"], "9");
        let mut current = Response::new(tonic::body::Body::empty());
        current.headers_mut().insert(
            super::STORE_VERSION_HEADER,
            super::OBJECT_STORE_KEY_VERSION.into(),
        );
        let accepted = super::check_poll_response(current);
        assert_eq!(accepted.headers()[super::STORE_VERSION_HEADER], "1");
        assert!(!accepted.headers().contains_key("grpc-status"));
        let denied =
            super::check_poll_response(tonic::Status::permission_denied("forbidden").into_http());
        assert_eq!(denied.headers()["grpc-status"], "7");
    }

    #[test]
    fn an_executor_joins_only_a_scheduler_with_its_retention() {
        use spicepod::component::runtime::ZeroDataRetention::{Disabled, Enabled};
        assert_eq!(
            super::executor_data_retention_conflict(Enabled, Disabled).as_deref(),
            Some(
                "The scheduler runs with runtime.zero_data_retention: enabled, and this executor has runtime.zero_data_retention: disabled. Start the executor with a Spicepod that sets runtime.zero_data_retention: enabled."
            )
        );
        assert_eq!(
            super::executor_data_retention_conflict(Enabled, Enabled),
            None
        );
        assert_eq!(
            super::executor_data_retention_conflict(Disabled, Disabled),
            None
        );
        assert_eq!(
            super::executor_data_retention_conflict(Disabled, Enabled).as_deref(),
            Some(
                "The scheduler runs with runtime.zero_data_retention: disabled, and this executor has runtime.zero_data_retention: enabled. Start the executor with a Spicepod that sets runtime.zero_data_retention: disabled."
            ),
            "the scheduler's components were not checked against zero"
        );
    }

    use bcder::{Mode, encode::Values, string::BitString};
    use bytes::Bytes;
    use chrono::{Duration, Utc};
    use tempfile::TempDir;
    use x509_certificate::asn1time::Time;
    use x509_certificate::rfc3280::Name;
    use x509_certificate::rfc5280;
    use x509_certificate::{
        CapturedX509Certificate, EcdsaCurve, InMemorySigningKeyPair, KeyAlgorithm, Sign, Signer,
        X509Certificate,
    };

    /// An executor decodes `sum` from its own registry. It must get the
    /// scheduler's checked `SUM` (wide `Decimal128(38, 0)` partial state), not
    /// the built-in (`Int64` state), or the stage fails its output schema.
    #[test]
    fn executor_registry_decodes_sum_with_the_schedulers_partial_state() {
        use std::sync::Arc;

        use arrow::datatypes::{DataType, Field, FieldRef};
        use datafusion::execution::FunctionRegistry;
        use datafusion::logical_expr::function::StateFieldsArgs;

        let registry = super::executor_function_registry();
        let input: FieldRef = Arc::new(Field::new("v", DataType::Int64, true));
        let output: FieldRef = Arc::new(Field::new("sum(v)", DataType::Int64, true));
        let state_types = |udaf: &datafusion::logical_expr::AggregateUDF| {
            udaf.state_fields(StateFieldsArgs {
                name: "sum",
                input_fields: std::slice::from_ref(&input),
                return_field: Arc::clone(&output),
                ordering_fields: &[],
                is_distinct: false,
            })
            .expect("state fields")
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>()
        };

        let sum = registry.udaf("sum").expect("executor registry has sum");
        let expected = runtime_datafusion::checked_arithmetic::checked_sum_udaf();
        assert_eq!(state_types(&sum), state_types(&expected));
        assert_eq!(state_types(&sum), vec![DataType::Decimal128(38, 0)]);

        for udf in runtime_datafusion::checked_arithmetic::checked_scalar_udfs() {
            assert!(
                registry.udf(udf.name()).is_ok(),
                "executor registry must resolve {}",
                udf.name()
            );
        }
    }

    #[test]
    fn cluster_roles_require_cluster_mtls_files() {
        use super::ResolvedClusterConfig;
        use crate::config::{ClusterConfig, Role};

        let advertised = || ClusterConfig {
            node_advertise_address: Some("127.0.0.1".to_string()),
            ..ClusterConfig::default()
        };
        for (node, config) in [
            ("scheduler", advertised().with_role(Role::Scheduler)),
            ("executor", advertised().with_role(Role::Executor)),
            (
                "executor implied by --scheduler-address",
                ClusterConfig {
                    scheduler_address: Some("https://127.0.0.1:50052".to_string()),
                    ..advertised()
                },
            ),
        ] {
            let Err(err) = ResolvedClusterConfig::try_new(config) else {
                panic!("a {node} without cluster mTLS files must not start");
            };
            assert_eq!(
                err.to_string(),
                "Cluster mode requires the following flags: --node-mtls-ca-certificate-file, \
                 --node-mtls-certificate-file, --node-mtls-key-file. Create cluster certificates \
                 with `spice cluster tls init` and `spice cluster tls add <node-name>`, or use \
                 `--allow-insecure-connections` for local development and testing.",
                "{node}"
            );
        }
    }

    /// Local development nodes can explicitly opt out of cluster mTLS.
    #[test]
    fn insecure_connections_flag_starts_a_node_without_mtls() {
        use super::ResolvedClusterConfig;
        use crate::config::{ClusterConfig, Role};
        use clap::Parser;

        let config = ClusterConfig::try_parse_from([
            "spiced",
            "--role",
            "scheduler",
            "--node-advertise-address",
            "127.0.0.1",
            "--allow-insecure-connections",
        ])
        .expect("--allow-insecure-connections should parse");
        assert!(config.allow_insecure_connections);
        assert_eq!(config.role, Some(Role::Scheduler));

        let resolved = ResolvedClusterConfig::try_new(config)
            .expect("a node started with the insecure flag should start");
        assert!(!resolved.tls_enabled());
    }

    /// `--role` selects every role; omitted, it is `server`, or `executor` when
    /// `--scheduler-address` is set. A server or sidecar is not a cluster node,
    /// so it starts without the cluster flags a scheduler or executor requires.
    #[test]
    fn role_flag_selects_the_runtime_role() {
        use super::ResolvedClusterConfig;
        use crate::config::{ClusterConfig, ClusterRole, Role};
        use clap::Parser;

        let parse = |args: &[&str]| {
            ClusterConfig::try_parse_from(std::iter::once("spiced").chain(args.iter().copied()))
                .expect("arguments should parse")
        };
        for (args, role, cluster_role) in [
            (&[][..], Role::Server, None),
            (&["--role", "server"][..], Role::Server, None),
            (&["--role", "sidecar"][..], Role::Sidecar, None),
            (
                &["--role", "scheduler"][..],
                Role::Scheduler,
                Some(ClusterRole::Scheduler),
            ),
            (
                &["--role", "executor"][..],
                Role::Executor,
                Some(ClusterRole::Executor),
            ),
            (
                &["--scheduler-address", "https://127.0.0.1:50052"][..],
                Role::Executor,
                Some(ClusterRole::Executor),
            ),
        ] {
            let config = parse(args);
            assert_eq!(config.effective_role(), role, "{args:?}");
            assert_eq!(config.cluster_role(), cluster_role, "{args:?}");
            assert_eq!(config.validate_role(), Ok(()), "{args:?}");
            if cluster_role.is_none() {
                let resolved = ResolvedClusterConfig::try_new(config)
                    .expect("a server or sidecar needs no cluster flags");
                assert_eq!(resolved.role(), role, "{args:?}");
                assert_eq!(resolved.effective_role(), None, "{args:?}");
            }
        }

        let error = ClusterConfig::try_parse_from(["spiced", "--role", "cluster"])
            .expect_err("an unknown role must not parse");
        assert_eq!(error.kind(), clap::error::ErrorKind::InvalidValue);
        assert!(
            error
                .to_string()
                .contains("[possible values: server, sidecar, scheduler, executor]"),
            "{error}"
        );

        for role in ["server", "sidecar"] {
            let config = parse(&[
                "--role",
                role,
                "--scheduler-address",
                "https://127.0.0.1:50052",
            ]);
            assert_eq!(
                config.validate_role(),
                Err(format!(
                    "`--scheduler-address` joins a cluster as an executor and cannot be used with `--role {role}`. Remove `--scheduler-address`, or use `--role executor`."
                ))
            );
        }
    }

    #[test]
    fn cluster_grpc_client_config_from_params() {
        use super::ClusterGrpcClientConfig;
        use std::collections::HashMap;

        // No params → defaults.
        let config = ClusterGrpcClientConfig::from_params(&HashMap::new());
        assert_eq!(config, ClusterGrpcClientConfig::default());

        // Valid overrides apply (tolerating incidental whitespace); invalid and zero
        // values fall back to the default.
        let params: HashMap<String, String> = [
            (
                super::CLUSTER_GRPC_HTTP2_KEEP_ALIVE_INTERVAL_SECONDS_PARAM,
                " 30 ",
            ),
            (super::CLUSTER_GRPC_KEEP_ALIVE_TIMEOUT_SECONDS_PARAM, "0"),
            (super::CLUSTER_GRPC_TIMEOUT_SECONDS_PARAM, "not-a-number"),
            (super::CLUSTER_GRPC_TCP_KEEP_ALIVE_SECONDS_PARAM, "120"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let config = ClusterGrpcClientConfig::from_params(&params);
        let defaults = ClusterGrpcClientConfig::default();
        assert_eq!(config.http2_keep_alive_interval_seconds, 30);
        assert_eq!(
            config.keep_alive_timeout_seconds,
            defaults.keep_alive_timeout_seconds
        );
        assert_eq!(config.timeout_seconds, defaults.timeout_seconds);
        assert_eq!(config.tcp_keep_alive_seconds, 120);
        assert_eq!(
            config.connect_timeout_seconds,
            defaults.connect_timeout_seconds
        );
    }

    /// HTTP/2 frame header length and the frame type/flag codes from RFC 9113 §4.1, §6.
    const H2_FRAME_HEADER_LEN: usize = 9;
    const H2_FRAME_TYPE_SETTINGS: u8 = 0x4;
    const H2_FRAME_TYPE_PING: u8 = 0x6;
    const H2_FLAG_ACK: u8 = 0x1;

    /// Serves one HTTP/2 connection far enough to complete the preface, then reports
    /// whether the client sends a (non-ACK) PING within `window` while no request is
    /// in flight — i.e. whether the endpoint keeps an idle connection alive.
    async fn client_pings_while_idle(
        build_endpoint: impl FnOnce(String) -> super::Endpoint,
        window: std::time::Duration,
    ) -> bool {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback listener");
        let addr = listener.local_addr().expect("read the listener address");

        let (ping_tx, ping_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept the connection");

            // Consume the client connection preface and answer with our own SETTINGS
            // so the HTTP/2 handshake completes and the client goes idle.
            let mut preface = [0u8; 24];
            socket
                .read_exact(&mut preface)
                .await
                .expect("read the client preface");
            socket
                .write_all(&[0, 0, 0, H2_FRAME_TYPE_SETTINGS, 0, 0, 0, 0, 0])
                .await
                .expect("write the server SETTINGS");

            let mut ping_tx = Some(ping_tx);
            let mut header = [0u8; H2_FRAME_HEADER_LEN];
            while socket.read_exact(&mut header).await.is_ok() {
                let length =
                    usize::try_from(u32::from_be_bytes([0, header[0], header[1], header[2]]))
                        .expect("frame length fits in usize");
                let (frame_type, flags) = (header[3], header[4]);
                let mut payload = vec![0u8; length];
                if socket.read_exact(&mut payload).await.is_err() {
                    break;
                }

                match frame_type {
                    H2_FRAME_TYPE_SETTINGS if (flags & H2_FLAG_ACK) == 0 => {
                        socket
                            .write_all(&[0, 0, 0, H2_FRAME_TYPE_SETTINGS, H2_FLAG_ACK, 0, 0, 0, 0])
                            .await
                            .expect("write the SETTINGS ack");
                    }
                    H2_FRAME_TYPE_PING if (flags & H2_FLAG_ACK) == 0 => {
                        // Ack it so the client's keepalive timeout never fires and tears
                        // the connection down mid-test.
                        let mut ack = vec![0, 0, 8, H2_FRAME_TYPE_PING, H2_FLAG_ACK, 0, 0, 0, 0];
                        ack.extend_from_slice(&payload);
                        socket.write_all(&ack).await.expect("write the PING ack");
                        if let Some(tx) = ping_tx.take() {
                            let _ = tx.send(());
                        }
                    }
                    _ => {}
                }
            }
        });

        let endpoint = build_endpoint(format!("http://{addr}"));
        // Hold the channel open for the whole window: a dropped channel stops pinging.
        let _channel = endpoint
            .connect()
            .await
            .expect("connect to the test HTTP/2 server");
        let observed = tokio::time::timeout(window, ping_rx).await.is_ok();
        server.abort();
        observed
    }

    /// Regression test for #12301: the executor holds this channel for its whole
    /// lifetime and it is idle between secret resolutions, so without keepalive an
    /// idle-timeout load balancer reaps it and the next `ExpandSecret` fails.
    #[tokio::test]
    async fn cluster_service_endpoint_pings_an_idle_connection() {
        let grpc_client = super::ClusterGrpcClientConfig {
            http2_keep_alive_interval_seconds: 1,
            ..super::ClusterGrpcClientConfig::default()
        };

        assert!(
            client_pings_while_idle(
                |url| super::cluster_service_endpoint(url, &grpc_client)
                    .expect("build the cluster service endpoint"),
                std::time::Duration::from_secs(15),
            )
            .await,
            "the cluster service channel must ping while idle"
        );
    }

    /// Control for [`cluster_service_endpoint_pings_an_idle_connection`]: an endpoint
    /// without the keepalive settings observes no ping, so that test is measuring the
    /// settings rather than something the harness produces on its own.
    #[tokio::test]
    async fn a_bare_endpoint_does_not_ping_an_idle_connection() {
        assert!(
            !client_pings_while_idle(
                |url| super::Endpoint::from_shared(url).expect("parse the endpoint"),
                std::time::Duration::from_secs(4),
            )
            .await,
            "a bare endpoint must not ping while idle"
        );
    }

    #[test]
    fn distributed_execution_config_disables_single_process_optimizations() {
        let cfg =
            super::apply_distributed_execution_config(::datafusion::prelude::SessionConfig::new());
        let opts = cfg.options();
        // Single-process-only optimizations must be disabled for distributed execution.
        assert!(!opts.optimizer.enable_join_dynamic_filter_pushdown);
        assert!(!opts.optimizer.enable_physical_uncorrelated_scalar_subquery);
        assert!(!opts.execution.enable_nlj_coordinated_fallback);
        // Ballista restricted configuration disables round-robin repartition.
        assert!(!opts.optimizer.enable_round_robin_repartition);
    }

    #[test]
    fn distributed_execution_config_keeps_the_static_planner() {
        use ballista_core::extension::SessionConfigExt;
        let cfg = super::apply_distributed_execution_config(
            ::datafusion::prelude::SessionConfig::new_with_ballista()
                .with_ballista_adaptive_query_planner(true),
        );
        assert!(!cfg.ballista_adaptive_query_planner_enabled());
    }

    /// While its scheduler is down, an executor warns of the first five polls that fail,
    /// and logs the later ones at DEBUG.
    #[test]
    fn an_executor_warns_of_only_the_first_five_failed_polls() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        use ballista_core::extension::SessionConfigExt;
        use ballista_core::serde::BallistaCodec;
        use ballista_core::serde::protobuf::ExecutorRegistration;
        use ballista_core::serde::protobuf::scheduler_grpc_client::SchedulerGrpcClient;
        use ballista_core::serde::scheduler::ExecutorSpecification;
        use ballista_executor::{executor::Executor, health::ExecutorHealth};
        use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
        use tracing_subscriber::util::SubscriberInitExt;

        let polls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&polls);
        let scheduler = tower::service_fn(move |_: http::Request<tonic::body::Body>| {
            counted.fetch_add(1, Ordering::Relaxed);
            let down = tonic::Status::unavailable("the scheduler is down");
            let down = down.into_http::<tonic::body::Body>();
            std::future::ready(Ok::<_, std::convert::Infallible>(down))
        });
        let work_dir = TempDir::new().expect("dir");
        let executor = Executor::new_basic(
            ExecutorRegistration {
                id: "executor-1".to_string(),
                specification: Some(ExecutorSpecification::default().with_vcores(1).into()),
                ..Default::default()
            },
            &work_dir.path().to_string_lossy(),
            Arc::new(|_| Ok(Arc::default())),
            Arc::new(::datafusion::prelude::SessionConfig::new_with_ballista),
            1,
        );
        let poll_loop = ballista_executor::execution_loop::poll_loop(
            SchedulerGrpcClient::new(scheduler),
            Arc::new(executor),
            BallistaCodec::<LogicalPlanNode, PhysicalPlanNode>::default(),
            None,
            None,
            None,
            ExecutorHealth::new(),
        );

        // Ballista logs through `log`. This connects `log` to `tracing`.
        drop(tracing_subscriber::registry().set_default());
        let lines = crate::tracing_util::lines_emitted_by(tracing::Level::DEBUG, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let ended = tokio::time::timeout(Duration::from_hours(1), poll_loop).await;
                ended.expect_err("the executor goes on");
            });
        });
        let polls = polls.load(Ordering::Relaxed);
        assert!(polls > 10, "{polls} polls");
        let mut failures = lines
            .iter()
            .filter(|line| line.contains("poll work loop failed"));
        for attempt in 1..=polls {
            let line = failures.next().expect("a line for each failed poll");
            assert!(line.contains(&format!("(attempt {attempt})")), "{line}");
            let level = if attempt <= 5 { " WARN " } else { "DEBUG " };
            assert!(line.contains(level), "{line}");
        }
        assert_eq!(failures.next(), None);
    }

    fn create_signed_certificate(
        subject_cn: &str,
        issuer_cn: &str,
        subject_key: &InMemorySigningKeyPair,
        issuer_key: &InMemorySigningKeyPair,
    ) -> CapturedX509Certificate {
        let mut subject = Name::default();
        subject
            .append_common_name_utf8_string(subject_cn)
            .expect("subject CN should be valid utf8");

        let mut issuer = Name::default();
        issuer
            .append_common_name_utf8_string(issuer_cn)
            .expect("issuer CN should be valid utf8");

        let not_before = Utc::now();
        let not_after = not_before + Duration::hours(1);

        let signature_algorithm = issuer_key
            .signature_algorithm()
            .expect("issuer key should have signature algorithm");
        let subject_key_algorithm = subject_key
            .key_algorithm()
            .expect("subject key should have key algorithm");

        let tbs_certificate = rfc5280::TbsCertificate {
            version: Some(rfc5280::Version::V3),
            serial_number: 1.into(),
            signature: signature_algorithm.into(),
            issuer,
            validity: rfc5280::Validity {
                not_before: Time::from(not_before),
                not_after: Time::from(not_after),
            },
            subject,
            subject_public_key_info: rfc5280::SubjectPublicKeyInfo {
                algorithm: subject_key_algorithm.into(),
                subject_public_key: BitString::new(0, subject_key.public_key_data()),
            },
            issuer_unique_id: None,
            subject_unique_id: None,
            extensions: None,
            raw_data: None,
        };

        let mut tbs_der = Vec::new();
        tbs_certificate
            .encode_ref()
            .write_encoded(Mode::Der, &mut tbs_der)
            .expect("tbs certificate should encode");

        let signature = issuer_key
            .try_sign(&tbs_der)
            .expect("issuer key should sign certificate");
        let signature_algorithm = issuer_key
            .signature_algorithm()
            .expect("issuer key should have signature algorithm");

        let cert = rfc5280::Certificate {
            tbs_certificate,
            signature_algorithm: signature_algorithm.into(),
            signature: BitString::new(0, Bytes::copy_from_slice(signature.as_ref())),
        };

        let cert = X509Certificate::from(cert);
        let cert_der = cert.encode_der().expect("certificate should encode");
        CapturedX509Certificate::from_der(cert_der).expect("certificate should parse")
    }

    fn write_cert(path: &std::path::Path, cert: &CapturedX509Certificate) {
        std::fs::write(path, cert.encode_pem()).expect("certificate should write");
    }

    fn write_key(path: &std::path::Path, key: &InMemorySigningKeyPair) {
        let key_der = key.to_pkcs8_one_asymmetric_key_der();
        let key_pem = pem::Pem::new("PRIVATE KEY", key_der.as_slice().to_vec());
        std::fs::write(path, key_pem.to_string()).expect("key should write");
    }

    fn generate_key() -> InMemorySigningKeyPair {
        InMemorySigningKeyPair::generate_random(KeyAlgorithm::Ecdsa(EcdsaCurve::Secp256r1))
            .expect("key generation should succeed")
    }

    fn install_crypto_provider() {
        // The new ClusterTlsConfig builds a `rustls::ServerConfig`, which
        // requires a process-wide CryptoProvider. Tests may run in any
        // order so install idempotently.
        let _ = rustls::crypto::CryptoProvider::install_default(
            rustls::crypto::aws_lc_rs::default_provider(),
        );
    }

    #[test]
    fn cluster_tls_config_accepts_valid_node_certificate() {
        use rcgen::{
            CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
            KeyPair, KeyUsagePurpose, SanType,
        };

        install_crypto_provider();
        let temp_dir = TempDir::new().expect("temp dir should create");

        // A real handshake needs certificates webpki accepts: a CA with basic
        // constraints and a node certificate carrying a SAN and both TLS usages,
        // since a cluster node is both server and client.
        let mut ca_dn = DistinguishedName::new();
        ca_dn.push(DnType::CommonName, "Spice Test CA");
        let mut ca_params = CertificateParams::default();
        ca_params.distinguished_name = ca_dn;
        ca_params.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
        ];
        let ca_key = KeyPair::generate().expect("ca keypair");
        let ca_cert = ca_params.self_signed(&ca_key).expect("self-signed CA");
        let ca_issuer = Issuer::new(ca_params, ca_key);

        let mut node_dn = DistinguishedName::new();
        node_dn.push(DnType::CommonName, "Spice Test Node");
        let mut node_params = CertificateParams::default();
        node_params.distinguished_name = node_dn;
        node_params
            .subject_alt_names
            .push(SanType::DnsName("spice-node".try_into().expect("dns name")));
        node_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        node_params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let node_key = KeyPair::generate().expect("node keypair");
        let node_cert = node_params
            .signed_by(&node_key, &ca_issuer)
            .expect("node certificate signed by the CA");

        let ca_path = temp_dir.path().join("ca.pem");
        let node_cert_path = temp_dir.path().join("node.pem");
        let node_key_path = temp_dir.path().join("node.key");

        std::fs::write(&ca_path, ca_cert.pem()).expect("CA certificate should write");
        std::fs::write(&node_cert_path, node_cert.pem()).expect("node certificate should write");
        std::fs::write(&node_key_path, node_key.serialize_pem()).expect("node key should write");

        let control = runtime_tls::TlsControl::new().expect("watcher");
        let config = ClusterTlsConfig::try_new(
            ca_path.to_str().expect("ca path should be utf8"),
            node_cert_path
                .to_str()
                .expect("node cert path should be utf8"),
            node_key_path
                .to_str()
                .expect("node key path should be utf8"),
            &control,
        )
        .expect("valid certificates should be accepted");

        let server_config = config.server_config();
        assert_eq!(server_config.alpn_protocols, vec![b"h2".to_vec()]);

        // Acceptance must yield a working mTLS server: a client presenting the
        // CA-signed node identity completes a handshake against it, negotiates
        // h2, and is seen with exactly that certificate.
        let node_cert_der = rustls::pki_types::CertificateDer::from(node_cert.der().to_vec());
        let node_key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(node_key.serialize_der().into());
        let mut client_config = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(std::sync::Arc::new(PinnedServerCertificate(
                node_cert_der.clone(),
            )))
            .with_client_auth_cert(vec![node_cert_der.clone()], node_key_der)
            .expect("the node identity is a valid client certificate");
        client_config.alpn_protocols = vec![b"h2".to_vec()];
        let mut client = rustls::ClientConnection::new(
            std::sync::Arc::new(client_config),
            rustls::pki_types::ServerName::try_from("spice-node").expect("valid server name"),
        )
        .expect("client connection");
        let mut server = rustls::ServerConnection::new(server_config).expect("server connection");

        complete_handshake(&mut client, &mut server);

        assert_eq!(server.alpn_protocol(), Some(&b"h2"[..]));
        assert_eq!(
            server.peer_certificates().map(|certs| certs
                .iter()
                .map(|cert| cert.as_ref().to_vec())
                .collect::<Vec<_>>()),
            Some(vec![node_cert_der.as_ref().to_vec()]),
            "the server must accept and record the CA-signed client certificate"
        );
    }

    /// Trusts exactly one server certificate, the node's own. The test checks
    /// the server half of the handshake, so the client pins what it expects the
    /// server to present instead of validating a hostname the test PKI lacks.
    #[derive(Debug)]
    struct PinnedServerCertificate(rustls::pki_types::CertificateDer<'static>);

    impl rustls::client::danger::ServerCertVerifier for PinnedServerCertificate {
        fn verify_server_cert(
            &self,
            end_entity: &rustls::pki_types::CertificateDer<'_>,
            _intermediates: &[rustls::pki_types::CertificateDer<'_>],
            _server_name: &rustls::pki_types::ServerName<'_>,
            _ocsp_response: &[u8],
            _now: rustls::pki_types::UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            if end_entity.as_ref() == self.0.as_ref() {
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            } else {
                Err(rustls::Error::General(
                    "the server presented an unexpected certificate".to_string(),
                ))
            }
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &rustls::pki_types::CertificateDer<'_>,
            dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls12_signature(
                message,
                cert,
                dss,
                &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &rustls::pki_types::CertificateDer<'_>,
            dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls13_signature(
                message,
                cert,
                dss,
                &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            rustls::crypto::aws_lc_rs::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    /// Runs a TLS handshake between `client` and `server` in memory, failing if
    /// either side rejects the other's flight or it does not finish.
    fn complete_handshake(
        client: &mut rustls::ClientConnection,
        server: &mut rustls::ServerConnection,
    ) {
        for _ in 0..16 {
            if !client.is_handshaking() && !server.is_handshaking() {
                return;
            }
            let mut flight = Vec::new();
            client
                .write_tls(&mut flight)
                .expect("the client writes its flight");
            let mut pending = flight.as_slice();
            while !pending.is_empty() {
                server
                    .read_tls(&mut pending)
                    .expect("the server reads the client's flight");
                server
                    .process_new_packets()
                    .expect("the server accepts the client's flight");
            }
            let mut flight = Vec::new();
            server
                .write_tls(&mut flight)
                .expect("the server writes its flight");
            let mut pending = flight.as_slice();
            while !pending.is_empty() {
                client
                    .read_tls(&mut pending)
                    .expect("the client reads the server's flight");
                client
                    .process_new_packets()
                    .expect("the client accepts the server's flight");
            }
        }
        panic!("the TLS handshake did not complete");
    }

    #[test]
    fn cluster_tls_config_rejects_mismatched_issuer_name() {
        install_crypto_provider();
        let temp_dir = TempDir::new().expect("temp dir should create");
        let ca_key = generate_key();
        let ca_cert = create_signed_certificate("Spice Test CA", "Spice Test CA", &ca_key, &ca_key);

        let node_key = generate_key();
        let node_cert =
            create_signed_certificate("Spice Test Node", "Other CA", &node_key, &ca_key);

        let ca_path = temp_dir.path().join("ca.pem");
        let node_cert_path = temp_dir.path().join("node.pem");
        let node_key_path = temp_dir.path().join("node.key");

        write_cert(&ca_path, &ca_cert);
        write_cert(&node_cert_path, &node_cert);
        write_key(&node_key_path, &node_key);

        let control = runtime_tls::TlsControl::new().expect("watcher");
        let err = ClusterTlsConfig::try_new(
            ca_path.to_str().expect("ca path should be utf8"),
            node_cert_path
                .to_str()
                .expect("node cert path should be utf8"),
            node_key_path
                .to_str()
                .expect("node key path should be utf8"),
            &control,
        )
        .expect_err("mismatched issuer should be rejected");

        assert!(
            err.to_string()
                .contains("was not issued by the provided CA"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn cluster_tls_config_rejects_invalid_signature() {
        install_crypto_provider();
        let temp_dir = TempDir::new().expect("temp dir should create");
        let ca_key = generate_key();
        let ca_cert = create_signed_certificate("Spice Test CA", "Spice Test CA", &ca_key, &ca_key);

        let node_key = generate_key();
        let bad_signing_key = generate_key();
        let node_cert = create_signed_certificate(
            "Spice Test Node",
            "Spice Test CA",
            &node_key,
            &bad_signing_key,
        );

        let ca_path = temp_dir.path().join("ca.pem");
        let node_cert_path = temp_dir.path().join("node.pem");
        let node_key_path = temp_dir.path().join("node.key");

        write_cert(&ca_path, &ca_cert);
        write_cert(&node_cert_path, &node_cert);
        write_key(&node_key_path, &node_key);

        let control = runtime_tls::TlsControl::new().expect("watcher");
        let err = ClusterTlsConfig::try_new(
            ca_path.to_str().expect("ca path should be utf8"),
            node_cert_path
                .to_str()
                .expect("node cert path should be utf8"),
            node_key_path
                .to_str()
                .expect("node key path should be utf8"),
            &control,
        )
        .expect_err("invalid signature should be rejected");

        assert!(
            err.to_string().contains("signature verification failed"),
            "unexpected error: {err}"
        );
    }
}
