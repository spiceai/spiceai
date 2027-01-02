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

use super::composite_flight_service::CompositeFlightService;
use super::peer::ClusterPeerLayer;
use super::scheduler_grpc::ClusterSchedulerGrpc;
use super::scheduler_registry::start_query_server_registry;
use super::split_query::{self, QueryServers};
use crate::Runtime;
use crate::auth::EndpointAuth;
use crate::cluster::ExecutorRegistry;
use crate::cluster::{ClusterServiceImpl, SchedulerPeers};
use crate::flight::middleware::{FlightSessionLayer, RequestContextLayer, WriteRateLimitLayer};
use crate::flight::{
    Error, Service as SpiceFlightService, configure_flight_server_transport,
    is_address_in_use_error, session_auth,
};
use ballista_core::serde::protobuf::scheduler_grpc_server::SchedulerGrpcServer;
use governor::RateLimiter;
use runtime_auth::layer::flight::BasicAuthLayer;
use runtime_proto::cluster_service_server::ClusterServiceServer;
use runtime_proto::publisher_service_server::PublisherServiceServer;
use runtime_tls::flight_incoming::tls_incoming;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tonic::service::{Interceptor, InterceptorLayer};
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tower::layer::util::{Identity, Stack};

/// How often a server that is loading its datasets looks whether it is ready.
const READY_POLL_INTERVAL: Duration = Duration::from_millis(500);

type ClusterServerResult<T> = std::result::Result<T, Error>;

/// Bind a TCP listener for the cluster server, mapping `AddrInUse` to the
/// dedicated error variant so the caller's logs stay consistent.
async fn bind_cluster_listener(bind_address: SocketAddr) -> Result<TcpListener, Error> {
    TcpListener::bind(bind_address).await.map_err(|source| {
        if source.kind() == std::io::ErrorKind::AddrInUse {
            Error::AddressAlreadyInUse {
                addr: bind_address.to_string(),
            }
        } else {
            Error::UnableToBindClusterListener { source }
        }
    })
}

/// The address a registered executor's Flight server binds: the port it registered at
/// `node_bind_ip`, the address `--node-bind-address` names and registration bound;
/// `fallback` when it has registered no port that fits a port number.
fn registered_bind_address(
    node_bind_ip: IpAddr,
    registered_port: Option<u32>,
    fallback: SocketAddr,
) -> SocketAddr {
    match registered_port.and_then(|port| u16::try_from(port).ok()) {
        Some(port) => SocketAddr::new(node_bind_ip, port),
        None => fallback,
    }
}

/// Requires cluster mTLS unless the node explicitly allows insecure connections.
#[derive(Clone, Copy)]
pub(crate) struct ClusterConnectionGate {
    mtls_enabled: bool,
    allow_insecure_connections: bool,
}

impl Interceptor for ClusterConnectionGate {
    fn call(&mut self, request: tonic::Request<()>) -> Result<tonic::Request<()>, Status> {
        if self.mtls_enabled || self.allow_insecure_connections {
            Ok(request)
        } else {
            Err(Status::permission_denied(
                "Cluster RPCs require cluster mTLS",
            ))
        }
    }
}

/// The server builder for the internal cluster port. Every service added to it is behind
/// [`ClusterConnectionGate`].
pub(crate) fn internal_cluster_server(
    mtls_enabled: bool,
    allow_insecure_connections: bool,
) -> Server<Stack<InterceptorLayer<ClusterConnectionGate>, Identity>> {
    Server::builder().layer(InterceptorLayer::new(ClusterConnectionGate {
        mtls_enabled,
        allow_insecure_connections,
    }))
}

/// Starts the internal cluster gRPC server for scheduler mode.
///
/// This server handles internal cluster communication:
/// - `SchedulerGrpcServer`: Ballista task scheduling protocol (executor registration, task dispatch)
/// - `ClusterServiceServer`: Spice-specific RPCs (`GetAppDefinition`, `ExpandSecret`)
///
/// This server should only be started when running in scheduler mode.
pub async fn start_internal_cluster_server(
    rt: Arc<Runtime>,
    shutdown_signal: Option<CancellationToken>,
    executor_registry: Arc<ExecutorRegistry>,
    scheduler_peers: Arc<RwLock<SchedulerPeers>>,
) -> ClusterServerResult<()> {
    let bind_address = rt.df.cluster_config.node_bind_address();

    let Some(scheduler) = rt
        .df
        .scheduler_server
        .read()
        .ok()
        .and_then(|r| r.iter().next().cloned())
    else {
        return Err(Error::ClusterSchedulerNotInitialized {});
    };

    let cluster_server_config = rt.df.cluster_config.cluster_server_config();
    let mtls_enabled = cluster_server_config.is_some();
    let mut server = internal_cluster_server(
        mtls_enabled,
        rt.df.cluster_config.allow_insecure_connections(),
    );

    if mtls_enabled {
        tracing::info!("Cluster mTLS enabled for internal cluster server");
    } else if !rt.df.cluster_config.allow_insecure_connections() {
        return Err(Error::InsecureConfiguration {
            message: "Cluster mode without mTLS requires the --allow-insecure-connections flag"
                .to_string(),
        });
    }

    // Requests on this port are executors' reports — task statuses, shuffle output
    // locations — never plans: the scheduler's own query path calls the job
    // methods in process. Responses carry the tasks' plans, so they stay unbounded.
    let scheduler_grpc_server = SchedulerGrpcServer::new(ClusterSchedulerGrpc::new(
        scheduler,
        Arc::clone(&executor_registry),
    ))
    .max_decoding_message_size(SCHEDULER_MAX_DECODING_MESSAGE_SIZE)
    .max_encoding_message_size(usize::MAX);

    let advertise_address = rt
        .df
        .cluster_config
        .scheduler_url_string()
        .map(str::to_string)
        .or_else(|| {
            rt.df
                .cluster_config
                .node_advertise_address()
                .map(str::to_string)
        })
        .unwrap_or_else(|| bind_address.to_string());

    // Use the shared executor stream registry if available (created during scheduler init).
    // This allows the scheduler callback to broadcast PollNow to connected executors.
    let cluster_service = if let Some(executor_streams) = rt.df.executor_stream_registry() {
        ClusterServiceImpl::with_executor_streams(
            Arc::clone(&rt.app),
            Arc::clone(&rt.secrets),
            advertise_address,
            scheduler_peers,
            Arc::clone(&rt.df),
            Arc::clone(&executor_registry),
            rt.metrics_reader().cloned(),
            executor_streams,
        )
    } else {
        ClusterServiceImpl::new(
            Arc::clone(&rt.app),
            Arc::clone(&rt.secrets),
            advertise_address,
            scheduler_peers,
            Arc::clone(&rt.df),
            Arc::clone(&executor_registry),
            rt.metrics_reader().cloned(),
        )
    };

    let cluster_service_server = ClusterServiceServer::new(cluster_service);

    let server = server
        .add_service(scheduler_grpc_server)
        .add_service(cluster_service_server);

    let serve_result = if let Some(server_config) = cluster_server_config {
        let listener = bind_cluster_listener(bind_address).await?;
        tracing::info!("Spice Runtime internal cluster server listening on {bind_address}");
        let incoming = tls_incoming(listener, server_config);
        if let Some(token) = shutdown_signal {
            server
                .serve_with_incoming_shutdown(incoming, token.cancelled())
                .await
        } else {
            server.serve_with_incoming(incoming).await
        }
    } else if let Some(token) = shutdown_signal {
        tracing::info!("Spice Runtime internal cluster server listening on {bind_address}");
        server
            .serve_with_shutdown(bind_address, token.cancelled())
            .await
    } else {
        tracing::info!("Spice Runtime internal cluster server listening on {bind_address}");
        server.serve(bind_address).await
    };

    serve_result.map_err(|e| {
        if is_address_in_use_error(&e) {
            return Error::AddressAlreadyInUse {
                addr: bind_address.to_string(),
            };
        }
        Error::UnableToStartClusterServer { source: e }
    })?;

    tracing::debug!("Spice Runtime internal cluster server stopped");

    Ok(())
}

/// Serves `PublisherService` on the internal port (`--node-bind-address`): the
/// staged batches other instances send the datasets this instance publishes.
/// A server with `runtime.params.cayenne_vnext: enabled` that shares
/// `runtime.state.location` serves it over cluster mTLS, or in plaintext
/// under `--allow-insecure-connections` without it
/// ([`crate::staged_ingest::serves_publisher`]); it refuses to start
/// otherwise. Never served on a public port.
pub async fn start_internal_publisher_server(
    rt: Arc<Runtime>,
    shutdown_signal: CancellationToken,
) -> ClusterServerResult<()> {
    let cluster = &rt.df.cluster_config;
    if !rt.serves_publisher() {
        return Err(Error::InsecureConfiguration {
            message: "the internal publisher port is served only by a server with `runtime.params.cayenne_vnext: enabled` that shares `runtime.state.location`, run with cluster mTLS or --allow-insecure-connections".to_string(),
        });
    }
    let bind_address = cluster.node_bind_address();
    let listener = bind_cluster_listener(bind_address).await?;
    if cluster.tls_enabled() {
        tracing::info!(
            "Serving staged batches from other instances over cluster mTLS on internal port {bind_address}"
        );
        if rt.publisher_endpoint().is_none() {
            tracing::warn!(
                "{}",
                crate::staged_ingest::unnamed_publisher_message(
                    bind_address,
                    cluster.node_advertise_address()
                )
            );
        }
    } else {
        tracing::warn!(
            "Serving staged batches from other instances in plaintext on internal port {bind_address}, because `--allow-insecure-connections` is set. Use it only on a trusted network, and do not expose this port publicly."
        );
    }
    let Some(endpoint) = rt.publisher_endpoint() else {
        return serve_publisher(Arc::clone(&rt.df), None, listener, shutdown_signal).await;
    };
    let Some(build) = rt.df.cluster_config.build() else {
        tracing::info!(
            "This instance runs its queries alone, as it was built outside a Git checkout and cannot tell which instances run the same build."
        );
        return serve_publisher(Arc::clone(&rt.df), None, listener, shutdown_signal).await;
    };
    let listed = Arc::new(RwLock::new(SchedulerPeers::new()));
    let (servers, query_parts) = QueryServers::new(&rt, &endpoint, &build, Arc::clone(&listed))
        .map_err(|source| Error::InsecureConfiguration {
            message: source.to_string(),
        })?;
    let installed = rt.df.query_servers.set(servers);
    debug_assert!(installed.is_ok(), "the servers of split queries are set");
    let leave_list = shutdown_signal.child_token();
    let serve = async {
        let served = serve_publisher(
            Arc::clone(&rt.df),
            Some(query_parts),
            listener,
            shutdown_signal,
        )
        .await;
        leave_list.cancel();
        served
    };
    let (served, ()) = tokio::join!(
        serve,
        join_query_servers(
            Arc::clone(&rt),
            &endpoint,
            build,
            listed,
            leave_list.clone()
        )
    );
    served?;
    tracing::debug!("Spice Runtime internal publisher server stopped");
    Ok(())
}

/// Lists this server among those that split queries over each other, once its
/// datasets are loaded, until `cancel`. Without the list it runs its queries
/// alone.
async fn join_query_servers(
    rt: Arc<Runtime>,
    endpoint: &str,
    build: String,
    listed: Arc<RwLock<SchedulerPeers>>,
    cancel: CancellationToken,
) {
    while !rt.status.is_ready() {
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(READY_POLL_INTERVAL) => {}
        }
    }
    let Some(state) = rt
        .read_app()
        .await
        .and_then(|app| app.runtime.scheduler_state())
    else {
        return;
    };
    let address = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, address)| address)
        .to_string();
    if let Err(source) =
        start_query_server_registry(rt, &state, address, build, cancel, listed).await
    {
        tracing::warn!(
            "This instance runs its queries alone, as it could not join the list of instances that share '{}': {source}",
            state.location
        );
    }
}

/// Serves `PublisherService`, and `query_parts` when this server takes part in
/// other instances' queries, on `listener` until `shutdown_signal`: over
/// cluster mTLS when `df`'s cluster configuration has it (a client must
/// present a certificate the cluster CA signed), else in plaintext, behind
/// [`ClusterConnectionGate`], which admits a request only under
/// `--allow-insecure-connections`.
pub(crate) async fn serve_publisher(
    df: Arc<crate::datafusion::DataFusion>,
    query_parts: Option<datafusion_distributed::Worker>,
    listener: TcpListener,
    shutdown_signal: CancellationToken,
) -> ClusterServerResult<()> {
    let address = listener
        .local_addr()
        .map_or_default(|address| address.to_string());
    let server_config = df.cluster_config.cluster_server_config();
    let server = internal_cluster_server(
        server_config.is_some(),
        df.cluster_config.allow_insecure_connections(),
    )
    .add_service(
        PublisherServiceServer::new(crate::staged_ingest::Publisher::new(Arc::clone(&df)))
            .max_decoding_message_size(crate::staged_ingest::PUBLISHER_MAX_DECODING_MESSAGE_SIZE),
    )
    .add_optional_service(query_parts.map(|worker| {
        worker
            .into_worker_server()
            .max_decoding_message_size(split_query::MAX_DECODING_MESSAGE_SIZE)
    }));
    let result = match server_config {
        Some(server_config) => {
            server
                .serve_with_incoming_shutdown(
                    tls_incoming(listener, server_config),
                    shutdown_signal.cancelled(),
                )
                .await
        }
        None => {
            server
                .serve_with_incoming_shutdown(
                    TcpIncoming::from(listener).with_nodelay(Some(true)),
                    shutdown_signal.cancelled(),
                )
                .await
        }
    };
    result.map_err(|e| {
        if is_address_in_use_error(&e) {
            return Error::AddressAlreadyInUse { addr: address };
        }
        Error::UnableToStartClusterServer { source: e }
    })
}

/// The largest message the scheduler's cluster port accepts. Executors send the
/// scheduler reports, not plans: a poll for work carries the statuses of the
/// tasks that finished since the last one, each with one entry (about 150 bytes)
/// per output partition, and a control-stream message carries metrics,
/// statistics or partition acknowledgements. A poll reporting a thousand tasks
/// that each wrote a thousand partitions is under 150 MiB, so this bound leaves
/// headroom over any report while keeping a peer from making the scheduler
/// buffer and decode an arbitrarily large message.
pub(crate) const SCHEDULER_MAX_DECODING_MESSAGE_SIZE: usize = 256 * 1024 * 1024;

/// Upper bound on h2 pending-accept resets the executor Flight server tolerates
/// before tripping Rapid-Reset flood protection. Set well above any realistic
/// shuffle cancellation burst; see `start_executor_flight_server` for rationale.
const EXECUTOR_MAX_PENDING_ACCEPT_RESET_STREAMS: usize = 100_000;

/// Starts the executor Flight server for both Ballista shuffle data and Spice SQL queries.
///
/// This server uses a composite Flight service that routes:
/// - Ballista-format requests (`FetchPartition`, `IO_BLOCK_TRANSPORT`) to `BallistaFlightService`
/// - SQL and `FlightSQL` requests to Spice's Flight service
///
/// mTLS is optional when `--allow-insecure-connections` is used.
pub async fn start_executor_flight_server(
    bind_address: std::net::SocketAddr,
    rt: Arc<Runtime>,
    endpoint_auth: EndpointAuth,
    shutdown_signal: Option<CancellationToken>,
) -> ClusterServerResult<()> {
    let cluster_server_config = rt.df.cluster_config.cluster_server_config();
    let has_flight_auth = endpoint_auth.flight_basic_auth.is_some();

    // The executor Flight server is the cluster shuffle endpoint: reducer partitions
    // fetch concurrently over a pooled, multiplexed HTTP/2 connection per peer, and a
    // stage cancellation resets the in-flight fetch streams in bursts. Those legitimate
    // RST_STREAMs would otherwise trip h2's Rapid-Reset flood protection
    // (`GOAWAY ENHANCE_YOUR_CALM` after 20 pending-accept resets, hyperium/hyper#2877),
    // so the threshold is set well above any realistic shuffle cancellation burst. This
    // is an internal cluster endpoint reached only by the scheduler and peer executors;
    // in production that path is secured by cluster mTLS. Running without mTLS requires
    // the dev-only `--allow-insecure-connections` flag, which is not used in deployments
    // exposed to untrusted clients, so relaxing the Rapid-Reset threshold is safe.
    let server = configure_flight_server_transport(Server::builder())
        .http2_max_pending_accept_reset_streams(Some(EXECUTOR_MAX_PENDING_ACCEPT_RESET_STREAMS));

    if cluster_server_config.is_some() {
        tracing::info!("Cluster mTLS enabled for executor flight server");
    } else if !rt.df.cluster_config.allow_insecure_connections() {
        return Err(Error::InsecureConfiguration {
            message: "Cluster mode without mTLS requires the --allow-insecure-connections flag"
                .to_string(),
        });
    }

    if !has_flight_auth {
        tracing::debug!(
            "Executor Flight API key auth is disabled; accepting scheduler-trusted DoPut requires cluster mTLS"
        );
    }

    // Create composite Flight service that handles both Ballista and Spice protocols
    let spice_service = SpiceFlightService::new(
        endpoint_auth.flight_basic_auth.as_ref().map(Arc::clone),
        rt.datafusion().data_update_broadcaster(),
    );
    let session_store = spice_service.session_store();
    // The executor's shuffle work directory, so the composite service can confine
    // peer shuffle fetches to it (a peer fetches output by file path).
    let shuffle_work_dir = rt
        .df
        .executor
        .read()
        .ok()
        .and_then(|executor| executor.as_ref().map(|e| e.work_dir().to_string()));
    let composite_service = CompositeFlightService::new(spice_service, shuffle_work_dir);
    #[cfg(feature = "models")]
    let composite_service = match rt.model_placements_handle() {
        Some(models) => composite_service.with_models(models),
        None => composite_service,
    };

    // Wrap the auth in session-awareness to accept session IDs as bearer tokens
    let session_aware_auth = session_auth::with_session_awareness(
        endpoint_auth.flight_basic_auth,
        session_store.clone(),
    );
    let auth_layer = tower::ServiceBuilder::new()
        .layer(BasicAuthLayer::new(session_aware_auth))
        .into_inner();

    // Shared job executor slot (cluster scheduler only), resolved per request.
    let job_executor = rt.job_executor_handle();
    let flight_write_rate_limit_enabled = rt.flight_write_rate_limit_enabled();

    // Add middleware layers for request context, the sending cluster node, auth,
    // and rate limiting
    let rate_limits = &rt.rate_limits;
    let mut server = server
        .layer(
            RequestContextLayer::new(rt.app(), rt.datafusion(), rt.secrets())
                .with_job_executor(job_executor),
        )
        .layer(ClusterPeerLayer::new(
            rt.df
                .cluster_config
                .tls_config()
                .map(|tls| Arc::clone(tls.scheduler_identities())),
        ))
        .layer(auth_layer)
        .layer(FlightSessionLayer::new(
            rt.datafusion(),
            session_store,
            has_flight_auth,
        ))
        .layer(WriteRateLimitLayer::new(
            RateLimiter::direct(rate_limits.flight_write_limit),
            flight_write_rate_limit_enabled,
        ));

    let server = server.add_service(
        // Every cluster client — the scheduler's forwarded writes and scans, peer
        // executors' shuffle fetches and broadcast-join scans — sends messages no
        // larger than `flight_client::MAX_ENCODING_MESSAGE_SIZE`, so no larger
        // message is accepted. Responses carry shuffle data and stay unbounded.
        arrow_flight::flight_service_server::FlightServiceServer::new(composite_service)
            .max_decoding_message_size(flight_client::MAX_ENCODING_MESSAGE_SIZE)
            .max_encoding_message_size(usize::MAX),
    );

    // Serve where the executor registered: its port, which differs from the configured
    // one when registration fell back to a dynamic port, at the node bind address.
    // The registered host is the advertise address, where peers reach this executor:
    // behind NAT or a published container port it is not an address of this machine,
    // and binding it fails with "Cannot assign requested address".
    let bind_address = registered_bind_address(
        rt.df.cluster_config.node_bind_address().ip(),
        rt.df
            .executor
            .read()
            .ok()
            .and_then(|maybe_executor| maybe_executor.as_ref().map(|e| e.metadata.port)),
        bind_address,
    );

    let serve_result = if let Some(server_config) = cluster_server_config {
        let listener = bind_cluster_listener(bind_address).await?;
        // Bind succeeded — emit started log + metric only now.
        tracing::info!("Spice Runtime executor Flight listening on {bind_address}");
        runtime_metrics::spiced_runtime::FLIGHT_SERVER_START.add(1, &[]);
        let incoming = tls_incoming(listener, server_config);
        if let Some(token) = shutdown_signal {
            server
                .serve_with_incoming_shutdown(incoming, token.cancelled())
                .await
        } else {
            server.serve_with_incoming(incoming).await
        }
    } else if let Some(token) = shutdown_signal {
        tracing::info!("Spice Runtime executor Flight listening on {bind_address}");
        runtime_metrics::spiced_runtime::FLIGHT_SERVER_START.add(1, &[]);
        server
            .serve_with_shutdown(bind_address, token.cancelled())
            .await
    } else {
        tracing::info!("Spice Runtime executor Flight listening on {bind_address}");
        runtime_metrics::spiced_runtime::FLIGHT_SERVER_START.add(1, &[]);
        server.serve(bind_address).await
    };

    serve_result.map_err(|e| {
        if is_address_in_use_error(&e) {
            return Error::AddressAlreadyInUse {
                addr: bind_address.to_string(),
            };
        }
        Error::UnableToStartFlightServer { source: e }
    })?;

    tracing::debug!("Spice Runtime executor Flight stopped");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::registered_bind_address;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    #[test]
    fn binds_the_node_bind_address_at_the_registered_port() {
        let every = IpAddr::V4(Ipv4Addr::UNSPECIFIED);
        let flight: SocketAddr = "127.0.0.1:50051".parse().expect("address");
        // The advertise host never enters it: a peer-facing address need not be local.
        assert_eq!(
            registered_bind_address(every, Some(29160), flight),
            SocketAddr::new(every, 29160)
        );
        // A dynamic port that registration fell back to.
        assert_eq!(
            registered_bind_address(every, Some(41234), flight),
            SocketAddr::new(every, 41234)
        );
        assert_eq!(registered_bind_address(every, None, flight), flight);
        assert_eq!(registered_bind_address(every, Some(70_000), flight), flight);
    }
}
