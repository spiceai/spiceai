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

#![recursion_limit = "256"]

//! The Spice HTTP API: `/health`, `/v1/*`, the OpenAI-compatible API, MCP, OTLP/HTTP and the
//! rest of the routes in `routes`. `spiced` serves it by passing [`SpiceHttpApi`] to
//! [`runtime::builder::RuntimeBuilder::with_http_api`].
//!
//! Log events keep the `runtime::http::…` targets they had when this code lived in `runtime`,
//! so they keep reaching the logs and the OpenTelemetry scope they always did.

use std::{borrow::Cow, sync::Arc, time::Duration};

use async_trait::async_trait;
use axum::Router;
use runtime_auth::layer::http::AuthLayer;
use snafu::prelude::*;
use spicepod::component::runtime::CorsConfig;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::watch::{self, Receiver};
use tokio_rustls::TlsAcceptor;

use runtime::Runtime;
use runtime::http_server::{
    HttpApi, HttpServeOptions, Result, UnableToBindServerToPortSnafu, handle_connection,
    process_tcp_stream, serve_connection, set_tcp_nodelay,
};
use runtime_search::search_engine::SearchEngine;

#[cfg(feature = "openapi")]
pub use routes::get_api_doc;
#[cfg(test)]
#[cfg(feature = "models")]
mod gemini_tests;
pub mod host_policy;
#[cfg(test)]
#[cfg(feature = "mcp")]
mod mcp_session_tests;
#[cfg(feature = "mcp")]
mod mcp_transport;
#[cfg(test)]
#[cfg(feature = "models")]
mod messages_tests;
#[cfg(test)]
#[cfg(feature = "models")]
mod model_capability_tests;
mod mtls;
pub(crate) mod optional_json;
#[cfg(test)]
mod refresh_sql_depth_tests;
mod response_outcome;
mod routes;
mod server_timing;
#[cfg(test)]
mod withheld_tool_choice_tests;
#[cfg(test)]
mod write_access_tests;

pub mod v1;

// Links the Cayenne engine into the test binary; it registers itself, and the tests that
// accelerate a dataset need it.
#[cfg(test)]
use accelerator_cayenne as _;

/// The Spice HTTP API: `/health`, `/v1/*`, the OpenAI-compatible API, MCP and the rest of the
/// routes in [`routes`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SpiceHttpApi;

#[async_trait]
impl HttpApi for SpiceHttpApi {
    async fn serve(&self, rt: Arc<Runtime>, options: HttpServeOptions) -> Result<()> {
        start(rt, options).await
    }
}

async fn start(rt: Arc<Runtime>, options: HttpServeOptions) -> Result<()> {
    let HttpServeOptions {
        bind_address,
        config,
        tls_config,
        auth_provider,
        identity_source,
        shutdown_signal,
    } = options;
    let vsearch = Arc::new(
        SearchEngine::new(
            rt.datafusion() as Arc<dyn runtime_query_engine::query_engine::QueryEngine>,
            rt.search_primary_keys(),
            runtime::search::util::RuntimeTableProviderExplorer,
        )
        .with_search_cache(rt.datafusion().search_cache_provider()),
    );
    let app_lock = rt.app();
    let app = app_lock.read().await;
    let cors_config: Cow<'_, CorsConfig> = match app.as_ref() {
        Some(app) => Cow::Borrowed(&app.runtime.cors),
        None => Cow::Owned(CorsConfig::default()),
    };
    // `runtime.allowed_hosts` follows the same pattern as builder.rs: Config.runtime,
    // if present, replaces the whole runtime. MCP Origin CORS is resolved from the
    // same override in `routes::mcp_origin_cors`. HTTP CORS stays on the app
    // spicepod (a cache-only Config.runtime override must not disable browser CORS).
    // The runtime requires authentication when it checks API keys or client
    // certificates on every request; otherwise the listener answers only to
    // local hosts and origins (see `host_policy`).
    let requires_auth = auth_provider.is_some()
        || tls_config
            .as_ref()
            .is_some_and(|tls| tls.client_auth == runtime_tls::ClientAuthEnforcement::Required);
    let effective_runtime = config
        .runtime
        .as_ref()
        .or_else(|| app.as_ref().map(|app| &app.runtime));
    let request_origin = Arc::new(host_policy::RequestOriginPolicy::new(
        requires_auth,
        effective_runtime.and_then(spicepod::component::runtime::Runtime::effective_allowed_hosts),
        &cors_config,
        tls_config.is_some(),
    ));
    // A runtime that does not require authentication may receive a request without
    // credentials; this listener's bind address decides how it is served.
    let serves_anonymous_requests = !requires_auth;
    let anonymous_listener = config.http_bind_address;
    let auth_layer = auth_provider.map(AuthLayer::new);
    let routes = routes::routes(
        &rt,
        config,
        vsearch,
        auth_layer,
        &cors_config,
        tls_config.is_some(),
        request_origin,
    );
    drop(app);

    let listener = TcpListener::bind(&bind_address)
        .await
        .context(UnableToBindServerToPortSnafu)?;
    tracing::info!(target: "runtime::http", "Spice Runtime HTTP listening on {bind_address:?}");
    if serves_anonymous_requests {
        runtime::http_server::log_anonymous_access("HTTP", &anonymous_listener);
    }

    runtime_metrics::spiced_runtime::HTTP_SERVER_START.add(1, &[]);

    let shutdown_signal = shutdown_signal.unwrap_or_default();

    let (shutdown_notify, _) = watch::channel(());

    loop {
        tokio::select! {
            conn = listener.accept() => {
                let stream = match conn {
                    Ok((stream, _)) => stream,
                    Err(e) => {
                        tracing::debug!(target: "runtime::http", "Error accepting connection to serve HTTP request: {e}");
                        continue;
                    }
                };

                match tls_config {
                    Some(ref config) => {
                        let acceptor = TlsAcceptor::from(Arc::clone(&config.http_server_config));
                        process_tls_tcp_stream(
                            stream,
                            acceptor,
                            routes.clone(),
                            mtls::ClientCertPolicy {
                                identity_source,
                                client_auth: config.client_auth,
                                trust_anchors: config.client_trust_anchors(),
                            },
                            shutdown_notify.subscribe(),
                            runtime_tls::TLS_HANDSHAKE_TIMEOUT,
                        );
                    }
                    None => {
                        process_tcp_stream(stream, routes.clone(), shutdown_notify.subscribe());
                    }
                }
            },
            () = shutdown_signal.cancelled() => {
                tracing::debug!(target: "runtime::http", "Received shutdown signal");
                drop(listener); // stop accepting new connections while shutting down
                let num_active = shutdown_notify.receiver_count();
                if num_active > 0 {
                    tracing::info!(target: "runtime::http",
                        "Detected {num_active} active requests. Waiting for completion before shutting down..."
                    );
                }
                shutdown_notify.send(()).ok();
                // Wait for all active connections to close
                shutdown_notify.closed().await;
                break;
            }
        }
    }

    tracing::debug!(target: "runtime::http", "Stopped");

    Ok(())
}

fn process_tls_tcp_stream(
    stream: TcpStream,
    acceptor: TlsAcceptor,
    routes: Router,
    client_certs: mtls::ClientCertPolicy,
    on_shutdown: Receiver<()>,
    handshake_timeout: Duration,
) {
    set_tcp_nodelay(&stream);
    tokio::spawn(async move {
        match runtime_tls::accept_within(&acceptor, stream, handshake_timeout).await {
            Ok(tls_stream) => {
                // Pre-compute the per-connection mTLS identities
                // (`ChannelIdentity` always; `MtlsPrincipal` only in
                // `Channel` mode) once at accept-time so per-request
                // middleware does no X.509 parsing on the hot path.
                // Every request served on this TLS connection then
                // sees the same `Arc<PerConnTls>` in its extensions.
                let per_conn = mtls::PerConnTls::build(
                    tls_stream.get_ref().1.peer_certificates(),
                    &client_certs,
                );
                let routes = mtls::install_per_conn_extension(routes, per_conn);
                let conn = serve_connection(tls_stream, routes);
                handle_connection(conn, on_shutdown).await;
            }
            Err(e) => {
                tracing::debug!(target: "runtime::http", "Error accepting TLS connection: {e}");
            }
        }
    });
}

/// A TLS acceptor for the repository's test certificate.
#[cfg(test)]
fn test_tls_acceptor() -> TlsAcceptor {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

    let _ = rustls::crypto::CryptoProvider::install_default(
        rustls::crypto::aws_lc_rs::default_provider(),
    );
    let cert = CertificateDer::from_pem_slice(include_bytes!("../../../test/tls/spiced_cert.pem"))
        .expect("the fixture is a PEM certificate");
    let key = PrivateKeyDer::from_pem_slice(include_bytes!("../../../test/tls/spiced_key.pem"))
        .expect("the fixture is a PEM private key");
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .expect("the fixture certificate and key match");
    TlsAcceptor::from(Arc::new(config))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, routing::get};
    use std::time::Duration;
    use tokio::{io::AsyncReadExt, net::TcpListener, sync::watch, time::timeout};

    // Router that immediately responds with "ok"
    fn ok_router() -> Router {
        Router::new().route("/", get(|| async { "ok" }))
    }

    #[tokio::test]
    async fn a_client_that_never_completes_the_tls_handshake_is_disconnected() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("to create listener");
        let addr = listener.local_addr().expect("to get local addr");
        let (shutdown_notify, shutdown_rx) = watch::channel(());

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("to accept connection");
            process_tls_tcp_stream(
                stream,
                test_tls_acceptor(),
                ok_router(),
                mtls::ClientCertPolicy {
                    identity_source: runtime_auth::IdentitySource::Anonymous,
                    client_auth: runtime_tls::ClientAuthEnforcement::Disabled,
                    trust_anchors: None,
                },
                shutdown_rx,
                Duration::from_millis(200),
            );
        });

        // Connects and never sends a `ClientHello`.
        let mut silent = TcpStream::connect(addr).await.expect("to connect");
        let mut buf = [0u8; 1];
        let read = timeout(Duration::from_secs(5), silent.read(&mut buf))
            .await
            .expect("the server closes the connection once its handshake deadline passes");
        assert!(
            matches!(read, Ok(0) | Err(_)),
            "the server closes the connection without sending anything: {read:?}"
        );
        // The connection task holds a shutdown receiver until it ends, so a
        // graceful shutdown does not wait for this connection.
        timeout(Duration::from_secs(5), shutdown_notify.closed())
            .await
            .expect("the connection task ends");
    }
}
