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

//! The connection plumbing every Spice HTTP listener shares, and the health-only server a
//! cluster executor runs. The full HTTP API is served by the `runtime-http` crate through
//! [`crate::HttpApi`].
//!
//! Log events keep the `runtime::http` target the HTTP server has always logged under.

use std::{fmt::Debug, net::SocketAddr, sync::Arc, time::Duration};

use async_trait::async_trait;
use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::{Builder, Connection};
use hyper_util::service::TowerToHyperService;
use runtime_auth::{HttpAuth, IdentitySource};
use runtime_tls::TlsConfig;
use snafu::prelude::*;
use tokio::net::TcpStream;
use tokio::net::{TcpListener, ToSocketAddrs};
use tokio::sync::watch::{self, Receiver};
use tokio_util::sync::CancellationToken;
use tower::util::MapRequest;

use crate::{Runtime, config::Config, http_request_body::MinDataRateBody};
#[cfg(test)]
use tokio_rustls::TlsAcceptor;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("Unable to bind to address: {source}"))]
    UnableToBindServerToPort { source: std::io::Error },

    #[snafu(display("Unable to start HTTP server: {source}"))]
    UnableToStartHttpServer { source: std::io::Error },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// What [`HttpApi::serve`] needs to serve the HTTP API.
pub struct HttpServeOptions {
    pub bind_address: SocketAddr,
    pub config: Arc<Config>,
    pub tls_config: Option<Arc<TlsConfig>>,
    pub auth_provider: Option<Arc<dyn HttpAuth + Send + Sync>>,
    pub identity_source: IdentitySource,
    pub shutdown_signal: Option<CancellationToken>,
}

/// The HTTP API a runtime serves from [`Runtime::start_servers`].
///
/// It lives in the `runtime-http` crate, above `runtime`, so editing a handler
/// does not rebuild `runtime`. The binary passes it to
/// [`crate::builder::RuntimeBuilder::with_http_api`].
#[async_trait]
pub trait HttpApi: Send + Sync {
    /// Serves the HTTP API on `options.bind_address` until `options.shutdown_signal`
    /// is cancelled.
    async fn serve(&self, rt: Arc<Runtime>, options: HttpServeOptions) -> Result<()>;
}

/// Starts a minimal HTTP server that only serves the `/health` endpoint.
///
/// This is used by cluster executors which need a health endpoint for Kubernetes
/// probes but don't require the full HTTP API.
pub async fn start_health_only<A>(
    bind_address: A,
    shutdown_signal: Option<CancellationToken>,
) -> Result<()>
where
    A: ToSocketAddrs + Debug,
{
    use axum::routing::get;

    let routes = Router::new().route("/health", get(|| async { "ok\n" }));

    let listener = TcpListener::bind(&bind_address)
        .await
        .context(UnableToBindServerToPortSnafu)?;
    tracing::info!(target: "runtime::http", "Spice Runtime HTTP health endpoint listening on {bind_address:?}");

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

                process_tcp_stream(stream, routes.clone(), shutdown_notify.subscribe());
            },
            () = shutdown_signal.cancelled() => {
                tracing::debug!(target: "runtime::http", "Health HTTP server received shutdown signal");
                drop(listener);
                let num_active = shutdown_notify.receiver_count();
                if num_active > 0 {
                    tracing::info!(target: "runtime::http",
                        "Detected {num_active} active health check requests. Waiting for completion before shutting down..."
                    );
                }
                shutdown_notify.send(()).ok();
                shutdown_notify.closed().await;
                break;
            }
        }
    }

    tracing::debug!(target: "runtime::http", "Health HTTP server stopped");

    Ok(())
}

/// Logs how `listener` (`HTTP`, `Flight`), bound to `bind_address`, serves requests without
/// credentials on a runtime without `runtime.auth`: as the local operator (INFO), or read-only
/// (WARN).
pub fn log_anonymous_access(listener: &str, bind_address: &SocketAddr) {
    let access = runtime_auth::AnonymousAccess::of_listener(bind_address);
    let line = access.startup_line(listener, bind_address);
    if access.startup_line_warns() {
        tracing::warn!(target: "runtime::http", "{line}");
    } else {
        tracing::info!(target: "runtime::http", "{line}");
    }
}

/// Disables Nagle's algorithm on an accepted connection.
///
/// hyper emits a response as several small writes (head, then body or chunk
/// frames). With Nagle enabled, every write after the first is held until the
/// client acknowledges the previous one, and a client in delayed-ACK mode
/// withholds that acknowledgement for tens of milliseconds — so a small query
/// result lands ~40ms after the query finished, while a large one that fills a
/// full segment arrives immediately. The Flight server gets the same treatment
/// from tonic's transport defaults.
///
/// Failing to set the option costs latency but not correctness, so the
/// connection is still served.
pub fn set_tcp_nodelay(stream: &TcpStream) {
    if let Err(e) = stream.set_nodelay(true) {
        tracing::debug!(target: "runtime::http",
            "Unable to disable Nagle's algorithm on an HTTP connection, so small responses on it may be delayed by tens of milliseconds: {e}"
        );
    }
}

/// Serves `routes` on a plaintext connection until it closes or `on_shutdown` fires, after
/// which the connection finishes its in-flight request and closes.
pub fn process_tcp_stream(stream: TcpStream, routes: Router, on_shutdown: Receiver<()>) {
    set_tcp_nodelay(&stream);
    tokio::spawn({
        let conn = serve_connection(stream, routes);
        async move { handle_connection(conn, on_shutdown).await }
    });
}

/// Maximum time a client may take to send the full request-header block on an
/// HTTP/1 connection. Bounds Slowloris-style header-dribble attacks that would
/// otherwise hold connections (and their spawned tasks/FDs) open indefinitely.
const HTTP_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Gives a request's body the minimum data rate of [`MinDataRateBody`].
pub type RequireBodyDataRate = fn(
    hyper::Request<hyper::body::Incoming>,
) -> hyper::Request<MinDataRateBody<hyper::body::Incoming>>;

fn require_body_data_rate(
    request: hyper::Request<hyper::body::Incoming>,
) -> hyper::Request<MinDataRateBody<hyper::body::Incoming>> {
    request.map(MinDataRateBody::new)
}

/// The hyper service [`serve_connection`] serves a [`Router`] with.
pub type HttpService = TowerToHyperService<MapRequest<Router, RequireBodyDataRate>>;

/// A hyper connection serving `service` on `stream`, HTTP/1 and HTTP/2, with the HTTP/1
/// header-read timeout and, on both protocols, the minimum request-body data rate of
/// [`MinDataRateBody`].
pub fn serve_connection<S>(
    stream: S,
    service: Router,
) -> Connection<'static, TokioIo<S>, HttpService, TokioExecutor>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let hyper_service = TowerToHyperService::new(MapRequest::new(
        service,
        require_body_data_rate as RequireBodyDataRate,
    ));
    let mut builder = Builder::new(TokioExecutor::new());
    // Apply an HTTP/1 header-read timeout (auto HTTP/1+2 serving is preserved).
    // HTTP/2 has its own framing/flow-control limits, so this targets the
    // plaintext/HTTP-1 Slowloris vector.
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HTTP_HEADER_READ_TIMEOUT);
    builder
        .serve_connection(TokioIo::new(stream), hyper_service)
        .into_owned()
}

/// Drives `conn` to completion, shutting it down gracefully once `on_shutdown` fires.
pub async fn handle_connection<S>(
    conn: Connection<'static, TokioIo<S>, HttpService, TokioExecutor>,
    mut on_shutdown: Receiver<()>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    // Implementation is inspired by axum WithGracefulShutdown:
    // https://github.com/tokio-rs/axum/blob/main/axum/src/serve/mod.rs#L344

    tokio::pin!(conn);
    tokio::select! {
        result = &mut conn.as_mut() => {
            if let Err(e) = result {
                tracing::debug!(target: "runtime::http", error = ?e, "Error serving HTTP connection.");
            }
        },
        _ = on_shutdown.changed() => {
            tracing::trace!(target: "runtime::http", "Received shutdown signal, starting graceful connection shutdown");
            conn.as_mut().graceful_shutdown();
            let _ = conn.as_mut().await;
        }
    }
}

/// The text of an error that a layer in front of a handler answered, for an
/// API that wraps it in its own error envelope: the `error` string of the
/// runtime's `{"error": "…"}` body, a JSON `message` field, or the body's text.
#[must_use]
pub fn layer_error_text(bytes: &[u8]) -> String {
    if let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes)
        && let Some(text) = value
            .get("error")
            .and_then(serde_json::Value::as_str)
            .or_else(|| value.get("message").and_then(serde_json::Value::as_str))
    {
        return text.to_string();
    }
    String::from_utf8_lossy(bytes).trim().to_string()
}

/// A TLS acceptor for the repository's test certificate.
#[cfg(test)]
pub(crate) fn test_tls_acceptor() -> TlsAcceptor {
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
    use http::StatusCode;
    use std::time::Duration;
    use tokio::{io::AsyncReadExt, net::TcpListener, sync::watch, time::timeout};

    // Router that immediately responds with "ok"
    fn ok_router() -> Router {
        Router::new().route("/", get(|| async { "ok" }))
    }

    #[tokio::test]
    async fn test_process_tcp_stream_request_completed() {
        // Bind a listener on a system assigned available port
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("to create listener");
        let addr = listener.local_addr().expect("to get local addr");
        let (shutdown_notify, shutdown_rx) = watch::channel(());

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("to accept connection");
            process_tcp_stream(stream, ok_router(), shutdown_rx);
        });
        let client = build_test_http_client();
        let resp = timeout(
            Duration::from_secs(2),
            client.get(format!("http://{addr}/")).send(),
        )
        .await
        .expect("to complete request before timeout")
        .expect("to get response");

        assert_eq!(resp.status(), StatusCode::OK);

        drop(client);
        // The connection task holds a shutdown receiver for as long as the
        // connection is open, so `closed()` resolves exactly when it has ended.
        timeout(Duration::from_secs(2), shutdown_notify.closed())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the connection should close once the client is dropped; {} connection(s) still open",
                    shutdown_notify.receiver_count()
                )
            });

        assert_eq!(
            shutdown_notify.receiver_count(),
            0,
            "Should be no active connections"
        );

        // Verify that the shutdown does not fail if there are no active connections
        shutdown_notify.send(()).ok();
        timeout(Duration::from_secs(1), shutdown_notify.closed())
            .await
            .expect("should complete shutdown notification");
    }

    /// A shutdown closes a connection that has no request in flight, and the connection's task
    /// then drops its shutdown receiver.
    #[tokio::test]
    async fn test_process_tcp_stream_graceful_shutdown() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("to create listener");
        let addr = listener.local_addr().expect("to get local addr");
        let (shutdown_notify, shutdown_rx) = watch::channel(());

        let mut client = TcpStream::connect(addr).await.expect("to connect");
        let (stream, _) = listener.accept().await.expect("to accept connection");
        process_tcp_stream(stream, ok_router(), shutdown_rx);
        assert_eq!(
            shutdown_notify.receiver_count(),
            1,
            "Must be one active connection"
        );

        shutdown_notify.send(()).ok();
        let mut byte = [0u8; 1];
        let read = timeout(Duration::from_secs(5), client.read(&mut byte))
            .await
            .expect("the server should close an idle connection after shutdown")
            .expect("to read from the connection");
        assert_eq!(read, 0, "the server should close the connection, not write");
        timeout(Duration::from_secs(1), shutdown_notify.closed())
            .await
            .expect("should complete shutdown notification");
    }

    /// A shutdown lets a request that is already being handled finish: the client gets its
    /// response, marked `connection: close`, and then the server closes the connection and its
    /// task drops its shutdown receiver.
    #[tokio::test]
    async fn test_process_tcp_stream_graceful_shutdown_finishes_the_request_in_flight() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("to create listener");
        let addr = listener.local_addr().expect("to get local addr");
        let (shutdown_notify, shutdown_rx) = watch::channel(());

        let arrived = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let router = {
            let (arrived, release) = (Arc::clone(&arrived), Arc::clone(&release));
            Router::new().route(
                "/",
                get(move || async move {
                    arrived.notify_one();
                    release.notified().await;
                    "finished"
                }),
            )
        };
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("to accept connection");
            process_tcp_stream(stream, router, shutdown_rx);
        });
        // The test holds a client of the same pool until the end, so only the server can close
        // the connection.
        let client = build_test_http_client();
        let request = tokio::spawn({
            let client = client.clone();
            async move {
                let response = client.get(format!("http://{addr}/")).send().await?;
                let status = response.status();
                let connection = response.headers().get(http::header::CONNECTION).cloned();
                Ok::<_, reqwest::Error>((status, connection, response.text().await?))
            }
        });
        timeout(Duration::from_secs(5), arrived.notified())
            .await
            .expect("the request should reach its handler");

        // The handler cannot finish before `release`, so when the connection's task next runs,
        // the shutdown is the only branch of its select that is ready. On this current-thread
        // runtime, `yield_now` runs every queued task, the connection's among them, before the
        // test resumes, so the shutdown reaches the connection before the handler is released.
        shutdown_notify.send(()).ok();
        tokio::task::yield_now().await;
        assert!(
            !request.is_finished(),
            "the shutdown must not end a request in flight"
        );

        release.notify_one();
        let (status, connection, body) = timeout(Duration::from_secs(5), request)
            .await
            .expect("the request should finish once its handler does")
            .expect("the request task should not panic")
            .expect("the request in flight should get its response");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "finished");
        // hyper marks the response `connection: close` only when the shutdown reached the
        // connection while its request was in flight.
        assert_eq!(
            connection.as_ref().map(http::HeaderValue::as_bytes),
            Some(&b"close"[..]),
            "the shutdown should end keep-alive on the connection whose request was in flight"
        );
        timeout(Duration::from_secs(5), shutdown_notify.closed())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the server should close the connection after its request in flight; {} connection(s) still open",
                    shutdown_notify.receiver_count()
                )
            });
        drop(client);
    }

    /// A small `/v1/sql` result leaves the server as several short writes (the
    /// head, a chunk per record batch, the chunked terminator). With Nagle's
    /// algorithm enabled, every write after the first waits for the client to
    /// acknowledge the previous one, and a client in delayed-ACK mode withholds
    /// that acknowledgement for tens of milliseconds.
    ///
    /// regression test for #13867
    #[tokio::test]
    async fn test_process_tcp_stream_disables_nagle() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("to create listener");
        let addr = listener.local_addr().expect("to get local addr");
        let (_shutdown_notify, shutdown_rx) = watch::channel(());

        let accepted = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("to accept connection");
            // Duplicate the accepted socket, so its options stay readable after
            // the connection itself is handed to the server. Both refer to the
            // same socket, so they report the same option values.
            let stream = stream.into_std().expect("to unwrap accepted stream");
            let observer = stream.try_clone().expect("to duplicate accepted stream");
            assert!(
                !observer
                    .nodelay()
                    .expect("to read the accepted socket options"),
                "a freshly accepted connection must still have Nagle's algorithm enabled, otherwise this test cannot tell whether the server disables it"
            );
            let stream = TcpStream::from_std(stream).expect("to rewrap accepted stream");

            process_tcp_stream(stream, ok_router(), shutdown_rx);
            observer
        });

        let client = build_test_http_client();
        let resp = timeout(
            Duration::from_secs(2),
            client.get(format!("http://{addr}/")).send(),
        )
        .await
        .expect("to complete request before timeout")
        .expect("to get response");
        assert_eq!(resp.status(), StatusCode::OK);

        let observer = accepted.await.expect("to finish accepting the connection");
        assert!(
            observer
                .nodelay()
                .expect("to read the accepted socket options"),
            "the server must disable Nagle's algorithm on connections it accepts"
        );
    }

    fn build_test_http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|err| panic!("failed to build test http client: {err}"))
    }
}
