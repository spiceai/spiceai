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

use reqwest::{
    ClientBuilder, RequestBuilder, Response, StatusCode,
    header::{ACCEPT_ENCODING, HeaderMap},
};
use std::sync::atomic::AtomicU64;
use std::time::{Duration, SystemTime};
use tokio::sync::Semaphore;
use util::retry_strategy::{Backoff, BackoffMethod, RetryBackoffBuilder};
pub(crate) const DEFAULT_HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const DEFAULT_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_HTTP_POOL_IDLE_TIMEOUT: Duration = Duration::from_mins(5);
const DEFAULT_HTTP_TCP_KEEPALIVE: Duration = Duration::from_mins(1);
const DEFAULT_HTTP_POOL_MAX_IDLE_PER_HOST: usize = 16;
const DEFAULT_HTTP_RETRIES: usize = 3;
pub(crate) const MAX_HTTP_BACKOFF: Duration = Duration::from_mins(5);
pub const SUPPORTED_ACCEPT_ENCODINGS: &str = "zstd, br, gzip, deflate";

/// Groups the optional retry, concurrency, and observability knobs accepted by
/// the `send_request_with_retry*` family of helpers.
#[derive(Default)]
pub struct RetryConfig<'a> {
    pub concurrency_limit: Option<&'a Semaphore>,
    pub max_retries: Option<usize>,
    pub backoff_method: Option<BackoffMethod>,
    pub retry_counter: Option<&'a AtomicU64>,
    pub inflight_counter: Option<&'a AtomicU64>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum RetryReason {
    RateLimit,
    ServerError,
    Network,
}

/// A returned error names the request URL without its query string or fragment.
pub async fn send_request_with_retry<F>(
    service_name: &str,
    operation_name: &str,
    build_request: F,
) -> Result<Response, reqwest::Error>
where
    F: Fn() -> RequestBuilder,
{
    send_request_with_retry_and_concurrency_limit(
        service_name,
        operation_name,
        build_request,
        &RetryConfig::default(),
    )
    .await
}

/// A returned error names the request URL without its query string or fragment.
pub async fn send_request_with_retry_and_concurrency_limit<F>(
    service_name: &str,
    operation_name: &str,
    build_request: F,
    config: &RetryConfig<'_>,
) -> Result<Response, reqwest::Error>
where
    F: Fn() -> RequestBuilder,
{
    let max_retries = config.max_retries.unwrap_or(DEFAULT_HTTP_RETRIES);
    let transient_method = config.backoff_method.unwrap_or(BackoffMethod::Fibonacci);
    let mut transient_backoff = RetryBackoffBuilder::new()
        .method(transient_method)
        .max_duration(Some(MAX_HTTP_BACKOFF))
        .build();
    let mut rate_limit_backoff = RetryBackoffBuilder::new()
        .method(BackoffMethod::Exponential)
        .base_interval(Duration::from_secs(1))
        .max_duration(Some(MAX_HTTP_BACKOFF))
        .build();

    let mut retries = 0usize;

    let inc_inflight = || {
        if let Some(c) = config.inflight_counter {
            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    };
    let dec_inflight = || {
        if let Some(c) = config.inflight_counter {
            c.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    };

    loop {
        let permit =
            acquire_concurrency_permit(config.concurrency_limit, service_name, operation_name)
                .await;

        inc_inflight();
        match add_supported_accept_encoding_header(build_request())
            .send()
            .await
        {
            Ok(response) => {
                let status = response.status();
                if let Some(reason) = retry_reason_from_status(status) {
                    if retries >= max_retries {
                        tracing::warn!(
                            service = service_name,
                            operation = operation_name,
                            status = %status,
                            retries,
                            max_retries,
                            "HTTP retries exhausted after retryable response"
                        );
                        dec_inflight();
                        return Ok(response);
                    }

                    retries += 1;
                    if let Some(counter) = config.retry_counter {
                        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    let retry_after = retry_after_duration(response.headers());
                    let backoff =
                        next_backoff(reason, &mut transient_backoff, &mut rate_limit_backoff);
                    let delay = bounded_retry_delay(retry_after, backoff, MAX_HTTP_BACKOFF);

                    tracing::warn!(
                        service = service_name,
                        operation = operation_name,
                        attempt = retries,
                        max_retries,
                        status = %status,
                        retry_after = ?retry_after,
                        delay = ?delay,
                        "Retrying HTTP request after retryable response"
                    );

                    drain_response_body(response, service_name, operation_name, retries, status)
                        .await;
                    dec_inflight();
                    drop(permit);
                    tokio::time::sleep(delay).await;
                    continue;
                }

                dec_inflight();
                return Ok(response);
            }
            Err(error) => {
                let error = redact_error_url(error);
                let Some(reason) = retry_reason_from_error(&error) else {
                    dec_inflight();
                    return Err(error);
                };

                if retries >= max_retries {
                    tracing::warn!(
                        service = service_name,
                        operation = operation_name,
                        retries,
                        max_retries,
                        error = %error,
                        "HTTP retries exhausted after transient request failure"
                    );
                    dec_inflight();
                    return Err(error);
                }

                retries += 1;
                if let Some(counter) = config.retry_counter {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                let delay = next_backoff(reason, &mut transient_backoff, &mut rate_limit_backoff);

                tracing::warn!(
                    service = service_name,
                    operation = operation_name,
                    attempt = retries,
                    max_retries,
                    delay = ?delay,
                    error = %error,
                    "Retrying HTTP request after transient request failure"
                );

                dec_inflight();
                drop(permit);
                tokio::time::sleep(delay).await;
            }
        }
    }
}

pub fn enable_supported_compression(builder: ClientBuilder) -> ClientBuilder {
    builder.gzip(true).brotli(true).zstd(true).deflate(true)
}

pub fn configure_client_builder(builder: ClientBuilder) -> ClientBuilder {
    configure_client_builder_with_timeouts(
        builder,
        DEFAULT_HTTP_CONNECT_TIMEOUT,
        DEFAULT_HTTP_REQUEST_TIMEOUT,
    )
}

/// Like [`configure_client_builder`] but lets the caller override the connect
/// and per-request timeouts. Pool and keepalive settings remain at their
/// defaults.
pub(crate) fn configure_client_builder_with_timeouts(
    builder: ClientBuilder,
    connect_timeout: Duration,
    request_timeout: Duration,
) -> ClientBuilder {
    enable_supported_compression(builder)
        .connect_timeout(connect_timeout)
        .timeout(request_timeout)
        .pool_idle_timeout(DEFAULT_HTTP_POOL_IDLE_TIMEOUT)
        .pool_max_idle_per_host(DEFAULT_HTTP_POOL_MAX_IDLE_PER_HOST)
        .tcp_keepalive(DEFAULT_HTTP_TCP_KEEPALIVE)
}

async fn acquire_concurrency_permit<'a>(
    semaphore: Option<&'a Semaphore>,
    service_name: &str,
    operation_name: &str,
) -> Option<tokio::sync::SemaphorePermit<'a>> {
    let sem = semaphore?;
    if let Ok(permit) = sem.acquire().await {
        Some(permit)
    } else {
        tracing::warn!(
            service = service_name,
            operation = operation_name,
            "Request concurrency limiter closed; proceeding without limit"
        );
        None
    }
}

async fn drain_response_body(
    mut response: Response,
    service_name: &str,
    operation_name: &str,
    attempt: usize,
    status: StatusCode,
) {
    loop {
        match response.chunk().await {
            Ok(Some(_)) => {}
            Ok(None) => return,
            Err(error) => {
                let error = redact_error_url(error);
                tracing::debug!(
                    service = service_name,
                    operation = operation_name,
                    attempt,
                    status = %status,
                    error = %error,
                    "Failed to drain retry response body before retry"
                );
                return;
            }
        }
    }
}

/// Removes the query string and fragment from the URL `error` carries, which its `Display`
/// prints. A presigned URL carries its credentials in the query string.
pub(crate) fn redact_error_url(mut error: reqwest::Error) -> reqwest::Error {
    if let Some(url) = error.url_mut() {
        url.set_query(None);
        url.set_fragment(None);
    }
    error
}

fn add_supported_accept_encoding_header(request: RequestBuilder) -> RequestBuilder {
    request.header(ACCEPT_ENCODING, SUPPORTED_ACCEPT_ENCODINGS)
}

fn next_backoff(
    reason: RetryReason,
    transient_backoff: &mut impl Backoff,
    rate_limit_backoff: &mut impl Backoff,
) -> Duration {
    match reason {
        RetryReason::RateLimit => rate_limit_backoff
            .next_backoff()
            .unwrap_or(MAX_HTTP_BACKOFF),
        RetryReason::ServerError | RetryReason::Network => {
            transient_backoff.next_backoff().unwrap_or(MAX_HTTP_BACKOFF)
        }
    }
}

fn retry_reason_from_error(error: &reqwest::Error) -> Option<RetryReason> {
    // A refused destination surfaces as a connect error, but refusing it again cannot succeed.
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = source {
        if current.is::<object_store_spawn::DestinationRefused>() {
            return None;
        }
        source = current.source();
    }
    if error.is_connect() || error.is_timeout() {
        return Some(RetryReason::Network);
    }

    error.status().and_then(retry_reason_from_status)
}

fn retry_reason_from_status(status: StatusCode) -> Option<RetryReason> {
    match status.as_u16() {
        408 | 429 => Some(RetryReason::RateLimit),
        500..=599 => Some(RetryReason::ServerError),
        _ => None,
    }
}

/// Whether `status` is a retryable failure (408/429/5xx) for the purposes of
/// adaptive rate control. Shares the classification with the retry logic so a
/// status the connector retries and a status the adaptive controller counts as
/// a failure never drift apart.
#[must_use]
pub fn status_is_retryable(status: StatusCode) -> bool {
    retry_reason_from_status(status).is_some()
}

fn retry_after_duration(headers: &HeaderMap) -> Option<Duration> {
    crate::rate_limit::retry_after_duration(headers, SystemTime::now())
}

fn bounded_retry_delay(
    retry_after: Option<Duration>,
    backoff: Duration,
    max_delay: Duration,
) -> Duration {
    retry_after
        .map_or(backoff, |retry_after| retry_after.max(backoff))
        .min(max_delay)
}

/// Marker appended to a sanitized body when it was truncated. Defined here so
/// the content budget in [`sanitize_error_body`] can reserve room for it.
pub const TRUNCATED_BODY_MARKER: &str = "…<truncated>";

/// Stream chunks from an HTTP error response, stopping as soon as we have
/// enough bytes to fill `max_bytes` after sanitization. Prevents a
/// misbehaving or malicious endpoint from forcing us to buffer an unbounded
/// body just so we can surface its first few hundred bytes in an error
/// message. The returned string is already passed through
/// [`sanitize_error_body`] and is capped at `max_bytes` bytes *including*
/// the truncation marker.
pub async fn read_bounded_error_body(response: Response, max_bytes: usize) -> String {
    // Cap the raw read at a small multiple of the sanitized cap to allow for
    // UTF-8 completion and whitespace expansion, while still bounding memory.
    // The read decodes a compressed body, so it also works on a client built with
    // `http_body_limit::decode_manually`; a read or decode failure stops it with what
    // was read so far — an error diagnostic is best-effort by design.
    let raw = http_body_limit::read_prefix(response, max_bytes.saturating_mul(2)).await;
    let text = String::from_utf8_lossy(&raw);
    sanitize_error_body(&text, max_bytes)
}

/// Trim/flatten an arbitrary error response body for safe inclusion in logs
/// and error messages. Guarantees the returned string is at most `max_bytes`
/// bytes *including* the [`TRUNCATED_BODY_MARKER`]; replaces whitespace with
/// spaces so the result stays single-line. When `max_bytes` is smaller than
/// the marker (a degenerate cap), we fill up to `max_bytes` bytes of
/// sanitized content with no marker, matching the documented upper bound.
#[must_use]
pub fn sanitize_error_body(body: &str, max_bytes: usize) -> String {
    // If the cap can accommodate the marker, reserve room for it so a truncated
    // result still fits inside `max_bytes`. If it can't, we skip the marker and
    // let the content itself fill `max_bytes` — otherwise small caps would yield
    // an empty string.
    let (content_budget, emit_marker) = if max_bytes >= TRUNCATED_BODY_MARKER.len() {
        (max_bytes - TRUNCATED_BODY_MARKER.len(), true)
    } else {
        (max_bytes, false)
    };
    let mut out = String::with_capacity(body.len().min(max_bytes));
    let mut truncated = false;
    for ch in body.chars() {
        // Replace any whitespace character (including newlines/tabs/CR) with a
        // regular space so the error string stays a single line in logs. Runs
        // of whitespace are preserved as runs of spaces rather than collapsed.
        let mapped = if ch.is_whitespace() { ' ' } else { ch };
        if out.len() + mapped.len_utf8() > content_budget {
            truncated = true;
            break;
        }
        out.push(mapped);
    }
    if truncated && emit_marker {
        out.push_str(TRUNCATED_BODY_MARKER);
    }
    debug_assert!(out.len() <= max_bytes);
    out
}

/// Captures what this crate logs, for tests checking that a request URL's query string stays
/// out of the logs.
#[cfg(test)]
pub(crate) mod test_support {
    use std::cell::RefCell;
    use std::sync::{Arc, Mutex, Once, PoisonError};

    /// The path of the fake presigned result URL the tests request.
    pub(crate) const PRESIGNED_PATH: &str = "/redaction-probe/presigned-result-chunk-0.arrow";

    /// The query string of a fake presigned object storage URL. No value is a real credential.
    pub(crate) const PRESIGNED_QUERY: &str = "X-Amz-Algorithm=AWS4-HMAC-SHA256\
        &X-Amz-Credential=FAKEACCESSKEYID%2F20260101%2Fus-west-2%2Fs3%2Faws4_request\
        &X-Amz-Date=20260101T000000Z\
        &X-Amz-Expires=900\
        &X-Amz-Security-Token=FAKE-SECURITY-TOKEN-NOT-A-SECRET\
        &X-Amz-SignedHeaders=host\
        &X-Amz-Signature=0000fake0signature0000";

    /// The fake session token in [`PRESIGNED_QUERY`].
    const FAKE_SECURITY_TOKEN: &str = "FAKE-SECURITY-TOKEN-NOT-A-SECRET";

    /// The fake signature in [`PRESIGNED_QUERY`].
    const FAKE_SIGNATURE: &str = "0000fake0signature0000";

    /// The rest of [`PRESIGNED_QUERY`] that no log line may contain.
    const OTHER_PRESIGNED_QUERY_PARTS: [&str; 3] =
        ["X-Amz-", "FAKEACCESSKEYID", "20260101T000000Z"];

    #[derive(Clone, Default)]
    struct Sink(Arc<Mutex<Vec<u8>>>);

    thread_local! {
        /// The sink of the innermost [`capture_logs`] running on this thread.
        static CAPTURE_SINK: RefCell<Option<Sink>> = const { RefCell::new(None) };
    }

    /// Writes each event to the sink of the thread that emitted it, and discards it when that
    /// thread has none.
    struct ThreadSink;

    impl std::io::Write for ThreadSink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let _ = CAPTURE_SINK.try_with(|current| {
                if let Some(sink) = current.borrow().as_ref() {
                    sink.0
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .extend_from_slice(buf);
                }
            });
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Sets this thread's sink until dropped, including by a panic, then restores the sink it
    /// replaced, so a nested capture hands the thread back to the outer one.
    struct SinkGuard(Option<Sink>);

    impl SinkGuard {
        fn set(sink: Sink) -> Self {
            Self(CAPTURE_SINK.with(|current| current.replace(Some(sink))))
        }
    }

    impl Drop for SinkGuard {
        fn drop(&mut self) {
            let previous = self.0.take();
            let _ = CAPTURE_SINK.try_with(|current| current.replace(previous));
        }
    }

    /// Runs `future` with a subscriber that records this crate's events at every level, and
    /// returns its output with the recorded lines, which it also prints.
    ///
    /// The subscriber is installed globally, once per test binary, because `tracing` caches
    /// whether a callsite is enabled process-wide: a subscriber set only on this thread misses
    /// an event whose callsite a parallel test reached first without one. Each capture records
    /// only the events of its own thread, so the test must run on a current-thread runtime.
    pub(crate) async fn capture_logs<F: Future>(future: F) -> (F::Output, Vec<String>) {
        static SUBSCRIBER: Once = Once::new();
        SUBSCRIBER.call_once(|| {
            let subscriber = tracing_subscriber::fmt()
                .with_writer(|| ThreadSink)
                .with_env_filter(tracing_subscriber::EnvFilter::new("data_components=trace"))
                .with_ansi(false)
                .without_time()
                .finish();
            tracing::subscriber::set_global_default(subscriber)
                .expect("no other global subscriber should be set in this test binary");
        });
        let sink = Sink::default();
        let guard = SinkGuard::set(sink.clone());
        let output = future.await;
        drop(guard);

        let captured = sink
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let lines: Vec<String> = String::from_utf8_lossy(&captured)
            .lines()
            .map(str::to_owned)
            .collect();
        for line in &lines {
            println!("captured log: {line}");
        }
        (output, lines)
    }

    /// The captured lines that contain `message`.
    pub(crate) fn lines_containing<'a>(lines: &'a [String], message: &str) -> Vec<&'a str> {
        lines
            .iter()
            .map(String::as_str)
            .filter(|line| line.contains(message))
            .collect()
    }

    /// Asserts that the captured text names no part of [`PRESIGNED_QUERY`].
    pub(crate) fn assert_no_presigned_query(lines: &[String]) {
        assert!(!lines.is_empty(), "nothing was captured");
        for part in [
            "X-Amz-Security-Token",
            "Signature",
            FAKE_SECURITY_TOKEN,
            FAKE_SIGNATURE,
        ]
        .into_iter()
        .chain(OTHER_PRESIGNED_QUERY_PARTS)
        {
            assert!(
                PRESIGNED_QUERY.contains(part),
                "`{part}` is not in the requested URL, so its absence proves nothing"
            );
        }

        let text = lines.join("\n");
        assert!(
            !text.contains("X-Amz-Security-Token"),
            "the captured text names `X-Amz-Security-Token`:\n{text}"
        );
        assert!(
            !text.contains("Signature"),
            "the captured text names `Signature`:\n{text}"
        );
        assert!(
            !text.contains(FAKE_SECURITY_TOKEN),
            "the captured text holds the security token:\n{text}"
        );
        assert!(
            !text.contains(FAKE_SIGNATURE),
            "the captured text holds the signature:\n{text}"
        );
        assert!(
            !text.contains(&format!("{PRESIGNED_PATH}?")),
            "the captured text names the URL's query string:\n{text}"
        );
        for part in OTHER_PRESIGNED_QUERY_PARTS {
            assert!(
                !text.contains(part),
                "the captured text names `{part}` from the URL's query string:\n{text}"
            );
        }
    }

    /// A loopback port held by a bound socket that never listens: a connection to it is
    /// refused, and no other socket can bind it while this value lives.
    pub(crate) struct RefusingPort {
        _socket: tokio::net::TcpSocket,
        pub(crate) port: u16,
    }

    impl RefusingPort {
        pub(crate) fn bind() -> Self {
            let socket = tokio::net::TcpSocket::new_v4().expect("should create a socket");
            socket
                .bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
                .expect("should bind to a port");
            let port = socket
                .local_addr()
                .expect("should have a local address")
                .port();
            Self {
                _socket: socket,
                port,
            }
        }
    }

    /// A client for requests to a [`RefusingPort`]. A refused connection fails at once; the
    /// timeouts turn any stall into a failed attempt instead of a hung test, and a connect
    /// timeout is still a retryable connection failure.
    pub(crate) fn refusing_port_client() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("client should build")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brotli::CompressorReader;
    use flate2::{
        Compression,
        write::{GzEncoder, ZlibEncoder},
    };
    use reqwest::Client;
    use serde_json::json;
    use std::{collections::VecDeque, io::Read, io::Write, sync::Arc};
    use tokio::sync::Mutex;

    #[derive(Clone)]
    struct MockHttpResponse {
        status_line: &'static str,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    impl MockHttpResponse {
        fn json(status_line: &'static str, body: &serde_json::Value) -> Self {
            Self {
                status_line,
                headers: vec![("Content-Type".to_string(), "application/json".to_string())],
                body: serde_json::to_vec(&body).expect("mock JSON should serialize"),
            }
        }
    }

    async fn start_mock_server(
        responses: Vec<MockHttpResponse>,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<Mutex<Vec<String>>>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("should bind to a port");
        let address = listener
            .local_addr()
            .expect("should have a listener address");
        let requests = Arc::new(AtomicUsize::new(0));
        let queued_responses = Arc::new(Mutex::new(VecDeque::from(responses)));
        let captured_requests = Arc::new(Mutex::new(Vec::new()));

        let requests_for_server = Arc::clone(&requests);
        let captured_requests_for_server = Arc::clone(&captured_requests);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };

                let requests = Arc::clone(&requests_for_server);
                let queued_responses = Arc::clone(&queued_responses);
                let captured_requests = Arc::clone(&captured_requests_for_server);
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;

                    let captured_request = read_http_request(&mut stream).await;
                    requests.fetch_add(1, Ordering::SeqCst);
                    captured_requests
                        .lock()
                        .await
                        .push(String::from_utf8_lossy(&captured_request).into_owned());

                    let response = queued_responses
                        .lock()
                        .await
                        .pop_front()
                        .unwrap_or_else(|| MockHttpResponse::json("200 OK", &json!({"ok": true})));

                    let mut http_response = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\n",
                        response.status_line,
                        response.body.len()
                    );
                    for (header_name, header_value) in response.headers {
                        let _ = std::fmt::Write::write_fmt(
                            &mut http_response,
                            format_args!("{header_name}: {header_value}\r\n"),
                        );
                    }
                    http_response.push_str("\r\n");
                    let _ = stream.write_all(http_response.as_bytes()).await;
                    let _ = stream.write_all(&response.body).await;
                });
            }
        });

        (format!("http://{address}"), requests, captured_requests)
    }

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
        use tokio::io::AsyncReadExt;

        let mut captured_request = Vec::with_capacity(4096);
        let mut buf = [0u8; 1024];
        let mut expected_total_len = None;

        loop {
            let bytes_read = match stream.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(bytes_read) => bytes_read,
            };

            captured_request.extend_from_slice(&buf[..bytes_read]);

            if expected_total_len.is_none() {
                expected_total_len = expected_http_request_len(&captured_request);
            }

            if let Some(expected_total_len) = expected_total_len
                && captured_request.len() >= expected_total_len
            {
                break;
            }
        }

        captured_request
    }

    fn expected_http_request_len(request: &[u8]) -> Option<usize> {
        let headers_end = request
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|position| position + 4)?;

        let content_length = String::from_utf8_lossy(&request[..headers_end])
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                if name.trim().eq_ignore_ascii_case("Content-Length") {
                    value.trim().parse::<usize>().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);

        Some(headers_end.saturating_add(content_length))
    }

    fn encode_body(encoding: &str, body: &[u8]) -> Vec<u8> {
        match encoding {
            "gzip" => {
                let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
                encoder
                    .write_all(body)
                    .expect("gzip encoder should accept the response body");
                encoder.finish().expect("gzip encoder should finish")
            }
            "deflate" => {
                let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
                encoder
                    .write_all(body)
                    .expect("deflate encoder should accept the response body");
                encoder.finish().expect("deflate encoder should finish")
            }
            "br" => {
                let mut compressed = Vec::new();
                let mut reader = CompressorReader::new(body, 4096, 5, 22);
                reader
                    .read_to_end(&mut compressed)
                    .expect("brotli encoder should finish");
                compressed
            }
            "zstd" => zstd::stream::encode_all(body, 0).expect("zstd encoder should finish"),
            other => panic!("unsupported encoding in test: {other}"),
        }
    }

    #[test]
    fn test_retry_after_duration_from_seconds() {
        let duration =
            crate::rate_limit::retry_after_duration_from_value("42", SystemTime::UNIX_EPOCH)
                .expect("seconds-based Retry-After should parse");

        assert_eq!(duration, Duration::from_secs(42));
    }

    #[test]
    fn test_retry_after_duration_from_http_date() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(50);
        let duration = crate::rate_limit::retry_after_duration_from_value(
            "Thu, 01 Jan 1970 00:01:40 GMT",
            now,
        )
        .expect("HTTP-date Retry-After should parse");

        assert_eq!(duration, Duration::from_secs(50));
    }

    #[test]
    fn test_retry_after_duration_from_millisecond_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "retry-after-ms",
            reqwest::header::HeaderValue::from_static("1250"),
        );

        assert_eq!(
            retry_after_duration(&headers),
            Some(Duration::from_millis(1250))
        );
    }

    #[test]
    fn test_bounded_retry_delay_clamps_large_retry_after() {
        let delay = bounded_retry_delay(
            Some(Duration::from_hours(1)),
            Duration::from_secs(5),
            MAX_HTTP_BACKOFF,
        );

        assert_eq!(delay, MAX_HTTP_BACKOFF);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_send_request_with_retry_retries_rate_limited_response() {
        let (base_url, requests, _) = start_mock_server(vec![
            MockHttpResponse {
                status_line: "429 Too Many Requests",
                headers: vec![("Retry-After".to_string(), "0".to_string())],
                body: serde_json::to_vec(&json!({"error_code": "RATE_LIMITED"}))
                    .expect("rate-limit JSON should serialize"),
            },
            MockHttpResponse::json("200 OK", &json!({"ok": true})),
        ])
        .await;

        let client = enable_supported_compression(Client::builder())
            .build()
            .expect("compression-enabled client should build");
        let response =
            send_request_with_retry("Databricks SQL Warehouse", "test rate limit", || {
                client.get(format!("{base_url}/api/2.0/sql/statements/"))
            })
            .await
            .expect("request should eventually succeed");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            requests.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "expected a retry after the initial rate-limited response"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn test_send_request_with_retry_retries_server_error() {
        let (base_url, requests, _) = start_mock_server(vec![
            MockHttpResponse::json("503 Service Unavailable", &json!({"error": "busy"})),
            MockHttpResponse::json("200 OK", &json!({"ok": true})),
        ])
        .await;

        let client = enable_supported_compression(Client::builder())
            .build()
            .expect("compression-enabled client should build");
        let response =
            send_request_with_retry("Databricks SQL Warehouse", "test server error", || {
                client.get(format!("{base_url}/api/2.0/sql/statements/"))
            })
            .await
            .expect("request should eventually succeed");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            requests.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "expected a retry after the initial 503 response"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_send_request_with_retry_requests_supported_encodings_and_decodes_responses() {
        for encoding in ["zstd", "br", "gzip", "deflate"] {
            let plain_body = json!({"encoding": encoding}).to_string();
            let compressed_body = encode_body(encoding, plain_body.as_bytes());
            let (base_url, requests, captured_requests) =
                start_mock_server(vec![MockHttpResponse {
                    status_line: "200 OK",
                    headers: vec![
                        ("Content-Type".to_string(), "application/json".to_string()),
                        ("Content-Encoding".to_string(), encoding.to_string()),
                    ],
                    body: compressed_body,
                }])
                .await;

            let client = enable_supported_compression(Client::builder())
                .build()
                .expect("compression-enabled client should build");
            let response = send_request_with_retry(
                "Databricks SQL Warehouse",
                "decode compressed response",
                || client.get(format!("{base_url}/api/2.0/sql/statements/")),
            )
            .await
            .expect("request should succeed");
            let body = response.text().await.expect("response body should decode");
            let request = captured_requests.lock().await.remove(0);

            assert_eq!(
                body, plain_body,
                "{encoding} response should be decompressed"
            );
            assert_eq!(
                requests.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "{encoding} response should not need a retry"
            );
            let request_lower = request.to_ascii_lowercase();
            assert!(
                request_lower.contains("accept-encoding: zstd, br, gzip, deflate"),
                "request should advertise all supported encodings: {request}"
            );
        }
    }

    #[test]
    fn sanitize_error_body_replaces_whitespace_and_truncates() {
        const MAX: usize = 512;
        let out = sanitize_error_body("line1\nline2\tfield", MAX);
        assert_eq!(out, "line1 line2 field");

        let long = "a".repeat(MAX + 64);
        let out = sanitize_error_body(&long, MAX);
        assert!(out.ends_with(TRUNCATED_BODY_MARKER), "got: {out}");
        // The total returned string (content + truncation marker) must fit
        // inside the cap, not just the content portion.
        assert!(
            out.len() <= MAX,
            "sanitized body exceeded total cap: {} bytes",
            out.len(),
        );
    }

    #[test]
    fn sanitize_error_body_small_cap_fills_content_without_marker() {
        // When the cap is too small to hold the truncation marker, the
        // function must still return up to `max_bytes` bytes of sanitized
        // content — an empty string would violate the documented upper bound.
        let small_cap = TRUNCATED_BODY_MARKER.len() - 1;
        let long = "a".repeat(small_cap * 4);
        let out = sanitize_error_body(&long, small_cap);
        assert!(!out.is_empty(), "expected some content even at tiny caps");
        assert!(
            !out.contains(TRUNCATED_BODY_MARKER),
            "marker should not appear when the cap can't hold it: {out:?}"
        );
        assert!(
            out.len() <= small_cap,
            "sanitized body exceeded tiny cap: {} bytes (cap={small_cap})",
            out.len(),
        );

        // Exactly zero cap still returns an empty string.
        let out = sanitize_error_body("anything", 0);
        assert_eq!(out, "");
    }

    /// Answers each connection with the next of `responses`, written as is, then closes it.
    /// Returns the server's base URL and the requests it read.
    async fn start_scripted_server(
        responses: Vec<&'static str>,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("should bind to a port");
        let address = listener
            .local_addr()
            .expect("should have a listener address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_for_server = Arc::clone(&requests);
        tokio::spawn(async move {
            for response in responses {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let request = read_http_request(&mut stream).await;
                requests_for_server
                    .lock()
                    .await
                    .push(String::from_utf8_lossy(&request).into_owned());
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        (format!("http://{address}"), requests)
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn presigned_query_redaction_transient_retry_logs() {
        use super::test_support::{
            PRESIGNED_PATH, PRESIGNED_QUERY, RefusingPort, assert_no_presigned_query, capture_logs,
            lines_containing, refusing_port_client,
        };

        let refusing = RefusingPort::bind();
        let url = format!(
            "http://127.0.0.1:{}{PRESIGNED_PATH}?{PRESIGNED_QUERY}",
            refusing.port
        );
        let client = refusing_port_client();
        let config = RetryConfig {
            max_retries: Some(1),
            ..RetryConfig::default()
        };

        let (result, lines) = capture_logs(async {
            let result = send_request_with_retry_and_concurrency_limit(
                "Databricks SQL Warehouse",
                "fetch statement result chunk",
                || client.get(&url),
                &config,
            )
            .await;
            if let Err(error) = &result {
                tracing::warn!(error = %error, "caller failed to fetch the result chunk");
            }
            result
        })
        .await;

        let error = result.expect_err("every attempt on a closed port should fail");
        assert!(
            error.is_connect(),
            "the failure should still be a connect error: {error}"
        );
        for message in [
            "Retrying HTTP request after transient request failure",
            "HTTP retries exhausted after transient request failure",
            "caller failed to fetch the result chunk",
        ] {
            let logged = lines_containing(&lines, message);
            assert_eq!(logged.len(), 1, "expected one `{message}` event");
            assert!(
                logged[0].contains("error sending request"),
                "the event should name the failure: {}",
                logged[0]
            );
        }
        assert_no_presigned_query(&lines);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn presigned_query_redaction_retryable_response_logs() {
        use super::test_support::{
            PRESIGNED_PATH, PRESIGNED_QUERY, assert_no_presigned_query, capture_logs,
            lines_containing,
        };

        // The first response declares more body than it sends, so draining it before the
        // retry fails.
        let (base_url, requests) = start_scripted_server(vec![
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 64\r\nConnection: close\r\n\r\npartial body",
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy",
        ])
        .await;
        let url = format!("{base_url}{PRESIGNED_PATH}?{PRESIGNED_QUERY}");
        let client = Client::builder()
            .no_proxy()
            .build()
            .expect("client should build");
        let config = RetryConfig {
            max_retries: Some(1),
            ..RetryConfig::default()
        };

        let (response, lines) = capture_logs(send_request_with_retry_and_concurrency_limit(
            "Databricks SQL Warehouse",
            "fetch statement result chunk",
            || client.get(&url),
            &config,
        ))
        .await;

        let response = response.expect("exhausted retries should return the last response");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let requests = requests.lock().await.clone();
        assert_eq!(requests.len(), 2, "expected one retry of the 503");
        let request_line = format!("GET {PRESIGNED_PATH}?{PRESIGNED_QUERY} HTTP/1.1\r\n");
        for request in &requests {
            assert!(
                request.starts_with(&request_line),
                "each attempt should request the full URL: {request}"
            );
        }
        for message in [
            "Retrying HTTP request after retryable response",
            "Failed to drain retry response body before retry",
            "HTTP retries exhausted after retryable response",
        ] {
            let logged = lines_containing(&lines, message);
            assert_eq!(logged.len(), 1, "expected one `{message}` event");
            assert!(
                logged[0].contains("503"),
                "the event should name the status: {}",
                logged[0]
            );
        }
        assert_no_presigned_query(&lines);
    }
}
