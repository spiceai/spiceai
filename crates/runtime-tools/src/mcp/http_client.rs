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

//! Streamable HTTP backend for MCP tool catalogs that bounds every response body.
//!
//! rmcp's `reqwest::Client` backend reads an `application/json` POST response,
//! and the body of a non-success response, into memory in full; its
//! `max_sse_event_size` only bounds SSE events. The MCP server picks the
//! response type, so through that backend it decides how much the client
//! buffers. [`BoundedHttpClient`] owns the POST path and stops reading a body
//! at [`MAX_TOOL_RESULT_SIZE`]. GET streams carry only SSE, so they are
//! delegated to rmcp, whose per-event limit the transport config sets to the
//! same value.
//!
//! The POST handling mirrors rmcp 3.3.0's `reqwest` backend
//! (`transport/common/reqwest/streamable_http_client.rs`); keep the two in step
//! when rmcp is upgraded.

use std::{
    borrow::Cow,
    collections::HashMap,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use futures::{Stream, StreamExt, stream::BoxStream};
use http::{
    HeaderName, HeaderValue, StatusCode,
    header::{ACCEPT, CONTENT_TYPE, WWW_AUTHENTICATE},
};
use rmcp::{
    model::{
        ClientJsonRpcMessage, ClientRequest, ErrorData, JsonRpcMessage, RequestId,
        ServerJsonRpcMessage,
    },
    transport::{
        common::http_header::{
            EVENT_STREAM_MIME_TYPE, HEADER_LAST_EVENT_ID, HEADER_MCP_PROTOCOL_VERSION,
            HEADER_SESSION_ID, JSON_MIME_TYPE,
        },
        streamable_http_client::{
            AuthRequiredError, InsufficientScopeError, SseError, StreamableHttpClient,
            StreamableHttpError, StreamableHttpPostResponse,
        },
    },
};
use snafu::Snafu;
use sse_stream::{Sse, SseStream};
use tokio_util::sync::CancellationToken;

use super::MAX_TOOL_RESULT_SIZE;

type HttpResult<T> = Result<T, StreamableHttpError<reqwest::Error>>;

/// Longest wait for a TCP and TLS connection to the MCP server. There is no total request
/// timeout here because an SSE response stays open for as long as the server streams; the MCP
/// client in `catalog.rs` bounds each request instead.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Drops the request URL from a transport error. The error text reaches API callers and the
/// model, and an MCP URL can carry a credential in its path or query.
fn without_url<T>(result: HttpResult<T>) -> HttpResult<T> {
    result.map_err(|e| match e {
        StreamableHttpError::Client(e) => StreamableHttpError::Client(e.without_url()),
        other => other,
    })
}

/// The single-line message for a response that exceeded [`MAX_TOOL_RESULT_SIZE`].
///
/// It is both the `WARN` log line and the error the failed request surfaces,
/// so it never includes any of the response itself.
pub(crate) fn response_too_large_message(server_name: &str) -> String {
    format!(
        "MCP server '{server_name}' sent a response larger than the {} MiB limit, so the request failed and the response was discarded. Make the MCP tool return a smaller result, for example by paginating it. See https://spiceai.org/docs/components/tools/mcp",
        MAX_TOOL_RESULT_SIZE / (1024 * 1024)
    )
}

#[derive(Debug, Snafu)]
enum ResponseBodyError {
    #[snafu(display("{message}"))]
    TooLarge { message: String },
    #[snafu(display("{source}"))]
    Read { source: reqwest::Error },
}

/// Streamable HTTP client whose responses are never buffered past
/// [`MAX_TOOL_RESULT_SIZE`].
#[derive(Clone)]
pub(crate) struct BoundedHttpClient {
    inner: reqwest::Client,
    /// Spicepod name of the MCP tool catalog, for the over-limit message.
    server_name: Arc<str>,
    /// Cancelled when the connection attempt that built this client is given up on. rmcp
    /// sends the first request of a handshake outside its own cancellation, so without this
    /// a handshake that timed out would keep that request, the task waiting on it, and its
    /// connection open for as long as the server stays silent.
    abandoned: CancellationToken,
}

impl BoundedHttpClient {
    pub(crate) fn new(server_name: &str, abandoned: CancellationToken) -> reqwest::Result<Self> {
        // The same settings rmcp's default client uses: no idle pooling (a
        // pooled connection whose previous body was not fully read stalls on
        // delayed ACK), and no redirects, so custom headers such as an API key
        // are never replayed to a redirect target.
        let inner = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .pool_max_idle_per_host(0)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            inner,
            server_name: server_name.into(),
            abandoned,
        })
    }

    fn too_large(&self) -> String {
        let message = response_too_large_message(&self.server_name);
        tracing::warn!("{message}");
        message
    }

    /// Reads the whole body, or returns `None` as soon as it is known to
    /// exceed [`MAX_TOOL_RESULT_SIZE`] — from `Content-Length` before reading
    /// anything, otherwise once the bytes received cross the limit.
    async fn read_body(
        &self,
        mut response: reqwest::Response,
    ) -> Result<Option<Vec<u8>>, reqwest::Error> {
        let declared = response.content_length();
        if declared.is_some_and(|len| len > MAX_TOOL_RESULT_SIZE as u64) {
            return Ok(None);
        }
        let capacity = declared.map_or(0, |len| usize::try_from(len).unwrap_or(0));
        let mut body = Vec::with_capacity(capacity);
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            if body.len() + chunk.len() > MAX_TOOL_RESULT_SIZE {
                return Ok(None);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Some(body))
    }
}

/// The SSE body of a POST, cut off once the bytes received exceed
/// [`MAX_TOOL_RESULT_SIZE`].
///
/// The limit applies to the whole stream, not to each event: a POST stream
/// carries the response to that one request (plus any progress notifications
/// before it), so its total is bounded by the size of that response.
///
/// rmcp treats an error inside a POST stream as fatal to the whole transport,
/// which would fail every call in flight and make the caller reconnect and
/// fetch the oversized response again. So when the POST was a request, the
/// stream invalidates any partial event and then sends a JSON-RPC error for
/// that request: only that call fails.
struct BoundedByteStream {
    inner: BoxStream<'static, reqwest::Result<Bytes>>,
    client: BoundedHttpClient,
    request_id: Option<RequestId>,
    received: usize,
    done: bool,
}

impl BoundedByteStream {
    fn over_limit(&mut self) -> Result<Bytes, ResponseBodyError> {
        self.done = true;
        // Drop the connection now rather than when rmcp drops the stream.
        self.inner = futures::stream::empty().boxed();
        let message = self.client.too_large();
        let Some(id) = self.request_id.take() else {
            return Err(ResponseBodyError::TooLarge { message });
        };
        let error = ServerJsonRpcMessage::error(ErrorData::internal_error(message, None), Some(id));
        let json = serde_json::to_string(&error).map_err(|e| ResponseBodyError::TooLarge {
            message: e.to_string(),
        })?;
        // Do not begin with a blank line. Bytes already forwarded may hold a
        // complete `data:` field, and a blank line would dispatch it as a
        // success for this request. `data: x` continues that field so the
        // event is not JSON; the client skips it, and the next event is the
        // size error.
        Ok(Bytes::from(format!("data: x\n\ndata: {json}\n\n")))
    }
}

impl Stream for BoundedByteStream {
    type Item = Result<Bytes, ResponseBodyError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let item = match self.inner.poll_next_unpin(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(item) => item,
        };
        Poll::Ready(match item {
            Some(Ok(chunk)) => {
                self.received += chunk.len();
                if self.received > MAX_TOOL_RESULT_SIZE {
                    Some(self.over_limit())
                } else {
                    Some(Ok(chunk))
                }
            }
            Some(Err(source)) => Some(Err(ResponseBodyError::Read {
                source: source.without_url(),
            })),
            None => None,
        })
    }
}

fn apply_custom_headers(
    mut builder: reqwest::RequestBuilder,
    custom_headers: HashMap<HeaderName, HeaderValue>,
) -> HttpResult<reqwest::RequestBuilder> {
    // rmcp reserves these and injects `MCP-Protocol-Version` itself.
    const RESERVED: [&str; 3] = ["accept", HEADER_SESSION_ID, HEADER_LAST_EVENT_ID];
    for (name, value) in custom_headers {
        if !name
            .as_str()
            .eq_ignore_ascii_case(HEADER_MCP_PROTOCOL_VERSION)
            && RESERVED
                .iter()
                .any(|reserved| name.as_str().eq_ignore_ascii_case(reserved))
        {
            return Err(StreamableHttpError::ReservedHeaderConflict(
                name.to_string(),
            ));
        }
        builder = builder.header(name, value);
    }
    Ok(builder)
}

fn extract_scope_from_header(header: &str) -> Option<String> {
    let pos = header.to_ascii_lowercase().find("scope=")?;
    let value = &header[pos + "scope=".len()..];
    if let Some(quoted) = value.strip_prefix('"') {
        return quoted.find('"').map(|end| quoted[..end].to_string());
    }
    let end = value
        .find(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .unwrap_or(value.len());
    (end > 0).then(|| value[..end].to_string())
}

fn www_authenticate(response: &reqwest::Response) -> HttpResult<Option<String>> {
    response
        .headers()
        .get(WWW_AUTHENTICATE)
        .map(|header| {
            header.to_str().map(ToString::to_string).map_err(|_| {
                StreamableHttpError::UnexpectedServerResponse(Cow::from(
                    "invalid www-authenticate header value",
                ))
            })
        })
        .transpose()
}

/// A sessionless `server/discover` rejected with a plain 4xx is how a legacy
/// server says it predates `2026-07-28`; turn it into the JSON-RPC error the
/// lifecycle layer falls back on.
fn legacy_discover_response(
    message: &ClientJsonRpcMessage,
    session_was_attached: bool,
    status: StatusCode,
    body: &str,
) -> Option<StreamableHttpPostResponse> {
    if session_was_attached
        || !status.is_client_error()
        || matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
    {
        return None;
    }
    let ClientJsonRpcMessage::Request(request) = message else {
        return None;
    };
    if !matches!(request.request, ClientRequest::DiscoverRequest(_)) {
        return None;
    }
    let error = ErrorData::invalid_request(
        format!("server/discover rejected with HTTP {status}: {body}"),
        None,
    );
    Some(StreamableHttpPostResponse::Json(
        ServerJsonRpcMessage::error(error, Some(request.id.clone())),
        None,
    ))
}

impl BoundedHttpClient {
    /// Sends one POST and reads its response, never buffering more than
    /// [`MAX_TOOL_RESULT_SIZE`] of it.
    async fn post_bounded(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> HttpResult<StreamableHttpPostResponse> {
        let mut request = self
            .inner
            .post(uri.as_ref())
            .header(ACCEPT, [EVENT_STREAM_MIME_TYPE, JSON_MIME_TYPE].join(", "));
        if let Some(auth_header) = auth_header {
            request = request.bearer_auth(auth_header);
        }
        request = apply_custom_headers(request, custom_headers)?;
        let session_was_attached = session_id.is_some();
        if let Some(session_id) = session_id {
            request = request.header(HEADER_SESSION_ID, session_id.as_ref());
        }
        let response = request
            .json(&message)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        let status = response.status();
        if status == StatusCode::UNAUTHORIZED
            && let Some(header) = www_authenticate(&response)?
        {
            return Err(StreamableHttpError::AuthRequired(AuthRequiredError::new(
                header,
            )));
        }
        if status == StatusCode::FORBIDDEN
            && let Some(header) = www_authenticate(&response)?
        {
            let scope = extract_scope_from_header(&header);
            return Err(StreamableHttpError::InsufficientScope(
                InsufficientScopeError::new(header, scope),
            ));
        }
        if matches!(status, StatusCode::ACCEPTED | StatusCode::NO_CONTENT) {
            return Ok(StreamableHttpPostResponse::Accepted);
        }
        if status == StatusCode::NOT_FOUND && session_was_attached {
            return Err(StreamableHttpError::SessionExpired);
        }
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .map(|ct| String::from_utf8_lossy(ct.as_bytes()).to_string());
        let session_id = response
            .headers()
            .get(HEADER_SESSION_ID)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);
        // Some servers answer a notification or response with an empty 200
        // instead of 202.
        if status.is_success()
            && response.content_length() == Some(0)
            && matches!(
                message,
                ClientJsonRpcMessage::Notification(_)
                    | ClientJsonRpcMessage::Response(_)
                    | ClientJsonRpcMessage::Error(_)
            )
        {
            return Ok(StreamableHttpPostResponse::Accepted);
        }
        let is_json = content_type
            .as_deref()
            .is_some_and(|ct| ct.as_bytes().starts_with(JSON_MIME_TYPE.as_bytes()));

        if !status.is_success() {
            let body = match self.read_body(response).await {
                Ok(Some(body)) => String::from_utf8_lossy(&body).into_owned(),
                Ok(None) => {
                    return Err(StreamableHttpError::UnexpectedServerResponse(Cow::Owned(
                        format!("HTTP {status}: {}", self.too_large()),
                    )));
                }
                Err(_) => "<failed to read response body>".to_string(),
            };
            // A non-success response may still carry a JSON-RPC error worth
            // surfacing as the request's error.
            if is_json {
                if let Ok(message @ JsonRpcMessage::Error(_)) =
                    serde_json::from_str::<ServerJsonRpcMessage>(&body)
                {
                    return Ok(StreamableHttpPostResponse::Json(message, session_id));
                }
                tracing::warn!(
                    "MCP server '{}' answered HTTP {status} with a JSON body that is not a JSON-RPC error",
                    self.server_name
                );
            }
            if let Some(response) =
                legacy_discover_response(&message, session_was_attached, status, &body)
            {
                return Ok(response);
            }
            return Err(StreamableHttpError::UnexpectedServerResponse(Cow::Owned(
                format!("HTTP {status}: {body}"),
            )));
        }

        match content_type.as_deref() {
            Some(ct) if ct.as_bytes().starts_with(EVENT_STREAM_MIME_TYPE.as_bytes()) => {
                let request_id = match &message {
                    ClientJsonRpcMessage::Request(request) => Some(request.id.clone()),
                    _ => None,
                };
                let bytes = BoundedByteStream {
                    // A handshake waits on this stream for its answer, so it ends with the
                    // attempt like the POST does.
                    inner: response
                        .bytes_stream()
                        .take_until(self.abandoned.clone().cancelled_owned())
                        .boxed(),
                    client: self.clone(),
                    request_id,
                    received: 0,
                    done: false,
                };
                Ok(StreamableHttpPostResponse::Sse(
                    SseStream::from_bytes_stream(bytes).boxed(),
                    session_id,
                ))
            }
            Some(_) if is_json => {
                let Some(body) = self.read_body(response).await? else {
                    return Err(StreamableHttpError::UnexpectedServerResponse(Cow::Owned(
                        self.too_large(),
                    )));
                };
                // A malformed body (e.g. a 200 to a notification without an
                // `id`) is treated as accepted rather than failing.
                match serde_json::from_slice::<ServerJsonRpcMessage>(&body) {
                    Ok(message) => Ok(StreamableHttpPostResponse::Json(message, session_id)),
                    Err(e) => {
                        tracing::warn!(
                            "MCP server '{}' sent a JSON response that is not a JSON-RPC message, so it is treated as accepted: {e}",
                            self.server_name
                        );
                        Ok(StreamableHttpPostResponse::Accepted)
                    }
                }
            }
            _ => Err(StreamableHttpError::UnexpectedContentType(content_type)),
        }
    }
}

impl StreamableHttpClient for BoundedHttpClient {
    type Error = reqwest::Error;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> HttpResult<StreamableHttpPostResponse> {
        self.post_message_with_max_sse_event_size(
            uri,
            message,
            session_id,
            auth_header,
            custom_headers,
            MAX_TOOL_RESULT_SIZE,
        )
        .await
    }

    async fn post_message_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        // The whole response is bounded by `MAX_TOOL_RESULT_SIZE`, which the
        // transport config also sets as its event limit.
        _max_sse_event_size: usize,
    ) -> HttpResult<StreamableHttpPostResponse> {
        tokio::select! {
            () = self.abandoned.cancelled() => Err(StreamableHttpError::TransportChannelClosed),
            response = self.post_bounded(uri, message, session_id, auth_header, custom_headers) => {
                response
            }
        }
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> HttpResult<()> {
        without_url(
            self.inner
                .delete_session(uri, session_id, auth_header, custom_headers)
                .await,
        )
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> HttpResult<BoxStream<'static, Result<Sse, SseError>>> {
        self.get_stream_with_max_sse_event_size(
            uri,
            session_id,
            last_event_id,
            auth_header,
            custom_headers,
            MAX_TOOL_RESULT_SIZE,
        )
        .await
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> HttpResult<BoxStream<'static, Result<Sse, SseError>>> {
        without_url(
            self.inner
                .get_stream_with_max_sse_event_size(
                    uri,
                    session_id,
                    last_event_id,
                    auth_header,
                    custom_headers,
                    max_sse_event_size.min(MAX_TOOL_RESULT_SIZE),
                )
                .await,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use axum::{body::Body, extract::State, response::Response};
    use http::Request;
    use http_body_util::BodyExt;
    use rmcp::{
        ServerHandler,
        model::{
            CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
            PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
        },
        service::RequestContext,
        transport::streamable_http_server::{
            StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
        },
    };
    use serde_json::{Value, json};
    use tools::SpiceModelTool;
    use tower::ServiceExt;

    use super::*;
    use crate::{
        catalog::SpiceToolCatalog,
        mcp::{
            MCP_CALL_TOOL_TIMEOUT, MCP_HANDSHAKE_TIMEOUT, MCPConfig, McpCallTimeout, McpToolFilter,
            catalog::McpToolCatalog,
        },
    };

    const SERVER_NAME: &str = "hostile";
    /// What the flooding tool would send if the client read it all.
    const FLOOD_SIZE: usize = 1024 * 1024 * 1024;
    const FLOOD_CHUNK: usize = 64 * 1024;
    static FLOOD_BYTES: [u8; FLOOD_CHUNK] = [b'X'; FLOOD_CHUNK];
    /// Generous room for what loopback socket buffers hold beyond what the
    /// client read; still a small fraction of `FLOOD_SIZE`.
    const MAX_FLOOD_BYTES_SENT: usize = 4 * MAX_TOOL_RESULT_SIZE;
    const CALL_TIMEOUT: Duration = Duration::from_secs(60);

    /// Lists `sized`, which returns `{"bytes": n}` bytes of text, and `flood` and `hang`,
    /// which [`route`] answers itself.
    #[derive(Clone, Copy)]
    struct SizedResultServer;

    impl ServerHandler for SizedResultServer {
        fn get_info(&self) -> ServerConfig {
            ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
        }

        fn list_tools(
            &self,
            _request: Option<PaginatedRequestParams>,
            _context: RequestContext<rmcp::RoleServer>,
        ) -> impl Future<Output = Result<ListToolsResult, ErrorData>> + Send + '_ {
            let schema = Arc::new(serde_json::Map::new());
            std::future::ready(Ok(ListToolsResult {
                tools: vec![
                    Tool::new(
                        "sized",
                        "returns `bytes` bytes of text",
                        Arc::clone(&schema),
                    ),
                    Tool::new(
                        "flood",
                        "never answered by this handler",
                        Arc::clone(&schema),
                    ),
                    Tool::new("hang", "never answered at all", schema),
                ],
                ..ListToolsResult::default()
            }))
        }

        fn call_tool(
            &self,
            request: CallToolRequestParams,
            _context: RequestContext<rmcp::RoleServer>,
        ) -> impl Future<Output = Result<CallToolResponse, ErrorData>> + Send + '_ {
            let bytes = request
                .arguments
                .as_ref()
                .and_then(|args| args.get("bytes"))
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(0);
            std::future::ready(Ok(CallToolResult::success(vec![ContentBlock::text(
                "X".repeat(bytes),
            )])
            .into()))
        }
    }

    #[derive(Clone)]
    struct Upstream {
        mcp: StreamableHttpService<SizedResultServer, LocalSessionManager>,
        flood_requests: Arc<AtomicUsize>,
        flood_bytes_sent: Arc<AtomicUsize>,
        /// Notified when a `tools/call` of `hang` arrives.
        hang_received: Arc<tokio::sync::Notify>,
        /// JSON-RPC ids of the `tools/call` requests of `hang`, in arrival order.
        hang_ids: Arc<std::sync::Mutex<Vec<Value>>>,
        /// Ids of the requests the client cancelled, in order. A legacy-era client POSTs
        /// `notifications/cancelled`; a `2026-07-28` client instead closes the request's HTTP
        /// stream, which drops the `hang` handler.
        cancelled_ids: Arc<std::sync::Mutex<Vec<Value>>>,
        /// Notified when a request is cancelled.
        cancel_received: Arc<tokio::sync::Notify>,
    }

    impl Upstream {
        fn record_cancel(&self, id: Value) {
            self.cancelled_ids
                .lock()
                .expect("cancelled ids lock")
                .push(id);
            self.cancel_received.notify_one();
        }

        fn new(mcp: StreamableHttpService<SizedResultServer, LocalSessionManager>) -> Self {
            Self {
                mcp,
                flood_requests: Arc::new(AtomicUsize::new(0)),
                flood_bytes_sent: Arc::new(AtomicUsize::new(0)),
                hang_received: Arc::new(tokio::sync::Notify::new()),
                hang_ids: Arc::new(std::sync::Mutex::new(Vec::new())),
                cancelled_ids: Arc::new(std::sync::Mutex::new(Vec::new())),
                cancel_received: Arc::new(tokio::sync::Notify::new()),
            }
        }

        fn last_hang_id(&self) -> Value {
            self.hang_ids
                .lock()
                .expect("hang ids lock")
                .last()
                .cloned()
                .expect("the server received a `hang` call")
        }

        fn cancelled_ids(&self) -> Vec<Value> {
            self.cancelled_ids
                .lock()
                .expect("cancelled ids lock")
                .clone()
        }

        /// Waits, on the real clock, until the client cancels request `id`.
        async fn wait_for_cancel_of(&self, id: &Value, what: &str) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !self.cancelled_ids().contains(id) {
                    self.cancel_received.notified().await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{what}: the client did not cancel request {id} within 10 s; it cancelled {:?}",
                    self.cancelled_ids()
                )
            });
        }
    }

    /// Records request `id` as cancelled when the handler that holds it is dropped.
    struct RecordCancelOnDrop {
        upstream: Upstream,
        id: Value,
    }

    impl Drop for RecordCancelOnDrop {
        fn drop(&mut self) {
            self.upstream.record_cancel(self.id.take());
        }
    }

    /// Forwards to the real MCP server, except a `tools/call` of `hang`, which never gets a
    /// response (each one notifies `hang_received`), and of `flood`,
    /// which gets a body of [`FLOOD_SIZE`] bytes in the shape its `mode`
    /// argument names. Chunks are generated as the client reads them, and
    /// counted in `flood_bytes_sent`; each such call counts in `flood_requests`.
    async fn route(State(upstream): State<Upstream>, request: Request<Body>) -> Response {
        let (parts, body) = request.into_parts();
        let body = body
            .collect()
            .await
            .expect("read the MCP request body")
            .to_bytes();
        let message: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        if message["method"] == "notifications/cancelled" {
            upstream.record_cancel(message["params"]["requestId"].clone());
            return Response::builder()
                .status(http::StatusCode::ACCEPTED)
                .body(Body::empty())
                .expect("valid accepted response");
        }
        if message["method"] == "tools/call" && message["params"]["name"] == "hang" {
            upstream
                .hang_ids
                .lock()
                .expect("hang ids lock")
                .push(message["id"].clone());
            upstream.hang_received.notify_one();
            // The server drops this handler when the client closes the request's connection.
            let _closed = RecordCancelOnDrop {
                upstream: upstream.clone(),
                id: message["id"].clone(),
            };
            return std::future::pending().await;
        }
        let is_flood = message["method"] == "tools/call" && message["params"]["name"] == "flood";
        if !is_flood {
            return upstream
                .mcp
                .oneshot(Request::from_parts(parts, Body::from(body)))
                .await
                .expect("the MCP service is infallible")
                .map(Body::new);
        }

        upstream.flood_requests.fetch_add(1, Ordering::SeqCst);
        let mode = message["params"]["arguments"]["mode"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let id = message["id"].to_string();
        if mode == "sse_sealed" {
            // A complete success, still unterminated, one byte under the cap.
            // The next chunk is the blank line that would dispatch it.
            let first = unterminated_sealed_event(&id);
            let sent = Arc::clone(&upstream.flood_bytes_sent);
            sent.fetch_add(first.len() + 2, Ordering::SeqCst);
            let body = futures::stream::iter([
                Ok::<_, std::io::Error>(Bytes::from(first)),
                Ok(Bytes::from_static(b"\n\n")),
            ]);
            return Response::builder()
                .header(CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(body))
                .expect("valid sealed response");
        }
        let (content_type, prefix) = if mode == "sse" {
            ("text/event-stream", "data: ")
        } else {
            ("application/json", "")
        };
        let prefix = format!(
            r#"{prefix}{{"jsonrpc":"2.0","id":{id},"result":{{"content":[{{"type":"text","text":""#
        );
        let sent = Arc::clone(&upstream.flood_bytes_sent);
        sent.fetch_add(prefix.len(), Ordering::SeqCst);
        let chunks = futures::stream::iter(0..FLOOD_SIZE / FLOOD_CHUNK).map(move |_| {
            sent.fetch_add(FLOOD_CHUNK, Ordering::SeqCst);
            Ok::<_, std::io::Error>(Bytes::from_static(&FLOOD_BYTES))
        });
        let body = futures::stream::once(async move { Ok(Bytes::from(prefix)) }).chain(chunks);
        let mut response = Response::builder().header(CONTENT_TYPE, content_type);
        if mode == "json_with_length" {
            response = response.header(http::header::CONTENT_LENGTH, FLOOD_SIZE.to_string());
        }
        response
            .body(Body::from_stream(body))
            .expect("valid flood response")
    }

    /// Serves [`route`] on a loopback port.
    async fn start_upstream(json_response: bool) -> (url::Url, Upstream) {
        let mcp = StreamableHttpService::new(
            || Ok(SizedResultServer),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .disable_allowed_hosts()
                .with_json_response(json_response),
        );
        let upstream = Upstream::new(mcp);
        let app = axum::Router::new()
            .route("/mcp", axum::routing::any(route))
            .with_state(upstream.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback port");
        let addr = listener.local_addr().expect("listener address");
        tokio::spawn(async move { axum::serve(listener, app).await });
        let url = url::Url::parse(&format!("http://{addr}/mcp")).expect("valid url");
        (url, upstream)
    }

    async fn connect(url: url::Url) -> McpToolCatalog {
        connect_with_timeout(url, McpCallTimeout::default()).await
    }

    async fn connect_with_timeout(url: url::Url, call_timeout: McpCallTimeout) -> McpToolCatalog {
        McpToolCatalog::try_new(
            MCPConfig::StreamableHttp {
                url,
                auth_token: None,
                headers: HashMap::new(),
            },
            McpToolFilter::All,
            call_timeout,
            SERVER_NAME,
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("connect to the MCP server: {e}"))
    }

    /// A request made with a read-write API key: an MCP server's tools need write access, and
    /// these tests are about the transport, not about who may call.
    fn read_write_request() -> std::sync::Arc<runtime_request_context::RequestContext> {
        use runtime_auth::{AuthPrincipalRef, AuthRequestContext};
        let context = std::sync::Arc::new(
            runtime_request_context::RequestContext::builder(
                runtime_request_context::Protocol::Http,
            )
            .build(),
        );
        let principal: AuthPrincipalRef = std::sync::Arc::new(
            spicepod::component::runtime::ApiKey::parse_str("transport-test:rw"),
        );
        context
            .set_auth_principal(principal)
            .expect("a new request has no principal yet");
        context
    }

    async fn call(catalog: &McpToolCatalog, tool: &str, args: &Value) -> Result<Value, String> {
        let tool = catalog
            .get(tool)
            .await
            .unwrap_or_else(|| panic!("tool '{tool}' is listed"));
        let args = args.to_string();
        tokio::time::timeout(CALL_TIMEOUT, read_write_request().scope(tool.call(&args)))
            .await
            .expect("the tool call finishes instead of hanging")
            .map_err(|e| e.to_string())
    }

    /// Comment padding, then `data: {complete success}` with no trailing
    /// newline, totaling one byte under [`MAX_TOOL_RESULT_SIZE`].
    fn unterminated_sealed_event(id: &str) -> String {
        let tail = format!(
            "data: {{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\"SEALED_OK\"}}],\"isError\":false}}}}"
        );
        let pad = (MAX_TOOL_RESULT_SIZE - 1)
            .checked_sub(tail.len())
            .expect("the sealed event fits under the cap");
        let mut body = String::with_capacity(MAX_TOOL_RESULT_SIZE);
        body.push(':');
        body.extend(std::iter::repeat_n('x', pad - 2));
        body.push('\n');
        body.push_str(&tail);
        assert_eq!(
            body.len(),
            MAX_TOOL_RESULT_SIZE - 1,
            "pad leaves the event one byte under the cap"
        );
        assert!(body.ends_with(&tail) && !tail.ends_with('\n'));
        body
    }

    fn text_result(bytes: usize) -> Value {
        json!([{"type": "text", "text": "X".repeat(bytes)}])
    }

    /// A normal result, and one at half the limit, arrive unchanged whether
    /// the server answers with JSON or SSE.
    #[tokio::test(flavor = "multi_thread")]
    async fn results_under_the_limit_are_returned_unchanged() {
        for json_response in [true, false] {
            let (url, _) = start_upstream(json_response).await;
            let catalog = connect(url).await;
            for bytes in [1024, MAX_TOOL_RESULT_SIZE / 2] {
                let result = call(&catalog, "sized", &json!({"bytes": bytes})).await;
                assert_eq!(
                    result.as_ref().map(|value| value == &text_result(bytes)),
                    Ok(true),
                    "a {bytes}-byte result (json_response={json_response}) must arrive unchanged"
                );
            }
        }
    }

    /// A finished success sits in the parser, one byte under the cap, and the
    /// next chunk is the blank line that would dispatch it. The call must
    /// return only the size error.
    #[tokio::test(flavor = "multi_thread")]
    async fn unterminated_success_is_not_dispatched_when_the_next_chunk_crosses_the_cap() {
        let (url, upstream) = start_upstream(true).await;
        let catalog = connect(url).await;
        let result = call(&catalog, "flood", &json!({"mode": "sse_sealed"})).await;
        let error = result.expect_err("the sealed success must not be returned");
        assert!(
            error.contains(&response_too_large_message(SERVER_NAME)),
            "the error must be the size limit, got: {error}"
        );
        assert!(
            !error.contains("SEALED_OK"),
            "the success payload must not be delivered, got: {error}"
        );
        assert_eq!(upstream.flood_requests.load(Ordering::SeqCst), 1);
    }

    /// regression test: a tool result of any size was read into memory in
    /// full and copied several times before reaching the caller.
    #[tokio::test(flavor = "multi_thread")]
    async fn oversized_result_fails_without_reading_the_whole_body() {
        for mode in ["json_chunked", "json_with_length", "sse"] {
            let (url, upstream) = start_upstream(true).await;
            let catalog = connect(url).await;

            let result = call(&catalog, "flood", &json!({"mode": mode})).await;
            let error = result.expect_err("an over-limit result must fail the call");
            assert!(
                error.contains(&response_too_large_message(SERVER_NAME)),
                "mode={mode}: the error must say the response was over the limit, got: {error}"
            );
            assert!(
                error.len() < 4096,
                "mode={mode}: the error must not carry the response, got {} bytes",
                error.len()
            );
            assert_eq!(
                upstream.flood_requests.load(Ordering::SeqCst),
                1,
                "mode={mode}: the failure must not drop the connection and make the caller retry the call"
            );
            let sent = upstream.flood_bytes_sent.load(Ordering::SeqCst);
            assert!(
                sent > 0 && sent <= MAX_FLOOD_BYTES_SENT,
                "mode={mode}: the client must stop reading near the limit; the server sent {sent} of {FLOOD_SIZE} bytes"
            );

            assert_eq!(
                call(&catalog, "sized", &json!({"bytes": 1024})).await,
                Ok(text_result(1024)),
                "mode={mode}: the catalog must keep working after an over-limit result"
            );
        }
    }

    #[test]
    fn response_too_large_message_names_the_server_the_limit_and_the_fix() {
        assert_eq!(
            response_too_large_message("github"),
            "MCP server 'github' sent a response larger than the 16 MiB limit, so the request failed and the response was discarded. Make the MCP tool return a smaller result, for example by paginating it. See https://spiceai.org/docs/components/tools/mcp"
        );
    }

    /// Waits, on the real clock, until the server has received a request the test is about to
    /// time out. Only then may the test pause the clock: a paused clock jumps to the next timer
    /// whenever the runtime is idle, including while a connection to the server is still being
    /// set up, so pausing earlier lets the 30 s connect timeout fire instead of the timeout under
    /// test.
    async fn wait_until_received(received: &tokio::sync::Notify, what: &str) {
        tokio::time::timeout(Duration::from_secs(10), received.notified())
            .await
            .unwrap_or_else(|_| panic!("the server did not receive {what} within 10 s"));
    }

    /// An MCP server that accepts the connection but never answers the handshake fails to
    /// connect after the handshake timeout, instead of holding model loading forever.
    #[tokio::test]
    async fn a_server_that_never_answers_the_handshake_fails_to_connect() {
        let received = Arc::new(tokio::sync::Notify::new());
        let app = axum::Router::new().fallback({
            let received = Arc::clone(&received);
            move || {
                received.notify_one();
                std::future::pending::<Response>()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback port");
        let addr = listener.local_addr().expect("listener address");
        tokio::spawn(async move { axum::serve(listener, app).await });
        let url = url::Url::parse(&format!("http://{addr}/mcp")).expect("valid url");

        let connect = tokio::spawn(McpToolCatalog::try_new(
            MCPConfig::StreamableHttp {
                url,
                auth_token: None,
                headers: HashMap::new(),
            },
            McpToolFilter::All,
            McpCallTimeout::default(),
            SERVER_NAME,
            None,
        ));
        wait_until_received(&received, "the handshake").await;
        tokio::time::pause();
        let Err(e) = tokio::time::timeout(3 * MCP_HANDSHAKE_TIMEOUT, connect)
            .await
            .expect("the connection attempt ends instead of hanging")
            .expect("the connection attempt does not panic")
        else {
            panic!("a server that never answers must not connect");
        };
        assert!(
            e.to_string().contains("did not complete its handshake"),
            "unexpected error: {e}"
        );
    }

    /// A `tools/call` the server never answers fails after the call timeout.
    #[tokio::test]
    async fn a_tool_call_the_server_never_answers_times_out() {
        for json_response in [true, false] {
            let (url, upstream) = start_upstream(json_response).await;
            let catalog = connect(url).await;
            let tool = catalog.get("hang").await.expect("tool 'hang' is listed");

            let call = tokio::spawn(
                read_write_request()
                    .scope(async move { tool.call("{}").await.map_err(|e| e.to_string()) }),
            );
            wait_until_received(&upstream.hang_received, "the tool call").await;
            tokio::time::pause();
            let result = tokio::time::timeout(2 * MCP_CALL_TOOL_TIMEOUT, call)
                .await
                .expect("the tool call ends instead of hanging")
                .expect("the tool call does not panic");
            tokio::time::resume();
            let Err(e) = result else {
                panic!("a call that is never answered must fail (json_response={json_response})");
            };
            assert!(
                e.contains("timeout"),
                "unexpected error (json_response={json_response}): {e}"
            );
        }
    }

    /// Short `mcp_call_timeout` for the cancellation tests, which run on the real clock.
    const SHORT_CALL_TIMEOUT: McpCallTimeout = McpCallTimeout(Duration::from_secs(1));

    /// Calls `hang` through the gateway path (`McpProxy::call_tool_once`, one round), as a
    /// caller that may call read-write tools.
    async fn call_hang_once(tool: &dyn SpiceModelTool) -> Result<CallToolResponse, String> {
        read_write_request()
            .scope(async move {
                let proxy = tool
                    .authorized_mcp_proxy()
                    .await
                    .map_err(|e| e.to_string())?
                    .expect("an MCP tool is an MCP proxy");
                proxy
                    .call_tool_once(CallToolRequestParams::new("hang"))
                    .await
                    .map_err(|e| e.to_string())
            })
            .await
    }

    /// regression test: a `tools/call` that timed out failed in Spice but kept running on the
    /// MCP server, because Spice did not cancel it. Covers the model path (`call`, which drives
    /// MRTR rounds) and the `/v1/mcp` gateway path (`call_tool_once`).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_timed_out_tool_call_is_cancelled_on_the_server() {
        for json_response in [true, false] {
            let (url, upstream) = start_upstream(json_response).await;
            let catalog = connect_with_timeout(url, SHORT_CALL_TIMEOUT).await;
            let tool = catalog.get("hang").await.expect("tool 'hang' is listed");

            let error =
                tokio::time::timeout(CALL_TIMEOUT, read_write_request().scope(tool.call("{}")))
                    .await
                    .expect("the configured timeout ends the call")
                    .expect_err("a call that is never answered must fail")
                    .to_string();
            assert!(
                error.contains("timeout"),
                "model path (json_response={json_response}): unexpected error: {error}"
            );
            upstream
                .wait_for_cancel_of(
                    &upstream.last_hang_id(),
                    &format!("model path (json_response={json_response})"),
                )
                .await;

            let error = tokio::time::timeout(CALL_TIMEOUT, call_hang_once(tool.as_ref()))
                .await
                .expect("the configured timeout ends the call")
                .expect_err("a call that is never answered must fail");
            assert!(
                error.contains("timeout"),
                "gateway path (json_response={json_response}): unexpected error: {error}"
            );
            upstream
                .wait_for_cancel_of(
                    &upstream.last_hang_id(),
                    &format!("gateway path (json_response={json_response})"),
                )
                .await;
        }
    }

    /// regression test: when the caller of a proxied tool went away (its future was dropped),
    /// the MCP server kept running the tool. The call here would only time out after the
    /// default 10 minutes, so the cancel can only come from the drop.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_tool_call_is_cancelled_on_the_server() {
        for gateway in [false, true] {
            let (url, upstream) = start_upstream(true).await;
            let catalog = connect(url).await;
            let tool = catalog.get("hang").await.expect("tool 'hang' is listed");

            let call = tokio::spawn(async move {
                if gateway {
                    call_hang_once(tool.as_ref()).await.map(|_| ())
                } else {
                    read_write_request()
                        .scope(tool.call("{}"))
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                }
            });
            wait_until_received(&upstream.hang_received, "the tool call").await;
            call.abort();
            assert!(
                call.await.is_err_and(|e| e.is_cancelled()),
                "the call must still be running when it is dropped"
            );
            upstream
                .wait_for_cancel_of(&upstream.last_hang_id(), &format!("gateway={gateway}"))
                .await;
        }
    }

    /// A transport error does not show the MCP server URL, which can carry a credential.
    #[tokio::test(flavor = "multi_thread")]
    async fn transport_errors_do_not_show_the_server_url() {
        const SECRET: &str = "url-secret-7f3a";
        let mcp = StreamableHttpService::new(
            || Ok(SizedResultServer),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default()
                .disable_allowed_hosts()
                .with_json_response(true),
        );
        let upstream = Upstream::new(mcp);
        let app = axum::Router::new()
            .route("/s/{token}/mcp", axum::routing::any(route))
            .with_state(upstream);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback port");
        let addr = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let url = url::Url::parse(&format!("http://{addr}/s/{SECRET}/mcp")).expect("valid url");
        let catalog = connect(url).await;

        server.abort();
        let _ = server.await;
        let e = call(&catalog, "sized", &json!({"bytes": 1}))
            .await
            .expect_err("the server is gone, so the call fails");
        assert!(!e.contains(SECRET), "the error shows the server URL: {e}");
    }
}
