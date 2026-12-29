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

//! Spice-side adjustments around rmcp's Streamable HTTP service on `/v1/mcp`.
//!
//! rmcp implements the transport. This module adds the checks that rmcp has
//! no setting for, and maps a few rmcp responses to the status codes and
//! bodies that the MCP specification and the MCP SDKs expect.

use std::{
    borrow::Cow, cell::RefCell, collections::HashMap, convert::Infallible, fmt::Display, sync::Arc,
};

use bytes::Bytes;
use futures::Stream;
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use http_body::Frame;
use http_body_util::{BodyExt, BodyStream, Full, StreamBody, combinators::BoxBody};
use parking_lot::Mutex;
use rmcp::{
    model::{ClientJsonRpcMessage, ErrorCode, ProtocolVersion, ServerJsonRpcMessage},
    transport::{
        common::http_header::{HEADER_MCP_PROTOCOL_VERSION, HEADER_SESSION_ID},
        streamable_http_server::{
            SessionManager, StreamableHttpService,
            session::{
                EventStore, ServerSseMessage, SessionId,
                local::{LocalSessionManager, LocalSessionManagerError, SessionError},
            },
        },
    },
};
use runtime_auth::AuthRequestContext;
use runtime_request_context::RequestContext;
use runtime_tools::mcp::server::RuntimeServer;
use serde::Deserialize;
use spicepod::component::runtime::{CorsConfig, McpOrigins};

pub(crate) type McpResponse = Response<BoxBody<Bytes, Infallible>>;

/// Same text rmcp uses, so clients see one message for a rejected `Origin`.
const ORIGIN_FORBIDDEN: &str = "Forbidden: Origin header is not allowed";

/// How the port of an allow-list entry is compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PortMatch {
    /// Any port matches. Used only for the localhost defaults.
    Any,
    /// The effective ports must be equal.
    Exact,
}

/// An RFC 6454 origin, parsed the way rmcp parses one.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WebOrigin {
    /// `Origin: null`, sent by opaque browser contexts.
    Null,
    Tuple(OriginTuple),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OriginTuple {
    scheme: String,
    host: String,
    /// The explicit port, else the default port of a known scheme.
    port: Option<u16>,
    /// rmcp's `:*` suffix: any port matches this entry.
    any_port: bool,
}

impl WebOrigin {
    fn parse(value: &str) -> Option<Self> {
        let value = value.trim();
        if value.eq_ignore_ascii_case("null") {
            return Some(Self::Null);
        }
        // `:*` is rmcp's any-port suffix, not a valid URI port.
        let (value, any_port) = match value.strip_suffix(":*") {
            Some(base) => (base, true),
            None => (value, false),
        };
        let uri = http::Uri::try_from(value).ok()?;
        let scheme = uri.scheme_str()?.to_ascii_lowercase();
        let authority = uri.authority()?;
        // `http://localhost:5173:*` is invalid, same as in rmcp.
        if any_port && authority.port_u16().is_some() {
            return None;
        }
        let port = authority.port_u16().or(match scheme.as_str() {
            "http" | "ws" => Some(80),
            "https" | "wss" => Some(443),
            _ => None,
        });
        Some(Self::Tuple(OriginTuple {
            host: authority
                .host()
                .trim_matches(['[', ']'])
                .to_ascii_lowercase(),
            scheme,
            port,
            any_port,
        }))
    }

    /// Whether `origin` matches this allow-list entry.
    fn matches(&self, origin: &Self, ports: PortMatch) -> bool {
        match (self, origin) {
            (Self::Null, Self::Null) => true,
            (Self::Tuple(allowed), Self::Tuple(origin)) => {
                allowed.scheme == origin.scheme
                    && allowed.host == origin.host
                    && (ports == PortMatch::Any || allowed.any_port || allowed.port == origin.port)
            }
            _ => false,
        }
    }
}

/// The `Origin` values `/v1/mcp` accepts.
///
/// The localhost defaults use rmcp's `:*` any-port suffix. An explicit
/// `https://app.example.com` must not accept `https://app.example.com:8443`,
/// so Spice checks explicit entries itself. A user-configured `:*` entry is
/// honored as any-port; a portless user entry is left as written and keeps
/// exact-port matching. The same policy decides the CORS headers on `/v1/mcp`.
#[derive(Debug, Clone)]
pub(crate) struct McpOriginPolicy {
    allowed: Arc<[WebOrigin]>,
    ports: PortMatch,
}

impl McpOriginPolicy {
    pub(crate) fn new(cors: &CorsConfig) -> Self {
        let origins = cors.mcp_origins();
        let ports = match origins {
            McpOrigins::LocalhostDefaults => PortMatch::Any,
            McpOrigins::Explicit(_) => PortMatch::Exact,
        };
        let allowed = origins
            .entries()
            .iter()
            .map(String::as_str)
            .filter_map(WebOrigin::parse)
            .collect();
        Self { allowed, ports }
    }

    /// `None` when `origin` is not a valid origin; rmcp answers those with 400.
    fn check(&self, origin: &HeaderValue) -> Option<bool> {
        let origin = WebOrigin::parse(origin.to_str().ok()?)?;
        Some(
            self.allowed
                .iter()
                .any(|allowed| allowed.matches(&origin, self.ports)),
        )
    }

    pub(crate) fn allows(&self, origin: &HeaderValue) -> bool {
        self.check(origin).unwrap_or(false)
    }
}

/// Whether an SSE stream may carry the empty-`data` priming events of
/// SEP-1699. They were added in `2025-11-25`; older SDKs try to parse the
/// empty `data` as JSON and log an error for each stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SsePriming {
    Supported,
    Unsupported,
}

impl SsePriming {
    /// `None` means no `MCP-Protocol-Version`, which the specification
    /// defines as `2025-03-26`.
    fn for_version(version: Option<&str>) -> Self {
        // Revisions are `YYYY-MM-DD` dates, so string order is release order.
        match version {
            Some(version) if version >= ProtocolVersion::V_2025_11_25.as_str() => Self::Supported,
            _ => Self::Unsupported,
        }
    }
}

/// The parts of a legacy `initialize` request body needed after rmcp answers.
#[derive(Deserialize)]
struct InitializeRequest {
    params: InitializeParams,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InitializeParams {
    protocol_version: String,
}

/// The `method` of a JSON-RPC message body.
#[derive(Deserialize)]
struct MessageMethod {
    method: String,
}

/// Whether `body` is an `initialize` request, which opens a legacy session
/// when it has no `Mcp-Session-Id`.
fn is_initialize(body: &[u8]) -> bool {
    serde_json::from_slice::<MessageMethod>(body)
        .is_ok_and(|message| message.method == "initialize")
}

/// Request facts read before the request moves into rmcp.
struct RequestFacts {
    method: Method,
    session_id: Option<String>,
    protocol_version: Option<String>,
    json_content_type: bool,
}

impl RequestFacts {
    fn new(method: &Method, headers: &HeaderMap) -> Self {
        let header_str = |name: &str| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string)
        };
        Self {
            method: method.clone(),
            session_id: header_str(HEADER_SESSION_ID),
            protocol_version: header_str(HEADER_MCP_PROTOCOL_VERSION),
            // Same test as rmcp's `Content-Type` check.
            json_content_type: headers
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.starts_with("application/json")),
        }
    }
}

/// The `Mcp-Session-Id` a request for another principal's session is sent to
/// rmcp with. rmcp issues random (v4) UUIDs, so no session has the nil UUID,
/// and rmcp answers the request exactly as it answers one for an unknown
/// session.
const UNKNOWN_SESSION_ID: &str = "00000000-0000-0000-0000-000000000000";

/// Most legacy sessions open at once, over all principals.
///
/// A session holds a worker task, its channels and a server instance until it
/// is deleted or has been idle for five minutes, about 130 KiB each.
const MAX_SESSIONS: usize = 1024;

/// Most legacy sessions one principal may have open at once. Requests without
/// credentials share one allowance.
const MAX_SESSIONS_PER_PRINCIPAL: usize = 128;

/// How many legacy sessions may be open at once.
#[derive(Debug, Clone, Copy)]
struct SessionLimits {
    total: usize,
    per_principal: usize,
}

impl Default for SessionLimits {
    fn default() -> Self {
        Self {
            total: MAX_SESSIONS,
            per_principal: MAX_SESSIONS_PER_PRINCIPAL,
        }
    }
}

/// The limit a refused `initialize` reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionLimit {
    Principal(usize),
    Total(usize),
}

impl SessionLimit {
    fn message(self) -> String {
        match self {
            Self::Principal(limit) => format!(
                "Too Many Requests: the credentials on this request already have {limit} open MCP sessions, the most allowed. End sessions that are no longer used with `DELETE /v1/mcp` (an idle session ends after 5 minutes), or use MCP protocol version 2026-07-28, which needs no session."
            ),
            Self::Total(limit) => format!(
                "Too Many Requests: Spice already has {limit} open MCP sessions, the most allowed. Retry once other sessions end (an idle session ends after 5 minutes), or use MCP protocol version 2026-07-28, which needs no session."
            ),
        }
    }
}

/// The principal a session belongs to: its `stable_id`, `None` for an
/// anonymous one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Owner(Option<String>);

/// The open legacy sessions, and the principal each is bound to.
#[derive(Debug, Default)]
struct SessionTable {
    owners: HashMap<SessionId, Owner>,
    /// Sessions bound to or admitted for each principal.
    counts: HashMap<Owner, usize>,
    /// The sum of `counts`.
    total: usize,
}

impl SessionTable {
    fn admit(&mut self, owner: &Owner, limits: SessionLimits) -> Result<(), SessionLimit> {
        let count = self.counts.get(owner).copied().unwrap_or_default();
        if count >= limits.per_principal {
            return Err(SessionLimit::Principal(limits.per_principal));
        }
        if self.total >= limits.total {
            return Err(SessionLimit::Total(limits.total));
        }
        self.count(owner);
        Ok(())
    }

    /// Counts a session for `owner` without checking the limits.
    fn count(&mut self, owner: &Owner) {
        *self.counts.entry(owner.clone()).or_default() += 1;
        self.total += 1;
    }

    fn release(&mut self, owner: &Owner) {
        if let Some(count) = self.counts.get_mut(owner) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.counts.remove(owner);
            }
            self.total = self.total.saturating_sub(1);
        }
    }

    fn unbind(&mut self, id: &SessionId) {
        if let Some(owner) = self.owners.remove(id) {
            self.release(&owner);
        }
    }
}

/// A place for one new session, taken before rmcp creates it. Dropped without
/// [`Admission::commit`], it is given back.
struct Admission {
    sessions: Arc<McpSessions>,
    owner: Owner,
    committed: bool,
}

impl Admission {
    /// Hands the place to the session it was taken for, and returns the
    /// session's owner.
    fn commit(mut self) -> Owner {
        self.committed = true;
        std::mem::take(&mut self.owner)
    }
}

/// What [`McpSessions::create_session`] needs to know about the request that
/// makes rmcp create a session.
struct NewSession {
    sessions: Arc<McpSessions>,
    owner: Owner,
    /// The place [`McpTransport`] took for an `initialize` it recognized.
    admission: Option<Admission>,
}

tokio::task_local! {
    /// Set by [`McpTransport`] around each sessionless POST it hands to rmcp,
    /// which calls [`SessionManager::create_session`] on the same task.
    static NEW_SESSION: RefCell<Option<NewSession>>;
}

/// The error rmcp answers with 500 when no session may be created.
fn session_refused(reason: &str) -> LocalSessionManagerError {
    LocalSessionManagerError::SessionError(SessionError::Io(std::io::Error::other(
        reason.to_string(),
    )))
}

impl Drop for Admission {
    fn drop(&mut self) {
        if !self.committed {
            self.sessions.table.lock().release(&self.owner);
        }
    }
}

/// rmcp's in-memory legacy sessions, each bound to the principal that created
/// it.
///
/// rmcp calls [`SessionManager::close_session`] for a `DELETE` and whenever a
/// session's worker exits, idle expiry included, so a binding lasts exactly as
/// long as its session. There is no `restore_session`: a restored session
/// would have no owner.
///
/// rmcp keeps every session it creates until it is deleted or idle for five
/// minutes, so [`McpTransport`] takes a place for each `initialize` with
/// [`McpSessions::admit`] before rmcp creates the session, and refuses it once
/// the principal or the runtime is at its limit.
///
/// The place is bound to the session inside [`SessionManager::create_session`],
/// not after rmcp answers: rmcp serves each session on a task of its own that
/// outlives the HTTP request, so a client that closes its connection while
/// rmcp is answering `initialize` would otherwise leave an open session that
/// no limit counts.
#[derive(Debug, Default)]
pub(crate) struct McpSessions {
    inner: LocalSessionManager,
    table: Mutex<SessionTable>,
    limits: SessionLimits,
}

impl McpSessions {
    /// Takes a place for a session `owner` is about to create.
    fn admit(sessions: &Arc<Self>, owner: Owner) -> Result<Admission, SessionLimit> {
        sessions.table.lock().admit(&owner, sessions.limits)?;
        Ok(Admission {
            sessions: Arc::clone(sessions),
            owner,
            committed: false,
        })
    }

    /// Binds session `id` to the principal `admission` took a place for.
    fn bind(&self, id: &SessionId, admission: Admission) {
        let owner = admission.commit();
        let mut table = self.table.lock();
        if let Some(previous) = table.owners.insert(Arc::clone(id), owner) {
            // rmcp issues random ids, so this does not happen; keep the
            // counts right if it does.
            table.release(&previous);
        }
    }

    /// Whether `caller` may use session `id`.
    async fn may_use(&self, id: &SessionId, caller: Option<&str>) -> bool {
        let bound = self
            .table
            .lock()
            .owners
            .get(id)
            .map(|owner| owner.0.as_deref() == caller);
        match bound {
            Some(is_owner) => is_owner,
            // Only an unknown session may have no owner.
            None => matches!(self.inner.has_session(id).await, Ok(false)),
        }
    }
}

impl SessionManager for McpSessions {
    type Error = LocalSessionManagerError;
    type Transport = <LocalSessionManager as SessionManager>::Transport;

    async fn create_session(&self) -> Result<(SessionId, Self::Transport), Self::Error> {
        let new_session = NEW_SESSION
            .try_with(|slot| slot.borrow_mut().take())
            .ok()
            .flatten()
            .filter(|new_session| std::ptr::eq(Arc::as_ptr(&new_session.sessions), self));
        let Some(NewSession {
            sessions,
            owner,
            admission,
        }) = new_session
        else {
            // Every session must be counted against a principal, so one
            // requested outside `McpTransport` is not created.
            tracing::debug!(target: "runtime::http::mcp_transport", "Refused an MCP session requested without a principal");
            return Err(session_refused(
                "an MCP session can only be opened by a request on `/v1/mcp`",
            ));
        };
        let admission = match admission {
            Some(admission) => admission,
            // rmcp read the body as `initialize` where `McpTransport` did not;
            // the limits apply all the same.
            None => McpSessions::admit(&sessions, owner).map_err(|limit| {
                tracing::debug!(target: "runtime::http::mcp_transport", ?limit, "Refused a new MCP session at the session limit");
                session_refused(&limit.message())
            })?,
        };
        // Dropped at this await, `admission` gives its place back, and rmcp
        // has neither stored the session nor spawned its worker.
        let (id, transport) = self.inner.create_session().await?;
        // Nothing is awaited between rmcp storing the session and binding it,
        // so a request dropped from here on still leaves the session counted;
        // rmcp's worker for it calls `close_session` when it ends.
        self.bind(&id, admission);
        Ok((id, transport))
    }

    async fn initialize_session(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<ServerJsonRpcMessage, Self::Error> {
        self.inner.initialize_session(id, message).await
    }

    async fn has_session(&self, id: &SessionId) -> Result<bool, Self::Error> {
        self.inner.has_session(id).await
    }

    async fn close_session(&self, id: &SessionId) -> Result<(), Self::Error> {
        let closed = self.inner.close_session(id).await;
        self.table.lock().unbind(id);
        closed
    }

    async fn create_stream(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.inner.create_stream(id, message).await
    }

    async fn accept_message(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<(), Self::Error> {
        self.inner.accept_message(id, message).await
    }

    async fn create_standalone_stream(
        &self,
        id: &SessionId,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.inner.create_standalone_stream(id).await
    }

    async fn resume(
        &self,
        id: &SessionId,
        last_event_id: String,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.inner.resume(id, last_event_id).await
    }

    fn event_store(&self) -> Option<Arc<dyn EventStore>> {
        self.inner.event_store()
    }
}

/// The `stable_id` of the request's authenticated principal.
fn caller_id<B>(request: &Request<B>) -> Option<String> {
    request
        .extensions()
        .get::<Arc<RequestContext>>()?
        .auth_principal()?
        .stable_id()
        .map(Cow::into_owned)
}

/// Wraps rmcp's [`StreamableHttpService`] for `/v1/mcp`.
#[derive(Clone)]
pub(crate) struct McpTransport {
    sessions: Arc<McpSessions>,
    origins: McpOriginPolicy,
}

impl McpTransport {
    pub(crate) fn new(sessions: Arc<McpSessions>, origins: McpOriginPolicy) -> Self {
        Self { sessions, origins }
    }

    pub(crate) async fn handle<B>(
        &self,
        service: &StreamableHttpService<RuntimeServer, McpSessions>,
        mut request: Request<B>,
    ) -> McpResponse
    where
        B: http_body::Body + Send + 'static,
        B::Data: Send + 'static,
        B::Error: Display,
    {
        if let Some(origin) = request.headers().get(header::ORIGIN)
            && self.origins.check(origin) == Some(false)
        {
            tracing::debug!(target: "runtime::http::mcp_transport", ?origin, "Rejected an MCP request with a disallowed Origin");
            return text_response(StatusCode::FORBIDDEN, ORIGIN_FORBIDDEN);
        }

        let mut facts = RequestFacts::new(request.method(), request.headers());
        let caller = caller_id(&request);
        if let Some(id) = facts.session_id.as_deref()
            && !self.sessions.may_use(&id.into(), caller.as_deref()).await
        {
            // Another principal's session is answered as an unknown one.
            request.headers_mut().insert(
                HEADER_SESSION_ID,
                HeaderValue::from_static(UNKNOWN_SESSION_ID),
            );
            facts.session_id = Some(UNKNOWN_SESSION_ID.to_string());
        }
        match facts.method {
            Method::POST => self.handle_post(service, request, &facts, caller).await,
            Method::DELETE => self.handle_delete(service, request, &facts).await,
            Method::GET => {
                let response = service.handle(request).await;
                if facts.session_id.is_some() {
                    filter_priming(
                        response,
                        SsePriming::for_version(facts.protocol_version.as_deref()),
                    )
                } else {
                    response
                }
            }
            _ => service.handle(request).await,
        }
    }

    async fn handle_post<B>(
        &self,
        service: &StreamableHttpService<RuntimeServer, McpSessions>,
        request: Request<B>,
        facts: &RequestFacts,
        caller: Option<String>,
    ) -> McpResponse
    where
        B: http_body::Body + Send + 'static,
        B::Data: Send + 'static,
        B::Error: Display,
    {
        // Keep the bytes: the 415 mapping and the `initialize` version read them.
        let (parts, body) = request.into_parts();
        let body = match body.collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(e) => {
                return text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("Failed to read request body: {e}"),
                );
            }
        };
        let owner = Owner(caller);
        // Take the new session's place before rmcp creates it.
        let admission = if facts.session_id.is_none() && is_initialize(&body) {
            match McpSessions::admit(&self.sessions, owner.clone()) {
                Ok(admission) => Some(admission),
                Err(limit) => {
                    tracing::debug!(target: "runtime::http::mcp_transport", ?limit, "Refused a new MCP session at the session limit");
                    return text_response(StatusCode::TOO_MANY_REQUESTS, &limit.message());
                }
            }
        } else {
            None
        };
        // rmcp creates a session only for a request without `Mcp-Session-Id`;
        // `create_session` takes the place from here and binds it. A place
        // left unused, because rmcp opened no session or the request was
        // dropped first, is given back when the scope ends.
        let new_session = facts.session_id.is_none().then(|| NewSession {
            sessions: Arc::clone(&self.sessions),
            owner,
            admission,
        });
        let response = NEW_SESSION
            .scope(
                RefCell::new(new_session),
                service.handle(Request::from_parts(parts, Full::new(body.clone()))),
            )
            .await;

        match response.status() {
            // rmcp: a legacy request other than `initialize` without
            // `Mcp-Session-Id`. The specification requires 400.
            StatusCode::UNPROCESSABLE_ENTITY => text_response(
                StatusCode::BAD_REQUEST,
                "Bad Request: Session ID is required. Send `initialize` first to create a session.",
            ),
            // rmcp: a JSON body that is not one JSON-RPC message. A wrong
            // `Content-Type` keeps its 415.
            StatusCode::UNSUPPORTED_MEDIA_TYPE if facts.json_content_type => {
                invalid_message_response(&body)
            }
            _ => {
                let priming = if facts.session_id.is_some() {
                    SsePriming::for_version(facts.protocol_version.as_deref())
                } else if response.headers().contains_key(HEADER_SESSION_ID) {
                    // A new legacy session: the version is in `initialize`.
                    let version = serde_json::from_slice::<InitializeRequest>(&body)
                        .ok()
                        .map(|init| init.params.protocol_version);
                    SsePriming::for_version(version.as_deref())
                } else {
                    // Sessionless streams have no priming event.
                    SsePriming::Supported
                };
                filter_priming(response, priming)
            }
        }
    }

    async fn handle_delete<B>(
        &self,
        service: &StreamableHttpService<RuntimeServer, McpSessions>,
        request: Request<B>,
        facts: &RequestFacts,
    ) -> McpResponse
    where
        B: http_body::Body + Send + 'static,
        B::Data: Send + 'static,
        B::Error: Display,
    {
        let known = match facts.session_id.as_deref() {
            Some(id) => matches!(self.sessions.has_session(&id.into()).await, Ok(true)),
            None => false,
        };
        let response = service.handle(request).await;
        // rmcp answers 202 whether or not the session existed. SDKs accept
        // only 200 or 204, and the specification requires 404 for an unknown
        // session.
        if response.status() != StatusCode::ACCEPTED {
            return response;
        }
        if known {
            let (mut parts, body) = response.into_parts();
            parts.status = StatusCode::NO_CONTENT;
            Response::from_parts(parts, body)
        } else {
            text_response(StatusCode::NOT_FOUND, "Not Found: Session not found")
        }
    }
}

fn text_response(status: StatusCode, message: &str) -> McpResponse {
    let mut response = Response::new(Full::from(message.to_string()).boxed());
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

/// JSON-RPC error with a `null` id for a body that rmcp could not read as
/// one JSON-RPC message: `-32700` for invalid JSON, `-32600` for valid JSON
/// such as a batch.
fn invalid_message_response(body: &[u8]) -> McpResponse {
    let (code, message) = match serde_json::from_slice::<serde::de::IgnoredAny>(body) {
        Err(e) => (ErrorCode::PARSE_ERROR, format!("Parse error: {e}")),
        Ok(_) if body.trim_ascii_start().starts_with(b"[") => (
            ErrorCode::INVALID_REQUEST,
            "Invalid Request: JSON-RPC batches are not supported".to_string(),
        ),
        Ok(_) => (
            ErrorCode::INVALID_REQUEST,
            "Invalid Request: the body is not a JSON-RPC request, notification or response"
                .to_string(),
        ),
    };
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": null,
        "error": { "code": code.0, "message": message },
    });
    let mut response = Response::new(Full::from(body.to_string()).boxed());
    *response.status_mut() = StatusCode::BAD_REQUEST;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

/// Removes SSE priming events for clients that predate them.
fn filter_priming(response: McpResponse, priming: SsePriming) -> McpResponse {
    let is_sse = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"));
    if priming == SsePriming::Supported || !is_sse {
        return response;
    }
    let (parts, body) = response.into_parts();
    // Both `BodyStream` and `StreamBody` are a `Body` and a `Stream`, so
    // name the trait for each call.
    let frames = futures::StreamExt::filter(BodyStream::new(body), |frame| {
        futures::future::ready(!is_priming_event(frame))
    });
    Response::from_parts(parts, BodyExt::boxed(StreamBody::new(frames)))
}

/// rmcp writes each SSE event as one body frame, and a priming event is the
/// only event it writes with an empty `data` field.
fn is_priming_event(frame: &Result<Frame<Bytes>, Infallible>) -> bool {
    match frame {
        Ok(frame) => frame
            .data_ref()
            .is_some_and(|data| data.starts_with(b"data: \n") || data.starts_with(b"data:\n")),
        Err(never) => match *never {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::transport::streamable_http_server::tower::StreamableHttpServerConfig;
    use runtime_auth::AuthPrincipal;
    use runtime_request_context::Protocol;
    use spicepod::component::runtime::{ApiKey, CorsConfig};
    use std::time::Duration;

    fn allows(policy: &McpOriginPolicy, origin: &str) -> bool {
        policy.allows(&HeaderValue::from_str(origin).expect("valid Origin header"))
    }

    #[test]
    fn default_policy_allows_localhost_on_a_non_default_port() {
        let policy = McpOriginPolicy::new(&CorsConfig::default());
        assert!(
            allows(&policy, "http://localhost:5173"),
            "default MCP origins must still allow a Vite-style localhost port"
        );
        assert!(allows(&policy, "http://127.0.0.1:5173"));
        assert!(allows(&policy, "http://[::1]:5173"));
        assert!(allows(&policy, "https://localhost:5173"));
        assert!(
            !allows(&policy, "https://evil.example"),
            "default MCP origins must still reject a non-localhost Origin"
        );
    }

    #[test]
    fn explicit_portless_origin_keeps_exact_port_semantics() {
        let cors = CorsConfig {
            enabled: true,
            allowed_origins: vec!["https://app.example.com".to_string()],
        };
        let policy = McpOriginPolicy::new(&cors);
        assert!(allows(&policy, "https://app.example.com"));
        assert!(allows(&policy, "https://app.example.com:443"));
        assert!(
            !allows(&policy, "https://app.example.com:8443"),
            "a portless user origin must not be rewritten to any-port"
        );
    }

    #[test]
    fn explicit_any_port_suffix_is_honored() {
        let cors = CorsConfig {
            enabled: true,
            allowed_origins: vec!["http://localhost:*".to_string()],
        };
        let policy = McpOriginPolicy::new(&cors);
        assert!(allows(&policy, "http://localhost:5173"));
        assert!(!allows(&policy, "http://127.0.0.1:5173"));
    }

    const OWNER_KEY: &str = "session-owner-key:rw";
    const VERSION: &str = "2025-06-18";

    fn tools_list() -> serde_json::Value {
        serde_json::json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" })
    }

    /// The transport over rmcp's service, with direct access to the session owners.
    struct Harness {
        sessions: Arc<McpSessions>,
        service: StreamableHttpService<RuntimeServer, McpSessions>,
        transport: McpTransport,
    }

    impl Harness {
        fn new(inner: LocalSessionManager) -> Self {
            Self::with_limits(inner, SessionLimits::default())
        }

        fn with_limits(inner: LocalSessionManager, limits: SessionLimits) -> Self {
            let sessions = Arc::new(McpSessions {
                inner,
                table: Mutex::default(),
                limits,
            });
            let service = StreamableHttpService::new(
                || Ok(RuntimeServer::new(Arc::default())),
                Arc::clone(&sessions),
                StreamableHttpServerConfig::default()
                    .with_legacy_session_mode(true)
                    .disable_allowed_hosts(),
            );
            let transport = McpTransport::new(
                Arc::clone(&sessions),
                McpOriginPolicy::new(&CorsConfig::default()),
            );
            Self {
                sessions,
                service,
                transport,
            }
        }

        /// Sends a request as the API key `key`, or as an anonymous principal.
        async fn send(
            &self,
            key: Option<&str>,
            method: Method,
            session: Option<&str>,
            body: Option<serde_json::Value>,
        ) -> McpResponse {
            let mut request = Request::builder()
                .method(method)
                .header(header::HOST, "127.0.0.1:8090")
                .header(header::ACCEPT, "application/json, text/event-stream")
                .header(HEADER_MCP_PROTOCOL_VERSION, VERSION);
            if let Some(session) = session {
                request = request.header(HEADER_SESSION_ID, session);
            }
            if body.is_some() {
                request = request.header(header::CONTENT_TYPE, "application/json");
            }
            let body = body.map_or_default(|body| body.to_string());
            let mut request = request
                .body(Full::new(Bytes::from(body)))
                .expect("MCP request");
            let context = Arc::new(RequestContext::builder(Protocol::Http).build());
            if let Some(key) = key {
                context
                    .set_auth_principal(Arc::new(ApiKey::parse_str(key)))
                    .expect("set the request principal");
            }
            request.extensions_mut().insert(context);
            self.transport.handle(&self.service, request).await
        }

        /// Sends a legacy `initialize` request.
        async fn send_initialize(&self, key: Option<&str>) -> McpResponse {
            let initialize = serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": VERSION,
                    "capabilities": {},
                    "clientInfo": { "name": "session-test", "version": "1.0.0" },
                },
            });
            self.send(key, Method::POST, None, Some(initialize)).await
        }

        /// Starts a legacy session and returns its id.
        async fn initialize(&self, key: Option<&str>) -> String {
            let response = self.send_initialize(key).await;
            assert_eq!(response.status(), StatusCode::OK, "initialize");
            response
                .headers()
                .get(HEADER_SESSION_ID)
                .and_then(|value| value.to_str().ok())
                .expect("initialize answers with an Mcp-Session-Id")
                .to_string()
        }

        /// The `stable_id` of the authenticated principal session `session` is
        /// bound to.
        fn owner(&self, session: &str) -> Option<String> {
            self.sessions
                .table
                .lock()
                .owners
                .get(session)
                .and_then(|owner| owner.0.clone())
        }

        fn is_bound(&self, session: &str) -> bool {
            self.sessions.table.lock().owners.contains_key(session)
        }

        /// Sessions counted against the runtime-wide limit.
        fn counted(&self) -> usize {
            self.sessions.table.lock().total
        }
    }

    #[tokio::test]
    async fn a_session_binding_ends_with_its_delete() {
        let harness = Harness::new(LocalSessionManager::default());
        let session = harness.initialize(Some(OWNER_KEY)).await;
        let owner = ApiKey::parse_str(OWNER_KEY)
            .stable_id()
            .expect("an API key has a stable_id")
            .into_owned();
        assert_eq!(
            harness.owner(&session),
            Some(owner),
            "initialize binds the session to its creator"
        );

        let deleted = harness
            .send(Some(OWNER_KEY), Method::DELETE, Some(&session), None)
            .await;
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            harness.sessions.table.lock().owners.len(),
            0,
            "the binding ends with the session"
        );
        assert_eq!(harness.counted(), 0, "the session's place is given back");
    }

    #[tokio::test]
    async fn a_session_binding_ends_when_the_session_expires() {
        let mut inner = LocalSessionManager::default();
        inner.session_config.keep_alive = Some(Duration::from_millis(100));
        let harness = Harness::new(inner);
        let session = harness.initialize(Some(OWNER_KEY)).await;
        assert!(
            harness.is_bound(&session),
            "initialize binds the session to its creator"
        );

        tokio::time::timeout(Duration::from_secs(10), async {
            while harness.is_bound(&session) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the binding ends within 10 s of the session's idle expiry");
        assert_eq!(
            harness.counted(),
            0,
            "the expired session's place is given back"
        );
        assert!(
            matches!(
                harness.sessions.has_session(&session.as_str().into()).await,
                Ok(false)
            ),
            "rmcp ended the idle session"
        );
    }

    #[tokio::test]
    async fn anonymous_and_authenticated_principals_do_not_share_a_session() {
        let harness = Harness::new(LocalSessionManager::default());
        let anonymous = harness.initialize(None).await;
        let authenticated = harness.initialize(Some(OWNER_KEY)).await;
        for (key, session, expected) in [
            (Some(OWNER_KEY), &anonymous, StatusCode::NOT_FOUND),
            (None, &authenticated, StatusCode::NOT_FOUND),
            (None, &anonymous, StatusCode::OK),
            (Some(OWNER_KEY), &authenticated, StatusCode::OK),
        ] {
            let response = harness
                .send(key, Method::POST, Some(session), Some(tools_list()))
                .await;
            assert_eq!(
                response.status(),
                expected,
                "tools/list as {key:?} on the session created by {}",
                if session == &anonymous {
                    "an anonymous principal"
                } else {
                    "an API key"
                }
            );
        }
    }
    async fn body_text(response: McpResponse) -> String {
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("read the response body")
            .to_bytes();
        String::from_utf8(bytes.to_vec()).expect("a UTF-8 body")
    }

    const OTHER_KEY: &str = "session-other-key:ro";
    const THIRD_KEY: &str = "session-third-key:ro";

    #[tokio::test]
    async fn a_principal_cannot_open_more_than_its_session_limit() {
        let harness = Harness::with_limits(
            LocalSessionManager::default(),
            SessionLimits {
                total: 10,
                per_principal: 2,
            },
        );
        let first = harness.initialize(Some(OWNER_KEY)).await;
        harness.initialize(Some(OWNER_KEY)).await;

        let refused = harness.send_initialize(Some(OWNER_KEY)).await;
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(
            !refused.headers().contains_key(HEADER_SESSION_ID),
            "a refused initialize opens no session"
        );
        assert_eq!(
            body_text(refused).await,
            SessionLimit::Principal(2).message()
        );
        assert_eq!(
            harness.sessions.inner.sessions.read().await.len(),
            2,
            "rmcp created no session for the refused initialize"
        );
        assert_eq!(harness.counted(), 2, "a refusal holds no place");

        // Another principal keeps its own allowance.
        harness.initialize(Some(OTHER_KEY)).await;

        // Ending a session gives its place back to its principal.
        let deleted = harness
            .send(Some(OWNER_KEY), Method::DELETE, Some(&first), None)
            .await;
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
        assert_eq!(harness.counted(), 2);
        harness.initialize(Some(OWNER_KEY)).await;
        assert_eq!(harness.counted(), 3);
    }

    #[tokio::test]
    async fn no_principal_can_open_a_session_past_the_runtime_limit() {
        let harness = Harness::with_limits(
            LocalSessionManager::default(),
            SessionLimits {
                total: 2,
                per_principal: 10,
            },
        );
        harness.initialize(Some(OWNER_KEY)).await;
        harness.initialize(Some(OTHER_KEY)).await;
        for key in [Some(OWNER_KEY), Some(THIRD_KEY), None] {
            let refused = harness.send_initialize(key).await;
            assert_eq!(
                refused.status(),
                StatusCode::TOO_MANY_REQUESTS,
                "initialize as {key:?} at the runtime limit"
            );
            assert_eq!(body_text(refused).await, SessionLimit::Total(2).message());
        }
        assert_eq!(harness.sessions.inner.sessions.read().await.len(), 2);
        assert_eq!(harness.counted(), 2);
    }

    #[tokio::test]
    async fn requests_that_open_no_session_are_not_limited() {
        let harness = Harness::with_limits(
            LocalSessionManager::default(),
            SessionLimits {
                total: 1,
                per_principal: 1,
            },
        );
        let session = harness.initialize(Some(OWNER_KEY)).await;

        // Requests on an open session.
        let listed = harness
            .send(
                Some(OWNER_KEY),
                Method::POST,
                Some(&session),
                Some(tools_list()),
            )
            .await;
        assert_eq!(listed.status(), StatusCode::OK);

        // A legacy request without a session is refused by rmcp, not by the
        // session limit, and takes no place.
        let without_session = harness
            .send(Some(OWNER_KEY), Method::POST, None, Some(tools_list()))
            .await;
        assert_eq!(without_session.status(), StatusCode::BAD_REQUEST);
        assert_eq!(harness.counted(), 1);
    }

    #[tokio::test]
    async fn a_session_whose_request_is_dropped_keeps_its_place() {
        let harness = Harness::with_limits(
            LocalSessionManager::default(),
            SessionLimits {
                total: 10,
                per_principal: 2,
            },
        );
        let owner = ApiKey::parse_str(OWNER_KEY)
            .stable_id()
            .expect("an API key has a stable_id")
            .into_owned();
        for attempt in 1..=2 {
            // One poll runs `initialize` until rmcp has created the session
            // and waits for the session's own task to answer; the request is
            // then dropped, as when the client closes its connection.
            let answered =
                futures::FutureExt::now_or_never(harness.send_initialize(Some(OWNER_KEY)));
            assert!(
                answered.is_none(),
                "initialize {attempt} still waits for rmcp's answer when dropped"
            );
            let open: Vec<SessionId> = harness
                .sessions
                .inner
                .sessions
                .read()
                .await
                .keys()
                .cloned()
                .collect();
            assert_eq!(
                open.len(),
                attempt,
                "rmcp keeps the dropped request's session"
            );
            assert_eq!(harness.counted(), attempt, "every open session is counted");
            for id in &open {
                assert_eq!(
                    harness.owner(id),
                    Some(owner.clone()),
                    "the dropped request's session is bound to its creator"
                );
            }
        }

        // At the limit, neither a dropped nor a completed `initialize` opens
        // another session.
        for _ in 0..3 {
            let refused =
                futures::FutureExt::now_or_never(harness.send_initialize(Some(OWNER_KEY)))
                    .expect("a refused initialize is answered without waiting");
            assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
        }
        let refused = harness.send_initialize(Some(OWNER_KEY)).await;
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(harness.sessions.inner.sessions.read().await.len(), 2);
        assert_eq!(harness.counted(), 2);
    }

    #[test]
    fn session_limit_messages() {
        assert_eq!(
            SessionLimit::Principal(128).message(),
            "Too Many Requests: the credentials on this request already have 128 open MCP sessions, the most allowed. End sessions that are no longer used with `DELETE /v1/mcp` (an idle session ends after 5 minutes), or use MCP protocol version 2026-07-28, which needs no session."
        );
        assert_eq!(
            SessionLimit::Total(1024).message(),
            "Too Many Requests: Spice already has 1024 open MCP sessions, the most allowed. Retry once other sessions end (an idle session ends after 5 minutes), or use MCP protocol version 2026-07-28, which needs no session."
        );
    }
}
