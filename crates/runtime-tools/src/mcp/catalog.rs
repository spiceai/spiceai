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

#![allow(clippy::missing_errors_doc)]

use async_openai::types::chat::{ChatCompletionTool, FunctionObject};
use async_trait::async_trait;
use globset::{Glob, GlobSet, GlobSetBuilder};
use rmcp::{
    ClientLifecycleMode, ClientServiceExt, ErrorData, Peer, RoleClient, Service,
    model::{
        CallToolRequest, CallToolRequestParams, CallToolResponse, CallToolResult,
        CancelledNotification, CancelledNotificationParam, ClientCapabilities, ClientRequest,
        DEFAULT_MRTR_MAX_ROUNDS, Implementation, InitializeRequestParams, InputRequest,
        InputResponses, ListToolsRequest, ListToolsResult, NumberOrString, PaginatedRequestParams,
        PingRequest, ProtocolVersion, RequestId, ServerRequest, ServerResult,
    },
    service::{PeerRequestOptions, RequestContext, RunningService, ServiceError},
    transport::{
        ConfigureCommandExt, StreamableHttpClientTransport, TokioChildProcess,
        streamable_http_client::StreamableHttpClientTransportConfig,
    },
};
use secrecy::ExposeSecret;
use snafu::ResultExt;
use std::{
    collections::HashMap,
    process::Stdio,
    sync::{
        Arc, LazyLock, Mutex as StdMutex, RwLock as StdRwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{ChildStderr, Command},
    sync::RwLock,
    time::{MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;

use crate::catalog::SpiceToolCatalog;
use tools::SpiceModelTool;

use super::{
    Error, MAX_TOOL_RESULT_SIZE, MCP_HANDSHAKE_TIMEOUT, MCP_REQUEST_TIMEOUT, MCPConfig,
    McpCallTimeout, McpToolFilter, Result, UnderlyingTransportSnafu,
    http_client::BoundedHttpClient,
    server::{McpSchemaSnapshot, apply_listed_catalog_cache},
    tool::McpToolWrapper,
};

const HEARTBEAT_INTERVAL_SECONDS: u64 = 30; // 30 seconds

/// Glob patterns for detecting dangerous path components.
/// Absolute paths (e.g. `/opt/homebrew/bin/uvx`, `C:\tools\uvx.exe`) are allowed.
const DANGEROUS_PATH_PATTERNS: &[&str] = &[
    "*/..*",     // Unix parent directory traversal (anywhere in path)
    "..*",       // Parent at start (Unix) - matches paths starting with ..
    "*\\..*",    // Windows parent directory traversal (backslash-dot-dot)
    "\\\\\\\\*", // Windows UNC path (remote executable)
];

/// Parent variables a stdio MCP server inherits; Spicepod `env` adds to these.
/// Matches the MCP Python SDK so secrets in the `spiced` environment do not leak.
const INHERITED_STDIO_ENV_VARS: &[&str] = &["HOME", "LOGNAME", "PATH", "SHELL", "TERM", "USER"];

/// Pre-compiled glob set for path validation
static DANGEROUS_PATH_GLOB_SET: LazyLock<GlobSet> = LazyLock::new(|| {
    let mut builder = GlobSetBuilder::new();
    for pattern in DANGEROUS_PATH_PATTERNS {
        if let Ok(glob) = Glob::new(pattern) {
            builder.add(glob);
        }
    }
    // This should never fail since DANGEROUS_PATH_PATTERNS are hardcoded and validated
    builder.build().unwrap_or_else(|e| {
        unreachable!("Failed to build dangerous path glob set with hardcoded patterns: {e}")
    })
});

/// Log each line the MCP server writes to stderr at debug level, tagged with the tool name.
fn forward_stderr(tool_name: String, stderr: ChildStderr) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            tracing::debug!(tool = %tool_name, "MCP server stderr: {line}");
        }
    });
}

pub(crate) struct McpToolCatalog {
    client: Arc<RwLock<McpClient>>,

    /// Which of the server's tools only read (`access`, `read_only_tools` on its `tools:` entry).
    access: super::access::McpToolAccess,

    /// Spicepod defined name & description, not from underlying MCP.
    name: String,
    description: Option<String>,
    heartbeat_task: tokio::task::JoinHandle<()>,
    /// Schemas from the last successful `tools/list` / `tools/get`, used by
    /// [`SpiceToolCatalog::try_get`] so Streamable HTTP can validate `Mcp-Param-*`
    /// without taking the async client lock. Freshness follows the list
    /// result's `ttlMs` (SEP-2549): omitted or zero means immediately stale.
    tool_cache: Arc<StdRwLock<ToolListCache>>,
    /// Shared gateway snapshot. TTL / reconnect refreshes write through
    /// here and bump the epoch so Streamable HTTP drops rmcp's per-name
    /// `get_tool` cache. Attached after the catalog is registered.
    schemas: Arc<StdRwLock<Option<Arc<McpSchemaSnapshot>>>>,
    /// Generation gate for list/reconnect publishes. A slower earlier
    /// fetch must not overwrite a later successful publish when
    /// `ttlMs` is 0 and every `all`/`get` refetches.
    refresh: Arc<ListRefresh>,
    reconnector: Arc<Reconnector>,
    filter: McpToolFilter,
    call_timeout: McpCallTimeout,
}

/// Replaces a dead client and republishes its tool list. Shared by the
/// heartbeat and by tool calls that fail on a closed transport.
pub(crate) struct Reconnector {
    cfg: MCPConfig,
    filter: McpToolFilter,
    name: String,
    client: Arc<RwLock<McpClient>>,
    tool_cache: Arc<StdRwLock<ToolListCache>>,
    schemas: Arc<StdRwLock<Option<Arc<McpSchemaSnapshot>>>>,
    refresh: Arc<ListRefresh>,
}

impl Reconnector {
    /// Returns whether a new client is now installed.
    pub(crate) async fn reconnect(&self) -> bool {
        let new_client = match McpToolCatalog::create_client(&self.cfg, &self.name).await {
            Ok(client) => client,
            Err(e) => {
                tracing::warn!("Failed to reconnect MCP client for {}: {e}", self.name);
                return false;
            }
        };
        // List from the new client *before* taking the write
        // lock. Holding `client.write()` across that await
        // stalls every concurrent `client.read()` (tool call)
        // for the full upstream RTT. Reserve the generation
        // only while swapping, after those readers drain.
        let listed = list_tools_from_client(&new_client, &self.filter).await;
        let my_gen = self
            .refresh
            .swap_and_reserve(&self.client, new_client)
            .await;
        // Keep the last successful cache on list failure.
        // Clearing it would make `try_get` miss and let rmcp
        // cache `get_tool == None` for that name forever.
        if let Ok((listed, complete, ttl_ms)) = listed {
            self.refresh.publish_listed(
                my_gen,
                &ListedPublish {
                    tool_cache: &self.tool_cache,
                    schemas: &self.schemas,
                    catalog_name: &self.name,
                    tools: &listed,
                    replace: complete,
                    ttl_ms,
                },
            );
        }
        tracing::info!("Successfully reconnected MCP client for {}", self.name);
        true
    }
}

/// Serializes listed-cache publishes and discards superseded fetches.
///
/// `list_tools` reserves via [`Self::reserve_with_read`] *after*
/// `client.read()`, so a caller queued behind reconnect's write lock
/// takes a generation only once it holds the newly swapped client.
/// Reserving before that read lets the waiter take an older generation
/// and then list the new client; reconnect's pre-swap page has the
/// higher generation and overwrites that newer schema (`Region` over
/// `Zone`).
///
/// Reconnect lists the replacement first, then reserves via
/// [`Self::swap_and_reserve`] while publishing the client swap, after
/// existing `client.read()` holders have drained.
///
/// Apply a result only when it is not older than the highest
/// generation already published. Tracking started generations as
/// "current" would drop a successful fetch as soon as a later one
/// starts, even if that later fetch fails and never publishes.
struct ListRefresh {
    generation: AtomicU64,
    published: AtomicU64,
    publish: StdMutex<()>,
}

/// Inputs for one listed-cache publish. Grouped so
/// [`ListRefresh::publish_listed`] stays under the argument limit.
struct ListedPublish<'a> {
    tool_cache: &'a StdRwLock<ToolListCache>,
    schemas: &'a StdRwLock<Option<Arc<McpSchemaSnapshot>>>,
    catalog_name: &'a str,
    tools: &'a [rmcp::model::Tool],
    replace: bool,
    ttl_ms: u64,
}

impl ListRefresh {
    fn next_gen(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Swap in `new_client` and reserve this reconnect's list generation.
    ///
    /// The caller must list `new_client` *before* this so the write
    /// lock is not held across the upstream RTT. Reservation happens
    /// here, after existing readers have drained, so an old-client
    /// `list_tools` cannot take a newer generation than this swap.
    async fn swap_and_reserve<T>(&self, client: &RwLock<T>, new_client: T) -> u64 {
        let mut guard = client.write().await;
        *guard = new_client;
        self.next_gen()
    }

    /// Take `client.read()` and then reserve this fetch's generation.
    ///
    /// Reserving first lets a `list_tools` queued behind reconnect's
    /// writer receive an older generation and then list the newly
    /// swapped client. Reconnect's pre-swap list has the higher
    /// generation and overwrites that page.
    async fn reserve_with_read<'a, T>(
        &self,
        client: &'a RwLock<T>,
    ) -> (tokio::sync::RwLockReadGuard<'a, T>, u64) {
        let guard = client.read().await;
        let my_gen = self.next_gen();
        (guard, my_gen)
    }

    /// Hold this guard across cache write and snapshot publish so two
    /// publishes cannot interleave into a split cache/snapshot.
    fn lock_if_not_superseded(&self, my_gen: u64) -> Option<std::sync::MutexGuard<'_, ()>> {
        let guard = self
            .publish
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if my_gen < self.published.load(Ordering::Acquire) {
            None
        } else {
            Some(guard)
        }
    }

    /// Write the listed tools into the sync cache, then publish to the
    /// gateway snapshot after dropping the cache write lock.
    ///
    /// Applies only when `my_gen` is not older than the last successful
    /// publish, so a slower earlier fetch cannot overwrite a later one,
    /// and a later failed fetch cannot strand a successful earlier one.
    ///
    /// [`McpSchemaSnapshot::replace_from_map`] takes the snapshot
    /// publish lock and then `try_all` (a cache read). Holding the
    /// cache write across the snapshot publish would deadlock with
    /// that path.
    fn publish_listed(&self, my_gen: u64, listed: &ListedPublish<'_>) {
        let Some(_refresh) = self.lock_if_not_superseded(my_gen) else {
            return;
        };
        let cached = {
            let Ok(mut cache) = listed.tool_cache.write() else {
                return;
            };
            apply_tool_cache(&mut cache, listed.tools, listed.replace, listed.ttl_ms);
            cache.tools.clone()
        };
        self.published.store(my_gen, Ordering::Release);
        let Ok(slot) = listed.schemas.read() else {
            return;
        };
        let Some(snapshot) = slot.as_ref() else {
            return;
        };
        let changed =
            apply_listed_catalog_cache(snapshot, listed.catalog_name, &cached, listed.replace);
        snapshot.bump_if(changed);
    }

    /// Install `snapshot` as this catalog's write-through target and
    /// publish the current cache under the same lock as
    /// [`Self::publish_listed`].
    ///
    /// Exposing the slot, copying the cache, and applying that copy
    /// without this lock lets a concurrent TTL/reconnect publish
    /// `Zone` and then be overwritten by the copied `Region` page
    /// (`cache=Zone snapshot=Region`).
    fn attach_snapshot(
        &self,
        snapshot: &Arc<McpSchemaSnapshot>,
        schemas: &StdRwLock<Option<Arc<McpSchemaSnapshot>>>,
        tool_cache: &StdRwLock<ToolListCache>,
        catalog_name: &str,
    ) {
        let _publish = self
            .publish
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Ok(mut slot) = schemas.write() {
            *slot = Some(Arc::clone(snapshot));
        }
        let tools = {
            let Ok(cache) = tool_cache.read() else {
                return;
            };
            cache.tools.clone()
        };
        let changed = apply_listed_catalog_cache(snapshot, catalog_name, &tools, true);
        snapshot.bump_if(changed);
    }
}

/// Freshness of a published `tools/list` page (SEP-2549).
///
/// `Option<Instant>` cannot carry this: `ttlMs == 0` and "no list yet"
/// would both be `None`, and [`wait_for_heartbeat_or_ttl`] would treat
/// an immediately stale page as "wait for the heartbeat interval."
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ListCacheExpiry {
    /// No page has been published, so there is no TTL deadline.
    #[default]
    Unscheduled,
    /// Omitted or zero `ttlMs`: immediately stale. Do not wait for the
    /// heartbeat before the next refresh.
    ImmediatelyStale,
    /// Fresh until this instant.
    Until(Instant),
}

/// How long [`wait_for_heartbeat_or_ttl`] should block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TtlWait {
    Heartbeat,
    Immediate,
    Until(Duration),
}

#[derive(Default)]
struct ToolListCache {
    tools: HashMap<String, rmcp::model::Tool>,
    expires_at: ListCacheExpiry,
}

/// Wire a proxied MCP catalog to the gateway schema snapshot.
///
/// No-op for non-MCP catalogs. After attach, TTL and reconnect refreshes
/// write through to the snapshot and bump its epoch so Streamable HTTP
/// rebuilds without waiting for a gateway `tools/list`.
pub fn attach_mcp_schema_snapshot(
    catalog: &dyn SpiceToolCatalog,
    snapshot: &Arc<McpSchemaSnapshot>,
) {
    if let Some(mcp) = catalog.as_any().downcast_ref::<McpToolCatalog>() {
        mcp.attach_schema_snapshot(snapshot);
    }
}

impl Drop for McpToolCatalog {
    fn drop(&mut self) {
        self.heartbeat_task.abort();
    }
}

impl McpToolCatalog {
    /// Declares which of the server's tools only read (see [`super::access::McpToolAccess`]);
    /// every tool can write otherwise.
    #[must_use]
    pub(crate) fn with_access(mut self, access: super::access::McpToolAccess) -> Self {
        self.access = access;
        self
    }

    /// The names of the tools the server reported in its last `tools/list`.
    pub(crate) fn listed_tool_names(&self) -> Vec<String> {
        self.tool_cache
            .read()
            .map(|cache| cache.tools.keys().map(ToString::to_string).collect())
            .unwrap_or_default()
    }

    pub async fn try_new(
        cfg: MCPConfig,
        filter: McpToolFilter,
        call_timeout: McpCallTimeout,
        name: &str,
        description: Option<String>,
    ) -> Result<Self> {
        let client = Self::create_client(&cfg, name).await?;
        let client = Arc::new(RwLock::new(client));

        let client_clone = Arc::clone(&client);
        let name_clone = name.to_string();
        let tool_cache = Arc::new(StdRwLock::new(ToolListCache::default()));
        let tool_cache_clone = Arc::clone(&tool_cache);
        let schemas = Arc::new(StdRwLock::new(None::<Arc<McpSchemaSnapshot>>));
        let schemas_clone = Arc::clone(&schemas);
        let refresh = Arc::new(ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        });
        let refresh_clone = Arc::clone(&refresh);
        let reconnector = Arc::new(Reconnector {
            cfg,
            filter: filter.clone(),
            name: name.to_string(),
            client: Arc::clone(&client),
            tool_cache: Arc::clone(&tool_cache),
            schemas: Arc::clone(&schemas),
            refresh: Arc::clone(&refresh),
        });
        let reconnector_clone = Arc::clone(&reconnector);
        let filter_clone = filter.clone();

        let heartbeat_task = tokio::spawn(async move {
            let mut interval = interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECONDS));
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            // After the first `ttlMs == 0` refresh, wait for the heartbeat
            // interval so Spice-to-Spice catalogs (which advertise `ttlMs: 0`)
            // do not tight-loop `heartbeat` + `tools/list`.
            let mut immediate_already_refreshed = false;

            loop {
                let expires_at = tool_cache_clone
                    .read()
                    .ok()
                    .map_or(ListCacheExpiry::Unscheduled, |cache| cache.expires_at);
                wait_for_heartbeat_or_ttl(&mut interval, expires_at, immediate_already_refreshed)
                    .await;

                // The read lock is held during the heartbeat call. The underlying
                // McpClient wraps a RunningService which is not Clone, so we cannot
                // clone the client to release the lock before the network call.
                // This is acceptable because `MCP_REQUEST_TIMEOUT` bounds each probe.
                let heartbeat_result = {
                    let client_guard = client_clone.read().await;
                    client_guard.heartbeat().await
                };
                if let Err(ref e) = heartbeat_result {
                    tracing::warn!(
                        "MCP client heartbeat failed for tool '{name_clone}', attempting reconnection"
                    );
                    tracing::debug!("MCP client heartbeat failed for '{name_clone}': {e}");
                    reconnector_clone.reconnect().await;
                } else if listed_cache_is_stale(&tool_cache_clone) {
                    // `try_get` will not serve an expired page. Republish
                    // before the next Streamable HTTP `Mcp-Param-*` check
                    // so validation cannot keep Region while dispatch
                    // later sees Zone (`validated=Region executed=Zone`).
                    publish_live_list(
                        &client_clone,
                        &filter_clone,
                        &refresh_clone,
                        &tool_cache_clone,
                        &schemas_clone,
                        &name_clone,
                    )
                    .await;
                }
                immediate_already_refreshed = tool_cache_clone.read().is_ok_and(|cache| {
                    matches!(cache.expires_at, ListCacheExpiry::ImmediatelyStale)
                });
            }
        });

        let catalog = Self {
            client,
            access: super::access::McpToolAccess::default(),
            name: name.to_string(),
            description,
            heartbeat_task,
            tool_cache,
            schemas,
            refresh,
            reconnector,
            filter,
            call_timeout,
        };
        // Fill the sync schema cache before the catalog is registered so
        // Streamable HTTP `get_tool` can validate `Mcp-Param-*` on the first
        // `tools/call` without waiting for a later `tools/list`. A failed
        // list leaves the cache empty; fail construction so the existing
        // component-load retry rebuilds the catalog instead of registering
        // one that would make rmcp cache `get_tool == None`.
        let listed = catalog
            .list_tools()
            .await
            .map_err(|e| Error::CouldNotConstructTool {
                name: name.to_string(),
                e: e.to_string(),
            })?;
        let missing = catalog.filter.missing_from(&listed);
        if !missing.is_empty() {
            tracing::warn!(
                "Tool '{name}': the MCP server does not list these tools from 'tool_allowlist': {}. They are not available until the server lists them.",
                missing.join(", ")
            );
        }
        Ok(catalog)
    }

    fn remember_tools(&self, tools: &[rmcp::model::Tool], replace: bool, ttl_ms: u64, my_gen: u64) {
        self.refresh.publish_listed(
            my_gen,
            &ListedPublish {
                tool_cache: &self.tool_cache,
                schemas: &self.schemas,
                catalog_name: &self.name,
                tools,
                replace,
                ttl_ms,
            },
        );
    }

    fn attach_schema_snapshot(&self, snapshot: &Arc<McpSchemaSnapshot>) {
        self.refresh
            .attach_snapshot(snapshot, &self.schemas, &self.tool_cache, &self.name);
    }

    fn cache_is_fresh(&self) -> bool {
        self.tool_cache
            .read()
            .is_ok_and(|cache| list_cache_is_fresh(cache.expires_at, Instant::now()))
    }

    fn cached_tool(&self, name: &str) -> Option<rmcp::model::Tool> {
        self.tool_cache
            .read()
            .ok()
            .and_then(|cache| cache.tools.get(name).cloned())
    }

    fn cached_tools(&self) -> Vec<rmcp::model::Tool> {
        self.tool_cache
            .read()
            .ok()
            .map(|cache| cache.tools.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Prefixes the Spicepod description to the upstream tool description.
    fn with_spicepod_description(&self, mut tool: rmcp::model::Tool) -> rmcp::model::Tool {
        let Some(prefix) = self.description.as_deref().filter(|d| !d.is_empty()) else {
            return tool;
        };
        tool.description = Some(match tool.description.take() {
            Some(upstream) => format!("{prefix}\n\n{upstream}").into(),
            None => prefix.to_string().into(),
        });
        tool
    }

    async fn create_client(cfg: &MCPConfig, tool_name: &str) -> Result<McpClient> {
        // An attempt that ends without a client (its handshake timed out or failed, or the load
        // was stopped) cancels `abandoned`, which ends the requests its handshake left open.
        let abandoned = CancellationToken::new();
        let release_on_drop = abandoned.clone().drop_guard();
        let client = Self::connect_client(cfg, tool_name, &abandoned).await?;
        release_on_drop.disarm();
        Ok(client)
    }

    async fn connect_client(
        cfg: &MCPConfig,
        tool_name: &str,
        abandoned: &CancellationToken,
    ) -> Result<McpClient> {
        match cfg {
            MCPConfig::Stdio { command, args, env } => {
                // Security constants
                const MAX_ARGS: usize = 100;
                const MAX_ARG_LENGTH: usize = 4096;

                // Security: Validate command path to prevent command injection
                if DANGEROUS_PATH_GLOB_SET.is_match(command) {
                    return Err(Error::CouldNotConstructTool {
                        name: "mcp_stdio".to_string(),
                        e: format!(
                            "Invalid command path '{command}'. Path contains dangerous components"
                        ),
                    });
                }

                // Security: Limit number of arguments to prevent resource exhaustion
                if args.len() > MAX_ARGS {
                    return Err(Error::CouldNotConstructTool {
                        name: "mcp_stdio".to_string(),
                        e: format!(
                            "Too many arguments ({}). Maximum allowed: {MAX_ARGS}",
                            args.len()
                        ),
                    });
                }

                // Security: Validate argument lengths to prevent buffer overflow attacks
                for (i, arg) in args.iter().enumerate() {
                    if arg.len() > MAX_ARG_LENGTH {
                        return Err(Error::CouldNotConstructTool {
                            name: "mcp_stdio".to_string(),
                            e: format!(
                                "Argument {i} too long ({} bytes). Maximum allowed: {MAX_ARG_LENGTH} bytes",
                                arg.len()
                            ),
                        });
                    }
                }

                let (transport, stderr) =
                    TokioChildProcess::builder(Command::new(command.as_str()).configure(|c| {
                        c.env_clear()
                            .envs(
                                INHERITED_STDIO_ENV_VARS.iter().filter_map(|key| {
                                    std::env::var_os(key).map(|value| (*key, value))
                                }),
                            )
                            .envs(env)
                            .args(args);
                    }))
                    .stderr(Stdio::piped())
                    .spawn()
                    .map_err(|e| Error::CouldNotConstructTool {
                        name: "mcp_stdio".to_string(),
                        e: format!("Failed to start MCP command '{command}': {e}"),
                    })?;
                if let Some(stderr) = stderr {
                    forward_stderr(tool_name.to_string(), stderr);
                }

                Ok(McpClient::Stdio(
                    handshake(
                        tool_name,
                        ().serve_with_lifecycle(transport, client_lifecycle()),
                    )
                    .await?
                    .boxed()
                    .context(UnderlyingTransportSnafu)?,
                ))
            }
            MCPConfig::StreamableHttp {
                url,
                auth_token,
                headers,
            } => {
                // `MCPConfig::from_type` has already refused plaintext to a host that is not
                // loopback unless the tool allows it; only the scheme is left to check.
                if url.scheme() != "https" && url.scheme() != "http" {
                    return Err(Error::CouldNotConstructTool {
                        name: "mcp_streamable_http".to_string(),
                        e: format!(
                            "Invalid URL scheme '{}'. Only https:// (or http:// for localhost) allowed",
                            url.scheme()
                        ),
                    });
                }

                let http_client =
                    BoundedHttpClient::new(tool_name, abandoned.clone()).map_err(|e| {
                        Error::CouldNotConstructTool {
                            name: "mcp_streamable_http".to_string(),
                            e: format!(
                                "Failed to create the HTTP client for '{}': {e}",
                                redact::redact_url_credentials(url.as_str())
                            ),
                        }
                    })?;
                let mut transport_config =
                    StreamableHttpClientTransportConfig::with_uri(url.to_string())
                        .custom_headers(headers.clone())
                        .max_sse_event_size(MAX_TOOL_RESULT_SIZE);
                if let Some(auth_token) = auth_token {
                    transport_config = transport_config.auth_header(auth_token.expose_secret());
                }
                let transport =
                    StreamableHttpClientTransport::with_client(http_client, transport_config);

                let client_info = InitializeRequestParams::new(
                    ClientCapabilities::default(),
                    Implementation::new("Spice.ai Open Source", env!("CARGO_PKG_VERSION")),
                )
                .with_protocol_version(ProtocolVersion::V_2026_07_28);

                Ok(McpClient::Http(
                    handshake(
                        tool_name,
                        client_info.serve_with_lifecycle(transport, client_lifecycle()),
                    )
                    .await?
                    .boxed()
                    .context(UnderlyingTransportSnafu)?,
                ))
            }
        }
    }

    async fn list_tools(&self) -> std::result::Result<Vec<rmcp::model::Tool>, ServiceError> {
        if self.cache_is_fresh() {
            return Ok(self.cached_tools());
        }
        let (client, my_gen) = self.refresh.reserve_with_read(&self.client).await;
        let (tools, complete, ttl_ms) = list_tools_from_client(&client, &self.filter).await?;
        drop(client);
        self.remember_tools(&tools, complete, ttl_ms, my_gen);
        Ok(tools)
    }

    async fn get_tool(
        &self,
        name: &str,
    ) -> std::result::Result<Option<rmcp::model::Tool>, ServiceError> {
        // `Runtime::get_tool` and other catalog `get` callers must see
        // the live page. An expired / `ttlMs: 0` entry is not a lookup
        // hit — reuse would keep a removed tool or old schema until the
        // heartbeat. Gateway `tools/call` pins the last listed spec via
        // `try_get` / `try_all` instead of this path.
        if self.cache_is_fresh() {
            return Ok(self.cached_tool(name));
        }
        match self.list_tools().await {
            Ok(_) => Ok(self.cached_tool(name)),
            Err(e) => self.cached_tool(name).map_or(Err(e), |tool| Ok(Some(tool))),
        }
    }

    #[cfg(test)]
    fn for_test(name: &str, cache: ToolListCache, client: McpClient) -> Self {
        Self::for_test_with_filter(name, cache, client, McpToolFilter::All)
    }

    #[cfg(test)]
    fn for_test_with_filter(
        name: &str,
        cache: ToolListCache,
        client: McpClient,
        filter: McpToolFilter,
    ) -> Self {
        let client = Arc::new(RwLock::new(client));
        let tool_cache = Arc::new(StdRwLock::new(cache));
        let schemas = Arc::new(StdRwLock::new(None));
        let refresh = Arc::new(ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        });
        Self {
            client: Arc::clone(&client),
            access: super::access::McpToolAccess::default(),
            name: name.to_string(),
            description: None,
            heartbeat_task: tokio::spawn(async {}),
            tool_cache: Arc::clone(&tool_cache),
            schemas: Arc::clone(&schemas),
            refresh: Arc::clone(&refresh),
            reconnector: Arc::new(Reconnector {
                cfg: MCPConfig::Stdio {
                    command: String::new(),
                    args: Vec::new(),
                    env: HashMap::new(),
                },
                filter: filter.clone(),
                name: name.to_string(),
                client,
                tool_cache,
                schemas,
                refresh,
            }),
            filter,
            call_timeout: McpCallTimeout::default(),
        }
    }
}

/// Upper bound on tools retained from one `tools/list` and on the
/// merged persistent catalog cache. A truncated page stays incomplete
/// (`replace = false`); the merge must not grow past this.
const MAX_TOTAL_TOOLS: usize = 10000;

/// Page through `tools/list`, keeping only the tools `filter` allows.
/// `complete` is true only when the peer finished (no cursor) before the
/// pagination or total-tool caps.
async fn list_tools_from_client(
    client: &McpClient,
    filter: &McpToolFilter,
) -> std::result::Result<(Vec<rmcp::model::Tool>, bool, u64), ServiceError> {
    // Security: Limit pagination to prevent infinite loops and memory exhaustion
    const MAX_PAGINATION_ITERATIONS: usize = 100;

    let mut cursor: Option<String> = None;
    let mut tools: Vec<rmcp::model::Tool> = vec![];
    let mut iterations = 0;
    let mut ttl_ms: u64 = 0;
    let mut seen_page = false;

    loop {
        iterations += 1;
        if iterations > MAX_PAGINATION_ITERATIONS {
            tracing::warn!(
                "MCP tool listing exceeded maximum pagination iterations ({MAX_PAGINATION_ITERATIONS}), stopping iteration"
            );
            return Ok((tools, false, ttl_ms));
        }

        let mut response = client
            .list_tools(Some(
                PaginatedRequestParams::default().with_cursor(cursor.clone()),
            ))
            .await?;
        ttl_ms = fold_page_ttl(ttl_ms, response.ttl_ms, seen_page);
        seen_page = true;
        response.tools.retain(|tool| filter.allows(&tool.name));

        // Security: Validate total tools count to prevent memory exhaustion
        if tools.len().saturating_add(response.tools.len()) > MAX_TOTAL_TOOLS {
            tracing::warn!(
                "MCP tool listing exceeded maximum tools count ({MAX_TOTAL_TOOLS}), limiting results"
            );
            let remaining = MAX_TOTAL_TOOLS - tools.len();
            tools.extend(response.tools.into_iter().take(remaining));
            return Ok((tools, false, ttl_ms));
        }

        tools.extend(response.tools);
        cursor = response.next_cursor;
        if cursor.is_none() {
            return Ok((tools, true, ttl_ms));
        }
    }
}

fn fold_page_ttl(acc: u64, page: Option<u64>, seen_page: bool) -> u64 {
    let page = page.unwrap_or(0);
    if !seen_page {
        return page;
    }
    if acc == 0 || page == 0 {
        0
    } else {
        acc.min(page)
    }
}

fn expires_at_from_ttl_ms(ttl_ms: u64, now: Instant) -> ListCacheExpiry {
    if ttl_ms == 0 {
        return ListCacheExpiry::ImmediatelyStale;
    }
    now.checked_add(Duration::from_millis(ttl_ms))
        .map_or(ListCacheExpiry::ImmediatelyStale, ListCacheExpiry::Until)
}

fn list_cache_is_fresh(expires_at: ListCacheExpiry, now: Instant) -> bool {
    matches!(expires_at, ListCacheExpiry::Until(deadline) if now < deadline)
}

fn ttl_wait(
    expires_at: ListCacheExpiry,
    now: Instant,
    immediate_already_refreshed: bool,
) -> TtlWait {
    match expires_at {
        ListCacheExpiry::Unscheduled => TtlWait::Heartbeat,
        ListCacheExpiry::ImmediatelyStale if immediate_already_refreshed => TtlWait::Heartbeat,
        ListCacheExpiry::ImmediatelyStale => TtlWait::Immediate,
        ListCacheExpiry::Until(deadline) => deadline
            .checked_duration_since(now)
            .map_or(TtlWait::Immediate, TtlWait::Until),
    }
}

fn listed_cache_is_stale(cache: &StdRwLock<ToolListCache>) -> bool {
    !cache
        .read()
        .is_ok_and(|cache| list_cache_is_fresh(cache.expires_at, Instant::now()))
}

/// `try_get` must not return a listed spec after `ttlMs` expires.
/// The last page stays in `cache.tools` for snapshot / dispatch until
/// a refresh publishes the replacement.
fn try_get_cached_spec<'a>(
    cache: &'a ToolListCache,
    name: &str,
    now: Instant,
) -> Option<&'a rmcp::model::Tool> {
    if !list_cache_is_fresh(cache.expires_at, now) {
        return None;
    }
    cache.tools.get(name)
}

/// Wake at the next heartbeat tick or when the list TTL elapses,
/// whichever is sooner, so an expired cache is republished before
/// Streamable HTTP validates `Mcp-Param-*`.
///
/// Immediately stale (`ttlMs` omitted or 0) wakes now on the first
/// refresh. After that publish the waiter uses the heartbeat interval
/// so a zero-TTL peer cannot tight-loop `tools/list`. An already-elapsed
/// deadline still wakes now. [`ListCacheExpiry::Unscheduled`] always
/// waits for the heartbeat — that is "no deadline," not "stale now."
async fn wait_for_heartbeat_or_ttl(
    interval: &mut tokio::time::Interval,
    expires_at: ListCacheExpiry,
    immediate_already_refreshed: bool,
) {
    match ttl_wait(expires_at, Instant::now(), immediate_already_refreshed) {
        TtlWait::Heartbeat => {
            interval.tick().await;
        }
        TtlWait::Immediate => {}
        TtlWait::Until(wait) => {
            tokio::select! {
                _ = interval.tick() => {}
                () = tokio::time::sleep(wait) => {}
            }
        }
    }
}

async fn publish_live_list(
    client: &RwLock<McpClient>,
    filter: &McpToolFilter,
    refresh: &ListRefresh,
    tool_cache: &StdRwLock<ToolListCache>,
    schemas: &StdRwLock<Option<Arc<McpSchemaSnapshot>>>,
    catalog_name: &str,
) {
    let (guard, my_gen) = refresh.reserve_with_read(client).await;
    let listed = list_tools_from_client(&guard, filter).await;
    drop(guard);
    if let Ok((listed, complete, ttl_ms)) = listed {
        refresh.publish_listed(
            my_gen,
            &ListedPublish {
                tool_cache,
                schemas,
                catalog_name,
                tools: &listed,
                replace: complete,
                ttl_ms,
            },
        );
    }
}

fn apply_tool_cache(
    cache: &mut ToolListCache,
    tools: &[rmcp::model::Tool],
    replace: bool,
    ttl_ms: u64,
) {
    apply_tool_cache_with_cap(cache, tools, replace, ttl_ms, MAX_TOTAL_TOOLS);
}

/// Merge `tools` into `cache`, never growing past `max_tools`.
///
/// `replace = false` keeps tools from an earlier complete list (a
/// truncated page must not wipe them). New names are refused once
/// the cap is reached so two disjoint capped responses cannot grow
/// the cache without bound. Same-name entries are still overwritten
/// so a schema refresh at cap is not skipped.
fn apply_tool_cache_with_cap(
    cache: &mut ToolListCache,
    tools: &[rmcp::model::Tool],
    replace: bool,
    ttl_ms: u64,
    max_tools: usize,
) {
    if replace {
        cache.tools.clear();
    }
    for tool in tools {
        let name = tool.name.to_string();
        if !cache.tools.contains_key(&name) && cache.tools.len() >= max_tools {
            continue;
        }
        cache.tools.insert(name, tool.clone());
    }
    cache.expires_at = expires_at_from_ttl_ms(ttl_ms, Instant::now());
}

/// Dual-era client startup: prefer `server/discover` + `2026-07-28`, and fall
/// back to the legacy `initialize` handshake when the peer is pre-2026.
fn client_lifecycle() -> ClientLifecycleMode {
    ClientLifecycleMode::Auto {
        preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        legacy_version: Some(ProtocolVersion::V_2025_03_26),
    }
}

/// Waits at most `timeout` for an MCP request. On timeout the request future is dropped.
async fn bounded<T>(
    timeout: Duration,
    request: impl Future<Output = std::result::Result<T, ServiceError>>,
) -> std::result::Result<T, ServiceError> {
    tokio::time::timeout(timeout, request)
        .await
        .unwrap_or(Err(ServiceError::Timeout { timeout }))
}

/// `reason` of the `notifications/cancelled` for a `tools/call` that timed out.
const CALL_TIMEOUT_REASON: &str = "request timeout";
/// `reason` of the `notifications/cancelled` for a `tools/call` whose caller stopped waiting.
const CALLER_GONE_REASON: &str = "the caller stopped waiting for the result";

/// One upstream `tools/call` request: one round of a multi-round (MRTR) call.
///
/// Sent as a cancellable request, so that the MCP server stops the tool when Spice stops
/// waiting for it: on `timeout`, and when the caller drops this future (a `/v1/mcp` client
/// cancels or disconnects, or a chat request ends). rmcp's `call_tool` / `call_tool_once` give
/// no handle to cancel with.
async fn call_tool_round(
    peer: &Peer<RoleClient>,
    params: CallToolRequestParams,
    timeout: McpCallTimeout,
) -> Result<CallToolResponse, ServiceError> {
    let handle = peer
        .send_cancellable_request(
            ClientRequest::CallToolRequest(CallToolRequest::new(params)),
            PeerRequestOptions::no_options(),
        )
        .await?;
    let in_flight = InFlightCall::new(peer.clone(), handle.id.clone());
    // Spice applies the timeout here, not through `PeerRequestOptions`: rmcp's own timeout
    // awaits the cancel notification, which a stalled server can hold forever.
    let Ok(response) = tokio::time::timeout(timeout.duration(), handle.await_response()).await
    else {
        in_flight.cancel(CALL_TIMEOUT_REASON);
        return Err(ServiceError::Timeout {
            timeout: timeout.duration(),
        });
    };
    in_flight.finished();
    let response = response?;
    match response {
        ServerResult::CallToolResult(result) => Ok(CallToolResponse::Complete(result)),
        ServerResult::InputRequiredResult(result) => Ok(CallToolResponse::InputRequired(result)),
        ServerResult::CreateTaskResult(result) => Ok(CallToolResponse::Task(result)),
        _ => Err(ServiceError::UnexpectedResponse),
    }
}

/// A `tools/call` request the MCP server may still be running.
///
/// Dropped before [`Self::finished`], it sends `notifications/cancelled` for the request.
/// rmcp's `RequestHandle` has no drop hook, so without this a dropped call keeps running on the
/// server.
struct InFlightCall {
    pending: Option<(Peer<RoleClient>, RequestId)>,
}

impl InFlightCall {
    fn new(peer: Peer<RoleClient>, id: RequestId) -> Self {
        Self {
            pending: Some((peer, id)),
        }
    }

    /// The server answered, so there is nothing to cancel.
    fn finished(mut self) {
        self.pending = None;
    }

    fn cancel(mut self, reason: &'static str) {
        if let Some((peer, id)) = self.pending.take() {
            send_cancel(peer, id, reason);
        }
    }
}

impl Drop for InFlightCall {
    fn drop(&mut self) {
        if let Some((peer, id)) = self.pending.take() {
            send_cancel(peer, id, CALLER_GONE_REASON);
        }
    }
}

/// Best-effort `notifications/cancelled` for request `id`, sent from a new task so that it never
/// blocks the caller (which may be in `Drop`). Without a runtime there is no transport to send on.
fn send_cancel(peer: Peer<RoleClient>, id: RequestId, reason: &'static str) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    runtime.spawn(async move {
        let notification = CancelledNotification::new(CancelledNotificationParam::new(
            Some(id.clone()),
            Some(reason.to_string()),
        ));
        match tokio::time::timeout(
            MCP_REQUEST_TIMEOUT,
            peer.send_notification(notification.into()),
        )
        .await
        {
            Ok(Ok(())) => tracing::debug!(%id, reason, "Cancelled MCP tool call on the server"),
            Ok(Err(e)) => tracing::debug!(%id, "Could not cancel MCP tool call on the server: {e}"),
            Err(_) => tracing::debug!(%id, "Timed out cancelling MCP tool call on the server"),
        }
    });
}

/// `tools/call` that fulfils SEP-2322 `input_required` rounds with the client's own handler,
/// as rmcp's `call_tool` does, but sends each round through [`call_tool_round`] so that each
/// round can be cancelled on the server.
async fn call_tool_with_input_rounds<S: Service<RoleClient>>(
    client: &RunningService<RoleClient, S>,
    mut params: CallToolRequestParams,
    timeout: McpCallTimeout,
) -> Result<CallToolResult, ServiceError> {
    let mut state_only_rounds = 0_u32;
    for _round in 0..DEFAULT_MRTR_MAX_ROUNDS {
        let input_required = match call_tool_round(client.peer(), params.clone(), timeout).await? {
            CallToolResponse::Complete(result) => return Ok(result),
            CallToolResponse::InputRequired(result) => result,
            // A task needs `tasks/get` polling, which rmcp's `call_tool` does not do either.
            _ => return Err(ServiceError::UnexpectedResponse),
        };
        let requests = input_required.input_requests.unwrap_or_default();
        if requests.is_empty() {
            if input_required.request_state.is_none() {
                return Err(ServiceError::UnexpectedResponse);
            }
            // Back off like rmcp so a server that only returns state is not polled hot.
            let millis = (50_u64 << state_only_rounds.min(3)).min(250);
            tokio::time::sleep(Duration::from_millis(millis)).await;
            state_only_rounds += 1;
        } else {
            state_only_rounds = 0;
        }
        let mut responses = InputResponses::new();
        for (key, request) in requests {
            let response = fulfill_input_request(client, &key, request).await?;
            responses.insert(key, response);
        }
        params.input_responses = (!responses.is_empty()).then_some(responses);
        params.request_state = input_required.request_state;
    }
    Err(ServiceError::InputRequiredRoundsExceeded {
        max_rounds: DEFAULT_MRTR_MAX_ROUNDS,
    })
}

/// Answers one MRTR input request with the client's handler, keyed like rmcp's `call_tool`.
async fn fulfill_input_request<S: Service<RoleClient>>(
    client: &RunningService<RoleClient, S>,
    key: &str,
    request: InputRequest,
) -> Result<serde_json::Value, ServiceError> {
    let request = match request {
        InputRequest::CreateMessage(request) => ServerRequest::CreateMessageRequest(request),
        InputRequest::Elicitation(request) => ServerRequest::ElicitRequest(request),
        InputRequest::ListRoots(request) => ServerRequest::ListRootsRequest(request),
        _ => return Err(ServiceError::UnexpectedResponse),
    };
    let context = RequestContext::new(
        NumberOrString::String(Arc::from(key)),
        client.peer().clone(),
    );
    let result = client
        .service()
        .handle_request(request, context)
        .await
        .map_err(ServiceError::McpError)?;
    serde_json::to_value(result).map_err(|e| {
        ServiceError::McpError(ErrorData::internal_error(
            format!("failed to serialize MRTR input response: {e}"),
            None,
        ))
    })
}

/// Waits at most [`MCP_HANDSHAKE_TIMEOUT`] for an MCP client to start. Dropping the start
/// future on timeout drops its transport, which stops a stdio server's child process.
async fn handshake<T>(tool_name: &str, start: impl Future<Output = T>) -> Result<T> {
    tokio::time::timeout(MCP_HANDSHAKE_TIMEOUT, start)
        .await
        .map_err(|_| Error::CouldNotConstructTool {
            name: tool_name.to_string(),
            e: format!(
                "The MCP server did not complete its handshake within {} seconds",
                MCP_HANDSHAKE_TIMEOUT.as_secs()
            ),
        })
}

pub enum McpClient {
    Stdio(RunningService<RoleClient, ()>),
    Http(RunningService<RoleClient, InitializeRequestParams>),
    /// In-process `tools/list` page for catalog lookup tests.
    #[cfg(test)]
    Scripted(ScriptedMcpClient),
}

/// Counts `tools/list` and returns a fixed page. Used to prove catalog
/// `get` refreshes an expired cache instead of reusing the last spec.
#[cfg(test)]
pub struct ScriptedMcpClient {
    list_calls: Arc<AtomicU64>,
    tools: Vec<rmcp::model::Tool>,
    ttl_ms: u64,
}

impl McpClient {
    pub async fn list_tools(
        &self,
        params: Option<PaginatedRequestParams>,
    ) -> Result<ListToolsResult, ServiceError> {
        match self {
            McpClient::Stdio(s) => bounded(MCP_REQUEST_TIMEOUT, s.list_tools(params)).await,
            McpClient::Http(s) => bounded(MCP_REQUEST_TIMEOUT, s.list_tools(params)).await,
            #[cfg(test)]
            McpClient::Scripted(scripted) => {
                scripted.list_calls.fetch_add(1, Ordering::SeqCst);
                Ok(ListToolsResult {
                    tools: scripted.tools.clone(),
                    ..ListToolsResult::default()
                }
                .with_ttl_ms(scripted.ttl_ms))
            }
        }
    }
    /// `tools/call` that fulfils `input_required` rounds locally. `timeout` bounds the whole
    /// call; a round still running when Spice stops waiting is cancelled on the server.
    pub async fn call_tool(
        &self,
        params: CallToolRequestParams,
        timeout: McpCallTimeout,
    ) -> Result<CallToolResult, ServiceError> {
        match self {
            McpClient::Stdio(s) => {
                bounded(
                    timeout.duration(),
                    call_tool_with_input_rounds(s, params, timeout),
                )
                .await
            }
            McpClient::Http(s) => {
                bounded(
                    timeout.duration(),
                    call_tool_with_input_rounds(s, params, timeout),
                )
                .await
            }
            #[cfg(test)]
            McpClient::Scripted(_) => Err(ServiceError::UnexpectedResponse),
        }
    }

    /// One `tools/call` without driving MRTR follow-up rounds.
    ///
    /// The high-level [`Self::call_tool`] fulfils `input_required` locally and
    /// returns only [`CallToolResult`]. The `/v1/mcp` gateway must use this so
    /// a downstream client can continue the round trip.
    pub async fn call_tool_once(
        &self,
        params: CallToolRequestParams,
        timeout: McpCallTimeout,
    ) -> Result<CallToolResponse, ServiceError> {
        match self {
            McpClient::Stdio(s) => call_tool_round(s.peer(), params, timeout).await,
            McpClient::Http(s) => call_tool_round(s.peer(), params, timeout).await,
            #[cfg(test)]
            McpClient::Scripted(_) => Err(ServiceError::UnexpectedResponse),
        }
    }

    pub async fn ping(&self) -> Result<(), ServiceError> {
        let result = match self {
            McpClient::Stdio(s) => {
                bounded(
                    MCP_REQUEST_TIMEOUT,
                    s.peer()
                        .send_request(ClientRequest::PingRequest(PingRequest::default())),
                )
                .await?
            }
            McpClient::Http(s) => {
                bounded(
                    MCP_REQUEST_TIMEOUT,
                    s.peer()
                        .send_request(ClientRequest::PingRequest(PingRequest::default())),
                )
                .await?
            }
            #[cfg(test)]
            McpClient::Scripted(_) => return Err(ServiceError::UnexpectedResponse),
        };
        match result {
            ServerResult::EmptyResult(_) => Ok(()),
            _ => Err(ServiceError::UnexpectedResponse),
        }
    }

    /// Liveness check that works for both protocol eras.
    ///
    /// `ping` is not part of `2026-07-28`. A modern peer still answers
    /// `tools/list`, so a failed ping is retried as an uncached list
    /// before the catalog treats the connection as dead.
    ///
    /// Do not call [`Self::list_tools`] here. rmcp 3.3.0 `Peer::list_tools`
    /// returns a fresh cached page without I/O, and a stale cached page
    /// after transport failure (`fresh_cached_page_is_served_without_transport_io`
    /// in rmcp). A disconnected 2026 peer would then keep passing heartbeat.
    pub async fn heartbeat(&self) -> Result<(), ServiceError> {
        let ping_ok = self.ping().await.is_ok();
        if ping_ok {
            return Ok(());
        }
        heartbeat_after_probes(ping_ok, self.list_tools_uncached().await.map(|_| ()))
    }

    /// `tools/list` that always hits the transport.
    ///
    /// [`Self::list_tools`] is `Peer::list_tools`, which is a cache. Heartbeat
    /// uses [`Peer::send_request`] so a dead peer cannot succeed from TTL.
    async fn list_tools_uncached(&self) -> Result<ListToolsResult, ServiceError> {
        let result = match self {
            McpClient::Stdio(s) => {
                bounded(
                    MCP_REQUEST_TIMEOUT,
                    s.peer()
                        .send_request(ClientRequest::ListToolsRequest(ListToolsRequest::default())),
                )
                .await?
            }
            McpClient::Http(s) => {
                bounded(
                    MCP_REQUEST_TIMEOUT,
                    s.peer()
                        .send_request(ClientRequest::ListToolsRequest(ListToolsRequest::default())),
                )
                .await?
            }
            #[cfg(test)]
            McpClient::Scripted(scripted) => {
                scripted.list_calls.fetch_add(1, Ordering::SeqCst);
                return Ok(ListToolsResult {
                    tools: scripted.tools.clone(),
                    ..ListToolsResult::default()
                }
                .with_ttl_ms(scripted.ttl_ms));
            }
        };
        match result {
            ServerResult::ListToolsResult(result) => Ok(result),
            _ => Err(ServiceError::UnexpectedResponse),
        }
    }
}

/// Combine a `ping` probe with the modern-era fallback.
///
/// A successful ping is liveness. A failed ping is not: `2026-07-28` has
/// no `ping`, so the uncached `tools/list` result is the one that counts
/// — including its error, which names the transport failure `ping` hides.
fn heartbeat_after_probes<E>(ping_ok: bool, uncached_list: Result<(), E>) -> Result<(), E> {
    if ping_ok { Ok(()) } else { uncached_list }
}

#[async_trait]
impl SpiceToolCatalog for McpToolCatalog {
    fn name(&self) -> &str {
        self.name.as_str()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn all(&self) -> Vec<Arc<dyn SpiceModelTool>> {
        let tools = self.list_tools().await.unwrap_or_default();
        tools
            .into_iter()
            .map(|t| {
                let access = self.access.of(&t.name);
                Arc::new(McpToolWrapper::new(
                    Arc::clone(&self.client),
                    self.with_spicepod_description(t),
                    self.name.clone(),
                    Arc::clone(&self.reconnector),
                    self.call_timeout,
                    access,
                )) as Arc<dyn SpiceModelTool>
            })
            .collect()
    }

    async fn all_definitons(&self) -> Vec<ChatCompletionTool> {
        let tools = self.list_tools().await.unwrap_or_default();
        tools
            .into_iter()
            .map(|t| {
                let t = self.with_spicepod_description(t);
                ChatCompletionTool {
                    function: FunctionObject {
                        strict: None,
                        name: t.name.to_string(),
                        description: t.description.as_deref().map(ToString::to_string),
                        parameters: Some(serde_json::Value::Object(
                            t.input_schema
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect(),
                        )),
                    },
                }
            })
            .collect()
    }

    /// `name` is the name from the underlying MCP server.
    async fn get(&self, name: &str) -> Option<Arc<dyn SpiceModelTool>> {
        let Ok(Some(tool)) = self.get_tool(name).await else {
            return None;
        };

        let access = self.access.of(&tool.name);
        Some(Arc::new(McpToolWrapper::new(
            Arc::clone(&self.client),
            self.with_spicepod_description(tool),
            self.name.clone(),
            Arc::clone(&self.reconnector),
            self.call_timeout,
            access,
        )))
    }

    fn try_get(&self, name: &str) -> Option<Arc<dyn SpiceModelTool>> {
        // Expired pages are not a validation contract. Serving them
        // lets rmcp accept `Mcp-Param-Region` while `get` refreshes
        // and executes Zone. The last spec stays in `try_all` so
        // gateway dispatch can pin that generation without calling
        // `get`.
        let spec = {
            let cache = self.tool_cache.read().ok()?;
            try_get_cached_spec(&cache, name, Instant::now())?.clone()
        };
        let access = self.access.of(&spec.name);
        Some(Arc::new(McpToolWrapper::new(
            Arc::clone(&self.client),
            self.with_spicepod_description(spec),
            self.name.clone(),
            Arc::clone(&self.reconnector),
            self.call_timeout,
            access,
        )))
    }

    fn try_all(&self) -> Vec<Arc<dyn SpiceModelTool>> {
        let Ok(cache) = self.tool_cache.read() else {
            return Vec::new();
        };
        cache
            .tools
            .values()
            .map(|spec| {
                Arc::new(McpToolWrapper::new(
                    Arc::clone(&self.client),
                    self.with_spicepod_description(spec.clone()),
                    self.name.clone(),
                    Arc::clone(&self.reconnector),
                    self.call_timeout,
                    self.access.of(&spec.name),
                )) as Arc<dyn SpiceModelTool>
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::{
        RoleServer, ServerHandler, ServiceExt,
        model::{ContentBlock, InputRequiredResult, ServerCapabilities, ServerConfig, Tool},
        service::NotificationContext,
    };
    use serde_json::{Value, json};
    use std::collections::HashSet;

    /// An in-process MCP server that records what a client cancels. `hang` never answers;
    /// `fast` answers at once; `two_rounds` answers `input_required` and then, on the retry,
    /// behaves like `hang`.
    #[derive(Clone, Default)]
    struct CancelRecordingServer {
        /// Request id of each `hang`-like `tools/call` the server started, in order.
        hang_ids: Arc<StdMutex<Vec<RequestId>>>,
        hang_started: Arc<tokio::sync::Notify>,
        /// `requestId` of each `notifications/cancelled` the server received, in order.
        cancelled_ids: Arc<StdMutex<Vec<RequestId>>>,
        cancel_received: Arc<tokio::sync::Notify>,
    }

    impl CancelRecordingServer {
        fn last_hang_id(&self) -> RequestId {
            self.hang_ids
                .lock()
                .expect("hang ids lock")
                .last()
                .cloned()
                .expect("the server started a `hang` call")
        }

        fn cancelled_ids(&self) -> Vec<RequestId> {
            self.cancelled_ids
                .lock()
                .expect("cancelled ids lock")
                .clone()
        }

        async fn wait_for_hang(&self) {
            tokio::time::timeout(Duration::from_secs(10), self.hang_started.notified())
                .await
                .expect("the server did not start the call within 10 s");
        }

        async fn wait_for_cancel_of(&self, id: &RequestId, what: &str) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !self.cancelled_ids().contains(id) {
                    self.cancel_received.notified().await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{what}: the server did not receive `notifications/cancelled` for request {id} within 10 s; it received {:?}",
                    self.cancelled_ids()
                )
            });
        }
    }

    impl ServerHandler for CancelRecordingServer {
        fn get_info(&self) -> ServerConfig {
            ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
        }

        fn list_tools(
            &self,
            _request: Option<PaginatedRequestParams>,
            _context: RequestContext<RoleServer>,
        ) -> impl Future<Output = std::result::Result<ListToolsResult, ErrorData>> + Send + '_
        {
            let schema = Arc::new(serde_json::Map::new());
            std::future::ready(Ok(ListToolsResult {
                tools: ["hang", "fast", "two_rounds"]
                    .into_iter()
                    .map(|name| Tool::new(name, name, Arc::clone(&schema)))
                    .collect(),
                ..ListToolsResult::default()
            }))
        }

        async fn call_tool(
            &self,
            request: CallToolRequestParams,
            context: RequestContext<RoleServer>,
        ) -> std::result::Result<CallToolResponse, ErrorData> {
            let hangs = request.name == "hang"
                || (request.name == "two_rounds"
                    && request.request_state.as_deref() == Some("round-2"));
            if request.name == "two_rounds" && !hangs {
                return Ok(CallToolResponse::InputRequired(
                    InputRequiredResult::from_request_state("round-2"),
                ));
            }
            if !hangs {
                return Ok(CallToolResult::success(vec![ContentBlock::text("ok")]).into());
            }
            self.hang_ids
                .lock()
                .expect("hang ids lock")
                .push(context.id.clone());
            self.hang_started.notify_one();
            // rmcp cancels `ct` when `notifications/cancelled` for this request arrives.
            context.ct.cancelled().await;
            Err(ErrorData::internal_error("cancelled", None))
        }

        fn on_cancelled(
            &self,
            notification: CancelledNotificationParam,
            _context: NotificationContext<RoleServer>,
        ) -> impl Future<Output = ()> + Send + '_ {
            if let Some(id) = notification.request_id {
                self.cancelled_ids
                    .lock()
                    .expect("cancelled ids lock")
                    .push(id);
            }
            self.cancel_received.notify_one();
            std::future::ready(())
        }
    }

    /// Connects an MCP client to `server` over an in-memory pipe. Like stdio, this transport
    /// writes `notifications/cancelled` to the server.
    async fn connect_in_process(server: CancelRecordingServer) -> McpClient {
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let running = server.serve(server_io).await.expect("the server starts");
            let _ = running.waiting().await;
        });
        McpClient::Stdio(
            ().serve_with_lifecycle(client_io, client_lifecycle())
                .await
                .expect("the client connects"),
        )
    }

    const SHORT_CALL_TIMEOUT: McpCallTimeout = McpCallTimeout(Duration::from_millis(300));

    /// regression test: a `tools/call` that timed out failed in Spice, but the MCP server was
    /// not told and kept running it. Covers the model path (`call_tool`, which drives MRTR
    /// rounds, including a later round) and the gateway path (`call_tool_once`).
    #[tokio::test(flavor = "multi_thread")]
    async fn timed_out_tool_call_sends_cancelled_for_its_request_id() {
        let server = CancelRecordingServer::default();
        let client = connect_in_process(server.clone()).await;

        for tool in ["hang", "two_rounds"] {
            let error = client
                .call_tool(CallToolRequestParams::new(tool), SHORT_CALL_TIMEOUT)
                .await
                .expect_err("a call that is never answered must time out");
            assert!(
                matches!(error, ServiceError::Timeout { .. }),
                "call_tool({tool}): unexpected error: {error}"
            );
            server
                .wait_for_cancel_of(&server.last_hang_id(), &format!("call_tool({tool})"))
                .await;
        }

        let error = client
            .call_tool_once(CallToolRequestParams::new("hang"), SHORT_CALL_TIMEOUT)
            .await
            .expect_err("a call that is never answered must time out");
        assert!(
            matches!(error, ServiceError::Timeout { .. }),
            "call_tool_once: unexpected error: {error}"
        );
        server
            .wait_for_cancel_of(&server.last_hang_id(), "call_tool_once")
            .await;
    }

    /// regression test: dropping a call future (a chat request or a `/v1/mcp` request that
    /// ends) left the call running on the MCP server. The default 10-minute timeout cannot fire
    /// here, so the cancel can only come from the drop.
    #[tokio::test(flavor = "multi_thread")]
    async fn dropped_tool_call_sends_cancelled_for_its_request_id() {
        let server = CancelRecordingServer::default();
        let client = Arc::new(connect_in_process(server.clone()).await);

        for gateway in [false, true] {
            let call = tokio::spawn({
                let client = Arc::clone(&client);
                async move {
                    let params = CallToolRequestParams::new("hang");
                    if gateway {
                        client
                            .call_tool_once(params, McpCallTimeout::default())
                            .await
                            .map(|_| ())
                    } else {
                        client
                            .call_tool(params, McpCallTimeout::default())
                            .await
                            .map(|_| ())
                    }
                }
            });
            server.wait_for_hang().await;
            call.abort();
            assert!(
                call.await.is_err_and(|e| e.is_cancelled()),
                "gateway={gateway}: the call must still be running when it is dropped"
            );
            server
                .wait_for_cancel_of(&server.last_hang_id(), &format!("gateway={gateway}"))
                .await;
        }
    }

    /// A call that completes is never cancelled afterwards, on either path.
    #[tokio::test(flavor = "multi_thread")]
    async fn completed_tool_call_sends_no_cancelled() {
        let server = CancelRecordingServer::default();
        let client = connect_in_process(server.clone()).await;

        let result = client
            .call_tool(CallToolRequestParams::new("fast"), SHORT_CALL_TIMEOUT)
            .await
            .expect("call_tool completes");
        assert_eq!(result.is_error, Some(false));
        let response = client
            .call_tool_once(CallToolRequestParams::new("fast"), SHORT_CALL_TIMEOUT)
            .await
            .expect("call_tool_once completes");
        assert!(matches!(response, CallToolResponse::Complete(_)));

        // Past the call timeout, so a late timeout-driven cancel would also have arrived.
        tokio::time::sleep(3 * SHORT_CALL_TIMEOUT.duration()).await;
        assert_eq!(
            server.cancelled_ids(),
            Vec::<RequestId>::new(),
            "a completed call must not be cancelled"
        );
    }

    /// A connection attempt that is given up on closes its connection. `handshake()` gives up at
    /// `MCP_HANDSHAKE_TIMEOUT` by dropping the attempt; this drops it the same way, once its first
    /// request has reached the server. rmcp sends that request outside its own cancellation, so
    /// without that each retry against a server that never answers would leave one more
    /// connection, and the task waiting on it, open.
    #[tokio::test]
    async fn test_abandoned_handshake_closes_its_connection() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a listener");
        let addr = listener.local_addr().expect("listener address");
        let (requested_tx, requested_rx) = tokio::sync::oneshot::channel();
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept the handshake");
            // Read the request and never answer. A read of 0 bytes is the client closing.
            let mut buf = [0_u8; 4096];
            if socket.read(&mut buf).await.is_ok_and(|read| read > 0) {
                let _ = requested_tx.send(());
                while socket.read(&mut buf).await.is_ok_and(|read| read > 0) {}
            }
            let _ = closed_tx.send(());
        });
        let cfg = MCPConfig::StreamableHttp {
            url: url::Url::parse(&format!("http://{addr}/mcp")).expect("valid url"),
            auth_token: None,
            headers: HashMap::new(),
        };

        // Give up only once the request is in flight, however long a loaded host takes to send
        // it: an attempt given up before it connects has no connection to close.
        let mut attempt = Box::pin(McpToolCatalog::create_client(&cfg, "silent"));
        tokio::select! {
            _ = &mut attempt => panic!("an unresponsive server must not connect"),
            requested = tokio::time::timeout(Duration::from_secs(60), requested_rx) => assert!(
                matches!(requested, Ok(Ok(()))),
                "the handshake request never reached the server"
            ),
        }
        drop(attempt);

        let closed = tokio::time::timeout(Duration::from_secs(30), closed_rx).await;
        server.abort();
        assert!(
            matches!(closed, Ok(Ok(()))),
            "the abandoned handshake left its connection open"
        );
    }

    #[test]
    fn test_dangerous_patterns_reject_parent_traversal() {
        // Unix-style parent directory traversal
        assert!(DANGEROUS_PATH_GLOB_SET.is_match(".."));
        assert!(DANGEROUS_PATH_GLOB_SET.is_match("../etc/passwd"));
        assert!(DANGEROUS_PATH_GLOB_SET.is_match("subdir/../../etc/passwd"));
        assert!(DANGEROUS_PATH_GLOB_SET.is_match("foo/../bar"));
    }

    #[test]
    fn test_dangerous_patterns_reject_windows_parent_traversal() {
        // Windows-style parent directory traversal
        assert!(DANGEROUS_PATH_GLOB_SET.is_match("..\\etc\\passwd"));
        assert!(DANGEROUS_PATH_GLOB_SET.is_match("subdir\\..\\..\\etc\\passwd"));
    }

    #[test]
    fn test_dangerous_patterns_allow_absolute_paths() {
        // Unix absolute paths
        assert!(!DANGEROUS_PATH_GLOB_SET.is_match("/opt/homebrew/bin/uvx"));
        assert!(!DANGEROUS_PATH_GLOB_SET.is_match("/usr/local/bin/node"));
        // Traversal is still rejected inside an absolute path
        assert!(DANGEROUS_PATH_GLOB_SET.is_match("/opt/../etc/passwd"));
    }

    #[test]
    fn test_dangerous_patterns_allow_windows_drive_paths_but_reject_unc() {
        // Windows drive letters
        assert!(!DANGEROUS_PATH_GLOB_SET.is_match("C:\\Windows\\System32"));
        assert!(!DANGEROUS_PATH_GLOB_SET.is_match("D:\\tools\\uvx.exe"));

        // Windows UNC paths
        assert!(DANGEROUS_PATH_GLOB_SET.is_match("\\\\server\\share"));
        assert!(DANGEROUS_PATH_GLOB_SET.is_match("\\\\192.168.1.1\\admin"));
    }

    #[test]
    fn test_dangerous_patterns_allow_legitimate_hidden_files() {
        // Legitimate hidden files and directories should NOT match
        // These start with . but are not path traversal attempts
        assert!(
            !DANGEROUS_PATH_GLOB_SET.is_match(".config"),
            ".config should be allowed (legitimate hidden directory)"
        );
        assert!(
            !DANGEROUS_PATH_GLOB_SET.is_match(".cache"),
            ".cache should be allowed (legitimate hidden directory)"
        );
        assert!(
            !DANGEROUS_PATH_GLOB_SET.is_match(".bashrc"),
            ".bashrc should be allowed (legitimate hidden file)"
        );
        assert!(
            !DANGEROUS_PATH_GLOB_SET.is_match(".ssh/id_rsa"),
            ".ssh/id_rsa should be allowed (legitimate path in hidden directory)"
        );
    }

    #[test]
    fn test_dangerous_patterns_allow_safe_relative_paths() {
        // Safe relative paths should NOT match
        assert!(!DANGEROUS_PATH_GLOB_SET.is_match("myfile.txt"));
        assert!(!DANGEROUS_PATH_GLOB_SET.is_match("subdir/myfile.txt"));
        assert!(!DANGEROUS_PATH_GLOB_SET.is_match("a/b/c/file.txt"));
    }

    #[test]
    fn test_dangerous_patterns_allow_current_directory_simple() {
        // Simple current directory references are safe and should NOT match
        assert!(
            !DANGEROUS_PATH_GLOB_SET.is_match("."),
            ". (current dir) should be allowed"
        );
        assert!(
            !DANGEROUS_PATH_GLOB_SET.is_match("./script.sh"),
            "./script.sh should be allowed"
        );
    }

    fn sample_listed_tool(name: &'static str) -> rmcp::model::Tool {
        rmcp::model::Tool::new_with_raw(name, None, serde_json::Map::new())
    }

    #[test]
    fn complete_list_replaces_removed_tools() {
        let mut cache = ToolListCache::default();
        apply_tool_cache(
            &mut cache,
            &[sample_listed_tool("keep"), sample_listed_tool("drop")],
            true,
            5_000,
        );
        apply_tool_cache(
            &mut cache,
            &[sample_listed_tool("keep"), sample_listed_tool("new")],
            true,
            5_000,
        );
        assert!(cache.tools.contains_key("keep"));
        assert!(cache.tools.contains_key("new"));
        assert!(
            !cache.tools.contains_key("drop"),
            "a complete tools/list must drop tools the peer no longer advertises"
        );
    }

    #[test]
    fn incomplete_list_keeps_existing_tools() {
        let mut cache = ToolListCache::default();
        apply_tool_cache(&mut cache, &[sample_listed_tool("keep")], true, 5_000);
        apply_tool_cache(&mut cache, &[sample_listed_tool("page")], false, 5_000);
        assert!(
            cache.tools.contains_key("keep"),
            "a truncated page must not wipe tools from an earlier complete list"
        );
        assert!(cache.tools.contains_key("page"));
    }

    /// Two disjoint capped `complete=false` pages used to merge without
    /// a bound: `returned=10000 complete=False cached=10000`, then
    /// `returned=10000 complete=False cached=20000` (`cap_exceeded=True`).
    /// The merge must keep incomplete-list semantics and refuse new
    /// names once `max_tools` is reached.
    #[test]
    fn merged_incomplete_lists_do_not_exceed_tool_cache_cap() {
        const CAP: usize = 2;
        let mut cache = ToolListCache::default();
        apply_tool_cache_with_cap(
            &mut cache,
            &[
                listed_deploy_with_header("Region"),
                sample_listed_tool("a1"),
            ],
            false,
            5_000,
            CAP,
        );
        assert_eq!(
            cache.tools.len(),
            CAP,
            "returned={CAP} complete=false cached={}",
            cache.tools.len()
        );

        apply_tool_cache_with_cap(
            &mut cache,
            &[sample_listed_tool("b0"), sample_listed_tool("b1")],
            false,
            5_000,
            CAP,
        );
        assert_eq!(
            cache.tools.len(),
            CAP,
            "two disjoint capped responses must not grow the cache (cached={} cap_exceeded)",
            cache.tools.len()
        );
        assert!(
            cache.tools.contains_key("deploy") && cache.tools.contains_key("a1"),
            "incomplete-list semantics must keep the first capped page"
        );
        assert!(
            !cache.tools.contains_key("b0") && !cache.tools.contains_key("b1"),
            "new names from a second disjoint capped page must be refused at the cap"
        );

        apply_tool_cache_with_cap(
            &mut cache,
            &[listed_deploy_with_header("Zone"), sample_listed_tool("b0")],
            false,
            5_000,
            CAP,
        );
        assert_eq!(cache.tools.len(), CAP);
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone"),
            "a same-name schema refresh must apply even when the cache is at cap"
        );
        assert!(
            !cache.tools.contains_key("b0"),
            "the accompanying new name must still be refused at the cap"
        );
    }

    #[test]
    fn expired_cache_still_dispatches_the_listed_spec() {
        let mut cache = ToolListCache::default();
        apply_tool_cache(&mut cache, &[listed_deploy_with_header("Region")], true, 0);
        let now = Instant::now();
        assert!(
            !list_cache_is_fresh(cache.expires_at, now),
            "ttlMs 0 is immediately stale"
        );
        assert!(
            try_get_cached_spec(&cache, "deploy", now).is_none(),
            "try_get must not serve an expired Region page for Mcp-Param validation"
        );
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Region"),
            "the last listed spec stays in cache.tools for gateway pin via try_all"
        );
    }

    /// `Runtime::get_tool` uses catalog `get`. An expired / `ttlMs: 0`
    /// page must refresh (`list_calls > 0`) instead of returning the
    /// stale Region spec (`expired=True returned=Region-schema
    /// list_calls=0`).
    #[tokio::test]
    async fn expired_catalog_get_refreshes_instead_of_reusing_listed_spec() {
        let list_calls = Arc::new(AtomicU64::new(0));
        let mut cache = ToolListCache::default();
        apply_tool_cache(&mut cache, &[listed_deploy_with_header("Region")], true, 0);
        assert!(
            !list_cache_is_fresh(cache.expires_at, Instant::now()),
            "ttlMs 0 is immediately stale"
        );
        assert!(
            try_get_cached_spec(&cache, "deploy", Instant::now()).is_none(),
            "try_get must not serve the expired Region page"
        );

        let catalog = McpToolCatalog::for_test(
            "srv",
            cache,
            McpClient::Scripted(ScriptedMcpClient {
                list_calls: Arc::clone(&list_calls),
                tools: vec![listed_deploy_with_header("Zone")],
                ttl_ms: 5_000,
            }),
        );

        let tool = catalog
            .get("deploy")
            .await
            .expect("expired get must refresh and return the live spec");
        let parameters = tool.parameters();
        let returned = parameters
            .as_ref()
            .and_then(|parameters| parameters.get("properties"))
            .and_then(|properties| properties.get("region"))
            .and_then(|region| region.get("x-mcp-header"))
            .and_then(Value::as_str)
            .unwrap_or("missing")
            .to_string();
        let calls = list_calls.load(Ordering::SeqCst);
        eprintln!("expired=True returned={returned}-schema list_calls={calls}");
        assert_eq!(
            returned, "Zone",
            "catalog get must not keep the expired Region spec"
        );
        assert!(
            calls >= 1,
            "expired get must call tools/list, list_calls={calls}"
        );
    }

    /// Tools outside `tool_allowlist` must not be listed, looked up, or callable.
    #[tokio::test]
    async fn filtered_catalog_hides_tools_outside_tool_allowlist() {
        let filter = McpToolFilter::Only(Arc::new(HashSet::from(["allowed".to_string()])));
        let catalog = McpToolCatalog::for_test_with_filter(
            "srv",
            ToolListCache::default(),
            McpClient::Scripted(ScriptedMcpClient {
                list_calls: Arc::new(AtomicU64::new(0)),
                tools: vec![sample_listed_tool("allowed"), sample_listed_tool("hidden")],
                ttl_ms: 5_000,
            }),
            filter,
        );

        let listed: Vec<String> = catalog
            .all()
            .await
            .iter()
            .map(|tool| tool.name().to_string())
            .collect();
        assert_eq!(listed, vec!["allowed"]);
        let definitions: Vec<String> = catalog
            .all_definitons()
            .await
            .into_iter()
            .map(|tool| tool.function.name)
            .collect();
        assert_eq!(definitions, vec!["allowed"]);

        assert!(catalog.get("allowed").await.is_some());
        assert!(catalog.get("hidden").await.is_none());
        assert!(catalog.try_get("allowed").is_some());
        assert!(catalog.try_get("hidden").is_none());
        assert!(catalog.try_all().iter().all(|tool| tool.name() != "hidden"));
    }

    #[tokio::test]
    async fn fresh_catalog_get_reuses_the_page_without_list() {
        let list_calls = Arc::new(AtomicU64::new(0));
        let mut cache = ToolListCache::default();
        apply_tool_cache(
            &mut cache,
            &[listed_deploy_with_header("Region")],
            true,
            5_000,
        );
        assert!(
            try_get_cached_spec(&cache, "deploy", Instant::now()).is_some(),
            "fresh page must still validate"
        );

        let catalog = McpToolCatalog::for_test(
            "srv",
            cache,
            McpClient::Scripted(ScriptedMcpClient {
                list_calls: Arc::clone(&list_calls),
                tools: vec![listed_deploy_with_header("Zone")],
                ttl_ms: 5_000,
            }),
        );

        let tool = catalog
            .get("deploy")
            .await
            .expect("fresh get must return the cached spec");
        let parameters = tool.parameters();
        let returned = parameters
            .as_ref()
            .and_then(|parameters| parameters.get("properties"))
            .and_then(|properties| properties.get("region"))
            .and_then(|region| region.get("x-mcp-header"))
            .and_then(Value::as_str)
            .unwrap_or("missing")
            .to_string();
        let calls = list_calls.load(Ordering::SeqCst);
        eprintln!("expired=False returned={returned}-schema list_calls={calls}");
        assert_eq!(returned, "Region", "fresh get must not refresh to Zone");
        assert_eq!(calls, 0, "fresh get must not call tools/list");
    }

    /// After `ttlMs` elapses, `try_get` must not keep Region while a
    /// later list has published Zone (`validated=Region executed=Zone`).
    #[test]
    fn try_get_uses_zone_after_ttl_refresh_not_expired_region() {
        let mut cache = ToolListCache::default();
        apply_tool_cache(
            &mut cache,
            &[listed_deploy_with_header("Region")],
            true,
            5_000,
        );
        let after_expiry = Instant::now() + Duration::from_secs(6);
        assert!(
            try_get_cached_spec(&cache, "deploy", after_expiry).is_none(),
            "expired Region must not validate Mcp-Param-*"
        );
        apply_tool_cache(
            &mut cache,
            &[listed_deploy_with_header("Zone")],
            true,
            5_000,
        );
        assert_eq!(
            try_get_cached_spec(&cache, "deploy", Instant::now()).and_then(x_mcp_header),
            Some("Zone"),
            "validated=Region executed=Zone must not happen after the TTL publish"
        );
    }

    #[tokio::test]
    async fn ttl_wait_wakes_before_the_heartbeat_interval() {
        let mut interval = interval(Duration::from_secs(30));
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        interval.tick().await;
        let started = Instant::now();
        wait_for_heartbeat_or_ttl(
            &mut interval,
            ListCacheExpiry::Until(Instant::now() + Duration::from_millis(20)),
            false,
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "TTL expiry must republish without waiting for the 30s heartbeat"
        );
    }

    #[test]
    fn omitted_or_zero_ttl_is_immediately_stale() {
        let now = Instant::now();
        assert_eq!(
            expires_at_from_ttl_ms(0, now),
            ListCacheExpiry::ImmediatelyStale,
            "ttlMs 0 must not encode as Unscheduled (that waits for the heartbeat)"
        );
        assert_eq!(
            ttl_wait(expires_at_from_ttl_ms(0, now), now, false),
            TtlWait::Immediate,
            "ttl_ms=0 expires_at=None used to take branch=heartbeat"
        );
        assert_eq!(
            ttl_wait(ListCacheExpiry::Unscheduled, now, false),
            TtlWait::Heartbeat,
            "no published page still waits for the heartbeat interval"
        );
        assert!(
            !list_cache_is_fresh(expires_at_from_ttl_ms(0, now), now),
            "omitted or zero ttlMs is immediately stale"
        );
        let later = now + Duration::from_millis(1);
        assert!(list_cache_is_fresh(
            expires_at_from_ttl_ms(5_000, now),
            later
        ));
        assert!(!list_cache_is_fresh(
            expires_at_from_ttl_ms(5_000, now),
            now + Duration::from_secs(6)
        ));
        let elapsed_deadline = now + Duration::from_secs(6);
        assert_eq!(
            ttl_wait(expires_at_from_ttl_ms(5_000, now), elapsed_deadline, false),
            TtlWait::Immediate,
            "an already-elapsed deadline must not wait for the heartbeat"
        );
    }

    #[test]
    fn zero_ttl_refresh_is_bounded_after_the_first_immediate() {
        let now = Instant::now();
        let mut already_refreshed = false;
        let mut immediate_waits = 0;
        let mut heartbeat_waits = 0;
        for _ in 0..10 {
            match ttl_wait(ListCacheExpiry::ImmediatelyStale, now, already_refreshed) {
                TtlWait::Immediate => immediate_waits += 1,
                TtlWait::Heartbeat => heartbeat_waits += 1,
                TtlWait::Until(_) => {}
            }
            already_refreshed = true;
        }
        eprintln!(
            "window_iters=10 immediate_waits={immediate_waits} heartbeat_waits={heartbeat_waits} bounded_by_heartbeat_interval={}",
            immediate_waits == 1 && heartbeat_waits == 9
        );
        assert_eq!(
            immediate_waits, 1,
            "only the first zero-ttl wait may skip the heartbeat"
        );
        assert_eq!(
            heartbeat_waits, 9,
            "later zero-ttl waits must use the heartbeat interval, not a tight loop"
        );
        assert_eq!(
            ttl_wait(ListCacheExpiry::ImmediatelyStale, now, true),
            TtlWait::Heartbeat,
            "after the first immediate refresh, ttlMs 0 is bounded by the heartbeat"
        );
    }

    #[tokio::test]
    async fn zero_ttl_wakes_immediately_not_on_heartbeat() {
        let mut interval = interval(Duration::from_secs(30));
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        interval.tick().await;
        let started = Instant::now();
        wait_for_heartbeat_or_ttl(&mut interval, ListCacheExpiry::ImmediatelyStale, false).await;
        let elapsed = started.elapsed();
        eprintln!(
            "ttl_ms=0 expires_at=ImmediatelyStale branch=immediate elapsed_ms={}",
            elapsed.as_millis()
        );
        assert!(
            elapsed < Duration::from_millis(200),
            "zero ttlMs must refresh now, not after the 30s heartbeat, elapsed_ms={}",
            elapsed.as_millis()
        );
    }

    #[test]
    fn a_zero_ttl_page_makes_the_whole_list_stale() {
        assert_eq!(fold_page_ttl(0, Some(5_000), false), 5_000);
        assert_eq!(fold_page_ttl(5_000, Some(0), true), 0);
        assert_eq!(fold_page_ttl(5_000, None, true), 0);
        assert_eq!(fold_page_ttl(0, None, false), 0);
    }

    fn listed_deploy_with_header(header: &str) -> rmcp::model::Tool {
        let mut schema = serde_json::Map::new();
        schema.insert("type".into(), json!("object"));
        schema.insert(
            "properties".into(),
            json!({
                "region": { "type": "string", "x-mcp-header": header }
            }),
        );
        rmcp::model::Tool::new_with_raw(
            "deploy",
            Some(std::borrow::Cow::Borrowed("deploy a thing")),
            schema,
        )
    }

    fn x_mcp_header(tool: &rmcp::model::Tool) -> Option<&str> {
        tool.input_schema
            .get("properties")
            .and_then(|properties| properties.get("region"))
            .and_then(|region| region.get("x-mcp-header"))
            .and_then(serde_json::Value::as_str)
    }

    /// Catalog TTL / reconnect used to rewrite only `tool_cache`. The
    /// gateway snapshot (and therefore Streamable HTTP) kept `Region`
    /// until a later `tools/list`. Publishing the cache identity change
    /// bumps the snapshot without that intervening list.
    #[test]
    fn catalog_cache_refresh_publishes_schema_identity_change_to_snapshot() {
        use tools::naming::encode_tool_name;

        let snapshot = McpSchemaSnapshot::new();
        let mut cache = ToolListCache::default();
        apply_tool_cache(&mut cache, &[listed_deploy_with_header("Region")], true, 0);
        let changed = apply_listed_catalog_cache(&snapshot, "srv", &cache.tools, true);
        snapshot.bump_if(changed);
        let epoch = snapshot.epoch();
        let exposed = encode_tool_name("srv", "deploy");
        let first = snapshot
            .get(&exposed)
            .expect("snapshot should hold the catalog tool after the first publish");
        assert_eq!(x_mcp_header(&first), Some("Region"));

        apply_tool_cache(&mut cache, &[listed_deploy_with_header("Zone")], true, 0);
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone"),
            "catalog cache after upstream refresh: Zone"
        );
        let still_region = snapshot
            .get(&exposed)
            .expect("snapshot still holds the pre-publish schema");
        assert_eq!(
            x_mcp_header(&still_region),
            Some("Region"),
            "direct call schema after cache-only refresh: Region"
        );

        let changed = apply_listed_catalog_cache(&snapshot, "srv", &cache.tools, true);
        assert!(
            changed,
            "Region → Zone on the same catalog tool must count as a schema change"
        );
        snapshot.bump_if(changed);
        assert!(
            snapshot.epoch() > epoch,
            "catalog cache identity change must bump the snapshot epoch without a gateway tools/list"
        );
        let rewritten = snapshot
            .get(&exposed)
            .expect("snapshot should still hold deploy after the rewrite");
        assert_eq!(x_mcp_header(&rewritten), Some("Zone"));
    }

    /// Concurrent stale-cache refreshes (`ttlMs` 0) each pass
    /// `cache_is_fresh` and fetch independently. Without a generation
    /// check, last-writer-wins lets the slower earlier fetch overwrite
    /// cache and snapshot (`cache=Region snapshot=Region` after Zone
    /// published first).
    #[test]
    fn later_list_generation_is_not_overwritten_by_a_slower_earlier_fetch() {
        use tools::naming::encode_tool_name;

        let snapshot = McpSchemaSnapshot::new();
        let tool_cache = StdRwLock::new(ToolListCache::default());
        let schemas = StdRwLock::new(Some(Arc::clone(&snapshot)));
        let refresh = ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        };

        let gen1 = refresh.next_gen();
        let gen2 = refresh.next_gen();
        refresh.publish_listed(
            gen2,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Zone")],
                replace: true,
                ttl_ms: 0,
            },
        );
        refresh.publish_listed(
            gen1,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Region")],
                replace: true,
                ttl_ms: 0,
            },
        );

        let cache = tool_cache
            .read()
            .expect("list refresh test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone"),
            "cache=Region after Zone published first is the last-writer-wins overwrite"
        );
        drop(cache);

        let exposed = encode_tool_name("srv", "deploy");
        assert_eq!(
            snapshot.get(&exposed).as_ref().and_then(x_mcp_header),
            Some("Zone"),
            "snapshot=Region after Zone published first is the last-writer-wins overwrite"
        );
    }

    /// Old `attach_schema_snapshot`: copy the cache, then apply that
    /// copy without `ListRefresh::publish`. A concurrent listed
    /// publish writes Zone, then attach applies the copied Region →
    /// `cache=Zone snapshot=Region`.
    #[test]
    fn attach_without_publish_lock_can_overwrite_newer_schema() {
        use tools::naming::encode_tool_name;

        let snapshot = McpSchemaSnapshot::new();
        let tool_cache = StdRwLock::new(ToolListCache::default());
        let schemas = StdRwLock::new(None::<Arc<McpSchemaSnapshot>>);
        let refresh = ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        };
        apply_tool_cache(
            &mut tool_cache
                .write()
                .expect("attach race test must write the starting cache"),
            &[listed_deploy_with_header("Region")],
            true,
            0,
        );
        if let Ok(mut slot) = schemas.write() {
            *slot = Some(Arc::clone(&snapshot));
        }
        let copied = tool_cache
            .read()
            .expect("attach race test must copy the cache")
            .tools
            .clone();

        refresh.publish_listed(
            refresh.next_gen(),
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Zone")],
                replace: true,
                ttl_ms: 0,
            },
        );

        let changed = apply_listed_catalog_cache(&snapshot, "srv", &copied, true);
        snapshot.bump_if(changed);

        let cache = tool_cache
            .read()
            .expect("attach race test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone")
        );
        drop(cache);
        let exposed = encode_tool_name("srv", "deploy");
        assert_eq!(
            snapshot.get(&exposed).as_ref().and_then(x_mcp_header),
            Some("Region"),
            "cache=Zone snapshot=Region is the attach-after-publish overwrite"
        );
    }

    #[test]
    fn attach_snapshot_does_not_overwrite_a_newer_listed_publish() {
        use tools::naming::encode_tool_name;

        let snapshot = McpSchemaSnapshot::new();
        let tool_cache = StdRwLock::new(ToolListCache::default());
        let schemas = StdRwLock::new(None::<Arc<McpSchemaSnapshot>>);
        let refresh = ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        };
        apply_tool_cache(
            &mut tool_cache
                .write()
                .expect("attach snapshot test must write the starting cache"),
            &[listed_deploy_with_header("Region")],
            true,
            0,
        );

        refresh.publish_listed(
            refresh.next_gen(),
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Zone")],
                replace: true,
                ttl_ms: 0,
            },
        );
        refresh.attach_snapshot(&snapshot, &schemas, &tool_cache, "srv");

        let cache = tool_cache
            .read()
            .expect("attach snapshot test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone")
        );
        drop(cache);
        let exposed = encode_tool_name("srv", "deploy");
        assert_eq!(
            snapshot.get(&exposed).as_ref().and_then(x_mcp_header),
            Some("Zone"),
            "attach after a Zone publish must not restore Region"
        );
    }

    #[test]
    fn attach_snapshot_and_listed_publish_keep_cache_and_snapshot_aligned() {
        use std::thread;
        use tools::naming::encode_tool_name;

        for iteration in 0..32 {
            let snapshot = McpSchemaSnapshot::new();
            let tool_cache = Arc::new(StdRwLock::new(ToolListCache::default()));
            let schemas = Arc::new(StdRwLock::new(None::<Arc<McpSchemaSnapshot>>));
            let refresh = Arc::new(ListRefresh {
                generation: AtomicU64::new(0),
                published: AtomicU64::new(0),
                publish: StdMutex::new(()),
            });
            apply_tool_cache(
                &mut tool_cache
                    .write()
                    .expect("concurrent attach test must write the starting cache"),
                &[listed_deploy_with_header("Region")],
                true,
                0,
            );

            let attach_refresh = Arc::clone(&refresh);
            let attach_snapshot = Arc::clone(&snapshot);
            let attach_schemas = Arc::clone(&schemas);
            let attach_cache = Arc::clone(&tool_cache);
            let attach = thread::spawn(move || {
                attach_refresh.attach_snapshot(
                    &attach_snapshot,
                    &attach_schemas,
                    &attach_cache,
                    "srv",
                );
            });
            let publish_refresh = Arc::clone(&refresh);
            let publish_cache = Arc::clone(&tool_cache);
            let publish_schemas = Arc::clone(&schemas);
            let publish = thread::spawn(move || {
                publish_refresh.publish_listed(
                    publish_refresh.next_gen(),
                    &ListedPublish {
                        tool_cache: &publish_cache,
                        schemas: &publish_schemas,
                        catalog_name: "srv",
                        tools: &[listed_deploy_with_header("Zone")],
                        replace: true,
                        ttl_ms: 0,
                    },
                );
            });
            attach.join().expect("attach snapshot thread should finish");
            publish.join().expect("listed publish thread should finish");

            let cache_header = tool_cache
                .read()
                .expect("concurrent attach test must read the catalog cache")
                .tools
                .get("deploy")
                .and_then(x_mcp_header)
                .map(ToString::to_string);
            let exposed = encode_tool_name("srv", "deploy");
            let snapshot_header = snapshot
                .get(&exposed)
                .as_ref()
                .and_then(x_mcp_header)
                .map(ToString::to_string);
            if cache_header.as_deref() == Some("Zone") {
                assert_eq!(
                    snapshot_header.as_deref(),
                    Some("Zone"),
                    "iteration {iteration}: cache=Zone snapshot=Region is the attach overwrite"
                );
            }
        }
    }

    /// Comparing against the newest *started* generation drops a
    /// successful fetch when a later one starts and then fails
    /// (`older_success_published=False`, cache stays `old`).
    #[test]
    fn successful_older_refresh_is_not_dropped_when_a_later_fetch_fails() {
        let tool_cache = StdRwLock::new(ToolListCache::default());
        let schemas = StdRwLock::new(None);
        let refresh = ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        };
        refresh.publish_listed(
            refresh.next_gen(),
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("old")],
                replace: true,
                ttl_ms: 0,
            },
        );

        let older_success_gen = refresh.next_gen();
        let _newer_failed_gen = refresh.next_gen();
        refresh.publish_listed(
            older_success_gen,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Zone")],
                replace: true,
                ttl_ms: 0,
            },
        );

        let cache = tool_cache
            .read()
            .expect("list refresh test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone"),
            "older_success_published=False leaves cache_after_newer_failure={{deploy: old}}"
        );
    }

    /// Reported ordering when reconnect reserved *before* listing the
    /// replacement: `reconnect_gen=1`, concurrent `list_tools` reserved
    /// `old_list_gen=2` while still on the old client, old published
    /// first → `reconnect_publish=discarded`, `old_publish=applied`,
    /// `final_client=new final_schema=Region expected_schema=Zone`.
    ///
    /// Production reserves reconnect at the client swap, after that
    /// old-client refresh has already taken its generation.
    #[test]
    fn reconnect_generation_reserved_after_old_client_refresh_keeps_new_schema() {
        use tools::naming::encode_tool_name;

        let snapshot = McpSchemaSnapshot::new();
        let tool_cache = StdRwLock::new(ToolListCache::default());
        let schemas = StdRwLock::new(Some(Arc::clone(&snapshot)));
        let refresh = ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        };

        let old_list_gen = refresh.next_gen();
        let reconnect_gen = refresh.next_gen();
        refresh.publish_listed(
            old_list_gen,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Region")],
                replace: true,
                ttl_ms: 0,
            },
        );
        refresh.publish_listed(
            reconnect_gen,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Zone")],
                replace: true,
                ttl_ms: 0,
            },
        );

        let cache = tool_cache
            .read()
            .expect("reconnect generation test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone"),
            "final_schema=Region after a later reconnect reserve is the reported overwrite"
        );
        drop(cache);
        let exposed = encode_tool_name("srv", "deploy");
        assert_eq!(
            snapshot.get(&exposed).as_ref().and_then(x_mcp_header),
            Some("Zone"),
            "expected_schema=Zone after reconnect reserves at the client swap"
        );
    }

    #[test]
    fn heartbeat_propagates_the_uncached_list_error_not_the_ping_error() {
        assert_eq!(
            heartbeat_after_probes(false, Err("transport closed")),
            Err("transport closed"),
            "when both probes fail, the list/transport error is the one to report"
        );
    }

    #[test]
    fn heartbeat_accepts_an_uncached_list_when_ping_is_absent() {
        assert_eq!(
            heartbeat_after_probes(false, Ok::<(), &str>(())),
            Ok(()),
            "2026-07-28 has no ping; a live uncached tools/list is liveness"
        );
    }

    #[test]
    fn heartbeat_does_not_need_list_when_ping_succeeds() {
        assert_eq!(
            heartbeat_after_probes(true, Err("should be ignored")),
            Ok(()),
            "a successful ping is enough; the fallback must not run"
        );
    }

    #[test]
    fn client_lifecycle_prefers_2026_07_28_with_legacy_fallback() {
        match client_lifecycle() {
            ClientLifecycleMode::Auto {
                preferred_versions,
                legacy_version,
            } => {
                assert_eq!(preferred_versions, vec![ProtocolVersion::V_2026_07_28]);
                assert_eq!(legacy_version, Some(ProtocolVersion::V_2025_03_26));
            }
            other => panic!("expected Auto lifecycle, got {other:?}"),
        }
    }

    /// Await `fetch` without the write lock, then publish `new_value`.
    ///
    /// This is the reconnect publish order: list the new client, then
    /// take `client.write()` only to swap it in.
    async fn fetch_then_publish<T, F, Fut, R>(slot: &RwLock<T>, new_value: T, fetch: F) -> R
    where
        F: FnOnce(&T) -> Fut,
        Fut: std::future::Future<Output = R>,
    {
        let fetched = fetch(&new_value).await;
        *slot.write().await = new_value;
        fetched
    }

    /// Production reconnect lists the new client *before* the write
    /// lock, so a reader succeeds while fetch is still in flight.
    #[tokio::test]
    async fn fetch_then_publish_does_not_hold_write_lock_across_fetch_await() {
        let slot = Arc::new(RwLock::new(0_u32));
        let (fetch_started_tx, fetch_started_rx) = tokio::sync::oneshot::channel();
        let (release_fetch_tx, release_fetch_rx) = tokio::sync::oneshot::channel();
        let slot_writer = Arc::clone(&slot);
        let writer = tokio::spawn(async move {
            fetch_then_publish(&slot_writer, 1_u32, |_| async move {
                fetch_started_tx
                    .send(())
                    .expect("reader is waiting for fetch to start");
                release_fetch_rx
                    .await
                    .expect("test must finish the fetch after the reader succeeds");
                "listed"
            })
            .await
        });
        fetch_started_rx
            .await
            .expect("fetch must start before the reader races");
        let guard = tokio::time::timeout(Duration::from_millis(50), slot.read())
            .await
            .expect("reader must not wait for the fetch await");
        drop(guard);
        release_fetch_tx
            .send(())
            .expect("fetch is waiting to publish");
        assert_eq!(
            writer.await.expect("fetch_then_publish should finish"),
            "listed"
        );
        assert_eq!(*slot.read().await, 1);
    }

    /// Concurrent `list_tools` holds the old client and reserved via
    /// [`ListRefresh::reserve_with_read`]. Reconnect listed the
    /// replacement without reserving, then [`ListRefresh::swap_and_reserve`]
    /// waits for that reader to drain. The old-client Region publish
    /// cannot supersede the new client's Zone
    /// (`final_client=new expected_schema=Zone`).
    ///
    /// The reported reserve-before-list order produced
    /// `reconnect_publish=discarded`, `old_publish=applied`,
    /// `final_schema=Region`.
    #[tokio::test]
    async fn reconnect_generation_reserved_at_swap_beats_old_client_refresh() {
        use tools::naming::encode_tool_name;

        let client = Arc::new(RwLock::new("old"));
        let snapshot = McpSchemaSnapshot::new();
        let tool_cache = Arc::new(StdRwLock::new(ToolListCache::default()));
        let schemas = Arc::new(StdRwLock::new(Some(Arc::clone(&snapshot))));
        let refresh = Arc::new(ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        });

        let (holding_old_tx, holding_old_rx) = tokio::sync::oneshot::channel();
        let (release_old_tx, release_old_rx) = tokio::sync::oneshot::channel();

        let old_client = Arc::clone(&client);
        let old_refresh = Arc::clone(&refresh);
        let old_cache = Arc::clone(&tool_cache);
        let old_schemas = Arc::clone(&schemas);
        let old_list = tokio::spawn(async move {
            let (guard, old_gen) = old_refresh.reserve_with_read(&old_client).await;
            assert_eq!(
                *guard, "old",
                "list_tools must still hold the old client when it reserves"
            );
            holding_old_tx
                .send(())
                .expect("reconnect is waiting for the old-client reader");
            release_old_rx
                .await
                .expect("reconnect listed and is blocked on the write lock");
            drop(guard);
            old_refresh.publish_listed(
                old_gen,
                &ListedPublish {
                    tool_cache: &old_cache,
                    schemas: &old_schemas,
                    catalog_name: "srv",
                    tools: &[listed_deploy_with_header("Region")],
                    replace: true,
                    ttl_ms: 0,
                },
            );
        });

        holding_old_rx
            .await
            .expect("old list_tools must hold the old client before reconnect swaps");

        let rec_client = Arc::clone(&client);
        let rec_refresh = Arc::clone(&refresh);
        let rec_cache = Arc::clone(&tool_cache);
        let rec_schemas = Arc::clone(&schemas);
        let reconnect = tokio::spawn(async move {
            let my_gen = rec_refresh.swap_and_reserve(&rec_client, "new").await;
            rec_refresh.publish_listed(
                my_gen,
                &ListedPublish {
                    tool_cache: &rec_cache,
                    schemas: &rec_schemas,
                    catalog_name: "srv",
                    tools: &[listed_deploy_with_header("Zone")],
                    replace: true,
                    ttl_ms: 0,
                },
            );
        });

        let still_blocked = tokio::time::timeout(Duration::from_millis(50), client.write()).await;
        assert!(
            still_blocked.is_err(),
            "old-client reader must block the reconnect swap until it drains"
        );
        // Do not `client.read()` here. Tokio's `RwLock` is write-preferring:
        // `reconnect` is already queued on `write()`, so a new reader would
        // wait behind it and never send `release_old`.

        release_old_tx
            .send(())
            .expect("reconnect is waiting to swap after the old reader drains");
        old_list
            .await
            .expect("old-client list_tools should finish after release");
        reconnect
            .await
            .expect("reconnect swap_and_reserve should finish after the reader drains");

        assert_eq!(
            *client.read().await,
            "new",
            "final_client=new after the reconnect swap"
        );
        let cache = tool_cache
            .read()
            .expect("reconnect swap test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone"),
            "final_schema=Region expected_schema=Zone is the reported reserve-before-list loss"
        );
        drop(cache);
        let exposed = encode_tool_name("srv", "deploy");
        assert_eq!(
            snapshot.get(&exposed).as_ref().and_then(x_mcp_header),
            Some("Zone"),
            "expected_schema=Zone after reconnect reserves at the client swap"
        );
    }

    /// Reserve-before-read generation order (the reported race):
    /// `list_tools` takes gen 1, then lists the swapped client (`Zone`).
    /// Reconnect's pre-swap page (`Region`) reserved at swap as gen 2
    /// overwrites it (`stale_overwrite=True`, `schema=Region`).
    #[test]
    fn reserve_before_read_lets_reconnect_pre_swap_overwrite_newer_schema() {
        use tools::naming::encode_tool_name;

        let snapshot = McpSchemaSnapshot::new();
        let tool_cache = StdRwLock::new(ToolListCache::default());
        let schemas = StdRwLock::new(Some(Arc::clone(&snapshot)));
        let refresh = ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        };

        let list_gen = refresh.next_gen();
        let reconnect_gen = refresh.next_gen();
        refresh.publish_listed(
            list_gen,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Zone")],
                replace: true,
                ttl_ms: 0,
            },
        );
        refresh.publish_listed(
            reconnect_gen,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Region")],
                replace: true,
                ttl_ms: 0,
            },
        );

        let cache = tool_cache
            .read()
            .expect("reserve-before-read test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Region"),
            "stale_overwrite=True schema=Region when list reserves before the client read"
        );
        drop(cache);
        let exposed = encode_tool_name("srv", "deploy");
        assert_eq!(
            snapshot.get(&exposed).as_ref().and_then(x_mcp_header),
            Some("Region"),
            "stale_overwrite=True also lands on the gateway snapshot"
        );
    }

    /// Production `reserve_with_read` generation order: reconnect's
    /// pre-swap page is gen 1 (`Region`); the queued list reserves
    /// after the swap as gen 2 and publishes `Zone`
    /// (`stale_overwrite=False`).
    #[test]
    fn reserve_after_read_keeps_newer_schema_over_reconnect_pre_swap() {
        use tools::naming::encode_tool_name;

        let snapshot = McpSchemaSnapshot::new();
        let tool_cache = StdRwLock::new(ToolListCache::default());
        let schemas = StdRwLock::new(Some(Arc::clone(&snapshot)));
        let refresh = ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        };

        let reconnect_gen = refresh.next_gen();
        let list_gen = refresh.next_gen();
        refresh.publish_listed(
            reconnect_gen,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Region")],
                replace: true,
                ttl_ms: 0,
            },
        );
        refresh.publish_listed(
            list_gen,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Zone")],
                replace: true,
                ttl_ms: 0,
            },
        );

        let cache = tool_cache
            .read()
            .expect("reserve-after-read test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone"),
            "stale_overwrite=False expected_schema=Zone when list reserves after the client read"
        );
        drop(cache);
        let exposed = encode_tool_name("srv", "deploy");
        assert_eq!(
            snapshot.get(&exposed).as_ref().and_then(x_mcp_header),
            Some("Zone"),
            "expected_schema=Zone after reserve_with_read sorts past the pre-swap page"
        );
    }

    /// A `list_tools` queued behind reconnect's writer must not reserve
    /// until it holds the swapped client. [`ListRefresh::reserve_with_read`]
    /// takes the generation after `client.read()`, so the queued Zone
    /// page sorts after reconnect's pre-swap Region publish.
    #[tokio::test]
    async fn reserve_with_read_after_reconnect_swap_keeps_newer_schema() {
        use tools::naming::encode_tool_name;

        let client = Arc::new(RwLock::new("old"));
        let snapshot = McpSchemaSnapshot::new();
        let tool_cache = Arc::new(StdRwLock::new(ToolListCache::default()));
        let schemas = Arc::new(StdRwLock::new(Some(Arc::clone(&snapshot))));
        let refresh = Arc::new(ListRefresh {
            generation: AtomicU64::new(0),
            published: AtomicU64::new(0),
            publish: StdMutex::new(()),
        });

        let mut write = client.write().await;

        let list_client = Arc::clone(&client);
        let list_refresh = Arc::clone(&refresh);
        let list_cache = Arc::clone(&tool_cache);
        let list_schemas = Arc::clone(&schemas);
        let mut list = tokio::spawn(async move {
            let (guard, my_gen) = list_refresh.reserve_with_read(&list_client).await;
            assert_eq!(
                *guard, "new",
                "queued list_tools must see the swapped client"
            );
            drop(guard);
            list_refresh.publish_listed(
                my_gen,
                &ListedPublish {
                    tool_cache: &list_cache,
                    schemas: &list_schemas,
                    catalog_name: "srv",
                    tools: &[listed_deploy_with_header("Zone")],
                    replace: true,
                    ttl_ms: 0,
                },
            );
        });

        let still_waiting = tokio::time::timeout(Duration::from_millis(50), &mut list).await;
        assert!(
            still_waiting.is_err(),
            "reserve_with_read must wait for the reconnect write lock"
        );

        *write = "new";
        let rec_gen = refresh.next_gen();
        drop(write);

        refresh.publish_listed(
            rec_gen,
            &ListedPublish {
                tool_cache: &tool_cache,
                schemas: &schemas,
                catalog_name: "srv",
                tools: &[listed_deploy_with_header("Region")],
                replace: true,
                ttl_ms: 0,
            },
        );

        list.await
            .expect("queued list_tools should finish after the swap");

        let cache = tool_cache
            .read()
            .expect("reserve_with_read swap test must read the catalog cache");
        assert_eq!(
            cache.tools.get("deploy").and_then(x_mcp_header),
            Some("Zone"),
            "stale_overwrite=False expected_schema=Zone after reserve_with_read"
        );
        drop(cache);
        let exposed = encode_tool_name("srv", "deploy");
        assert_eq!(
            snapshot.get(&exposed).as_ref().and_then(x_mcp_header),
            Some("Zone"),
            "expected_schema=Zone after the queued list reserves past the swap"
        );
    }
}
