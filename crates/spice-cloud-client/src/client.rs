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

//! HTTP client for the Spice Cloud API.

use std::time::Duration;

use futures::StreamExt as _;
use reqwest::header::HeaderMap;
use reqwest::{Client, RequestBuilder};
use snafu::ResultExt;

use crate::error::{self, HttpRequestSnafu, Result};
use crate::redirect::same_origin_redirect_policy;
use crate::types::{
    ApiKeysResponse, AuthContext, AuthContextRaw, ContainerImagesResponse, CreateDeploymentRequest,
    CreateProjectRequest, Deployment, DeploymentsResponse, LogsResponse, MetricsResponse,
    OAuthTokenRequest, OAuthTokenResponse, Org, OrgsResponse, Project, ProjectsResponse,
    RegenerateApiKeyRequest, RegenerateApiKeyResponse, RegionsResponse, Secret, SecretsResponse,
    SetSecretRequest, UpdateProjectRequest,
};

const DEFAULT_BASE_URL: &str = "https://api.spice.ai";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_SUCCESS_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Header carrying the organization a management request should act on. Tokens
/// minted for a single org ignore it; the server is the authority on membership.
const ORG_HEADER: &str = "X-Org-Name";

/// Build the underlying HTTP client.
///
/// Both constructors go through here so the settings cannot drift apart — in particular the
/// same-origin redirect policy, which is what keeps a bearer token, and the client secret
/// that `exchange_client_credentials` puts in a request body, from following a `Location`
/// off origin.
fn build_http_client(_base_url: &str, timeout: Duration) -> Result<Client> {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(timeout)
        .https_only(true)
        .redirect(same_origin_redirect_policy())
        .build()
        .context(HttpRequestSnafu)
}

/// HTTP client for the Spice Cloud API.
#[derive(Clone)]
pub struct CloudClient {
    base_url: String,
    client: Client,
    token: Option<String>,
    org: Option<String>,
    api_headers: HeaderMap,
    portal_headers: HeaderMap,
}

#[expect(
    clippy::missing_errors_doc,
    reason = "All public methods return Result with self-describing error types"
)]
impl CloudClient {
    /// Create a new client with the given base URL.
    ///
    /// Use [`Self::with_token`] to set an authentication token, and
    /// [`Self::with_timeout`] to override the default 30-second timeout.
    pub fn new(base_url: &str) -> Result<Self> {
        let client = build_http_client(base_url, DEFAULT_TIMEOUT)?;

        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            client,
            token: None,
            org: None,
            api_headers: HeaderMap::new(),
            portal_headers: HeaderMap::new(),
        })
    }

    #[cfg(test)]
    fn new_allowing_http_for_test(base_url: &str) -> Result<Self> {
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(DEFAULT_TIMEOUT)
            .redirect(same_origin_redirect_policy())
            .build()
            .context(HttpRequestSnafu)?;

        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            client,
            token: None,
            org: None,
            api_headers: HeaderMap::new(),
            portal_headers: HeaderMap::new(),
        })
    }

    /// Create a new client pointing at the default production API.
    pub fn default_url() -> Result<Self> {
        Self::new(DEFAULT_BASE_URL)
    }

    /// Set the bearer token used for authentication.
    #[must_use]
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Set the organization every authenticated request should act on.
    ///
    /// Sent as `X-Org-Name`. Membership is enforced server-side, so this only
    /// states intent — it never grants access the token does not already have.
    #[must_use]
    pub fn with_org(mut self, org: impl Into<String>) -> Self {
        self.org = Some(org.into());
        self
    }

    /// Send `headers` with every request to the Cloud API host.
    #[must_use]
    pub fn with_api_headers(mut self, headers: HeaderMap) -> Self {
        self.api_headers = headers;
        self
    }

    /// Send `headers` with every request to the portal host, which serves
    /// sign-in and identity.
    #[must_use]
    pub fn with_portal_headers(mut self, headers: HeaderMap) -> Self {
        self.portal_headers = headers;
        self
    }

    /// Override the HTTP request timeout (default: 30 s).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP client cannot be rebuilt with the given timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Result<Self> {
        self.client = build_http_client(&self.base_url, timeout)?;
        Ok(self)
    }

    /// Return the configured base URL.
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    // ========================================================================
    // Auth
    // ========================================================================

    /// Returns the base URL for OAuth endpoints by stripping the API host segment.
    /// For example, `https://api.spice.ai` → `https://spice.ai`,
    /// `https://dev-api.spice.ai` → `https://dev.spice.ai`,
    /// and `https://staging.api.spice.ai` → `https://staging.spice.ai`.
    fn oauth_base_url(&self) -> String {
        let Ok(mut url) = reqwest::Url::parse(&self.base_url) else {
            return self.base_url.clone();
        };

        let Some(host) = url.host_str() else {
            return self.base_url.clone();
        };

        let Some(rewritten_host) = oauth_host(host) else {
            return self.base_url.clone();
        };

        if url.set_host(Some(&rewritten_host)).is_err() {
            return self.base_url.clone();
        }

        url.to_string().trim_end_matches('/').to_string()
    }

    /// Exchange `OAuth2` client credentials for an access token.
    pub async fn exchange_client_credentials(
        &self,
        client_id: &str,
        client_secret: &str,
    ) -> Result<OAuthTokenResponse> {
        let url = format!("{}/api/oauth/token", self.oauth_base_url());
        let body = OAuthTokenRequest {
            client_id,
            client_secret,
            grant_type: "client_credentials",
        };
        let response = self
            .client
            .post(&url)
            .headers(self.portal_headers.clone())
            .json(&body)
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response_with_sensitive(response, &[client_secret])
            .await
    }

    /// Get the authentication context for the current token — the identity and
    /// the organization the token itself is bound to.
    ///
    /// Deliberately sends no org context, even when this client has one.
    /// Passing `org_name` turns the call into a *membership* probe ("who am I
    /// in this org"), whose answer echoes the org that was asked about. A
    /// caller comparing that answer against the org it requested would learn
    /// nothing — which is exactly how a credential bound to another
    /// organization could be accepted. Use [`Self::get_auth_context_for_org`]
    /// when a membership probe is what you want.
    pub async fn get_auth_context(&self) -> Result<AuthContext> {
        self.get_auth_context_for_org(None).await
    }

    /// Get the authentication context for `org`, rather than the token's own org.
    ///
    /// The endpoint answers "who am I, in this org" and returns the app API key
    /// for that org's default app, so it doubles as a membership probe. A caller
    /// that is not a member gets a `Forbidden` or `NotFound` error.
    pub async fn get_auth_context_for_org(&self, org: Option<&str>) -> Result<AuthContext> {
        let response = self
            .identity_request(org)
            .send()
            .await
            .context(HttpRequestSnafu)?;

        let raw: AuthContextRaw = self.handle_response(response).await?;
        Ok(raw.into())
    }

    // ========================================================================
    // Organizations
    // ========================================================================

    /// List the organizations the authenticated identity belongs to.
    ///
    /// Returns [`error::Error::NotFound`] when the deployment does not serve the
    /// endpoint; callers that can degrade should treat that as "unknown" rather
    /// than "no orgs".
    pub async fn list_orgs(&self) -> Result<Vec<Org>> {
        let url = format!("{}/v1/orgs", self.base_url);
        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        let orgs: OrgsResponse = self.handle_response(response).await?;
        Ok(orgs.into_orgs())
    }

    // ========================================================================
    // Projects
    // ========================================================================

    /// List all projects visible to the current token.
    ///
    /// Uses `/v1/apps`, which Spice Cloud preserves as a permanent alias of
    /// `/v1/projects` specifically so existing CLI, Terraform, and SDK clients
    /// keep working across the rename. The response envelope differs by path
    /// (`apps` vs `projects`); [`ProjectsResponse`] accepts either, so moving
    /// to the canonical path later is a one-line change.
    pub async fn list_projects(&self) -> Result<Vec<Project>> {
        let url = format!("{}/v1/apps", self.base_url);
        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        let projects: ProjectsResponse = self.handle_response(response).await?;
        Ok(projects.into_projects())
    }

    /// Get a single project by numeric ID.
    pub async fn get_project_by_id(&self, project_id: i64) -> Result<Project> {
        let url = format!("{}/v1/apps/{}", self.base_url, project_id);
        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    /// Create a new project.
    pub async fn create_project(&self, request: &CreateProjectRequest) -> Result<Project> {
        let url = format!("{}/v1/apps", self.base_url);
        let response = self
            .authed(self.client.post(&url))
            .json(request)
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    /// Update an existing project.
    pub async fn update_project(
        &self,
        project_id: i64,
        request: &UpdateProjectRequest,
    ) -> Result<Project> {
        let url = format!("{}/v1/apps/{}", self.base_url, project_id);
        let response = self
            .authed(self.client.put(&url))
            .json(request)
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    /// Delete (soft-delete) a project.
    pub async fn delete_project(&self, project_id: i64) -> Result<()> {
        let url = format!("{}/v1/apps/{}", self.base_url, project_id);
        let response = self
            .authed(self.client.delete(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_empty_response(response).await
    }

    // ========================================================================
    // Deployments
    // ========================================================================

    /// List deployments for a project.
    pub async fn list_deployments(
        &self,
        project_id: i64,
        limit: usize,
        status: Option<&str>,
    ) -> Result<Vec<Deployment>> {
        use std::fmt::Write;

        let mut url = format!(
            "{}/v1/apps/{}/deployments?limit={}",
            self.base_url, project_id, limit
        );
        if let Some(s) = status {
            let _ = write!(url, "&status={s}");
        }

        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        let resp: DeploymentsResponse = self.handle_response(response).await?;
        Ok(resp.deployments)
    }

    /// Create a new deployment.
    pub async fn create_deployment(
        &self,
        project_id: i64,
        request: &CreateDeploymentRequest,
    ) -> Result<Deployment> {
        let url = format!("{}/v1/apps/{}/deployments", self.base_url, project_id);
        let response = self
            .authed(self.client.post(&url))
            .json(request)
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    /// Get deployment logs.
    pub async fn get_deployment_logs(
        &self,
        project_id: i64,
        deployment_id: i64,
        limit: usize,
        since: Option<&str>,
    ) -> Result<LogsResponse> {
        use std::fmt::Write;

        let mut url = format!(
            "{}/v1/apps/{}/deployments/{}/logs?limit={}",
            self.base_url, project_id, deployment_id, limit
        );
        if let Some(s) = since {
            let _ = write!(url, "&since={s}");
        }

        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    // ========================================================================
    // Regions & Images
    // ========================================================================

    /// List available deployment regions.
    pub async fn list_regions(&self, env: Option<&str>) -> Result<RegionsResponse> {
        use std::fmt::Write;

        let mut url = format!("{}/v1/regions", self.base_url);
        if let Some(e) = env {
            let _ = write!(url, "?env={e}");
        }

        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    /// List available container images.
    pub async fn list_container_images(
        &self,
        channel: Option<&str>,
    ) -> Result<ContainerImagesResponse> {
        use std::fmt::Write;

        let mut url = format!("{}/v1/container-images", self.base_url);
        if let Some(c) = channel {
            let _ = write!(url, "?channel={c}");
        }

        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    // ========================================================================
    // Secrets
    // ========================================================================

    /// List secrets for a project.
    pub async fn list_secrets(&self, project_id: i64) -> Result<Vec<Secret>> {
        let url = format!("{}/v1/apps/{}/secrets", self.base_url, project_id);
        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        let resp: SecretsResponse = self.handle_response(response).await?;
        Ok(resp.secrets)
    }

    /// Get a single secret by name.
    pub async fn get_secret(&self, project_id: i64, name: &str) -> Result<Secret> {
        let url = format!("{}/v1/apps/{}/secrets/{}", self.base_url, project_id, name);
        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    /// Create or update a secret.
    pub async fn set_secret(&self, project_id: i64, name: &str, value: &str) -> Result<Secret> {
        let url = format!("{}/v1/apps/{}/secrets", self.base_url, project_id);
        let request = SetSecretRequest {
            name: name.to_string(),
            value: value.to_string(),
        };

        let response = self
            .authed(self.client.post(&url))
            .json(&request)
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response_with_sensitive(response, &[value])
            .await
    }

    /// Delete a secret.
    pub async fn delete_secret(&self, project_id: i64, name: &str) -> Result<()> {
        let url = format!("{}/v1/apps/{}/secrets/{}", self.base_url, project_id, name);
        let response = self
            .authed(self.client.delete(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_empty_response(response).await
    }

    // ========================================================================
    // API Keys
    // ========================================================================

    /// Get API keys for a project.
    pub async fn get_api_keys(&self, project_id: i64) -> Result<ApiKeysResponse> {
        let url = format!("{}/v1/apps/{}/api-keys", self.base_url, project_id);
        let response = self
            .authed(self.client.get(&url))
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    /// Regenerate an API key.
    pub async fn regenerate_api_key(
        &self,
        project_id: i64,
        key_number: u8,
    ) -> Result<RegenerateApiKeyResponse> {
        let url = format!("{}/v1/apps/{}/api-keys", self.base_url, project_id);
        let request = RegenerateApiKeyRequest { key_number };

        let response = self
            .authed(self.client.post(&url))
            .json(&request)
            .send()
            .await
            .context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    // ========================================================================
    // Metrics
    // ========================================================================

    /// Get metrics for a project's instances.
    pub async fn get_project_metrics(
        &self,
        project_id: i64,
        window: Option<&str>,
    ) -> Result<MetricsResponse> {
        let url = format!("{}/v1/apps/{}/metrics", self.base_url, project_id);
        let mut request = self.authed(self.client.get(&url));
        if let Some(w) = window {
            request = request.query(&[("window", w)]);
        }
        let response = request.send().await.context(HttpRequestSnafu)?;

        self.handle_response(response).await
    }

    // ========================================================================
    // Passthrough
    // ========================================================================

    /// Send any Management API request with this client's credential and org,
    /// and return the response whatever its status.
    ///
    /// This backs `spice cloud api`, so a script can reach a route the typed
    /// methods do not cover without ever holding the credential itself.
    /// `path_and_query` must pass [`check_management_path`] and resolve on this
    /// client's own origin, so the bearer token goes only where the typed
    /// methods already send it, and redirects stay same-origin through the
    /// shared client. The credential is redacted from the returned body.
    pub async fn request(
        &self,
        method: reqwest::Method,
        path_and_query: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<RawResponse> {
        let url = self.management_url(path_and_query)?;
        let mut request = self.authed(self.client.request(method, url));
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.context(HttpRequestSnafu)?;
        let status = response.status();
        let version = response.version();
        let headers = response.headers().clone();
        let body = if status.is_success() {
            let body = bounded_response_body(response, MAX_SUCCESS_RESPONSE_BYTES).await?;
            redact_passthrough_body(body, self.token.as_deref())
        } else {
            // The same bound and redaction as every typed method's error body.
            self.sanitized_error_body(response, &[]).await?.into_bytes()
        };

        Ok(RawResponse {
            status,
            version,
            headers,
            body,
        })
    }

    /// Where a passthrough request goes: `path_and_query` under the base URL,
    /// refused unless, once parsed and normalized (`..` and `%2e%2e` segments
    /// included), it is still on the base origin and under its `/v1/`.
    fn management_url(&self, path_and_query: &str) -> Result<reqwest::Url> {
        check_management_path(path_and_query)?;
        let base = reqwest::Url::parse(&self.base_url).map_err(|e| error::Error::InvalidPath {
            message: format!("the Cloud API base URL {} is not a URL: {e}", self.base_url),
        })?;
        let url =
            reqwest::Url::parse(&format!("{}{path_and_query}", self.base_url)).map_err(|e| {
                error::Error::InvalidPath {
                    message: format!("{path_and_query:?} is not a valid path: {e}"),
                }
            })?;
        let prefix = format!("{}/v1/", base.path().trim_end_matches('/'));
        if url.origin() != base.origin() || !url.path().starts_with(&prefix) {
            return error::InvalidPathSnafu {
                message: format!("{path_and_query:?} resolves outside the Management API (/v1/)"),
            }
            .fail();
        }
        Ok(url)
    }

    // ========================================================================
    // Response handling
    // ========================================================================

    async fn handle_response<T: serde::de::DeserializeOwned>(
        &self,
        response: reqwest::Response,
    ) -> Result<T> {
        self.handle_response_with_sensitive(response, &[]).await
    }

    async fn handle_response_with_sensitive<T: serde::de::DeserializeOwned>(
        &self,
        response: reqwest::Response,
        sensitive: &[&str],
    ) -> Result<T> {
        let status = response.status();
        if matches!(status.as_u16(), 200..=202) {
            let body = bounded_response_body(response, MAX_SUCCESS_RESPONSE_BYTES).await?;
            return serde_json::from_slice(&body)
                .map_err(|source| error::Error::JsonParse { source });
        }
        let body = self.sanitized_error_body(response, sensitive).await?;
        match status.as_u16() {
            401 => error::UnauthorizedSnafu {
                message: body_or("invalid or expired token", &body),
            }
            .fail(),
            403 => error::ForbiddenSnafu {
                message: body_or("insufficient permissions", &body),
            }
            .fail(),
            404 => error::NotFoundSnafu {
                message: body_or("resource not found", &body),
            }
            .fail(),
            409 => error::ConflictSnafu {
                message: body_or("conflict", &body),
            }
            .fail(),
            _ => error::ApiSnafu {
                status: status.as_u16(),
                message: body,
            }
            .fail(),
        }
    }

    async fn handle_empty_response(&self, response: reqwest::Response) -> Result<()> {
        self.handle_empty_response_with_sensitive(response, &[])
            .await
    }

    async fn handle_empty_response_with_sensitive(
        &self,
        response: reqwest::Response,
        sensitive: &[&str],
    ) -> Result<()> {
        let status = response.status();
        if matches!(status.as_u16(), 200..=204) {
            let _ = bounded_response_body(response, MAX_SUCCESS_RESPONSE_BYTES).await?;
            return Ok(());
        }
        let body = self.sanitized_error_body(response, sensitive).await?;

        match status.as_u16() {
            401 => error::UnauthorizedSnafu {
                message: body_or("invalid or expired token", &body),
            }
            .fail(),
            403 => error::ForbiddenSnafu {
                message: body_or("insufficient permissions", &body),
            }
            .fail(),
            404 => error::NotFoundSnafu {
                message: body_or("resource not found", &body),
            }
            .fail(),
            409 => error::ConflictSnafu {
                message: body_or("conflict", &body),
            }
            .fail(),
            _ => error::ApiSnafu {
                status: status.as_u16(),
                message: body,
            }
            .fail(),
        }
    }

    fn token_str(&self) -> &str {
        self.token.as_deref().unwrap_or("")
    }

    async fn sanitized_error_body(
        &self,
        response: reqwest::Response,
        sensitive: &[&str],
    ) -> Result<String> {
        let bytes = match bounded_response_body(response, MAX_RESPONSE_BYTES).await {
            Ok(bytes) => bytes,
            // The status is already authoritative. An oversized diagnostic is
            // equivalent to no diagnostic, not a reason to erase a known
            // Unauthorized/Forbidden/NotFound/Conflict classification.
            Err(error::Error::ResponseTooLarge { .. }) => return Ok(String::new()),
            Err(error) => return Err(error),
        };
        let raw = String::from_utf8_lossy(&bytes);
        let mut redacted = redact_response_body(&raw, self.token.as_deref());
        for value in sensitive {
            redacted = redact_response_body(&redacted, Some(value));
        }
        Ok(redacted)
    }

    /// The portal identity request behind [`Self::get_auth_context_for_org`].
    fn identity_request(&self, org: Option<&str>) -> RequestBuilder {
        let url = format!("{}/api/spice-cli/auth", self.oauth_base_url());
        let request = self
            .bearer_and_org(self.client.get(&url))
            .headers(self.portal_headers.clone());
        match org {
            Some(org) => request.query(&[("org_name", org)]),
            None => request,
        }
    }

    /// Prepare a Cloud API request: the bearer token, the org context header
    /// when set, and the configured API headers.
    fn authed(&self, request: RequestBuilder) -> RequestBuilder {
        self.bearer_and_org(request)
            .headers(self.api_headers.clone())
    }

    /// Apply the bearer token and, when set, the org context header.
    ///
    /// An org name that cannot be encoded as a header value surfaces as a
    /// request error at send time rather than being dropped, so a command never
    /// silently runs against the token's default org instead of the requested one.
    fn bearer_and_org(&self, request: RequestBuilder) -> RequestBuilder {
        let request = request.bearer_auth(self.token_str());
        match &self.org {
            Some(org) => request.header(ORG_HEADER, org),
            None => request,
        }
    }
}

/// The response to [`CloudClient::request`], returned for every status.
#[derive(Debug)]
pub struct RawResponse {
    /// The HTTP status.
    pub status: reqwest::StatusCode,
    /// The HTTP version the response came back on.
    pub version: reqwest::Version,
    /// The response headers.
    pub headers: HeaderMap,
    /// The body, with the client's credential redacted. An error body is
    /// bounded and sanitized as for the typed methods, so it can be empty.
    pub body: Vec<u8>,
}

/// Check that `path_and_query` is an origin-relative Management API path: it
/// starts with `/v1/`, and holds no backslash, fragment, whitespace, or
/// control character. [`CloudClient::request`] also checks where it resolves.
///
/// # Errors
///
/// Returns [`error::Error::InvalidPath`] naming what is wrong.
pub fn check_management_path(path_and_query: &str) -> Result<()> {
    let problem = if !path_and_query.starts_with("/v1/") {
        Some("must start with /v1/, the Management API prefix")
    } else if path_and_query.contains('\\') {
        Some("must not contain a backslash")
    } else if path_and_query.contains('#') {
        Some("must not contain a fragment (#)")
    } else if path_and_query
        .chars()
        .any(|c| c.is_control() || c.is_whitespace())
    {
        Some("must not contain whitespace or control characters")
    } else {
        None
    };
    match problem {
        Some(problem) => error::InvalidPathSnafu {
            message: format!("{path_and_query:?} {problem}"),
        }
        .fail(),
        None => Ok(()),
    }
}

/// Redact `sensitive` from a successful passthrough body without disturbing
/// anything else. A raw match is replaced in place. A JSON body is also
/// searched after decoding, because an escape can spell the credential in bytes
/// a raw match does not see; only a body whose decoded form still holds it is
/// re-serialized.
fn redact_passthrough_body(body: Vec<u8>, sensitive: Option<&str>) -> Vec<u8> {
    let Some(sensitive) = sensitive.filter(|value| !value.is_empty()) else {
        return body;
    };
    let body = replace_bytes(&body, sensitive.as_bytes(), b"[REDACTED]");
    let Ok(decoded) = serde_json::from_slice::<serde_json::Value>(&body) else {
        return body;
    };
    let mut redacted = decoded.clone();
    redact_json_strings(&mut redacted, sensitive);
    if redacted == decoded {
        body
    } else {
        serde_json::to_vec(&redacted).unwrap_or_default()
    }
}

/// Replace every occurrence of a non-empty `needle` in `haystack`.
fn replace_bytes(haystack: &[u8], needle: &[u8], replacement: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(haystack.len());
    let mut rest = haystack;
    while let Some(at) = rest
        .windows(needle.len())
        .position(|window| window == needle)
    {
        out.extend_from_slice(&rest[..at]);
        out.extend_from_slice(replacement);
        rest = &rest[at + needle.len()..];
    }
    out.extend_from_slice(rest);
    out
}

async fn bounded_response_body(response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context(HttpRequestSnafu)?;
        if bytes.len().saturating_add(chunk.len()) > limit {
            return error::ResponseTooLargeSnafu { limit }.fail();
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn redact_response_body(body: &str, sensitive: Option<&str>) -> String {
    let Some(sensitive) = sensitive.filter(|value| !value.is_empty()) else {
        return body.to_string();
    };
    let redacted = body.replace(sensitive, "[REDACTED]");
    let Ok(mut json) = serde_json::from_str::<serde_json::Value>(&redacted) else {
        // A malformed document can still carry the credential through JSON
        // escapes that raw replacement cannot recognize. Without a complete
        // parse there is no sound decoding boundary, so discard the peer's
        // diagnostic rather than risk returning recoverable authority bytes.
        return String::new();
    };
    redact_json_strings(&mut json, sensitive);
    serde_json::to_string(&json).unwrap_or(redacted)
}

fn redact_json_strings(value: &mut serde_json::Value, sensitive: &str) {
    match value {
        serde_json::Value::String(value) => *value = value.replace(sensitive, "[REDACTED]"),
        serde_json::Value::Array(values) => {
            for value in values {
                redact_json_strings(value, sensitive);
            }
        }
        serde_json::Value::Object(values) => {
            // Keys carry the credential just as easily as values, and parsing
            // decodes an escaped key back to its literal bytes — so a key the
            // raw replacement above could not match is reconstructed here and
            // would be re-emitted by the serialization that follows.
            let mut redacted = serde_json::Map::with_capacity(values.len());
            for (key, mut value) in std::mem::take(values) {
                redact_json_strings(&mut value, sensitive);
                redacted.insert(key.replace(sensitive, "[REDACTED]"), value);
            }
            *values = redacted;
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

fn body_or<'a>(fallback: &'a str, body: &'a str) -> &'a str {
    if body.trim().is_empty() {
        fallback
    } else {
        body
    }
}

fn oauth_host(host: &str) -> Option<String> {
    let mut labels: Vec<&str> = host.split('.').collect();

    if let Some(api_index) = labels.iter().position(|label| *label == "api") {
        labels.remove(api_index);
    } else {
        let label = labels.iter_mut().find(|label| label.ends_with("-api"))?;
        *label = label.trim_end_matches("-api");
    }

    let rewritten_host = labels.join(".");
    if rewritten_host.is_empty() || labels.iter().any(|label| label.is_empty()) {
        return None;
    }

    Some(rewritten_host)
}

#[cfg(test)]
mod tests {
    use super::{CloudClient, DEFAULT_TIMEOUT, redact_response_body, same_origin_redirect_policy};
    use crate::error;
    use crate::types::{AuthContext, AuthContextApp, AuthContextOrg, AuthContextRaw};

    #[tokio::test]
    async fn an_oversized_error_body_preserves_the_authoritative_status() {
        let body = "x".repeat(super::MAX_RESPONSE_BYTES + 1);
        let stub = crate::test_support::Stub::serve(move |_| {
            format!(
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
        });
        let client = CloudClient::new_allowing_http_for_test(&stub.url(""))
            .expect("construct a loopback client")
            .with_token("secret-token");
        let response = client
            .client
            .get(stub.url("/oversized"))
            .send()
            .await
            .expect("the stub answers");

        let error = client
            .handle_empty_response(response)
            .await
            .expect_err("HTTP 401 is not success");
        assert!(
            matches!(error, error::Error::Unauthorized { .. }),
            "the known status must win over its oversized diagnostic: {error}"
        );
    }

    #[test]
    fn management_error_bodies_redact_raw_and_json_escaped_bearers() {
        let token = "secret-token";
        let raw = redact_response_body("proxy echoed secret-token", Some(token));
        assert!(!raw.contains(token));
        let escaped =
            redact_response_body(r#"{"error":"secret\u002dtoken was rejected"}"#, Some(token));
        assert!(!escaped.contains(token));
        assert!(escaped.contains("[REDACTED]"));
    }

    #[test]
    fn malformed_management_errors_with_authority_are_discarded() {
        let token = "secret-token";
        for malformed in [
            r#"{"error":"secret\u002dtoken was rejected""#,
            "proxy echoed secret-token but never returned JSON",
        ] {
            assert_eq!(
                redact_response_body(malformed, Some(token)),
                "",
                "a malformed peer diagnostic cannot be proven free of escaped authority"
            );
        }
    }

    /// An escaped credential in an object *key* survives the raw replacement,
    /// and parsing decodes it back to the literal token, so serializing the
    /// tree again would publish it.
    #[test]
    fn management_error_bodies_redact_bearers_hidden_in_object_keys() {
        let token = "secret-token";
        for body in [
            // Escaped in the key, so the raw replacement cannot match it.
            r#"{"secret\u002dtoken":"rejected"}"#,
            r#"{"outer":{"secret\u002dtoken":["rejected"]}}"#,
            // Literal in the key, for the path the raw replacement does cover.
            r#"{"secret-token":"rejected"}"#,
        ] {
            let redacted = redact_response_body(body, Some(token));
            assert!(
                !redacted.contains(token),
                "object key leaked the bearer: {redacted}"
            );
            assert!(redacted.contains("[REDACTED]"), "{redacted}");
        }
    }

    /// Both constructors must install the same-origin redirect policy, or a bearer token —
    /// and the client secret `exchange_client_credentials` puts in a request body — could
    /// follow a `Location` off origin.
    ///
    /// `reqwest` exposes no getter for the policy, so its `Client` `Debug` rendering is the
    /// only thing available. Rather than matching the word `reqwest` happens to print
    /// today, each constructed client is compared against a reference built here *with* the
    /// policy, and that reference is checked to still render differently from one left on
    /// the default. A `reqwest` release that rewords or drops the field moves both sides
    /// together and fails the second assertion loudly, instead of leaving the first one
    /// quietly passing on a client that no longer has the policy.
    ///
    /// The comparison pins exactly the two settings `reqwest` 0.13 renders — the redirect
    /// policy and the total timeout. It says nothing about `connect_timeout`, which is not
    /// rendered at all; `https_only`, which is not rendered either, is covered
    /// behaviourally by
    /// [`test_both_constructors_refuse_a_plain_http_origin`] instead.
    ///
    /// What the policy then *does* — refuse a cross-origin hop, follow a same-origin one,
    /// bound the chain — is asserted against a live server in [`crate::redirect`]. Those
    /// tests cannot run through these constructors, for the reason that other test
    /// demonstrates.
    #[test]
    fn test_both_constructors_install_the_same_origin_redirect_policy() {
        /// A builder carrying only the settings `reqwest` renders, minus the redirect
        /// policy, so the comparison isolates it.
        fn reference_builder(timeout: std::time::Duration) -> reqwest::ClientBuilder {
            reqwest::Client::builder().timeout(timeout)
        }

        fn rendering(builder: reqwest::ClientBuilder) -> String {
            format!(
                "{:?}",
                builder.build().expect("reference client should build")
            )
        }

        let with_policy =
            rendering(reference_builder(DEFAULT_TIMEOUT).redirect(same_origin_redirect_policy()));
        assert_ne!(
            with_policy,
            rendering(reference_builder(DEFAULT_TIMEOUT)),
            "reqwest's Debug output no longer distinguishes a custom redirect policy from \
             the default, so this test can no longer detect the regression it exists for"
        );

        let client = CloudClient::new("https://api.spice.ai").expect("client should build");
        assert_eq!(
            format!("{:?}", client.client),
            with_policy,
            "CloudClient::new must install the same-origin redirect policy and the default \
             timeout"
        );

        let retimed_timeout = std::time::Duration::from_secs(5);
        let retimed = client
            .with_timeout(retimed_timeout)
            .expect("client should rebuild with a new timeout");
        assert_eq!(
            format!("{:?}", retimed.client),
            rendering(reference_builder(retimed_timeout).redirect(same_origin_redirect_policy())),
            "CloudClient::with_timeout must preserve the redirect policy while applying the \
             new timeout"
        );
    }

    /// `build_http_client` also sets `https_only(true)`, which `reqwest`'s `Debug` does not
    /// render — so the comparison above cannot see it and it needs asserting by behaviour.
    ///
    /// The stub is a real server that answers `200`, so the refusal cannot be mistaken for
    /// a connection failure: without `https_only` this request would succeed.
    ///
    /// This is also why the redirect-policy behaviour tests live in [`crate::redirect`]
    /// rather than here — a constructed client rejects a plain-HTTP stub before any
    /// redirect is considered.
    #[tokio::test]
    async fn test_both_constructors_refuse_a_plain_http_origin() {
        let reachable = crate::test_support::Stub::serve(|_| crate::test_support::ok_with("ok"));

        let client = CloudClient::new("https://api.spice.ai").expect("client should build");
        let error = client
            .client
            .get(reachable.url("/anything"))
            .send()
            .await
            .expect_err("a plain-http origin must be refused even when it answers");
        assert!(
            !error.is_connect(),
            "the refusal should come from the scheme, not from failing to reach the stub: \
             {error}"
        );

        let retimed = client
            .with_timeout(std::time::Duration::from_secs(5))
            .expect("client should rebuild with a new timeout");
        let _ = retimed
            .client
            .get(reachable.url("/anything"))
            .send()
            .await
            .expect_err("CloudClient::with_timeout must preserve https_only");

        assert!(
            reachable.requests().is_empty(),
            "neither constructor's client should have reached a plain-http origin"
        );
    }

    #[test]
    fn oauth_base_url_rewrites_api_hosts() {
        let cases = [
            ("https://api.spice.ai", "https://spice.ai"),
            ("https://api.spice.ai/", "https://spice.ai"),
            ("https://dev-api.spice.ai", "https://dev.spice.ai"),
            ("https://staging.api.spice.ai", "https://staging.spice.ai"),
        ];

        for (base_url, expected) in cases {
            let client = CloudClient::new(base_url).expect("cloud client should build");
            assert_eq!(client.oauth_base_url(), expected);
        }
    }

    #[test]
    fn oauth_base_url_leaves_non_api_hosts_unchanged() {
        let client = CloudClient::new("https://localhost:8090").expect("cloud client should build");
        assert_eq!(client.oauth_base_url(), "https://localhost:8090");
    }

    #[test]
    fn the_identity_probe_does_not_ask_about_a_particular_org() {
        // `get_auth_context` must report the org the token is *bound to*. If it
        // forwarded this client's org it would become a membership probe whose
        // answer echoes the org asked about, and a caller comparing that answer
        // against its request would accept a credential bound elsewhere.
        let client = CloudClient::new("https://api.spice.ai")
            .expect("cloud client should build")
            .with_token("token")
            .with_org("spicehq");

        let identity = client
            .authed(
                client
                    .client
                    .get(format!("{}/api/spice-cli/auth", client.oauth_base_url())),
            )
            .build()
            .expect("request should build");
        assert!(
            identity
                .url()
                .query()
                .is_none_or(|q| !q.contains("org_name")),
            "the identity probe must not pin an org: {}",
            identity.url()
        );

        // The explicit membership probe still does.
        let membership = client
            .authed(
                client
                    .client
                    .get(format!("{}/api/spice-cli/auth", client.oauth_base_url())),
            )
            .query(&[("org_name", "spicehq")])
            .build()
            .expect("request should build");
        assert!(
            membership
                .url()
                .query()
                .is_some_and(|q| q.contains("org_name=spicehq")),
            "the membership probe must pin the org: {}",
            membership.url()
        );
    }

    #[test]
    fn authed_requests_carry_the_org_header() {
        let client = CloudClient::new("https://api.spice.ai")
            .expect("cloud client should build")
            .with_token("token")
            .with_org("spicehq");

        let request = client
            .authed(client.client.get("https://api.spice.ai/v1/apps"))
            .build()
            .expect("request should build");

        assert_eq!(
            request
                .headers()
                .get(super::ORG_HEADER)
                .and_then(|value| value.to_str().ok()),
            Some("spicehq")
        );
        assert!(
            request
                .headers()
                .contains_key(reqwest::header::AUTHORIZATION)
        );
    }

    /// Every authenticated request must be built through [`CloudClient::authed`],
    /// because that is the only place the org context is attached. A request
    /// that applies the bearer token itself still authenticates, so it fails
    /// nowhere — it just acts on the token's default org, silently targeting the
    /// wrong organization for anyone whose credential reaches more than one.
    #[test]
    fn the_bearer_token_is_only_ever_applied_by_authed() {
        // Split so this assertion does not match its own source text.
        let needle = concat!("bearer_", "auth(");
        let applications = include_str!("client.rs").matches(needle).count();

        assert_eq!(
            applications, 1,
            "`{needle}` must appear exactly once — inside `bearer_and_org`. A new call \
             site means some request carries the token without the org header; build \
             it with `self.authed(self.client.post(&url))` instead."
        );
    }

    #[test]
    fn each_host_gets_only_its_own_configured_headers() {
        let header = |value: &'static str| {
            let mut headers = reqwest::header::HeaderMap::new();
            headers.insert("x-test", reqwest::header::HeaderValue::from_static(value));
            headers
        };
        let client = CloudClient::new("https://api.spice.ai")
            .expect("cloud client should build")
            .with_token("token")
            .with_api_headers(header("api"))
            .with_portal_headers(header("portal"));

        let api = client
            .authed(client.client.get("https://api.spice.ai/v1/apps"))
            .build()
            .expect("request should build");
        let identity = client
            .identity_request(None)
            .build()
            .expect("request should build");

        assert_eq!(
            api.headers()
                .get("x-test")
                .map(reqwest::header::HeaderValue::as_bytes),
            Some(&b"api"[..])
        );
        assert_eq!(identity.url().host_str(), Some("spice.ai"));
        assert_eq!(
            identity
                .headers()
                .get_all("x-test")
                .iter()
                .collect::<Vec<_>>(),
            [&reqwest::header::HeaderValue::from_static("portal")]
        );
    }

    #[test]
    fn authed_requests_omit_the_org_header_when_no_org_is_set() {
        let client = CloudClient::new("https://api.spice.ai")
            .expect("cloud client should build")
            .with_token("token");

        let request = client
            .authed(client.client.get("https://api.spice.ai/v1/apps"))
            .build()
            .expect("request should build");

        assert!(
            !request.headers().contains_key(super::ORG_HEADER),
            "no org context should mean no org header, so the server uses the token's own org"
        );
    }

    #[test]
    fn auth_context_raw_flattens_nested_org_and_app() {
        let raw = AuthContextRaw {
            username: "ada".to_string(),
            email: "ada@example.com".to_string(),
            org: Some(AuthContextOrg {
                name: Some("analytics".to_string()),
            }),
            app: Some(AuthContextApp {
                name: Some("dashboard".to_string()),
                api_key: Some("secret".to_string()),
            }),
        };
        let ctx: AuthContext = raw.into();
        assert_eq!(ctx.org_name, "analytics");
        assert_eq!(ctx.app_name.as_deref(), Some("dashboard"));
        assert_eq!(ctx.app_api_key.as_deref(), Some("secret"));
    }

    #[test]
    fn auth_context_raw_tolerates_missing_org_and_app() {
        let raw: AuthContextRaw =
            serde_json::from_str(r#"{"username":"ada","email":"ada@example.com"}"#)
                .expect("parse minimal auth context");
        let ctx: AuthContext = raw.into();
        assert_eq!(ctx.username, "ada");
        assert_eq!(ctx.org_name, "");
        assert!(ctx.app_name.is_none());
        assert!(ctx.app_api_key.is_none());
    }

    #[test]
    fn auth_context_raw_parses_nested_wire_format() {
        let body = r#"{
            "username": "ada",
            "email": "ada@example.com",
            "org": {"name": "analytics"},
            "app": {"name": "dashboard", "api_key": "secret"}
        }"#;
        let raw: AuthContextRaw = serde_json::from_str(body).expect("parse nested auth context");
        let ctx: AuthContext = raw.into();
        assert_eq!(ctx.org_name, "analytics");
        assert_eq!(ctx.app_name.as_deref(), Some("dashboard"));
        assert_eq!(ctx.app_api_key.as_deref(), Some("secret"));
    }

    fn passthrough_client(stub: &crate::test_support::Stub) -> CloudClient {
        CloudClient::new_allowing_http_for_test(&stub.url(""))
            .expect("construct a loopback client")
            .with_token("secret-token")
            .with_org("acme")
    }

    fn respond(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[tokio::test]
    async fn a_passthrough_request_carries_the_credential_and_org_and_returns_any_status() {
        let stub = crate::test_support::Stub::serve(|_| {
            respond(
                "404 Not Found",
                r#"{"error":"no project 9 for secret-token"}"#,
            )
        });
        let client = passthrough_client(&stub);

        let response = client
            .request(reqwest::Method::GET, "/v1/projects/9?limit=1", None)
            .await
            .expect("a 404 is a response, not an error");

        assert_eq!(response.status, reqwest::StatusCode::NOT_FOUND);
        let body = String::from_utf8(response.body).expect("utf-8 body");
        assert!(
            !body.contains("secret-token"),
            "the credential leaked: {body}"
        );
        assert!(body.contains("[REDACTED]"));

        let requests = stub.requests();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].starts_with("get /v1/projects/9?limit=1 http/1.1"));
        assert!(requests[0].contains("authorization: bearer secret-token"));
        assert!(requests[0].contains("x-org-name: acme"));
    }

    #[tokio::test]
    async fn a_passthrough_body_is_sent_as_json() {
        let stub = crate::test_support::Stub::serve(|_| respond("201 Created", r#"{"id":7}"#));
        let client = passthrough_client(&stub);

        let response = client
            .request(
                reqwest::Method::POST,
                "/v1/projects/9/monitors",
                Some(&serde_json::json!({"name": "drill"})),
            )
            .await
            .expect("the stub answers");

        assert_eq!(response.status, reqwest::StatusCode::CREATED);
        assert_eq!(response.body, br#"{"id":7}"#);
        let requests = stub.requests();
        assert!(requests[0].starts_with("post /v1/projects/9/monitors http/1.1"));
        assert!(requests[0].contains("content-type: application/json"));
    }

    #[tokio::test]
    async fn a_passthrough_path_off_the_management_api_is_refused_before_sending() {
        let stub = crate::test_support::Stub::serve(|_| respond("200 OK", "{}"));
        let client = passthrough_client(&stub);

        for path in [
            "",
            "v1/projects",
            "/projects",
            "/v2/projects",
            "//evil.example/v1/projects",
            "https://evil.example/v1/projects",
            "/v1/../admin",
            "/v1/%2e%2e/admin",
            "/v1\\projects",
            "/v1/projects#x",
            "/v1/projects x",
            "/v1/projects\n",
        ] {
            let error = client
                .request(reqwest::Method::GET, path, None)
                .await
                .expect_err(&format!("{path:?} should be refused"));
            assert!(
                matches!(error, error::Error::InvalidPath { .. }),
                "{path:?} gave {error:?}"
            );
        }
        assert!(
            stub.requests().is_empty(),
            "a refused path reached the server"
        );
    }

    #[test]
    fn a_management_path_must_start_with_v1() {
        super::check_management_path("/v1/projects?limit=5").expect("a plain path passes");
        super::check_management_path("/v1/orgs/acme/secrets").expect("a nested path passes");
        assert!(super::check_management_path("/v1").is_err());
        assert!(super::check_management_path("/api/oauth/token").is_err());
    }

    #[test]
    fn a_passthrough_body_without_the_credential_is_returned_byte_for_byte() {
        let pretty = b"{\n  \"name\": \"app\",\n  \"id\": 1\n}\n".to_vec();
        assert_eq!(
            super::redact_passthrough_body(pretty.clone(), Some("secret-token")),
            pretty
        );
        let text = b"2026-12-19 INFO ready\n".to_vec();
        assert_eq!(
            super::redact_passthrough_body(text.clone(), Some("secret-token")),
            text
        );
        assert_eq!(super::redact_passthrough_body(text.clone(), None), text);
    }

    #[test]
    fn a_passthrough_body_loses_raw_and_json_escaped_credentials() {
        let raw = b"token=secret-token; again secret-token".to_vec();
        assert_eq!(
            super::redact_passthrough_body(raw, Some("secret-token")),
            b"token=[REDACTED]; again [REDACTED]".to_vec()
        );

        // `\u002d` decodes to `-`, so this spells the credential only after parsing.
        let escaped = br#"{"echo":"secret\u002dtoken","secret\u002dtoken":1}"#.to_vec();
        let redacted = super::redact_passthrough_body(escaped, Some("secret-token"));
        let decoded: serde_json::Value =
            serde_json::from_slice(&redacted).expect("still a JSON document");
        assert_eq!(
            decoded,
            serde_json::json!({"echo": "[REDACTED]", "[REDACTED]": 1})
        );
    }
}
