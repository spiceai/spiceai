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

use std::borrow::Cow;
use std::sync::Arc;

use crate::error::Error;
use app::spicepod::component::runtime::ApiKey;
use axum::http;
use sha2::{Digest, Sha256};

pub type AuthPrincipalRef = Arc<dyn AuthPrincipal + Sync + Send>;

pub trait AuthPrincipal {
    fn username(&self) -> &str; // The username as presented during auth
    fn groups(&self) -> &[&str]; // Group memberships

    /// A stable, opaque identifier for this principal, suitable for use as
    /// a cache namespace key. Returning `None` means the principal is
    /// effectively anonymous and should share the public cache scope.
    ///
    /// The id MUST be:
    /// - **stable** across credential rotation for the same identity (so
    ///   rotating an OIDC token does not invalidate the principal's cache);
    /// - **opaque** — not the bearer token or API key value itself; and
    /// - prefixed with the auth scheme (e.g. `apikey:`, `u2m:`) so two
    ///   schemes that happen to mint the same id never collide.
    ///
    /// The default implementation returns `None`, which is the correct
    /// behavior for anonymous principals. Real principals must override.
    fn stable_id(&self) -> Option<Cow<'_, str>> {
        None
    }

    /// Whether query results computed for this principal may be cached in, and served from, the
    /// results cache that callers without credentials share. Only a principal that reads exactly
    /// what those callers read may say so: the local operator does, as every caller of a runtime
    /// without `runtime.auth` reads every dataset, and the results cache never stores what
    /// differs between callers (`runtime` tables, and functions that are not immutable, such as
    /// `current_user()`). What it owns keeps its `stable_id` scope.
    ///
    /// The default, `false`, keeps the principal's results to itself, which is always safe.
    fn results_cache_is_shared(&self) -> bool {
        false
    }
}
/// The [`AuthPrincipal::username`] of every [`ApiKey`] principal.
pub const API_KEY_USERNAME: &str = "api_key_auth";

/// Whether `principal` is an API key from `runtime.auth.api-key.keys`.
#[must_use]
pub fn is_api_key(principal: &dyn AuthPrincipal) -> bool {
    principal.username() == API_KEY_USERNAME
}

/// How a caller whose credentials do not allow writes gets write access: the end of every
/// refusal it gets.
pub const HOW_TO_WRITE_WITH_A_KEY: &str = "Retry with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`). See https://spiceai.org/docs/api/auth";

/// Whether `principal` may write: it is in the `write` or `read_write` group, as a read-write
/// API key and a verified mTLS client are. The one definition of write access a tool call is
/// authorized against.
#[must_use]
pub fn principal_has_write_access(principal: &AuthPrincipalRef) -> bool {
    principal
        .groups()
        .iter()
        .any(|group| *group == "write" || *group == "read_write")
}

/// The runtime itself, running work the Spicepod configured rather than serving a caller: a
/// worker's scheduled prompt. It has write access, as the operator who configured the work
/// does, so the work may call the read-write tools its model has.
///
/// Work the runtime does with no principal at all may only read through tools, so running as
/// this principal is how such work states that it acts for the operator.
pub struct SystemPrincipal;

impl AuthPrincipal for SystemPrincipal {
    fn username(&self) -> &'static str {
        "spice_system"
    }

    fn groups(&self) -> &[&str] {
        &["read_write"]
    }

    /// Its own identity, never the anonymous one: what the runtime's own work leaves behind for
    /// its caller (the tool steps a model took, kept so a conversation can continue) must not
    /// be restored for an anonymous request.
    fn stable_id(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed("system:spice"))
    }
}

pub trait AuthRequestContext {
    /// Sets the current authentication principal for the request context.
    ///
    /// # Errors
    ///
    /// This function returns an error if the principal cannot be set.
    fn set_auth_principal(
        &self,
        auth_principal: AuthPrincipalRef,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Retrieves the principal information associated with the request.
    ///
    /// Returns `None` if authentication is not set up or has not yet been completed.
    fn auth_principal(&self) -> Option<&AuthPrincipalRef>;
}

pub enum AuthVerdict {
    Allow(AuthPrincipalRef),
    Deny,
}

impl AuthPrincipal for ApiKey {
    fn username(&self) -> &'static str {
        API_KEY_USERNAME
    }

    fn groups(&self) -> &[&str] {
        match self {
            ApiKey::ReadOnly { .. } => &["read"],
            ApiKey::ReadWrite { .. } => &["read_write"],
        }
    }

    /// Stable opaque id derived from the SHA-256 of the API key material,
    /// truncated to 16 bytes (32 hex chars). The key value itself is
    /// never exposed; rotating the key produces a new id (which is the
    /// desired behavior — rotated keys are a different principal).
    ///
    /// Format: `apikey:<32-hex-chars>`.
    fn stable_id(&self) -> Option<Cow<'_, str>> {
        let key_bytes = match self {
            ApiKey::ReadOnly { key } | ApiKey::ReadWrite { key } => key.as_bytes(),
        };
        let digest = Sha256::digest(key_bytes);
        let mut id = String::with_capacity("apikey:".len() + 32);
        id.push_str("apikey:");
        for byte in &digest[..16] {
            id.push(HEX[usize::from(byte >> 4)] as char);
            id.push(HEX[usize::from(byte & 0x0f)] as char);
        }
        Some(Cow::Owned(id))
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

pub trait HttpAuth {
    /// Receive the entire HTTP request object and return a verdict on whether to allow/deny it
    ///
    /// # Errors
    ///
    /// This function will return an error if the validator can't validate the request.
    fn http_verify(&self, request: &http::request::Parts) -> Result<AuthVerdict, Error>;
}

/// A trait for validating Flight basic auth requests.
///
/// This is inspired by the arrow-go Flight basic auth implementation.
/// <https://github.com/apache/arrow-go/blob/55f8b2075e2bee544b2bb4120966297a5a7d4e43/arrow/flight/server_auth.go#L146>
pub trait FlightBasicAuth {
    /// Receive the username/password for Flight basic auth and return the token that should be used on each subsequent request.
    ///
    /// # Errors
    ///
    /// This function will return an error if the validator can't validate the username/password.
    fn validate(&self, username: &str, password: &str) -> Result<String, Error>;

    /// Receive a bearer token and return a verdict on whether it is valid.
    ///
    /// # Errors
    ///
    /// This function will return an error if the validator can't validate the bearer token.
    fn is_valid(&self, bearer_token: &str) -> Result<AuthVerdict, Error>;
}

pub trait GrpcAuth {
    // Receive the entire gRPC request object and return a verdict
    ///
    /// # Errors
    ///
    /// This function will return an error if the validator can't validate the request.
    fn grpc_verify(&self, req: &tonic::Request<()>) -> Result<AuthVerdict, Error>;
}
