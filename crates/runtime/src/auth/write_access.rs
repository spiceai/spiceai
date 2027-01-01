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

//! Write access for a request's principal, shared by the HTTP, Flight and OTLP gRPC
//! endpoints.

use runtime_auth::AuthPrincipalRef;
use runtime_request_context::{AsyncMarker, RequestContext};

/// Whether `principal` belongs to a group that grants write access (`write` or `read_write`).
pub fn principal_has_write_access(principal: &AuthPrincipalRef) -> bool {
    principal
        .groups()
        .iter()
        .any(|group| *group == "write" || *group == "read_write")
}

/// Whether the request may only read: its principal lacks write access, or it has none and
/// [`crate::cluster::peer::request_without_credentials_is_read_only`] says so. A request
/// without credentials has no principal unless it is the local operator, on a loopback-only
/// listener of a runtime without `runtime.auth` (see `runtime_auth::anonymous`).
pub async fn current_principal_requires_read_only() -> bool {
    let context = RequestContext::current(AsyncMarker::new().await);
    match runtime_auth::AuthRequestContext::auth_principal(context.as_ref()) {
        Some(principal) => !principal_has_write_access(principal),
        None => crate::cluster::peer::request_without_credentials_is_read_only(&context),
    }
}

/// Why the current request may not write, for a route that changes data: a read-only API key,
/// or a request without credentials that may only read
/// ([`crate::cluster::peer::request_without_credentials_is_read_only`]): it is not the local
/// operator's, because it reached Spice over the network or through a proxy. `None` when it
/// may write.
pub async fn write_access_refusal() -> Option<String> {
    let context = RequestContext::current(AsyncMarker::new().await);
    match runtime_auth::AuthRequestContext::auth_principal(context.as_ref()) {
        Some(principal) if principal_has_write_access(principal) => None,
        Some(_) => Some("API key does not allow write access".to_string()),
        None if crate::cluster::peer::request_without_credentials_is_read_only(&context) => {
            Some(runtime_auth::anonymous::write_route_refusal())
        }
        None => None,
    }
}

/// Denies an OTLP gRPC export from a caller without write access. The OTLP gRPC services run on
/// the Flight server, outside the HTTP API's write-access route layer, so the gRPC receiver
/// calls this before it reads a request, and each export handler calls it before it stores
/// one.
pub async fn ensure_otlp_grpc_write_access() -> Result<(), tonic::Status> {
    if let Some(refusal) = write_access_refusal().await {
        return Err(tonic::Status::permission_denied(refusal));
    }
    Ok(())
}
