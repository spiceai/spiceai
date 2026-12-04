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

/// Whether the current request may only read: its principal lacks write access,
/// or it has none and comes to an executor from a cluster node other than the
/// scheduler.
pub async fn current_principal_requires_read_only() -> bool {
    let context = RequestContext::current(AsyncMarker::new().await);
    match runtime_auth::AuthRequestContext::auth_principal(context.as_ref()) {
        Some(principal) => !principal_has_write_access(principal),
        None => crate::cluster::peer::is_from_peer_executor(&context),
    }
}

/// Denies an OTLP gRPC export from a read-only API key. The OTLP gRPC services run on the
/// Flight server, outside the HTTP API's write-access route layer, so each export handler
/// calls this before it reads the request. With authentication disabled there is no
/// principal, and the export is allowed.
pub async fn ensure_otlp_grpc_write_access() -> Result<(), tonic::Status> {
    if current_principal_requires_read_only().await {
        return Err(tonic::Status::permission_denied(
            "API key does not allow write access",
        ));
    }
    Ok(())
}
