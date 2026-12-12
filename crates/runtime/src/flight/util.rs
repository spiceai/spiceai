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

use bytes::Bytes;
use cache::result::CacheOutcome;
use tonic::Response;

use runtime_request_context::{AsyncMarker, Protocol, RequestContext};

use crate::datafusion::request_context_extension::attach_results_cache_headers;

/// The trace id as a `FlightInfo.app_metadata` payload:
/// `{"trace_id":"<32 hex characters>"}`.
///
/// `app_metadata` is the one place a Flight SQL JDBC caller can read it — the
/// driver surfaces it as
/// `ArrowFlightJdbcFlightStreamResultSet.getAppMetadata()`, and surfaces
/// neither response metadata nor per-message `app_metadata`. JSON so a second
/// field can be added without breaking a client that already parses this one.
#[must_use]
pub(crate) fn trace_id_app_metadata(trace_id: &str) -> Bytes {
    Bytes::from(serde_json::json!({ "trace_id": trace_id }).to_string())
}

/// Writes what the results cache did into a Flight response's metadata, as
/// HTTP writes it into response headers.
pub fn attach_cache_metadata<T>(
    response: &mut Response<T>,
    cache: CacheOutcome,
    context: &RequestContext,
) {
    attach_results_cache_headers(response.metadata_mut().as_mut(), cache, context);
}

pub(crate) async fn set_flightsql_protocol() {
    let request_context = RequestContext::current(AsyncMarker::new().await);
    request_context.update_protocol(Protocol::FlightSQL);
}
