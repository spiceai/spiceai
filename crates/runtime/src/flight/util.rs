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
use cache::result::{CacheOutcome, CacheStatus};
use tonic::{
    Response,
    metadata::{Ascii, MetadataValue},
};

use runtime_request_context::{AsyncMarker, Protocol, RequestContext};

use crate::datafusion::request_context_extension::DataFusionContextExtension;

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

pub fn attach_cache_metadata<T>(
    response: &mut Response<T>,
    cache: CacheOutcome,
    context: &RequestContext,
) {
    let results_cache_status = cache.status;
    if let Some(val) = status_to_x_cache_value(results_cache_status) {
        response.metadata_mut().insert("x-cache", val);
    }

    if let Some(val) = status_to_results_cache_value(results_cache_status) {
        response.metadata_mut().insert("results-cache-status", val);
    }

    if let Some(val) = age_metadata_value(cache) {
        response.metadata_mut().insert("age", val);
    }

    // Add Cache-Control response metadata with stale-while-revalidate if configured
    // Access the DataFusion instance to get the pre-parsed cache configuration
    if let Some(df_ext) = context.extension::<DataFusionContextExtension>() {
        let df = df_ext.datafusion();
        if let Some(cache_provider) = df.results_cache_provider()
            && let Some(stale_duration) = cache_provider.stale_while_revalidate_ttl()
        {
            // When serving stale content, set max-age=0 to indicate the response is not fresh
            // The results-cache-status metadata will indicate STALE
            let max_age = if results_cache_status == CacheStatus::CacheStaleWhileRevalidate {
                0
            } else {
                cache_provider.ttl().as_secs()
            };

            let cache_control_value = format!(
                "max-age={}, stale-while-revalidate={}",
                max_age,
                stale_duration.as_secs()
            );

            if let Ok(metadata_value) = cache_control_value.parse() {
                response
                    .metadata_mut()
                    .insert("cache-control", metadata_value);
            } else {
                tracing::warn!(
                    "Failed to parse cache-control metadata value: {}",
                    cache_control_value
                );
            }
        }
    }
}

/// This is the legacy cache header, preserved for backwards compatibility.
fn status_to_x_cache_value(results_cache_status: CacheStatus) -> Option<MetadataValue<Ascii>> {
    match results_cache_status {
        CacheStatus::CacheHit | CacheStatus::CacheStaleWhileRevalidate => {
            "Hit from spiceai".parse().ok()
        }
        CacheStatus::CacheMiss => "Miss from spiceai".parse().ok(),
        CacheStatus::CacheDisabled | CacheStatus::CacheBypass => None,
    }
}

fn status_to_results_cache_value(
    results_cache_status: CacheStatus,
) -> Option<MetadataValue<Ascii>> {
    match results_cache_status {
        CacheStatus::CacheHit => "HIT".parse().ok(),
        CacheStatus::CacheMiss => "MISS".parse().ok(),
        CacheStatus::CacheBypass => "BYPASS".parse().ok(),
        CacheStatus::CacheStaleWhileRevalidate => "STALE".parse().ok(),
        CacheStatus::CacheDisabled => None,
    }
}

/// The `age` metadata of a result served from the cache: whole seconds.
fn age_metadata_value(cache: CacheOutcome) -> Option<MetadataValue<Ascii>> {
    cache.age_header_secs().map(MetadataValue::from)
}

pub(crate) async fn set_flightsql_protocol() {
    let request_context = RequestContext::current(AsyncMarker::new().await);
    request_context.update_protocol(Protocol::FlightSQL);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A query the results cache refuses (e.g. one calling `random()` or
    /// `now()`) reports `CacheDisabled`, which must emit no cache metadata
    /// rather than a misleading HIT/MISS.
    #[test]
    fn disabled_results_cache_emits_no_metadata() {
        assert!(status_to_results_cache_value(CacheStatus::CacheDisabled).is_none());
        assert!(status_to_x_cache_value(CacheStatus::CacheDisabled).is_none());
        assert_eq!(
            status_to_results_cache_value(CacheStatus::CacheHit)
                .expect("HIT")
                .to_str()
                .expect("ascii"),
            "HIT"
        );
    }

    #[test]
    fn age_metadata_is_whole_seconds_on_hit_and_stale_only() {
        let age = |status, millis| {
            age_metadata_value(CacheOutcome {
                status,
                age: Some(std::time::Duration::from_millis(millis)),
            })
            .map(|value| value.to_str().expect("ascii").to_string())
        };
        assert_eq!(age(CacheStatus::CacheHit, 742_900).as_deref(), Some("742"));
        assert_eq!(
            age(CacheStatus::CacheStaleWhileRevalidate, 1_500).as_deref(),
            Some("1")
        );
        assert_eq!(age(CacheStatus::CacheMiss, 1_500), None);
        assert_eq!(age(CacheStatus::CacheBypass, 1_500), None);
        assert_eq!(age(CacheStatus::CacheDisabled, 1_500), None);
    }
}
