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

//! The `model_route_*` metrics: what each route did with each request, per target.

use std::sync::LazyLock;
use std::time::Duration;

use opentelemetry::{
    KeyValue, global,
    metrics::{Counter, Histogram},
};
use telemetry::DURATION_MS_HISTOGRAM_BUCKETS;

/// What happened when a route chose a target for a request: the `outcome` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The target answered.
    Ok,
    /// The target failed before its first output.
    Error,
    /// The target sent no first output within the route's timeout.
    Timeout,
    /// The target's provider refused the request with a rate limit.
    RateLimited,
    /// The route did not try the target: it is not loaded, or it failed too many requests in a
    /// row.
    Skipped,
}

impl Outcome {
    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Timeout => "timeout",
            Self::RateLimited => "rate_limited",
            Self::Skipped => "skipped",
        }
    }
}

// Created on the first routed request, which comes after the runtime installs its meter
// provider.
static REQUESTS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("model_route")
        .u64_counter("model_route_requests")
        .with_description(
            "Requests a route chose a target for, by route (model), target and outcome: ok, error, timeout, rate_limited or skipped.",
        )
        .build()
});

static FIRST_TOKEN_DURATION_MS: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    global::meter("model_route")
        .f64_histogram("model_route_first_token_duration_ms")
        .with_description(
            "Time from a route sending a request to a target until the target's first output, for the requests the target answered.",
        )
        .with_unit("ms")
        .with_boundaries(DURATION_MS_HISTOGRAM_BUCKETS.to_vec())
        .build()
});

pub(crate) fn record(route: &str, target: &str, outcome: Outcome) {
    REQUESTS.add(
        1,
        &[
            KeyValue::new("model", route.to_string()),
            KeyValue::new("target", target.to_string()),
            KeyValue::new("outcome", outcome.label()),
        ],
    );
}

pub(crate) fn record_first_token(route: &str, target: &str, took: Duration) {
    FIRST_TOKEN_DURATION_MS.record(
        took.as_secs_f64() * 1000.0,
        &[
            KeyValue::new("model", route.to_string()),
            KeyValue::new("target", target.to_string()),
        ],
    );
}
