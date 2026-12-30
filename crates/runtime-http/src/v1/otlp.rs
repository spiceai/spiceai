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

//! OTLP/HTTP routes: `POST /v1/metrics`, `POST /v1/logs`, `POST /v1/traces` and
//! `POST /v1development/profiles`. The receiver they share with the gRPC services on the
//! Flight port is [`runtime::otlp_receiver`].

use std::sync::Arc;

use axum::{Extension, body::Bytes, http::HeaderMap, response::Response};

use runtime::opentelemetry::Service as MetricsIngestService;
use runtime::opentelemetry_logs::LogsIngestService;
use runtime::opentelemetry_profiles::ProfilesIngestService;
use runtime::opentelemetry_traces::TracesIngestService;
use runtime::otlp_receiver::handle;
pub(crate) use runtime::otlp_receiver::{
    LOGS_PATH, METRICS_PATH, PROFILES_PATH, TRACES_PATH, encode_layer_errors,
};

/// Ingest OTLP metrics over HTTP
///
/// OpenTelemetry Protocol (OTLP/HTTP) metrics receiver. Accepts protobuf or JSON
/// `ExportMetricsServiceRequest` bodies, optionally gzip-compressed, and stores them like the
/// gRPC receiver on the Flight port.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1/metrics",
    operation_id = "post_otlp_metrics",
    tag = "Datasets",
    request_body(
        description = "OTLP ExportMetricsServiceRequest",
        content(
            (Vec<u8> = "application/x-protobuf"),
            (serde_json::Value = "application/json"),
        )
    ),
    responses(
        (status = 200, description = "Export accepted, possibly with partial success"),
        (status = 400, description = "Invalid body, or every data point was rejected"),
        (status = 401, description = "Missing or invalid API key"),
        (status = 403, description = "Write access required"),
        (status = 413, description = "Body too large"),
        (status = 415, description = "Unsupported Content-Type or Content-Encoding"),
        (status = 503, description = "Failed to write to the metrics store; retry the export"),
    )
))]
pub(crate) async fn post_metrics(
    Extension(service): Extension<Arc<MetricsIngestService>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle(service.as_ref(), &headers, body).await
}

/// Ingest OTLP logs over HTTP
///
/// OpenTelemetry Protocol (OTLP/HTTP) logs receiver. Accepts protobuf or JSON
/// `ExportLogsServiceRequest` bodies, optionally gzip-compressed, and stores every log record
/// in the `from: otlp:logs` datasets, like the gRPC receiver on the Flight port.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1/logs",
    operation_id = "post_otlp_logs",
    tag = "Datasets",
    request_body(
        description = "OTLP ExportLogsServiceRequest",
        content(
            (Vec<u8> = "application/x-protobuf"),
            (serde_json::Value = "application/json"),
        )
    ),
    responses(
        (status = 200, description = "Every log record was stored"),
        (status = 400, description = "Invalid body"),
        (status = 401, description = "Missing or invalid API key"),
        (status = 403, description = "Write access required"),
        (status = 413, description = "Body too large"),
        (status = 415, description = "Unsupported Content-Type or Content-Encoding"),
        (status = 501, description = "No dataset stores OpenTelemetry logs (`from: otlp:logs`)"),
        (status = 503, description = "Failed to write to a logs dataset; retry the export"),
    )
))]
pub(crate) async fn post_logs(
    Extension(service): Extension<Arc<LogsIngestService>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle(service.as_ref(), &headers, body).await
}

/// Ingest OTLP traces over HTTP
///
/// OpenTelemetry Protocol (OTLP/HTTP) traces receiver. Accepts protobuf or JSON
/// `ExportTraceServiceRequest` bodies, optionally gzip-compressed, and stores every span in the
/// `from: otlp:traces` datasets, like the gRPC receiver on the Flight port.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1/traces",
    operation_id = "post_otlp_traces",
    tag = "Datasets",
    request_body(
        description = "OTLP ExportTraceServiceRequest",
        content(
            (Vec<u8> = "application/x-protobuf"),
            (serde_json::Value = "application/json"),
        )
    ),
    responses(
        (status = 200, description = "Every span was stored, or the export was a partial success"),
        (status = 400, description = "Invalid body, or every span was rejected"),
        (status = 401, description = "Missing or invalid API key"),
        (status = 403, description = "Write access required"),
        (status = 413, description = "Body too large"),
        (status = 415, description = "Unsupported Content-Type or Content-Encoding"),
        (status = 501, description = "No dataset stores OpenTelemetry traces (`from: otlp:traces`)"),
        (status = 503, description = "Failed to write to a traces dataset; retry the export"),
    )
))]
pub(crate) async fn post_traces(
    Extension(service): Extension<Arc<TracesIngestService>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle(service.as_ref(), &headers, body).await
}

/// Ingest OTLP profiles over HTTP
///
/// OpenTelemetry Protocol (OTLP/HTTP) profiles receiver, for OTLP Profiles development
/// version 1. Accepts protobuf or JSON `ExportProfilesServiceRequest` bodies, optionally
/// gzip-compressed, and stores every sample observation in the `from: otlp:profiles`
/// datasets, like the gRPC receiver on the Flight port. An export declares its development
/// version in the `OTLP-Profiles-Development-Version` header; one without the header is
/// version 1.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1development/profiles",
    operation_id = "post_otlp_profiles",
    tag = "Datasets",
    params(
        ("OTLP-Profiles-Development-Version" = Option<String>, Header, description = "The OTLP Profiles development version of the export. Only `1` is read; an export without the header is version 1."),
    ),
    request_body(
        description = "OTLP ExportProfilesServiceRequest",
        content(
            (Vec<u8> = "application/x-protobuf"),
            (serde_json::Value = "application/json"),
        )
    ),
    responses(
        (status = 200, description = "Every profile was stored, or the export was a partial success"),
        (status = 400, description = "Invalid body, an unsupported development version, or every profile was rejected"),
        (status = 401, description = "Missing or invalid API key"),
        (status = 403, description = "Write access required"),
        (status = 413, description = "Body too large"),
        (status = 415, description = "Unsupported Content-Type or Content-Encoding"),
        (status = 501, description = "No dataset stores OpenTelemetry profiles (`from: otlp:profiles`)"),
        (status = 503, description = "Failed to write to a profiles dataset; retry the export"),
    )
))]
pub(crate) async fn post_profiles(
    Extension(service): Extension<Arc<ProfilesIngestService>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle(service.as_ref(), &headers, body).await
}
