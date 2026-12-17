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

//! OTLP/HTTP routes: `POST /v1/metrics` and `POST /v1/logs`. The receiver they share with the
//! gRPC services on the Flight port is [`runtime::otlp_receiver`].

use std::sync::Arc;

use axum::{Extension, body::Bytes, http::HeaderMap, response::Response};

use runtime::opentelemetry::Service as MetricsIngestService;
use runtime::opentelemetry_logs::LogsIngestService;
use runtime::otlp_receiver::handle;
pub(crate) use runtime::otlp_receiver::{LOGS_PATH, METRICS_PATH, encode_layer_errors};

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
/// in the datasets with `otlp_logs: all`, like the gRPC receiver on the Flight port.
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
        (status = 501, description = "No dataset stores OpenTelemetry logs (`otlp_logs: all`)"),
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
