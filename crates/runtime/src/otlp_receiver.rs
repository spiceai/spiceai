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

//! OTLP receiver shared by OTLP/HTTP (`POST /v1/metrics` (#15060), `POST /v1/logs`,
//! `POST /v1/traces` and `POST /v1development/profiles`, routed by the `runtime-http` crate)
//! and the OTLP gRPC services on the Flight port.
//!
//! Accepts `application/x-protobuf` and `application/json` bodies, optionally
//! `Content-Encoding: gzip`, and hands the decoded export to the same handler as the gRPC
//! receiver on the Flight port. The routes sit on the authenticated HTTP router, so they have
//! the same API key, mTLS and request size limits as every other HTTP write.

use std::io::Read;
use std::marker::PhantomData;
use std::sync::Arc;

use axum::{
    body::{Body, Bytes},
    extract::{MatchedPath, Request},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse, logs_service_server::LogsService,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
    metrics_service_server::MetricsService,
};
use opentelemetry_proto::tonic::collector::profiles::v1development::{
    ExportProfilesServiceRequest, ExportProfilesServiceResponse,
    profiles_service_server::ProfilesService,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse, trace_service_server::TraceService,
};
use prost::Message;
use prost::bytes::Buf;
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::opentelemetry::Service as MetricsIngestService;
use crate::opentelemetry_logs::LogsIngestService;
use crate::opentelemetry_profiles::ProfilesIngestService;
use crate::opentelemetry_traces::TracesIngestService;

/// The OTLP/HTTP metrics route.
pub const METRICS_PATH: &str = "/v1/metrics";
/// The OTLP/HTTP logs route.
pub const LOGS_PATH: &str = "/v1/logs";
/// The OTLP/HTTP traces route.
pub const TRACES_PATH: &str = "/v1/traces";
/// The OTLP/HTTP profiles route. OTLP keeps the signal under `v1development` while its
/// schema can still change incompatibly.
pub const PROFILES_PATH: &str = "/v1development/profiles";

/// Whether `path` is one of the OTLP/HTTP routes.
fn is_otlp_path(path: &str) -> bool {
    path == METRICS_PATH || path == LOGS_PATH || path == TRACES_PATH || path == PROFILES_PATH
}

/// An OTLP signal the HTTP receiver accepts, implemented by the service that ingests it.
pub trait Signal: Send + Sync + 'static {
    type Request: Message + Default + Send + 'static;
    type Response: Message + 'static;
    /// The signal's name in messages, e.g. `metrics`.
    const NAME: &'static str;
    /// The signal's gRPC service name.
    const GRPC_SERVICE: &'static str;
    /// The path of the gRPC service's `Export` method.
    const GRPC_EXPORT_PATH: &'static str;

    /// Refuses an export for what its request headers (gRPC metadata) declare, before any of
    /// its body is read: the message of an `INVALID_ARGUMENT` (400) refusal. Only profiles
    /// declare something, the development version of their format.
    #[must_use]
    fn refusal(_headers: &HeaderMap) -> Option<String> {
        None
    }

    /// Decodes an OTLP protobuf export of this signal, refusing a body of more than
    /// `max_values` protobuf values (see [`MAX_PROTOBUF_VALUES`]). Runs on the blocking pool.
    fn decode_protobuf(body: &[u8], max_values: usize) -> Result<Self::Request, String> {
        decode_protobuf(body, max_values)
    }

    /// Decodes an OTLP JSON export of this signal.
    fn decode_json(body: &[u8]) -> Result<Self::Request, String>;

    /// The OTLP JSON form of a response: camelCase field names, int64 as a string.
    fn response_json(response: &Self::Response) -> serde_json::Value;

    /// Ingests one export, as the gRPC receiver does.
    fn export(
        &self,
        request: Self::Request,
    ) -> impl Future<Output = Result<Self::Response, tonic::Status>> + Send;
}

impl Signal for MetricsIngestService {
    type Request = ExportMetricsServiceRequest;
    type Response = ExportMetricsServiceResponse;
    const NAME: &'static str = "metrics";
    const GRPC_SERVICE: &'static str =
        opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::SERVICE_NAME;
    const GRPC_EXPORT_PATH: &'static str =
        "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export";

    fn decode_json(body: &[u8]) -> Result<Self::Request, String> {
        decode_json(body)
    }

    fn response_json(response: &Self::Response) -> serde_json::Value {
        match &response.partial_success {
            Some(partial) => serde_json::json!({
                "partialSuccess": {
                    "rejectedDataPoints": partial.rejected_data_points.to_string(),
                    "errorMessage": partial.error_message,
                }
            }),
            None => serde_json::json!({}),
        }
    }

    async fn export(&self, request: Self::Request) -> Result<Self::Response, tonic::Status> {
        MetricsService::export(self, tonic::Request::new(request))
            .await
            .map(tonic::Response::into_inner)
    }
}

impl Signal for LogsIngestService {
    type Request = ExportLogsServiceRequest;
    type Response = ExportLogsServiceResponse;
    const NAME: &'static str = "logs";
    const GRPC_SERVICE: &'static str =
        opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::SERVICE_NAME;
    const GRPC_EXPORT_PATH: &'static str =
        "/opentelemetry.proto.collector.logs.v1.LogsService/Export";

    /// A large export's log records decode in parallel (`otlp_logs_decode`) under the same bound
    /// on protobuf values, to the request prost's own decode gives. An export the parallel decode
    /// declines, including one it would read more values of than the bound, decodes
    /// sequentially, which gives the error.
    fn decode_protobuf(body: &[u8], max_values: usize) -> Result<Self::Request, String> {
        match otlp_logs_decode::decode_parallel_within(body, max_values) {
            Some(request) => Ok(request),
            None => decode_protobuf(body, max_values),
        }
    }

    fn decode_json(body: &[u8]) -> Result<Self::Request, String> {
        decode_json_as::<
            opentelemetry_proto_json::tonic::collector::logs::v1::ExportLogsServiceRequest,
            _,
        >(body)
    }

    fn response_json(response: &Self::Response) -> serde_json::Value {
        match &response.partial_success {
            Some(partial) => serde_json::json!({
                "partialSuccess": {
                    "rejectedLogRecords": partial.rejected_log_records.to_string(),
                    "errorMessage": partial.error_message,
                }
            }),
            None => serde_json::json!({}),
        }
    }

    async fn export(&self, request: Self::Request) -> Result<Self::Response, tonic::Status> {
        LogsService::export(self, tonic::Request::new(request))
            .await
            .map(tonic::Response::into_inner)
    }
}

impl Signal for TracesIngestService {
    type Request = ExportTraceServiceRequest;
    type Response = ExportTraceServiceResponse;
    const NAME: &'static str = "traces";
    const GRPC_SERVICE: &'static str =
        opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::SERVICE_NAME;
    const GRPC_EXPORT_PATH: &'static str =
        "/opentelemetry.proto.collector.trace.v1.TraceService/Export";

    fn decode_json(body: &[u8]) -> Result<Self::Request, String> {
        decode_json_as::<
            opentelemetry_proto_json::tonic::collector::trace::v1::ExportTraceServiceRequest,
            _,
        >(body)
    }

    fn response_json(response: &Self::Response) -> serde_json::Value {
        match &response.partial_success {
            Some(partial) => serde_json::json!({
                "partialSuccess": {
                    "rejectedSpans": partial.rejected_spans.to_string(),
                    "errorMessage": partial.error_message,
                }
            }),
            None => serde_json::json!({}),
        }
    }

    async fn export(&self, request: Self::Request) -> Result<Self::Response, tonic::Status> {
        TraceService::export(self, tonic::Request::new(request))
            .await
            .map(tonic::Response::into_inner)
    }
}

impl Signal for ProfilesIngestService {
    type Request = ExportProfilesServiceRequest;
    type Response = ExportProfilesServiceResponse;
    const NAME: &'static str = "profiles";
    const GRPC_SERVICE: &'static str =
        opentelemetry_proto::tonic::collector::profiles::v1development::profiles_service_server::SERVICE_NAME;
    const GRPC_EXPORT_PATH: &'static str =
        "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export";

    fn refusal(headers: &HeaderMap) -> Option<String> {
        crate::opentelemetry_profiles::development_version_refusal(headers)
    }

    /// Decoded by [`otlp_profiles::json`]: the JSON mapping `opentelemetry-proto` generates
    /// for profiles reads neither a 64-bit integer written as a string, an id written in
    /// hexadecimal, nor a message that leaves out a field holding its default, which is how
    /// senders write all three.
    fn decode_json(body: &[u8]) -> Result<Self::Request, String> {
        check_json_value_count(body, MAX_JSON_VALUES)?;
        otlp_profiles::json::decode(body).map_err(|e| format!("Invalid OTLP JSON body: {e}"))
    }

    fn response_json(response: &Self::Response) -> serde_json::Value {
        match &response.partial_success {
            Some(partial) => serde_json::json!({
                "partialSuccess": {
                    "rejectedProfiles": partial.rejected_profiles.to_string(),
                    "errorMessage": partial.error_message,
                }
            }),
            None => serde_json::json!({}),
        }
    }

    async fn export(&self, request: Self::Request) -> Result<Self::Response, tonic::Status> {
        ProfilesService::export(self, tonic::Request::new(request))
            .await
            .map(tonic::Response::into_inner)
    }
}

const PROTOBUF_CONTENT_TYPE: &str = "application/x-protobuf";
const JSON_CONTENT_TYPE: &str = "application/json";

/// Cap on a decompressed body, so a small gzip body cannot expand without bound. Matches the
/// authenticated router's limit on the compressed body.
pub const MAX_DECOMPRESSED_BODY_BYTES: usize = 128 * 1024 * 1024;

/// Most exports decompressed and decoded at once, over HTTP and gRPC. Each can inflate to
/// [`MAX_DECOMPRESSED_BODY_BYTES`], so this bounds the memory they use together; other exports
/// wait for a permit with only the bytes they sent.
const MAX_CONCURRENT_DECODES: usize = 4;

static DECODE_PERMITS: Semaphore = Semaphore::const_new(MAX_CONCURRENT_DECODES);

/// Size of each read from the gzip decoder.
const INFLATE_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    Protobuf,
    Json,
}

fn error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, message.into()).into_response()
}

/// `google.rpc.Status`, the body OTLP/HTTP requires on every 4xx/5xx response. `details` is
/// left out; it is optional.
#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

/// gRPC code for an HTTP error status, for the `code` of a `google.rpc.Status` body.
fn grpc_code_for(status: StatusCode) -> tonic::Code {
    match status {
        StatusCode::BAD_REQUEST | StatusCode::UNSUPPORTED_MEDIA_TYPE => {
            tonic::Code::InvalidArgument
        }
        StatusCode::PAYLOAD_TOO_LARGE | StatusCode::TOO_MANY_REQUESTS => {
            tonic::Code::ResourceExhausted
        }
        StatusCode::SERVICE_UNAVAILABLE => tonic::Code::Unavailable,
        StatusCode::NOT_IMPLEMENTED => tonic::Code::Unimplemented,
        StatusCode::FORBIDDEN => tonic::Code::PermissionDenied,
        StatusCode::UNAUTHORIZED => tonic::Code::Unauthenticated,
        _ => tonic::Code::Internal,
    }
}

/// An error response whose body is a `google.rpc.Status` in the request's encoding, with the
/// matching `Content-Type`, as OTLP/HTTP requires.
fn status_error(
    encoding_kind: Encoding,
    status: StatusCode,
    code: tonic::Code,
    message: impl Into<String>,
) -> Response {
    let rpc_status = RpcStatus {
        code: i32::from(code),
        message: message.into(),
    };
    let (content_type, body) = match encoding_kind {
        Encoding::Protobuf => (PROTOBUF_CONTENT_TYPE, rpc_status.encode_to_vec()),
        Encoding::Json => (
            JSON_CONTENT_TYPE,
            serde_json::json!({ "code": rpc_status.code, "message": rpc_status.message })
                .to_string()
                .into_bytes(),
        ),
    };
    let mut response = (status, body).into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response.extensions_mut().insert(OtlpEncoded);
    response
}

/// Marks a response whose body is already an OTLP message in the request's encoding, so
/// [`encode_layer_errors`] leaves it alone.
#[derive(Debug, Clone, Copy)]
struct OtlpEncoded;

/// Largest error body read back from a layer in front of the route to reuse as the message.
const MAX_LAYER_ERROR_BODY_BYTES: usize = 64 * 1024;

/// Middleware for the OTLP routes that re-encodes errors from the layers in front of the handler
/// (API key auth, the mTLS gate, the body limit, extractor rejections) as a `google.rpc.Status`
/// in the request's encoding, since OTLP/HTTP requires that body on every 4xx/5xx response,
/// including 401 and 403. Other routes, successes, responses the handler already encoded, and
/// requests with an unsupported Content-Type pass through unchanged.
pub async fn encode_layer_errors(req: Request<Body>, next: Next) -> Response {
    let is_otlp = req.extensions().get::<MatchedPath>().map_or_else(
        || is_otlp_path(req.uri().path()),
        |path| is_otlp_path(path.as_str()),
    );
    if !is_otlp {
        return next.run(req).await;
    }
    let encoding_kind = content_encoding(req.headers()).ok();
    let response = next.run(req).await;
    let status = response.status();
    let Some(encoding_kind) = encoding_kind else {
        return response;
    };
    if !(status.is_client_error() || status.is_server_error())
        || response.extensions().get::<OtlpEncoded>().is_some()
    {
        return response;
    }
    let (parts, body) = response.into_parts();
    let message = layer_error_message(body).await.unwrap_or_else(|| {
        status
            .canonical_reason()
            .unwrap_or("Request failed")
            .to_string()
    });
    let mut encoded = status_error(encoding_kind, status, grpc_code_for(status), message);
    // Keep headers such as `WWW-Authenticate`; the body and its type are replaced.
    for (name, value) in &parts.headers {
        if *name != header::CONTENT_TYPE && *name != header::CONTENT_LENGTH {
            encoded.headers_mut().append(name, value.clone());
        }
    }
    encoded
}

/// The message of a layer's error body (see [`crate::http_server::layer_error_text`]).
async fn layer_error_message(body: Body) -> Option<String> {
    let bytes = axum::body::to_bytes(body, MAX_LAYER_ERROR_BODY_BYTES)
        .await
        .ok()?;
    let text = crate::http_server::layer_error_text(&bytes);
    (!text.is_empty()).then_some(text)
}

#[expect(
    clippy::result_large_err,
    reason = "the error is the HTTP response returned to the client as-is"
)]
fn content_encoding(headers: &HeaderMap) -> Result<Encoding, Response> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let mime = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    match mime.as_str() {
        PROTOBUF_CONTENT_TYPE => Ok(Encoding::Protobuf),
        JSON_CONTENT_TYPE => Ok(Encoding::Json),
        _ => Err(error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            format!(
                "Unsupported Content-Type '{content_type}'. Send OTLP data as {PROTOBUF_CONTENT_TYPE} or {JSON_CONTENT_TYPE}."
            ),
        )),
    }
}

/// The body with any `Content-Encoding` removed.
///
/// An error is the HTTP status and message, which the caller encodes for the request.
pub fn decompress(headers: &HeaderMap, body: Bytes) -> Result<Bytes, (StatusCode, String)> {
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    match encoding.as_str() {
        "" | "identity" => Ok(body),
        "gzip" => {
            let mut decoded = Vec::new();
            inflate_gzip(&body, MAX_DECOMPRESSED_BODY_BYTES, &mut decoded)?;
            Ok(Bytes::from(decoded))
        }
        other => Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            format!("Unsupported Content-Encoding '{other}'. Use gzip or no encoding."),
        )),
    }
}

/// Inflates a gzip body into `decoded`, and fails if it inflates to more than `limit` bytes. It
/// reads at most `limit + 1` bytes, and the buffer never grows past that.
///
/// A gzip body is one or more members (RFC 1952), and every member is inflated: a decoder
/// that stops at the end of the first would store part of an export and answer 200.
fn inflate_gzip(
    body: &[u8],
    limit: usize,
    decoded: &mut Vec<u8>,
) -> Result<(), (StatusCode, String)> {
    let max_read = limit.saturating_add(1);
    let mut gzip = flate2::read::MultiGzDecoder::new(body);
    let mut chunk = vec![0; INFLATE_CHUNK_BYTES];
    loop {
        let want = chunk.len().min(max_read.saturating_sub(decoded.len()));
        if want == 0 {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("Decompressed body exceeds the {limit} byte limit."),
            ));
        }
        let read = match gzip.read(&mut chunk[..want]) {
            Ok(0) => return Ok(()),
            Ok(read) => read,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!("Failed to decompress gzip body: {e}"),
                ));
            }
        };
        let needed = decoded.len() + read;
        if needed > decoded.capacity() {
            // Grow geometrically, as `Vec` does, but not past `max_read`.
            let target = decoded
                .capacity()
                .saturating_mul(2)
                .min(max_read)
                .max(needed);
            decoded.reserve_exact(target - decoded.len());
        }
        decoded.extend_from_slice(&chunk[..read]);
    }
}

/// Cap on the JSON values (objects, arrays, strings, numbers, booleans and nulls) in an OTLP JSON
/// body. A value of a few bytes, such as `{}`, decodes to a full message, so the cap bounds the
/// memory a body can decode to.
pub const MAX_JSON_VALUES: usize = 4 * 1024 * 1024;

/// Decodes an OTLP JSON metrics export.
pub fn decode_json(body: &[u8]) -> Result<ExportMetricsServiceRequest, String> {
    check_metric_numbers(body)?;
    decode_json_as::<
        opentelemetry_proto_json::tonic::collector::metrics::v1::ExportMetricsServiceRequest,
        _,
    >(body)
}

/// Rejects a metrics body with a data point or exemplar whose `asInt` or `asDouble` is not a valid
/// number. The `opentelemetry-proto` JSON mapping flattens the value `oneof` into an `Option`, so
/// serde swallows such an error and the point would be stored with no value.
fn check_metric_numbers(body: &[u8]) -> Result<(), String> {
    serde_json::from_slice::<NumberCheck>(body)
        .map(|_| ())
        .map_err(|e| format!("Invalid OTLP JSON body: {e}"))
}

/// An `asInt` value: a JSON integer, or a string holding one, that fits `i64`.
struct JsonInt64;

impl<'de> serde::Deserialize<'de> for JsonInt64 {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IntVisitor;

        impl serde::de::Visitor<'_> for IntVisitor {
            type Value = JsonInt64;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("an `asInt` that is an i64 integer or a string holding one")
            }

            fn visit_i64<E>(self, _: i64) -> Result<JsonInt64, E> {
                Ok(JsonInt64)
            }

            fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<JsonInt64, E> {
                i64::try_from(value)
                    .map(|_| JsonInt64)
                    .map_err(|_| E::custom(format!("`asInt` {value} is out of range for i64")))
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<JsonInt64, E> {
                value
                    .parse::<i64>()
                    .map(|_| JsonInt64)
                    .map_err(|e| E::custom(format!("`asInt` {value:?} is not an i64: {e}")))
            }
        }

        deserializer.deserialize_any(IntVisitor)
    }
}

/// An `asDouble` value: a JSON number, or one of the strings the protobuf JSON mapping uses for
/// `NaN` and the infinities.
struct JsonDouble;

impl<'de> serde::Deserialize<'de> for JsonDouble {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DoubleVisitor;

        impl serde::de::Visitor<'_> for DoubleVisitor {
            type Value = JsonDouble;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str(
                    "an `asDouble` that is a number, \"NaN\", \"Infinity\" or \"-Infinity\"",
                )
            }

            fn visit_f64<E>(self, _: f64) -> Result<JsonDouble, E> {
                Ok(JsonDouble)
            }

            fn visit_i64<E>(self, _: i64) -> Result<JsonDouble, E> {
                Ok(JsonDouble)
            }

            fn visit_u64<E>(self, _: u64) -> Result<JsonDouble, E> {
                Ok(JsonDouble)
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<JsonDouble, E> {
                SpecialDouble::from_json_str(value)
                    .map(|_| JsonDouble)
                    .ok_or_else(|| E::custom(format!("`asDouble` {value:?} is not a number")))
            }
        }

        deserializer.deserialize_any(DoubleVisitor)
    }
}

/// The number fields of a data point or exemplar. Other fields are ignored.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(dead_code, reason = "deserialized only to validate the numbers")]
struct NumberFields {
    as_int: Option<JsonInt64>,
    as_double: Option<JsonDouble>,
    exemplars: Option<Vec<NumberFields>>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(dead_code, reason = "deserialized only to validate the numbers")]
struct PointList {
    data_points: Option<Vec<NumberFields>>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(dead_code, reason = "deserialized only to validate the numbers")]
struct MetricNumbers {
    gauge: Option<PointList>,
    sum: Option<PointList>,
    histogram: Option<PointList>,
    exponential_histogram: Option<PointList>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(dead_code, reason = "deserialized only to validate the numbers")]
struct ScopeNumbers {
    metrics: Option<Vec<MetricNumbers>>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(dead_code, reason = "deserialized only to validate the numbers")]
struct ResourceNumbers {
    scope_metrics: Option<Vec<ScopeNumbers>>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(dead_code, reason = "deserialized only to validate the numbers")]
struct NumberCheck {
    resource_metrics: Option<Vec<ResourceNumbers>>,
}

/// Decodes an OTLP JSON export with its `opentelemetry-proto` 0.33.1 JSON mapping `J`, then
/// re-encodes it to protobuf, which is wire-compatible with the receiver's type `P`.
fn decode_json_as<J, P>(body: &[u8]) -> Result<P, String>
where
    J: serde::de::DeserializeOwned + Message,
    P: Message + Default,
{
    check_json_value_count(body, MAX_JSON_VALUES)?;
    let invalid = |e: &dyn std::fmt::Display| format!("Invalid OTLP JSON body: {e}");
    if !SpecialDouble::may_occur_in(body) {
        let request: J = serde_json::from_slice(body).map_err(|e| invalid(&e))?;
        return P::decode(request.encode_to_vec().as_slice()).map_err(|e| invalid(&e));
    }

    // The JSON mapping types reject `"NaN"` and the infinities in most double fields. Decode
    // finite stand-ins instead, then restore the real values in the encoded protobuf.
    let mut value: serde_json::Value = serde_json::from_slice(body).map_err(|e| invalid(&e))?;
    substitute_special_doubles(&mut value)?;
    let request: J = serde_json::from_value(value).map_err(|e| invalid(&e))?;
    let mut encoded = request.encode_to_vec();
    restore_special_doubles(&mut encoded);
    P::decode(encoded.as_slice()).map_err(|e| invalid(&e))
}

/// A double that the protobuf JSON mapping writes as a string.
#[derive(Clone, Copy)]
enum SpecialDouble {
    Nan,
    PositiveInfinity,
    NegativeInfinity,
}

impl SpecialDouble {
    const ALL: [Self; 3] = [Self::Nan, Self::PositiveInfinity, Self::NegativeInfinity];

    const fn json_str(self) -> &'static str {
        match self {
            Self::Nan => "NaN",
            Self::PositiveInfinity => "Infinity",
            Self::NegativeInfinity => "-Infinity",
        }
    }

    fn from_json_str(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|s| s.json_str() == text)
    }

    fn value(self) -> f64 {
        match self {
            Self::Nan => f64::NAN,
            Self::PositiveInfinity => f64::INFINITY,
            Self::NegativeInfinity => f64::NEG_INFINITY,
        }
    }

    /// A finite double with an unlikely bit pattern that stands in for `self` while decoding.
    fn stand_in(self) -> f64 {
        f64::from_bits(match self {
            Self::Nan => 0x2A7F_5A17_C0DE_0001,
            Self::PositiveInfinity => 0x2A7F_5A17_C0DE_0002,
            Self::NegativeInfinity => 0x2A7F_5A17_C0DE_0003,
        })
    }

    fn from_stand_in_bits(bits: u64) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|s| s.stand_in().to_bits() == bits)
    }

    /// Cheap check that the body has one of the special strings, so other bodies skip the rewrite.
    fn may_occur_in(body: &[u8]) -> bool {
        Self::ALL.into_iter().any(|s| {
            let quoted = format!("\"{}\"", s.json_str());
            body.windows(quoted.len()).any(|w| w == quoted.as_bytes())
        })
    }
}

/// JSON fields that hold a double, or for `explicitBounds` an array of doubles.
const DOUBLE_FIELDS: [&str; 6] = [
    "asDouble",
    "doubleValue",
    "sum",
    "min",
    "max",
    "zeroThreshold",
];
const DOUBLE_ARRAY_FIELD: &str = "explicitBounds";

/// Replaces special-double strings in double fields with their stand-in numbers. Fails if the body
/// already holds a stand-in number, which could not be told apart from a substituted one.
fn substitute_special_doubles(value: &mut serde_json::Value) -> Result<(), String> {
    use serde_json::Value;

    fn replace(value: &mut Value) {
        let special = value.as_str().and_then(SpecialDouble::from_json_str);
        if let Some(number) = special.and_then(|s| serde_json::Number::from_f64(s.stand_in())) {
            *value = Value::Number(number);
        }
    }

    match value {
        Value::Object(map) => {
            for (key, child) in map.iter_mut() {
                // Check the body's own numbers before a stand-in is put in their place.
                substitute_special_doubles(child)?;
                if DOUBLE_FIELDS.contains(&key.as_str()) {
                    replace(child);
                } else if key == DOUBLE_ARRAY_FIELD
                    && let Value::Array(items) = child
                {
                    items.iter_mut().for_each(replace);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                substitute_special_doubles(item)?;
            }
        }
        Value::Number(number) => {
            let reserved = number
                .as_f64()
                .is_some_and(|f| SpecialDouble::from_stand_in_bits(f.to_bits()).is_some());
            if reserved {
                return Err(
                    "Invalid OTLP JSON body: number uses a reserved bit pattern".to_string()
                );
            }
        }
        _ => {}
    }
    Ok(())
}

/// Overwrites each 8-byte stand-in double in `encoded` with the special value it stands for.
/// A protobuf double is 8 little-endian bytes, so the swap keeps the message layout. A stand-in
/// pattern inside a string would break its UTF-8, and decoding then fails.
fn restore_special_doubles(encoded: &mut [u8]) {
    let mut i = 0;
    while let Some(window) = encoded.get(i..i + 8) {
        let bits = u64::from_le_bytes(window.try_into().unwrap_or_default());
        if let Some(special) = SpecialDouble::from_stand_in_bits(bits) {
            encoded[i..i + 8].copy_from_slice(&special.value().to_bits().to_le_bytes());
            i += 8;
        } else {
            i += 1;
        }
    }
}

/// Rejects a JSON body with more than `max` values. The check parses without allocating values.
fn check_json_value_count(body: &[u8], max: usize) -> Result<(), String> {
    use serde::de::DeserializeSeed;

    let mut count = 0;
    let counter = JsonValueCounter {
        count: &mut count,
        max,
    };
    counter
        .deserialize(&mut serde_json::Deserializer::from_slice(body))
        .map_err(|e| format!("Invalid OTLP JSON body: {e}"))
}

/// Counts the JSON values it visits into `count`, and fails past `max`.
struct JsonValueCounter<'a> {
    count: &'a mut usize,
    max: usize,
}

impl JsonValueCounter<'_> {
    fn nested(&mut self) -> JsonValueCounter<'_> {
        JsonValueCounter {
            count: self.count,
            max: self.max,
        }
    }
}

impl<'de> serde::de::DeserializeSeed<'de> for JsonValueCounter<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        *self.count += 1;
        if *self.count > self.max {
            return Err(serde::de::Error::custom(format!(
                "the body has more than {} JSON values; split the export into smaller requests",
                self.max
            )));
        }
        deserializer.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for JsonValueCounter<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element_seed(self.nested())?.is_some() {}
        Ok(())
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        while map.next_key::<serde::de::IgnoredAny>()?.is_some() {
            map.next_value_seed(self.nested())?;
        }
        Ok(())
    }
}

/// Cap on the values `prost` reads from one OTLP protobuf body: each key, number, length, and
/// string or bytes value is one. An empty entry of a repeated message is two values and decodes
/// to a message of up to a few hundred bytes, so the cap holds what one body decodes to under
/// about 1 GiB, as [`MAX_JSON_VALUES`] does for JSON. A string attribute is about 10 values and a
/// packed number is one, so exports above about 13 to 21 MiB of attribute-heavy data, or about 5
/// to 9 MiB of exponential histogram buckets, are refused and must be sent in smaller batches.
pub const MAX_PROTOBUF_VALUES: usize = 4 * 1024 * 1024;

/// Decodes a protobuf body, and fails once `prost` has read more than `max` values from it.
fn decode_protobuf<T: Message + Default>(body: &[u8], max: usize) -> Result<T, String> {
    let mut buf = BoundedReads {
        body,
        reads_left: max,
    };
    let decoded = T::decode(&mut buf);
    if buf.reads_left == 0 && !buf.body.is_empty() {
        return Err(format!(
            "Invalid OTLP protobuf body: the body has more than {max} protobuf values; split the export into smaller requests"
        ));
    }
    decoded.map_err(|e| format!("Invalid OTLP protobuf body: {e}"))
}

/// A protobuf body that reads as empty once `prost` has read `reads_left` values from it, so
/// `prost` stops decoding there, wherever its framing has reached.
struct BoundedReads<'a> {
    body: &'a [u8],
    reads_left: usize,
}

impl Buf for BoundedReads<'_> {
    fn remaining(&self) -> usize {
        if self.reads_left == 0 {
            0
        } else {
            self.body.len()
        }
    }

    fn chunk(&self) -> &[u8] {
        if self.reads_left == 0 { &[] } else { self.body }
    }

    fn advance(&mut self, cnt: usize) {
        self.reads_left = self.reads_left.saturating_sub(1);
        self.body.advance(cnt);
    }

    /// `prost` reads a varint at the end of the body one byte at a time, up to the
    /// `remaining()` it measured before the first byte, so these reads come from the body even
    /// after the cap is reached.
    fn get_u8(&mut self) -> u8 {
        self.reads_left = self.reads_left.saturating_sub(1);
        self.body.get_u8()
    }
}

/// Most bytes of a decode error a sender is answered with. A decoder quotes the value it
/// refuses, which is as long as the sender made it, and an answer must not grow with it.
const MAX_DECODE_ERROR_BYTES: usize = 1024;

/// `message` in at most [`MAX_DECODE_ERROR_BYTES`]: one that is longer is cut at a
/// character boundary and ends with an ellipsis, which counts.
fn bounded_decode_error(mut message: String) -> String {
    const ELLIPSIS: char = '…';
    if message.len() > MAX_DECODE_ERROR_BYTES {
        let mut end = MAX_DECODE_ERROR_BYTES - ELLIPSIS.len_utf8();
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
        message.push(ELLIPSIS);
        // The answer keeps its own bytes, not the memory of the whole message.
        message.shrink_to_fit();
    }
    message
}

pub fn decode<S: Signal>(encoding_kind: Encoding, body: &[u8]) -> Result<S::Request, String> {
    match encoding_kind {
        Encoding::Protobuf => S::decode_protobuf(body, MAX_PROTOBUF_VALUES),
        Encoding::Json => S::decode_json(body),
    }
    .map_err(bounded_decode_error)
}

fn encode_response<S: Signal>(encoding_kind: Encoding, response: &S::Response) -> Response {
    let (content_type, body) = match encoding_kind {
        Encoding::Protobuf => (PROTOBUF_CONTENT_TYPE, response.encode_to_vec()),
        Encoding::Json => (
            JSON_CONTENT_TYPE,
            S::response_json(response).to_string().into_bytes(),
        ),
    };
    let mut response = (StatusCode::OK, body).into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response.extensions_mut().insert(OtlpEncoded);
    response
}

fn status_code_for(code: tonic::Code) -> StatusCode {
    match code {
        tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
        tonic::Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        tonic::Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        tonic::Code::Unimplemented => StatusCode::NOT_IMPLEMENTED,
        tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
        tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// Runs `work` on the blocking pool once `permits` has a free permit. The permit moves into the
/// blocking task, so it stays held until `work` returns, even if the caller is dropped first.
async fn spawn_blocking_with_permit<T, F>(permits: &'static Semaphore, work: F) -> Result<T, String>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let permit = permits.acquire().await.map_err(|e| e.to_string())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(|e| e.to_string())
}

/// Runs `work` on the blocking pool with `permit` held, and hands the permit back with
/// what `work` returned. The blocking task holds the permit from the moment it is handed
/// over until `work` returns, also when the caller is dropped first: work that goes on
/// after its caller is gone is still counted.
fn spawn_blocking_holding<T, F>(
    permit: SemaphorePermit<'static>,
    work: F,
) -> tokio::task::JoinHandle<(SemaphorePermit<'static>, T)>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let returned = work();
        (permit, returned)
    })
}

/// Decompresses and decodes an export, as [`decompress`] and [`decode`] do, on the blocking
/// pool with at most [`MAX_CONCURRENT_DECODES`] at once: a gzip body can inflate to
/// [`MAX_DECOMPRESSED_BODY_BYTES`], and inflating and decoding that much would hold an HTTP
/// runtime thread that also answers `/health`. An error is the HTTP status and message, which
/// the caller encodes for the request.
async fn decode_body<S: Signal>(
    encoding_kind: Encoding,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<S::Request, (StatusCode, String)> {
    let headers = headers.clone();
    spawn_blocking_with_permit(&DECODE_PERMITS, move || {
        let body = decompress(&headers, body)?;
        decode::<S>(encoding_kind, &body).map_err(|message| (StatusCode::BAD_REQUEST, message))
    })
    .await
    .unwrap_or_else(|e| {
        Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to decode the OTLP {} export: {e}", S::NAME),
        ))
    })
}

pub async fn handle<S: Signal>(service: &S, headers: &HeaderMap, body: Bytes) -> Response {
    let encoding_kind = match content_encoding(headers) {
        Ok(kind) => kind,
        Err(resp) => return resp,
    };
    // From here the request's encoding is known, so errors are `google.rpc.Status` bodies.
    // An unsupported Content-Type above has no encoding to answer in and stays plain text.
    if let Some(message) = S::refusal(headers) {
        return status_error(
            encoding_kind,
            StatusCode::BAD_REQUEST,
            tonic::Code::InvalidArgument,
            message,
        );
    }
    let request = match decode_body::<S>(encoding_kind, headers, body).await {
        Ok(request) => request,
        Err((status, message)) => {
            return status_error(encoding_kind, status, grpc_code_for(status), message);
        }
    };
    match service.export(request).await {
        Ok(response) => encode_response::<S>(encoding_kind, &response),
        Err(status) => status_error(
            encoding_kind,
            status_code_for(status.code()),
            status.code(),
            status.message(),
        ),
    }
}

/// tonic's limit on a received message when a service sets none.
const DEFAULT_GRPC_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// Bytes of a gRPC frame before its message: the compression flag and the message length.
const GRPC_FRAME_HEADER_BYTES: usize = 5;

/// Whether `body` is exactly one gRPC frame: a header whose message length covers the rest of the
/// body. A unary call sends one message, and tonic decompresses every further one it is sent.
fn is_one_grpc_frame(body: &[u8]) -> bool {
    let Some(&[_, a, b, c, d]) = body.get(..GRPC_FRAME_HEADER_BYTES) else {
        return false;
    };
    usize::try_from(u32::from_be_bytes([a, b, c, d]))
        .is_ok_and(|len| body.len().checked_sub(GRPC_FRAME_HEADER_BYTES) == Some(len))
}

/// The `grpc-encoding` of a request whose compressed messages are gzip.
const GRPC_ENCODING: &str = "grpc-encoding";

/// Whether `frame`, one gRPC frame, holds a gzip message: its compression flag is set and the
/// request's `grpc-encoding` is gzip.
fn is_gzip_frame(headers: &HeaderMap, frame: &[u8]) -> bool {
    frame.first() == Some(&1)
        && headers
            .get(GRPC_ENCODING)
            .is_some_and(|encoding| encoding.as_bytes() == b"gzip")
}

/// The uncompressed gRPC frame of the gzip message `frame` holds, which may inflate to
/// `limit` bytes.
///
/// tonic inflates a message with a decoder that stops at the end of the first gzip member,
/// on the runtime thread. A message of several members is one export (RFC 1952), so tonic
/// would store part of it and answer `OK`. Every member is inflated here instead, as for an
/// OTLP/HTTP body, and the statuses are tonic's: `RESOURCE_EXHAUSTED` past the limit, and
/// `INTERNAL` for a message that is not gzip.
fn inflate_grpc_frame(frame: &[u8], limit: usize, signal: &str) -> Result<Bytes, tonic::Status> {
    let too_large = || {
        tonic::Status::resource_exhausted(format!(
            "The OTLP {signal} export decompresses to more than the {limit} byte limit"
        ))
    };
    let compressed = frame.get(GRPC_FRAME_HEADER_BYTES..).unwrap_or_default();
    // The frame's header comes first, so the message is inflated in place behind it.
    let mut inflated = vec![0; GRPC_FRAME_HEADER_BYTES];
    inflate_gzip(
        compressed,
        limit.saturating_add(GRPC_FRAME_HEADER_BYTES),
        &mut inflated,
    )
    .map_err(|(status, message)| match status {
        StatusCode::PAYLOAD_TOO_LARGE => too_large(),
        _ => tonic::Status::internal(format!(
            "Failed to decompress the OTLP {signal} export: {message}"
        )),
    })?;
    let length =
        u32::try_from(inflated.len() - GRPC_FRAME_HEADER_BYTES).map_err(|_| too_large())?;
    inflated[1..GRPC_FRAME_HEADER_BYTES].copy_from_slice(&length.to_be_bytes());
    Ok(Bytes::from(inflated))
}

/// The OTLP gRPC receiver of signal `S` on the Flight port. It reads the whole request body and
/// then waits for a decode permit, under which the message is inflated and [`GrpcExport`]
/// decodes it, both on the blocking pool, as the HTTP receiver does. A client that is slow to
/// send holds no permit, and an export that waits holds only the bytes it sent.
pub struct GrpcService<S> {
    inner: Arc<S>,
    max_decoding_message_size: usize,
    permits: &'static Semaphore,
}

impl<S> GrpcService<S> {
    /// A receiver for `inner`. `None` keeps tonic's default message size limit.
    pub fn new(inner: S, max_decoding_message_size: Option<usize>) -> Self {
        Self {
            inner: Arc::new(inner),
            max_decoding_message_size: max_decoding_message_size
                .unwrap_or(DEFAULT_GRPC_MESSAGE_BYTES),
            permits: &DECODE_PERMITS,
        }
    }
}

impl<S> Clone for GrpcService<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            max_decoding_message_size: self.max_decoding_message_size,
            permits: self.permits,
        }
    }
}

impl<S: Signal> tonic::server::NamedService for GrpcService<S> {
    const NAME: &'static str = S::GRPC_SERVICE;
}

impl<S, B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for GrpcService<S>
where
    S: Signal,
    B: tonic::codegen::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = tonic::codegen::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
        let inner = Arc::clone(&self.inner);
        let permits = self.permits;
        let limit = self.max_decoding_message_size;
        Box::pin(async move {
            if request.uri().path() != S::GRPC_EXPORT_PATH {
                return Ok(tonic::Status::unimplemented("").into_http());
            }
            // A caller without write access is refused before anything of its request is
            // read, as the write-access layer of the HTTP routes refuses it first: what it
            // sent is not judged, buffered or decoded.
            if let Err(status) = crate::auth::write_access::ensure_otlp_grpc_write_access().await {
                return Ok(status.into_http());
            }
            if let Some(message) = S::refusal(request.headers()) {
                return Ok(tonic::Status::invalid_argument(message).into_http());
            }
            let (mut parts, body) = request.into_parts();
            let limited = http_body_util::Limited::new(body, limit + GRPC_FRAME_HEADER_BYTES);
            let body = match http_body_util::BodyExt::collect(limited).await {
                Ok(body) => body.to_bytes(),
                Err(e) if e.is::<http_body_util::LengthLimitError>() => {
                    return Ok(tonic::Status::out_of_range(format!(
                        "The OTLP {} export is larger than the {limit} byte limit",
                        S::NAME
                    ))
                    .into_http());
                }
                Err(e) => return Ok(tonic::Status::from_error(e).into_http()),
            };
            if !is_one_grpc_frame(&body) {
                return Ok(tonic::Status::invalid_argument(format!(
                    "An OTLP {} export must hold exactly one message",
                    S::NAME
                ))
                .into_http());
            }
            let permit = match permits.acquire().await {
                Ok(permit) => permit,
                Err(e) => return Ok(tonic::Status::internal(e.to_string()).into_http()),
            };
            let (permit, body) = if is_gzip_frame(&parts.headers, &body) {
                // The blocking task holds the permit and hands it back: a call that is
                // cancelled while its message inflates keeps its permit until that ends,
                // so the inflating that goes on is still counted.
                let inflated = spawn_blocking_holding(permit, move || {
                    inflate_grpc_frame(&body, limit, S::NAME)
                })
                .await;
                match inflated {
                    Ok((permit, Ok(frame))) => {
                        // What tonic is handed is not compressed.
                        parts.headers.remove(GRPC_ENCODING);
                        (permit, frame)
                    }
                    Ok((_, Err(status))) => return Ok(status.into_http()),
                    Err(e) => {
                        return Ok(tonic::Status::internal(format!(
                            "Failed to decompress the OTLP {} export: {e}",
                            S::NAME
                        ))
                        .into_http());
                    }
                }
            } else {
                (permit, body)
            };
            let export = GrpcExport {
                inner,
                permit: Some(permit),
            };
            let mut grpc = tonic::server::Grpc::new(GrpcCodec::<S>(PhantomData))
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                .max_decoding_message_size(limit);
            let request =
                tonic::codegen::http::Request::from_parts(parts, http_body_util::Full::new(body));
            Ok(grpc.unary(export, request).await)
        })
    }
}

/// The `Export` method of a [`GrpcService`]: decodes the message on the blocking pool under the
/// decode permit its call took, releases the permit, then ingests the export.
struct GrpcExport<S> {
    inner: Arc<S>,
    permit: Option<SemaphorePermit<'static>>,
}

impl<S: Signal> tonic::server::UnaryService<Bytes> for GrpcExport<S> {
    type Response = S::Response;
    type Future = tonic::codegen::BoxFuture<tonic::Response<S::Response>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<Bytes>) -> Self::Future {
        let inner = Arc::clone(&self.inner);
        let permit = self.permit.take();
        Box::pin(async move {
            let message = request.into_inner();
            let request = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                decode::<S>(Encoding::Protobuf, &message)
            })
            .await
            .map_err(|e| {
                tonic::Status::internal(format!(
                    "Failed to decode the OTLP {} export: {e}",
                    S::NAME
                ))
            })?
            .map_err(tonic::Status::invalid_argument)?;
            inner.export(request).await.map(tonic::Response::new)
        })
    }
}

/// The codec of a [`GrpcService`]: it hands each message's bytes to [`GrpcExport`] and encodes
/// the protobuf response.
struct GrpcCodec<S>(PhantomData<fn() -> S>);

impl<S: Signal> tonic::codec::Codec for GrpcCodec<S> {
    type Encode = S::Response;
    type Decode = Bytes;
    type Encoder = GrpcEncoder<S::Response>;
    type Decoder = GrpcDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        GrpcEncoder(PhantomData)
    }

    fn decoder(&mut self) -> Self::Decoder {
        GrpcDecoder
    }
}

struct GrpcEncoder<T>(PhantomData<fn() -> T>);

impl<T: Message> tonic::codec::Encoder for GrpcEncoder<T> {
    type Item = T;
    type Error = tonic::Status;

    fn encode(
        &mut self,
        item: T,
        buf: &mut tonic::codec::EncodeBuf<'_>,
    ) -> Result<(), tonic::Status> {
        item.encode(buf)
            .map_err(|e| tonic::Status::internal(e.to_string()))
    }
}

struct GrpcDecoder;

impl tonic::codec::Decoder for GrpcDecoder {
    type Item = Bytes;
    type Error = tonic::Status;

    fn decode(
        &mut self,
        buf: &mut tonic::codec::DecodeBuf<'_>,
    ) -> Result<Option<Bytes>, tonic::Status> {
        Ok(Some(buf.copy_to_bytes(buf.remaining())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::opentelemetry_traces::tests::local_operator;
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    fn json_body() -> &'static str {
        r#"{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"spiced"}}]},
            "scopeMetrics":[{"scope":{"name":"runtime"},"metrics":[{"name":"http.server.requests","unit":"{request}",
            "sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"timeUnixNano":"1700000000000000000",
            "asInt":"42","attributes":[{"key":"route","value":{"stringValue":"/a"}}]}]}}]}]}]}"#
    }

    fn headers(content_type: &str, encoding: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_str(content_type).expect("header"),
        );
        if let Some(encoding) = encoding {
            headers.insert(
                header::CONTENT_ENCODING,
                HeaderValue::from_str(encoding).expect("header"),
            );
        }
        headers
    }

    #[test]
    fn json_body_decodes_every_field_including_string_int64s() {
        let request = decode_json(json_body().as_bytes()).expect("decodes");
        let metric = &request.resource_metrics[0].scope_metrics[0].metrics[0];
        assert_eq!(metric.name, "http.server.requests");
        assert_eq!(metric.unit, "{request}");
        let Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum)) = &metric.data
        else {
            panic!("expected a sum");
        };
        assert_eq!(sum.aggregation_temporality, 2);
        assert!(sum.is_monotonic);
        let point = &sum.data_points[0];
        assert_eq!(point.time_unix_nano, 1_700_000_000_000_000_000);
        assert_eq!(
            point.value,
            Some(opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsInt(42))
        );
        assert_eq!(point.attributes[0].key, "route");
    }

    #[test]
    fn invalid_metric_numbers_are_rejected() {
        let body = |point: &str| {
            format!(
                r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"name":"m","gauge":{{"dataPoints":[{point}]}}}}]}}]}}]}}"#
            )
        };
        for point in [
            r#"{"asInt":"abc"}"#,
            r#"{"asInt":"1.5"}"#,
            r#"{"asInt":"9223372036854775808"}"#,
            r#"{"asInt":9223372036854775808}"#,
            r#"{"asDouble":"x"}"#,
            r#"{"asInt":"1","exemplars":[{"asInt":"abc"}]}"#,
        ] {
            let error = decode_json(body(point).as_bytes()).expect_err(point);
            assert!(error.starts_with("Invalid OTLP JSON body"), "{error}");
        }
        for point in [
            r#"{"asInt":"-9223372036854775808"}"#,
            r#"{"asInt":5}"#,
            r#"{"asDouble":1.5}"#,
            r#"{"asDouble":2}"#,
            r#"{"asDouble":"NaN"}"#,
            r#"{"asDouble":"-Infinity"}"#,
            r"{}",
        ] {
            decode_json(body(point).as_bytes()).expect(point);
        }
    }

    #[test]
    fn special_double_strings_decode_to_real_doubles() {
        use opentelemetry_proto::tonic::metrics::v1::{metric::Data, number_data_point::Value};

        let body = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[
            {"name":"g","gauge":{"dataPoints":[
              {"timeUnixNano":"1","asDouble":"NaN"},
              {"timeUnixNano":"1","asDouble":"Infinity"},
              {"timeUnixNano":"1","asDouble":"-Infinity"},
              {"timeUnixNano":"1","asDouble":1.5}]}},
            {"name":"h","histogram":{"dataPoints":[{"timeUnixNano":"1","count":"1","sum":"NaN",
              "min":"-Infinity","max":"Infinity","explicitBounds":[1.0,"Infinity"],
              "bucketCounts":["1","0","0"]}]}}]}]}]}"#;
        let request = decode_json(body.as_bytes()).expect("decodes");
        let metrics = &request.resource_metrics[0].scope_metrics[0].metrics;
        let Some(Data::Gauge(gauge)) = &metrics[0].data else {
            panic!("expected a gauge");
        };
        let values: Vec<f64> = gauge
            .data_points
            .iter()
            .map(|p| match p.value {
                Some(Value::AsDouble(v)) => v,
                _ => panic!("expected a double"),
            })
            .collect();
        assert!(values[0].is_nan());
        assert_eq!(values[1..], [f64::INFINITY, f64::NEG_INFINITY, 1.5]);
        let Some(Data::Histogram(histogram)) = &metrics[1].data else {
            panic!("expected a histogram");
        };
        let point = &histogram.data_points[0];
        assert!(point.sum.is_some_and(f64::is_nan));
        assert_eq!(point.min, Some(f64::NEG_INFINITY));
        assert_eq!(point.max, Some(f64::INFINITY));
        assert_eq!(point.explicit_bounds, [1.0, f64::INFINITY]);
    }

    #[test]
    fn special_double_strings_are_accepted_in_log_bodies() {
        use opentelemetry_proto::tonic::common::v1::any_value::Value;

        let body = r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[
            {"body":{"doubleValue":"-Infinity"},
             "attributes":[{"key":"v","value":{"doubleValue":"NaN"}}]}]}]}]}"#;
        let request = <LogsIngestService as Signal>::decode_json(body.as_bytes()).expect("decodes");
        let record = &request.resource_logs[0].scope_logs[0].log_records[0];
        let body = record.body.as_ref().and_then(|b| b.value.as_ref());
        assert_eq!(body, Some(&Value::DoubleValue(f64::NEG_INFINITY)));
        let attribute = record.attributes[0]
            .value
            .as_ref()
            .and_then(|v| v.value.as_ref());
        assert!(matches!(attribute, Some(Value::DoubleValue(v)) if v.is_nan()));
    }

    #[test]
    fn protobuf_and_json_decode_to_the_same_request() {
        let from_json = decode_json(json_body().as_bytes()).expect("json");
        let protobuf = from_json.encode_to_vec();
        let from_protobuf =
            decode::<MetricsIngestService>(Encoding::Protobuf, &protobuf).expect("protobuf");
        assert_eq!(from_json, from_protobuf);
    }

    #[test]
    fn gzip_bodies_are_decompressed() {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(json_body().as_bytes()).expect("write");
        let compressed = encoder.finish().expect("finish");
        let body = decompress(
            &headers(JSON_CONTENT_TYPE, Some("gzip")),
            Bytes::from(compressed),
        )
        .expect("decompresses");
        assert_eq!(body.as_ref(), json_body().as_bytes());
    }

    /// A gzip body can inflate to `MAX_DECOMPRESSED_BODY_BYTES`; inflating and decoding it must
    /// not hold the HTTP runtime's thread, which also answers `/health`.
    #[tokio::test(flavor = "current_thread")]
    async fn gzip_bodies_are_decoded_off_the_async_runtime() {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder
            .write_all(&vec![0_u8; 16 * 1024 * 1024])
            .expect("write");
        let compressed = Bytes::from(encoder.finish().expect("finish"));
        let decoded = Arc::new(AtomicBool::new(false));
        let other_task = tokio::spawn({
            let decoded = Arc::clone(&decoded);
            // On this single-threaded runtime the task runs only when the handler yields.
            async move { decoded.load(Ordering::SeqCst) }
        });
        let (status, message) = decode_body::<MetricsIngestService>(
            Encoding::Protobuf,
            &headers(PROTOBUF_CONTENT_TYPE, Some("gzip")),
            compressed,
        )
        .await
        .expect_err("zero bytes are not a protobuf export");
        decoded.store(true, Ordering::SeqCst);
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            message.starts_with("Invalid OTLP protobuf body:"),
            "{message}"
        );
        assert!(
            !other_task.await.expect("task"),
            "another task ran only after the body was decoded"
        );
    }

    fn gzip(data: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(data).expect("write");
        encoder.finish().expect("finish")
    }

    #[test]
    fn gzip_inflation_stops_one_byte_past_the_limit() {
        // More than one read chunk, and not a power of two.
        const LIMIT: usize = 100_000;
        let body = vec![7; LIMIT + 1];

        let mut decoded = Vec::new();
        inflate_gzip(&gzip(&body[..LIMIT]), LIMIT, &mut decoded).expect("a body at the limit");
        assert_eq!(decoded, body[..LIMIT]);
        assert!(decoded.capacity() <= LIMIT + 1, "{}", decoded.capacity());

        let mut decoded = Vec::new();
        let (status, message) = inflate_gzip(&gzip(&body), LIMIT, &mut decoded)
            .expect_err("a body one byte over the limit");
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(message, "Decompressed body exceeds the 100000 byte limit.");
        assert_eq!(decoded.len(), LIMIT + 1);
        assert!(decoded.capacity() <= LIMIT + 1, "{}", decoded.capacity());

        let mut decoded = Vec::new();
        let (status, message) =
            inflate_gzip(b"not gzip", LIMIT, &mut decoded).expect_err("not a gzip body");
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            message.starts_with("Failed to decompress gzip body:"),
            "{message}"
        );
    }

    /// "A gzip file consists of a series of members" (RFC 1952, section 2.2), and what the
    /// file holds is what its members inflate to, one after the other. A body of several
    /// members is one export: reading only the first would answer 200 and store part of it.
    #[test]
    fn a_gzip_body_of_several_members_is_inflated_whole() {
        let mut body = gzip(b"first,");
        body.extend(gzip(b"second,"));
        body.extend(gzip(b""));
        body.extend(gzip(b"third"));
        let decoded = decompress(
            &headers(PROTOBUF_CONTENT_TYPE, Some("gzip")),
            Bytes::from(body),
        )
        .expect("every member inflates");
        assert_eq!(decoded.as_ref(), b"first,second,third");

        // The limit is on what the members inflate to together.
        let mut members = gzip(&[7; 600]);
        members.extend(gzip(&[7; 500]));
        let mut decoded = Vec::new();
        inflate_gzip(&members, 1100, &mut decoded).expect("members that fill the limit");
        assert_eq!(decoded, vec![7; 1100]);
        let mut decoded = Vec::new();
        let (status, message) = inflate_gzip(&members, 1099, &mut decoded)
            .expect_err("members one byte over the limit together");
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(message, "Decompressed body exceeds the 1099 byte limit.");
        assert_eq!(decoded.len(), 1100);

        // Bytes after a member that are not a member are not part of a gzip body: the
        // export is refused, not stored without them.
        let mut trailing = gzip(b"first");
        trailing.extend(b"not a member");
        let mut decoded = Vec::new();
        let (status, message) =
            inflate_gzip(&trailing, 1100, &mut decoded).expect_err("bytes that are not gzip");
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            message.starts_with("Failed to decompress gzip body:"),
            "{message}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn decodes_past_the_permit_count_wait_for_a_permit() {
        const PERMITS: usize = 2;
        static PERMIT_POOL: Semaphore = Semaphore::const_new(PERMITS);
        let in_progress = Arc::new(AtomicUsize::new(0));
        let most_in_progress = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = mpsc::channel();
        let mut gates = Vec::new();
        let mut tasks = Vec::new();
        for id in 0..=PERMITS {
            let (gate_tx, gate_rx) = mpsc::channel::<()>();
            gates.push(gate_tx);
            let in_progress = Arc::clone(&in_progress);
            let most_in_progress = Arc::clone(&most_in_progress);
            let started_tx = started_tx.clone();
            tasks.push(tokio::spawn(spawn_blocking_with_permit(
                &PERMIT_POOL,
                move || {
                    let now = in_progress.fetch_add(1, Ordering::SeqCst) + 1;
                    most_in_progress.fetch_max(now, Ordering::SeqCst);
                    started_tx.send(id).expect("started");
                    gate_rx.recv().expect("gate");
                    in_progress.fetch_sub(1, Ordering::SeqCst);
                },
            )));
        }
        let first = started_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("first decode started");
        started_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("second decode started");

        // A dropped request keeps its permit until its decode returns.
        tasks[first].abort();
        assert_eq!(
            started_rx.recv_timeout(Duration::from_millis(200)),
            Err(mpsc::RecvTimeoutError::Timeout),
            "a decode started while every permit was held"
        );

        gates[first].send(()).expect("release the first decode");
        started_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the waiting decode started once a permit was free");
        for gate in &gates {
            let _ = gate.send(());
        }
        for (id, task) in tasks.into_iter().enumerate() {
            if id != first {
                task.await.expect("task").expect("decode ran");
            }
        }
        assert_eq!(most_in_progress.load(Ordering::SeqCst), PERMITS);
    }

    #[test]
    fn content_type_parameters_are_ignored_and_unknown_types_rejected() {
        assert_eq!(
            content_encoding(&headers("application/json; charset=utf-8", None)).expect("json"),
            Encoding::Json
        );
        assert_eq!(
            content_encoding(&headers("application/x-protobuf", None)).expect("pb"),
            Encoding::Protobuf
        );
        let resp = content_encoding(&headers("text/plain", None)).expect_err("rejected");
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[test]
    fn unknown_content_encoding_is_rejected() {
        let (status, _) = decompress(&headers(JSON_CONTENT_TYPE, Some("br")), Bytes::new())
            .expect_err("rejected");
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[test]
    fn error_bodies_are_rpc_status_in_the_request_encoding() {
        let resp = status_error(
            Encoding::Protobuf,
            StatusCode::SERVICE_UNAVAILABLE,
            tonic::Code::Unavailable,
            "retry",
        );
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers()[header::CONTENT_TYPE],
            HeaderValue::from_static(PROTOBUF_CONTENT_TYPE)
        );
        let resp = status_error(
            Encoding::Json,
            StatusCode::BAD_REQUEST,
            tonic::Code::InvalidArgument,
            "bad",
        );
        assert_eq!(
            resp.headers()[header::CONTENT_TYPE],
            HeaderValue::from_static(JSON_CONTENT_TYPE)
        );
        let decoded = RpcStatus::decode(
            RpcStatus {
                code: i32::from(tonic::Code::Unavailable),
                message: "retry".to_string(),
            }
            .encode_to_vec()
            .as_slice(),
        )
        .expect("decodes");
        assert_eq!(decoded.code, 14);
    }

    #[test]
    fn json_value_count_is_checked_against_the_cap() {
        // One object, one array, two empty objects and one string.
        let body = br#"{"resourceMetrics":[{},{}],"k":"v"}"#;
        assert_eq!(check_json_value_count(body, 5), Ok(()));
        let error = check_json_value_count(body, 4).expect_err("over the cap");
        assert!(
            error.starts_with(
                "Invalid OTLP JSON body: the body has more than 4 JSON values; split the export into smaller requests"
            ),
            "{error}"
        );
    }

    /// `n` empty entries of the export's first field, each of two bytes and two values.
    fn empty_entries(n: usize) -> Vec<u8> {
        [0x0a, 0x00].repeat(n)
    }

    /// `n` empty entries of a field the export does not have, which `prost` reads and drops.
    fn unknown_entries(n: usize) -> Vec<u8> {
        [0x12, 0x00].repeat(n)
    }

    /// One resource entry whose scope field has a length that runs past the end of the resource
    /// entry, then `n` empty log records. `prost` checks a nested length against the whole body,
    /// so it reads the records as the scope's content before it finds the resource entry ended.
    fn records_past_their_parent(n: usize) -> Vec<u8> {
        let mut scope_length = Vec::new();
        prost::encoding::encode_varint(2 * u64::try_from(n).expect("fits"), &mut scope_length);
        let (last, head) = scope_length.split_last().expect("a varint");
        let mut body = vec![0x0a, u8::try_from(1 + head.len()).expect("short"), 0x12];
        body.extend(head);
        body.push(*last);
        body.extend([0x12, 0x00].repeat(n));
        body
    }

    #[test]
    fn protobuf_values_are_counted_as_prost_reads_them() {
        let body = empty_entries(3);
        let request: ExportLogsServiceRequest = decode_protobuf(&body, 6).expect("at the cap");
        assert_eq!(request.resource_logs.len(), 3);
        let error =
            decode_protobuf::<ExportLogsServiceRequest>(&body, 5).expect_err("over the cap");
        assert_eq!(
            error,
            "Invalid OTLP protobuf body: the body has more than 5 protobuf values; split the export into smaller requests"
        );

        let body = records_past_their_parent(1000);
        let error =
            decode_protobuf::<ExportLogsServiceRequest>(&body, 1000).expect_err("over the cap");
        assert!(error.contains("more than 1000 protobuf values"), "{error}");
        let error = decode_protobuf::<ExportLogsServiceRequest>(&body, 1_000_000)
            .expect_err("the resource entry ends early");
        assert!(error.contains("delimited length exceeded"), "{error}");
    }

    #[test]
    fn each_packed_number_is_one_protobuf_value() {
        use opentelemetry_proto::tonic::metrics::v1::{
            ExponentialHistogram, ExponentialHistogramDataPoint, Metric, ResourceMetrics,
            ScopeMetrics, exponential_histogram_data_point::Buckets, metric::Data,
        };
        let point = ExponentialHistogramDataPoint {
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1; 800],
            }),
            ..ExponentialHistogramDataPoint::default()
        };
        let body = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        data: Some(Data::ExponentialHistogram(ExponentialHistogram {
                            data_points: vec![point],
                            ..ExponentialHistogram::default()
                        })),
                        ..Metric::default()
                    }],
                    ..ScopeMetrics::default()
                }],
                ..ResourceMetrics::default()
            }],
        }
        .encode_to_vec();

        let error = decode_protobuf::<ExportMetricsServiceRequest>(&body, 800).expect_err("over");
        assert!(error.contains("more than 800 protobuf values"), "{error}");
        let request: ExportMetricsServiceRequest =
            decode_protobuf(&body, 900).expect("under the cap");
        assert_eq!(
            request,
            ExportMetricsServiceRequest::decode(body.as_slice()).expect("valid")
        );
    }

    #[test]
    fn a_body_that_ends_inside_a_varint_is_invalid_at_any_cap() {
        // A key, then a length cut short by the end of the body, which `prost` reads one byte
        // at a time.
        let body = [0x0a, 0x80, 0x80];
        for max in 0..5 {
            let error =
                decode_protobuf::<ExportLogsServiceRequest>(&body, max).expect_err("invalid");
            assert!(error.starts_with("Invalid OTLP protobuf body"), "{error}");
        }
    }

    /// A logs export large enough for the parallel decode is held to the same cap on protobuf
    /// values as a sequential decode: decoded as prost decodes it at exactly the values a
    /// sequential decode reads, and refused one value short of them.
    #[test]
    fn a_parallel_logs_decode_is_held_to_the_value_cap() {
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};

        let records = u64::try_from(otlp_logs_decode::PARALLEL_MIN_RECORDS).expect("fits");
        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: (0..records)
                        .map(|record| LogRecord {
                            time_unix_nano: record,
                            severity_text: format!("severity {record}"),
                            ..LogRecord::default()
                        })
                        .collect(),
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            }],
        };
        let body = request.encode_to_vec();

        // The fewest values a sequential decode of the body reads.
        let (mut low, mut high) = (0, body.len() * 2);
        while low < high {
            let middle = low + (high - low) / 2;
            if decode_protobuf::<ExportLogsServiceRequest>(&body, middle).is_ok() {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        let needed = low;
        assert!(
            otlp_logs_decode::decode_parallel_within(
                &body,
                needed + otlp_logs_decode::MAX_TASKS_PER_EXPORT * otlp_logs_decode::BUDGET_CLAIM
            )
            .is_some(),
            "the export decodes in parallel"
        );

        assert_eq!(
            LogsIngestService::decode_protobuf(&body, needed).expect("at the cap"),
            request
        );
        let error = LogsIngestService::decode_protobuf(&body, needed - 1).expect_err("over");
        assert!(
            error.contains(&format!("more than {} protobuf values", needed - 1)),
            "{error}"
        );
        assert!(
            otlp_logs_decode::decode_parallel_within(&body, needed - 1).is_none(),
            "the parallel decode reads no more values than the cap"
        );
    }

    #[test]
    fn protobuf_bodies_over_the_value_cap_are_rejected() {
        let body = unknown_entries(MAX_PROTOBUF_VALUES / 2 + 1);
        let error =
            decode::<LogsIngestService>(Encoding::Protobuf, &body).expect_err("over the cap");
        assert!(
            error.starts_with("Invalid OTLP protobuf body: the body has more than"),
            "{error}"
        );
    }

    /// A logs signal that counts the exports it ingests.
    #[derive(Default)]
    struct CountedLogs(AtomicUsize);

    impl Signal for CountedLogs {
        type Request = ExportLogsServiceRequest;
        type Response = ExportLogsServiceResponse;
        const NAME: &'static str = "logs";
        const GRPC_SERVICE: &'static str = LogsIngestService::GRPC_SERVICE;
        const GRPC_EXPORT_PATH: &'static str = LogsIngestService::GRPC_EXPORT_PATH;

        fn decode_json(_body: &[u8]) -> Result<Self::Request, String> {
            unreachable!("gRPC only")
        }

        fn response_json(_response: &Self::Response) -> serde_json::Value {
            unreachable!("gRPC only")
        }

        fn export(
            &self,
            _request: Self::Request,
        ) -> impl Future<Output = Result<Self::Response, tonic::Status>> + Send {
            self.0.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(ExportLogsServiceResponse::default()))
        }
    }

    fn grpc_request<B>(body: B) -> tonic::codegen::http::Request<B> {
        tonic::codegen::http::Request::builder()
            .method("POST")
            .uri(format!("http://localhost{}", CountedLogs::GRPC_EXPORT_PATH))
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .body(body)
            .expect("request")
    }

    /// One uncompressed gRPC frame that holds `message`.
    fn grpc_frame(message: &[u8]) -> Vec<u8> {
        let mut frame = vec![0];
        frame.extend(u32::try_from(message.len()).expect("fits").to_be_bytes());
        frame.extend(message);
        frame
    }

    /// Sends `body` as a gRPC `Export` request and returns the `grpc-status` header of an error
    /// response.
    async fn grpc_send<S: Signal>(service: &mut GrpcService<S>, body: Vec<u8>) -> Option<i32> {
        use tonic::codegen::Service as _;
        let request = grpc_request(http_body_util::Full::new(Bytes::from(body)));
        let response = local_operator()
            .scope(service.call(request))
            .await
            .expect("infallible");
        response
            .headers()
            .get("grpc-status")
            .map(|status| status.to_str().expect("ascii").parse().expect("a code"))
    }

    /// Sends one uncompressed gRPC `Export` message and returns the `grpc-status` header of an
    /// error response.
    async fn grpc_export<S: Signal>(service: &mut GrpcService<S>, message: Vec<u8>) -> Option<i32> {
        grpc_send(service, grpc_frame(&message)).await
    }

    /// The permits of the [`ProbedLogs`] test's service.
    static PROBED_PERMITS: Semaphore = Semaphore::const_new(1);
    /// The free [`PROBED_PERMITS`] while a [`PermitProbe`] decoded, and when it was exported.
    static FREE_AT_DECODE: AtomicUsize = AtomicUsize::new(usize::MAX);
    static FREE_AT_EXPORT: AtomicUsize = AtomicUsize::new(usize::MAX);

    /// A request whose decode records the free [`PROBED_PERMITS`].
    #[derive(Default)]
    struct PermitProbe;

    impl Message for PermitProbe {
        fn encode_raw(&self, _buf: &mut impl prost::bytes::BufMut) {}

        fn merge_field(
            &mut self,
            tag: u32,
            wire_type: prost::encoding::WireType,
            buf: &mut impl Buf,
            ctx: prost::encoding::DecodeContext,
        ) -> Result<(), prost::DecodeError> {
            FREE_AT_DECODE.store(PROBED_PERMITS.available_permits(), Ordering::SeqCst);
            prost::encoding::skip_field(wire_type, tag, buf, ctx)
        }

        fn encoded_len(&self) -> usize {
            0
        }

        fn clear(&mut self) {}
    }

    /// A logs signal whose export records the free [`PROBED_PERMITS`].
    struct ProbedLogs;

    impl Signal for ProbedLogs {
        type Request = PermitProbe;
        type Response = ExportLogsServiceResponse;
        const NAME: &'static str = "logs";
        const GRPC_SERVICE: &'static str = LogsIngestService::GRPC_SERVICE;
        const GRPC_EXPORT_PATH: &'static str = LogsIngestService::GRPC_EXPORT_PATH;

        fn decode_json(_body: &[u8]) -> Result<Self::Request, String> {
            unreachable!("gRPC only")
        }

        fn response_json(_response: &Self::Response) -> serde_json::Value {
            unreachable!("gRPC only")
        }

        fn export(
            &self,
            _request: Self::Request,
        ) -> impl Future<Output = Result<Self::Response, tonic::Status>> + Send {
            FREE_AT_EXPORT.store(PROBED_PERMITS.available_permits(), Ordering::SeqCst);
            std::future::ready(Ok(ExportLogsServiceResponse::default()))
        }
    }

    #[tokio::test]
    async fn a_grpc_export_decodes_under_its_permit_and_releases_it_before_ingest() {
        let mut service = GrpcService::new(ProbedLogs, None);
        service.permits = &PROBED_PERMITS;
        assert_eq!(grpc_export(&mut service, empty_entries(1)).await, None);
        assert_eq!(
            FREE_AT_DECODE.load(Ordering::SeqCst),
            0,
            "decoded under the permit"
        );
        assert_eq!(
            FREE_AT_EXPORT.load(Ordering::SeqCst),
            1,
            "released before the export"
        );
    }

    #[tokio::test]
    async fn a_grpc_export_of_more_than_one_message_is_refused() {
        let mut service = GrpcService::new(CountedLogs::default(), None);
        let mut body = grpc_frame(&empty_entries(1));
        body.extend(grpc_frame(&empty_entries(1)));
        assert_eq!(
            grpc_send(&mut service, body).await,
            Some(i32::from(tonic::Code::InvalidArgument))
        );
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 0);
        assert_eq!(grpc_export(&mut service, empty_entries(1)).await, None);
        assert_eq!(
            service.inner.0.load(Ordering::SeqCst),
            1,
            "one message is ingested"
        );
    }

    /// A gRPC caller without write access is refused before its request is read, as the
    /// write-access layer of the HTTP routes refuses it first: it is not told what the
    /// receiver makes of its export, and the export is neither buffered nor decoded.
    #[tokio::test]
    async fn a_grpc_caller_without_write_access_is_refused_before_its_request_is_read() {
        use runtime_auth::AuthRequestContext as _;
        use runtime_request_context::{Protocol, RequestContextBuilder};
        use tonic::codegen::Service as _;
        // A request that reached the port without credentials, and is not the local
        // operator's.
        let without_write_access =
            || Arc::new(RequestContextBuilder::new(Protocol::Flight).build());
        let denied = Some((
            tonic::Code::PermissionDenied,
            runtime_auth::anonymous::write_route_refusal(),
        ));
        let status = |response: &tonic::codegen::http::Response<tonic::body::Body>| {
            tonic::Status::from_header_map(response.headers())
                .map(|status| (status.code(), status.message().to_string()))
        };
        // One message, in a body that records that it was read.
        let read = Arc::new(AtomicBool::new(false));
        let body = |message: &[u8]| {
            let read = Arc::clone(&read);
            let frame = Bytes::from(grpc_frame(message));
            http_body_util::StreamBody::new(futures::stream::once(async move {
                read.store(true, Ordering::SeqCst);
                Ok::<_, std::convert::Infallible>(http_body::Frame::data(frame))
            }))
        };

        let mut logs = GrpcService::new(CountedLogs::default(), None);
        let response = without_write_access()
            .scope(logs.call(grpc_request(body(&empty_entries(1)))))
            .await
            .expect("infallible");
        assert_eq!(status(&response), denied);
        assert!(!read.load(Ordering::SeqCst), "the request is not read");
        assert_eq!(logs.inner.0.load(Ordering::SeqCst), 0);

        // So is a caller that is known and has no write access: a read-only API key.
        let read_only = Arc::new(RequestContextBuilder::new(Protocol::Flight).build());
        read_only
            .set_auth_principal(
                Arc::new(app::spicepod::component::runtime::ApiKey::ReadOnly {
                    key: "read-only".to_string(),
                }) as runtime_auth::AuthPrincipalRef,
            )
            .expect("auth principal should be set");
        let response = read_only
            .scope(logs.call(grpc_request(body(&empty_entries(1)))))
            .await
            .expect("infallible");
        assert_eq!(
            status(&response),
            Some((
                tonic::Code::PermissionDenied,
                "API key does not allow write access".to_string()
            ))
        );
        assert!(!read.load(Ordering::SeqCst), "the request is not read");
        assert_eq!(logs.inner.0.load(Ordering::SeqCst), 0);

        // An export the receiver refuses for what it declares is answered the same.
        let mut profiles = GrpcService::new(CountedProfiles::default(), None);
        let request = tonic::codegen::http::Request::builder()
            .method("POST")
            .uri(format!(
                "http://localhost{}",
                CountedProfiles::GRPC_EXPORT_PATH
            ))
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .header("otlp-profiles-development-version", "2")
            .body(body(&[]))
            .expect("request");
        let response = without_write_access()
            .scope(profiles.call(request))
            .await
            .expect("infallible");
        assert_eq!(status(&response), denied);
        assert!(!read.load(Ordering::SeqCst), "the request is not read");

        // The local operator's export is read and ingested.
        let response = local_operator()
            .scope(logs.call(grpc_request(body(&empty_entries(1)))))
            .await
            .expect("infallible");
        assert_eq!(status(&response), None);
        assert!(read.load(Ordering::SeqCst));
        assert_eq!(logs.inner.0.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_grpc_export_holds_no_decode_permit_before_its_message_arrives() {
        use futures::StreamExt;
        use tonic::codegen::Service as _;
        static PERMITS: Semaphore = Semaphore::const_new(1);
        let mut service = GrpcService::new(CountedLogs::default(), None);
        service.permits = &PERMITS;
        // A frame header for ten bytes, then one byte, then nothing.
        let partial = Bytes::from_static(&[0, 0, 0, 0, 10, 0x0a]);
        let body = http_body_util::StreamBody::new(
            futures::stream::iter([Ok::<_, std::convert::Infallible>(http_body::Frame::data(
                partial,
            ))])
            .chain(futures::stream::pending()),
        );
        let stalled =
            tokio::spawn(local_operator().scope(service.clone().call(grpc_request(body))));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(PERMITS.available_permits(), 1);

        assert_eq!(grpc_export(&mut service, empty_entries(2)).await, None);
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 1);
        assert!(!stalled.is_finished());
        stalled.abort();
    }

    #[tokio::test]
    async fn a_grpc_message_is_decompressed_only_under_a_decode_permit() {
        use tonic::codegen::Service as _;
        static PERMITS: Semaphore = Semaphore::const_new(1);
        let mut service = GrpcService::new(CountedLogs::default(), Some(1024));
        service.permits = &PERMITS;
        // A gzip message that inflates past the service's 1 KiB limit.
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&[0; 4096]).expect("gzip");
        let message = encoder.finish().expect("gzip");
        let mut frame = vec![1];
        frame.extend(u32::try_from(message.len()).expect("fits").to_be_bytes());
        frame.extend(message);
        let mut request = grpc_request(http_body_util::Full::new(Bytes::from(frame)));
        request
            .headers_mut()
            .insert("grpc-encoding", HeaderValue::from_static("gzip"));

        let held = PERMITS.acquire().await.expect("a permit");
        let call = tokio::spawn(local_operator().scope(service.call(request)));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(!call.is_finished(), "the message waits for a permit");
        drop(held);
        let response = call.await.expect("joins").expect("infallible");
        assert_eq!(
            response.headers().get("grpc-status"),
            Some(&HeaderValue::from(i32::from(
                tonic::Code::ResourceExhausted
            )))
        );
        assert_eq!(PERMITS.available_permits(), 1);
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 0);
    }

    /// A logs signal that counts the resource entries of the exports it ingests.
    #[derive(Default)]
    struct CountedResources(AtomicUsize);

    impl Signal for CountedResources {
        type Request = ExportLogsServiceRequest;
        type Response = ExportLogsServiceResponse;
        const NAME: &'static str = "logs";
        const GRPC_SERVICE: &'static str = LogsIngestService::GRPC_SERVICE;
        const GRPC_EXPORT_PATH: &'static str = LogsIngestService::GRPC_EXPORT_PATH;

        fn decode_json(_body: &[u8]) -> Result<Self::Request, String> {
            unreachable!("gRPC only")
        }

        fn response_json(_response: &Self::Response) -> serde_json::Value {
            unreachable!("gRPC only")
        }

        fn export(
            &self,
            request: Self::Request,
        ) -> impl Future<Output = Result<Self::Response, tonic::Status>> + Send {
            self.0
                .fetch_add(request.resource_logs.len(), Ordering::SeqCst);
            std::future::ready(Ok(ExportLogsServiceResponse::default()))
        }
    }

    /// Sends `message` as one compressed gRPC frame of a request whose `grpc-encoding` is
    /// gzip, and returns the `grpc-status` and `grpc-message` headers of an error response.
    async fn grpc_send_gzip<S: Signal>(
        service: &mut GrpcService<S>,
        message: &[u8],
    ) -> Option<(i32, String)> {
        use tonic::codegen::Service as _;
        let mut frame = vec![1];
        frame.extend(u32::try_from(message.len()).expect("fits").to_be_bytes());
        frame.extend(message);
        let mut request = grpc_request(http_body_util::Full::new(Bytes::from(frame)));
        request
            .headers_mut()
            .insert("grpc-encoding", HeaderValue::from_static("gzip"));
        let response = local_operator()
            .scope(service.call(request))
            .await
            .expect("infallible");
        // The `grpc-message` header is percent-encoded on the wire; a status reads it back.
        tonic::Status::from_header_map(response.headers())
            .map(|status| (i32::from(status.code()), status.message().to_string()))
    }

    /// A gRPC message compressed as several gzip members is one export, as an OTLP/HTTP
    /// body of several members is: a decoder that stops at the end of the first member
    /// would store three of these five resource entries and answer `OK`.
    #[tokio::test]
    async fn a_grpc_message_of_several_gzip_members_is_inflated_whole() {
        let mut service = GrpcService::new(CountedResources::default(), Some(1024));
        let mut members = gzip(&empty_entries(3));
        members.extend(gzip(&empty_entries(2)));
        assert_eq!(grpc_send_gzip(&mut service, &members).await, None);
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 5);

        // One member, and a message that is not compressed under the same encoding.
        assert_eq!(
            grpc_send_gzip(&mut service, &gzip(&empty_entries(4))).await,
            None
        );
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 9);
        let mut request = grpc_request(http_body_util::Full::new(Bytes::from(grpc_frame(
            &empty_entries(1),
        ))));
        request
            .headers_mut()
            .insert("grpc-encoding", HeaderValue::from_static("gzip"));
        {
            use tonic::codegen::Service as _;
            let response = local_operator()
                .scope(service.call(request))
                .await
                .expect("infallible");
            assert_eq!(response.headers().get("grpc-status"), None);
        }
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 10);

        // The limit is on what the members inflate to together: 512 entries are 1,024
        // bytes, and one more entry is past it.
        let mut at_the_limit = gzip(&empty_entries(500));
        at_the_limit.extend(gzip(&empty_entries(12)));
        assert_eq!(grpc_send_gzip(&mut service, &at_the_limit).await, None);
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 522);
        let mut past_the_limit = gzip(&empty_entries(500));
        past_the_limit.extend(gzip(&empty_entries(13)));
        assert_eq!(
            grpc_send_gzip(&mut service, &past_the_limit).await,
            Some((
                i32::from(tonic::Code::ResourceExhausted),
                "The OTLP logs export decompresses to more than the 1024 byte limit".to_string()
            ))
        );

        // Bytes after a member that are not a member, and a message that is not gzip, are
        // refused, and nothing of them is stored.
        let mut trailing = gzip(&empty_entries(3));
        trailing.extend(b"not a member");
        for message in [trailing, b"not gzip".to_vec()] {
            let (code, text) = grpc_send_gzip(&mut service, &message)
                .await
                .expect("an error");
            assert_eq!(code, i32::from(tonic::Code::Internal));
            assert!(
                text.starts_with("Failed to decompress the OTLP logs export: "),
                "{text}"
            );
        }
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 522);
    }

    /// A decoder quotes the value it refuses, and a sender can make that megabytes: the
    /// answer repeats its start.
    #[test]
    fn a_decode_error_is_bounded() {
        let body = format!(r#"{{"resourceLogs":"xx{}"}}"#, "é".repeat(1_000_000));
        let error =
            decode::<LogsIngestService>(Encoding::Json, body.as_bytes()).expect_err("no export");
        // 48 bytes come before the two-byte characters and 3 are the ellipsis, which leaves
        // 973: the bound falls inside the 487th character, and the cut is before it.
        let start = "Invalid OTLP JSON body: invalid type: string \"xx";
        assert_eq!(start.len(), 48);
        assert_eq!(error, format!("{start}{}…", "é".repeat(486)));
        assert_eq!(error.len(), MAX_DECODE_ERROR_BYTES - 1);
        // A short error is not changed.
        assert_eq!(
            bounded_decode_error("Invalid OTLP JSON body: x".to_string()),
            "Invalid OTLP JSON body: x"
        );
        assert_eq!(
            bounded_decode_error("x".repeat(MAX_DECODE_ERROR_BYTES)),
            "x".repeat(MAX_DECODE_ERROR_BYTES)
        );
        // A longer one is cut to the bound, its ellipsis included, and keeps no more
        // memory than that.
        let mut long = String::with_capacity(1 << 20);
        long.push_str(&"x".repeat(MAX_DECODE_ERROR_BYTES + 1));
        let cut = bounded_decode_error(long);
        assert_eq!(
            cut,
            format!("{}…", "x".repeat(MAX_DECODE_ERROR_BYTES - '…'.len_utf8()))
        );
        assert_eq!(cut.len(), MAX_DECODE_ERROR_BYTES);
        assert!(
            cut.capacity() < 2 * MAX_DECODE_ERROR_BYTES,
            "{}",
            cut.capacity()
        );
    }

    /// Work handed to the blocking pool with a permit holds the permit while it runs and
    /// until it returns, with its caller gone: the work itself sees no free permit, and
    /// the permit is free once the work has returned.
    #[test]
    fn work_on_the_blocking_pool_holds_its_permit_until_it_returns() {
        static PERMITS: Semaphore = Semaphore::const_new(1);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            let permit = PERMITS.acquire().await.expect("a permit");
            let (started, start) = tokio::sync::oneshot::channel();
            let (finish, finished) = std::sync::mpsc::channel::<()>();
            let (report, free_permits) = std::sync::mpsc::channel();
            let work = spawn_blocking_holding(permit, move || {
                report
                    .send(PERMITS.available_permits())
                    .expect("the test reads");
                started.send(()).expect("the test waits");
                finished.recv().expect("the test lets the work end");
                report
                    .send(PERMITS.available_permits())
                    .expect("the test reads");
            });
            start.await.expect("the work runs");
            // The caller goes away while the work runs.
            drop(work);
            assert_eq!(PERMITS.available_permits(), 0);
            finish.send(()).expect("the work waits");
            drop(
                tokio::time::timeout(std::time::Duration::from_secs(60), PERMITS.acquire())
                    .await
                    .expect("the work returns")
                    .expect("a permit"),
            );
            // What the work saw as it began and as it ended.
            assert_eq!(free_permits.try_iter().collect::<Vec<_>>(), [0, 0]);
        });
    }

    /// A call that is cancelled once its message is handed to the blocking pool keeps its
    /// decode permit until the inflating ends: the blocking task goes on after the call is
    /// dropped, and a permit released at the drop would let more messages inflate at once
    /// than the bound.
    #[test]
    fn a_cancelled_grpc_call_keeps_its_decode_permit_while_its_message_inflates() {
        use tonic::codegen::Service as _;
        static PERMITS: Semaphore = Semaphore::const_new(1);
        // One blocking thread, which this test holds: the inflating a call starts waits for
        // the thread, and runs when the test lets the thread go.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            let (release, released) = std::sync::mpsc::channel::<()>();
            let (holding, held) = tokio::sync::oneshot::channel();
            let holder = tokio::task::spawn_blocking(move || {
                holding.send(()).expect("the test waits");
                released.recv().expect("the test lets go");
            });
            held.await.expect("the blocking thread is held");

            let mut service = GrpcService::new(CountedResources::default(), Some(1024));
            service.permits = &PERMITS;
            let message = gzip(&empty_entries(3));
            let mut frame = vec![1];
            frame.extend(u32::try_from(message.len()).expect("fits").to_be_bytes());
            frame.extend(&message);
            let mut request = grpc_request(http_body_util::Full::new(Bytes::from(frame)));
            request
                .headers_mut()
                .insert("grpc-encoding", HeaderValue::from_static("gzip"));

            // One poll takes the permit and hands the message to the blocking pool.
            let mut call = Box::pin(local_operator().scope(service.call(request)));
            assert!(futures::poll!(call.as_mut()).is_pending());
            assert_eq!(PERMITS.available_permits(), 0);
            drop(call);
            assert_eq!(
                PERMITS.available_permits(),
                0,
                "the inflating that is still to run holds the permit"
            );
            // The permit comes back when the inflating ends.
            release.send(()).expect("the holder waits");
            holder.await.expect("the holder ends");
            drop(
                tokio::time::timeout(std::time::Duration::from_secs(60), PERMITS.acquire())
                    .await
                    .expect("the inflating ends")
                    .expect("a permit"),
            );
            assert_eq!(
                service.inner.0.load(Ordering::SeqCst),
                0,
                "nothing is ingested"
            );

            // The same message in a call that is not cancelled is ingested.
            assert_eq!(grpc_send_gzip(&mut service, &message).await, None);
            assert_eq!(service.inner.0.load(Ordering::SeqCst), 3);
        });
    }

    #[tokio::test]
    async fn grpc_exports_over_the_value_cap_are_rejected() {
        let mut service = GrpcService::new(
            CountedLogs::default(),
            Some(crate::opentelemetry_logs::MAX_LOGS_MESSAGE_BYTES),
        );
        let status = grpc_export(&mut service, unknown_entries(MAX_PROTOBUF_VALUES / 2 + 1)).await;
        assert_eq!(status, Some(i32::from(tonic::Code::InvalidArgument)));
        assert_eq!(service.inner.0.load(Ordering::SeqCst), 0);

        assert_eq!(grpc_export(&mut service, empty_entries(2)).await, None);
        assert_eq!(
            service.inner.0.load(Ordering::SeqCst),
            1,
            "a small export is ingested"
        );
    }

    #[test]
    fn invalid_bodies_are_bad_requests() {
        let json_error = decode::<MetricsIngestService>(Encoding::Json, b"{not json")
            .expect_err("malformed JSON");
        assert!(
            json_error.starts_with("Invalid OTLP JSON body"),
            "{json_error}"
        );
        let protobuf_error =
            decode::<MetricsIngestService>(Encoding::Protobuf, &[0xff, 0xff, 0xff])
                .expect_err("malformed protobuf");
        assert!(
            protobuf_error.starts_with("Invalid OTLP protobuf body"),
            "{protobuf_error}"
        );
    }

    #[test]
    fn json_partial_success_uses_the_otlp_json_mapping() {
        let response = encode_response::<MetricsIngestService>(
            Encoding::Json,
            &ExportMetricsServiceResponse {
                partial_success: Some(
                    opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsPartialSuccess {
                        rejected_data_points: 3,
                        error_message: "Some data points were rejected".to_string(),
                    },
                ),
            },
        );
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            HeaderValue::from_static(JSON_CONTENT_TYPE)
        );
    }

    /// A router whose layer in front of `/v1/metrics` rejects like the API key auth layer does:
    /// plain text, with a `WWW-Authenticate` header.
    fn rejecting_router() -> axum::Router {
        async fn reject_unauthenticated(_req: Request<Body>, _next: Next) -> Response {
            let mut response =
                (StatusCode::UNAUTHORIZED, "Missing or invalid API key").into_response();
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            response
        }
        axum::Router::new()
            .route(
                METRICS_PATH,
                axum::routing::post(|| async { StatusCode::OK }),
            )
            .route(LOGS_PATH, axum::routing::post(|| async { StatusCode::OK }))
            .route(
                TRACES_PATH,
                axum::routing::post(|| async { StatusCode::OK }),
            )
            .route(
                PROFILES_PATH,
                axum::routing::post(|| async { StatusCode::OK }),
            )
            .route(
                "/v1/other",
                axum::routing::post(|| async { StatusCode::OK }),
            )
            .route_layer(axum::middleware::from_fn(reject_unauthenticated))
            .route_layer(axum::middleware::from_fn(encode_layer_errors))
    }

    async fn send(router: axum::Router, path: &str, content_type: &str) -> Response {
        use tower::ServiceExt;
        let request = axum::http::Request::post(path)
            .header(header::CONTENT_TYPE, content_type)
            .body(Body::empty())
            .expect("request");
        router.oneshot(request).await.expect("response")
    }

    #[tokio::test]
    async fn layer_errors_are_rpc_status_in_the_request_encoding() {
        let response = send(rejecting_router(), METRICS_PATH, PROTOBUF_CONTENT_TYPE).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            HeaderValue::from_static(PROTOBUF_CONTENT_TYPE)
        );
        assert_eq!(
            response.headers()[header::WWW_AUTHENTICATE],
            HeaderValue::from_static("Bearer")
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let status = RpcStatus::decode(body.as_ref()).expect("google.rpc.Status");
        assert_eq!(status.code, i32::from(tonic::Code::Unauthenticated));
        assert_eq!(status.message, "Missing or invalid API key");

        let response = send(rejecting_router(), METRICS_PATH, JSON_CONTENT_TYPE).await;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["code"], i32::from(tonic::Code::Unauthenticated));
        assert_eq!(json["message"], "Missing or invalid API key");
    }

    #[tokio::test]
    async fn layer_errors_pass_through_off_route_or_without_an_encoding() {
        let other = send(rejecting_router(), "/v1/other", PROTOBUF_CONTENT_TYPE).await;
        assert_eq!(
            other.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("text/plain; charset=utf-8"))
        );
        let unsupported = send(rejecting_router(), METRICS_PATH, "text/csv").await;
        assert_eq!(unsupported.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unsupported.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("text/plain; charset=utf-8"))
        );
    }

    #[test]
    fn handler_encoded_errors_are_not_re_encoded() {
        let response = status_error(
            Encoding::Json,
            StatusCode::BAD_REQUEST,
            tonic::Code::InvalidArgument,
            "bad",
        );
        assert!(response.extensions().get::<OtlpEncoded>().is_some());
    }

    fn logs_json_body() -> &'static str {
        r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},
            "scopeLogs":[{"scope":{"name":"app.logger","version":"2.1"},"logRecords":[{"timeUnixNano":"1700000000000000001",
            "observedTimeUnixNano":"1700000000000000002","severityNumber":17,"severityText":"ERROR",
            "body":{"stringValue":"connection reset"},"attributes":[{"key":"attempt","value":{"intValue":"3"}}],
            "flags":1,"traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174",
            "eventName":"checkout.failed"}]}]}]}"#
    }

    #[test]
    fn logs_json_body_decodes_every_field_including_hex_ids_and_string_int64s() {
        let request = LogsIngestService::decode_json(logs_json_body().as_bytes()).expect("decodes");
        let resource_logs = &request.resource_logs[0];
        assert_eq!(
            resource_logs
                .resource
                .as_ref()
                .expect("resource")
                .attributes[0]
                .key,
            "service.name"
        );
        let scope_logs = &resource_logs.scope_logs[0];
        assert_eq!(scope_logs.scope.as_ref().expect("scope").name, "app.logger");
        let record = &scope_logs.log_records[0];
        assert_eq!(record.time_unix_nano, 1_700_000_000_000_000_001);
        assert_eq!(record.observed_time_unix_nano, 1_700_000_000_000_000_002);
        assert_eq!(record.severity_number, 17);
        assert_eq!(record.severity_text, "ERROR");
        assert_eq!(
            record.body,
            Some(opentelemetry_proto::tonic::common::v1::AnyValue {
                value: Some(
                    opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                        "connection reset".to_string()
                    )
                ),
            })
        );
        assert_eq!(
            record.attributes[0].value,
            Some(opentelemetry_proto::tonic::common::v1::AnyValue {
                value: Some(opentelemetry_proto::tonic::common::v1::any_value::Value::IntValue(3)),
            })
        );
        assert_eq!(record.flags, 1);
        // OTLP JSON carries ids as hex, not base64.
        assert_eq!(
            record.trace_id,
            vec![
                0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f,
                0xc6, 0x0c
            ]
        );
        assert_eq!(
            record.span_id,
            vec![0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74]
        );
        assert_eq!(record.event_name, "checkout.failed");
    }

    #[test]
    fn logs_protobuf_and_json_decode_to_the_same_request() {
        let from_json = LogsIngestService::decode_json(logs_json_body().as_bytes()).expect("json");
        let protobuf = from_json.encode_to_vec();
        let from_protobuf =
            decode::<LogsIngestService>(Encoding::Protobuf, &protobuf).expect("protobuf");
        assert_eq!(from_json, from_protobuf);
    }

    #[test]
    fn logs_json_partial_success_uses_the_otlp_json_mapping() {
        let json = LogsIngestService::response_json(&ExportLogsServiceResponse {
            partial_success: Some(
                opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess {
                    rejected_log_records: 3,
                    error_message: "rejected".to_string(),
                },
            ),
        });
        assert_eq!(
            json,
            serde_json::json!({
                "partialSuccess": { "rejectedLogRecords": "3", "errorMessage": "rejected" }
            })
        );
        assert_eq!(
            LogsIngestService::response_json(&ExportLogsServiceResponse::default()),
            serde_json::json!({})
        );
    }

    #[test]
    fn unimplemented_maps_to_501_and_back() {
        assert_eq!(
            status_code_for(tonic::Code::Unimplemented),
            StatusCode::NOT_IMPLEMENTED
        );
        assert_eq!(
            grpc_code_for(StatusCode::NOT_IMPLEMENTED),
            tonic::Code::Unimplemented
        );
    }

    #[tokio::test]
    async fn logs_layer_errors_are_rpc_status_in_the_request_encoding() {
        let response = send(rejecting_router(), LOGS_PATH, PROTOBUF_CONTENT_TYPE).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            HeaderValue::from_static(PROTOBUF_CONTENT_TYPE)
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let status = RpcStatus::decode(body.as_ref()).expect("google.rpc.Status");
        assert_eq!(status.code, i32::from(tonic::Code::Unauthenticated));
        assert_eq!(status.message, "Missing or invalid API key");
    }

    /// A span in OTLP/JSON as the specification writes it: ids in hex, 64-bit integers as
    /// decimal strings, and enums as their integer values
    /// (<https://opentelemetry.io/docs/specs/otlp/#json-protobuf-encoding>).
    fn traces_json_body() -> &'static str {
        r#"{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},
            "scopeSpans":[{"scope":{"name":"app.tracer","version":"1.4"},"spans":[{
            "traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174",
            "parentSpanId":"0102030405060708","traceState":"vendor=a","flags":257,"name":"GET /cart",
            "kind":2,"startTimeUnixNano":"1700000000000000001","endTimeUnixNano":"1700000000250000001",
            "attributes":[{"key":"http.status_code","value":{"intValue":"200"}}],"droppedAttributesCount":1,
            "events":[{"timeUnixNano":"1700000000100000000","name":"cache.miss",
                "attributes":[{"key":"key","value":{"stringValue":"cart:42"}}],"droppedAttributesCount":2}],
            "droppedEventsCount":3,
            "links":[{"traceId":"0af7651916cd43dd8448eb211c80319c","spanId":"b7ad6b7169203331",
                "traceState":"vendor=b","attributes":[],"droppedAttributesCount":4,"flags":1}],
            "droppedLinksCount":5,"status":{"message":"upstream timeout","code":2}}]}]}]}"#
    }

    #[test]
    fn traces_json_body_decodes_every_field_including_hex_ids_and_string_int64s() {
        use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
        use opentelemetry_proto::tonic::trace::v1::{span::SpanKind, status::StatusCode};
        let request =
            TracesIngestService::decode_json(traces_json_body().as_bytes()).expect("decodes");
        let resource_spans = &request.resource_spans[0];
        assert_eq!(
            resource_spans
                .resource
                .as_ref()
                .expect("resource")
                .attributes[0]
                .key,
            "service.name"
        );
        let scope_spans = &resource_spans.scope_spans[0];
        assert_eq!(
            scope_spans.scope.as_ref().expect("scope").name,
            "app.tracer"
        );
        let span = &scope_spans.spans[0];
        assert_eq!(
            span.trace_id,
            vec![
                0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f,
                0xc6, 0x0c
            ]
        );
        assert_eq!(
            span.span_id,
            vec![0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74]
        );
        assert_eq!(span.parent_span_id, vec![1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(span.trace_state, "vendor=a");
        assert_eq!(span.flags, 257);
        assert_eq!(span.name, "GET /cart");
        assert_eq!(span.kind, SpanKind::Server as i32);
        assert_eq!(span.start_time_unix_nano, 1_700_000_000_000_000_001);
        assert_eq!(span.end_time_unix_nano, 1_700_000_000_250_000_001);
        assert_eq!(
            span.attributes[0].value,
            Some(AnyValue {
                value: Some(Value::IntValue(200)),
            })
        );
        assert_eq!(span.dropped_attributes_count, 1);
        let event = &span.events[0];
        assert_eq!(event.time_unix_nano, 1_700_000_000_100_000_000);
        assert_eq!(event.name, "cache.miss");
        assert_eq!(event.attributes[0].key, "key");
        assert_eq!(event.dropped_attributes_count, 2);
        assert_eq!(span.dropped_events_count, 3);
        let link = &span.links[0];
        assert_eq!(
            link.trace_id,
            vec![
                0x0a, 0xf7, 0x65, 0x19, 0x16, 0xcd, 0x43, 0xdd, 0x84, 0x48, 0xeb, 0x21, 0x1c, 0x80,
                0x31, 0x9c
            ]
        );
        assert_eq!(
            link.span_id,
            vec![0xb7, 0xad, 0x6b, 0x71, 0x69, 0x20, 0x33, 0x31]
        );
        assert_eq!(link.trace_state, "vendor=b");
        assert_eq!(link.dropped_attributes_count, 4);
        assert_eq!(link.flags, 1);
        assert_eq!(span.dropped_links_count, 5);
        let status = span.status.as_ref().expect("status");
        assert_eq!(status.message, "upstream timeout");
        assert_eq!(status.code, StatusCode::Error as i32);
    }

    #[test]
    fn traces_protobuf_and_json_decode_to_the_same_request() {
        let from_json =
            TracesIngestService::decode_json(traces_json_body().as_bytes()).expect("json");
        let protobuf = from_json.encode_to_vec();
        let from_protobuf =
            decode::<TracesIngestService>(Encoding::Protobuf, &protobuf).expect("protobuf");
        assert_eq!(from_json, from_protobuf);
    }

    #[test]
    fn traces_json_partial_success_uses_the_otlp_json_mapping() {
        let json = TracesIngestService::response_json(&ExportTraceServiceResponse {
            partial_success: Some(
                opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess {
                    rejected_spans: 3,
                    error_message: "rejected".to_string(),
                },
            ),
        });
        assert_eq!(
            json,
            serde_json::json!({
                "partialSuccess": { "rejectedSpans": "3", "errorMessage": "rejected" }
            })
        );
        assert_eq!(
            TracesIngestService::response_json(&ExportTraceServiceResponse::default()),
            serde_json::json!({})
        );
    }

    #[tokio::test]
    async fn traces_layer_errors_are_rpc_status_in_the_request_encoding() {
        let response = send(rejecting_router(), TRACES_PATH, JSON_CONTENT_TYPE).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            HeaderValue::from_static(JSON_CONTENT_TYPE)
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).expect("JSON"),
            serde_json::json!({ "code": 16, "message": "Missing or invalid API key" })
        );
    }

    /// OTLP's names for the profiles signal while it is in development (OTLP specification,
    /// *OTLP/HTTP Request* and *Profiles Development Version*).
    #[test]
    fn profiles_are_received_at_the_paths_otlp_gives_the_development_signal() {
        assert_eq!(PROFILES_PATH, "/v1development/profiles");
        assert_eq!(
            ProfilesIngestService::GRPC_SERVICE,
            "opentelemetry.proto.collector.profiles.v1development.ProfilesService"
        );
        assert_eq!(
            ProfilesIngestService::GRPC_EXPORT_PATH,
            "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export"
        );
        assert_eq!(ProfilesIngestService::NAME, "profiles");
        assert!(is_otlp_path(PROFILES_PATH));
    }

    /// A profiles export as a sender writes it: 64-bit integers as strings, ids in
    /// hexadecimal, and no field that holds its default.
    fn profiles_json_body() -> &'static str {
        r#"{"resourceProfiles":[{"resource":{"attributes":[{"keyStrindex":3,"value":{"stringValueStrindex":4}}]},
        "scopeProfiles":[{"profiles":[{"sampleType":{"typeStrindex":1,"unitStrindex":2},
        "samples":[{"stackIndex":1,"linkIndex":1,"values":["9007199254740993"],"timestampsUnixNano":["1700000000000000001"]}],
        "timeUnixNano":"1700000000000000000","profileId":"0102030405060708090a0b0c0d0e0f10"}]}]}],
        "dictionary":{"mappingTable":[{}],"locationTable":[{},{"address":"4301552"}],"functionTable":[{}],
        "linkTable":[{},{"traceId":"5B8EFFF798038103D269B633813FC60C","spanId":"eee19b7ec3c1b174"}],
        "stringTable":["","cpu","nanoseconds","service.name","checkout"],"attributeTable":[{}],
        "stackTable":[{},{"locationIndices":[1]}]}}"#
    }

    #[test]
    fn profiles_json_body_decodes_hex_ids_string_int64s_and_omitted_fields() {
        let request =
            ProfilesIngestService::decode_json(profiles_json_body().as_bytes()).expect("decodes");
        let dictionary = request.dictionary.as_ref().expect("a dictionary");
        assert_eq!(
            dictionary.link_table[1].trace_id,
            vec![
                0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f,
                0xc6, 0x0c
            ]
        );
        assert_eq!(dictionary.location_table[1].address, 4_301_552);
        assert_eq!(dictionary.stack_table[1].location_indices, vec![1]);
        let resource = request.resource_profiles[0]
            .resource
            .as_ref()
            .expect("a resource");
        assert_eq!(resource.attributes[0].key_strindex, 3);
        let profile = &request.resource_profiles[0].scope_profiles[0].profiles[0];
        assert_eq!(profile.time_unix_nano, 1_700_000_000_000_000_000);
        assert_eq!(profile.profile_id, (1..=16).collect::<Vec<u8>>());
        assert_eq!(profile.samples[0].values, vec![9_007_199_254_740_993]);
        assert_eq!(
            profile.samples[0].timestamps_unix_nano,
            vec![1_700_000_000_000_000_001]
        );
        assert_eq!(profile.samples[0].attribute_indices, Vec::<i32>::new());

        let error = ProfilesIngestService::decode_json(b"{\"resourceProfiles\":7}")
            .expect_err("not an export");
        assert!(error.starts_with("Invalid OTLP JSON body: "), "{error}");
    }

    /// The export of [`profiles_json_body`] as protobuf: built field by field with the
    /// official Python OTLP bindings (opentelemetry-proto 1.46.2) and serialized by them.
    const PROFILES_PROTOBUF_BODY_HEX: &str = concat!(
        "0a490a080a06120240041803123d123b0a0408011002121808011801220881808080808080102a0801002a36fe9c9717",
        "1900002a36fe9c97173a100102030405060708090a0b0c0d0e0f1012620a001200120510f0c586021a002200221c0a10",
        "5b8efff798038103d269b633813fc60c1208eee19b7ec3c1b1742a002a036370752a0b6e616e6f7365636f6e64732a0c",
        "736572766963652e6e616d652a08636865636b6f757432003a003a030a0101",
    );

    fn profiles_protobuf_body() -> Vec<u8> {
        let digits = PROFILES_PROTOBUF_BODY_HEX.as_bytes();
        digits
            .chunks(2)
            .map(|pair| {
                let pair = std::str::from_utf8(pair).expect("ascii");
                u8::from_str_radix(pair, 16).expect("a hexadecimal byte")
            })
            .collect()
    }

    #[test]
    fn profiles_protobuf_and_json_decode_to_the_same_request() {
        let from_json =
            ProfilesIngestService::decode_json(profiles_json_body().as_bytes()).expect("json");
        let protobuf = profiles_protobuf_body();
        assert_eq!(protobuf.len(), 175);
        let from_protobuf =
            decode::<ProfilesIngestService>(Encoding::Protobuf, &protobuf).expect("protobuf");
        assert_eq!(from_json, from_protobuf);
        assert_eq!(
            from_protobuf.resource_profiles[0].scope_profiles[0].profiles[0].samples[0].values,
            vec![9_007_199_254_740_993],
            "the export is not empty"
        );
    }

    /// The cap on JSON values holds for profiles too: a body of many short values would
    /// decode to far more memory than it is bytes.
    #[test]
    fn a_profiles_json_body_over_the_value_cap_is_rejected() {
        let entries = vec!["{}"; MAX_JSON_VALUES].join(",");
        let body = format!("{{\"dictionary\":{{\"stackTable\":[{entries}]}}}}");
        let error = ProfilesIngestService::decode_json(body.as_bytes()).expect_err("over the cap");
        assert!(
            error.contains(&format!("more than {MAX_JSON_VALUES} JSON values")),
            "{error}"
        );
    }

    #[test]
    fn profiles_json_partial_success_uses_the_otlp_json_mapping() {
        let json = ProfilesIngestService::response_json(&ExportProfilesServiceResponse {
            partial_success: Some(
                opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesPartialSuccess {
                    rejected_profiles: 3,
                    error_message: "rejected".to_string(),
                },
            ),
        });
        assert_eq!(
            json,
            serde_json::json!({
                "partialSuccess": { "rejectedProfiles": "3", "errorMessage": "rejected" }
            })
        );
        assert_eq!(
            ProfilesIngestService::response_json(&ExportProfilesServiceResponse::default()),
            serde_json::json!({})
        );
    }

    #[tokio::test]
    async fn profiles_layer_errors_are_rpc_status_in_the_request_encoding() {
        let response = send(rejecting_router(), PROFILES_PATH, JSON_CONTENT_TYPE).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            HeaderValue::from_static(JSON_CONTENT_TYPE)
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).expect("JSON"),
            serde_json::json!({ "code": 16, "message": "Missing or invalid API key" })
        );
    }

    /// The profiles receiver with its decode and its export counted, to show what an export
    /// reaches. It refuses as the real receiver does.
    #[derive(Default)]
    struct CountedProfiles {
        exports: AtomicUsize,
    }

    static PROFILE_DECODES: AtomicUsize = AtomicUsize::new(0);

    impl Signal for CountedProfiles {
        type Request = ExportProfilesServiceRequest;
        type Response = ExportProfilesServiceResponse;
        const NAME: &'static str = ProfilesIngestService::NAME;
        const GRPC_SERVICE: &'static str = ProfilesIngestService::GRPC_SERVICE;
        const GRPC_EXPORT_PATH: &'static str = ProfilesIngestService::GRPC_EXPORT_PATH;

        fn refusal(headers: &HeaderMap) -> Option<String> {
            ProfilesIngestService::refusal(headers)
        }

        fn decode_protobuf(body: &[u8], max_values: usize) -> Result<Self::Request, String> {
            PROFILE_DECODES.fetch_add(1, Ordering::SeqCst);
            decode_protobuf(body, max_values)
        }

        fn decode_json(body: &[u8]) -> Result<Self::Request, String> {
            PROFILE_DECODES.fetch_add(1, Ordering::SeqCst);
            ProfilesIngestService::decode_json(body)
        }

        fn response_json(response: &Self::Response) -> serde_json::Value {
            ProfilesIngestService::response_json(response)
        }

        fn export(
            &self,
            _request: Self::Request,
        ) -> impl Future<Output = Result<Self::Response, tonic::Status>> + Send {
            self.exports.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(ExportProfilesServiceResponse::default()))
        }
    }

    const VERSION_2_REFUSAL: &str = "This export declares OTLP Profiles development version 2, and this version of Spice reads version 1, so the export was not stored. Upgrade Spice, or send version 1. See: https://spiceai.org/docs/components/data-connectors/otlp";

    /// OTLP: a server "MUST reject the request before deserializing it" when the declared
    /// development version is unsupported, malformed or repeated, with `HTTP 400 Bad Request`
    /// or `INVALID_ARGUMENT`; an export that declares none is version 1. One test drives both
    /// transports, since they count decodes in one place.
    #[tokio::test]
    async fn a_profiles_export_of_another_development_version_is_refused_before_it_is_decoded() {
        use tonic::codegen::Service as _;

        let service = CountedProfiles::default();
        let export = ProfilesIngestService::decode_json(profiles_json_body().as_bytes())
            .expect("decodes")
            .encode_to_vec();
        let http_headers = |versions: &[&str], content_type: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
            for version in versions {
                headers.append(
                    "OTLP-Profiles-Development-Version",
                    HeaderValue::from_str(version).expect("a header value"),
                );
            }
            headers
        };

        // OTLP/HTTP: refused with 400 and a `google.rpc.Status` in the request's encoding.
        for versions in [&["2"][..], &["1", "1"], &["01"], &[""]] {
            let response = handle(
                &service,
                &http_headers(versions, PROTOBUF_CONTENT_TYPE),
                Bytes::from(export.clone()),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{versions:?}");
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let status = RpcStatus::decode(body.as_ref()).expect("google.rpc.Status");
            assert_eq!(status.code, i32::from(tonic::Code::InvalidArgument));
            if versions == ["2"] {
                assert_eq!(status.message, VERSION_2_REFUSAL);
            }
        }
        let response = handle(
            &service,
            &http_headers(&["2"], JSON_CONTENT_TYPE),
            Bytes::from_static(profiles_json_body().as_bytes()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).expect("JSON"),
            serde_json::json!({ "code": 3, "message": VERSION_2_REFUSAL })
        );
        // A refused export is not decoded even when its body is not an export at all.
        let response = handle(
            &service,
            &http_headers(&["2"], PROTOBUF_CONTENT_TYPE),
            Bytes::from_static(b"\xff\xff\xff"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            PROFILE_DECODES.load(Ordering::SeqCst),
            0,
            "nothing was decoded"
        );
        assert_eq!(
            service.exports.load(Ordering::SeqCst),
            0,
            "nothing was stored"
        );

        // OTLP/gRPC: the same refusal as `INVALID_ARGUMENT`, from the request's metadata.
        let grpc_request = |versions: &[&str]| {
            let mut request = tonic::codegen::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "http://localhost{}",
                    CountedProfiles::GRPC_EXPORT_PATH
                ))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("te", "trailers");
            for version in versions {
                request = request.header("otlp-profiles-development-version", *version);
            }
            request
                .body(http_body_util::Full::new(Bytes::from(grpc_frame(&export))))
                .expect("request")
        };
        let mut grpc = GrpcService::new(CountedProfiles::default(), None);
        for versions in [&["2"][..], &["1", "1"], &["v1"]] {
            let response = local_operator()
                .scope(grpc.call(grpc_request(versions)))
                .await
                .expect("infallible");
            assert_eq!(
                response
                    .headers()
                    .get("grpc-status")
                    .map(HeaderValue::as_bytes),
                Some(&b"3"[..]),
                "{versions:?}"
            );
            if versions == ["2"] {
                let message = response.headers().get("grpc-message").expect("a message");
                let message = percent_encoding::percent_decode(message.as_bytes())
                    .decode_utf8()
                    .expect("UTF-8");
                assert_eq!(message, VERSION_2_REFUSAL);
            }
        }
        assert_eq!(
            PROFILE_DECODES.load(Ordering::SeqCst),
            0,
            "nothing was decoded"
        );
        assert_eq!(
            grpc.inner.exports.load(Ordering::SeqCst),
            0,
            "nothing was stored"
        );

        // Version 1, declared or not, is decoded and stored, over both transports.
        for versions in [&[][..], &["1"]] {
            let response = handle(
                &service,
                &http_headers(versions, PROTOBUF_CONTENT_TYPE),
                Bytes::from(export.clone()),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK, "{versions:?}");
            let response = local_operator()
                .scope(grpc.call(grpc_request(versions)))
                .await
                .expect("infallible");
            assert_eq!(response.headers().get("grpc-status"), None, "{versions:?}");
        }
        assert_eq!(PROFILE_DECODES.load(Ordering::SeqCst), 4);
        assert_eq!(service.exports.load(Ordering::SeqCst), 2);
        assert_eq!(grpc.inner.exports.load(Ordering::SeqCst), 2);
    }
}
