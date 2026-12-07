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

//! HTTP CDC ingest endpoint for Debezium source plugins → Spice (no Kafka).
//!
//! `POST /v1/datasets/{name}/cdc`
//!
//! Accepts Debezium change events as:
//! - **JSON** (`application/json`, `application/vnd.debezium+json`) — single
//!   object, array, or NDJSON
//! - **Avro** (`application/avro`, `application/vnd.debezium+avro`) — Confluent
//!   wire format with `schema_registry_url`, or raw Avro with `X-Avro-Schema` /
//!   dataset `avro_schema` param
//!
//! The request blocks until the change batch is applied to the accelerator
//! (ack), so Debezium Server / Embedded sinks can commit offsets safely.

use std::sync::Arc;

use app::App;
use axum::{
    Extension, Json,
    body::Bytes,
    extract::Path,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde_json::json;
use tokio::sync::RwLock;

#[cfg(feature = "debezium")]
use axum::http::header;
#[cfg(feature = "debezium")]
use runtime::dataconnector::cdc_ingest::{self, Error as IngestError};
#[cfg(any(feature = "debezium", feature = "openapi"))]
use serde::Serialize;

#[cfg(any(feature = "debezium", feature = "openapi"))]
#[derive(Debug, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(
    not(feature = "debezium"),
    expect(
        dead_code,
        reason = "constructed only on the debezium ingest path; still referenced by the OpenAPI schema and serialization derives"
    )
)]
pub struct CdcIngestResponse {
    /// Number of change rows applied.
    pub applied: usize,
    /// Dataset that received the changes.
    pub dataset: String,
}

/// Ingest Debezium CDC changes
///
/// Push Debezium change events (JSON or Avro) directly into an accelerated
/// dataset configured with `from: cdc:…` and `refresh_mode: changes`. No Kafka
/// is required — use this as a Debezium Server / Embedded Engine sink.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1/datasets/{name}/cdc",
    operation_id = "post_dataset_cdc",
    tag = "Datasets",
    params(
        ("name" = String, Path, description = "Dataset name (must match a `from: cdc:…` dataset)")
    ),
    request_body(
        description = "Debezium change event(s) as JSON or Avro",
        content(
            (serde_json::Value = "application/json"),
            (serde_json::Value = "application/vnd.debezium+json"),
            (Vec<u8> = "application/avro"),
            (Vec<u8> = "application/vnd.debezium+avro"),
        )
    ),
    responses(
        (status = 200, description = "Changes applied", body = CdcIngestResponse),
        (status = 400, description = "Invalid body or format"),
        (status = 409, description = "Another instance writes the dataset; send the push to it"),
        (status = 404, description = "Dataset not registered for CDC ingest"),
        (status = 403, description = "Write access required"),
        (status = 504, description = "Timed out waiting for capacity or apply"),
        (status = 503, description = "Change stream stopped (dataset unloaded or reloading)"),
        (status = 501, description = "CDC ingest requires the debezium feature in this build"),
    )
))]
pub(crate) async fn post(
    Extension(app): Extension<Arc<RwLock<Option<Arc<App>>>>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    #[cfg(not(feature = "debezium"))]
    {
        let _ = (app, name, headers, body);
        (
            StatusCode::NOT_IMPLEMENTED,
            Json(json!({
                "message": "CDC ingest requires the debezium feature to be enabled in this spiced build"
            })),
        )
            .into_response()
    }

    #[cfg(feature = "debezium")]
    {
        let content_type = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok());
        let avro_schema = headers
            .get("x-avro-schema")
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);

        match cdc_ingest::ingest_http_body(&name, content_type, &body, avro_schema).await {
            Ok(applied) => (
                StatusCode::OK,
                Json(CdcIngestResponse {
                    applied,
                    dataset: name,
                }),
            )
                .into_response(),
            Err(e @ IngestError::NotRegistered { .. }) => {
                match refused_off_writer(&app, &name).await {
                    Some(message) => {
                        (StatusCode::CONFLICT, Json(json!({ "message": message }))).into_response()
                    }
                    None => ingest_error_response(&e),
                }
            }
            Err(e) => ingest_error_response(&e),
        }
    }
}

/// The `cdc:` dataset a push to `/v1/datasets/{name}/cdc` is for, as its
/// parsed name, which the runtime status keys its writer by; `None` when no
/// `cdc:` dataset has that name.
///
/// A push finds a dataset by the names the ingest registry keys it by: its
/// parsed name, unquoted (`'"events"'` in a Spicepod is `events`), and that
/// name's bare table name, so the writer accepts the push a refusal points
/// to. Only datasets whose source is `cdc` (`from: cdc:…`, `cdc/…` or
/// `cdc://…`) are registered, so only they are matched: a dataset of another
/// kind never hides a `cdc` dataset's bare name. An exact
/// name wins over another `cdc:` dataset's bare table name. The parsed
/// name is returned as it is, never parsed again from its unquoted text,
/// which would fold a quoted mixed-case name (`'"Events"'`) to lowercase.
#[cfg(feature = "debezium")]
fn pushed_cdc_dataset(
    datasets: &[spicepod::component::dataset::Dataset],
    name: &str,
) -> Option<datafusion::common::TableReference> {
    use datafusion::common::TableReference;

    let registered: Vec<(TableReference, String)> = datasets
        .iter()
        .filter(|dataset| is_cdc_source(&dataset.from))
        .map(|dataset| {
            let parsed = TableReference::parse_str(&dataset.name);
            let key = parsed.to_string();
            (parsed, key)
        })
        .collect();
    registered
        .iter()
        .find(|(_, key)| key == name)
        .or_else(|| {
            registered
                .iter()
                .find(|(_, key)| key.rsplit('.').next() == Some(name))
        })
        .map(|(parsed, _)| parsed.clone())
}

/// Whether `from` selects the `cdc` connector, as the runtime reads a
/// dataset's source: the text before the first `://`, `:` or `/`.
#[cfg(feature = "debezium")]
fn is_cdc_source(from: &str) -> bool {
    runtime_component::find_first_delimiter(from).is_some_and(|(at, _)| &from[..at] == "cdc")
}

/// The refusal of a push to `name` on an instance that does not write it: the
/// change stream that applies pushes runs only on the instance that writes the
/// dataset's shared acceleration. `None` unless `name` is a `from: cdc:…`
/// dataset whose shared acceleration another instance, named by its lease,
/// writes.
#[cfg(feature = "debezium")]
async fn refused_off_writer(app: &RwLock<Option<Arc<App>>>, name: &str) -> Option<String> {
    let dataset = {
        let app = tokio::time::timeout(std::time::Duration::from_secs(5), app.read())
            .await
            .ok()?;
        pushed_cdc_dataset(&app.as_ref()?.datasets, name)?
    };
    let context = runtime_request_context::RequestContext::current(
        runtime_request_context::AsyncMarker::new().await,
    );
    let df = runtime::datafusion::request_context_extension::get_current_datafusion(&context);
    match df.runtime_status().dataset_writer(&dataset) {
        // Only a writer the lease names: while none is known this instance may
        // be about to take the dataset over, so the push is not refused.
        runtime_status::WriterKnown::Shared(Some(writer))
            if writer != util::instance_id::instance_id() =>
        {
            Some(runtime_status::write_refused_off_writer_message(
                &dataset.to_string(),
                Some(&writer),
            ))
        }
        _ => None,
    }
}

#[cfg(feature = "debezium")]
fn ingest_error_response(err: &IngestError) -> Response {
    let (status, message) = match err {
        IngestError::NotRegistered { .. } => (StatusCode::NOT_FOUND, err.to_string()),
        IngestError::UnsupportedFormat { .. }
        | IngestError::Decode { .. }
        | IngestError::ApplyFailed { .. } => (StatusCode::BAD_REQUEST, err.to_string()),
        IngestError::ChannelClosed { .. } => (StatusCode::SERVICE_UNAVAILABLE, err.to_string()),
        IngestError::ApplyTimeout { .. } => (StatusCode::GATEWAY_TIMEOUT, err.to_string()),
    };
    (status, Json(json!({ "message": message }))).into_response()
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "debezium")]
    #[test]
    fn a_push_finds_its_cdc_dataset_by_the_name_the_registry_keys() {
        use super::pushed_cdc_dataset;
        use datafusion::common::TableReference;
        use spicepod::component::dataset::Dataset;

        let datasets = [
            Dataset::new("cdc:events", r#""events""#),
            Dataset::new("cdc:Mixed", r#""Mixed""#),
            Dataset::new("cdc:orders", "shop.orders"),
            Dataset::new("cdc:lines", "shop.lines"),
            Dataset::new("cdc:lines", "lines"),
            Dataset::new("postgres:public.items", "items"),
            Dataset::new("cdc:items", "shop.items"),
            Dataset::new("postgres:public.goods", "goods"),
            Dataset::new("cdc/slashed", "slashed"),
            Dataset::new("cdc://schemed", "schemed"),
            Dataset::new("cdcx:prefixed", "prefixed"),
        ];
        // A quoted name is found by its unquoted text, and keeps its case.
        assert_eq!(
            pushed_cdc_dataset(&datasets, "events"),
            Some(TableReference::bare("events"))
        );
        assert_eq!(
            pushed_cdc_dataset(&datasets, "Mixed"),
            Some(TableReference::bare("Mixed"))
        );
        // A qualified name, and its bare table name.
        assert_eq!(
            pushed_cdc_dataset(&datasets, "shop.orders"),
            Some(TableReference::partial("shop", "orders"))
        );
        assert_eq!(
            pushed_cdc_dataset(&datasets, "orders"),
            Some(TableReference::partial("shop", "orders"))
        );
        // An exact name wins over another dataset's bare table name.
        assert_eq!(
            pushed_cdc_dataset(&datasets, "lines"),
            Some(TableReference::bare("lines"))
        );
        // A dataset of another kind does not hide a `cdc:` dataset's bare name.
        assert_eq!(
            pushed_cdc_dataset(&datasets, "items"),
            Some(TableReference::partial("shop", "items"))
        );
        // Only a `cdc:` dataset takes pushes, and only a dataset's names find it.
        // Every spelling of the `cdc` source the runtime accepts.
        assert_eq!(
            pushed_cdc_dataset(&datasets, "slashed"),
            Some(TableReference::bare("slashed"))
        );
        assert_eq!(
            pushed_cdc_dataset(&datasets, "schemed"),
            Some(TableReference::bare("schemed"))
        );
        assert_eq!(pushed_cdc_dataset(&datasets, "prefixed"), None);
        assert_eq!(pushed_cdc_dataset(&datasets, "goods"), None);
        assert_eq!(pushed_cdc_dataset(&datasets, "missing"), None);
        assert_eq!(pushed_cdc_dataset(&datasets, "mixed"), None);
        assert_eq!(pushed_cdc_dataset(&datasets, r#""events""#), None);
    }

    #[cfg(feature = "debezium")]
    mod ingest {
        use std::sync::Arc;

        use super::super::*;
        use arrow::datatypes::{DataType, Field, Schema};
        use axum::http::{HeaderValue, header};
        use http_body_util::BodyExt;

        #[tokio::test]
        async fn recursive_avro_schema_header_returns_bad_request() {
            let dataset = "test_recursive_avro_schema";
            let registration = runtime::dataconnector::cdc_ingest::register_test_handle(
                dataset,
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
                vec!["id".to_string()],
            );

            let schema = r#"{"type": "record", "name": "Envelope", "fields": [
                {"name": "after", "type": ["null", {"type": "record", "name": "Node", "fields": [
                    {"name": "id", "type": "long"},
                    {"name": "next", "type": ["null", "Node"]}
                ]}]},
                {"name": "op", "type": "string"}
            ]}"#
            .replace('\n', " ");
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/avro"),
            );
            headers.insert(
                "x-avro-schema",
                HeaderValue::from_str(&schema).expect("header value"),
            );

            // A one-byte body: `after` is the null branch and the datum ends there.
            let response = post(
                Extension(Arc::new(RwLock::new(None))),
                Path(dataset.to_string()),
                headers,
                Bytes::from_static(&[0]),
            )
            .await;
            drop(registration);

            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = response
                .into_body()
                .collect()
                .await
                .expect("response body")
                .to_bytes();
            let body: serde_json::Value = serde_json::from_slice(&body).expect("JSON body");
            assert_eq!(
                body["message"],
                "Failed to decode CDC body for dataset 'test_recursive_avro_schema': Invalid Avro schema: record 'Node' contains itself, directly or through other types. CDC ingest does not accept recursive Avro schemas; send a schema without self-referencing records"
            );
        }
    }
}
