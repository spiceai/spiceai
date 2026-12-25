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

//! Requests with malformed bodies sent through the runtime's own routes with API key
//! authentication: a caller without write access must be refused before a route reads or
//! parses its body, so the refusal never reveals the route's request schema.

use std::sync::Arc;

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use http_body_util::BodyExt;
use runtime_auth::{HttpAuth, api_key::ApiKeyAuth, layer::http::AuthLayer};
use runtime_search::search_engine::{SearchEngine, parse_explicit_primary_keys};
use serde_json::Value;
use spicepod::component::runtime::{ApiKey, CorsConfig};
use tower::ServiceExt;

use runtime::{Runtime, config::Config};

pub(super) const READ_ONLY_KEY: &str = "read-only-test-key";
pub(super) const READ_WRITE_KEY: &str = "read-write-test-key";
const WRITE_REFUSAL: &str = "API key does not allow write access";

/// Every route that needs write access, with whether its handler parses a JSON body.
fn write_routes() -> Vec<(Method, &'static str, bool)> {
    vec![
        (Method::GET, "/v1/sql/active", false),
        (
            Method::POST,
            "/v1/sql/00000000-0000-0000-0000-000000000000/cancel",
            false,
        ),
        (Method::POST, "/v1/datasets/missing/cdc", false),
        (Method::POST, "/v1/metrics", false),
        (Method::POST, "/v1/logs", false),
        (Method::POST, "/v1/traces", false),
        (Method::POST, "/v1development/profiles", false),
        (
            Method::POST,
            "/v1/datasets/missing/acceleration/refresh",
            true,
        ),
        (Method::PATCH, "/v1/datasets/missing/acceleration", true),
        (Method::POST, "/v1/packages/generate", true),
        (Method::POST, "/v1/queries/missing/cancel", false),
    ]
}

/// A body the JSON extractor rejects for its syntax (400) and one it rejects for its
/// `Content-Type` (415).
const MALFORMED_JSON: (&str, &str) = ("application/json", "{");
const WRONG_CONTENT_TYPE: (&str, &str) = ("text/plain", "not json");
/// Well-formed JSON with every field missing: a JSON route that requires a field answers 422
/// naming it.
const EMPTY_OBJECT: (&str, &str) = ("application/json", "{}");

/// The runtime's HTTP routes, with API key authentication when `auth` is set, on a listener
/// bound only to loopback.
pub(super) async fn routes(auth: bool) -> Router {
    routes_on(auth, "127.0.0.1:8090").await
}

/// The runtime's HTTP routes, with API key authentication when `auth` is set, on a listener
/// bound to `bind_address`.
async fn routes_on(auth: bool, bind_address: &str) -> Router {
    let rt = Arc::new(
        Runtime::builder()
            .with_app(app::AppBuilder::new("write_access").build())
            .build()
            .await,
    );
    let search = Arc::new(SearchEngine::new(
        rt.datafusion() as Arc<dyn runtime_query_engine::query_engine::QueryEngine>,
        parse_explicit_primary_keys(rt.app()).await.into(),
        runtime::search::util::RuntimeTableProviderExplorer,
    ));
    let auth_layer = auth.then(|| {
        AuthLayer::new(Arc::new(ApiKeyAuth::new(vec![
            ApiKey::parse_str(&format!("{READ_ONLY_KEY}:ro")),
            ApiKey::parse_str(&format!("{READ_WRITE_KEY}:rw")),
        ])) as Arc<dyn HttpAuth + Send + Sync>)
    });
    let request_origin = Arc::new(super::host_policy::RequestOriginPolicy::new(
        auth_layer.is_some(),
        None,
        &CorsConfig::default(),
        false,
    ));
    super::routes::routes(
        &rt,
        Arc::new(
            Config::new().with_http_bind_address(bind_address.parse().expect("a socket address")),
        ),
        search,
        auth_layer,
        &CorsConfig::default(),
        false,
        request_origin,
    )
}

async fn send(
    routes: &Router,
    method: &Method,
    path: &str,
    api_key: Option<&str>,
    body: (&str, &'static str),
) -> (StatusCode, String) {
    send_with_headers(routes, method, path, api_key, &[], body).await
}

async fn send_with_headers(
    routes: &Router,
    method: &Method,
    path: &str,
    api_key: Option<&str>,
    headers: &[(&str, &str)],
    (content_type, body): (&str, &'static str),
) -> (StatusCode, String) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, content_type);
    if let Some(api_key) = api_key {
        request = request.header("x-api-key", api_key);
    }
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body)).expect("request");
    let response = routes.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn read_only_caller_is_refused_before_the_body_is_parsed() {
    let routes = routes(true).await;
    for (method, path, _) in write_routes() {
        for body in [MALFORMED_JSON, WRONG_CONTENT_TYPE, EMPTY_OBJECT] {
            let (status, text) = send(&routes, &method, path, Some(READ_ONLY_KEY), body).await;
            let message = serde_json::from_str::<Value>(&text)
                .ok()
                .and_then(|value| value["message"].as_str().map(ToString::to_string));
            assert_eq!(
                (status, message.as_deref()),
                (StatusCode::FORBIDDEN, Some(WRITE_REFUSAL)),
                "{method} {path} with a read-only key and a {} body {:?} answered {status}: {text}",
                body.0,
                body.1,
            );
        }
    }
}

#[tokio::test]
async fn anonymous_caller_is_refused_before_the_body_is_parsed() {
    let routes = routes(true).await;
    for (method, path, _) in write_routes() {
        for body in [MALFORMED_JSON, WRONG_CONTENT_TYPE, EMPTY_OBJECT] {
            let (status, text) = send(&routes, &method, path, None, body).await;
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {path} without a key and a {} body {:?} answered {status}: {text}",
                body.0,
                body.1,
            );
        }
    }
}

/// The refusal of a write route for a request without credentials on a runtime without
/// `runtime.auth` that the listener serves read-only.
const ANONYMOUS_WRITE_REFUSAL: &str = "This route changes data, and the request has no credentials, which this runtime serves read-only because it reached Spice over the network or through a proxy and `runtime.auth` is not configured. Configure `runtime.auth` with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`) and send it with the request. See https://spiceai.org/docs/api/auth";

/// Without `runtime.auth`, a listener beyond loopback serves a request without credentials
/// read-only, and so does a loopback-only listener when the request came through a proxy:
/// every write route refuses it with `403` before reading the body.
#[tokio::test]
async fn anonymous_caller_beyond_loopback_is_read_only() {
    let beyond_loopback = [
        routes_on(false, "0.0.0.0:8090").await,
        routes_on(false, "[::]:8090").await,
    ];
    let loopback = routes(false).await;
    for (method, path, _) in write_routes() {
        let mut answers = Vec::new();
        for routes in &beyond_loopback {
            answers.push(send(routes, &method, path, None, EMPTY_OBJECT).await);
        }
        for forwarded in [
            ("x-forwarded-for", "192.0.2.60"),
            ("forwarded", "for=192.0.2.60"),
            ("x-real-ip", "192.0.2.60"),
            ("via", "1.1 proxy.example"),
        ] {
            answers.push(
                send_with_headers(&loopback, &method, path, None, &[forwarded], EMPTY_OBJECT).await,
            );
        }
        for (status, text) in answers {
            let message = serde_json::from_str::<Value>(&text)
                .ok()
                .and_then(|value| value["message"].as_str().map(ToString::to_string));
            assert_eq!(
                (status, message.as_deref()),
                (StatusCode::FORBIDDEN, Some(ANONYMOUS_WRITE_REFUSAL)),
                "{method} {path} without credentials answered {status}: {text}",
            );
        }
    }
}

/// A read-write caller gets exactly the answer the same request gets when the runtime has no
/// authentication and listens only on loopback (the local operator), including the JSON
/// extractor's 400, 415 and 422.
#[tokio::test]
async fn read_write_caller_gets_the_unauthenticated_answer() {
    let authenticated = routes(true).await;
    let unauthenticated = routes(false).await;
    for (method, path, parses_json) in write_routes() {
        for body in [MALFORMED_JSON, WRONG_CONTENT_TYPE, EMPTY_OBJECT] {
            let read_write = send(&authenticated, &method, path, Some(READ_WRITE_KEY), body).await;
            let anonymous = send(&unauthenticated, &method, path, None, body).await;
            assert_eq!(
                read_write, anonymous,
                "{method} {path} with a {} body {:?}: a read-write key and no authentication answered differently",
                body.0, body.1,
            );
            assert_ne!(
                read_write.0,
                StatusCode::FORBIDDEN,
                "{method} {path}: a read-write key was refused: {}",
                read_write.1
            );
            if parses_json {
                let expected = if body == MALFORMED_JSON {
                    StatusCode::BAD_REQUEST
                } else if body == WRONG_CONTENT_TYPE {
                    StatusCode::UNSUPPORTED_MEDIA_TYPE
                } else {
                    continue;
                };
                assert_eq!(
                    read_write.0, expected,
                    "{method} {path} with a {} body {:?}: {}",
                    body.0, body.1, read_write.1
                );
            }
        }
    }

    let missing = |field: &str| {
        format!(
            "Failed to deserialize the JSON body into the target type: missing field `{field}` at line 1 column 2"
        )
    };
    for (path, expected_body) in [
        // `/v1/packages/generate` answers every error with a JSON `{"error": …}` body.
        (
            "/v1/packages/generate",
            serde_json::json!({ "error": missing("from") }).to_string(),
        ),
    ] {
        let answer = send(
            &authenticated,
            &Method::POST,
            path,
            Some(READ_WRITE_KEY),
            EMPTY_OBJECT,
        )
        .await;
        assert_eq!(
            answer,
            (StatusCode::UNPROCESSABLE_ENTITY, expected_body),
            "POST {path} with a read-write key and `{{}}`"
        );
    }
}

/// The write-access layer covers only the write routes: a read-only caller still reads.
#[tokio::test]
async fn read_only_caller_still_reads() {
    let routes = routes(true).await;
    let (status, text) = send(
        &routes,
        &Method::GET,
        "/v1/datasets",
        Some(READ_ONLY_KEY),
        ("application/json", ""),
    )
    .await;
    assert_eq!(
        (status, text.as_str()),
        (StatusCode::OK, "[]"),
        "GET /v1/datasets with a read-only key"
    );
}

/// Every response to the deprecated `POST /v1/packages/generate` carries its `Deprecation` and
/// `Link` headers, the refusals of the layers in front of its handler included: authentication
/// (401), write access (403) and the request body limit (413). Another route carries neither.
#[tokio::test]
async fn every_package_generate_response_carries_the_deprecation_headers() {
    const DEPRECATION: &str = "@1794873600";
    const LINK: &str = "<https://spiceai.org/docs/api/http/packages#deprecation>; rel=\"deprecation\"; type=\"text/html\"";
    // One byte over the 128 MiB limit on authenticated request bodies. The limit refuses a
    // declared length before it reads the body.
    let over_the_body_limit = (128 * 1024 * 1024 + 1).to_string();

    let routes = routes(true).await;
    let cases = [
        (
            "/v1/packages/generate",
            None,
            None,
            StatusCode::UNAUTHORIZED,
            Some((DEPRECATION, LINK)),
        ),
        (
            "/v1/packages/generate",
            Some("wrong-key"),
            None,
            StatusCode::UNAUTHORIZED,
            Some((DEPRECATION, LINK)),
        ),
        (
            "/v1/packages/generate",
            Some(READ_ONLY_KEY),
            None,
            StatusCode::FORBIDDEN,
            Some((DEPRECATION, LINK)),
        ),
        (
            "/v1/packages/generate",
            Some(READ_WRITE_KEY),
            None,
            StatusCode::BAD_REQUEST,
            Some((DEPRECATION, LINK)),
        ),
        (
            "/v1/packages/generate",
            Some(READ_WRITE_KEY),
            Some(over_the_body_limit.as_str()),
            StatusCode::PAYLOAD_TOO_LARGE,
            Some((DEPRECATION, LINK)),
        ),
        (
            "/v1/datasets/missing/acceleration/refresh",
            None,
            None,
            StatusCode::UNAUTHORIZED,
            None,
        ),
        (
            "/v1/datasets/missing/acceleration/refresh",
            Some(READ_WRITE_KEY),
            Some(over_the_body_limit.as_str()),
            StatusCode::PAYLOAD_TOO_LARGE,
            None,
        ),
    ];
    let mut answers = Vec::new();
    let mut expected = Vec::new();
    for (path, api_key, content_length, status, headers) in cases {
        let mut request = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(api_key) = api_key {
            request = request.header("x-api-key", api_key);
        }
        if let Some(content_length) = content_length {
            request = request.header(header::CONTENT_LENGTH, content_length);
        }
        let request = request.body(Body::from("{")).expect("request");
        let response = routes.clone().oneshot(request).await.expect("response");
        let value_of = |name: &str| {
            response
                .headers()
                .get(name)
                .map(|value| value.to_str().expect("an ASCII header").to_string())
        };
        let request =
            format!("POST {path} with key {api_key:?} and Content-Length {content_length:?}");
        answers.push((
            request.clone(),
            response.status(),
            value_of("deprecation"),
            value_of("link"),
        ));
        expected.push((
            request,
            status,
            headers.map(|(deprecation, _)| deprecation.to_string()),
            headers.map(|(_, link)| link.to_string()),
        ));
    }
    // Compared all at once, so a failure lists every request that answered differently.
    assert_eq!(answers, expected);
}

/// An OTLP export is bounded by the request body limit of the authenticated routes, 128 MiB,
/// which is the bound the OTLP receiver states for an OTLP/HTTP body. A body extractor
/// buffers 2 MiB unless a route says otherwise, and an exporter does not retry the 413 it
/// would get for a larger export.
#[tokio::test]
async fn an_otlp_route_takes_an_export_larger_than_a_body_extractor_buffers_by_default() {
    let routes = routes(true).await;
    let post = |path: &'static str, body: String| {
        let routes = routes.clone();
        async move {
            let request = Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-api-key", READ_WRITE_KEY)
                .body(Body::from(body))
                .expect("request");
            routes.oneshot(request).await.expect("response").status()
        }
    };
    // An export of no records, with 3 MiB in a field no OTLP message has: a reader of
    // OTLP/JSON ignores it.
    let padding = "x".repeat(3 * 1024 * 1024);
    for (path, field) in [
        ("/v1/metrics", "resourceMetrics"),
        ("/v1/logs", "resourceLogs"),
        ("/v1/traces", "resourceSpans"),
        ("/v1development/profiles", "resourceProfiles"),
    ] {
        let small = format!(r#"{{"{field}":[],"padding":"x"}}"#);
        assert_eq!(post(path, small).await, StatusCode::OK, "{path}");
        let large = format!(r#"{{"{field}":[],"padding":"{padding}"}}"#);
        assert_eq!(post(path, large).await, StatusCode::OK, "{path}");
    }
    // The limit of the authenticated routes still bounds an export.
    let over = "x".repeat(128 * 1024 * 1024 + 1);
    assert_eq!(
        post("/v1development/profiles", over).await,
        StatusCode::PAYLOAD_TOO_LARGE
    );
}

/// An authenticated route reads a body up to the 128 MiB limit, not only up to the 2 MiB axum's
/// extractors stop at by default: a chat request with an image, or an `INSERT` of many rows, is
/// often larger than that. A body that declares no length is held to the same limit.
#[tokio::test]
async fn a_request_body_is_read_up_to_the_authenticated_limit() {
    const MIB: usize = 1024 * 1024;
    /// One byte over the default limit of axum's extractors.
    const OVER_AXUM_DEFAULT: usize = 2 * MIB + 1;

    let routes = routes(true).await;
    let post = async |path: &str, content_type: &str, body: Body| {
        let request = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::CONTENT_TYPE, content_type)
            .header("x-api-key", READ_WRITE_KEY)
            .body(body)
            .expect("request");
        let response = routes.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("response body")
            .to_bytes();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    };

    // `Bytes`: the query reads the whole literal, so its length shows nothing was cut.
    let literal = "y".repeat(OVER_AXUM_DEFAULT);
    let sql = format!("SELECT length('{literal}') AS n");
    assert_eq!(
        post("/v1/sql", "text/plain", Body::from(sql)).await,
        (StatusCode::OK, format!("[{{\"n\":{OVER_AXUM_DEFAULT}}}]")),
    );

    // `Json`: the request is parsed and reaches the handler, which knows no such model. The route
    // exists only with the `models` feature.
    if cfg!(feature = "models") {
        let chat = serde_json::json!({
            "model": "missing",
            "messages": [{"role": "user", "content": literal}],
        });
        assert_eq!(
            post(
                "/v1/chat/completions",
                "application/json",
                Body::from(chat.to_string()),
            )
            .await,
            (
                StatusCode::NOT_FOUND,
                "model 'missing' not found".to_string()
            ),
        );
    }

    // No `Content-Length`, so only reading the body shows that it is over the limit.
    let chunk = axum::body::Bytes::from(vec![b' '; MIB]);
    let chunks = (0..129).map(move |_| Ok::<_, std::convert::Infallible>(chunk.clone()));
    let (status, _) = post(
        "/v1/sql",
        "text/plain",
        Body::from_stream(futures::stream::iter(chunks)),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
}
