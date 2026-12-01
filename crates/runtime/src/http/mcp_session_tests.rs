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

//! Legacy `/v1/mcp` sessions through the runtime's own routes with API key authentication:
//! a session answers only the principal that created it, and any other principal gets the
//! answer an unknown session id gets.

use std::time::Duration;

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

use super::write_access_tests::{READ_ONLY_KEY, READ_WRITE_KEY, routes};

/// The read-write key creates the sessions; the read-only key is another principal.
const OWNER: &str = READ_WRITE_KEY;
const OTHER: &str = READ_ONLY_KEY;
const VERSION: &str = "2025-06-18";
/// A UUID no session has.
const UNKNOWN_SESSION: &str = "00000000-0000-4000-8000-000000000000";
const EVENT_STREAM: &str = "text/event-stream";

/// Status, `Content-Type` and body of a response. The body of a POST's event stream is its
/// first JSON-RPC message; a GET's event stream stays open, so its body is not read.
#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: StatusCode,
    content_type: Option<String>,
    body: String,
}

fn request(
    method: Method,
    key: &str,
    session: Option<&str>,
    body: Option<&Value>,
) -> Request<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri("/v1/mcp")
        .header(header::HOST, "127.0.0.1:8090")
        .header("x-api-key", key)
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("mcp-protocol-version", VERSION);
    if let Some(session) = session {
        request = request.header("mcp-session-id", session);
    }
    let body = match body {
        Some(body) => {
            request = request.header(header::CONTENT_TYPE, "application/json");
            Body::from(body.to_string())
        }
        None => Body::empty(),
    };
    request.body(body).expect("MCP request")
}

async fn send(routes: &Router, request: Request<Body>) -> (Answer, Option<String>) {
    let is_get = request.method() == Method::GET;
    let response = routes.clone().oneshot(request).await.expect("MCP response");
    let status = response.status();
    let header = |name| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(ToString::to_string)
    };
    let content_type = header(header::CONTENT_TYPE.as_str());
    let session = header("mcp-session-id");
    let is_stream = content_type
        .as_deref()
        .is_some_and(|value| value.starts_with(EVENT_STREAM));
    let mut body = response.into_body();
    let text = if is_stream && is_get {
        String::new()
    } else if is_stream {
        tokio::time::timeout(Duration::from_secs(10), async move {
            let mut events = String::new();
            while let Some(frame) = body.frame().await {
                if let Some(data) = frame.expect("MCP event stream").data_ref() {
                    events.push_str(&String::from_utf8_lossy(data));
                }
                if let Some(message) = events.lines().find_map(|line| {
                    line.strip_prefix("data:")
                        .map(str::trim)
                        .filter(|data| !data.is_empty())
                }) {
                    return message.to_string();
                }
            }
            events
        })
        .await
        .expect("the first MCP message within 10 s")
    } else {
        let bytes = body.collect().await.expect("MCP body").to_bytes();
        String::from_utf8_lossy(&bytes).into_owned()
    };
    (
        Answer {
            status,
            content_type,
            body: text,
        },
        session,
    )
}

/// Starts a legacy session as `key` and returns its id.
async fn initialize(routes: &Router, key: &str) -> String {
    let initialize = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": VERSION,
            "capabilities": {},
            "clientInfo": { "name": "session-test", "version": "1.0.0" },
        },
    });
    let (answer, session) = send(routes, request(Method::POST, key, None, Some(&initialize))).await;
    let message: Value = serde_json::from_str(&answer.body).expect("initialize result is JSON");
    assert_eq!(
        (
            answer.status,
            &message["id"],
            &message["result"]["protocolVersion"]
        ),
        (StatusCode::OK, &json!(1), &json!(VERSION)),
        "initialize: {answer:?}"
    );
    let session = session.expect("initialize answers with an Mcp-Session-Id");
    let initialized = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
    let (answer, _) = send(
        routes,
        request(Method::POST, key, Some(&session), Some(&initialized)),
    )
    .await;
    assert_eq!(
        answer.status,
        StatusCode::ACCEPTED,
        "notifications/initialized: {answer:?}"
    );
    session
}

async fn list_tools(routes: &Router, key: &str, session: &str) -> Answer {
    let list = json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" });
    post(routes, key, session, &list).await
}

async fn post(routes: &Router, key: &str, session: &str, message: &Value) -> Answer {
    send(
        routes,
        request(Method::POST, key, Some(session), Some(message)),
    )
    .await
    .0
}

/// A client notification that cancels request 2, and a client response and error response to a
/// server request.
fn client_messages() -> [Value; 3] {
    [
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": 2, "reason": "session-test" },
        }),
        json!({ "jsonrpc": "2.0", "id": 0, "result": {} }),
        json!({
            "jsonrpc": "2.0",
            "id": 0,
            "error": { "code": -32601, "message": "Method not found" },
        }),
    ]
}

/// A sessionless (`2026-07-28`) `tools/list` that carries `session` anyway.
async fn sessionless_list_tools(routes: &Router, key: &str, session: &str) -> Answer {
    let list = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientInfo": { "name": "session-test", "version": "1.0.0" },
                "io.modelcontextprotocol/clientCapabilities": {},
            },
        },
    });
    let request = Request::builder()
        .method(Method::POST)
        .uri("/v1/mcp")
        .header(header::HOST, "127.0.0.1:8090")
        .header("x-api-key", key)
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header(header::CONTENT_TYPE, "application/json")
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", "tools/list")
        .header("mcp-session-id", session)
        .body(Body::from(list.to_string()))
        .expect("MCP request");
    send(routes, request).await.0
}

async fn open_stream(routes: &Router, key: &str, session: &str) -> Answer {
    send(routes, request(Method::GET, key, Some(session), None))
        .await
        .0
}

async fn delete(routes: &Router, key: &str, session: &str) -> Answer {
    send(routes, request(Method::DELETE, key, Some(session), None))
        .await
        .0
}

fn assert_tools_listed(answer: &Answer) {
    let message: Value = serde_json::from_str(&answer.body).expect("tools/list result is JSON");
    assert_eq!(
        (
            answer.status,
            &message["id"],
            message["result"]["tools"].is_array()
        ),
        (StatusCode::OK, &json!(2), true),
        "tools/list: {answer:?}"
    );
}

fn assert_stream_opened(answer: &Answer) {
    assert_eq!(
        (answer.status, answer.content_type.as_deref()),
        (StatusCode::OK, Some(EVENT_STREAM)),
        "GET stream: {answer:?}"
    );
}

/// rmcp's answer to a POST or GET for an unknown session.
fn session_not_found() -> Answer {
    Answer {
        status: StatusCode::NOT_FOUND,
        content_type: None,
        body: "Not Found: Session not found".to_string(),
    }
}

/// Spice's answer to a DELETE for an unknown session.
fn delete_not_found() -> Answer {
    Answer {
        status: StatusCode::NOT_FOUND,
        content_type: Some("text/plain; charset=utf-8".to_string()),
        body: "Not Found: Session not found".to_string(),
    }
}

#[tokio::test]
async fn another_principal_cannot_delete_a_session() {
    let routes = routes(true).await;
    let session = initialize(&routes, OWNER).await;

    assert_eq!(delete(&routes, OTHER, &session).await, delete_not_found());
    assert_tools_listed(&list_tools(&routes, OWNER, &session).await);
}

#[tokio::test]
async fn another_principal_cannot_post_to_or_stream_a_session() {
    let routes = routes(true).await;
    let session = initialize(&routes, OWNER).await;

    assert_eq!(
        list_tools(&routes, OTHER, &session).await,
        session_not_found()
    );
    assert_eq!(
        open_stream(&routes, OTHER, &session).await,
        session_not_found()
    );
    assert_tools_listed(&list_tools(&routes, OWNER, &session).await);
    assert_stream_opened(&open_stream(&routes, OWNER, &session).await);
    // A sessionless request has no session to protect, whatever id it carries.
    assert_tools_listed(&sessionless_list_tools(&routes, OTHER, &session).await);
}

#[tokio::test]
async fn another_principal_cannot_notify_or_respond_in_a_session() {
    let routes = routes(true).await;
    let session = initialize(&routes, OWNER).await;

    for message in client_messages() {
        let answer = post(&routes, OTHER, &session, &message).await;
        assert_eq!(
            answer,
            post(&routes, OTHER, UNKNOWN_SESSION, &message).await,
            "{message}"
        );
        assert_eq!(answer, session_not_found(), "{message}");
    }
    for message in client_messages() {
        assert_eq!(
            post(&routes, OWNER, &session, &message).await,
            Answer {
                status: StatusCode::ACCEPTED,
                content_type: None,
                body: String::new(),
            },
            "{message}"
        );
    }
    assert_tools_listed(&list_tools(&routes, OWNER, &session).await);
}

#[tokio::test]
async fn a_deleted_session_answers_no_one() {
    let routes = routes(true).await;
    let session = initialize(&routes, OWNER).await;

    assert_eq!(
        delete(&routes, OWNER, &session).await,
        Answer {
            status: StatusCode::NO_CONTENT,
            content_type: None,
            body: String::new(),
        }
    );
    for key in [OWNER, OTHER] {
        assert_eq!(
            list_tools(&routes, key, &session).await,
            session_not_found()
        );
        assert_eq!(
            open_stream(&routes, key, &session).await,
            session_not_found()
        );
        assert_eq!(delete(&routes, key, &session).await, delete_not_found());
    }
}

#[tokio::test]
async fn an_unknown_session_answers_no_one() {
    let routes = routes(true).await;
    for key in [OWNER, OTHER] {
        assert_eq!(
            list_tools(&routes, key, UNKNOWN_SESSION).await,
            session_not_found()
        );
        assert_eq!(
            open_stream(&routes, key, UNKNOWN_SESSION).await,
            session_not_found()
        );
        assert_eq!(
            delete(&routes, key, UNKNOWN_SESSION).await,
            delete_not_found()
        );
    }
}
