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

//! `/v1/chat/completions` and `/v1/responses` refuse a `tool_choice` that requires a Spice tool
//! its caller may not call with a `400` that names the tool, streamed or not, before the
//! provider is sent anything.

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use std::collections::HashMap;

use async_openai::error::OpenAIError;
use async_openai::types::chat::{
    ChatCompletionResponseStream, CreateChatCompletionRequest, CreateChatCompletionResponse,
};
use async_openai::types::responses::{
    CreateResponse, Response as ResponsesResponse, ResponseStream,
};
use async_trait::async_trait;
use axum::extract::{Extension, Json};
use axum::http::StatusCode;
use http_body_util::BodyExt;
use llms::chat::Chat;
use llms::chat::nsql::SqlGeneration;
use llms::responses::{Error as ResponsesError, Responses};
use runtime::model::{LLMChatCompletionsModelStore, ToolUsingChat, ToolUsingResponses};
use runtime_auth::{AuthPrincipalRef, AuthRequestContext};
use runtime_request_context::{Protocol, RequestContext};
use runtime_status::RuntimeStatus;
use serde_json::{Value, json};
use spicepod::component::runtime::ApiKey;
use tokio::sync::RwLock;
use tools::SpiceModelTool;

/// A provider that counts the requests it is sent and fails each one.
#[derive(Default)]
struct CountingResponses {
    requests: AtomicUsize,
}

#[async_trait]
impl Responses for CountingResponses {
    async fn health(&self) -> Result<(), ResponsesError> {
        Ok(())
    }

    async fn responses_stream(&self, _req: CreateResponse) -> Result<ResponseStream, OpenAIError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Err(OpenAIError::InvalidArgument(
            "the provider must not be called".to_string(),
        ))
    }

    async fn responses_request(
        &self,
        _req: CreateResponse,
    ) -> Result<ResponsesResponse, OpenAIError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Err(OpenAIError::InvalidArgument(
            "the provider must not be called".to_string(),
        ))
    }
}

/// A chat provider that counts the requests it is sent and fails each one.
#[derive(Default)]
struct CountingChat {
    requests: AtomicUsize,
}

#[async_trait]
impl Chat for CountingChat {
    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }

    async fn chat_request(
        &self,
        _req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Err(OpenAIError::InvalidArgument(
            "the provider must not be called".to_string(),
        ))
    }

    async fn chat_stream(
        &self,
        _req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Err(OpenAIError::InvalidArgument(
            "the provider must not be called".to_string(),
        ))
    }
}

/// A Spice tool named `name` with `access`.
struct Tool {
    name: &'static str,
    access: tools::ToolAccess,
}

#[async_trait]
impl SpiceModelTool for Tool {
    fn name(&self) -> Cow<'_, str> {
        self.name.into()
    }

    fn description(&self) -> Option<Cow<'_, str>> {
        None
    }

    fn parameters(&self) -> Option<Value> {
        None
    }

    fn access(&self) -> tools::ToolAccess {
        self.access
    }

    async fn run(&self, _arg: &str) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Ok(json!("done"))
    }
}

/// A request context whose caller authenticated with an API key that only reads.
fn read_only_api_key_caller() -> Arc<RequestContext> {
    let context = Arc::new(RequestContext::builder(Protocol::Http).build());
    context
        .set_auth_principal(Arc::new(ApiKey::ReadOnly {
            key: "key-1".to_string(),
        }) as AuthPrincipalRef)
        .expect("auth principal should be set");
    context
}

/// The refusal of a read-only API key's `tool_choice` naming `store_note`.
const WITHHELD_STORE_NOTE: &str = "`tool_choice` requires a call to tool 'store_note', which this request may not call: the tool can change data or act outside Spice, and the credentials on this request do not allow write access. Name a tool this request may call in `tool_choice`, or retry with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`). See https://spiceai.org/docs/api/auth";

/// `store_note`, which only a caller with write access may call, and `list_datasets`, which
/// any caller may call.
fn store_note_and_list_datasets() -> Vec<Arc<dyn SpiceModelTool>> {
    vec![
        Arc::new(Tool {
            name: "store_note",
            access: tools::ToolAccess::ReadWrite,
        }) as Arc<dyn SpiceModelTool>,
        Arc::new(Tool {
            name: "list_datasets",
            access: tools::ToolAccess::ReadOnly,
        }),
    ]
}

/// A model offering `list_datasets`, which any caller may call, and `store_note`, which only a
/// caller with write access may call. A read-only caller asking for `store_note` gets a `400`
/// naming it, and the provider is sent nothing.
#[tokio::test]
async fn responses_answer_a_withheld_tool_choice_with_a_400() {
    for stream in [false, true] {
        let provider = Arc::new(CountingResponses::default());
        let model = ToolUsingResponses::new(
            Arc::clone(&provider) as Arc<dyn Responses>,
            vec![],
            store_note_and_list_datasets(),
            None,
        );
        let rt = Arc::new(runtime::Runtime::builder().build().await);
        rt.responses_llms()
            .write()
            .await
            .insert("m".to_string(), Arc::new(model) as Arc<dyn Responses>);
        let req: CreateResponse = serde_json::from_value(json!({
            "model": "m",
            "input": "Remember this.",
            "stream": stream,
            "tool_choice": { "type": "function", "name": "store_note" },
        }))
        .expect("a valid request");

        let response = read_only_api_key_caller()
            .scope(crate::v1::responses::post(Extension(rt), Json(req)))
            .await;

        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("a body")
            .to_bytes();
        let body = serde_json::from_slice::<Value>(&body)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&body).into_owned()));
        assert_eq!(
            (status, body),
            (
                StatusCode::BAD_REQUEST,
                json!({ "error": {
                    "message": WITHHELD_STORE_NOTE,
                    "type": "invalid_request_error",
                    "param": null,
                    "code": null,
                } })
            ),
            "stream: {stream}"
        );
        assert_eq!(
            provider.requests.load(Ordering::SeqCst),
            0,
            "stream: {stream}: the provider is sent nothing"
        );
    }
}

/// The chat completions counterpart: a read-only caller asking for `store_note` gets a `400`
/// whose body is the refusal, and the provider is sent nothing.
#[tokio::test]
async fn chat_completions_answer_a_withheld_tool_choice_with_a_400() {
    for stream in [false, true] {
        let provider = Arc::new(CountingChat::default());
        let mut store = LLMChatCompletionsModelStore::new();
        store.insert(
            "m".to_string(),
            Arc::new(ToolUsingChat::new(
                Arc::clone(&provider) as Arc<dyn Chat>,
                store_note_and_list_datasets(),
                None,
            )) as Arc<dyn Chat>,
        );
        let req: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": "m",
            "stream": stream,
            "messages": [{ "role": "user", "content": "Remember this." }],
            "tool_choice": { "type": "function", "function": { "name": "store_note" } },
        }))
        .expect("a valid request");

        let response = read_only_api_key_caller()
            .scope(crate::v1::chat::post(
                Extension(Arc::new(RwLock::new(store))),
                Extension(Arc::new(RwLock::new(HashMap::new()))),
                Extension(RuntimeStatus::new()),
                None,
                axum::http::HeaderMap::new(),
                Json(req),
            ))
            .await;

        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("a body")
            .to_bytes();
        assert_eq!(
            (status, String::from_utf8_lossy(&body).into_owned()),
            (
                StatusCode::BAD_REQUEST,
                format!("invalid args: {WITHHELD_STORE_NOTE}")
            ),
            "stream: {stream}"
        );
        assert_eq!(
            provider.requests.load(Ordering::SeqCst),
            0,
            "stream: {stream}: the provider is sent nothing"
        );
    }
}
