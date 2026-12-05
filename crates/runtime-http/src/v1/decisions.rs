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

//! `POST /v1/decisions` — typed decisions in the shape of `OpenAI`'s Decisions API,
//! answered by any model in the Spicepod: a decision model (`TypeSafe` Jev) or a chat
//! model. `OpenAI` SDKs call it with `client.decisions.create(...)` by pointing their
//! base URL at Spice.

use std::sync::Arc;

use axum::{
    Extension, Json,
    body::Bytes,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use evaluate_api::Error as EvaluateError;
use evaluate_api::openai::DecisionRequest;
#[cfg(feature = "openapi")]
use evaluate_api::openai::DecisionResponse;
use tokio::sync::RwLock;

use runtime_request_context::{AsyncMarker, RequestContext};
use tracing_futures::Instrument;

use model_capabilities::{
    Capability, CapabilityStore, DecisionsBackend, ModelCapabilities, require,
};
use runtime::model::EvaluateModelStore;
use runtime::status::RuntimeStatus;

/// Where to read about the models that answer decisions.
const MODELS_DOCS: &str = "https://spiceai.org/docs/components/models";

/// Create a decision
///
/// Answers typed questions about `input`, compatible with `OpenAI`'s Decisions API: a
/// `predicate` returns the probability a statement is true, a `choice` returns the
/// most probable of its `choices` with the distribution and a confidence, and a
/// `score` returns the probability-weighted 0-based index of its `levels`. Answers come
/// back in question order with each question's `name`. `model` names any model in the
/// Spicepod: a decision model such as `TypeSafe` Jev, whose probabilities are
/// calibrated, or a chat model, whose probabilities are its own estimates.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1/decisions",
    operation_id = "post_decisions",
    tag = "AI",
    request_body = DecisionRequest,
    responses(
        (status = 200, description = "The answers, in question order", body = DecisionResponse),
        (status = 400, description = "Invalid request, including unknown fields, image inputs, and `reasoning_effort` for a decision model"),
        (status = 401, description = "The model provider rejected the credentials"),
        (status = 403, description = "The model provider denied access"),
        (status = 404, description = "No model with this name, or the model failed to load or is still loading"),
        (status = 429, description = "Rate limited"),
        (status = 500, description = "The model could not answer"),
        (status = 503, description = "The model provider is unavailable")
    )
))]
pub(crate) async fn post(
    Extension(models): Extension<Arc<RwLock<EvaluateModelStore>>>,
    Extension(capabilities): Extension<Arc<RwLock<CapabilityStore>>>,
    Extension(status): Extension<Arc<RuntimeStatus>>,
    body: Bytes,
) -> Response {
    let request: DecisionRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(e) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                None,
                None,
                &format!("The request is not a valid decision request: {e}"),
            );
        }
    };

    let context = RequestContext::current(AsyncMarker::new().await);
    // Decisions are billable inference, so they belong in `runtime.task_history` with
    // their model label and trace correlation, like chat completions.
    let span = tracing::span!(
        target: "task_history",
        tracing::Level::INFO,
        "ai_decision",
        input = %serde_json::to_string(&request).unwrap_or_default()
    );
    span.in_scope(|| tracing::info!(target: "task_history", model = %request.model, "labels"));
    runtime::task_history::correlation::record_task_history_trace_id(&span, &context);

    // From here on, every response but a 200 emits an ERROR event, which is what marks
    // the `ai_decision` row as failed: the exporter derives `error_message` from ERROR
    // events only. A body refused above never starts the task, so it leaves no row, as
    // on `/v1/chat/completions`. Task history copies the ERROR text without the
    // redaction applied to `input` / `captured_output`, so it names the model and the
    // failure, never other text from the request or the provider.
    async move {
        let translated = match request.to_system_one() {
            Ok(translated) => translated,
            Err(invalid) => {
                tracing::error!(
                    target: "task_history",
                    "Evaluation of model '{}' failed: invalid request (`{}`)",
                    request.model,
                    invalid.param
                );
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    Some(&invalid.param),
                    None,
                    &invalid.message,
                );
            }
        };

        let (model, native) = {
            let capabilities = capabilities.read().await;
            let model = require(
                &capabilities,
                &*models.read().await,
                &request.model,
                Capability::Decisions,
            );
            let native = capabilities
                .get(&request.model)
                .and_then(ModelCapabilities::decisions)
                == Some(DecisionsBackend::Native);
            (model, native)
        };
        let Ok(model) = model else {
            // A model that failed to load, or is still loading, has no capabilities
            // registered either; its status says which, as on `/v1/chat/completions`.
            let unavailable = status.unavailable_model_reason(&request.model);
            // The load error can carry the provider's text, so task history gets only
            // which of the two it is.
            tracing::error!(
                target: "task_history",
                "Evaluation of model '{}' failed: {}",
                request.model,
                if unavailable.is_some() {
                    "model not loaded"
                } else {
                    "model not found"
                }
            );
            let message = unavailable.unwrap_or_else(|| format!(
                "Model '{}' not found. Name a model under `models` in your Spicepod: a decision model such as `from: typesafe:jev`, or any chat model. See: {MODELS_DOCS}",
                request.model
            ));
            return error_response(
                StatusCode::NOT_FOUND,
                "invalid_request_error",
                Some("model"),
                Some("model_not_found"),
                &message,
            );
        };

        // A decision model has no reasoning effort to set; answering anyway would hide
        // that the level the caller asked for was never applied.
        if request.reasoning_effort.is_some() && native {
            tracing::error!(
                target: "task_history",
                "Evaluation of model '{}' failed: unsupported parameter `reasoning_effort`",
                request.model
            );
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                Some("reasoning_effort"),
                Some("unsupported_parameter"),
                &format!(
                    "Model '{}' is a decision model, which does not take `reasoning_effort`. Omit `reasoning_effort`, or name a chat model to set how much it reasons. See: {MODELS_DOCS}",
                    request.model
                ),
            );
        }

        // Request, duration and token metrics are recorded by the model itself, where the
        // inference happens (`ChatWrapper`, or the decision model's wrapper).
        match model.evaluate(translated.request.clone()).await {
            Ok(answered) => match translated.decision_response(answered) {
                Ok(decision) => {
                    // The exporter reads `captured_output` for the row's result and
                    // derives `error_message` only from ERROR events.
                    tracing::info!(
                        target: "task_history",
                        captured_output = %serde_json::to_string(&decision).unwrap_or_default()
                    );
                    (StatusCode::OK, Json(decision)).into_response()
                }
                Err(detail) => {
                    let message = format!(
                        "Model '{}' returned answers that do not match the questions, so no answer is returned: {detail}",
                        request.model
                    );
                    tracing::error!(target: "task_history", "{message}");
                    error_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "server_error",
                        None,
                        None,
                        &message,
                    )
                }
            },
            Err(e) => {
                // Task history copies ERROR event text into `error_message` without the
                // redaction applied to `input` / `captured_output`.
                tracing::error!(target: "task_history", "{}", e.telemetry_message());
                evaluate_error_response(&e)
            }
        }
    }
    .instrument(span.clone())
    .await
}

/// An error in `OpenAI`'s envelope: `{"error": {"message", "type", "param", "code"}}`.
fn error_response(
    status: StatusCode,
    error_type: &str,
    param: Option<&str>,
    code: Option<&str>,
    message: &str,
) -> Response {
    (
        status,
        Json(serde_json::json!({
            "error": {
                "message": message,
                "type": error_type,
                "param": param,
                "code": code,
            }
        })),
    )
        .into_response()
}

fn evaluate_error_response(err: &EvaluateError) -> Response {
    match err {
        EvaluateError::InvalidRequest { message, .. } => error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            None,
            None,
            message,
        ),
        EvaluateError::AuthenticationFailed { message, .. } => error_response(
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            None,
            Some("invalid_api_key"),
            message,
        ),
        EvaluateError::PermissionDenied { message, .. } => error_response(
            StatusCode::FORBIDDEN,
            "permission_error",
            None,
            None,
            message,
        ),
        EvaluateError::ModelNotFound { message, .. } => error_response(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            Some("model"),
            Some("model_not_found"),
            message,
        ),
        EvaluateError::RateLimited { message, .. } => error_response(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limit_error",
            None,
            Some("rate_limit_exceeded"),
            message,
        ),
        EvaluateError::ServiceUnavailable { message, .. } => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            None,
            Some("service_unavailable"),
            message,
        ),
        // A permit failure is a fault in the runtime's rate controller, not a provider 429.
        other => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            None,
            None,
            &other.to_string(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use evaluate_api::{Answer, Evaluate, EvaluateRequest, EvaluateResponse, Usage};
    use http_body_util::BodyExt;
    use runtime::status::ComponentStatus;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// Answers every predicate with 0.91, and records the request it was sent.
    #[derive(Debug, Default)]
    struct DummyEvaluate {
        seen: std::sync::Mutex<Vec<EvaluateRequest>>,
    }

    #[async_trait]
    impl Evaluate for DummyEvaluate {
        async fn evaluate(
            &self,
            request: EvaluateRequest,
        ) -> evaluate_api::Result<EvaluateResponse> {
            self.seen.lock().expect("seen lock").push(request.clone());
            let answers = request
                .questions
                .keys()
                .map(|id| (id.clone(), Answer::Noul { noul: 0.91 }))
                .collect::<BTreeMap<_, _>>();
            Ok(EvaluateResponse {
                model: "jev-test".into(),
                answers,
                usage: Some(Usage {
                    input_tokens: 10,
                    output_tokens: 2,
                    ..Usage::default()
                }),
            })
        }

        async fn health(&self) -> evaluate_api::Result<()> {
            Ok(())
        }
    }

    /// Evaluators and their capabilities, as the runtime registers them.
    #[derive(Default)]
    struct Models(EvaluateModelStore, CapabilityStore);

    async fn call(models: Models, body: serde_json::Value) -> (StatusCode, serde_json::Value) {
        call_with_status(models, RuntimeStatus::new(), body).await
    }

    async fn call_with_status(
        models: Models,
        status: Arc<RuntimeStatus>,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let Models(store, capabilities) = models;
        let response = post(
            Extension(Arc::new(RwLock::new(store))),
            Extension(Arc::new(RwLock::new(capabilities))),
            Extension(status),
            Bytes::from(body.to_string()),
        )
        .await;
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (status, serde_json::from_slice(&bytes).expect("json body"))
    }

    /// `model` registered as `name`, with the capabilities of a model `from` a provider.
    fn store_with(name: &str, from: &str, model: Arc<dyn Evaluate>) -> Models {
        let capabilities = model_capabilities::ModelCapabilities::of(
            &spicepod::component::model::Model::new(from, name),
        )
        .expect("a known provider");
        Models(
            EvaluateModelStore::from([(name.to_string(), model)]),
            CapabilityStore::from([(name.to_string(), capabilities)]),
        )
    }

    #[tokio::test]
    async fn answers_come_back_in_question_order_with_names() {
        let model = Arc::new(DummyEvaluate::default());
        let (status, body) = call(
            store_with("jev", "typesafe:jev", Arc::clone(&model) as Arc<dyn Evaluate>),
            json!({
                "model": "jev",
                "input": "The package arrived with a broken screen.",
                "questions": [
                    {"type": "predicate", "name": "damaged", "instructions": "Is the item damaged?"},
                    {"type": "predicate", "instructions": "Is the customer angry?"}
                ]
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            json!({
                "model": "jev-test",
                "answers": [
                    {"type": "predicate", "name": "damaged", "probability": 0.91},
                    {"type": "predicate", "name": null, "probability": 0.91}
                ],
                "usage": {
                    "input_tokens": 10,
                    "input_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 0},
                    "output_tokens": 2,
                    "output_tokens_details": {"reasoning_tokens": 0},
                    "total_tokens": 12
                }
            })
        );
        let seen = model.seen.lock().expect("seen lock");
        assert_eq!(seen[0].model, "jev", "the Spicepod name reaches the model");
        assert_eq!(seen[0].questions.len(), 2);
    }

    /// The `ai_decision` task-history events the handler emits, as `(level, message)`.
    #[derive(Clone, Default)]
    struct TaskHistoryEvents(Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

    impl<S> tracing_subscriber::Layer<S> for TaskHistoryEvents
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Message(Option<String>);
            impl tracing::field::Visit for Message {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.0 = Some(format!("{value:?}"));
                    }
                }
            }

            let in_decision_span = ctx
                .event_span(event)
                .is_some_and(|span| span.name() == "ai_decision");
            if event.metadata().target() != "task_history" || !in_decision_span {
                return;
            }
            let mut message = Message(None);
            event.record(&mut message);
            if let Some(message) = message.0 {
                self.0
                    .lock()
                    .expect("events lock")
                    .push((*event.metadata().level(), message));
            }
        }
    }

    /// Runs `body` through the handler and returns its status, its JSON body, and the
    /// ERROR events it recorded in task history. An ERROR event is what the exporter turns
    /// into the row's `error_message`; a row without one is recorded as a success.
    async fn call_recording_task_history(
        store: Models,
        status: Arc<RuntimeStatus>,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value, Vec<String>) {
        use tracing_subscriber::layer::SubscriberExt as _;

        let events = TaskHistoryEvents::default();
        // The handler runs on this thread, so a thread-local subscriber sees all of it.
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(events.clone()));
        let (status, json) = call_with_status(store, status, body).await;
        let errors = events
            .0
            .lock()
            .expect("events lock")
            .iter()
            .filter(|(level, _)| *level == tracing::Level::ERROR)
            .map(|(_, message)| message.clone())
            .collect();
        (status, json, errors)
    }

    // regression test for #14893: a refused request was recorded as a successful task.
    #[tokio::test]
    async fn every_refused_decision_is_recorded_as_failed_in_task_history() {
        let jev = || store_with("jev", "typesafe:jev", Arc::new(DummyEvaluate::default()));
        let cases = [
            (
                Models::default(),
                json!({"model": "nope", "input": "x", "questions": [{"type": "predicate", "instructions": "?"}]}),
                StatusCode::NOT_FOUND,
                "Evaluation of model 'nope' failed: model not found",
            ),
            (
                jev(),
                json!({"model": "jev", "input": "x", "questions": []}),
                StatusCode::BAD_REQUEST,
                "Evaluation of model 'jev' failed: invalid request (`questions`)",
            ),
            (
                jev(),
                json!({"model": "jev", "input": "x", "questions": [{"type": "predicate", "instructions": "?"}], "reasoning_effort": "high"}),
                StatusCode::BAD_REQUEST,
                "Evaluation of model 'jev' failed: unsupported parameter `reasoning_effort`",
            ),
        ];
        let mut expected = Vec::new();
        let mut recorded = Vec::new();
        for (store, request, status, error) in cases {
            let (got, _, errors) =
                call_recording_task_history(store, RuntimeStatus::new(), request.clone()).await;
            expected.push((request.clone(), status, vec![error.to_string()]));
            recorded.push((request, got, errors));
        }
        assert_eq!(recorded, expected);

        // The control: a 200 records no error, so the assertions above are not met by
        // every request.
        let (status, _, errors) = call_recording_task_history(
            jev(),
            RuntimeStatus::new(),
            json!({"model": "jev", "input": "x", "questions": [{"type": "predicate", "instructions": "?"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            errors.is_empty(),
            "a successful decision recorded {errors:?}"
        );
    }

    #[tokio::test]
    async fn an_unknown_model_is_a_404_naming_it() {
        let (status, body) = call(
            Models::default(),
            json!({"model": "missing", "input": "x", "questions": [{"type": "predicate", "instructions": "?"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["code"], "model_not_found");
        assert_eq!(body["error"]["param"], "model");
        assert_eq!(
            body["error"]["message"],
            "Model 'missing' not found. Name a model under `models` in your Spicepod: a decision model such as `from: typesafe:jev`, or any chat model. See: https://spiceai.org/docs/components/models"
        );
    }

    /// A configured model that failed to load, or is still loading, is absent from the
    /// store like an unknown one, but the 404 says why, as `/v1/chat/completions` does.
    /// Task history records only which it is: the load error carries the provider's text.
    #[tokio::test]
    async fn an_unloaded_model_is_a_404_naming_why() {
        let request = json!({"model": "deepseek", "input": "x", "questions": [{"type": "predicate", "instructions": "?"}]});
        let cases = [
            (
                ComponentStatus::error_with_message(
                    "Failed to load LLM: deepseek. An error occurred: unknown_error: Insufficient Balance",
                ),
                "Model 'deepseek' failed to load, so it cannot serve requests. Cause: Failed to load LLM: deepseek. An error occurred: unknown_error: Insufficient Balance",
            ),
            (
                ComponentStatus::Initializing,
                "Model 'deepseek' is still loading. Retry once it is ready.",
            ),
        ];
        let mut expected = Vec::new();
        let mut recorded = Vec::new();
        for (model_status, message) in cases {
            let status = RuntimeStatus::new();
            status.update_model("deepseek", model_status);
            recorded.push(
                call_recording_task_history(Models::default(), status, request.clone()).await,
            );
            expected.push((
                StatusCode::NOT_FOUND,
                json!({"error": {"message": message, "type": "invalid_request_error", "param": "model", "code": "model_not_found"}}),
                vec!["Evaluation of model 'deepseek' failed: model not loaded".to_string()],
            ));
        }
        assert_eq!(recorded, expected);
    }

    #[tokio::test]
    async fn invalid_requests_are_400_in_the_openai_envelope() {
        let store = || store_with("jev", "typesafe:jev", Arc::new(DummyEvaluate::default()));
        let cases = [
            (
                json!({"model": "jev", "input": "x", "questions": [{"type": "predicate", "instructions": "?"}], "stream": true}),
                None,
            ),
            (
                json!({"model": "jev", "input": "x", "questions": []}),
                Some("questions"),
            ),
            (
                json!({"model": "jev", "input": [{"role": "user", "content": [{"type": "input_image", "image_url": "data:image/png;base64,AA=="}]}], "questions": [{"type": "predicate", "instructions": "?"}]}),
                Some("input[0].content[0]"),
            ),
        ];
        for (request, param) in cases {
            let (status, body) = call(store(), request.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{request}");
            assert_eq!(body["error"]["type"], "invalid_request_error", "{request}");
            assert_eq!(body["error"]["param"].as_str(), param, "{request}");
        }
    }

    #[derive(Debug)]
    struct UnavailableEvaluate;

    #[async_trait]
    impl Evaluate for UnavailableEvaluate {
        async fn evaluate(
            &self,
            _request: EvaluateRequest,
        ) -> evaluate_api::Result<EvaluateResponse> {
            evaluate_api::ServiceUnavailableSnafu {
                model: "jev",
                message: "upstream 503",
            }
            .fail()
        }

        async fn health(&self) -> evaluate_api::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn an_unavailable_provider_is_a_503() {
        let (status, body) = call(
            store_with("jev", "typesafe:jev", Arc::new(UnavailableEvaluate)),
            json!({"model": "jev", "input": "x", "questions": [{"type": "predicate", "instructions": "?"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body,
            json!({"error": {"message": "upstream 503", "type": "server_error", "param": null, "code": "service_unavailable"}})
        );
    }

    /// A chat model that replies with a fixed `answers` object, and records the
    /// reasoning effort of every request it is sent.
    #[derive(Default)]
    struct AnsweringChat {
        efforts: std::sync::Mutex<Vec<Option<async_openai::types::chat::ReasoningEffort>>>,
    }

    #[async_trait]
    impl llms::chat::Chat for AnsweringChat {
        fn as_sql(&self) -> Option<&dyn llms::chat::SqlGeneration> {
            None
        }

        async fn chat_request(
            &self,
            req: async_openai::types::chat::CreateChatCompletionRequest,
        ) -> Result<
            async_openai::types::chat::CreateChatCompletionResponse,
            async_openai::error::OpenAIError,
        > {
            self.efforts
                .lock()
                .expect("efforts lock")
                .push(req.reasoning_effort);
            Ok(serde_json::from_value(json!({
                "id": "chatcmpl-test",
                "object": "chat.completion",
                "created": 0,
                "model": "judge",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "{\"answers\": {\"q000\": {\"billing\": 0.75, \"technical\": 0.25}}}"},
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": 50,
                    "completion_tokens": 9,
                    "total_tokens": 59,
                    "prompt_tokens_details": {"cached_tokens": 12},
                    "completion_tokens_details": {"reasoning_tokens": 4}
                }
            }))
            .expect("chat completion"))
        }
    }

    /// A chat model answers through its evaluator, and its choice comes back typed.
    #[tokio::test]
    async fn a_chat_model_answers_a_choice() {
        let (status, body) = call(
            store_with(
                "judge",
                "openai:gpt-4o-mini",
                Arc::new(evaluate_chat::ChatEvaluator::new(
                    "judge",
                    Arc::new(AnsweringChat::default()),
                )),
            ),
            json!({
                "model": "judge",
                "input": "My payout failed",
                "questions": [{"type": "choice", "name": "team", "instructions": "Which team?", "choices": [{"value": "technical"}, {"value": "billing", "description": "Payments"}]}]
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["model"], "judge");
        assert_eq!(body["answers"][0]["type"], "choice");
        assert_eq!(body["answers"][0]["name"], "team");
        assert_eq!(body["answers"][0]["choice"], "billing");
        assert_eq!(
            body["answers"][0]["probabilities"],
            json!([{"value": "technical", "probability": 0.25}, {"value": "billing", "probability": 0.75}])
        );
        assert_eq!(
            body["usage"],
            json!({
                "input_tokens": 50,
                "input_tokens_details": {"cached_tokens": 12, "cache_write_tokens": 0},
                "output_tokens": 9,
                "output_tokens_details": {"reasoning_tokens": 4},
                "total_tokens": 59
            }),
            "the chat model's cached and reasoning tokens are reported, as on `/v1/chat/completions`"
        );
    }

    /// A chat model receives the requested level on its completion request.
    #[tokio::test]
    async fn reasoning_effort_reaches_a_chat_model() {
        let chat = Arc::new(AnsweringChat::default());
        let (status, body) = call(
            store_with(
                "judge",
                "openai:gpt-4o-mini",
                Arc::new(evaluate_chat::ChatEvaluator::new(
                    "judge",
                    Arc::clone(&chat) as Arc<dyn llms::chat::Chat>,
                )),
            ),
            json!({
                "model": "judge",
                "input": "My payout failed",
                "questions": [{"type": "choice", "name": "team", "instructions": "Which team?", "choices": [{"value": "technical"}, {"value": "billing", "description": "Payments"}]}],
                "reasoning_effort": "high"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["answers"][0]["choice"], "billing");
        assert_eq!(
            *chat.efforts.lock().expect("efforts lock"),
            vec![Some(async_openai::types::chat::ReasoningEffort::High)]
        );
    }

    /// A decision model has no reasoning effort to set, so a request that sets one is
    /// refused before the model is called.
    #[tokio::test]
    async fn reasoning_effort_for_a_decision_model_is_a_400() {
        let model = Arc::new(DummyEvaluate::default());
        let (status, body) = call(
            store_with(
                "jev",
                "typesafe:jev",
                Arc::clone(&model) as Arc<dyn Evaluate>,
            ),
            json!({
                "model": "jev",
                "input": "x",
                "questions": [{"type": "predicate", "instructions": "?"}],
                "reasoning_effort": "high"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body,
            json!({"error": {
                "message": "Model 'jev' is a decision model, which does not take `reasoning_effort`. Omit `reasoning_effort`, or name a chat model to set how much it reasons. See: https://spiceai.org/docs/components/models",
                "type": "invalid_request_error",
                "param": "reasoning_effort",
                "code": "unsupported_parameter"
            }})
        );
        assert_eq!(
            model.seen.lock().expect("seen lock").len(),
            0,
            "the model is never called"
        );
    }
}
