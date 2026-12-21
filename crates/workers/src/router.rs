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

use async_openai::{
    error::{ApiError, OpenAIError},
    types::chat::{
        ChatCompletionResponseStream, ChatCompletionStreamOptions, CreateChatCompletionRequest,
        CreateChatCompletionResponse, CreateChatCompletionStreamResponse,
    },
};
use chat_api::ApiErrorKind;
use futures::{TryStreamExt, stream::StreamExt};
use llms::chat::{Chat, nsql::SqlGeneration};
use model_capabilities::{Capability, CapabilityStore, require};
use spicepod::component::route::ModelRoute;
use std::{collections::HashMap, future::Future, sync::Arc};
use tokio::sync::RwLock;
use tracing::{Instrument, Span};

use crate::route::{Failure, Route, RouteError};

/// A chat model that sends each request to one of its targets, other chat models of the
/// Spicepod.
///
/// The strategy picks the order in which the targets get the request. A target that fails
/// before its first output, or sends none within the route's timeout, hands the request to the
/// next target in that order. After the first output, the route stays with that target.
pub struct RouterModel {
    route: Route,
    models: Arc<RwLock<HashMap<String, Arc<dyn Chat>>>>,
    capabilities: Arc<RwLock<CapabilityStore>>,
}

impl RouterModel {
    /// The route `route` of the model `router_name`. The route's problems, such as a timeout
    /// that is not a duration, are checked before this; a timeout that does not parse is none.
    pub fn new(
        router_name: String,
        route: &ModelRoute,
        models: Arc<RwLock<HashMap<String, Arc<dyn Chat>>>>,
        capabilities: Arc<RwLock<CapabilityStore>>,
    ) -> Self {
        Self {
            route: Route::new(router_name, route),
            models,
            capabilities,
        }
    }

    /// The name clients call the route by.
    #[must_use]
    pub fn router_name(&self) -> &str {
        &self.route.name
    }

    /// The names of the route's targets, in the order the Spicepod lists them.
    pub fn target_names(&self) -> impl Iterator<Item = &str> {
        self.route.target_names()
    }

    /// The chat model the router sends a request to, if `name` serves chat.
    async fn chat_model(&self, name: &str) -> Option<Arc<dyn Chat>> {
        let capabilities = self.capabilities.read().await;
        require(
            &capabilities,
            &*self.models.read().await,
            name,
            Capability::Chat,
        )
        .ok()
    }

    /// Sends a request to the targets in turn, with `attempt`, until one answers.
    async fn serve<T, F, Fut>(&self, attempt: F) -> Result<T, OpenAIError>
    where
        F: FnMut(Arc<dyn Chat>) -> Fut,
        Fut: Future<Output = Result<T, Failure>>,
    {
        let mut models = Vec::new();
        for name in self.route.target_names() {
            models.push(self.chat_model(name).await);
        }
        self.route
            .serve(models, "sent no first output", attempt)
            .await
            .map_err(|e| route_error(&self.route.name, &e))
    }
}

/// Why a chat target did not answer: a rate limit, a request it refused as invalid, or another
/// error.
fn failure_of(error: &OpenAIError) -> Failure {
    let kind = match error {
        OpenAIError::ApiError(api_error) => ApiErrorKind::of(api_error),
        _ => None,
    };
    match kind {
        Some(ApiErrorKind::RateLimited) => Failure::rate_limited(error.to_string()),
        Some(ApiErrorKind::InvalidRequest) => Failure::refused(error.to_string()),
        _ => Failure::error(error.to_string()),
    }
}

/// The error a client gets when no target answered. When every target the route tried was
/// rate limited, the error is a rate limit too. When every one refused the request as invalid,
/// the error is an invalid request.
fn route_error(router_name: &str, error: &RouteError) -> OpenAIError {
    let kind = if error.rate_limited() {
        Some(ApiErrorKind::RateLimited)
    } else if error.refused() {
        Some(ApiErrorKind::InvalidRequest)
    } else {
        None
    };
    OpenAIError::ApiError(ApiError {
        message: error.message(router_name),
        r#type: kind.map(|kind| kind.error_type().to_string()),
        param: None,
        code: None,
    })
}

/// Opens `model`'s stream and waits for its first output, so a target that fails before it
/// sends any fails before the client sees anything, and the next target gets the request. The
/// chunks before the first output, such as one that names only the role, go to the client with
/// it.
async fn first_output(
    model: Arc<dyn Chat>,
    req: CreateChatCompletionRequest,
    span: Span,
) -> Result<ChatCompletionResponseStream, Failure> {
    let mut stream = model
        .chat_stream(req)
        .instrument(span)
        .await
        .map_err(|e| failure_of(&e))?;
    let mut head = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| failure_of(&e))?;
        let output = has_output(&chunk);
        head.push(Ok(chunk));
        if output {
            return Ok(Box::pin(futures::stream::iter(head).chain(stream)));
        }
    }
    Err(Failure::error(
        "closed its stream before any output".to_string(),
    ))
}

/// Whether `chunk` carries output: text, reasoning, a refusal, a tool call, or the end of an
/// answer.
fn has_output(chunk: &CreateChatCompletionStreamResponse) -> bool {
    let text = |text: Option<&String>| text.is_some_and(|text| !text.is_empty());
    chunk.choices.iter().any(|choice| {
        choice.finish_reason.is_some()
            || text(choice.delta.content.as_ref())
            || text(choice.delta.reasoning_content.as_ref())
            || text(choice.delta.refusal.as_ref())
            || choice
                .delta
                .tool_calls
                .as_ref()
                .is_some_and(|calls| !calls.is_empty())
    })
}

#[async_trait::async_trait]
impl Chat for RouterModel {
    /// The smallest of each limit among the models it routes between, since a request may
    /// reach any of them; a limit is unknown when one of them does not report it.
    async fn token_limits(&self) -> llms::chat::TokenLimits {
        let routed: Option<Vec<Arc<dyn Chat>>> = {
            let models = self.models.read().await;
            self.route
                .target_names()
                .map(|name| models.get(name).map(Arc::clone))
                .collect()
        };
        let Some(routed) = routed.filter(|routed| !routed.is_empty()) else {
            return llms::chat::TokenLimits::default();
        };
        let limits =
            futures::future::join_all(routed.iter().map(|model| model.token_limits())).await;
        llms::chat::TokenLimits {
            context_window: limits.iter().try_fold(u64::MAX, |least, limits| {
                Some(least.min(limits.context_window?))
            }),
            max_output_tokens: limits.iter().try_fold(u64::MAX, |least, limits| {
                Some(least.min(limits.max_output_tokens?))
            }),
        }
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        let span = Span::current();
        let public_name = self.route.name.clone();
        let stream = self
            .serve(|model| first_output(model, req.clone(), span.clone()))
            .await?;
        Ok(Box::pin(stream.map_ok(move |mut chunk| {
            chunk.model.clone_from(&public_name);
            chunk
        })))
    }

    /// Streams the request to its target, so the route's timeout limits the wait for the first
    /// output as it does for a client that streams, and folds the stream into one response.
    async fn chat_request(
        &self,
        mut req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let span = Span::current();
        req.stream = Some(true);
        req.stream_options = Some(match req.stream_options.take() {
            Some(mut options) => {
                options.include_usage = Some(true);
                options
            }
            None => ChatCompletionStreamOptions {
                include_obfuscation: None,
                include_usage: Some(true),
            },
        });
        let stream = self
            .serve(|model| first_output(model, req.clone(), span.clone()))
            .await?;
        let mut response = llms::accumulate::accumulate(stream).await?;
        response.object = "chat.completion".to_string();
        response.model.clone_from(&self.route.name);
        Ok(response)
    }

    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::route::FAILURES_BEFORE_PASSED_OVER;
    use spicepod::component::route::RouteStrategy;
    use spicepod::component::route::RouteTarget;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::{Duration, Instant};

    /// How a test model answers.
    #[derive(Clone, Copy)]
    enum Behavior {
        /// With its own name.
        Answers,
        /// With a server error.
        Fails,
        /// With a rate limit error.
        RateLimited,
        /// With an error that refuses the request as invalid.
        RefusesTheRequest,
        /// With its own name, after this long.
        Slow(Duration),
        /// A stream that opens with a chunk that carries no output, then fails.
        FailsAfterAnEmptyChunk,
        /// A stream with one chunk that carries no output, then its end.
        ClosesBeforeAnyOutput,
        /// Its own name at once, then the end of the answer after this long.
        SlowToFinish(Duration),
    }

    /// A chat model that answers every request as `behavior` says, and counts them.
    struct TestModel {
        name: &'static str,
        behavior: Behavior,
        requests: Arc<AtomicU32>,
    }

    impl TestModel {
        async fn answer(&self) -> Result<(), OpenAIError> {
            self.requests.fetch_add(1, Ordering::Relaxed);
            match self.behavior {
                Behavior::Answers
                | Behavior::FailsAfterAnEmptyChunk
                | Behavior::ClosesBeforeAnyOutput => Ok(()),
                Behavior::Slow(delay) | Behavior::SlowToFinish(delay) => {
                    tokio::time::sleep(delay).await;
                    Ok(())
                }
                Behavior::Fails => Err(OpenAIError::ApiError(ApiError {
                    message: format!("{} is down", self.name),
                    r#type: Some("server_error".to_string()),
                    param: None,
                    code: None,
                })),
                Behavior::RateLimited => Err(OpenAIError::ApiError(ApiError {
                    message: "Rate limit reached".to_string(),
                    r#type: None,
                    param: None,
                    code: Some("rate_limit_exceeded".to_string()),
                })),
                Behavior::RefusesTheRequest => Err(OpenAIError::ApiError(ApiError {
                    message: "This model does not support tools".to_string(),
                    r#type: Some("invalid_request_error".to_string()),
                    param: None,
                    code: None,
                })),
            }
        }
    }

    #[async_trait::async_trait]
    impl Chat for TestModel {
        fn as_sql(&self) -> Option<&dyn SqlGeneration> {
            None
        }

        async fn chat_request(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<CreateChatCompletionResponse, OpenAIError> {
            self.answer().await?;
            if matches!(self.behavior, Behavior::FailsAfterAnEmptyChunk) {
                return Err(server_error(self.name));
            }
            Ok(serde_json::from_value(serde_json::json!({
                "id": "1", "object": "chat.completion", "created": 0, "model": self.name,
                "choices": [{"index": 0, "finish_reason": "stop",
                    "message": {"role": "assistant", "content": self.name}}]
            }))
            .expect("response"))
        }

        async fn chat_stream(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, OpenAIError> {
            let chunk = |delta: serde_json::Value, finish_reason: Option<&str>| {
                serde_json::from_value::<CreateChatCompletionStreamResponse>(serde_json::json!({
                    "id": "1", "object": "chat.completion.chunk", "created": 0, "model": self.name,
                    "choices": [{"index": 0, "finish_reason": finish_reason, "delta": delta}]
                }))
                .expect("chunk")
            };
            match self.behavior {
                Behavior::FailsAfterAnEmptyChunk => {
                    self.requests.fetch_add(1, Ordering::Relaxed);
                    return Ok(Box::pin(futures::stream::iter([
                        Ok(chunk(serde_json::json!({"role": "assistant"}), None)),
                        Err(server_error(self.name)),
                    ])));
                }
                Behavior::ClosesBeforeAnyOutput => {
                    self.requests.fetch_add(1, Ordering::Relaxed);
                    return Ok(Box::pin(futures::stream::iter([Ok(chunk(
                        serde_json::json!({"role": "assistant", "content": ""}),
                        None,
                    ))])));
                }
                Behavior::SlowToFinish(delay) => {
                    self.requests.fetch_add(1, Ordering::Relaxed);
                    let first = chunk(
                        serde_json::json!({"role": "assistant", "content": self.name}),
                        None,
                    );
                    let last = chunk(serde_json::json!({}), Some("stop"));
                    return Ok(Box::pin(futures::stream::iter([Ok(first)]).chain(
                        futures::stream::once(async move {
                            tokio::time::sleep(delay).await;
                            Ok(last)
                        }),
                    )));
                }
                _ => {}
            }
            let failure = self.answer().await.err();
            let chunk = chunk(
                serde_json::json!({"role": "assistant", "content": self.name}),
                None,
            );
            // A provider that fails mid-request often does so as the stream's first item.
            Ok(Box::pin(futures::stream::iter([match failure {
                Some(e) => Err(e),
                None => Ok(chunk),
            }])))
        }
    }

    fn server_error(name: &str) -> OpenAIError {
        OpenAIError::ApiError(ApiError {
            message: format!("{name} is down"),
            r#type: Some("server_error".to_string()),
            param: None,
            code: None,
        })
    }

    /// A route and the number of requests each of its loaded targets has had.
    struct Fixture {
        router: RouterModel,
        requests: HashMap<&'static str, Arc<AtomicU32>>,
    }

    impl Fixture {
        /// A route with `strategy` over `targets` (name, weight, behavior). A target with no
        /// behavior did not load.
        fn new(
            strategy: RouteStrategy,
            timeout: Option<&str>,
            targets: &[(&'static str, Option<u32>, Option<Behavior>)],
        ) -> Self {
            let route = ModelRoute {
                strategy,
                timeout: timeout.map(str::to_string),
                targets: targets
                    .iter()
                    .map(|(name, weight, _)| RouteTarget {
                        model: (*name).to_string(),
                        weight: *weight,
                    })
                    .collect(),
            };
            let mut models: HashMap<String, Arc<dyn Chat>> = HashMap::new();
            let mut requests = HashMap::new();
            for (name, _, behavior) in targets {
                if let Some(behavior) = behavior {
                    let count = Arc::new(AtomicU32::new(0));
                    requests.insert(*name, Arc::clone(&count));
                    models.insert(
                        (*name).to_string(),
                        Arc::new(TestModel {
                            name,
                            behavior: *behavior,
                            requests: count,
                        }),
                    );
                }
            }
            Self {
                router: RouterModel::new(
                    "chat".to_string(),
                    &route,
                    Arc::new(RwLock::new(models)),
                    Arc::new(RwLock::new(HashMap::new())),
                ),
                requests,
            }
        }

        fn requests(&self, name: &str) -> u32 {
            self.requests[name].load(Ordering::Relaxed)
        }

        async fn answer(&self) -> Result<String, OpenAIError> {
            let response = self.router.chat_request(request()).await?;
            assert_eq!(response.model, "chat", "the route answers in its own name");
            Ok(response.choices[0]
                .message
                .content
                .clone()
                .unwrap_or_default())
        }

        /// The whole streamed answer.
        async fn stream_all(&self) -> Result<String, OpenAIError> {
            let mut stream = self.router.chat_stream(request()).await?;
            let mut text = String::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                assert_eq!(chunk.model, "chat", "the route streams in its own name");
                for choice in chunk.choices {
                    text.push_str(choice.delta.content.as_deref().unwrap_or_default());
                }
            }
            Ok(text)
        }

        async fn stream(&self) -> Result<String, OpenAIError> {
            let mut stream = self.router.chat_stream(request()).await?;
            let chunk = stream.next().await.expect("one chunk")?;
            assert_eq!(chunk.model, "chat", "the route streams in its own name");
            Ok(chunk.choices[0].delta.content.clone().unwrap_or_default())
        }
    }

    fn request() -> CreateChatCompletionRequest {
        serde_json::from_value(serde_json::json!({
            "model": "chat",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .expect("request")
    }

    const ANSWERS: Option<Behavior> = Some(Behavior::Answers);
    const FAILS: Option<Behavior> = Some(Behavior::Fails);
    const NOT_LOADED: Option<Behavior> = None;

    mod fallback {
        use super::*;

        #[tokio::test]
        async fn the_first_target_that_answers_gets_the_request() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[
                    ("local", None, FAILS),
                    ("hosted", None, ANSWERS),
                    ("spare", None, ANSWERS),
                ],
            );
            assert_eq!(fixture.answer().await.expect("hosted answers"), "hosted");
            assert_eq!(fixture.stream().await.expect("hosted streams"), "hosted");
            assert_eq!(fixture.requests("local"), 2);
            assert_eq!(fixture.requests("spare"), 0);
        }

        #[tokio::test]
        async fn a_target_that_did_not_load_is_passed_over() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[("local", None, NOT_LOADED), ("hosted", None, ANSWERS)],
            );
            assert_eq!(fixture.answer().await.expect("hosted answers"), "hosted");
            assert_eq!(fixture.stream().await.expect("hosted streams"), "hosted");
        }

        #[tokio::test]
        async fn a_rate_limited_target_hands_the_request_on() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[
                    ("local", None, Some(Behavior::RateLimited)),
                    ("hosted", None, ANSWERS),
                ],
            );
            assert_eq!(fixture.answer().await.expect("hosted answers"), "hosted");
        }

        #[tokio::test]
        async fn a_target_with_no_first_token_in_time_hands_the_request_on() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                Some("50ms"),
                &[
                    ("local", None, Some(Behavior::Slow(Duration::from_secs(5)))),
                    ("hosted", None, ANSWERS),
                ],
            );
            let started = Instant::now();
            assert_eq!(fixture.answer().await.expect("hosted answers"), "hosted");
            assert_eq!(fixture.stream().await.expect("hosted streams"), "hosted");
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "{:?}",
                started.elapsed()
            );
        }

        #[tokio::test]
        async fn a_slow_target_within_the_timeout_answers() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                Some("5s"),
                &[
                    (
                        "local",
                        None,
                        Some(Behavior::Slow(Duration::from_millis(20))),
                    ),
                    ("hosted", None, ANSWERS),
                ],
            );
            assert_eq!(fixture.answer().await.expect("local answers"), "local");
            assert_eq!(fixture.requests("hosted"), 0);
        }
    }

    mod failures {
        use super::*;

        #[tokio::test]
        async fn the_error_names_each_target_and_why_it_failed() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                Some("50ms"),
                &[
                    ("local", None, FAILS),
                    ("slow", None, Some(Behavior::Slow(Duration::from_secs(5)))),
                ],
            );
            let error = fixture.answer().await.expect_err("nothing answers");
            let message = error.to_string();
            assert!(
                message.contains("All models in model router 'chat' failed"),
                "{message}"
            );
            assert!(
                message.contains("'local'") && message.contains("local is down"),
                "{message}"
            );
            assert!(
                message.contains("'slow' sent no first output within 50ms"),
                "{message}"
            );
            let OpenAIError::ApiError(api_error) = error else {
                panic!("an API error");
            };
            assert_eq!(
                ApiErrorKind::of(&api_error),
                None,
                "not every target was rate limited"
            );
        }

        #[tokio::test]
        async fn a_route_whose_targets_are_all_rate_limited_is_rate_limited() {
            let fixture = Fixture::new(
                RouteStrategy::RoundRobin,
                None,
                &[
                    ("a", None, Some(Behavior::RateLimited)),
                    ("b", None, Some(Behavior::RateLimited)),
                ],
            );
            let OpenAIError::ApiError(api_error) =
                fixture.answer().await.expect_err("nothing answers")
            else {
                panic!("an API error");
            };
            assert_eq!(
                ApiErrorKind::of(&api_error),
                Some(ApiErrorKind::RateLimited)
            );
        }

        #[tokio::test]
        async fn a_request_every_target_refuses_is_refused() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[
                    ("a", None, Some(Behavior::RefusesTheRequest)),
                    ("b", None, Some(Behavior::RefusesTheRequest)),
                ],
            );
            let OpenAIError::ApiError(api_error) =
                fixture.answer().await.expect_err("every target refuses")
            else {
                panic!("an API error");
            };
            assert_eq!(
                ApiErrorKind::of(&api_error),
                Some(ApiErrorKind::InvalidRequest),
                "{api_error:?}"
            );
            assert!(
                api_error.message.contains("'a'") && api_error.message.contains("'b'"),
                "{}",
                api_error.message
            );
        }

        /// A provider often opens a stream with a chunk that names the role and carries no
        /// output. Until the first output, the next target can still serve the request.
        #[tokio::test]
        async fn a_stream_that_fails_before_its_first_output_goes_to_the_next_target() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[
                    ("local", None, Some(Behavior::FailsAfterAnEmptyChunk)),
                    ("hosted", None, ANSWERS),
                ],
            );
            assert_eq!(
                fixture.stream_all().await.expect("hosted streams"),
                "hosted"
            );
            assert_eq!(fixture.requests("local"), 1);
        }

        /// A stream that closes before any output, as from a server that answers a streamed
        /// request with a body that is not a stream, is a failure: the next target gets the
        /// request.
        #[tokio::test]
        async fn a_stream_that_closes_before_any_output_goes_to_the_next_target() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[
                    ("local", None, Some(Behavior::ClosesBeforeAnyOutput)),
                    ("hosted", None, ANSWERS),
                ],
            );
            assert_eq!(fixture.answer().await.expect("hosted answers"), "hosted");
            assert_eq!(
                fixture.stream_all().await.expect("hosted streams"),
                "hosted"
            );
            assert_eq!(fixture.requests("local"), 2);
        }

        /// The timeout limits the wait for the first output, whether or not the client streams:
        /// a target that starts in time keeps the request however long its answer takes.
        #[tokio::test]
        async fn the_timeout_limits_the_first_token_and_not_the_whole_answer() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                Some("50ms"),
                &[
                    (
                        "local",
                        None,
                        Some(Behavior::SlowToFinish(Duration::from_millis(150))),
                    ),
                    ("hosted", None, ANSWERS),
                ],
            );
            assert_eq!(fixture.answer().await.expect("local answers"), "local");
            assert_eq!(fixture.stream_all().await.expect("local streams"), "local");
            assert_eq!(fixture.requests("hosted"), 0);
        }

        #[tokio::test]
        async fn a_route_with_no_loaded_target_says_so() {
            for strategy in [
                RouteStrategy::Fallback,
                RouteStrategy::Weighted,
                RouteStrategy::RoundRobin,
                RouteStrategy::LowestLatency,
            ] {
                let fixture = Fixture::new(strategy, None, &[("local", None, NOT_LOADED)]);
                let error = fixture.answer().await.expect_err("nothing can answer");
                assert!(
                    error
                        .to_string()
                        .contains("No model in model router 'chat' is loaded"),
                    "{error}"
                );
            }
        }
    }

    mod health {
        use super::*;

        #[tokio::test]
        async fn a_target_that_fails_three_requests_in_a_row_is_passed_over() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[("local", None, FAILS), ("hosted", None, ANSWERS)],
            );
            for _ in 0..10 {
                assert_eq!(fixture.answer().await.expect("hosted answers"), "hosted");
            }
            assert_eq!(
                fixture.requests("local"),
                FAILURES_BEFORE_PASSED_OVER,
                "local gets no request once it failed three in a row"
            );
            assert_eq!(fixture.requests("hosted"), 10);
        }

        #[tokio::test]
        async fn a_request_refused_as_invalid_does_not_count_against_the_target() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[
                    ("local", None, Some(Behavior::RefusesTheRequest)),
                    ("hosted", None, ANSWERS),
                ],
            );
            for _ in 0..10 {
                assert_eq!(fixture.answer().await.expect("hosted answers"), "hosted");
            }
            assert_eq!(
                fixture.requests("local"),
                10,
                "local refused each request, and still gets the next one first"
            );
        }

        #[tokio::test]
        async fn when_every_target_is_passed_over_they_still_get_requests() {
            let fixture = Fixture::new(
                RouteStrategy::Fallback,
                None,
                &[("local", None, FAILS), ("hosted", None, FAILS)],
            );
            for _ in 0..5 {
                fixture.answer().await.expect_err("nothing answers");
            }
            assert_eq!(fixture.requests("local"), 5);
            assert_eq!(fixture.requests("hosted"), 5);
        }
    }

    mod weighted {
        use super::*;

        #[tokio::test]
        async fn a_failed_pick_hands_the_request_to_the_others_by_weight() {
            let fixture = Fixture::new(
                RouteStrategy::Weighted,
                None,
                &[
                    ("spare", Some(0), ANSWERS),
                    ("heavy", Some(1_000_000), FAILS),
                    ("middle", Some(10), ANSWERS),
                ],
            );
            // `spare` is never the pick, and after `heavy` fails, `middle` outweighs it.
            for _ in 0..2 {
                assert_eq!(fixture.answer().await.expect("an answer"), "middle");
            }
            assert_eq!(fixture.requests("spare"), 0);
        }

        #[tokio::test]
        async fn every_request_goes_to_a_loaded_target() {
            let fixture = Fixture::new(
                RouteStrategy::Weighted,
                None,
                &[
                    ("local", Some(100), NOT_LOADED),
                    ("hosted", Some(1), ANSWERS),
                ],
            );
            for _ in 0..50 {
                assert_eq!(fixture.answer().await.expect("hosted answers"), "hosted");
            }
            assert_eq!(fixture.stream().await.expect("hosted streams"), "hosted");
        }
    }

    mod lowest_latency {
        use super::*;

        #[tokio::test]
        async fn once_each_target_answered_the_fastest_gets_the_requests() {
            let fixture = Fixture::new(
                RouteStrategy::LowestLatency,
                None,
                &[
                    (
                        "slow",
                        None,
                        Some(Behavior::Slow(Duration::from_millis(30))),
                    ),
                    ("fast", None, ANSWERS),
                ],
            );
            let mut answers = Vec::new();
            for _ in 0..10 {
                answers.push(fixture.answer().await.expect("an answer"));
            }
            assert_eq!(
                answers[..2],
                ["slow", "fast"],
                "each target gets a first request"
            );
            assert!(answers[2..].iter().all(|a| a == "fast"), "{answers:?}");
        }

        #[tokio::test]
        async fn a_failed_pick_hands_the_request_to_the_next_fastest() {
            let fixture = Fixture::new(
                RouteStrategy::LowestLatency,
                None,
                &[("a", None, FAILS), ("b", None, ANSWERS)],
            );
            for _ in 0..3 {
                assert_eq!(fixture.answer().await.expect("b answers"), "b");
            }
        }
    }

    mod round_robin {
        use super::*;

        #[tokio::test]
        async fn each_request_starts_with_the_next_loaded_target() {
            let fixture = Fixture::new(
                RouteStrategy::RoundRobin,
                None,
                &[
                    ("local", None, NOT_LOADED),
                    ("hosted", None, ANSWERS),
                    ("spare", None, ANSWERS),
                ],
            );
            let mut answers = Vec::new();
            for _ in 0..4 {
                answers.push(fixture.answer().await.expect("a loaded target answers"));
            }
            assert_eq!(answers, ["hosted", "spare", "hosted", "spare"]);
        }

        #[tokio::test]
        async fn a_failed_turn_hands_the_request_to_the_next_target() {
            let fixture = Fixture::new(
                RouteStrategy::RoundRobin,
                None,
                &[
                    ("a", None, FAILS),
                    ("b", None, ANSWERS),
                    ("c", None, ANSWERS),
                ],
            );
            let mut answers = Vec::new();
            for _ in 0..3 {
                answers.push(fixture.answer().await.expect("an answer"));
            }
            assert_eq!(answers, ["b", "b", "c"]);
        }
    }
}
