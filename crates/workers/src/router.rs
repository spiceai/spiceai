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
        ChatCompletionResponseStream, CreateChatCompletionRequest, CreateChatCompletionResponse,
    },
};
use chat_api::ApiErrorKind;
use futures::{TryStreamExt, stream::StreamExt};
use llms::{
    chat::{Chat, nsql::SqlGeneration},
    progress::Progress,
};
use model_capabilities::{Capability, CapabilityStore, require};
use rand::{
    Rng,
    distr::{Distribution, weighted::WeightedIndex},
    rng,
};
use spicepod::component::route::{ModelRoute, RouteStrategy};
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::RwLock;
use tracing::{Instrument, Span};

use crate::metrics::{self, Outcome};

/// How many requests in a row a target may fail before the route passes over it.
pub const FAILURES_BEFORE_PASSED_OVER: u32 = 3;

/// How long the route passes over a target that failed [`FAILURES_BEFORE_PASSED_OVER`]
/// requests in a row.
pub const PASSED_OVER_FOR: Duration = Duration::from_secs(30);

/// A model that sends each request to one of its targets, other models of the Spicepod.
///
/// The strategy picks the order in which the targets get the request. A target that fails
/// before its first token, or sends none within the route's timeout, hands the request to the
/// next target in that order. After the first token, the route stays with that target.
pub struct RouterModel {
    pub router_name: String,
    strategy: RouteStrategy,
    first_token_timeout: Option<Duration>,
    targets: Vec<Target>,
    /// The round robin turn: which target the next request starts with.
    turn: AtomicUsize,
    models: Arc<RwLock<HashMap<String, Arc<dyn Chat>>>>,
    capabilities: Arc<RwLock<CapabilityStore>>,
}

struct Target {
    model: String,
    weight: u32,
    health: Health,
}

/// A target's recent failures, so the route passes over a target that keeps failing.
#[derive(Default)]
struct Health(Mutex<HealthState>);

#[derive(Default)]
struct HealthState {
    failures_in_a_row: u32,
    passed_over_until: Option<Instant>,
}

impl Health {
    fn state(&self) -> MutexGuard<'_, HealthState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn passed_over(&self, now: Instant) -> bool {
        self.state()
            .passed_over_until
            .is_some_and(|until| now < until)
    }

    fn succeeded(&self) {
        *self.state() = HealthState::default();
    }

    /// Records a failed request. Returns whether it is the failure that makes the route pass
    /// over the target.
    fn failed(&self, now: Instant) -> bool {
        let mut state = self.state();
        state.failures_in_a_row += 1;
        if state.failures_in_a_row < FAILURES_BEFORE_PASSED_OVER {
            return false;
        }
        state.failures_in_a_row = 0;
        state.passed_over_until = Some(now + PASSED_OVER_FOR);
        true
    }
}

/// Why a target did not answer a request.
#[derive(Debug)]
struct Failure {
    outcome: Outcome,
    reason: String,
    /// Whether the failure says something about the target, so that it counts toward passing
    /// over the target. A request the target refuses as invalid says something about the
    /// request: the next request can succeed.
    counts_against_target: bool,
}

impl Failure {
    fn of(error: &OpenAIError) -> Self {
        let kind = match error {
            OpenAIError::ApiError(api_error) => ApiErrorKind::of(api_error),
            _ => None,
        };
        Self {
            outcome: if kind == Some(ApiErrorKind::RateLimited) {
                Outcome::RateLimited
            } else {
                Outcome::Error
            },
            reason: error.to_string(),
            counts_against_target: kind != Some(ApiErrorKind::InvalidRequest),
        }
    }

    fn timed_out(limit: Duration) -> Self {
        Self {
            outcome: Outcome::Timeout,
            reason: format!("sent no first token within {}", humanize(limit)),
            counts_against_target: true,
        }
    }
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
            router_name,
            strategy: route.strategy,
            first_token_timeout: route.first_token_timeout().ok().flatten(),
            targets: route
                .targets
                .iter()
                .map(|target| Target {
                    model: target.model.clone(),
                    weight: target.weight(),
                    health: Health::default(),
                })
                .collect(),
            turn: AtomicUsize::new(0),
            models,
            capabilities,
        }
    }

    /// The names of the route's targets, in the order the Spicepod lists them.
    pub fn target_names(&self) -> impl Iterator<Item = &str> {
        self.targets.iter().map(|target| target.model.as_str())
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

    /// The order in which the loaded targets get a request: the strategy's pick first. A target
    /// the route passes over after repeated failures gets the request only when every loaded
    /// target is passed over.
    fn attempt_order(&self, loaded: &[bool], now: Instant, rng: &mut impl Rng) -> Vec<usize> {
        let (healthy, passed_over): (Vec<usize>, Vec<usize>) = (0..self.targets.len())
            .filter(|&i| loaded[i])
            .partition(|&i| !self.targets[i].health.passed_over(now));
        let mut pool = if healthy.is_empty() {
            passed_over
        } else {
            healthy
        };
        match self.strategy {
            RouteStrategy::Fallback => pool,
            RouteStrategy::RoundRobin => {
                if !pool.is_empty() {
                    let start = self.turn.fetch_add(1, Ordering::Relaxed) % pool.len();
                    pool.rotate_left(start);
                }
                pool
            }
            RouteStrategy::Weighted => {
                let weights: Vec<u32> = pool.iter().map(|&i| self.targets[i].weight).collect();
                weighted_order(&pool, &weights, rng)
            }
        }
    }

    /// Sends a request to the targets in turn, with `attempt`, until one answers.
    async fn serve<T, F, Fut>(&self, mut attempt: F) -> Result<T, OpenAIError>
    where
        F: FnMut(Arc<dyn Chat>) -> Fut,
        Fut: Future<Output = Result<T, Failure>>,
    {
        let mut models = Vec::with_capacity(self.targets.len());
        for target in &self.targets {
            let model = self.chat_model(&target.model).await;
            if model.is_none() {
                report_unloaded_target(&target.model);
            }
            models.push(model);
        }
        let loaded: Vec<bool> = models.iter().map(Option::is_some).collect();
        let order = self.attempt_order(&loaded, Instant::now(), &mut rng());
        for (i, target) in self.targets.iter().enumerate() {
            if !order.contains(&i) {
                metrics::record(&self.router_name, &target.model, Outcome::Skipped);
            }
        }
        if order.is_empty() {
            return Err(no_loaded_target(&self.router_name));
        }

        let mut failures = Vec::new();
        for i in order {
            let target = &self.targets[i];
            let Some(model) = models[i].clone() else {
                continue;
            };
            tracing::info!(
                target: "task_history",
                progress = Progress::log().title(format!(
                    "Route '{}' sends the request to model '{}'", self.router_name, target.model
                )).to_jsonl(),
            );
            let started = Instant::now();
            let answer = match self.first_token_timeout {
                Some(limit) => tokio::time::timeout(limit, attempt(model))
                    .await
                    .unwrap_or_else(|_| Err(Failure::timed_out(limit))),
                None => attempt(model).await,
            };
            match answer {
                Ok(answer) => {
                    target.health.succeeded();
                    metrics::record(&self.router_name, &target.model, Outcome::Ok);
                    metrics::record_first_token(
                        &self.router_name,
                        &target.model,
                        started.elapsed(),
                    );
                    tracing::info!(target: "task_history", route_target = %target.model, "labels");
                    return Ok(answer);
                }
                Err(failure) => {
                    metrics::record(&self.router_name, &target.model, failure.outcome);
                    tracing::error!(
                        target: "task_history",
                        progress = Progress::error()
                            .title(format!("Error occured in model '{}'", target.model))
                            .content(failure.reason.clone())
                            .to_jsonl(),
                    );
                    if failure.counts_against_target && target.health.failed(Instant::now()) {
                        tracing::warn!(
                            "Route '{}' passes over model '{}' for {}: it failed {FAILURES_BEFORE_PASSED_OVER} requests in a row.",
                            self.router_name,
                            target.model,
                            humanize(PASSED_OVER_FOR),
                        );
                    }
                    failures.push((target.model.as_str(), failure));
                }
            }
        }
        Err(all_failed(&self.router_name, &failures))
    }
}

/// `pool` in the order a weighted route tries it: one target drawn at random in proportion to
/// `weights` (the weight of each target of `pool`), then the others by weight, highest first.
/// When no target has a weight above zero, the order is by weight alone, which is list order.
fn weighted_order(pool: &[usize], weights: &[u32], rng: &mut impl Rng) -> Vec<usize> {
    let mut rest: Vec<(usize, u32)> = pool.iter().copied().zip(weights.iter().copied()).collect();
    // A stable sort, so targets of equal weight keep their list order.
    rest.sort_by_key(|&(_, weight)| std::cmp::Reverse(weight));
    let first = WeightedIndex::new(weights)
        .ok()
        .map(|dist| pool[dist.sample(rng)]);
    first
        .into_iter()
        .chain(
            rest.into_iter()
                .map(|(i, _)| i)
                .filter(|&i| Some(i) != first),
        )
        .collect()
}

fn no_loaded_target(router_name: &str) -> OpenAIError {
    OpenAIError::ApiError(ApiError {
        message: format!(
            "No model in model router '{router_name}' is loaded. Check logging for the reason each model did not load"
        ),
        r#type: None,
        param: None,
        code: None,
    })
}

/// The error when every target the route tried failed. It names each target and why it
/// failed. When every one of them was rate limited, the error is a rate limit too.
fn all_failed(router_name: &str, failures: &[(&str, Failure)]) -> OpenAIError {
    let reasons = failures
        .iter()
        .map(|(model, failure)| format!("'{model}' {}", failure.reason))
        .collect::<Vec<_>>()
        .join("; ");
    let rate_limited = !failures.is_empty()
        && failures
            .iter()
            .all(|(_, failure)| failure.outcome == Outcome::RateLimited);
    OpenAIError::ApiError(ApiError {
        message: format!("All models in model router '{router_name}' failed: {reasons}"),
        r#type: rate_limited.then(|| ApiErrorKind::RateLimited.error_type().to_string()),
        param: None,
        code: None,
    })
}

/// A target that is not loaded is passed over: the next target gets the request.
fn report_unloaded_target(name: &str) {
    tracing::error!(
        target: "task_history",
        progress = Progress::error()
            .title(format!("Model '{name}' is not loaded, so the router passes over it"))
            .to_jsonl(),
    );
}

/// A duration as a Spicepod writes one, such as `20s` or `500ms`.
fn humanize(duration: Duration) -> String {
    let millis = duration.as_millis();
    if millis.is_multiple_of(1000) {
        format!("{}s", millis / 1000)
    } else {
        format!("{millis}ms")
    }
}

/// Opens `model`'s stream and waits for its first item, so a target that fails at once fails
/// before the client sees anything and the next target gets the request.
async fn first_chunk(
    model: Arc<dyn Chat>,
    req: CreateChatCompletionRequest,
    span: Span,
) -> Result<ChatCompletionResponseStream, Failure> {
    let stream = model
        .chat_stream(req)
        .instrument(span)
        .await
        .map_err(|e| Failure::of(&e))?;
    let mut peekable = Box::pin(stream.peekable());
    if let Some(Err(e)) = peekable.as_mut().peek().await {
        return Err(Failure::of(e));
    }
    Ok(peekable)
}

#[async_trait::async_trait]
impl Chat for RouterModel {
    /// The smallest of each limit among the models it routes between, since a request may
    /// reach any of them; a limit is unknown when one of them does not report it.
    async fn token_limits(&self) -> llms::chat::TokenLimits {
        let routed: Option<Vec<Arc<dyn Chat>>> = {
            let models = self.models.read().await;
            self.targets
                .iter()
                .map(|target| models.get(&target.model).map(Arc::clone))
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
        let public_name = self.router_name.clone();
        let stream = self
            .serve(|model| first_chunk(model, req.clone(), span.clone()))
            .await?;
        Ok(Box::pin(stream.map_ok(move |mut chunk| {
            chunk.model.clone_from(&public_name);
            chunk
        })))
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let span = Span::current();
        let mut response = self
            .serve(|model| {
                let req = req.clone();
                let span = span.clone();
                async move {
                    model
                        .chat_request(req)
                        .instrument(span)
                        .await
                        .map_err(|e| Failure::of(&e))
                }
            })
            .await?;
        response.model.clone_from(&self.router_name);
        Ok(response)
    }

    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_openai::types::chat::CreateChatCompletionStreamResponse;
    use rand::{SeedableRng, rngs::StdRng};
    use spicepod::component::route::RouteTarget;
    use std::sync::atomic::AtomicU32;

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
                Behavior::Answers => Ok(()),
                Behavior::Slow(delay) => {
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
            let failure = self.answer().await.err();
            let chunk: CreateChatCompletionStreamResponse =
                serde_json::from_value(serde_json::json!({
                    "id": "1", "object": "chat.completion.chunk", "created": 0, "model": self.name,
                    "choices": [{"index": 0, "finish_reason": null,
                        "delta": {"role": "assistant", "content": self.name}}]
                }))
                .expect("chunk");
            // A provider that fails mid-request often does so as the stream's first item.
            Ok(Box::pin(futures::stream::iter([match failure {
                Some(e) => Err(e),
                None => Ok(chunk),
            }])))
        }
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
                message.contains("'slow' sent no first token within 50ms"),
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
        async fn a_route_with_no_loaded_target_says_so() {
            for strategy in [
                RouteStrategy::Fallback,
                RouteStrategy::Weighted,
                RouteStrategy::RoundRobin,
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

        #[test]
        fn a_passed_over_target_gets_requests_again_after_the_cooldown() {
            let health = Health::default();
            let now = Instant::now();
            assert!(!health.failed(now));
            assert!(!health.failed(now));
            assert!(health.failed(now), "the third failure in a row");
            assert!(health.passed_over(now));
            let just_before = PASSED_OVER_FOR
                .checked_sub(Duration::from_millis(1))
                .expect("the cooldown is longer than 1ms");
            assert!(health.passed_over(now + just_before));
            assert!(!health.passed_over(now + PASSED_OVER_FOR));
            // Back in the rotation with a clean count: one more failure does not pass it over.
            assert!(!health.failed(now + PASSED_OVER_FOR));
            assert!(!health.passed_over(now + PASSED_OVER_FOR));
        }

        #[test]
        fn an_answer_clears_the_count_of_failures() {
            let health = Health::default();
            let now = Instant::now();
            assert!(!health.failed(now));
            assert!(!health.failed(now));
            health.succeeded();
            assert!(!health.failed(now));
            assert!(!health.failed(now));
            assert!(!health.passed_over(now));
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

        #[test]
        fn picks_follow_the_weights() {
            let weights = [1_u32, 2, 4];
            let pool = [0_usize, 1, 2];
            let total: u32 = weights.iter().sum();
            let draws = 70_000_u32;
            let mut rng = StdRng::seed_from_u64(17);
            let mut picks = [0_u32; 3];
            for _ in 0..draws {
                let order = weighted_order(&pool, &weights, &mut rng);
                assert_eq!(order.len(), pool.len(), "every target is in the order once");
                picks[order[0]] += 1;
            }
            for (i, weight) in weights.iter().enumerate() {
                let expected = f64::from(draws) * f64::from(*weight) / f64::from(total);
                let share = f64::from(picks[i]);
                assert!(
                    (share - expected).abs() < expected * 0.05,
                    "target {i}: {share} picks, expected about {expected}"
                );
            }
        }

        #[test]
        fn after_the_pick_the_others_follow_by_weight() {
            let mut rng = StdRng::seed_from_u64(3);
            for _ in 0..100 {
                let order = weighted_order(&[0, 1, 2, 3], &[5, 0, 9, 5], &mut rng);
                let mut by_weight = vec![2, 0, 3, 1];
                by_weight.retain(|i| *i != order[0]);
                assert_eq!(order[1..], by_weight[..], "pick {}", order[0]);
            }
        }

        #[test]
        fn with_no_weight_above_zero_the_order_is_the_list() {
            let order = weighted_order(&[4, 7], &[0, 0], &mut StdRng::seed_from_u64(1));
            assert_eq!(order, vec![4, 7]);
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
