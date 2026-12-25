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
use futures::{TryStreamExt, stream::StreamExt};
use llms::{
    chat::{Chat, nsql::SqlGeneration},
    progress::Progress,
};
use model_capabilities::{Capability, CapabilityStore, require};
use rand::{
    distr::{Distribution, weighted::WeightedIndex},
    rng,
};
use spicepod::component::worker;
use std::{
    collections::HashMap,
    sync::{Arc, atomic::AtomicUsize},
};
use tokio::sync::RwLock;
use tracing::{Instrument, Span};

pub struct RouterModel {
    pub router_name: String,
    models_cfg: Vec<worker::RouterConfig>,
    state: RouterState,
    models: Arc<RwLock<HashMap<String, Arc<dyn Chat>>>>,
    capabilities: Arc<RwLock<CapabilityStore>>,
}

pub enum RouterState {
    None,
    RoundRobin { incr: AtomicUsize },
}

impl RouterModel {
    /// Assumes all `models_cfg` to be of same enum type.
    pub fn new(
        router_name: String,
        models_cfg: &[worker::RouterConfig],
        models: Arc<RwLock<HashMap<String, Arc<dyn Chat>>>>,
        capabilities: Arc<RwLock<CapabilityStore>>,
    ) -> Self {
        let initial_state = match models_cfg.first() {
            Some(worker::RouterConfig::RoundRobin { .. }) => RouterState::RoundRobin {
                incr: AtomicUsize::default(),
            },
            _ => RouterState::None,
        };

        Self {
            router_name,
            models_cfg: models_cfg.to_vec(),
            models,
            capabilities,
            state: initial_state,
        }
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

    /// The route's targets whose model is loaded and serves chat, with that model. A target
    /// that did not load is reported and left out, so the strategy chooses among the others.
    async fn loaded_targets(&self) -> Vec<(worker::RouterConfig, Arc<dyn Chat>)> {
        let mut loaded = Vec::with_capacity(self.models_cfg.len());
        for target in &self.models_cfg {
            let name = target.from();
            match self.chat_model(&name).await {
                Some(model) => loaded.push((target.clone(), model)),
                None => report_unloaded_target(&name),
            }
        }
        loaded
    }

    /// The model of the target `select` chooses among the loaded targets.
    async fn select_loaded(
        &self,
        select: impl FnOnce(&[worker::RouterConfig]) -> Option<String>,
    ) -> Result<Arc<dyn Chat>, OpenAIError> {
        let loaded = self.loaded_targets().await;
        let targets: Vec<worker::RouterConfig> =
            loaded.iter().map(|(target, _)| target.clone()).collect();
        let Some(name) = (!targets.is_empty()).then(|| select(&targets)).flatten() else {
            return Err(no_loaded_target(&self.router_name));
        };
        tracing::info!(
            target: "task_history",
            progress = Progress::log().title(format!(
                "Worker '{}' deferring request to model '{name}'", self.router_name.clone()
            )).to_jsonl(),
        );
        loaded
            .into_iter()
            .find_map(|(target, model)| (target.from() == name).then_some(model))
            .ok_or_else(|| no_loaded_target(&self.router_name))
    }

    async fn select_from_weighted(&self) -> Result<Arc<dyn Chat>, OpenAIError> {
        self.select_loaded(select_from_weighted).await
    }

    async fn select_from_round_robin(&self) -> Result<Arc<dyn Chat>, OpenAIError> {
        let RouterState::RoundRobin { incr } = &self.state else {
            return Err(OpenAIError::InvalidArgument(format!(
                "Model router '{}' incorrectly initialized",
                self.router_name
            )));
        };
        self.select_loaded(|targets| select_from_round_robin(incr, targets))
            .await
    }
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

#[async_trait::async_trait]
impl Chat for RouterModel {
    /// The smallest of each limit among the models it routes between, since a request may
    /// reach any of them; a limit is unknown when one of them does not report it.
    async fn token_limits(&self) -> llms::chat::TokenLimits {
        let routed: Option<Vec<Arc<dyn Chat>>> = {
            let models = self.models.read().await;
            self.models_cfg
                .iter()
                .map(|config| models.get(&config.from()).map(Arc::clone))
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
        Ok(Box::pin(match self.models_cfg.first() {
            Some(worker::RouterConfig::RoundRobin { .. }) => {
                self.select_from_round_robin().await?.chat_stream(req).instrument(span.clone()).await
            }
            Some(worker::RouterConfig::Weighted { .. }) => {
                self.select_from_weighted().await?.chat_stream(req).instrument(span.clone()).await
            }
            Some(worker::RouterConfig::Fallback { .. }) => {
                let fallbacks = into_ordered_fallbacks(&self.models_cfg);
                for (name, _) in fallbacks {
                    tracing::info!(
                        target: "task_history",
                        progress = Progress::log().title(format!(
                            "Worker '{}' deferring request to model '{name}'", self.router_name.clone()
                        )).to_jsonl(),
                    );
                    let Some(model) = self.chat_model(&name).await else {
                        report_unloaded_target(&name);
                        continue;
                    };

                    match model.chat_stream(req.clone()).instrument(span.clone()).await {
                        Err(e) => {
                            tracing::error!(
                                target: "task_history",
                                progress = Progress::error()
                                .title(format!(
                                    "Error occured in model '{name}'"
                                ))
                                .content(e.to_string())
                                .to_jsonl(),
                            );
                        },

                        // Check if first item in stream is `Err` since this is a common error by providers.
                        Ok(stream) => {
                            let mut peekable = Box::pin(Box::pin(stream).peekable());
                            match peekable.as_mut().peek().await.as_ref() {
                                Some(Err(e)) => {
                                    tracing::error!(
                                        target: "task_history",
                                        progress = Progress::error()
                                        .title(format!(
                                            "Error occured in model '{name}'"
                                        ))
                                        .content(e.to_string())
                                        .to_jsonl(),
                                    );
                                },
                                None | Some(Ok(_)) => return Ok(peekable),
                            }
                        }
                    }
                }
                Err(OpenAIError::ApiError(ApiError {
                    message: format!(
                        "All models in model router '{}' failed. Check logging for error details",
                        self.router_name
                    ),
                    r#type: None,
                    param: None,
                    code: None,
                }))
            }
            None => Err(OpenAIError::ApiError(ApiError {
                message: format!("No models within model router '{}'.", self.router_name),
                r#type: None,
                param: None,
                code: None,
            })),
        }?
        .map_ok(move |mut ss| {
            ss.model.clone_from(&public_name);
            ss
        })))
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let span = Span::current();
        match self.models_cfg.first() {
            Some(worker::RouterConfig::RoundRobin { .. }) => {
                self.select_from_round_robin().await?.chat_request(req).instrument(span.clone()).await
            }
            Some(worker::RouterConfig::Weighted { .. }) => {
                self.select_from_weighted().await?.chat_request(req).instrument(span.clone()).await
            }
            Some(worker::RouterConfig::Fallback { .. }) => {
                let fallbacks = into_ordered_fallbacks(&self.models_cfg);
                for (name, _) in fallbacks {
                    tracing::info!(
                        target: "task_history",
                        progress = Progress::log().title(format!(
                            "Worker '{}' deferring request to model '{name}'", self.router_name.clone()
                        )).to_jsonl(),
                    );
                    let Some(model) = self.chat_model(&name).await else {
                        report_unloaded_target(&name);
                        continue;
                    };

                    match model.chat_request(req.clone()).instrument(span.clone()).await {
                        Err(e) => {
                            tracing::error!(
                                target: "task_history",
                                progress = Progress::error()
                                .title(format!(
                                    "Error occured in model '{name}'"
                                ))
                                .content(e.to_string())
                                .to_jsonl(),
                            );
                        },

                        Ok(resp) => return Ok(resp),
                    }
                }
                Err(OpenAIError::ApiError(ApiError {
                    message: format!(
                        "All models in model router '{}' failed. Check logging for error details",
                        self.router_name
                    ),
                    r#type: None,
                    param: None,
                    code: None,
                }))
            }
            None => Err(OpenAIError::ApiError(ApiError {
                message: format!("No models within model router '{}'.", self.router_name),
                r#type: None,
                param: None,
                code: None,
            })),
        }
        .map(|mut r| {
            r.model.clone_from(&self.router_name);
            r
        })
    }

    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }
}

/// A fallback target that is not loaded is passed over like one that fails: the next target
/// gets the request.
fn report_unloaded_target(name: &str) {
    tracing::error!(
        target: "task_history",
        progress = Progress::error()
            .title(format!("Model '{name}' is not loaded, so the router passes over it"))
            .to_jsonl(),
    );
}

/// Assumes all elements of `cfg` are [`worker::RouterConfig::Weighted`].
/// Returns `None` if `cfg.len() <=0`
fn select_from_weighted(cfg: &[worker::RouterConfig]) -> Option<String> {
    let weighted: Vec<(&String, u32)> = cfg
        .iter()
        .filter_map(|c| {
            if let worker::RouterConfig::Weighted { from, weight } = c {
                Some((from, *weight))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    let index = if let Ok(dist) = WeightedIndex::new(weighted.iter().map(|(_, w)| w)) {
        let mut rng = rng();
        dist.sample(&mut rng)
    } else {
        0
    };

    weighted.get(index).map(|&(a, _)| a.clone())
}

/// Assumes all elements of `cfg` are [`worker::RouterConfig::Fallback`].
fn into_ordered_fallbacks(cfg: &[worker::RouterConfig]) -> Vec<(String, u32)> {
    let mut fallbacks = cfg
        .iter()
        .filter_map(|c| {
            if let worker::RouterConfig::Fallback { from, order } = c {
                Some((from.clone(), *order))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    fallbacks.sort_by_key(|(_, a)| *a);
    fallbacks
}

fn select_from_round_robin(incr: &AtomicUsize, models: &[worker::RouterConfig]) -> Option<String> {
    if models.is_empty() {
        return None;
    }
    let idx = incr.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    models
        .get(idx % models.len())
        .map(spicepod::component::worker::RouterConfig::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    mod unloaded_target {
        use super::*;
        use async_openai::types::chat::CreateChatCompletionStreamResponse;

        /// A chat model that answers every request with its own name.
        struct Answers(&'static str);

        #[async_trait::async_trait]
        impl Chat for Answers {
            fn as_sql(&self) -> Option<&dyn SqlGeneration> {
                None
            }

            async fn chat_request(
                &self,
                _req: CreateChatCompletionRequest,
            ) -> Result<CreateChatCompletionResponse, OpenAIError> {
                Ok(serde_json::from_value(serde_json::json!({
                    "id": "1", "object": "chat.completion", "created": 0, "model": self.0,
                    "choices": [{"index": 0, "finish_reason": "stop",
                        "message": {"role": "assistant", "content": self.0}}]
                }))
                .expect("response"))
            }

            async fn chat_stream(
                &self,
                _req: CreateChatCompletionRequest,
            ) -> Result<ChatCompletionResponseStream, OpenAIError> {
                let chunk: CreateChatCompletionStreamResponse =
                    serde_json::from_value(serde_json::json!({
                        "id": "1", "object": "chat.completion.chunk", "created": 0, "model": self.0,
                        "choices": [{"index": 0, "finish_reason": null,
                            "delta": {"role": "assistant", "content": self.0}}]
                    }))
                    .expect("chunk");
                Ok(Box::pin(futures::stream::iter([Ok(chunk)])))
            }
        }

        /// A route over `cfg` where only the models named in `loaded` are in the model store.
        fn router(cfg: &[worker::RouterConfig], loaded: &[&'static str]) -> RouterModel {
            let models: HashMap<String, Arc<dyn Chat>> = loaded
                .iter()
                .map(|name| {
                    (
                        (*name).to_string(),
                        Arc::new(Answers(name)) as Arc<dyn Chat>,
                    )
                })
                .collect();
            RouterModel::new(
                "chat".to_string(),
                cfg,
                Arc::new(RwLock::new(models)),
                Arc::new(RwLock::new(HashMap::new())),
            )
        }

        /// `local` failed to load, so only `hosted` is in the model store.
        fn router_over_unloaded_first_target() -> RouterModel {
            router(
                &[
                    worker::RouterConfig::Fallback {
                        from: "local".to_string(),
                        order: 1,
                    },
                    worker::RouterConfig::Fallback {
                        from: "hosted".to_string(),
                        order: 2,
                    },
                ],
                &["hosted"],
            )
        }

        async fn answer(router: &RouterModel) -> Result<String, OpenAIError> {
            let response = router.chat_request(request()).await?;
            Ok(response.choices[0]
                .message
                .content
                .clone()
                .unwrap_or_default())
        }

        fn request() -> CreateChatCompletionRequest {
            serde_json::from_value(serde_json::json!({
                "model": "chat",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .expect("request")
        }

        #[tokio::test]
        async fn a_target_that_did_not_load_falls_back_to_the_next() {
            let response = router_over_unloaded_first_target()
                .chat_request(request())
                .await
                .expect("the loaded target must answer");
            assert_eq!(
                response.choices[0].message.content.as_deref(),
                Some("hosted")
            );
        }

        #[tokio::test]
        async fn a_stream_falls_back_past_a_target_that_did_not_load() {
            let mut stream = router_over_unloaded_first_target()
                .chat_stream(request())
                .await
                .expect("the loaded target must stream");
            let chunk = stream
                .next()
                .await
                .expect("one chunk")
                .expect("not an error");
            assert_eq!(chunk.choices[0].delta.content.as_deref(), Some("hosted"));
        }

        #[tokio::test]
        async fn a_route_with_no_loaded_target_reports_that_all_failed() {
            let router = RouterModel::new(
                "chat".to_string(),
                &[worker::RouterConfig::Fallback {
                    from: "local".to_string(),
                    order: 1,
                }],
                Arc::new(RwLock::new(HashMap::new())),
                Arc::new(RwLock::new(HashMap::new())),
            );
            let error = router
                .chat_request(request())
                .await
                .expect_err("nothing can answer");
            assert!(
                error
                    .to_string()
                    .contains("All models in model router 'chat' failed"),
                "{error}"
            );
        }

        #[tokio::test]
        async fn a_weighted_route_sends_every_request_to_a_loaded_target() {
            let router = router(
                &[
                    worker::RouterConfig::Weighted {
                        from: "local".to_string(),
                        weight: 100,
                    },
                    worker::RouterConfig::Weighted {
                        from: "hosted".to_string(),
                        weight: 1,
                    },
                ],
                &["hosted"],
            );
            for _ in 0..50 {
                assert_eq!(answer(&router).await.expect("hosted answers"), "hosted");
            }
        }

        #[tokio::test]
        async fn a_weighted_stream_goes_to_a_loaded_target() {
            let mut stream = router(
                &[
                    worker::RouterConfig::Weighted {
                        from: "local".to_string(),
                        weight: 100,
                    },
                    worker::RouterConfig::Weighted {
                        from: "hosted".to_string(),
                        weight: 1,
                    },
                ],
                &["hosted"],
            )
            .chat_stream(request())
            .await
            .expect("the loaded target must stream");
            let chunk = stream
                .next()
                .await
                .expect("one chunk")
                .expect("not an error");
            assert_eq!(chunk.choices[0].delta.content.as_deref(), Some("hosted"));
        }

        #[tokio::test]
        async fn a_round_robin_route_turns_only_to_loaded_targets() {
            let router = router(
                &[
                    worker::RouterConfig::RoundRobin {
                        from: "local".to_string(),
                    },
                    worker::RouterConfig::RoundRobin {
                        from: "hosted".to_string(),
                    },
                    worker::RouterConfig::RoundRobin {
                        from: "spare".to_string(),
                    },
                ],
                &["hosted", "spare"],
            );
            let mut answers = Vec::new();
            for _ in 0..4 {
                answers.push(answer(&router).await.expect("a loaded target answers"));
            }
            assert_eq!(answers, ["hosted", "spare", "hosted", "spare"]);
        }

        #[tokio::test]
        async fn a_balanced_route_with_no_loaded_target_says_so() {
            for cfg in [
                worker::RouterConfig::Weighted {
                    from: "local".to_string(),
                    weight: 1,
                },
                worker::RouterConfig::RoundRobin {
                    from: "local".to_string(),
                },
            ] {
                let error = answer(&router(&[cfg], &[]))
                    .await
                    .expect_err("nothing can answer");
                assert!(
                    error
                        .to_string()
                        .contains("No model in model router 'chat' is loaded"),
                    "{error}"
                );
            }
        }
    }

    mod weighted {

        use super::*;
        #[test]
        fn test_select_from_weighted() {
            let cfg = vec![
                worker::RouterConfig::Weighted {
                    from: "example1.com".to_string(),
                    weight: 1,
                },
                worker::RouterConfig::Weighted {
                    from: "example2.com".to_string(),
                    weight: 2,
                },
                worker::RouterConfig::Weighted {
                    from: "example3.com".to_string(),
                    weight: 4,
                },
            ];
            // Every expectation below is derived from `cfg` rather than
            // restating its weights, so editing the fixture above cannot leave
            // the assertions silently describing the old weighting.
            let mut arms: Vec<(String, f64, u32)> = cfg
                .iter()
                .filter_map(|c| {
                    if let worker::RouterConfig::Weighted { from, weight } = c {
                        Some((from.clone(), f64::from(*weight), 0))
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(
                arms.len(),
                cfg.len(),
                "every arm of the fixture must be Weighted for these bounds to hold"
            );
            let total_weight: f64 = arms.iter().map(|(_, weight, _)| weight).sum();

            let n = 1000;
            // Every draw must land on a known arm. Skipping the ones that don't
            // would let a draw vanish from the tally, and the bounds below are
            // noise margins wide enough to absorb a fair number of vanished
            // draws without noticing — so a `select_from_weighted` that started
            // returning `None`, or a name outside the fixture, would leave every
            // count uniformly low and the test still passing. Neither is
            // reachable for this fixture (`WeightedIndex` accepts these weights,
            // and it only ever samples an index into them), which is exactly why
            // a draw that isn't one of them should fail loudly rather than be
            // dropped.
            for draw in 1..n {
                let Some(v) = select_from_weighted(&cfg) else {
                    panic!("draw {draw} selected nothing from the fixture");
                };
                let Some((_, _, count)) = arms.iter_mut().find(|(from, _, _)| *from == v) else {
                    panic!("draw {draw} selected '{v}', not an arm of the fixture");
                };
                *count += 1;
            }

            // A heavier arm must be selected more often than a lighter one. The
            // fixture ascends by weight, so comparing consecutive pairs covers
            // every arm; the weight assertion is what keeps that true if the
            // fixture is reordered.
            for pair in arms.windows(2) {
                let [lighter, heavier] = pair else {
                    continue;
                };
                let (lighter, light_weight, light_count) = lighter;
                let (heavier, heavy_weight, heavy_count) = heavier;
                assert!(
                    heavy_weight > light_weight,
                    "the fixture's arms must ascend by weight, but '{heavier}' \
                     ({heavy_weight}) does not outweigh '{lighter}' ({light_weight})"
                );
                assert!(
                    heavy_count > light_count,
                    "'{heavier}' (weight {heavy_weight}) was selected {heavy_count} times, \
                     no more often than the lighter '{lighter}' (weight {light_weight}, \
                     {light_count} times)"
                );
            }

            // Regression test for #12537. The draw is random and unseeded, so
            // these bounds are noise margins rather than accuracy targets, and a
            // margin sized by eye is a flaky test: this suite runs on every
            // sign-off, so a bound only a couple of standard deviations wide reds
            // out PRs that touch nothing in this crate.
            //
            // Each count is binomial over `draws` trials, so the tolerance is
            // derived from the weights rather than hardcoded — five standard
            // deviations, two-sided, which fails by chance about once in 580,000
            // runs. That is still tight enough to catch a real mis-weighting: the
            // band is ±14% of the mean on the heaviest arm, widening to ±39% on
            // the lightest, whose count is smallest and so proportionally
            // noisiest. Two-sided matters as much as the width — an arm selected
            // far too *rarely* is as much a weighting bug as one selected too
            // often.
            let draws = f64::from(n - 1);

            for (from, weight, count) in &arms {
                let share = weight / total_weight;
                let expected = draws * share;
                let deviation = (f64::from(*count) - expected).abs();
                let tolerance = 5.0 * (draws * share * (1.0 - share)).sqrt();

                assert!(
                    deviation < tolerance,
                    "'{from}' (weight {weight}) selected {count} times, {deviation:.1} away \
                     from the expected {expected:.1} (tolerance {tolerance:.1})"
                );
            }
        }
    }

    mod roundrobin {
        use super::*;
        #[test]
        fn test_select_from_round_robin() {
            let cfg = vec![
                worker::RouterConfig::RoundRobin {
                    from: "example1.com".to_string(),
                },
                worker::RouterConfig::RoundRobin {
                    from: "example2.com".to_string(),
                },
            ];
            let incr = AtomicUsize::new(0);
            assert_eq!(select_from_round_robin(&incr, &[]), None);
            assert_eq!(
                select_from_round_robin(&incr, cfg.as_slice()),
                Some("example1.com".to_string())
            );
            assert_eq!(
                select_from_round_robin(&incr, cfg.as_slice()),
                Some("example2.com".to_string())
            );
            assert_eq!(
                select_from_round_robin(&incr, cfg.as_slice()),
                Some("example1.com".to_string())
            );
            assert_eq!(
                select_from_round_robin(&incr, cfg.as_slice()),
                Some("example2.com".to_string())
            );
        }
    }

    mod fallback {

        use super::*;

        #[test]
        fn test_into_ordered_fallbacks_empty() {
            assert_eq!(into_ordered_fallbacks(&[]), vec![]);
        }

        #[test]
        fn test_into_ordered_fallbacks_single_fallback() {
            assert_eq!(
                into_ordered_fallbacks(&[worker::RouterConfig::Fallback {
                    from: "example.com".to_string(),
                    order: 1,
                }]),
                vec![("example.com".to_string(), 1)]
            );
        }

        #[test]
        fn test_into_ordered_fallbacks_multiple_fallbacks() {
            assert_eq!(
                into_ordered_fallbacks(&[
                    worker::RouterConfig::Fallback {
                        from: "example1.com".to_string(),
                        order: 2,
                    },
                    worker::RouterConfig::Fallback {
                        from: "example2.com".to_string(),
                        order: 1,
                    },
                    worker::RouterConfig::Fallback {
                        from: "example3.com".to_string(),
                        order: 3,
                    }
                ]),
                vec![
                    ("example2.com".to_string(), 1),
                    ("example1.com".to_string(), 2),
                    ("example3.com".to_string(), 3),
                ]
            );
        }

        #[test]
        fn test_into_ordered_fallbacks_mixed_configs() {
            assert_eq!(
                into_ordered_fallbacks(&[
                    worker::RouterConfig::Fallback {
                        from: "example1.com".to_string(),
                        order: 2,
                    },
                    worker::RouterConfig::Weighted {
                        from: "example2.com".to_string(),
                        weight: 50,
                    },
                    worker::RouterConfig::Fallback {
                        from: "example3.com".to_string(),
                        order: 1,
                    },
                    worker::RouterConfig::RoundRobin {
                        from: "example4.com".to_string(),
                    }
                ]),
                vec![
                    ("example3.com".to_string(), 1),
                    ("example1.com".to_string(), 2),
                ]
            );
        }

        #[test]
        fn test_into_ordered_fallbacks_no_fallbacks() {
            assert_eq!(
                into_ordered_fallbacks(&[
                    worker::RouterConfig::Weighted {
                        from: "example1.com".to_string(),
                        weight: 50,
                    },
                    worker::RouterConfig::RoundRobin {
                        from: "example2.com".to_string(),
                    }
                ]),
                vec![]
            );
        }

        #[test]
        fn test_into_ordered_fallbacks_equal_orders() {
            let result = into_ordered_fallbacks(&[
                worker::RouterConfig::Fallback {
                    from: "example1.com".to_string(),
                    order: 1,
                },
                worker::RouterConfig::Fallback {
                    from: "example2.com".to_string(),
                    order: 1,
                },
                worker::RouterConfig::Fallback {
                    from: "example3.com".to_string(),
                    order: 2,
                },
            ]);

            assert_eq!(result.len(), 3);

            assert!(result.contains(&("example1.com".to_string(), 1)));
            assert!(result.contains(&("example2.com".to_string(), 1)));
            assert!(result.contains(&("example3.com".to_string(), 2)));

            let order_1_count = result.iter().take_while(|(_, order)| *order == 1).count();
            assert_eq!(order_1_count, 2);
        }
    }
}
