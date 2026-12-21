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

//! A route over embedding models.
//!
//! Vectors from different models are not comparable: a search that embeds its query with one
//! model finds nothing useful among vectors another model wrote. So an embeddings route sends a
//! request only to the targets that put text in the same vector space as its first target. It
//! checks each target once it loads, with [`PROBE_TEXTS`], before the target gets a request.

use std::{
    collections::HashMap,
    fmt,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
    time::Duration,
};

use async_openai::types::embeddings::{CreateEmbeddingRequest, CreateEmbeddingResponse};
use chunking::{Chunker, ChunkingConfig, RecursiveSplittingChunker};
use llms::embeddings::{Embed, EmbeddingInput, Error as EmbedError, Result as EmbedResult};
use spicepod::component::route::ModelRoute;
use tokio::sync::{Notify, RwLock};
use tokio::time::Instant;

use crate::route::{Failure, Route, RouteError};

/// The texts every target of an embeddings route embeds once, so the route can check that the
/// targets put text in the same vector space. They are fixed, so no request content is sent to
/// check a target.
pub const PROBE_TEXTS: [&str; 3] = [
    "The quick brown fox jumps over the lazy dog.",
    "Revenue grew in every region this quarter.",
    "How do I reset my password?",
];

/// The least cosine similarity, for each of [`PROBE_TEXTS`], between a target's vector and the
/// route's, for the target to count as the same model. Copies of one model served at another
/// precision are well above it. Unrelated models are well below it.
pub const SAME_MODEL_SIMILARITY: f32 = 0.9;

/// The longest a request waits for the check of a target that loaded since the last request,
/// and the longest a check may take. A target whose check takes longer gets no request until a
/// later check passes.
pub const CHECK_WAIT: Duration = Duration::from_secs(10);

/// How long after a check that could not run the route checks the target again. No request
/// waits for that check.
pub const CHECK_RETRY_AFTER: Duration = Duration::from_secs(30);

type EmbeddingStore = Arc<RwLock<HashMap<String, Arc<dyn Embed>>>>;

/// An embedding model that sends each request to one of its targets, other embedding models of
/// the Spicepod, in the order its strategy picks.
pub struct EmbeddingRouter {
    route: Route,
    embeddings: EmbeddingStore,
    /// The size of the route's vectors, from its first target.
    size: i32,
    /// The first target's vectors for [`PROBE_TEXTS`]: each target's must match them.
    reference: Arc<Vec<Vec<f32>>>,
    /// The model instance the reference came from, for its chunker and parallelism.
    reference_model: Weak<dyn Embed>,
    /// Each target's check, by name, for the model instance it checked: a target that reloads
    /// is checked again.
    checks: Arc<Mutex<HashMap<String, Check>>>,
    /// Notified each time a check ends.
    checked: Arc<Notify>,
}

struct Check {
    instance: Weak<dyn Embed>,
    state: CheckState,
}

#[derive(Clone, Debug, PartialEq)]
enum CheckState {
    /// The target is embedding the probe texts. `retry` is set when an earlier check of the same
    /// model could not run: requests wait for a first check, not for a retry.
    Running { retry: bool },
    /// The target makes vectors in the route's space.
    Passed,
    /// The target makes vectors in another space, for the reason given.
    Failed(String),
    /// The check could not run: the target failed, or took longer than [`CHECK_WAIT`]. The route
    /// checks the target again from `retry_at`.
    Unavailable { retry_at: Instant },
}

impl fmt::Debug for EmbeddingRouter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmbeddingRouter")
            .field("name", &self.route.name)
            .field("targets", &self.route.target_names().collect::<Vec<_>>())
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl EmbeddingRouter {
    /// The route `route` of the embedding model `name`. It fails while its first target is not
    /// loaded: the first target sets the size of the route's vectors, and the vectors each other
    /// target must match, so they stay the same after a restart. It waits for the checks of the
    /// other loaded targets, so they serve from the first request.
    pub async fn new(
        name: String,
        route: &ModelRoute,
        embeddings: EmbeddingStore,
    ) -> EmbedResult<Self> {
        let route = Route::new(name, route);
        let Some(first_name) = route.target_names().next().map(str::to_string) else {
            return Err(EmbedError::FailedToInstantiateEmbeddingModel {
                source: format!(
                    "Route '{}' has no targets. Add a target to the route",
                    route.name
                )
                .into(),
            });
        };
        let first = embeddings.read().await.get(&first_name).cloned();
        let Some(first) = first else {
            return Err(EmbedError::FailedToInstantiateEmbeddingModel {
                source: format!(
                    "Route '{}' loads once its first target, '{first_name}', loads. The first target sets the vectors that each other target must match",
                    route.name
                )
                .into(),
            });
        };
        let reference = probe(first.as_ref()).await.map_err(|e| {
            EmbedError::FailedToInstantiateEmbeddingModel {
                source: format!(
                    "Route '{}' could not embed with its model '{first_name}' to check its targets: {e}",
                    route.name
                )
                .into(),
            }
        })?;
        let size = match first.size() {
            -1 => reference
                .first()
                .and_then(|vector| i32::try_from(vector.len()).ok())
                .unwrap_or(-1),
            size => size,
        };
        let checks = HashMap::from([(
            first_name,
            Check {
                instance: Arc::downgrade(&first),
                state: CheckState::Passed,
            },
        )]);
        let router = Self {
            route,
            embeddings,
            size,
            reference: Arc::new(reference),
            reference_model: Arc::downgrade(&first),
            checks: Arc::new(Mutex::new(checks)),
            checked: Arc::new(Notify::new()),
        };
        router.targets().await;
        Ok(router)
    }

    fn checks(&self) -> MutexGuard<'_, HashMap<String, Check>> {
        lock(&self.checks)
    }

    /// Each target's model, in list order, when it is loaded and makes vectors in the route's
    /// space. A target loaded since its last check gets a check, and the request waits up to
    /// [`CHECK_WAIT`] for it.
    async fn targets(&self) -> Vec<Option<Arc<dyn Embed>>> {
        let loaded: Vec<(String, Option<Arc<dyn Embed>>)> = {
            let store = self.embeddings.read().await;
            self.route
                .target_names()
                .map(|name| (name.to_string(), store.get(name).cloned()))
                .collect()
        };
        for (name, model) in &loaded {
            if let Some(model) = model {
                self.start_check(name, model);
            }
        }
        let deadline = tokio::time::Instant::now() + CHECK_WAIT;
        loop {
            // Enabled before the states are read, so a check that ends after the read wakes it.
            let checked = self.checked.notified();
            tokio::pin!(checked);
            checked.as_mut().enable();
            let states: Vec<Option<CheckState>> = loaded
                .iter()
                .map(|(name, model)| model.as_ref().and_then(|model| self.state_of(name, model)))
                .collect();
            let running = states
                .iter()
                .any(|state| matches!(state, Some(CheckState::Running { retry: false })));
            if !running || tokio::time::timeout_at(deadline, checked).await.is_err() {
                return loaded
                    .into_iter()
                    .zip(states)
                    .map(|((_, model), state)| model.filter(|_| state == Some(CheckState::Passed)))
                    .collect();
            }
        }
    }

    /// The check of `model`, the instance of the target `name` loaded now, if it has one.
    fn state_of(&self, name: &str, model: &Arc<dyn Embed>) -> Option<CheckState> {
        let instance = Arc::downgrade(model);
        self.checks()
            .get(name)
            .filter(|check| Weak::ptr_eq(&check.instance, &instance))
            .map(|check| check.state.clone())
    }

    /// Starts a check of `model`, the instance of the target `name` loaded now, when the target
    /// has none for this instance, or when its check could not run and is due again.
    fn start_check(&self, name: &str, model: &Arc<dyn Embed>) {
        let instance = Arc::downgrade(model);
        let mut checks = self.checks();
        let retry = match checks.get(name) {
            Some(check) if Weak::ptr_eq(&check.instance, &instance) => match check.state {
                CheckState::Unavailable { retry_at } if Instant::now() >= retry_at => true,
                _ => return,
            },
            _ => false,
        };
        checks.insert(
            name.to_string(),
            Check {
                instance,
                state: CheckState::Running { retry },
            },
        );
        drop(checks);
        tokio::spawn(check_target(
            self.route.name.clone(),
            name.to_string(),
            Arc::clone(model),
            Arc::clone(&self.reference),
            Arc::clone(&self.checks),
            Arc::clone(&self.checked),
        ));
    }

    /// The model the route took its vectors from, while it is still loaded.
    fn reference_model(&self) -> Option<Arc<dyn Embed>> {
        self.reference_model.upgrade()
    }

    async fn serve<T, F, Fut>(&self, attempt: F) -> EmbedResult<T>
    where
        F: FnMut(Arc<dyn Embed>) -> Fut,
        Fut: Future<Output = Result<T, Failure>>,
    {
        let targets = self.targets().await;
        self.route
            .serve(targets, "did not answer", attempt)
            .await
            .map_err(|e| route_error(&self.route.name, &e))
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Embeds [`PROBE_TEXTS`] with `model`.
async fn probe(model: &dyn Embed) -> EmbedResult<Vec<Vec<f32>>> {
    let input = EmbeddingInput::StringArray(PROBE_TEXTS.iter().map(ToString::to_string).collect());
    Ok(Arc::unwrap_or_clone(model.embed(input).await?))
}

/// Why vectors `got` for [`PROBE_TEXTS`] are not in the same space as `reference`, if they are
/// not.
fn space_mismatch(reference: &[Vec<f32>], got: &[Vec<f32>]) -> Option<String> {
    if got.len() != reference.len() {
        return Some(format!(
            "it returned {} vectors for {} texts",
            got.len(),
            reference.len()
        ));
    }
    for (want, got) in reference.iter().zip(got) {
        if want.len() != got.len() {
            return Some(format!(
                "its vectors have {} dimensions, and the route's have {}",
                got.len(),
                want.len()
            ));
        }
    }
    let least = reference
        .iter()
        .zip(got)
        .map(|(want, got)| cosine_similarity(want, got))
        .fold(f32::INFINITY, f32::min);
    (least < SAME_MODEL_SIMILARITY).then(|| {
        format!(
            "its vectors are not in the route's vector space (cosine similarity {least:.2}, below {SAME_MODEL_SIMILARITY})"
        )
    })
}

fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    let norm = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>().sqrt();
    let norms = norm(a) * norm(b);
    if norms > 0.0 { dot / norms } else { 0.0 }
}

/// Checks that `model`, the target `name`, makes vectors in the same space as `reference`,
/// records the result in `checks`, and notifies `checked`. A target that fails to embed is
/// checked again after [`CHECK_RETRY_AFTER`].
async fn check_target(
    route: String,
    name: String,
    model: Arc<dyn Embed>,
    reference: Arc<Vec<Vec<f32>>>,
    checks: Arc<Mutex<HashMap<String, Check>>>,
    checked: Arc<Notify>,
) {
    let retry_in = CHECK_RETRY_AFTER.as_secs();
    let state = match tokio::time::timeout(CHECK_WAIT, probe(model.as_ref())).await {
        Ok(Ok(vectors)) => match space_mismatch(&reference, &vectors) {
            None => CheckState::Passed,
            Some(reason) => {
                tracing::warn!(
                    "Route '{route}' passes over model '{name}': {reason}. The targets of an embeddings route must be the same model. Remove '{name}' from the route, or change it to the model of the route's other targets."
                );
                CheckState::Failed(reason)
            }
        },
        Ok(Err(e)) => {
            tracing::warn!(
                "Route '{route}' could not check model '{name}', so it passes over the model and checks it again in {retry_in} seconds: {e}"
            );
            CheckState::Unavailable {
                retry_at: Instant::now() + CHECK_RETRY_AFTER,
            }
        }
        Err(_) => {
            tracing::warn!(
                "Route '{route}' could not check model '{name}' within {} seconds, so it passes over the model and checks it again in {retry_in} seconds",
                CHECK_WAIT.as_secs()
            );
            CheckState::Unavailable {
                retry_at: Instant::now() + CHECK_RETRY_AFTER,
            }
        }
    };
    let instance = Arc::downgrade(&model);
    let mut checks = lock(&checks);
    if let Some(check) = checks.get_mut(&name)
        && Weak::ptr_eq(&check.instance, &instance)
    {
        check.state = state;
    }
    drop(checks);
    checked.notify_waiters();
}

/// Why an embedding target did not answer: a rate limit, input it could not take, or another
/// error.
fn failure_of(error: &EmbedError) -> Failure {
    match error {
        EmbedError::RateLimited { .. } => Failure::rate_limited(error.to_string()),
        EmbedError::FailedToPrepareInput { .. } => Failure::refused(error.to_string()),
        _ => Failure::error(error.to_string()),
    }
}

/// The error a client gets when no target answered. When every target the route tried was
/// rate limited, the error is a rate limit too. When every one refused the input, the error is
/// an input error.
fn route_error(router_name: &str, error: &RouteError) -> EmbedError {
    let source = error.message(router_name).into();
    if error.rate_limited() {
        EmbedError::RateLimited { source }
    } else if error.refused() {
        EmbedError::FailedToPrepareInput { source }
    } else {
        EmbedError::FailedToCreateEmbedding { source }
    }
}

#[async_trait::async_trait]
impl Embed for EmbeddingRouter {
    async fn embed(&self, input: EmbeddingInput) -> EmbedResult<Arc<Vec<Vec<f32>>>> {
        self.serve(|model| {
            let input = input.clone();
            async move { model.embed(input).await.map_err(|e| failure_of(&e)) }
        })
        .await
    }

    async fn embed_request(
        &self,
        req: CreateEmbeddingRequest,
    ) -> EmbedResult<Arc<CreateEmbeddingResponse>> {
        let response = self
            .serve(|model| {
                let req = req.clone();
                async move { model.embed_request(req).await.map_err(|e| failure_of(&e)) }
            })
            .await?;
        let mut response = Arc::unwrap_or_clone(response);
        response.model.clone_from(&self.route.name);
        Ok(Arc::new(response))
    }

    /// The chunker of the target the route took its vectors from, so the route splits text the
    /// same way whichever target embeds it.
    fn chunker(&self, cfg: &ChunkingConfig) -> EmbedResult<Arc<dyn Chunker>> {
        match self.reference_model() {
            Some(model) => model.chunker(cfg),
            None => Ok(Arc::new(
                RecursiveSplittingChunker::with_character_sizer(cfg)
                    .map_err(|e| EmbedError::FailedToCreateChunker { source: e.into() })?,
            )),
        }
    }

    fn parallelism(&self) -> Option<usize> {
        self.reference_model()?.parallelism()
    }

    fn size(&self) -> i32 {
        self.size
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    /// An embedding model that puts each text at a fixed vector, turned by `angle` radians in
    /// the plane of its first two dimensions. It fails requests as `fails` says, and the route's
    /// check when `check_fails` is set.
    #[derive(Debug)]
    struct TestModel {
        angle: f32,
        size: usize,
        fails: Option<fn() -> EmbedError>,
        check_fails: bool,
        /// How long the route's check takes.
        check_delay: Option<Duration>,
        requests: Arc<AtomicU32>,
        /// How many checks the route ran.
        checks: Arc<AtomicU32>,
    }

    impl TestModel {
        fn new(angle: f32) -> Self {
            Self {
                angle,
                size: 4,
                fails: None,
                check_fails: false,
                check_delay: None,
                requests: Arc::new(AtomicU32::new(0)),
                checks: Arc::new(AtomicU32::new(0)),
            }
        }

        fn vector(&self, text: &str) -> Vec<f32> {
            let mut vector = vec![0.0; self.size];
            let n = PROBE_TEXTS.iter().position(|p| *p == text).unwrap_or(0);
            // A different direction for each text, so a mismatch in any one of them shows.
            let base = f32::from(u8::try_from(n).expect("few texts"));
            vector[0] = (base + self.angle).cos();
            vector[1] = (base + self.angle).sin();
            vector
        }
    }

    #[async_trait::async_trait]
    impl Embed for TestModel {
        async fn embed(&self, input: EmbeddingInput) -> EmbedResult<Arc<Vec<Vec<f32>>>> {
            let texts = match input {
                EmbeddingInput::String(text) => vec![text],
                EmbeddingInput::StringArray(texts) => texts,
                _ => Vec::new(),
            };
            let is_check = texts.iter().map(String::as_str).eq(PROBE_TEXTS);
            if is_check {
                self.checks.fetch_add(1, Ordering::Relaxed);
            }
            if is_check && let Some(delay) = self.check_delay {
                tokio::time::sleep(delay).await;
            }
            if is_check && self.check_fails {
                return Err(down());
            }
            if !is_check {
                self.requests.fetch_add(1, Ordering::Relaxed);
                if let Some(fails) = self.fails {
                    return Err(fails());
                }
            }
            Ok(Arc::new(texts.iter().map(|t| self.vector(t)).collect()))
        }

        fn size(&self) -> i32 {
            i32::try_from(self.size).expect("a small size")
        }
    }

    fn rate_limited() -> EmbedError {
        EmbedError::RateLimited {
            source: "Rate limit reached".into(),
        }
    }

    fn invalid_input() -> EmbedError {
        EmbedError::FailedToPrepareInput {
            source: "integer arrays are not supported".into(),
        }
    }

    /// A fallback route over `targets`.
    fn fallback_over(targets: &[&str]) -> ModelRoute {
        ModelRoute {
            strategy: spicepod::component::route::RouteStrategy::Fallback,
            timeout: None,
            targets: targets
                .iter()
                .map(|name| spicepod::component::route::RouteTarget {
                    model: (*name).to_string(),
                    weight: None,
                })
                .collect(),
        }
    }

    fn down() -> EmbedError {
        EmbedError::FailedToCreateEmbedding {
            source: "the server is down".into(),
        }
    }

    #[derive(Debug)]
    struct Fixture {
        router: EmbeddingRouter,
        store: EmbeddingStore,
        requests: HashMap<&'static str, Arc<AtomicU32>>,
    }

    impl Fixture {
        /// A fallback route over `targets`, with their models loaded as given.
        async fn new(targets: Vec<(&'static str, Option<TestModel>)>) -> EmbedResult<Self> {
            let route = ModelRoute {
                strategy: spicepod::component::route::RouteStrategy::Fallback,
                timeout: None,
                targets: targets
                    .iter()
                    .map(|(name, _)| spicepod::component::route::RouteTarget {
                        model: (*name).to_string(),
                        weight: None,
                    })
                    .collect(),
            };
            let mut models: HashMap<String, Arc<dyn Embed>> = HashMap::new();
            let mut requests = HashMap::new();
            for (name, model) in targets {
                if let Some(model) = model {
                    requests.insert(name, Arc::clone(&model.requests));
                    models.insert(name.to_string(), Arc::new(model));
                }
            }
            let store = Arc::new(RwLock::new(models));
            let router =
                EmbeddingRouter::new("embed".to_string(), &route, Arc::clone(&store)).await?;
            let fixture = Self {
                router,
                store,
                requests,
            };
            fixture.checks_done().await;
            Ok(fixture)
        }

        /// Waits for the checks the route started in the background.
        async fn checks_done(&self) {
            for _ in 0..100 {
                let running = self
                    .router
                    .checks()
                    .values()
                    .any(|check| matches!(check.state, CheckState::Running { .. }));
                if !running {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            panic!("the checks did not finish");
        }

        fn requests(&self, name: &str) -> u32 {
            self.requests[name].load(Ordering::Relaxed)
        }

        async fn embed(&self) -> EmbedResult<Vec<f32>> {
            let vectors = self
                .router
                .embed(EmbeddingInput::String("hello".to_string()))
                .await?;
            Ok(vectors[0].clone())
        }
    }

    #[tokio::test]
    async fn a_route_loads_once_a_target_loads() {
        let error = Fixture::new(vec![("local", None)])
            .await
            .expect_err("no target is loaded");
        assert!(
            error
                .to_string()
                .contains("Route 'embed' loads once its first target, 'local', loads"),
            "{error}"
        );
    }

    /// The route's vectors come from its first target, whichever target loads first, so a
    /// dataset that the route embedded is in the same space after a restart.
    #[tokio::test]
    async fn the_route_waits_for_its_first_target_and_takes_its_vectors_from_it() {
        let wider = || {
            let mut model = TestModel::new(0.0);
            model.size = 8;
            model
        };
        let error = Fixture::new(vec![("local", None), ("hosted", Some(wider()))])
            .await
            .expect_err("the first target is not loaded");
        assert!(
            error
                .to_string()
                .contains("Route 'embed' loads once its first target, 'local', loads"),
            "{error}"
        );

        let fixture = Fixture::new(vec![
            ("local", Some(TestModel::new(0.0))),
            ("hosted", Some(wider())),
        ])
        .await
        .expect("both are loaded");
        assert_eq!(
            fixture.router.size(),
            4,
            "the size of the first target's vectors"
        );
        assert!(
            matches!(
                fixture.router.checks()["hosted"].state,
                CheckState::Failed(_)
            ),
            "hosted's vectors have another size"
        );
    }

    /// A target that is loaded serves once its check passes: a request waits for the check
    /// rather than passing over the target.
    #[tokio::test]
    async fn a_request_waits_for_the_check_of_a_loaded_target() {
        let mut local = TestModel::new(0.0);
        local.fails = Some(down);
        let mut hosted = TestModel::new(0.01);
        hosted.check_delay = Some(Duration::from_millis(200));
        let hosted_requests = Arc::clone(&hosted.requests);
        let store: EmbeddingStore = Arc::new(RwLock::new(HashMap::from([
            ("local".to_string(), Arc::new(local) as Arc<dyn Embed>),
            ("hosted".to_string(), Arc::new(hosted) as Arc<dyn Embed>),
        ])));
        let router = EmbeddingRouter::new(
            "embed".to_string(),
            &fallback_over(&["local", "hosted"]),
            store,
        )
        .await
        .expect("the route loads");
        router
            .embed(EmbeddingInput::String("hello".to_string()))
            .await
            .expect("hosted answers once its check passes");
        assert_eq!(hosted_requests.load(Ordering::Relaxed), 1);
    }

    /// A check that never ends holds up requests for at most [`CHECK_WAIT`] in all: once it
    /// times out, requests do not wait for it.
    #[tokio::test(start_paused = true)]
    async fn a_check_that_never_ends_holds_up_no_request_after_it_times_out() {
        let mut hosted = TestModel::new(0.0);
        hosted.check_delay = Some(Duration::from_secs(3600));
        let store: EmbeddingStore = Arc::new(RwLock::new(HashMap::from([
            (
                "local".to_string(),
                Arc::new(TestModel::new(0.0)) as Arc<dyn Embed>,
            ),
            ("hosted".to_string(), Arc::new(hosted) as Arc<dyn Embed>),
        ])));
        let router = EmbeddingRouter::new(
            "embed".to_string(),
            &fallback_over(&["local", "hosted"]),
            store,
        )
        .await
        .expect("the route loads");
        for _ in 0..2 {
            let start = tokio::time::Instant::now();
            router
                .embed(EmbeddingInput::String("hello".to_string()))
                .await
                .expect("local answers");
            assert!(
                start.elapsed() < Duration::from_secs(1),
                "a request waited {:?}",
                start.elapsed()
            );
        }
    }

    /// A target whose check cannot run is checked again after [`CHECK_RETRY_AFTER`], not on
    /// each request, and no request waits for that check.
    #[tokio::test(start_paused = true)]
    async fn a_target_whose_check_cannot_run_is_checked_again_after_a_while() {
        let mut hosted = TestModel::new(0.0);
        hosted.check_fails = true;
        hosted.check_delay = Some(Duration::from_secs(5));
        let checks = Arc::clone(&hosted.checks);
        let fixture = Fixture::new(vec![
            ("local", Some(TestModel::new(0.0))),
            ("hosted", Some(hosted)),
        ])
        .await
        .expect("the route loads");
        // Each request is followed by more time than a check takes, so a check it started runs
        // and ends before the count.
        for _ in 0..2 {
            fixture.embed().await.expect("local answers");
            tokio::time::sleep(Duration::from_secs(6)).await;
        }
        assert_eq!(checks.load(Ordering::Relaxed), 1, "checked on each request");

        tokio::time::advance(CHECK_RETRY_AFTER).await;
        let start = tokio::time::Instant::now();
        fixture.embed().await.expect("local answers");
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "a request waited {:?} for a check that failed before",
            start.elapsed()
        );
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(checks.load(Ordering::Relaxed), 2);
        assert!(matches!(
            fixture.router.checks()["hosted"].state,
            CheckState::Unavailable { .. }
        ));
    }

    #[tokio::test]
    async fn a_request_every_target_refuses_is_an_input_error() {
        let mut local = TestModel::new(0.0);
        local.fails = Some(invalid_input);
        let mut hosted = TestModel::new(0.0);
        hosted.fails = Some(invalid_input);
        let fixture = Fixture::new(vec![("local", Some(local)), ("hosted", Some(hosted))])
            .await
            .expect("both are loaded");
        let error = fixture.embed().await.expect_err("every target refuses");
        assert!(
            matches!(error, EmbedError::FailedToPrepareInput { .. }),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_failed_target_hands_the_request_to_the_next() {
        let mut local = TestModel::new(0.0);
        local.fails = Some(down);
        let mut fixture = Fixture::new(vec![("local", Some(local)), ("hosted", None)])
            .await
            .expect("local is loaded");
        // `hosted` loads after the route, and serves once its check passes.
        let hosted = TestModel::new(0.01);
        fixture
            .requests
            .insert("hosted", Arc::clone(&hosted.requests));
        fixture
            .store
            .write()
            .await
            .insert("hosted".to_string(), Arc::new(hosted));
        fixture.router.targets().await;
        fixture.checks_done().await;
        fixture.embed().await.expect("hosted answers");
        assert_eq!(fixture.requests("hosted"), 1);
    }

    #[tokio::test]
    async fn a_target_in_another_vector_space_gets_no_request() {
        let mut local = TestModel::new(0.0);
        local.fails = Some(down);
        let fixture = Fixture::new(vec![
            ("local", Some(local)),
            // The same texts, a right angle away: another model.
            ("other", Some(TestModel::new(std::f32::consts::FRAC_PI_2))),
        ])
        .await
        .expect("both are loaded");
        let error = fixture
            .embed()
            .await
            .expect_err("only `other` could answer");
        assert_eq!(fixture.requests("other"), 0);
        assert!(error.to_string().contains("'local'"), "{error}");
        assert!(
            matches!(
                fixture.router.checks()["other"].state,
                CheckState::Failed(ref reason) if reason.contains("not in the route's vector space")
            ),
            "{:?}",
            fixture.router.checks()["other"].state
        );
    }

    #[tokio::test]
    async fn a_target_with_vectors_of_another_size_gets_no_request() {
        let mut wide = TestModel::new(0.0);
        wide.size = 8;
        let fixture = Fixture::new(vec![
            ("local", Some(TestModel::new(0.0))),
            ("wide", Some(wide)),
        ])
        .await
        .expect("both are loaded");
        assert!(matches!(
            fixture.router.checks()["wide"].state,
            CheckState::Failed(ref reason) if reason.contains("8 dimensions")
        ));
    }

    #[tokio::test]
    async fn a_route_whose_targets_are_all_rate_limited_is_rate_limited() {
        let mut local = TestModel::new(0.0);
        local.fails = Some(rate_limited);
        let mut hosted = TestModel::new(0.0);
        hosted.fails = Some(rate_limited);
        let fixture = Fixture::new(vec![("local", Some(local)), ("hosted", Some(hosted))])
            .await
            .expect("both are loaded");
        let error = fixture.embed().await.expect_err("nothing answers");
        assert!(matches!(error, EmbedError::RateLimited { .. }), "{error}");
        assert_eq!(fixture.requests("local"), 1);
        assert_eq!(fixture.requests("hosted"), 1);
    }

    #[tokio::test]
    async fn a_target_whose_check_cannot_embed_gets_no_request_until_a_check_passes() {
        let mut flaky = TestModel::new(0.0);
        flaky.check_fails = true;
        let fixture = Fixture::new(vec![
            ("local", Some(TestModel::new(0.0))),
            ("flaky", Some(flaky)),
        ])
        .await
        .expect("both are loaded");
        assert!(matches!(
            fixture.router.checks()["flaky"].state,
            CheckState::Unavailable { .. }
        ));

        let recovered = TestModel::new(0.0);
        let requests = Arc::clone(&recovered.requests);
        fixture
            .store
            .write()
            .await
            .insert("flaky".to_string(), Arc::new(recovered));
        fixture.router.targets().await;
        fixture.checks_done().await;
        assert_eq!(fixture.router.checks()["flaky"].state, CheckState::Passed);
        assert_eq!(requests.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_target_that_reloads_is_checked_again() {
        let fixture = Fixture::new(vec![
            ("local", Some(TestModel::new(0.0))),
            ("hosted", Some(TestModel::new(0.0))),
        ])
        .await
        .expect("both are loaded");
        assert_eq!(fixture.router.checks()["hosted"].state, CheckState::Passed);
        // `hosted` reloads as another model.
        fixture.store.write().await.insert(
            "hosted".to_string(),
            Arc::new(TestModel::new(std::f32::consts::PI)),
        );
        fixture.router.targets().await;
        fixture.checks_done().await;
        assert!(matches!(
            fixture.router.checks()["hosted"].state,
            CheckState::Failed(_)
        ));
    }

    #[tokio::test]
    async fn the_route_answers_in_its_own_name() {
        let fixture = Fixture::new(vec![("local", Some(TestModel::new(0.0)))])
            .await
            .expect("local is loaded");
        let response = fixture
            .router
            .embed_request(CreateEmbeddingRequest {
                model: "embed".to_string(),
                input: EmbeddingInput::String("hello".to_string()),
                ..CreateEmbeddingRequest::default()
            })
            .await
            .expect("local answers");
        assert_eq!(response.model, "embed");
    }

    #[test]
    fn vectors_of_the_same_model_at_another_precision_match() {
        let reference = vec![vec![0.6, 0.8, 0.0], vec![0.0, 0.6, 0.8]];
        let close = vec![vec![0.61, 0.79, 0.01], vec![0.01, 0.6, 0.79]];
        assert_eq!(space_mismatch(&reference, &close), None);
        let scaled = vec![vec![1.2, 1.6, 0.0], vec![0.0, 3.0, 4.0]];
        assert_eq!(
            space_mismatch(&reference, &scaled),
            None,
            "length does not matter"
        );
        let unrelated = vec![vec![0.0, 0.0, 1.0], vec![1.0, 0.0, 0.0]];
        assert!(space_mismatch(&reference, &unrelated).is_some());
    }
}
