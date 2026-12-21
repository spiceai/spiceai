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

use std::{collections::HashSet, sync::Arc, time::Duration};

use crate::{
    Result, Runtime, UnableToInitializeEmbeddingModelSnafu,
    embeddings::task::TaskEmbed,
    model::{ENABLE_MODEL_SUPPORT_MESSAGE, try_to_embedding},
    status,
};
use app::App;
use llms::embeddings::{Embed, Error as EmbedError};
use opentelemetry::KeyValue;
use runtime_metrics as metrics;
use snafu::prelude::*;
use spicepod::component::{
    embeddings::{EmbeddingPrefix, Embeddings},
    route::ModelRoute,
};

use super::model::{RouteSection, route_problems};

/// How long a Spicepod change waits for each model it loads before it applies the rest of the
/// change. The datasets that use a model still loading retry until it loads; the views fail.
pub(crate) const LOAD_WAIT_IN_APPLY: Duration = Duration::from_mins(2);

impl Runtime {
    pub(crate) async fn load_embeddings(self: &Arc<Self>) {
        let app_opt = self.read_app().await;

        if !cfg!(feature = "models") && app_opt.as_ref().is_some_and(|s| !s.embeddings.is_empty()) {
            tracing::error!(
                "Cannot load embedding models without the 'models' feature enabled. {ENABLE_MODEL_SUPPORT_MESSAGE}"
            );
            return;
        }

        if let Some(app) = app_opt.as_ref() {
            for in_embed in &app.embeddings {
                self.status
                    .update_embedding(&in_embed.name, status::ComponentStatus::Initializing);
            }
            // Routes last: a route loads once its first target loads.
            let (routes, models): (Vec<&Embeddings>, Vec<&Embeddings>) =
                app.embeddings.iter().partition(|e| e.route.is_some());
            for in_embed in models.into_iter().chain(routes) {
                self.load_embedding(in_embed, None).await;
            }
        }
    }

    /// Loads `in_embed`. A load that fails for a reason other than its Spicepod configuration is
    /// retried in the background with backoff until it succeeds, so the model and the datasets
    /// that use it recover once its provider answers.
    ///
    /// The caller sets the model's status first; each attempt sets it to error or ready.
    /// Returns after the first attempt, after `wait` with the load still running, or when a
    /// Spicepod change stops the load.
    async fn load_embedding(self: &Arc<Self>, in_embed: &Embeddings, wait: Option<Duration>) {
        let runtime = Arc::clone(self);
        let in_embed = in_embed.clone();
        let name = in_embed.name.clone();
        let attempted = self
            .embedding_loads
            .load_until_loaded(&name, self.status.shutdown_token(), wait, move || {
                let runtime = Arc::clone(&runtime);
                let in_embed = in_embed.clone();
                async move {
                    runtime
                        .try_load_embedding(&in_embed)
                        .await
                        .is_err_and(|e| !is_permanent_embedding_failure(&e))
                }
            })
            .await;
        if !attempted {
            tracing::warn!(
                "Embedding Model {name} did not load within {} seconds. The Spicepod change applies without it while it keeps loading.",
                LOAD_WAIT_IN_APPLY.as_secs()
            );
        }
    }

    /// One attempt to load `in_embed`, reported in its status, metrics and logs.
    async fn try_load_embedding(&self, in_embed: &Embeddings) -> Result<()> {
        let built = match &in_embed.route {
            Some(route) => self.build_embedding_route(in_embed, route).await,
            None => self.build_embedding(in_embed).await,
        };
        match built {
            Ok(e) => {
                self.embeds
                    .write()
                    .await
                    .insert(in_embed.name.clone(), Arc::new(e) as Arc<dyn Embed>);

                tracing::info!("Embedding Model {} ready", in_embed.name);
                metrics::embeddings::COUNT.add(1, &embedding_labels(in_embed));
                self.status
                    .update_embedding(&in_embed.name, status::ComponentStatus::Ready);
                Ok(())
            }
            Err(e) => {
                metrics::embeddings::LOAD_ERROR.add(1, &[]);
                if let Some(refused) = http_egress::refused_redirect(&e) {
                    let message = super::model::endpoint_redirect_message(
                        "embedding model",
                        &in_embed.name,
                        embedding_endpoint_param(in_embed),
                        refused,
                    );
                    self.status.update_embedding(
                        &in_embed.name,
                        status::ComponentStatus::error_with_message(message.clone()),
                    );
                    tracing::warn!("{message}");
                    return Err(e);
                }
                self.status.update_embedding(
                    &in_embed.name,
                    status::ComponentStatus::error_with_message(e.to_string()),
                );
                tracing::warn!(
                    "Failed to load Embedding Model {}. {} Verify configuration and try again.\nFor details, visit https://spiceai.org/docs/components/embeddings",
                    in_embed.name,
                    e
                );
                Err(e)
            }
        }
    }

    async fn build_embedding(&self, in_embed: &Embeddings) -> Result<TaskEmbed> {
        let l = try_to_embedding(
            in_embed,
            Arc::clone(&self.secrets),
            self.token_provider_registry(),
            self.datafusion().embeddings_cache_provider(),
        )
        .await
        .boxed()
        .context(UnableToInitializeEmbeddingModelSnafu)?;
        l.health()
            .await
            .boxed()
            .context(UnableToInitializeEmbeddingModelSnafu)?;

        TaskEmbed::new(in_embed.name.as_str(), l)
            .await
            .boxed()
            .context(UnableToInitializeEmbeddingModelSnafu)
    }

    /// The route `route` of `in_embed`. It fails, and the load retries, while its first target
    /// is loaded.
    async fn build_embedding_route(
        &self,
        in_embed: &Embeddings,
        route: &ModelRoute,
    ) -> Result<TaskEmbed> {
        let embeddings = self
            .read_app()
            .await
            .map_or_default(|app| app.embeddings.clone());
        let entries: Vec<(&str, Option<&ModelRoute>)> = embeddings
            .iter()
            .map(|e| (e.name.as_str(), e.route.as_ref()))
            .collect();
        let problems = route_problems(
            RouteSection::Embeddings,
            &in_embed.name,
            &in_embed.from,
            route,
            &entries,
        );
        if !problems.is_empty() {
            return Err(crate::Error::InvalidEmbeddingRoute {
                problems: problems.join(" "),
            });
        }
        let router =
            workers::EmbeddingRouter::new(in_embed.name.clone(), route, Arc::clone(&self.embeds))
                .await
                .boxed()
                .context(UnableToInitializeEmbeddingModelSnafu)?;
        TaskEmbed::new(in_embed.name.as_str(), Arc::new(router))
            .await
            .boxed()
            .context(UnableToInitializeEmbeddingModelSnafu)
    }

    async fn remove_embedding(&self, in_embed: &Embeddings) {
        if self.embeds.write().await.remove(&in_embed.name).is_some() {
            tracing::info!("Embedding Model {} has been unloaded", in_embed.name);
            metrics::embeddings::COUNT.add(-1, &embedding_labels(in_embed));
        }
        // Each model's cached embeddings are scoped by its name, not by its configuration.
        if let Some(cache) = self.datafusion().embeddings_cache_provider() {
            cache.invalidate_all().await;
        }
    }

    /// Applies the `embeddings:` of `new_app`: loads the added models, reloads the changed ones
    /// and unloads the removed ones. The datasets and views that use them reload in
    /// [`Runtime::apply_dataset_diff`] and [`Runtime::apply_view_diff`].
    pub(crate) async fn apply_embedding_diff(
        self: &Arc<Self>,
        current_app: &Arc<App>,
        new_app: &App,
    ) {
        let changed = changed_embeddings(current_app, new_app);
        // A dataset or view that embeds with a changed model stops serving first, so a query that
        // the new model embeds does not search the vectors that the old model wrote in memory.
        self.unload_datasets_using_embeddings(current_app, &changed)
            .await;
        self.unload_views_using_embeddings(current_app, &changed)
            .await;
        // Routes last: a route loads once its first target loads.
        let (routes, models): (Vec<&Embeddings>, Vec<&Embeddings>) =
            new_app.embeddings.iter().partition(|e| e.route.is_some());
        for in_embed in models.into_iter().chain(routes) {
            if !changed.contains(&in_embed.name) {
                continue;
            }
            if let Some(current) = current_app
                .embeddings
                .iter()
                .find(|e| e.name == in_embed.name)
            {
                // First, so a load of the old configuration cannot register after it is removed.
                self.embedding_loads.stop(&in_embed.name).await;
                self.status
                    .update_embedding(&in_embed.name, status::ComponentStatus::Refreshing);
                self.remove_embedding(current).await;
            } else {
                self.status
                    .update_embedding(&in_embed.name, status::ComponentStatus::Initializing);
            }
            self.load_embedding(in_embed, Some(LOAD_WAIT_IN_APPLY))
                .await;
        }

        for in_embed in &current_app.embeddings {
            if !new_app.embeddings.iter().any(|e| e.name == in_embed.name) {
                self.embedding_loads.stop(&in_embed.name).await;
                self.status
                    .update_embedding(&in_embed.name, status::ComponentStatus::Disabled);
                self.remove_embedding(in_embed).await;
            }
        }
    }
}

/// Names of the embedding models that `new_app` adds, changes or removes, and of the routes
/// that list one of them, directly or through another route: a route checks its targets
/// against its first target's vectors, so it reloads with them.
pub(crate) fn changed_embeddings(current_app: &App, new_app: &App) -> HashSet<String> {
    let mut changed: HashSet<String> = current_app
        .embeddings
        .iter()
        .chain(&new_app.embeddings)
        .filter(|e| {
            current_app.embeddings.iter().find(|c| c.name == e.name)
                != new_app.embeddings.iter().find(|n| n.name == e.name)
        })
        .map(|e| e.name.clone())
        .collect();
    loop {
        let routes: Vec<String> = current_app
            .embeddings
            .iter()
            .chain(&new_app.embeddings)
            .filter(|e| !changed.contains(&e.name))
            .filter(|e| {
                e.route.as_ref().is_some_and(|route| {
                    route
                        .targets
                        .iter()
                        .any(|target| changed.contains(&target.model))
                })
            })
            .map(|e| e.name.clone())
            .collect();
        if routes.is_empty() {
            return changed;
        }
        changed.extend(routes);
    }
}

fn embedding_labels(in_embed: &Embeddings) -> [KeyValue; 2] {
    let source = if in_embed.route.is_some() {
        "route".to_string()
    } else {
        in_embed.get_prefix().map_or_default(|x| x.to_string())
    };
    [
        KeyValue::new("embeddings", in_embed.name.clone()),
        KeyValue::new("source", source),
    ]
}

/// What sets the endpoint of `embedding` (see [`super::model::endpoint_param`]).
fn embedding_endpoint_param(embedding: &Embeddings) -> &'static str {
    match embedding.get_prefix() {
        Some(EmbeddingPrefix::SpiceAi) => "`spiceai_endpoint`",
        Some(EmbeddingPrefix::Databricks) => "`databricks_endpoint`",
        Some(EmbeddingPrefix::Google) => "the service account key's `token_uri`",
        _ => "`endpoint`",
    }
}

/// Returns `true` when an embedding model load failure is a mistake in the Spicepod, which no
/// retry can clear. A Spicepod change loads the model again.
fn is_permanent_embedding_failure(err: &crate::Error) -> bool {
    // Only a new endpoint clears a refused redirect, and only a Spicepod change a bad route.
    if http_egress::refused_redirect(err).is_some()
        || matches!(err, crate::Error::InvalidEmbeddingRoute { .. })
    {
        return true;
    }
    let crate::Error::UnableToInitializeEmbeddingModel { source } = err else {
        return false;
    };
    match source.downcast_ref::<EmbedError>() {
        Some(EmbedError::FailedToInstantiateEmbeddingModel { source }) => {
            source.is::<runtime_parameters_typed::ParamsError>()
                || source
                    .downcast_ref::<EmbedError>()
                    .is_some_and(EmbedError::is_configuration_error)
                // Workload identity params fail as model errors.
                || source
                    .downcast_ref::<llms::chat::Error>()
                    .is_some_and(llms::chat::Error::is_configuration_error)
        }
        Some(err) => err.is_configuration_error(),
        None => false,
    }
}

#[cfg(test)]
#[cfg(feature = "models")]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use app::AppBuilder;
    use axum::{
        Json, Router,
        extract::State,
        http::StatusCode,
        response::{IntoResponse, Response},
        routing::post,
    };
    use llms::embeddings::EmbeddingInput;
    use serde_json::{Value, json};

    use super::*;

    /// An embedding and rerank provider that refuses every request, as an account without
    /// credits does, until `accepting` is set. While `held` is set, it holds each embeddings
    /// request it accepts; while `held_rows` is set, each one that embeds [`HELD_ROW`].
    #[derive(Default)]
    pub(crate) struct Provider {
        pub(crate) accepting: AtomicBool,
        pub(crate) held: AtomicBool,
        pub(crate) held_rows: AtomicBool,
        /// Whether its vectors have 3072 dimensions, as another model's do, and not 1536.
        pub(crate) wide: AtomicBool,
        pub(crate) requests: AtomicUsize,
    }

    const HELD_ROW: &str = "a row the provider holds";

    impl Provider {
        pub(crate) fn accepting() -> Arc<Self> {
            let provider = Arc::new(Self::default());
            provider.accepting.store(true, Ordering::SeqCst);
            provider
        }

        fn refusal(&self) -> Option<Response> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            if self.accepting.load(Ordering::SeqCst) {
                return None;
            }
            let refusal = json!({"error": {"message": "You exceeded your current quota.", "type": "insufficient_quota", "param": null, "code": "insufficient_quota"}});
            Some((StatusCode::FORBIDDEN, Json(refusal)).into_response())
        }
    }

    async fn embeddings(
        State(provider): State<Arc<Provider>>,
        Json(body): Json<Value>,
    ) -> Response {
        if let Some(refusal) = provider.refusal() {
            return refusal;
        }
        let row = body["input"].to_string().contains(HELD_ROW);
        while provider.held.load(Ordering::SeqCst)
            || (row && provider.held_rows.load(Ordering::SeqCst))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let inputs = body["input"].as_array().map_or(1, Vec::len);
        let dimensions = if provider.wide.load(Ordering::SeqCst) {
            3072
        } else {
            1536
        };
        let data: Vec<Value> = (0..inputs)
            .map(|index| json!({"object": "embedding", "index": index, "embedding": vec![0.5_f32; dimensions]}))
            .collect();
        Json(json!({"object": "list", "data": data, "model": "text-embedding-3-small", "usage": {"prompt_tokens": 1, "total_tokens": 1}}))
            .into_response()
    }

    async fn rerank(State(provider): State<Arc<Provider>>) -> Response {
        if let Some(refusal) = provider.refusal() {
            return refusal;
        }
        Json(json!({"results": [{"index": 0, "relevance_score": 1.0}]})).into_response()
    }

    /// Starts `provider` and returns its base URL.
    pub(crate) async fn serve(provider: &Arc<Provider>) -> String {
        let routes = Router::new()
            .route("/v1/embeddings", post(embeddings))
            .route("/rerank", post(rerank))
            .with_state(Arc::clone(provider));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the mock provider");
        let address = listener.local_addr().expect("mock provider address");
        tokio::spawn(async move { axum::serve(listener, routes).await });
        format!("http://{address}")
    }

    pub(crate) fn embedding(name: &str, url: &str) -> Embeddings {
        serde_json::from_value(json!({
            "name": name,
            "from": "openai:text-embedding-3-small",
            "params": {"endpoint": format!("{url}/v1"), "openai_api_key": "test-key"},
        }))
        .expect("a valid embedding model")
    }

    pub(crate) async fn wait_until(what: &str, mut done: impl AsyncFnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !done().await {
            assert!(Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    async fn an_embedding_model_its_provider_refused_loads_once_the_provider_accepts_it() {
        let provider = Arc::new(Provider::default());
        let app = AppBuilder::new("embedding_retry")
            .with_embedding(embedding("flaky", &serve(&provider).await))
            .build();
        let rt = Arc::new(Runtime::builder().with_app(app).build().await);

        rt.load_embeddings().await;
        let status = rt.status.get_embedding_status("flaky");
        assert!(
            matches!(&status, Some(status::ComponentStatus::Error(Some(message))) if message.contains("You exceeded your current quota.")),
            "the refused load must report the provider's reason, got {status:?}"
        );
        assert!(!rt.status.is_ready());

        provider.accepting.store(true, Ordering::SeqCst);
        wait_until(
            "the embedding model never loaded after the provider accepted it",
            async || rt.embeds().read().await.contains_key("flaky"),
        )
        .await;
        assert!(matches!(
            rt.status.get_embedding_status("flaky"),
            Some(status::ComponentStatus::Ready)
        ));
        assert!(rt.status.is_ready());
    }

    fn embedding_route(name: &str, targets: &[&str]) -> Embeddings {
        let targets: Vec<Value> = targets.iter().map(|t| json!({"model": t})).collect();
        serde_json::from_value(json!({"name": name, "route": {"targets": targets}}))
            .expect("a valid embeddings route")
    }

    /// Two models that name the same provider model at different endpoints each embed with
    /// their own endpoint, even for input the other answered first.
    #[tokio::test]
    async fn models_that_name_one_provider_model_keep_their_own_cached_embeddings() {
        let first = Provider::accepting();
        let second = Provider::accepting();
        let app = AppBuilder::new("embedding_cache_scope")
            .with_embedding(embedding("first", &serve(&first).await))
            .with_embedding(embedding("second", &serve(&second).await))
            .build();
        let rt = Arc::new(Runtime::builder().with_app(app).build().await);
        rt.load_embeddings().await;
        let model = async |name: &str| {
            rt.embeds()
                .read()
                .await
                .get(name)
                .cloned()
                .expect("the model is loaded")
        };
        let hello = || EmbeddingInput::String("hello".to_string());

        let before = first.requests.load(Ordering::SeqCst);
        model("first")
            .await
            .embed(hello())
            .await
            .expect("first embeds");
        model("first")
            .await
            .embed(hello())
            .await
            .expect("first embeds again");
        assert_eq!(
            first.requests.load(Ordering::SeqCst),
            before + 1,
            "the second request must come from the cache"
        );

        let before = second.requests.load(Ordering::SeqCst);
        model("second")
            .await
            .embed(hello())
            .await
            .expect("second embeds");
        assert_eq!(
            second.requests.load(Ordering::SeqCst),
            before + 1,
            "second must ask its own endpoint, not read what first cached"
        );
    }

    /// A route listed before its target loads after it, and embeds with it.
    #[tokio::test]
    async fn an_embeddings_route_loads_after_its_targets_and_embeds_with_them() {
        let provider = Provider::accepting();
        let app = AppBuilder::new("embedding_route")
            .with_embedding(embedding_route("embed", &["hosted"]))
            .with_embedding(embedding("hosted", &serve(&provider).await))
            .build();
        let rt = Arc::new(Runtime::builder().with_app(app).build().await);

        rt.load_embeddings().await;
        assert!(matches!(
            rt.status.get_embedding_status("embed"),
            Some(status::ComponentStatus::Ready)
        ));
        let route = rt
            .embeds()
            .read()
            .await
            .get("embed")
            .cloned()
            .expect("the route is loaded");
        assert_eq!(route.size(), 1536);
        let before = provider.requests.load(Ordering::SeqCst);
        let vectors = route
            .embed(EmbeddingInput::String("hello".to_string()))
            .await
            .expect("hosted embeds");
        assert_eq!(vectors[0].len(), 1536);
        assert!(provider.requests.load(Ordering::SeqCst) > before);
    }

    /// A route waits for a target that does not load yet, and loads once it does.
    #[tokio::test]
    async fn an_embeddings_route_loads_once_its_first_target_loads() {
        let provider = Arc::new(Provider::default());
        let app = AppBuilder::new("embedding_route_waits")
            .with_embedding(embedding("hosted", &serve(&provider).await))
            .with_embedding(embedding_route("embed", &["hosted"]))
            .build();
        let rt = Arc::new(Runtime::builder().with_app(app).build().await);

        rt.load_embeddings().await;
        let status = rt.status.get_embedding_status("embed");
        assert!(
            matches!(&status, Some(status::ComponentStatus::Error(Some(message))) if message.contains("Route 'embed' loads once its first target, 'hosted', loads")),
            "{status:?}"
        );

        provider.accepting.store(true, Ordering::SeqCst);
        wait_until(
            "the route never loaded after its first target loaded",
            async || rt.embeds().read().await.contains_key("embed"),
        )
        .await;
    }

    #[tokio::test]
    async fn an_embeddings_route_with_a_problem_is_not_retried() {
        let rt = Runtime::builder()
            .with_app(
                AppBuilder::new("embedding_route_problem")
                    .with_embedding(embedding_route("embed", &["missing"]))
                    .build(),
            )
            .build()
            .await;
        let err = rt
            .try_load_embedding(&embedding_route("embed", &["missing"]))
            .await
            .expect_err("no such target");
        assert!(is_permanent_embedding_failure(&err), "{err}");
        assert_eq!(
            err.to_string(),
            "Route 'embed' lists 'missing', which is not an embedding model in this Spicepod. Set the target to the name of a model under embeddings."
        );
    }

    /// A mistake in the Spicepod ends the load; a refusal from the provider does not.
    #[tokio::test]
    async fn a_configuration_error_ends_the_load_and_a_provider_refusal_does_not() {
        let url = serve(&Arc::new(Provider::default())).await;
        let rt = Runtime::builder().build().await;
        let mut invalid = embedding("invalid", &url);
        invalid.params.insert(
            "openai_usage_tier".to_string(),
            Value::String("no_such_tier".to_string()),
        );

        let err = rt
            .try_load_embedding(&invalid)
            .await
            .expect_err("an invalid param fails the load");
        assert!(is_permanent_embedding_failure(&err), "{err}");
        let mut key_and_federation = embedding("key_and_federation", &url);
        key_and_federation.params.insert(
            "openai_identity_provider_id".to_string(),
            Value::String("pool".to_string()),
        );
        let err = rt
            .try_load_embedding(&key_and_federation)
            .await
            .expect_err("a key beside federation params fails the load");
        assert!(is_permanent_embedding_failure(&err), "{err}");
        let err = rt
            .try_load_embedding(&embedding("refused", &url))
            .await
            .expect_err("the provider refuses the load");
        assert!(!is_permanent_embedding_failure(&err), "{err}");
    }

    /// A Spicepod change applies to embedding models as it does to models: a changed model
    /// serves its new configuration, a removed one stops serving, also while its load is
    /// retrying, and an added one loads.
    #[tokio::test]
    async fn a_spicepod_change_reloads_adds_and_removes_embedding_models() {
        let old = Provider::accepting();
        let new = Provider::accepting();
        let refusing = Arc::new(Provider::default());
        let (old_url, new_url) = (serve(&old).await, serve(&new).await);
        // Its own provider model id, so the embeddings cache cannot answer its health check.
        let mut removed = embedding("removed", &serve(&refusing).await);
        removed.from = "openai:text-embedding-ada-002".to_string();
        let before = Arc::new(
            AppBuilder::new("embedding_reload")
                .with_embedding(embedding("changed", &old_url))
                .with_embedding(removed)
                .build(),
        );
        let after = Arc::new(
            AppBuilder::new("embedding_reload")
                .with_embedding(embedding("changed", &new_url))
                .with_embedding(embedding("added", &old_url))
                .build(),
        );
        let rt = Arc::new(
            Runtime::builder()
                .with_app(before.as_ref().clone())
                .build()
                .await,
        );
        rt.load_embeddings().await;
        assert!(!rt.embeds().read().await.contains_key("removed"));
        let probe = || EmbeddingInput::String("probe".to_string());
        rt.embeds()
            .read()
            .await
            .get("changed")
            .cloned()
            .expect("the model serves")
            .embed(probe())
            .await
            .expect("the model embeds");

        assert!(Arc::clone(&rt).apply_app(after).await);
        let refused = refusing.requests.load(Ordering::SeqCst);
        refusing.accepting.store(true, Ordering::SeqCst);

        let changed = rt
            .embeds()
            .read()
            .await
            .get("changed")
            .cloned()
            .expect("the changed model serves");
        let (old_requests, new_requests) = (
            old.requests.load(Ordering::SeqCst),
            new.requests.load(Ordering::SeqCst),
        );
        changed
            .embed(probe())
            .await
            .expect("the changed model embeds");
        assert_eq!(
            (
                old.requests.load(Ordering::SeqCst),
                new.requests.load(Ordering::SeqCst)
            ),
            (old_requests, new_requests + 1),
            "the changed model must call its new endpoint, not the old one or its cached results"
        );

        assert!(rt.embeds().read().await.contains_key("added"));
        assert!(rt.status.is_ready());

        // Past the next retries the removed model's load would make.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(
            refusing.requests.load(Ordering::SeqCst),
            refused,
            "the removed model's load must stop retrying"
        );
        assert!(!rt.embeds().read().await.contains_key("removed"));
        assert!(matches!(
            rt.status.get_embedding_status("removed"),
            Some(status::ComponentStatus::Disabled)
        ));
    }

    /// A route checks its targets against its first target's vectors, so a change to a target
    /// is a change to each route that lists it: the route reloads after the target, and so do
    /// the datasets and views that embed with the route. Here the target changes to a model
    /// with wider vectors, which the route's old vectors would refuse.
    #[tokio::test]
    async fn a_change_to_a_target_of_a_route_reloads_the_route() {
        let wide = Provider::accepting();
        wide.wide.store(true, Ordering::SeqCst);
        let (old_url, new_url) = (serve(&Provider::accepting()).await, serve(&wide).await);
        let app = |url: &str, from: &str| {
            let mut local = embedding("local", url);
            local.from = from.to_string();
            Arc::new(
                AppBuilder::new("route_reload")
                    .with_embedding(embedding_route("embed", &["local"]))
                    .with_embedding(local)
                    .with_embedding(embedding("spare", &old_url))
                    .build(),
            )
        };
        let (before, after) = (
            app(&old_url, "openai:text-embedding-3-small"),
            app(&new_url, "openai:text-embedding-3-large"),
        );
        assert_eq!(
            changed_embeddings(&before, &after),
            HashSet::from(["local".to_string(), "embed".to_string()])
        );

        let rt = Arc::new(
            Runtime::builder()
                .with_app(before.as_ref().clone())
                .build()
                .await,
        );
        rt.load_embeddings().await;
        let route = |rt: &Arc<Runtime>| {
            let rt = Arc::clone(rt);
            async move { rt.embeds().read().await.get("embed").cloned() }
        };
        let old_route = route(&rt).await.expect("the route serves");
        assert!(Arc::clone(&rt).apply_app(after).await);
        let new_route = route(&rt).await.expect("the route serves after the change");
        assert!(
            !Arc::ptr_eq(&old_route, &new_route),
            "the route must reload after its target changes"
        );
        new_route
            .embed(EmbeddingInput::String("probe".to_string()))
            .await
            .expect("the reloaded route embeds");
    }

    /// A dataset or view holds vectors from the embedding model it loaded with, so a Spicepod
    /// change to that model unloads them before the new model loads: a query that the new model
    /// embeds never searches vectors from the old one.
    #[tokio::test]
    async fn a_change_to_an_embedding_model_unloads_its_datasets_and_views_before_it_loads() {
        let new = Provider::accepting();
        new.held.store(true, Ordering::SeqCst);
        let (old_url, new_url) = (serve(&Provider::accepting()).await, serve(&new).await);
        let embedded = json!([{"name": "body", "embeddings": [{"from": "e"}]}]);
        let app = |url: &str| {
            Arc::new(
                AppBuilder::new("embedding_dependents")
                    .with_embedding(embedding("e", url))
                    .with_dataset(
                        serde_json::from_value(
                            json!({"from": "file:docs.csv", "name": "docs", "columns": embedded.clone()}),
                        )
                        .expect("a valid dataset"),
                    )
                    .with_dataset(
                        serde_json::from_value(json!({"from": "file:plain.csv", "name": "plain"}))
                            .expect("a valid dataset"),
                    )
                    .with_view(
                        serde_json::from_value(
                            json!({"name": "vdocs", "sql": "SELECT * FROM plain", "columns": embedded.clone()}),
                        )
                        .expect("a valid view"),
                    )
                    .build(),
            )
        };
        let rt = Arc::new(
            Runtime::builder()
                .with_app(app(&old_url).as_ref().clone())
                .build()
                .await,
        );
        rt.load_embeddings().await;
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "body",
            arrow_schema::DataType::Utf8,
            true,
        )]));
        for name in ["docs", "plain", "vdocs"] {
            let table =
                datafusion::datasource::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                    .expect("an empty table");
            rt.df
                .ctx
                .register_table(name, Arc::new(table))
                .expect("the table registers");
        }
        let registered = |name: &str| {
            rt.df
                .table_exists(&datafusion::common::TableReference::bare(name))
        };

        let apply = tokio::spawn(Arc::clone(&rt).apply_app(app(&new_url)));
        wait_until(
            "the changed model never reached its new provider",
            async || new.requests.load(Ordering::SeqCst) > 0,
        )
        .await;
        assert!(
            !registered("docs"),
            "a dataset that embeds with the changed model serves while the new model loads"
        );
        assert!(
            !registered("vdocs"),
            "a view that embeds with the changed model serves while the new model loads"
        );
        assert!(registered("plain"));

        new.held.store(false, Ordering::SeqCst);
        assert!(apply.await.expect("the apply finishes"));
    }

    /// A dataset that a change to its embedding model unloaded has no table to keep serving, so
    /// it registers again at once: the change does not wait while its rows are embedded.
    #[tokio::test]
    async fn a_change_to_an_embedding_model_does_not_wait_for_its_datasets_to_embed() {
        let new = Provider::accepting();
        new.held_rows.store(true, Ordering::SeqCst);
        let (old_url, new_url) = (serve(&Provider::accepting()).await, serve(&new).await);
        let dir = tempfile::tempdir().expect("a data directory");
        let csv = dir.path().join("docs.csv");
        std::fs::write(&csv, format!("body\n{HELD_ROW}\n")).expect("the data is written");
        let app = |url: &str| {
            Arc::new(
                AppBuilder::new("embedding_dependent_load")
                    .with_embedding(embedding("e", url))
                    .with_dataset(
                        serde_json::from_value(json!({
                            "from": format!("file:{}", csv.display()),
                            "name": "docs",
                            "columns": [{"name": "body", "embeddings": [{"from": "e"}]}],
                            "acceleration": {"enabled": true, "engine": "cayenne", "mode": "memory"},
                        }))
                        .expect("a valid dataset"),
                    )
                    .build(),
            )
        };
        let rt = Arc::new(
            Runtime::builder()
                .with_app(AppBuilder::new("embedding_dependent_load").build())
                .build()
                .await,
        );
        let docs = datafusion::common::TableReference::bare("docs");
        let ready = || {
            matches!(
                rt.status.get_dataset_status(&docs),
                Some(status::ComponentStatus::Ready)
            )
        };
        assert!(Arc::clone(&rt).apply_app(app(&old_url)).await);
        wait_until("the dataset never loaded", async || ready()).await;

        let applied = tokio::time::timeout(
            Duration::from_secs(20),
            Arc::clone(&rt).apply_app(app(&new_url)),
        )
        .await;
        assert!(
            matches!(applied, Ok(true)),
            "the change waited while the dataset embedded its rows again"
        );
        assert!(!ready());

        new.held_rows.store(false, Ordering::SeqCst);
        wait_until("the dataset never loaded again", async || ready()).await;
    }
}
