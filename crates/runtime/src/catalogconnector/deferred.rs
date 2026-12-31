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

use datafusion::catalog::{CatalogProvider, SchemaProvider};
use std::{fmt::Debug, sync::Arc};

use crate::{
    Runtime,
    component::{access::AccessMode, catalog::Catalog},
};

use super::{CatalogConnector, user_scoped::UserScopedCatalogProvider};

#[derive(Clone)]
pub struct DeferredCatalogProvider {
    rt: Arc<Runtime>,
    connector: Arc<dyn CatalogConnector>,
    catalog: Catalog,
    /// The views the catalog's user tokens loaded, or `None` when no user token loads it.
    user_views: Option<Arc<UserScopedCatalogProvider>>,
}

impl Debug for DeferredCatalogProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeferredCatalogProvider")
            .field("catalog", &self.catalog)
            .field("connector", &"<connector>")
            .finish_non_exhaustive()
    }
}

impl DeferredCatalogProvider {
    pub fn new(rt: Arc<Runtime>, connector: Arc<dyn CatalogConnector>, catalog: Catalog) -> Self {
        let user_views = connector
            .user_token_client_id()
            .map(|client_id| Arc::new(UserScopedCatalogProvider::new(client_id.to_string())));
        Self {
            rt,
            connector,
            catalog,
            user_views,
        }
    }

    #[must_use]
    pub fn access(&self) -> &AccessMode {
        &self.catalog.access
    }

    #[must_use]
    pub fn user_token_client_id(&self) -> Option<&str> {
        self.connector.user_token_client_id()
    }

    /// The catalog registered for queries once a user token loaded a view of it. Each
    /// request sees only the view of its own token.
    #[must_use]
    pub fn user_views(&self) -> Option<&Arc<UserScopedCatalogProvider>> {
        self.user_views.as_ref()
    }

    #[must_use]
    pub fn source(&self) -> Arc<dyn CatalogConnector> {
        Arc::clone(&self.connector)
    }

    /// Lists the catalog with the user token of the request this runs in.
    pub async fn get_catalog_provider(&self) -> super::Result<Arc<dyn CatalogProvider>> {
        let provider = match Arc::clone(&self.connector)
            .refreshable_catalog_provider(Arc::clone(&self.rt), &self.catalog)
            .await
        {
            Ok(provider) => provider,
            Err(err) => return Err(super::redact_catalog_error(self.connector.as_ref(), err)),
        };
        Ok(provider)
    }
}

impl CatalogProvider for DeferredCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn schema(&self, _: &str) -> Option<Arc<dyn SchemaProvider>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use data_components::RefreshableCatalogProvider;
    use datafusion::catalog::{MemoryCatalogProvider, MemorySchemaProvider};
    use runtime_request_context::{AsyncMarker, Protocol, RequestContext};
    use secrecy::{ExposeSecret, SecretString};
    use tokio::sync::{Notify, Semaphore};

    use super::*;
    use crate::catalogconnector::user_scoped::with_request_user_views;
    use crate::component::catalog::CatalogBuilder;
    use crate::dataconnector::ConnectorComponent;
    use crate::datafusion::{DataFusion, Error};
    use crate::request::DatabricksAuthExtension;

    const CLIENT_ID: &str = "client";

    /// A catalog source whose loads fail a set number of times first, as on an expired token.
    /// A load lists one schema, named after the user token it loaded with, so each view
    /// shows which token loaded it.
    struct TestCatalog {
        client_id: Option<String>,
        failures: AtomicUsize,
        misconfigured: bool,
        /// When set, a load waits for a permit after it starts.
        gate: Option<Semaphore>,
        started: Notify,
        loads: AtomicUsize,
    }

    impl Default for TestCatalog {
        fn default() -> Self {
            Self {
                client_id: Some(CLIENT_ID.to_string()),
                failures: AtomicUsize::new(0),
                misconfigured: false,
                gate: None,
                started: Notify::new(),
                loads: AtomicUsize::new(0),
            }
        }
    }

    #[derive(Debug)]
    struct LoadedCatalog(MemoryCatalogProvider);

    impl CatalogProvider for LoadedCatalog {
        fn schema_names(&self) -> Vec<String> {
            self.0.schema_names()
        }

        fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
            self.0.schema(name)
        }
    }

    #[async_trait]
    impl RefreshableCatalogProvider for LoadedCatalog {
        async fn refresh(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
    }

    #[async_trait]
    impl CatalogConnector for TestCatalog {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn writes_unsupported(&self, _catalog: &Catalog) -> Option<String> {
            None
        }

        fn user_token_client_id(&self) -> Option<&str> {
            self.client_id.as_deref()
        }

        async fn refreshable_catalog_provider(
            self: Arc<Self>,
            _runtime: Arc<Runtime>,
            catalog: &Catalog,
        ) -> super::super::Result<Arc<dyn RefreshableCatalogProvider>> {
            // Read as the Databricks connector reads its user token: from the request.
            let token = RequestContext::current(AsyncMarker::new().await)
                .extension::<DatabricksAuthExtension>()
                .zip(self.client_id.as_deref())
                .and_then(|(auth, client_id)| auth.get_token(client_id))
                .map(|token| token.expose_secret().to_string())
                .expect("a load runs with the request's user token");
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            if let Some(gate) = &self.gate {
                gate.acquire().await.expect("the gate stays open").forget();
            }
            if self.misconfigured {
                return Err(super::super::Error::InvalidConfigurationNoSource {
                    connector: "test".to_string(),
                    connector_component: ConnectorComponent::from(catalog),
                    message: "an invalid parameter".to_string(),
                });
            }
            if self
                .failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(super::super::Error::FailedToGetAppFromRuntime {});
            }
            let listed = MemoryCatalogProvider::new();
            listed
                .register_schema(&token, Arc::new(MemorySchemaProvider::new()))
                .expect("registers the token's schema");
            Ok(Arc::new(LoadedCatalog(listed)))
        }
    }

    async fn defer(rt: &Arc<Runtime>, source: &Arc<TestCatalog>) -> Arc<DataFusion> {
        let mut catalog =
            CatalogBuilder::try_new("databricks:main".to_string(), "u2m").expect("valid catalog");
        catalog.access = AccessMode::ReadWrite;
        let catalog = catalog
            .with_app(Arc::new(app::AppBuilder::new("deferred").build()))
            .with_runtime(Arc::clone(rt))
            .build()
            .expect("catalog builds");
        let df = rt.datafusion();
        df.register_catalog(
            "u2m",
            &AccessMode::Read,
            Arc::new(DeferredCatalogProvider::new(
                Arc::clone(rt),
                Arc::clone(source) as Arc<dyn CatalogConnector>,
                catalog,
            )),
        )
        .await
        .expect("registers the deferred catalog");
        df
    }

    /// The context of a request that carries `token` for `client_id`.
    fn request_with(df: &Arc<DataFusion>, client_id: &str, token: &str) -> Arc<RequestContext> {
        let context = Arc::new(RequestContext::builder(Protocol::Http).build());
        context.insert_extension(DatabricksAuthExtension::new(
            Some(Arc::clone(df)),
            Arc::new(HashMap::from([(
                client_id.to_string(),
                SecretString::from(token.to_string()),
            )])),
        ));
        context
    }

    fn request(df: &Arc<DataFusion>, token: &str) -> Arc<RequestContext> {
        request_with(df, CLIENT_ID, token)
    }

    /// Loads the catalog in a request that carries `token`.
    async fn load_as(df: &Arc<DataFusion>, token: &str) -> crate::datafusion::Result<()> {
        request(df, token)
            .scope(df.load_deferred_catalog("u2m"))
            .await
    }

    /// The schemas a request that carries `token`, or no token, sees in the catalog.
    async fn schemas_seen_by(df: &Arc<DataFusion>, token: Option<&str>) -> Vec<String> {
        let catalog = df.ctx.catalog("u2m").expect("the catalog is registered");
        let mut schemas = match token {
            Some(token) => {
                request(df, token)
                    .scope(async move { catalog.schema_names() })
                    .await
            }
            None => catalog.schema_names(),
        };
        schemas.sort_unstable();
        schemas
    }

    #[tokio::test]
    async fn each_token_sees_only_the_view_it_loaded() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog::default());
        let df = defer(&rt, &source).await;

        load_as(&df, "token-a").await.expect("loads A's view");
        assert_eq!(schemas_seen_by(&df, Some("token-a")).await, ["token-a"]);
        assert_eq!(schemas_seen_by(&df, Some("token-b")).await, [] as [&str; 0]);
        assert_eq!(schemas_seen_by(&df, None).await, [] as [&str; 0]);

        load_as(&df, "token-b").await.expect("loads B's view");
        assert_eq!(schemas_seen_by(&df, Some("token-b")).await, ["token-b"]);
        assert_eq!(schemas_seen_by(&df, Some("token-a")).await, ["token-a"]);
        assert_eq!(schemas_seen_by(&df, None).await, [] as [&str; 0]);

        load_as(&df, "token-a")
            .await
            .expect("a loaded view is not loaded again");
        assert_eq!(source.loads.load(Ordering::SeqCst), 2);
    }

    /// `information_schema` lists catalogs when its plan runs, which can be on a task that does
    /// not carry the request's context: a request's session state resolves the view when it is
    /// built.
    #[tokio::test]
    async fn a_request_session_state_sees_its_view_outside_the_request() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog::default());
        let df = defer(&rt, &source).await;
        load_as(&df, "token-a").await.expect("loads A's view");
        load_as(&df, "token-b").await.expect("loads B's view");

        let state_of = |token: &str| with_request_user_views(df.ctx.state(), &request(&df, token));
        let schemas_in = |state: &datafusion::execution::SessionState| {
            state
                .catalog_list()
                .catalog("u2m")
                .expect("the catalog is listed")
                .schema_names()
        };
        assert_eq!(schemas_in(&state_of("token-a")), ["token-a"]);
        assert_eq!(schemas_in(&state_of("token-b")), ["token-b"]);
        assert_eq!(schemas_in(&state_of("token-c")), [] as [&str; 0]);
        assert_eq!(schemas_in(&df.ctx.state()), [] as [&str; 0]);
    }

    #[tokio::test]
    async fn a_token_whose_load_failed_loads_on_its_next_request() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog {
            failures: AtomicUsize::new(1),
            ..TestCatalog::default()
        });
        let df = defer(&rt, &source).await;

        let err = load_as(&df, "token-a")
            .await
            .expect_err("the first load fails");
        assert!(
            matches!(err, Error::UnableToLoadDeferredCatalog { .. }),
            "{err}"
        );
        assert!(df.ctx.catalog("u2m").is_none());

        load_as(&df, "token-a")
            .await
            .expect("a later request loads the view");
        assert!(df.ctx.catalog("u2m").is_some());
        assert!(df.is_catalog_writable("u2m"));
        assert_eq!(schemas_seen_by(&df, Some("token-a")).await, ["token-a"]);

        load_as(&df, "token-a")
            .await
            .expect("a loaded view is not loaded again");
        assert_eq!(source.loads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_request_without_a_user_token_loads_nothing() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog::default());
        let df = defer(&rt, &source).await;

        df.load_deferred_catalog("u2m")
            .await
            .expect("nothing to load outside a request");
        Arc::new(RequestContext::builder(Protocol::Http).build())
            .scope(df.load_deferred_catalog("u2m"))
            .await
            .expect("nothing to load without a token");
        assert_eq!(source.loads.load(Ordering::SeqCst), 0);
        assert!(df.ctx.catalog("u2m").is_none());
    }

    #[tokio::test]
    async fn requests_load_a_catalog_by_the_client_id_it_resolved() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog {
            client_id: Some("resolved-client".to_string()),
            ..TestCatalog::default()
        });
        let df = defer(&rt, &source).await;
        let load_components = |client_id: &str| {
            let context = request_with(&df, client_id, "token");
            let auth = context
                .extension::<DatabricksAuthExtension>()
                .expect("the request carries user tokens");
            context.scope(async move { auth.load_u2m_components().await })
        };

        load_components("other-client").await;
        assert!(df.ctx.catalog("u2m").is_none());

        load_components("resolved-client").await;
        assert!(df.ctx.catalog("u2m").is_some());
    }

    #[tokio::test]
    async fn a_catalog_registered_at_startup_replaces_a_deferred_one() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog::default());
        let df = defer(&rt, &source).await;

        df.register_catalog(
            "u2m",
            &AccessMode::Read,
            Arc::new(MemoryCatalogProvider::new()),
        )
        .await
        .expect("registers the catalog");
        load_as(&df, "token-a").await.expect("nothing is deferred");
        assert_eq!(source.loads.load(Ordering::SeqCst), 0);
        assert!(df.ctx.catalog("u2m").is_some());
    }

    #[tokio::test]
    async fn a_misconfigured_catalog_is_not_loaded_again() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog {
            misconfigured: true,
            ..TestCatalog::default()
        });
        let df = defer(&rt, &source).await;

        let err = load_as(&df, "token-a").await.expect_err("the load fails");
        assert!(matches!(err, Error::InvalidDeferredCatalog { .. }), "{err}");
        load_as(&df, "token-b")
            .await
            .expect("no later request loads it");
        assert_eq!(source.loads.load(Ordering::SeqCst), 1);
        assert!(df.ctx.catalog("u2m").is_none());
        assert!(matches!(
            rt.status.get_catalog_statuses().get("u2m"),
            Some(crate::status::ComponentStatus::Error(_))
        ));
    }

    #[tokio::test]
    async fn a_request_that_waited_through_a_failed_load_of_its_token_loads_again() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog {
            failures: AtomicUsize::new(1),
            gate: Some(Semaphore::new(0)),
            ..TestCatalog::default()
        });
        let df = defer(&rt, &source).await;

        let first = tokio::spawn({
            let df = Arc::clone(&df);
            async move { load_as(&df, "token-a").await }
        });
        let second = tokio::spawn({
            let df = Arc::clone(&df);
            async move { load_as(&df, "token-a").await }
        });
        source.started.notified().await;
        // Lets the second request reach the catalog while the first load waits at the gate.
        tokio::time::sleep(Duration::from_millis(50)).await;
        source.gate.as_ref().expect("gated").add_permits(2);

        first
            .await
            .expect("joins")
            .expect_err("the first load fails");
        second
            .await
            .expect("joins")
            .expect("the second request loads the view");
        assert_eq!(source.loads.load(Ordering::SeqCst), 2);
        assert_eq!(schemas_seen_by(&df, Some("token-a")).await, ["token-a"]);
    }

    #[tokio::test]
    async fn concurrent_requests_with_one_token_load_its_view_once() {
        let rt = Arc::new(Runtime::builder().build().await);
        let source = Arc::new(TestCatalog {
            gate: Some(Semaphore::new(0)),
            ..TestCatalog::default()
        });
        let df = defer(&rt, &source).await;

        let first = tokio::spawn({
            let df = Arc::clone(&df);
            async move { load_as(&df, "token-a").await }
        });
        let second = tokio::spawn({
            let df = Arc::clone(&df);
            async move { load_as(&df, "token-a").await }
        });
        source.started.notified().await;
        // Lets the second request reach the catalog while the first load waits at the gate.
        tokio::time::sleep(Duration::from_millis(50)).await;
        source.gate.as_ref().expect("gated").add_permits(2);

        first.await.expect("joins").expect("loads");
        second.await.expect("joins").expect("loads");
        assert_eq!(source.loads.load(Ordering::SeqCst), 1);
        assert_eq!(schemas_seen_by(&df, Some("token-a")).await, ["token-a"]);
    }

    #[tokio::test]
    async fn a_load_whose_catalog_a_reload_replaced_keeps_nothing() {
        let rt = Arc::new(Runtime::builder().build().await);
        let replaced = Arc::new(TestCatalog {
            gate: Some(Semaphore::new(0)),
            ..TestCatalog::default()
        });
        let df = defer(&rt, &replaced).await;

        let load = tokio::spawn({
            let df = Arc::clone(&df);
            async move { load_as(&df, "token-a").await }
        });
        replaced.started.notified().await;
        let current = Arc::new(TestCatalog::default());
        defer(&rt, &current).await;
        replaced.gate.as_ref().expect("gated").add_permits(1);
        load.await.expect("joins").expect("ends");
        assert!(df.ctx.catalog("u2m").is_none());

        load_as(&df, "token-a")
            .await
            .expect("a later request loads the current catalog");
        assert_eq!(schemas_seen_by(&df, Some("token-a")).await, ["token-a"]);
        assert_eq!(current.loads.load(Ordering::SeqCst), 1);
    }
}
