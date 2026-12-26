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

use crate::{
    datafusion::{
        DataFusion, job_executor_context_extension::JobExecutorContextExtension,
        request_context_extension::DataFusionContextExtension,
    },
    flight::server_timing::ServerTimingTrailers,
    jobs::JobExecutor,
    model::ModelContextExtension,
    secrets,
};
use app::App;
use runtime_request_context::{Protocol, RequestContext};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::RwLock;

use crate::datafusion::app_context_extension::AppContextExtension;
use crate::datafusion::secrets_context_extension::SecretsContextExtension;
use runtime_auth::AuthRequestContext;
use tower::{Layer, Service};

/// Extracts the request context from the HTTP headers and adds it to the task-local context.
#[derive(Clone)]
pub struct RequestContextLayer {
    app: Arc<RwLock<Option<Arc<App>>>>,
    df: Arc<DataFusion>,
    secrets: Arc<RwLock<secrets::Secrets>>,
    job_executor: Option<JobExecutorHandle>,
}

/// Shared slot the scheduler fills with its [`JobExecutor`] once cluster
/// startup finishes. The slot is read on every request, never copied at
/// server build, because the Flight server starts before the slot is filled.
pub type JobExecutorHandle = Arc<RwLock<Option<Arc<JobExecutor>>>>;

impl RequestContextLayer {
    #[must_use]
    pub fn new(
        app: Arc<RwLock<Option<Arc<App>>>>,
        df: Arc<DataFusion>,
        secrets: Arc<RwLock<secrets::Secrets>>,
    ) -> Self {
        Self {
            app,
            df,
            secrets,
            job_executor: None,
        }
    }

    /// Sets the shared job executor slot for async query operations (cluster
    /// scheduler only; pass `None` outside cluster mode).
    ///
    /// The slot is resolved per request so an executor installed after the
    /// Flight server started is visible to every later request, as it is to
    /// the HTTP `/v1/queries` handlers.
    #[must_use]
    pub fn with_job_executor(mut self, executor: Option<JobExecutorHandle>) -> Self {
        self.job_executor = executor;
        self
    }
}

impl<S> Layer<S> for RequestContextLayer {
    type Service = RequestContextMiddleware<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RequestContextMiddleware {
            inner,
            app: Arc::clone(&self.app),
            df: Arc::clone(&self.df),
            secrets: Arc::clone(&self.secrets),
            job_executor: self.job_executor.as_ref().map(Arc::clone),
        }
    }
}

#[derive(Clone)]
pub struct RequestContextMiddleware<S> {
    inner: S,
    app: Arc<RwLock<Option<Arc<App>>>>,
    df: Arc<DataFusion>,
    secrets: Arc<RwLock<secrets::Secrets>>,
    job_executor: Option<JobExecutorHandle>,
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for RequestContextMiddleware<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    ResBody: http_body::Body + Send + 'static,
    ReqBody: Send + 'static,
{
    type Response =
        http::Response<ServerTimingTrailers<util::cancel_guard_body::CancelGuardBody<ResBody>>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<ReqBody>) -> Self::Future {
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);

        let app_lock = Arc::clone(&self.app);
        let df = Arc::clone(&self.df);
        let secrets = Arc::clone(&self.secrets);
        let job_executor = self.job_executor.as_ref().map(Arc::clone);

        Box::pin(async move {
            // Read the app the runtime is currently serving, so a spicepod
            // reload is visible to the next request. The guard is released
            // before any `.await` in the request path.
            let app = app_lock.read().await.as_ref().map(Arc::clone);

            let mut builder = RequestContext::builder(Protocol::Flight)
                .with_app_opt(app.clone())
                .with_extension(DataFusionContextExtension::new(df))
                .with_extension(ModelContextExtension::new())
                .with_extension(AppContextExtension::new(app))
                .with_extension(SecretsContextExtension::new(secrets));

            // Add the job executor extension if the scheduler has installed one
            // (cluster mode). Read per request: the slot is empty when the Flight
            // server starts and is filled later by scheduler startup. The guard is
            // released before any further `.await`.
            let executor = match job_executor {
                Some(slot) => slot.read().await.as_ref().map(Arc::clone),
                None => None,
            };
            if let Some(executor) = executor {
                builder = builder.with_extension(JobExecutorContextExtension::new(executor));
            }

            let request_context = Arc::new(builder.from_headers(req.headers()).build());

            req.extensions_mut()
                .insert::<Arc<dyn AuthRequestContext + Send + Sync>>(
                    Arc::clone(&request_context) as Arc<dyn AuthRequestContext + Send + Sync>
                );
            // Read by `FlightSessionLayer`, which runs after authentication.
            req.extensions_mut().insert(Arc::clone(&request_context));

            Arc::clone(&request_context)
                .scope(async move {
                    request_context.load_extensions().await;
                    // Drop guard cancels the request's cancellation token if the
                    // response body is dropped mid-flight (e.g. client disconnects
                    // during a long-running Flight DoGet stream). The guard is
                    // attached to the response body via `CancelGuardBody`, which
                    // disarms it once the body signals end-of-stream so normal
                    // completion does not cancel the token.
                    let cancel_guard = request_context.cancellation_token().clone().drop_guard();
                    let response = inner.call(req).await?;
                    let (mut parts, body) = response.into_parts();
                    // gRPC metadata *is* HTTP/2 headers, so this is the same write the
                    // HTTP server makes, and it lands below tonic — which has already
                    // turned a handler's `Status` into a response — so failures carry
                    // the id too.
                    runtime_request_context::attach_trace_id(&mut parts.headers, &request_context);
                    // A call authentication refused is answered trailers-only, with
                    // `grpc-status` in the headers; it names no instance.
                    if parts
                        .headers
                        .get("grpc-status")
                        .map(http::HeaderValue::as_bytes)
                        != Some(b"16".as_slice())
                    {
                        runtime_request_context::attach_instance_id(&mut parts.headers);
                    }
                    let body = util::cancel_guard_body::CancelGuardBody::new(body, cancel_guard);
                    // The trailers frame comes after the stream ends, so this is
                    // where a query `DoGet` can report its server time.
                    let body = ServerTimingTrailers::new(body, Arc::clone(&request_context));
                    Ok(http::Response::from_parts(parts, body))
                })
                .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        dataaccelerator::AcceleratorEngineRegistry, datafusion::builder::DataFusionBuilder,
        status::RuntimeStatus,
    };
    use axum::body::Body;
    use runtime_request_context::{AsyncMarker, CacheControl, CacheKeyType};
    use spicepod::component::caching::{
        CacheKeyType as ConfiguredCacheKeyType, SQLResultsCacheConfig,
    };
    use spicepod::component::runtime::{Flight, FlightBatchSize, Query, UserAgentCollection};
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::runtime::Handle;

    /// The app-derived settings a request resolves, covering each channel the
    /// app reaches the request context through: `cache_control` and
    /// `query_timeout` are baked by `RequestContextBuilder::build`,
    /// `user_agent_collected` by `RequestContextBuilder::from_headers`, and
    /// `flight_batch_size` is read back off [`AppContextExtension`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Observed {
        query_timeout: Option<Duration>,
        cache_control: CacheControl,
        user_agent_collected: bool,
        flight_batch_size: Option<FlightBatchSize>,
    }

    /// Terminal service that records what the surrounding request context
    /// resolves, so the assertions run against the context the middleware
    /// actually installed rather than against the app itself.
    #[derive(Clone)]
    struct ObserveContext {
        observed: Arc<Mutex<Vec<Observed>>>,
    }

    impl Service<http::Request<Body>> for ObserveContext {
        type Response = http::Response<Body>;
        type Error = std::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: http::Request<Body>) -> Self::Future {
            let observed = Arc::clone(&self.observed);
            Box::pin(async move {
                let context = RequestContext::current(AsyncMarker::new().await);
                let flight_batch_size = context
                    .extension::<AppContextExtension>()
                    .and_then(|app_ext| app_ext.app())
                    .and_then(|app| app.runtime.flight.as_ref().map(|flight| flight.batch_size));
                let user_agent_collected = context
                    .to_dimensions()
                    .iter()
                    .any(|dimension| dimension.key.as_str() == "client");

                observed
                    .lock()
                    .expect("observations mutex is not poisoned")
                    .push(Observed {
                        query_timeout: context.query_timeout(),
                        cache_control: context.cache_control(),
                        user_agent_collected,
                        flight_batch_size,
                    });

                Ok(http::Response::new(Body::empty()))
            })
        }
    }

    fn app_with(
        timeout: &str,
        cache_key_type: ConfiguredCacheKeyType,
        user_agent_collection: UserAgentCollection,
        max_batch_size: usize,
    ) -> Arc<App> {
        let mut app = app::AppBuilder::new("test").build();
        app.runtime.query = Some(Query {
            timeout: Some(timeout.to_string()),
            ..Default::default()
        });
        app.runtime.caching.sql_results = Some(SQLResultsCacheConfig {
            cache_key_type,
            ..SQLResultsCacheConfig::default()
        });
        app.runtime.telemetry.user_agent_collection = user_agent_collection;
        app.runtime.flight = Some(Flight {
            batch_size: FlightBatchSize::Adaptive {
                max: max_batch_size,
            },
            ..Flight::default()
        });
        Arc::new(app)
    }

    async fn observe(service: &mut RequestContextMiddleware<ObserveContext>) {
        observe_with(service, &[]).await;
    }

    async fn observe_with(
        service: &mut RequestContextMiddleware<ObserveContext>,
        headers: &[(&str, &str)],
    ) {
        let mut request = http::Request::builder()
            .uri("/arrow.flight.protocol.FlightService/DoGet")
            .header(http::header::USER_AGENT, "spice-test/1.0");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(Body::empty()).expect("request builds");

        service
            .call(request)
            .await
            .expect("the middleware forwards to the observing service");
    }

    /// A Flight request resolves its app-derived settings from the app the
    /// runtime is currently serving, so a spicepod reload is visible to the
    /// next request and both protocols report the same value.
    #[tokio::test]
    async fn flight_request_context_follows_app_reload() {
        let app = Arc::new(RwLock::new(Some(app_with(
            "30s",
            ConfiguredCacheKeyType::Plan,
            UserAgentCollection::Full,
            1024,
        ))));
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut service = RequestContextLayer::new(
            Arc::clone(&app),
            df,
            Arc::new(RwLock::new(secrets::Secrets::new())),
        )
        .layer(ObserveContext {
            observed: Arc::clone(&observed),
        });

        observe(&mut service).await;

        *app.write().await = Some(app_with(
            "5s",
            ConfiguredCacheKeyType::Sql,
            UserAgentCollection::Disabled,
            4096,
        ));

        observe(&mut service).await;

        let http_context = RequestContext::builder(Protocol::Http)
            .with_app_opt(app.read().await.as_ref().map(Arc::clone))
            .build();

        let observed = observed
            .lock()
            .expect("observations mutex is not poisoned")
            .clone();

        assert_eq!(
            observed,
            vec![
                Observed {
                    query_timeout: Some(Duration::from_secs(30)),
                    cache_control: CacheControl::Cache(CacheKeyType::Default),
                    user_agent_collected: true,
                    flight_batch_size: Some(FlightBatchSize::Adaptive { max: 1024 }),
                },
                Observed {
                    query_timeout: Some(Duration::from_secs(5)),
                    cache_control: CacheControl::Cache(CacheKeyType::Raw),
                    user_agent_collected: false,
                    flight_batch_size: Some(FlightBatchSize::Adaptive { max: 4096 }),
                },
            ]
        );
        assert_eq!(observed[1].query_timeout, http_context.query_timeout());
        assert_eq!(observed[1].cache_control, http_context.cache_control());
    }

    /// A Flight client's `cache-control: no-cache` metadata revalidates under
    /// the cache key a plain request on the same app reads, so its fresh result
    /// replaces the entry later requests are served, as it does over HTTP.
    #[tokio::test]
    async fn flight_no_cache_revalidates_under_the_request_cache_key() {
        for (configured, key_type) in [
            (ConfiguredCacheKeyType::Plan, CacheKeyType::Default),
            (ConfiguredCacheKeyType::Sql, CacheKeyType::Raw),
        ] {
            let app = Arc::new(RwLock::new(Some(app_with(
                "30s",
                configured,
                UserAgentCollection::Full,
                1024,
            ))));
            let df = Arc::new(
                DataFusionBuilder::new(
                    RuntimeStatus::new(),
                    Arc::new(AcceleratorEngineRegistry::new()),
                    Handle::current(),
                )
                .build(),
            );
            let observed = Arc::new(Mutex::new(Vec::new()));
            let mut service = RequestContextLayer::new(
                Arc::clone(&app),
                df,
                Arc::new(RwLock::new(secrets::Secrets::new())),
            )
            .layer(ObserveContext {
                observed: Arc::clone(&observed),
            });

            observe(&mut service).await;
            observe_with(&mut service, &[("cache-control", "no-cache")]).await;
            observe_with(
                &mut service,
                &[("cache-control", "no-cache"), ("spice-cache-key", "k1")],
            )
            .await;

            let mut http_headers = http::HeaderMap::new();
            http_headers.insert(
                http::header::CACHE_CONTROL,
                http::HeaderValue::from_static("no-cache"),
            );
            let http_context = RequestContext::builder(Protocol::Http)
                .with_app_opt(app.read().await.as_ref().map(Arc::clone))
                .from_headers(&http_headers)
                .build();

            let observed: Vec<CacheControl> = observed
                .lock()
                .expect("observations mutex is not poisoned")
                .iter()
                .map(|o| o.cache_control)
                .collect();
            assert_eq!(
                observed,
                vec![
                    CacheControl::Cache(key_type),
                    CacheControl::Revalidate(key_type),
                    CacheControl::Revalidate(CacheKeyType::ClientSupplied),
                ],
                "{configured:?}"
            );
            assert_eq!(observed[1], http_context.cache_control(), "{configured:?}");
        }
    }

    /// The four status codes each async-action call observed.
    type ObservedCodes = Arc<Mutex<Vec<[tonic::Code; 4]>>>;

    /// Terminal service that invokes the four Flight async-query actions with a
    /// body no handler can parse, and records the status code each returns. An
    /// `Unavailable` code means the handler found no job executor in the
    /// request context; `InvalidArgument` means it resolved one and went on to
    /// reject the body.
    #[derive(Clone)]
    struct CallAsyncActions {
        codes: ObservedCodes,
    }

    impl Service<http::Request<Body>> for CallAsyncActions {
        type Response = http::Response<Body>;
        type Error = std::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: http::Request<Body>) -> Self::Future {
            let codes = Arc::clone(&self.codes);
            Box::pin(async move {
                use crate::flight::async_actions::{
                    handle_cancel_async_query, handle_get_async_query_result,
                    handle_get_async_query_status, handle_submit_async_query,
                };
                // Stands in for the listener's auth layer on a loopback listener
                // without `runtime.auth`, which serves the local operator.
                RequestContext::current(AsyncMarker::new().await)
                    .set_auth_principal(Arc::new(runtime_auth::anonymous::LocalPrincipal)
                        as runtime_auth::AuthPrincipalRef)
                    .expect("each request gets a fresh context with no principal");
                let body = b"not json";
                let observed = [
                    handle_submit_async_query(body)
                        .await
                        .expect_err("body is invalid")
                        .code(),
                    handle_get_async_query_status(body)
                        .await
                        .expect_err("body is invalid")
                        .code(),
                    handle_get_async_query_result(body)
                        .await
                        .expect_err("body is invalid")
                        .code(),
                    handle_cancel_async_query(body)
                        .await
                        .expect_err("body is invalid")
                        .code(),
                ];
                codes
                    .lock()
                    .expect("codes mutex is not poisoned")
                    .push(observed);
                Ok(http::Response::new(Body::empty()))
            })
        }
    }

    fn async_actions_service(
        job_executor: Option<JobExecutorHandle>,
    ) -> (RequestContextMiddleware<CallAsyncActions>, ObservedCodes) {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );
        let codes = Arc::new(Mutex::new(Vec::new()));
        let service = RequestContextLayer::new(
            Arc::new(RwLock::new(None)),
            df,
            Arc::new(RwLock::new(secrets::Secrets::new())),
        )
        .with_job_executor(job_executor)
        .layer(CallAsyncActions {
            codes: Arc::clone(&codes),
        });
        (service, codes)
    }

    async fn call_async_actions(service: &mut RequestContextMiddleware<CallAsyncActions>) {
        let request = http::Request::builder()
            .uri("/arrow.flight.protocol.FlightService/DoAction")
            .body(Body::empty())
            .expect("request builds");
        service
            .call(request)
            .await
            .expect("the middleware forwards to the async action caller");
    }

    fn test_job_executor() -> Arc<JobExecutor> {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let df = DataFusionBuilder::new(
            RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::new()),
            Handle::current(),
        )
        .build();
        Arc::new(JobExecutor::new(
            Arc::new(crate::jobs::JobStore::new(store, "", "test-node")),
            Arc::new(df),
        ))
    }

    /// The Flight server starts before the scheduler installs its job executor.
    /// Requests that arrive once the scheduler is up must see the executor, as
    /// HTTP `/v1/queries` does, rather than the empty slot the server started with.
    #[tokio::test]
    async fn flight_async_actions_see_job_executor_installed_after_server_start() {
        let slot: JobExecutorHandle = Arc::new(RwLock::new(None));
        let (mut service, codes) = async_actions_service(Some(Arc::clone(&slot)));

        // Before the scheduler finishes starting: no executor yet.
        call_async_actions(&mut service).await;

        // Scheduler startup installs the executor into the shared slot.
        *slot.write().await = Some(test_job_executor());

        call_async_actions(&mut service).await;
        call_async_actions(&mut service).await;

        let codes = codes.lock().expect("codes mutex is not poisoned").clone();
        assert_eq!(
            codes,
            vec![
                [tonic::Code::Unavailable; 4],
                [tonic::Code::InvalidArgument; 4],
                [tonic::Code::InvalidArgument; 4],
            ]
        );
    }

    /// A runtime that is not a cluster scheduler has no job executor slot, so
    /// every async action still reports that async queries are unavailable.
    #[tokio::test]
    async fn flight_async_actions_are_unavailable_without_a_job_executor() {
        let (mut service, codes) = async_actions_service(None);

        call_async_actions(&mut service).await;
        call_async_actions(&mut service).await;

        let codes = codes.lock().expect("codes mutex is not poisoned").clone();
        assert_eq!(codes, vec![[tonic::Code::Unavailable; 4]; 2]);
    }
}
