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

//! The `DataConnector` contract itself: what a connector can do, the factory
//! that builds one, and the link-time registration that makes it discoverable.

use std::any::Any;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::{Schema, SchemaRef};
use async_trait::async_trait;
use data_components::cdc::{AccelerationContents, ChangesStream};
use datafusion::datasource::TableProvider;
use linkme::distributed_slice;
use runtime_component::ComponentInitialization;
use runtime_component::dataset::DatasetSpec;
use runtime_component::dataset::acceleration::RefreshMode;
use runtime_metrics::component::MetricsProvider;
use runtime_parameters::ParameterSpec;

pub use http_egress::OnOriginChange;

use crate::accelerated::{AcceleratorSetup, RegisteredAcceleratedTable};
use crate::federated::FederatedTableProvider;
use crate::parameters::{ConnectorContext, ConnectorParams};
use crate::write_back::WriteBackDeliverer;
use crate::{AnyErrorResult, DataConnectorResult};

pub type NewDataConnectorResult = AnyErrorResult<Arc<dyn DataConnector>>;

/// Request timeout of the client [`default_spice_client`] builds. Connectors
/// that use that client derive rate-control defaults from it, the same way the
/// HTTPS connector derives them from its `client_timeout` parameter.
pub const DEFAULT_SPICE_CLIENT_TIMEOUT: Duration = Duration::from_secs(30);

/// Redirects the client [`default_spice_client`] builds follows before a request fails.
const DEFAULT_SPICE_CLIENT_MAX_REDIRECTS: usize = 10;

/// Why the client [`default_spice_client`] builds refuses a redirect.
const OFF_HOST_REDIRECT_REFUSED: &str = "a redirect off the request's host to a private, loopback, or link-local address is not followed";

/// Creates a default reqwest client with standard Spice settings. Its redirects follow the
/// `http-egress` policy: a redirect within the request's origin is followed. One that changes
/// the origin is refused when it downgrades HTTPS to HTTP or leads to a private, loopback, or
/// link-local address (an IP literal, a well-known internal name, or a host that resolves to
/// one), and every one is refused when `on_origin_change` is [`OnOriginChange::Refuse`]. The
/// request's own host keeps the class of its first DNS answer.
///
/// With [`OnOriginChange::Follow`], `reqwest` follows the redirects and drops only
/// `Authorization`, `Cookie` and `Proxy-Authorization` when one changes the origin. A request
/// that carries a credential in a custom header or its body must refuse an origin change, or be
/// sent through [`http_egress::send`].
///
/// # Errors
///
/// Returns an error if the client cannot be built.
pub fn default_spice_client(
    content_type: &'static str,
    on_origin_change: OnOriginChange,
) -> reqwest::Result<reqwest::Client> {
    use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue};

    let mut headers = HeaderMap::new();
    headers.append(CONTENT_TYPE, HeaderValue::from_static(content_type));

    let egress = http_egress::Egress::new(
        Some(
            http_egress::DestinationGuard::new(
                http_egress::is_internal_ip,
                http_egress::redirect_target_is_internal,
                OFF_HOST_REDIRECT_REFUSED,
            )
            .redirects_only(),
        ),
        DEFAULT_SPICE_CLIENT_MAX_REDIRECTS,
    );
    reqwest::Client::builder()
        .user_agent(util::spiceai_user_agent())
        .connect_timeout(Duration::from_secs(10))
        .timeout(DEFAULT_SPICE_CLIENT_TIMEOUT)
        .default_headers(headers)
        .redirect(http_egress::redirect_policy(
            egress.clone(),
            on_origin_change,
        ))
        .dns_resolver(Arc::new(http_egress::Resolver::new(egress)))
        .build()
}

#[derive(Clone, Copy)]
pub struct DataConnectorRegistration {
    pub name: &'static str,
    pub constructor: fn() -> Arc<dyn DataConnectorFactory>,
}

impl DataConnectorRegistration {
    pub const fn new(
        name: &'static str,
        constructor: fn() -> Arc<dyn DataConnectorFactory>,
    ) -> Self {
        Self { name, constructor }
    }
}

/// Distributed slice that automatically collects all data connector registrations at link time
/// via the `linkme` crate. Entries are added using the [`register_data_connector!`] macro.
#[distributed_slice]
pub static DATA_CONNECTOR_REGISTRATIONS: [DataConnectorRegistration] = [..];

/// Registers a data connector factory by name.
///
/// This macro creates a constructor function for the specified connector factory type and
/// registers it in the global distributed slice of data connectors. This allows
/// the runtime to discover and instantiate connectors without updating a central registry.
///
/// # Example (simple form)
///
/// ```text
/// register_data_connector!("file", FileFactory);
/// ```
///
/// # Example (explicit form)
///
/// ```text
/// register_data_connector!(
///     register_file_connector,
///     FILE_CONNECTOR_REGISTRATION,
///     "file",
///     FileFactory
/// );
/// ```
///
/// Using this macro automatically adds the connector to the distributed slice,
/// making it available for discovery by the runtime.
///
/// # Linking (connectors in their own crate)
///
/// The registration this generates is a `#[linkme::distributed_slice]` static, and a static
/// is included only when its crate is actually linked — merely being a Cargo dependency is
/// **not** enough, because the linker drops the unreferenced static. So a connector defined in
/// its own crate (e.g. a `connector-*` crate) must be **force-linked** in every binary/tool that
/// should see it, via `use <crate> as _;`: currently `bin/spiced` (so `register_all()` registers
/// it) and `tools/spicepodschema` (so it appears in the generated schema). Miss that line and the
/// connector silently vanishes from both. Connectors defined inside `runtime` itself need nothing
/// extra, since `runtime` is always linked.
///
/// `linkme` must be in scope where this macro is invoked — `$crate` does not
/// resolve inside an attribute-macro path, so the expansion has to name it
/// unqualified. Bring it in with `use data_connector_api::linkme;` rather than
/// taking a separate dependency, so the version can never drift from the one
/// that declared the slice.
#[macro_export]
macro_rules! register_data_connector {
    ($fn_name:ident, $static_name:ident, $name:expr, $factory:path) => {
        fn $fn_name() -> ::std::sync::Arc<dyn $crate::DataConnectorFactory> {
            <$factory>::new_arc()
        }

        #[linkme::distributed_slice($crate::DATA_CONNECTOR_REGISTRATIONS)]
        pub static $static_name: $crate::DataConnectorRegistration =
            $crate::DataConnectorRegistration::new($name, $fn_name);
    };

    ($name:expr, $factory:ident) => {
        ::paste::paste! {
            $crate::register_data_connector!(
                [<__register_data_connector_fn_ $factory:snake>],
                [<__REGISTER_DATA_CONNECTOR_ $factory:upper>],
                $name,
                $factory
            );
        }
    };
}

pub trait DataConnectorFactory: Send + Sync {
    fn as_any(&self) -> &dyn Any;

    /// Builds the connector.
    ///
    /// `context` is borrowed for the duration of the call, so a connector may
    /// resolve a capability from it but must not keep the context itself — see
    /// [`ConnectorContext`].
    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>>;

    fn supports_unsupported_type_action(&self) -> bool {
        false
    }

    /// Whether an acceleration checkpointed with `schema` at type-mapping revision
    /// `revision` ([`TYPE_MAPPING_REVISION`](arrow_tools::type_mapping::TYPE_MAPPING_REVISION);
    /// 0 for one recorded before any) can hold a column this connector has since begun to
    /// read as another Arrow type ([`DataConnector::retyped_columns`]). Such a dataset waits
    /// for its source when it starts, rather than serve its acceleration first, so that the
    /// change is recognized as Spice's own before any refresh reads the column. False for a
    /// connector that never retyped a column.
    ///
    /// Never true at a revision when false at an older one: the runtime asks at revision 0
    /// before it reads the revision a checkpoint records.
    fn may_hold_retyped_columns(&self, schema: &Schema, revision: u32) -> bool {
        let _ = (schema, revision);
        false
    }

    /// The prefix to use for parameters and secrets for this `DataConnector`.
    ///
    /// This prefix is applied to any `ParameterType::Connector` parameters.
    ///
    /// ## Example
    ///
    /// If the prefix is `pg` then the following parameters are accepted:
    ///
    /// - `pg_host` -> `host`
    /// - `pg_port` -> `port`
    ///
    /// The prefix will be stripped from the parameter name before being passed to the data connector.
    fn prefix(&self) -> &'static str;

    /// Returns a list of parameters that the data connector requires to be able to connect to the data source.
    ///
    /// Any parameter provided by a user that isn't in this list will be filtered out and a warning logged.
    fn parameters(&self) -> &'static [ParameterSpec];

    /// Returns a list of keywords that are reserved by the data connector.
    /// Used to ensure that any table name isn't a reserved keyword.
    fn reserved_keywords(&self) -> &'static [&'static str] {
        &[]
    }

    /// Returns a static schema for the given dataset if this connector
    /// **intrinsically** knows the schema from configuration alone
    /// — i.e. without contacting the source and without relying on a
    /// user-declared `columns:` block. (User-declared columns are
    /// handled separately by the runtime's deferral dispatch as a
    /// fallback when this method returns `None`.)
    ///
    /// Called during dataset registration **before** the connector itself
    /// is built (no `create` call is required first). Implementations may
    /// consult `params` (e.g. a configured file format) and `dataset`
    /// (e.g. declared content type, JSON column decomposition) but must
    /// not perform any I/O.
    ///
    /// When `Some(schema)` is returned, the runtime is allowed to register
    /// the dataset using that schema and defer building the connector and
    /// calling [`DataConnector::read_provider`] until the dataset is
    /// actually referenced. The connector is still expected to return a
    /// `TableProvider` whose schema matches on the first `read_provider`
    /// call; mismatches surface at first scan as a hard error rather than
    /// being silently retried (the static schema is configuration, not
    /// source state).
    ///
    /// Default: `None`. Most connectors do not have an intrinsic
    /// configuration-only schema and instead rely on either source
    /// inference or the user-declared `columns:` fallback.
    fn static_schema(
        &self,
        _params: &ConnectorParams,
        _dataset: &DatasetSpec,
    ) -> Option<SchemaRef> {
        None
    }

    /// The settings that say which source a dataset reads, besides its `from`:
    /// the server, database or other object, each named as the Spicepod names it
    /// (`pg_host`) with its value as the connector resolves it from `params`,
    /// including one held in a connection string. Credentials, TLS, timeouts and
    /// tuning are not part of it, so rotating a password or tuning a batch size
    /// reads the same source.
    ///
    /// An accelerator that keeps an acceleration as a copy in a shared state
    /// location serves an instance only a copy of the same source.
    ///
    /// `Ok(None)`, the default, when the connector does not say which of its
    /// settings identify the source: every setting the Spicepod sets then counts.
    /// That never takes one source for another, and treats a changed credential
    /// or tuning setting as another source.
    ///
    /// # Errors
    ///
    /// A setting the connector cannot resolve, as building the connector reports it.
    fn source_identity(
        &self,
        _params: &runtime_parameters::Parameters,
    ) -> Result<Option<Vec<(String, String)>>, String> {
        Ok(None)
    }
}

/// [`DataConnectorFactory::source_identity`] for a connector whose source is
/// identified by the settings `names` (spec names, without the prefix): each one
/// set, with its value. An unset one is left out, so setting it is a change.
#[must_use]
pub fn source_identity_of(
    params: &runtime_parameters::Parameters,
    names: &[&str],
) -> Vec<(String, String)> {
    names
        .iter()
        .filter_map(|name| {
            params
                .get(name)
                .expose()
                .ok()
                .map(|value| (params.user_param(name).to_string(), value.to_string()))
        })
        .collect()
}

/// The objects a dataset reads from an object store, as its connector resolves them from the
/// dataset's configuration.
#[derive(Clone, Debug)]
pub struct ObjectStoreScope {
    /// The dataset's object-store URL, with the store settings and credentials in its fragment,
    /// as the object-store registry builds a store from it.
    pub store_url: url::Url,
    /// The suffix the dataset lists objects by (for example `.parquet`, `.csv.gz`), or a
    /// `*`-prefixed suffix (`*`, `*.parquet`) for a dataset that lists every object and selects
    /// by content.
    pub listing_suffix: String,
}

/// A `DataConnector` knows how to retrieve and optionally write or stream data.
#[async_trait]
pub trait DataConnector: Debug + Send + Sync + 'static {
    fn as_any(&self) -> &dyn Any;

    /// Resolves the default refresh mode for the data connector.
    ///
    /// Most data connectors should keep this as `RefreshMode::Full`.
    fn resolve_refresh_mode(&self, refresh_mode: Option<RefreshMode>) -> RefreshMode {
        refresh_mode.unwrap_or(RefreshMode::Full)
    }

    async fn read_provider(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>>;

    async fn read_write_provider(
        &self,
        _context: &dyn ConnectorContext,
        _dataset: &DatasetSpec,
    ) -> Option<DataConnectorResult<Arc<dyn TableProvider>>> {
        None
    }

    fn supports_changes_stream(&self) -> bool {
        false
    }

    /// Whether a cluster executor can keep an acceleration refreshed by this
    /// connector's change stream to the partitions it serves.
    ///
    /// That takes a change stream that applies by primary key and resumes after
    /// a replacement of the acceleration by a full read of the federated table,
    /// which must read the source's current rows; and one that rebuilds from
    /// the source an acceleration reported as [`AccelerationContents::Unknown`].
    /// Without it, every executor applies every change.
    fn supports_partitioned_changes(&self) -> bool {
        false
    }

    /// The CDC stream for `dataset`, if this connector produces one.
    ///
    /// `async` so that anything the stream needs from `context` — a checkpoint
    /// store, a session — is resolved **here**, before the stream is built. The
    /// generator then holds only the resolved capability. That is what keeps a
    /// long-lived stream from pinning the runtime: a checkpoint store holds a
    /// connection pool and no runtime, so a stream holding one cannot close the
    /// loop.
    ///
    /// `acceleration` reports what the accelerator already holds, so a source
    /// that must otherwise assume the worst about contents it cannot place — see
    /// [`AccelerationContents`] — can tell an acceleration that is starting from
    /// nothing apart from one that may be carrying rows the source has since
    /// deleted. Sources that place their position by other means may ignore it.
    ///
    /// Wrappers must forward this argument unchanged. Substituting
    /// [`AccelerationContents::Unknown`] is safe but costs the inner connector
    /// the distinction, which for `PostgreSQL` means re-reading the whole table
    /// on a first load.
    async fn changes_stream(
        &self,
        _context: &dyn ConnectorContext,
        _federated_table: Arc<dyn FederatedTableProvider>,
        _dataset: &DatasetSpec,
        _acceleration: AccelerationContents,
    ) -> Option<ChangesStream> {
        None
    }

    fn supports_append_stream(&self) -> bool {
        false
    }

    fn append_stream(
        &self,
        _federated_table: Arc<dyn FederatedTableProvider>,
    ) -> Option<ChangesStream> {
        None
    }

    /// Whether this connector can accept durable federated write-back delivery
    /// without risking the silent loss of a committed write.
    ///
    /// Delivery reconciles a committed accelerator row to the source. Emulating
    /// an upsert as a standalone `DELETE` followed by a separate `INSERT` is
    /// **not** safe for a CDC-fed accelerator: the two are distinct source
    /// commits, so the source echoes the `DELETE` back over CDC and erases the
    /// committed row from the accelerator. If the follow-up `INSERT` then fails,
    /// the next delivery pass sees the key as absent, treats the delete as
    /// complete, and clears the marker — the write is gone from both sides with
    /// no error raised.
    ///
    /// Returning `true` therefore asserts that delivery is atomic from the
    /// source's point of view: either a single transaction covering both legs,
    /// or a native conditional upsert (`INSERT … ON CONFLICT DO UPDATE`) that
    /// removes the delete leg entirely for present keys.
    ///
    /// Defaults to `false` — the conservative answer. A connector that has not
    /// been audited for this makes the dataset fail registration with an
    /// actionable error rather than silently risk losing writes.
    ///
    /// **Wrappers must forward this.** Inheriting the default would report a
    /// perfectly safe inner connector as unsafe and reject a valid dataset.
    fn supports_durable_write_back_delivery(&self) -> bool {
        false
    }

    /// A connector-owned durable write-back deliverer for `dataset`, or `None`
    /// to keep the worker's `TableProvider`-driven delivery.
    ///
    /// A connector returns `Some` when it must own the transaction each delivery
    /// runs in — `PostgreSQL` stamps every delivery transaction with its id so
    /// the CDC pump can drop the echo it will later stream back, which it cannot
    /// do from behind the `TableProvider`. See [`WriteBackDeliverer`].
    ///
    /// `None` means "this connector never delivers through a connector-owned
    /// transaction for this dataset" (the common case: every dataset that does
    /// not need echo suppression). `Some(Err(_))` means "this dataset needs one
    /// but it could not be set up" — the caller fails dataset setup rather than
    /// silently falling back to the `TableProvider` path, which for a durable
    /// write-back `PostgreSQL` dataset would commit writes without registering
    /// their xids and reopen the double-apply window this exists to close.
    ///
    /// Defaults to `None`: the worker drives delivery through the source's
    /// `TableProvider` exactly as before, so a connector that does not override
    /// this is unaffected.
    ///
    /// **Wrappers must forward this.** Inheriting the default would report a
    /// connector that owns its delivery as if it did not, silently dropping back
    /// to the `TableProvider` path and, for `PostgreSQL`, never capturing the
    /// transaction id the echo filter needs — the defaulted-no-op wrapper bug
    /// (#10460) applied to this capability.
    async fn write_back_deliverer(
        &self,
        _context: &dyn ConnectorContext,
        _dataset: &DatasetSpec,
    ) -> Option<DataConnectorResult<Arc<dyn WriteBackDeliverer>>> {
        None
    }

    async fn metadata_provider(
        &self,
        _dataset: &DatasetSpec,
    ) -> Option<DataConnectorResult<Arc<dyn TableProvider>>> {
        None
    }

    /// Pre-register any object stores this connector needs in order to execute
    /// scans for `dataset` against the supplied `runtime_env`.
    ///
    /// Called on cluster executor startup so that physical plans decoded from
    /// the scheduler can resolve their object stores via
    /// `runtime_env().object_store(url)` even when the per-scan
    /// `parquet_file_reader_factory` (or equivalent) is dropped during proto
    /// round-trip.
    ///
    /// The default implementation is a no-op. Connectors backed by per-table
    /// object stores (object-store-style connectors, Delta on S3/Azure/GCS,
    /// Iceberg, etc.) should override this to register the appropriate stores
    /// using the dataset's already secret-expanded params.
    async fn register_object_stores(
        &self,
        _dataset: &DatasetSpec,
        _runtime_env: &Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) -> DataConnectorResult<()> {
        Ok(())
    }

    /// The columns of `dataset` this build reads as a different Arrow type from the one
    /// earlier builds read them as, so an acceleration an earlier build stored can tell
    /// Spice's own change of a column's type from a change at the source
    /// ([`arrow_tools::type_mapping::own_retypings`]). Asked only when a stored
    /// acceleration's schema differs from the source's.
    ///
    /// Defaults to none, for a connector that has not changed how it reads any type.
    ///
    /// **Wrappers must forward this.** Inheriting the default would take Spice's own change
    /// of a wrapped dataset's column for a change at its source, so the dataset would stop
    /// loading under `on_schema_change: block` instead of adopting the new type.
    async fn retyped_columns(
        &self,
        _context: &dyn ConnectorContext,
        _dataset: &DatasetSpec,
    ) -> DataConnectorResult<Vec<arrow_tools::type_mapping::RetypedColumn>> {
        Ok(Vec::new())
    }

    /// The objects this connector reads for `dataset` from an object store: the store URL with
    /// its credentials, and the suffix it lists objects by. `None` for a connector that does not
    /// read files from an object store.
    ///
    /// URL tables lend a dataset's credentials only for the objects this scope admits, so a
    /// wrapper must forward it: the default `None` would make a wrapped dataset lend nothing,
    /// and the URL table fall back to an unsigned read.
    async fn object_store_scope(
        &self,
        _dataset: &DatasetSpec,
    ) -> DataConnectorResult<Option<ObjectStoreScope>> {
        Ok(None)
    }

    /// A hook called **before** the accelerated table is built, giving the
    /// connector a chance to wrap or replace the accelerator's provider.
    ///
    /// Any provider set here will be shared with the `Refresher` created when
    /// the table is built. Use this hook instead of
    /// [`on_accelerated_table_registration`](Self::on_accelerated_table_registration)
    /// when the wrapped provider must be visible to the refresh pipeline
    /// (e.g. to recreate indexes after a data refresh).
    async fn on_accelerator_setup(
        &self,
        _dataset: &DatasetSpec,
        _accelerator: &mut dyn AcceleratorSetup,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    /// A hook that is called when an accelerated table is registered to the
    /// `DataFusion` context for this data connector.
    ///
    /// Allows running any setup logic specific to the data connector when its
    /// accelerated table is registered, i.e. setting up a file watcher to refresh
    /// the table when the file is updated.
    async fn on_accelerated_table_registration(
        &self,
        _dataset: &DatasetSpec,
        _accelerated_table: &mut dyn RegisteredAcceleratedTable,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    /// Returns a `MetricsProvider` for the data connector.
    ///
    /// If the data connector does not support metrics, return `None`.
    fn metrics_provider(&self) -> Option<Arc<dyn MetricsProvider>> {
        None
    }

    /// Returns whether the data connector should be initialized on startup or on trigger.
    fn initialization(&self) -> ComponentInitialization {
        ComponentInitialization::default()
    }

    /// The OAuth client ID whose user tokens, sent with a request, initialize a data
    /// connector that initializes on trigger.
    fn user_token_client_id(&self) -> Option<&str> {
        None
    }

    /// Returns whether the data connector should be initialized on startup or on trigger,
    /// with dataset-specific logic.
    ///
    /// This method allows connectors to make initialization decisions based on the specific
    /// dataset configuration. The default implementation delegates to `initialization()`.
    fn initialization_for_dataset(&self, _dataset: &DatasetSpec) -> ComponentInitialization {
        self.initialization()
    }
}

pub trait MetricsProviderComponent: Debug + Send + Sync + 'static {
    fn metrics_provider(&self) -> Option<Arc<dyn MetricsProvider>>;
}

impl<T: DataConnector + Debug + 'static> MetricsProviderComponent for T {
    fn metrics_provider(&self) -> Option<Arc<dyn MetricsProvider>> {
        self.metrics_provider()
    }
}

#[cfg(test)]
mod tests {
    use super::{OnOriginChange, default_spice_client};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const OK_RESPONSE: &str = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";

    fn redirect_to(location: &str) -> String {
        format!(
            "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
    }

    /// Answers every request with `respond(path)` and counts the requests.
    async fn serve(respond: impl Fn(&str) -> String + Send + 'static) -> (u16, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the test server");
        let port = listener.local_addr().expect("test server address").port();
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                counter.fetch_add(1, Ordering::SeqCst);
                let request = String::from_utf8_lossy(&request);
                let path = request.split_whitespace().nth(1).unwrap_or_default();
                let _ = socket.write_all(respond(path).as_bytes()).await;
            }
        });
        (port, requests)
    }

    fn error_chain(error: &reqwest::Error) -> String {
        std::iter::successors(Some(error as &(dyn std::error::Error + 'static)), |e| {
            e.source()
        })
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
    }

    #[tokio::test]
    async fn a_redirect_off_the_host_to_a_loopback_address_is_refused() {
        let (target_port, target_requests) = serve(|_| OK_RESPONSE.to_string()).await;
        let target = format!("http://127.0.0.1:{target_port}/graphql");
        let (origin_port, origin_requests) = serve({
            let target = target.clone();
            move |_| redirect_to(&target)
        })
        .await;
        let client = default_spice_client("application/json", OnOriginChange::Follow)
            .expect("build the client");

        let error = client
            .post(format!("http://localhost:{origin_port}/graphql"))
            .send()
            .await
            .expect_err("the redirect is refused");

        let message = error_chain(&error);
        assert!(
            message.contains(&format!("Refused to connect to {target}: a redirect off the request's host to a private, loopback, or link-local address is not followed")),
            "unexpected error: {message}"
        );
        assert_eq!(origin_requests.load(Ordering::SeqCst), 1);
        assert_eq!(
            target_requests.load(Ordering::SeqCst),
            0,
            "the redirect target is never reached"
        );
    }

    /// `localhost.` resolves to a loopback address but, with its trailing dot, is not a
    /// well-known internal name, so only its resolved address shows that the redirect reaches
    /// an internal host.
    #[tokio::test]
    async fn a_redirect_off_the_host_to_a_name_that_resolves_to_loopback_is_refused() {
        let (target_port, target_requests) = serve(|_| OK_RESPONSE.to_string()).await;
        let (origin_port, _) =
            serve(move |_| redirect_to(&format!("http://localhost.:{target_port}/graphql"))).await;
        let client = default_spice_client("application/json", OnOriginChange::Follow)
            .expect("build the client");

        let error = client
            .post(format!("http://127.0.0.1:{origin_port}/graphql"))
            .send()
            .await
            .expect_err("the redirect is refused");

        let message = error_chain(&error);
        assert!(
            message.contains("Refused to connect to localhost.: a redirect off the request's host to a private, loopback, or link-local address is not followed"),
            "unexpected error: {message}"
        );
        assert_eq!(
            target_requests.load(Ordering::SeqCst),
            0,
            "the redirect target is never reached"
        );
    }

    /// A client that refuses an origin change follows a redirect within the request's origin,
    /// and refuses one to another origin before that origin's host is resolved or reached.
    #[tokio::test]
    async fn a_client_that_refuses_an_origin_change_follows_only_the_request_origin() {
        let (target_port, target_requests) = serve(|_| OK_RESPONSE.to_string()).await;
        let (origin_port, _) = serve(move |path| match path {
            "/graphql" => redirect_to("/graphql/"),
            "/graphql/" => OK_RESPONSE.to_string(),
            _ => redirect_to(&format!("http://localhost.:{target_port}/graphql")),
        })
        .await;
        let client = default_spice_client("application/json", OnOriginChange::Refuse)
            .expect("build the client");

        let response = client
            .post(format!("http://127.0.0.1:{origin_port}/graphql"))
            .send()
            .await
            .expect("the redirect within the origin is followed");
        assert_eq!(response.url().path(), "/graphql/");

        let error = client
            .post(format!("http://127.0.0.1:{origin_port}/away"))
            .send()
            .await
            .expect_err("the redirect off the origin is refused");
        let message = error_chain(&error);
        assert!(
            message.contains(&format!(
                "the server redirected to another origin, http://localhost.:{target_port}, and \
                 this request carries a credential that is sent only to \
                 http://127.0.0.1:{origin_port}"
            )),
            "unexpected error: {message}"
        );
        assert_eq!(
            target_requests.load(Ordering::SeqCst),
            0,
            "the redirect target is never reached"
        );
    }

    /// The operator chose the request's host, so a redirect within it is followed even when it
    /// is a loopback address.
    #[tokio::test]
    async fn a_redirect_within_the_host_is_followed() {
        let (port, requests) = serve(|path| {
            if path == "/graphql" {
                redirect_to("/graphql/")
            } else {
                OK_RESPONSE.to_string()
            }
        })
        .await;
        let client = default_spice_client("application/json", OnOriginChange::Follow)
            .expect("build the client");

        let response = client
            .post(format!("http://127.0.0.1:{port}/graphql"))
            .send()
            .await
            .expect("the redirect is followed");

        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert_eq!(response.url().path(), "/graphql/");
        assert_eq!(response.text().await.expect("the body is read"), "{}");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }
}
