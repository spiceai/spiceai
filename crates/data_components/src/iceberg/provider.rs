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

//! Implementation of the `DataFusion` Catalog/Schema providers for Iceberg.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crate::catalog_filter::TableSelector;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::Result as DFResult;
use futures::future::join_all;
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use iceberg_datafusion::IcebergTableProvider;
use tokio::sync::{Semaphore, SemaphorePermit};
use util::single_line;

use crate::RefreshableCatalogProvider;
use crate::iceberg::access::AccessRefusal;
use crate::iceberg::catalog::Error;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A hook that wraps each Iceberg table provider as it is loaded from the
/// catalog, given its `(schema_name, table_name)`. The runtime injects this so
/// catalog-sourced Iceberg scans can be serialized for distributed (Ballista)
/// execution — `data_components` cannot name the runtime's
/// `IcebergClusterTableProvider` directly, so the runtime supplies a closure
/// that applies it. When `None`, table providers are returned unwrapped (the
/// single-node behavior).
pub type CatalogTableWrapper =
    Arc<dyn Fn(&str, &str, Arc<dyn TableProvider>) -> Arc<dyn TableProvider> + Send + Sync>;

/// Provides an interface to manage and access multiple schemas
/// within an Iceberg [`Catalog`].
///
/// Acts as a centralized catalog provider that aggregates
/// multiple [`SchemaProvider`], each associated with distinct namespaces.
pub struct IcebergCatalogProvider {
    /// The underlying Iceberg catalog client.
    catalog: Arc<dyn Catalog>,
    /// Optional root namespace to scope namespace discovery.
    root_namespace: Option<NamespaceIdent>,
    /// How long each listing and table load of a load or refresh may take.
    request_limit: Option<Duration>,
    /// Which discovered tables the catalog registers.
    selector: TableSelector,
    /// Optional hook to wrap each loaded table provider (see
    /// [`CatalogTableWrapper`]). Reapplied on every refresh.
    table_wrapper: Option<CatalogTableWrapper>,
    /// A `RwLock`-protected `HashMap` where keys are namespace names
    /// and values are dynamic references to objects implementing the
    /// [`SchemaProvider`] trait.
    schemas: RwLock<HashMap<String, Arc<dyn SchemaProvider>>>,
}

impl std::fmt::Debug for IcebergCatalogProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergCatalogProvider")
            .field("root_namespace", &self.root_namespace)
            .field("has_table_wrapper", &self.table_wrapper.is_some())
            .finish_non_exhaustive()
    }
}

impl IcebergCatalogProvider {
    /// Asynchronously tries to construct a new [`IcebergCatalogProvider`]
    /// using the given client to fetch and initialize schema providers for
    /// each namespace in the Iceberg [`Catalog`].
    ///
    /// This method retrieves the list of namespace names
    /// attempts to create a schema provider for each namespace, and
    /// collects these providers into a `HashMap`.
    ///
    /// # Arguments
    /// * `client` - The Iceberg catalog client
    /// * `root_namespace` - Optional root namespace to start from
    /// * `selector` - Which discovered tables the catalog registers
    pub async fn try_new(
        client: Arc<dyn Catalog>,
        root_namespace: Option<NamespaceIdent>,
        selector: &TableSelector,
        table_wrapper: Option<CatalogTableWrapper>,
    ) -> Result<Self> {
        Self::try_new_with_request_limit(client, root_namespace, selector, table_wrapper, None)
            .await
    }

    /// Like [`Self::try_new`], giving up on a listing or a table load, here or in a later
    /// refresh, that takes longer than `request_limit`, all its pages and any token request
    /// included. A request that never ends would otherwise stop both.
    ///
    /// Queries and writes keep the limits of `client`: a write that is given up may still be
    /// applied.
    pub async fn try_new_with_request_limit(
        client: Arc<dyn Catalog>,
        root_namespace: Option<NamespaceIdent>,
        selector: &TableSelector,
        table_wrapper: Option<CatalogTableWrapper>,
        request_limit: Option<Duration>,
    ) -> Result<Self> {
        let schemas = Self::load_schemas(
            Arc::clone(&client),
            root_namespace.as_ref(),
            request_limit,
            selector,
            table_wrapper.as_ref(),
            &HashMap::new(),
        )
        .await?;

        Ok(IcebergCatalogProvider {
            catalog: client,
            root_namespace,
            request_limit,
            selector: selector.clone(),
            table_wrapper,
            schemas: RwLock::new(schemas),
        })
    }

    /// Refreshes the catalog without the request limit, for a statement that has already changed
    /// the catalog: giving up would report it as failed.
    pub async fn refresh_without_limit(&self) -> Result<()> {
        self.refresh_schemas(None).await
    }

    async fn refresh_schemas(&self, request_limit: Option<Duration>) -> Result<()> {
        let previous = self
            .schemas
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let new_schemas = Self::load_schemas(
            Arc::clone(&self.catalog),
            self.root_namespace.as_ref(),
            request_limit,
            &self.selector,
            self.table_wrapper.as_ref(),
            &previous,
        )
        .await?;

        match self.schemas.write() {
            Ok(mut schemas) => {
                *schemas = new_schemas;
            }
            Err(poisoned) => {
                *poisoned.into_inner() = new_schemas;
            }
        }

        Ok(())
    }

    /// Returns a reference to the underlying Iceberg catalog client.
    #[must_use]
    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// Returns the root namespace, if any.
    #[must_use]
    pub fn root_namespace(&self) -> Option<&NamespaceIdent> {
        self.root_namespace.as_ref()
    }

    /// Load all schemas (namespaces) from the Iceberg catalog.
    ///
    /// A namespace whose tables cannot be listed keeps its schema in `previous`,
    /// or is left out when it has none, so one namespace cannot fail the catalog.
    /// When every namespace, or every table, that the load tried failed, the
    /// catalog cannot be read at all and the load returns the first error.
    async fn load_schemas(
        client: Arc<dyn Catalog>,
        root_namespace: Option<&NamespaceIdent>,
        request_limit: Option<Duration>,
        selector: &TableSelector,
        table_wrapper: Option<&CatalogTableWrapper>,
        previous: &HashMap<String, Arc<dyn SchemaProvider>>,
    ) -> Result<HashMap<String, Arc<dyn SchemaProvider>>> {
        let requests = Arc::new(LoadRequests {
            permits: Semaphore::new(10),
            limit: request_limit,
        });

        // Keep each child namespace as a full `NamespaceIdent`. A REST catalog
        // returns children of `root_namespace` as multi-level identifiers (e.g.
        // `["spice", "public"]`); splitting them into single-level identifiers
        // would list tables under `/v1/namespaces/public` instead of
        // `/v1/namespaces/spice%1Fpublic`.
        let child_namespaces: Vec<NamespaceIdent> = match requests
            .within_limit(
                || "list the namespaces".to_string(),
                client.list_namespaces(root_namespace),
            )
            .await?
        {
            Ok(namespaces) => namespaces,
            Err(e) => match e.kind() {
                iceberg::ErrorKind::DataInvalid => {
                    // Unfortunately, there isn't a better way to handle this
                    let err_msg = e.to_string();

                    if let Some(namespace) = root_namespace
                        && (err_msg.contains("NoSuchNamespaceException")
                            || err_msg.contains("Namespace does not exist"))
                    {
                        return Err(Error::NamespaceDoesNotExist {
                            namespace: namespace.join("."),
                        });
                    }

                    return Err(handle_iceberg_error(e));
                }
                _ => return Err(handle_iceberg_error(e)),
            },
        };

        let loads = join_all(child_namespaces.iter().map(|namespace| {
            IcebergSchemaProvider::try_new(
                Arc::clone(&client),
                namespace.clone(),
                Arc::clone(&requests),
                selector,
                table_wrapper.cloned(),
                previous.get(&schema_name_for_namespace(namespace)).cloned(),
            )
        }))
        .await;

        let mut schemas = HashMap::new();
        let mut listed = Loads::default();
        let mut tables = Loads::default();
        for (namespace, load) in child_namespaces.iter().zip(loads) {
            let name = schema_name_for_namespace(namespace);
            match (load, previous.get(&name)) {
                (Ok((provider, loads)), _) => {
                    listed.loaded += 1;
                    tables.merge(loads);
                    schemas.insert(name, Arc::new(provider) as Arc<dyn SchemaProvider>);
                }
                (Err(e), Some(provider)) => {
                    tracing::warn!(
                        "Cannot list the tables of Iceberg namespace '{}'; it keeps the tables it had: {}",
                        namespace.join("."),
                        single_line(&e.to_string())
                    );
                    schemas.insert(name, Arc::clone(provider));
                    listed.fail(e);
                }
                (Err(e), None) => {
                    tracing::warn!(
                        "Cannot list the tables of Iceberg namespace '{}', skipping it: {}",
                        namespace.join("."),
                        single_line(&e.to_string())
                    );
                    listed.fail(e);
                }
            }
        }

        if let Some(e) = listed.total_failure().or_else(|| tables.total_failure()) {
            return Err(e);
        }

        Ok(schemas)
    }
}

/// Bounds the requests of one load of a catalog.
pub(crate) struct LoadRequests {
    permits: Semaphore,
    limit: Option<Duration>,
}

impl LoadRequests {
    async fn permit(&self) -> Result<SemaphorePermit<'_>> {
        self.permits
            .acquire()
            .await
            .map_err(|e| Error::SemaphoreError { source: e })
    }

    /// Waits for `request`, for no longer than the limit. `describe` names it in the error.
    async fn within_limit<T>(
        &self,
        describe: impl FnOnce() -> String,
        request: impl Future<Output = T>,
    ) -> Result<T> {
        let Some(limit) = self.limit else {
            return Ok(request.await);
        };
        tokio::time::timeout(limit, request)
            .await
            .map_err(|_| Error::NoAnswer {
                request: describe(),
                limit,
            })
    }
}

/// How many namespaces or tables a load read, and the first that failed.
#[derive(Default)]
pub(crate) struct Loads {
    loaded: usize,
    first_error: Option<Error>,
}

impl Loads {
    fn fail(&mut self, e: Error) {
        self.first_error.get_or_insert(e);
    }

    fn merge(&mut self, other: Loads) {
        self.loaded += other.loaded;
        if self.first_error.is_none() {
            self.first_error = other.first_error;
        }
    }

    /// The first failure, when there was one and nothing loaded.
    fn total_failure(self) -> Option<Error> {
        if self.loaded == 0 {
            self.first_error
        } else {
            None
        }
    }
}

/// The schema name a child namespace is registered under: its last level.
fn schema_name_for_namespace(namespace: &NamespaceIdent) -> String {
    namespace.as_ref().last().cloned().unwrap_or_default()
}

impl CatalogProvider for IcebergCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.schemas
            .read()
            .map_or_default(|schemas| schemas.keys().cloned().collect())
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schemas
            .read()
            .ok()
            .and_then(|schemas| schemas.get(name).cloned())
    }
}

#[async_trait]
impl RefreshableCatalogProvider for IcebergCatalogProvider {
    async fn refresh(&self) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(self.refresh_schemas(self.request_limit).await?)
    }
}

/// Represents a [`SchemaProvider`] for the Iceberg [`Catalog`], managing
/// access to table providers within a specific namespace.
#[derive(Debug)]
pub struct IcebergSchemaProvider {
    /// The underlying Iceberg catalog client.
    catalog: Arc<dyn Catalog>,
    /// The namespace this schema provider manages.
    namespace: NamespaceIdent,
    /// A `RwLock`-protected `HashMap` where keys are table names
    /// and values are dynamic references to objects implementing the
    /// [`TableProvider`] trait.
    tables: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
}

impl IcebergSchemaProvider {
    /// Asynchronously tries to construct a new [`IcebergSchemaProvider`]
    /// using the given client to fetch and initialize table providers for
    /// the provided namespace in the Iceberg [`Catalog`].
    ///
    /// This method retrieves a list of table names
    /// attempts to create a table provider for each table name, and
    /// collects these providers into a `HashMap`.
    ///
    /// # Arguments
    /// * `client` - The Iceberg catalog client
    /// * `namespace` - The namespace containing the tables
    /// * `requests` - Bounds the requests of the load
    /// * `selector` - Which discovered tables the catalog registers
    /// * `previous` - This namespace's schema from the previous load, if any
    pub(crate) async fn try_new(
        client: Arc<dyn Catalog>,
        namespace: NamespaceIdent,
        requests: Arc<LoadRequests>,
        selector: &TableSelector,
        table_wrapper: Option<CatalogTableWrapper>,
        previous: Option<Arc<dyn SchemaProvider>>,
    ) -> Result<(Self, Loads)> {
        let (tables, loads) = Self::load_tables(
            Arc::clone(&client),
            &namespace,
            requests,
            selector,
            table_wrapper.as_ref(),
            previous.as_deref(),
        )
        .await?;

        Ok((
            IcebergSchemaProvider {
                catalog: client,
                namespace,
                tables: RwLock::new(tables),
            },
            loads,
        ))
    }

    /// Synchronously look up a cached table provider by name.
    ///
    /// Tables are loaded eagerly at construction (and on catalog refresh), so
    /// this is a lock-and-clone with no catalog I/O. The runtime relies on this
    /// to resolve catalog-sourced Iceberg providers on remote executors during
    /// distributed-plan deserialization, where no async context is available.
    #[must_use]
    pub fn table_sync(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        // Recover a poisoned lock (as `refresh` does) rather than returning
        // `None`: an unrelated panic must not make a table appear to vanish,
        // which would surface as a confusing "table not registered" error during
        // distributed scan reconstruction on an executor.
        self.tables
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .cloned()
    }

    /// Returns a reference to the underlying Iceberg catalog client.
    #[must_use]
    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// Returns the namespace this schema provider manages.
    #[must_use]
    pub fn namespace(&self) -> &NamespaceIdent {
        &self.namespace
    }

    /// Load all tables from the Iceberg catalog for this namespace.
    ///
    /// A table that cannot be loaded keeps its provider in `previous`, or is left
    /// out when it has none, so one table cannot fail the namespace.
    async fn load_tables(
        client: Arc<dyn Catalog>,
        namespace: &NamespaceIdent,
        requests: Arc<LoadRequests>,
        selector: &TableSelector,
        table_wrapper: Option<&CatalogTableWrapper>,
        previous: Option<&dyn SchemaProvider>,
    ) -> Result<(HashMap<String, Arc<dyn TableProvider>>, Loads)> {
        let listing = {
            // With a limit, a listing takes a permit, so that it does not spend its time waiting
            // for the service to answer the listings of the other namespaces.
            let _permit = match requests.limit {
                Some(_) => Some(requests.permit().await?),
                None => None,
            };
            requests
                .within_limit(
                    || format!("list the tables of namespace '{}'", namespace.join(".")),
                    client.list_tables(namespace),
                )
                .await?
                .map_err(handle_iceberg_error)?
        };
        let table_names: Vec<_> = listing
            .into_iter()
            // Iceberg matches against the fully qualified `TableIdent`, not
            // `"{schema}.{table}"` -- both halves of the selector see that name.
            .filter(|table| selector.selects(&table.to_string()))
            .collect();

        let loads = join_all(table_names.iter().map(|name| {
            Self::load_table(
                Arc::clone(&client),
                Arc::new(name.clone()),
                Arc::clone(&requests),
                table_wrapper.cloned(),
            )
        }))
        .await;

        let mut tables = HashMap::new();
        let mut outcome = Loads::default();
        for (name, load) in table_names.iter().zip(loads) {
            match load {
                Ok(Some(provider)) => {
                    tables.insert(name.name().to_string(), provider);
                    outcome.loaded += 1;
                }
                Ok(None) => {}
                Err(e) => {
                    let kept = match previous {
                        Some(schema) => schema.table(name.name()).await.ok().flatten(),
                        None => None,
                    };
                    let error = single_line(&e.to_string()).into_owned();
                    if let Some(provider) = kept {
                        tracing::warn!(
                            "Cannot load Iceberg table '{name}'; it keeps its last loaded definition: {error}"
                        );
                        tables.insert(name.name().to_string(), provider);
                    } else {
                        tracing::warn!("Cannot load Iceberg table '{name}', skipping it: {error}");
                    }
                    outcome.fail(e);
                }
            }
        }

        Ok((tables, outcome))
    }

    async fn load_table(
        catalog: Arc<dyn Catalog>,
        table_name: Arc<TableIdent>,
        requests: Arc<LoadRequests>,
        table_wrapper: Option<CatalogTableWrapper>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        // Limit concurrent table loads
        let _permit = requests.permit().await?;
        let describe = || format!("load table '{table_name}'");

        match requests
            .within_limit(describe, catalog.load_table(&table_name))
            .await?
        {
            Ok(_) => match requests
                .within_limit(
                    describe,
                    IcebergTableProvider::try_new(
                        Arc::clone(&catalog),
                        table_name.namespace().clone(),
                        table_name.name().to_string(),
                    ),
                )
                .await?
            {
                Ok(provider) => {
                    // Wrap in IcebergDeletionProvider so that
                    // catalog tables support DELETE FROM via equality delete files.
                    // Access control is handled by the SQL validator, not here.
                    let inner: Arc<dyn TableProvider> = Arc::new(provider);
                    let deletion_provider = crate::iceberg::delete::IcebergDeletionProvider::new(
                        Arc::clone(&catalog),
                        table_name.namespace().clone(),
                        table_name.name().to_string(),
                        Arc::clone(&inner),
                    );
                    let adapted: Arc<dyn TableProvider> =
                        spice_table::SpiceTable::over(Arc::new(deletion_provider), inner);

                    // Wrap so catalog-sourced Iceberg scans can cross Ballista
                    // node boundaries. The schema name is the (single-level)
                    // namespace under which this table is registered, so the
                    // recipe's `catalog.schema.table` reference resolves back to
                    // this provider on a remote executor. In a single-node
                    // session the wrapper is a transparent pass-through.
                    let adapted = match &table_wrapper {
                        Some(wrap) => {
                            let schema_name = table_name.namespace().as_ref().join(".");
                            wrap(&schema_name, table_name.name(), adapted)
                        }
                        None => adapted,
                    };
                    Ok(Some(adapted))
                }
                Err(e) => Err(handle_iceberg_error(e)),
            },
            Err(e) => {
                let err_msg = e.to_string();
                if err_msg.contains("NoSuchIcebergTableException") || err_msg.contains("code: 404")
                {
                    tracing::warn!(
                        "Failed to load '{}.{}' as an Iceberg table: table may not exist or is not in Iceberg format.",
                        table_name.namespace().join("."),
                        table_name.name()
                    );
                    Ok(None)
                } else {
                    Err(handle_iceberg_error(e))
                }
            }
        }
    }
}

#[async_trait]
impl SchemaProvider for IcebergSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        self.tables
            .read()
            .map_or_default(|tables| tables.keys().cloned().collect())
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables
            .read()
            .is_ok_and(|tables| tables.contains_key(name))
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        Ok(self
            .tables
            .read()
            .ok()
            .and_then(|tables| tables.get(name).cloned()))
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DFResult<Option<Arc<dyn TableProvider>>> {
        match self.tables.write() {
            Ok(mut tables) => Ok(tables.insert(name, table)),
            Err(_) => Err(datafusion::error::DataFusionError::Internal(
                "Failed to acquire write lock on tables".to_string(),
            )),
        }
    }

    fn deregister_table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        match self.tables.write() {
            Ok(mut tables) => Ok(tables.remove(name)),
            Err(_) => Err(datafusion::error::DataFusionError::Internal(
                "Failed to acquire write lock on tables".to_string(),
            )),
        }
    }
}

fn handle_iceberg_error(e: iceberg::Error) -> Error {
    if let Some(refusal) = AccessRefusal::of(&e) {
        return Error::AccessRefused { refusal };
    }

    match e.kind() {
        iceberg::ErrorKind::DataInvalid => Error::DataInvalid { source: e },
        iceberg::ErrorKind::FeatureUnsupported => Error::FeatureUnsupported { source: e },
        iceberg::ErrorKind::Unexpected => {
            // This is also returned when we cannot connect to the Iceberg catalog, so check for that.
            // i.e. Unexpected => Failed to execute http request, source: error sending request for url (http://localhoster:8181/v1/config)
            let err_msg = e.to_string();
            let err_in_detail = format!("{e:?}");
            let err_in_detail_lc = err_in_detail.to_lowercase();
            if err_msg.contains("error sending request for url") {
                // Extract the URL from the error message
                let url = err_msg
                    .split("error sending request for url")
                    .nth(1)
                    .unwrap_or_default()
                    .trim();

                // Special case for detailed certificate errors
                if err_in_detail_lc.contains("certificate")
                    || err_in_detail_lc.contains("tls")
                    || err_in_detail_lc.contains("ssl")
                {
                    return Error::CertificateError {
                        url: url.to_string(),
                        detail: err_in_detail,
                        source: Box::new(e),
                    };
                }

                // Return a generic connection error for all other cases
                return Error::FailedToConnect {
                    url: url.to_string(),
                    source: Box::new(e),
                };
            }

            Error::Unknown { source: e }
        }
        _ => Error::Unknown { source: e },
    }
}

/// Guards the pinned snapshot read `spiceai/iceberg-rust` fork PR #45 adds to
/// [`IcebergTableProvider`].
///
/// `with_snapshot_id` is the only way to read an Iceberg table as of anything but
/// its current snapshot, and it is how the distributed path plans every task of one
/// query against the snapshot the scheduler chose (the Iceberg arm of the runtime's
/// physical extension codec).
///
/// The fork branch is re-cut per Iceberg and `DataFusion` version, and the loss this
/// guards is the quietest shape a dropped patch can take: a re-cut that keeps the
/// builder and drops the snapshot id it feeds into the table scan still compiles and
/// still scans — it just reads the table's *current* snapshot. Time travel and a
/// repeatable read then return live data, with no error and no difference in the plan
/// a reader would notice. `docs/dev/fork_patches.md` is the ledger this guard is
/// named in.
#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{AsArray as _, RecordBatch};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{NestedField, PrimitiveType, Transform, Type, UnboundPartitionSpec};
    use iceberg::{CatalogBuilder, MetadataLocation, TableCreation};
    use std::str::FromStr;

    use super::*;

    /// A spec-compliant REST catalog lists the children of `spice` as full
    /// multi-level identifiers. Tables must be listed under the encoded full
    /// identifier (`spice%1Fpublic`), not under the last level alone, and the
    /// schema is registered under that last level.
    #[tokio::test]
    async fn load_schemas_keeps_nested_child_namespace() {
        use iceberg::io::LocalFsStorageFactory;
        use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};
        use wiremock::matchers::{method, path, path_regex, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"defaults": {}, "overrides": {}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/namespaces"))
            .and(query_param("parent", "spice"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"namespaces": [["spice", "public"]]})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex(
                r"^/v1/namespaces/spice(%1F|%1f|\x1f)public/tables$",
            ))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"identifiers": []})),
            )
            .expect(1)
            .mount(&server)
            .await;
        // Anything else (e.g. `/v1/namespaces/public/tables`) falls through to
        // wiremock's default 404, which leaves the namespace out.

        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "rest",
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]),
            )
            .await
            .expect("load REST catalog");
        let catalog: Arc<dyn Catalog> = Arc::new(catalog);

        let root = NamespaceIdent::new("spice".to_string());
        let schemas = IcebergCatalogProvider::load_schemas(
            catalog,
            Some(&root),
            None,
            &TableSelector::new(None, None),
            None,
            &HashMap::new(),
        )
        .await
        .expect("nested child namespace loads");

        let names: Vec<_> = schemas.keys().cloned().collect();
        assert_eq!(names, vec!["public".to_string()]);
    }

    /// A REST catalog served by wiremock. `tables` maps each namespace to the
    /// tables it lists, or to `None` when listing them is forbidden; a table in
    /// `forbidden` is listed but forbidden to load.
    async fn mount_rest_catalog(
        server: &wiremock::MockServer,
        tables: &[(&str, Option<&[&str]>)],
        forbidden: &[&str],
    ) {
        use iceberg::spec::TableMetadataBuilder;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, ResponseTemplate};

        let forbidden_body = serde_json::json!({
            "error": {"message": "forbidden", "type": "ForbiddenException", "code": 403}
        });
        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"defaults": {}, "overrides": {}})),
            )
            .mount(server)
            .await;
        let namespaces: Vec<_> = tables.iter().map(|(ns, _)| vec![*ns]).collect();
        Mock::given(method("GET"))
            .and(path("/v1/namespaces"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"namespaces": namespaces})),
            )
            .mount(server)
            .await;
        for (ns, names) in tables {
            let Some(names) = names else {
                Mock::given(method("GET"))
                    .and(path(format!("/v1/namespaces/{ns}/tables")))
                    .respond_with(ResponseTemplate::new(403).set_body_json(&forbidden_body))
                    .mount(server)
                    .await;
                continue;
            };
            let identifiers: Vec<_> = names
                .iter()
                .map(|name| serde_json::json!({"namespace": [ns], "name": name}))
                .collect();
            Mock::given(method("GET"))
                .and(path(format!("/v1/namespaces/{ns}/tables")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({"identifiers": identifiers})),
                )
                .mount(server)
                .await;
            for name in *names {
                let table_path = format!("/v1/namespaces/{ns}/tables/{name}");
                if forbidden.contains(name) {
                    Mock::given(method("GET"))
                        .and(path(table_path))
                        .respond_with(ResponseTemplate::new(403).set_body_json(&forbidden_body))
                        .mount(server)
                        .await;
                    continue;
                }
                let location = format!("file:///nonexistent/{ns}/{name}");
                let schema = iceberg::spec::Schema::builder()
                    .with_schema_id(0)
                    .with_fields(vec![
                        NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    ])
                    .build()
                    .expect("schema builds");
                let metadata = TableMetadataBuilder::from_table_creation(
                    TableCreation::builder()
                        .name((*name).to_string())
                        .location(location.clone())
                        .schema(schema)
                        .build(),
                )
                .expect("metadata builder")
                .build()
                .expect("metadata builds")
                .metadata;
                Mock::given(method("GET"))
                    .and(path(table_path))
                    .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "metadata-location": format!("{location}/metadata/00000.metadata.json"),
                        "metadata": metadata,
                    })))
                    .mount(server)
                    .await;
            }
        }
    }

    async fn rest_catalog(server: &wiremock::MockServer) -> Arc<dyn Catalog> {
        use iceberg::io::LocalFsStorageFactory;
        use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};

        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "rest",
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]),
            )
            .await
            .expect("load REST catalog");
        Arc::new(catalog)
    }

    fn sorted_table_names(catalog: &IcebergCatalogProvider, schema: &str) -> Vec<String> {
        let mut names = catalog
            .schema(schema)
            .expect("schema is registered")
            .table_names();
        names.sort();
        names
    }

    async fn table_of(
        catalog: &IcebergCatalogProvider,
        schema: &str,
        table: &str,
    ) -> Arc<dyn TableProvider> {
        catalog
            .schema(schema)
            .expect("schema is registered")
            .table(table)
            .await
            .expect("table lookup")
            .expect("table is registered")
    }

    /// A table the catalog lists but forbids loading, and a namespace whose
    /// tables it forbids listing, are left out; the rest of the catalog loads.
    /// When it forbids loading every table, the catalog does not load.
    #[tokio::test]
    async fn a_table_that_cannot_be_loaded_does_not_fail_the_catalog() {
        let server = wiremock::MockServer::start().await;
        mount_rest_catalog(
            &server,
            &[("sales", Some(&["orders", "secret"])), ("hr", None)],
            &["secret"],
        )
        .await;

        let catalog = IcebergCatalogProvider::try_new(
            rest_catalog(&server).await,
            None,
            &TableSelector::new(None, None),
            None,
        )
        .await
        .expect("the catalog loads without the tables it cannot read");

        assert_eq!(catalog.schema_names(), vec!["sales".to_string()]);
        assert_eq!(sorted_table_names(&catalog, "sales"), vec!["orders"]);

        mount_rest_catalog(
            &server,
            &[("sales", Some(&["orders", "secret"])), ("hr", None)],
            &["orders", "secret"],
        )
        .await;
        IcebergCatalogProvider::try_new(
            rest_catalog(&server).await,
            None,
            &TableSelector::new(None, None),
            None,
        )
        .await
        .expect_err("a catalog none of whose tables can be loaded fails to load");
    }

    /// On refresh, a table or namespace that fails keeps what the previous
    /// load registered, a table no longer listed is gone, and the tables that
    /// did load are updated.
    #[tokio::test]
    async fn a_refresh_keeps_what_it_cannot_reload() {
        let server = wiremock::MockServer::start().await;
        mount_rest_catalog(
            &server,
            &[
                ("sales", Some(&["orders", "returns", "dropped"])),
                ("hr", Some(&["staff"])),
            ],
            &[],
        )
        .await;
        let catalog = IcebergCatalogProvider::try_new(
            rest_catalog(&server).await,
            None,
            &TableSelector::new(None, None),
            None,
        )
        .await
        .expect("the catalog loads");
        let returns = table_of(&catalog, "sales", "returns").await;
        let hr = catalog.schema("hr").expect("hr is registered");

        mount_rest_catalog(
            &server,
            &[
                ("sales", Some(&["orders", "returns", "refunds"])),
                ("hr", None),
            ],
            &["returns"],
        )
        .await;
        catalog.refresh().await.expect("the refresh succeeds");

        assert_eq!(
            sorted_table_names(&catalog, "sales"),
            vec!["orders", "refunds", "returns"]
        );
        assert!(
            Arc::ptr_eq(&table_of(&catalog, "sales", "returns").await, &returns),
            "a table that fails to reload keeps its provider"
        );
        assert!(
            Arc::ptr_eq(&catalog.schema("hr").expect("hr is kept"), &hr),
            "a namespace whose tables cannot be listed keeps its schema"
        );
    }

    /// Makes the next `times` requests for `route` wait far longer than any limit here.
    async fn leave_unanswered(server: &wiremock::MockServer, route: &str, times: u64) {
        use wiremock::matchers::{method, path};

        wiremock::Mock::given(method("GET"))
            .and(path(route))
            .respond_with(wiremock::ResponseTemplate::new(500).set_delay(Duration::from_hours(1)))
            .up_to_n_times(times)
            .with_priority(1)
            .mount(server)
            .await;
    }

    /// A request that gets no answer fails the load, or the part of a refresh that needs it, at
    /// the limit. Without one it is waited for.
    #[tokio::test]
    async fn a_request_without_an_answer_is_given_up_at_the_limit() {
        const LIMIT: Duration = Duration::from_secs(2);
        let everything = TableSelector::new(None, None);
        let server = wiremock::MockServer::start().await;
        mount_rest_catalog(&server, &[("sales", Some(&["orders", "returns"]))], &[]).await;
        let client = rest_catalog(&server).await;

        leave_unanswered(&server, "/v1/namespaces", 2).await;
        let load = |limit| {
            IcebergCatalogProvider::try_new_with_request_limit(
                Arc::clone(&client),
                None,
                &everything,
                None,
                limit,
            )
        };
        tokio::time::timeout(LIMIT * 2, load(None))
            .await
            .expect_err("without a limit the load still waits");
        let error = load(Some(LIMIT))
            .await
            .expect_err("the load fails at the limit");
        assert_eq!(
            error.to_string(),
            "Could not list the namespaces within 2s, because the Iceberg catalog service, or the service that issues its tokens, did not finish answering. Verify that both, and any proxy in front of them, are healthy. For details, visit: https://spiceai.org/docs/components/catalogs/iceberg/deployment"
        );

        let catalog = load(Some(LIMIT)).await.expect("the next load is answered");
        assert_eq!(
            sorted_table_names(&catalog, "sales"),
            vec!["orders", "returns"]
        );
        let orders = table_of(&catalog, "sales", "orders").await;
        let returns = table_of(&catalog, "sales", "returns").await;

        leave_unanswered(&server, "/v1/namespaces/sales/tables/returns", 1).await;
        catalog
            .refresh()
            .await
            .expect("the refresh ends without the table");
        assert!(
            Arc::ptr_eq(&table_of(&catalog, "sales", "returns").await, &returns),
            "the table that got no answer keeps its provider"
        );
        assert!(
            !Arc::ptr_eq(&table_of(&catalog, "sales", "orders").await, &orders),
            "the table that was answered is reloaded"
        );

        leave_unanswered(&server, "/v1/namespaces/sales/tables", 1).await;
        catalog
            .refresh()
            .await
            .expect_err("a refresh that cannot list any table fails at the limit");
        catalog
            .refresh()
            .await
            .expect("the next refresh is answered");

        leave_unanswered(&server, "/v1/namespaces", 1).await;
        tokio::time::timeout(LIMIT * 2, catalog.refresh_without_limit())
            .await
            .expect_err("a refresh without the limit still waits");
    }

    const NAMESPACE: &str = "guard_ns";
    const TABLE: &str = "pinned";

    /// A catalog holding one empty single-column table, entirely in memory: the
    /// memory catalog's default storage keeps the metadata and the data files in a
    /// `HashMap`, so this needs no warehouse on disk and no credentials.
    async fn catalog_with_empty_table() -> (Arc<dyn Catalog>, TableIdent) {
        catalog_with_table_of(
            vec![NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )],
            None,
        )
        .await
    }

    /// As [`catalog_with_empty_table`], with the given columns, partitioned by the value
    /// of the column with the id and name `partition_by`.
    async fn catalog_with_table_of(
        fields: Vec<NestedField>,
        partition_by: Option<(i32, &str)>,
    ) -> (Arc<dyn Catalog>, TableIdent) {
        let catalog = MemoryCatalogBuilder::default()
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    "memory:/warehouse".to_string(),
                )]),
            )
            .await
            .expect("memory catalog loads");

        let namespace = NamespaceIdent::new(NAMESPACE.to_string());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .expect("namespace is created");

        let schema = iceberg::spec::Schema::builder()
            .with_schema_id(0)
            .with_fields(fields.into_iter().map(Arc::new))
            .build()
            .expect("schema builds");

        let mut spec = UnboundPartitionSpec::builder().with_spec_id(0);
        if let Some((id, name)) = partition_by {
            spec = spec
                .add_partition_field(id, name, Transform::Identity)
                .expect("the partition column exists");
        }

        catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name(TABLE.to_string())
                    .schema(schema)
                    .partition_spec(spec.build())
                    .build(),
            )
            .await
            .expect("table is created");

        (
            Arc::new(catalog),
            TableIdent::new(namespace, TABLE.to_string()),
        )
    }

    async fn provider_for(catalog: &Arc<dyn Catalog>, ident: &TableIdent) -> IcebergTableProvider {
        IcebergTableProvider::try_new(
            Arc::clone(catalog),
            ident.namespace().clone(),
            ident.name().to_string(),
        )
        .await
        .expect("provider is constructed")
    }

    /// Register `table` under `name` and return the `id` column of
    /// `SELECT id FROM <name> ORDER BY id`.
    async fn ids_visible_to(
        ctx: &SessionContext,
        name: &str,
        table: IcebergTableProvider,
    ) -> Vec<i64> {
        ctx.register_table(name, Arc::new(table))
            .expect("provider registers");
        let batches = ctx
            .sql(&format!("SELECT id FROM {name} ORDER BY id"))
            .await
            .expect("scan plans")
            .collect()
            .await
            .expect("scan executes");

        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|value| value.expect("id is not null"))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// The `id` column of a scan taken straight off the provider, so the rows counted
    /// are the ones the Iceberg scan itself emits rather than the ones a
    /// `GlobalLimitExec` above it would have trimmed anyway.
    async fn ids_from_scan(
        ctx: &SessionContext,
        provider: &IcebergTableProvider,
        limit: Option<usize>,
    ) -> Vec<i64> {
        let plan = provider
            .scan(&ctx.state(), None, &[], limit)
            .await
            .expect("scan plans");
        let batches = collect(plan, ctx.task_ctx()).await.expect("scan executes");
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|value| value.expect("id is not null"))
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Guards the limit push-down `spiceai/iceberg-rust` fork PR #19 adds to
    /// [`IcebergTableProvider`]: the scan carries the limit into file planning and
    /// truncates the stream it emits, instead of reading the table and leaving the
    /// trimming to the operator above.
    ///
    /// Asserted at the provider rather than through SQL because SQL cannot see it: a
    /// `GlobalLimitExec` sits above the scan and returns the right rows either way,
    /// so the only observable difference is how many rows the scan itself produced.
    /// A single partition is what makes that count exact — the limit the fork applies
    /// is per-partition, so several partitions would each be entitled to it.
    ///
    /// The distributed path cannot lose this quietly (the cluster codec refuses to
    /// serialise a scan whose limit it cannot carry); the single-node scan can, which
    /// is the half this covers.
    #[tokio::test]
    async fn a_scan_given_a_limit_reads_no_more_rows_than_it_asked_for() {
        let (catalog, ident) = catalog_with_empty_table().await;
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));

        ctx.register_table("writable", Arc::new(provider_for(&catalog, &ident).await))
            .expect("provider registers");
        ctx.sql("INSERT INTO writable VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10)")
            .await
            .expect("append plans")
            .collect()
            .await
            .expect("append commits");

        let provider = provider_for(&catalog, &ident).await;

        // The control: with no limit the scan emits the whole table, so the count
        // below is a limit being applied rather than a table that was already short.
        assert_eq!(
            ids_from_scan(&ctx, &provider, None).await.len(),
            10,
            "an unlimited scan reads the whole table"
        );

        assert_eq!(
            ids_from_scan(&ctx, &provider, Some(3)).await.len(),
            3,
            "a scan given a limit must stop at it, not read the table and let the operator \
             above trim the result"
        );
    }

    /// Guards the session batch size passed to the fork's `IcebergTableScan`.
    /// The size is neither the Parquet reader's 1024 nor `DataFusion`'s 8192
    /// default, so a scan that hard-codes either one fails.
    #[tokio::test]
    async fn a_scan_uses_the_session_batch_size() {
        let (catalog, ident) = catalog_with_empty_table().await;
        let batch_size = 5000;
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(1)
                .with_batch_size(batch_size),
        );
        ctx.register_table("writable", Arc::new(provider_for(&catalog, &ident).await))
            .expect("provider registers");
        ctx.sql("INSERT INTO writable SELECT CAST(value AS BIGINT) AS id FROM generate_series(0, 19999)")
            .await.expect("append plans").collect().await.expect("append commits");
        let table = catalog.load_table(&ident).await.expect("table loads");
        let files: Vec<_> = futures::TryStreamExt::try_collect(
            table
                .scan()
                .build()
                .expect("file scan builds")
                .plan_files()
                .await
                .expect("files plan"),
        )
        .await
        .expect("files collect");
        assert_eq!(files.len(), 1, "fixture must contain one data file");
        let provider = provider_for(&catalog, &ident).await;
        let plan = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan plans");
        let batches = collect(plan, ctx.task_ctx()).await.expect("scan executes");
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            20_000
        );
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).max(),
            Some(batch_size)
        );
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|id| id.expect("id is not null"))
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, (0..20_000).collect::<Vec<i64>>());
    }

    #[tokio::test]
    async fn a_scan_pinned_to_a_snapshot_reads_that_snapshot_not_the_current_one() {
        let (catalog, ident) = catalog_with_empty_table().await;
        let ctx = SessionContext::new();

        ctx.register_table("writable", Arc::new(provider_for(&catalog, &ident).await))
            .expect("provider registers");

        ctx.sql("INSERT INTO writable VALUES (1)")
            .await
            .expect("first append plans")
            .collect()
            .await
            .expect("first append commits");
        let pinned_snapshot = catalog
            .load_table(&ident)
            .await
            .expect("table loads")
            .metadata()
            .current_snapshot_id()
            .expect("the first append published a snapshot");

        ctx.sql("INSERT INTO writable VALUES (2)")
            .await
            .expect("second append plans")
            .collect()
            .await
            .expect("second append commits");

        // The control: an unpinned provider follows the table, so it sees the row
        // the second append added.
        assert_eq!(
            ids_visible_to(&ctx, "current", provider_for(&catalog, &ident).await).await,
            vec![1, 2],
            "an unpinned scan reads the current snapshot"
        );

        // The guard: pinned to the first snapshot, the same scan must not see it.
        assert_eq!(
            ids_visible_to(
                &ctx,
                "at_pin",
                provider_for(&catalog, &ident)
                    .await
                    .with_snapshot_id(Some(pinned_snapshot)),
            )
            .await,
            vec![1],
            "a scan pinned to a snapshot must read that snapshot, not the current one"
        );
    }

    /// A session with the table registered as `t` through its provider.
    async fn session_over(
        catalog: &Arc<dyn Catalog>,
        ident: &TableIdent,
        config: SessionConfig,
    ) -> SessionContext {
        let ctx = SessionContext::new_with_config(config);
        ctx.register_table("t", Arc::new(provider_for(catalog, ident).await))
            .expect("provider registers");
        ctx
    }

    async fn sql(ctx: &SessionContext, query: &str) -> DFResult<String> {
        let batches = ctx.sql(query).await?.collect().await?;
        Ok(datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string())
    }

    /// The ids `query` returns, sorted.
    async fn ids(ctx: &SessionContext, query: &str) -> Vec<i64> {
        let batches = ctx
            .sql(query)
            .await
            .expect("query plans")
            .collect()
            .await
            .expect("query runs");
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|id| id.expect("an id is never NULL"))
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    fn categorized() -> Vec<NestedField> {
        vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)),
            NestedField::optional(2, "category", Type::Primitive(PrimitiveType::String)),
        ]
    }

    /// An `INSERT` into a partitioned table writes the table's own columns, and puts each
    /// row in the partition of its value, `NULL` included.
    #[tokio::test]
    async fn an_insert_into_a_partitioned_table_keeps_every_row() {
        let (catalog, ident) = catalog_with_table_of(categorized(), Some((2, "category"))).await;
        let ctx = session_over(&catalog, &ident, SessionConfig::new()).await;
        sql(
            &ctx,
            "INSERT INTO t VALUES (1, 'books'), (2, 'toys'), (3, 'books'), (4, NULL)",
        )
        .await
        .expect("the insert commits");

        let rows = sql(&ctx, "SELECT * FROM t ORDER BY id")
            .await
            .expect("the table reads");
        assert_eq!(
            rows,
            [
                "+----+----------+",
                "| id | category |",
                "+----+----------+",
                "| 1  | books    |",
                "| 2  | toys     |",
                "| 3  | books    |",
                "| 4  |          |",
                "+----+----------+",
            ]
            .join("\n")
        );
        assert_eq!(
            ids(&ctx, "SELECT id FROM t WHERE category = 'books'").await,
            [1, 3]
        );
        assert_eq!(
            ids(&ctx, "SELECT id FROM t WHERE category IS NULL").await,
            [4]
        );
    }

    /// `_partition` is the name of the column that carries each row's computed partition, so
    /// a partitioned table that has a column of that name is refused by name rather than
    /// written with one taken for the other.
    #[tokio::test]
    async fn an_insert_into_a_partitioned_table_with_a_partition_column_is_refused() {
        let region =
            |id| NestedField::required(id, "region", Type::Primitive(PrimitiveType::String));
        let own_partition = NestedField::required(
            2,
            "_partition",
            Type::Struct(iceberg::spec::StructType::new(vec![
                NestedField::optional(1000, "region", Type::Primitive(PrimitiveType::String))
                    .into(),
            ])),
        );
        let (catalog, ident) =
            catalog_with_table_of(vec![region(1), own_partition], Some((1, "region"))).await;
        let ctx = session_over(&catalog, &ident, SessionConfig::new()).await;

        sql(
            &ctx,
            "CREATE TABLE source AS \
             SELECT 'eu' AS region, named_struct('region', 'us') AS _partition",
        )
        .await
        .expect("the source fills");
        let error = sql(&ctx, "INSERT INTO t SELECT * FROM source")
            .await
            .expect_err("the column collides with the computed partition");
        assert!(
            error.to_string().contains(
                "Cannot write to a partitioned table that has a column named '_partition'"
            ),
            "{error}"
        );
    }

    /// A file that holds `NaN` beside other values is not skipped by its float bounds, which
    /// leave `NaN` out.
    /// `NaN` equals itself and is greater than every number, as in `PostgreSQL`, and `-NaN` is
    /// less than every number, as in IEEE 754's total order.
    #[tokio::test]
    async fn float_bounds_do_not_skip_a_nan_row() {
        for (float, sql_type) in [
            (PrimitiveType::Double, "DOUBLE"),
            (PrimitiveType::Float, "REAL"),
        ] {
            let (catalog, ident) = catalog_with_table_of(
                vec![
                    NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)),
                    NestedField::optional(2, "x", Type::Primitive(float)),
                ],
                None,
            )
            .await;
            // One partition, so each insert writes one file.
            let config = SessionConfig::new().with_target_partitions(1);
            let ctx = session_over(&catalog, &ident, config).await;
            for values in [
                "(1, '1.5'), (2, 'NaN'), (3, '0.5')",
                "(4, 'NaN'), (5, NULL)",
                "(6, '-NaN'), (7, '2.5')",
            ] {
                sql(
                    &ctx,
                    &format!(
                        "INSERT INTO t SELECT column1, CAST(column2 AS {sql_type}) \
                         FROM (VALUES {values})"
                    ),
                )
                .await
                .expect("the insert commits");
            }

            let mut wrong = Vec::new();
            for (filter, expected) in [
                ("x > 5.0", vec![2, 4]),
                ("x >= 5.0", vec![2, 4]),
                ("x = CAST('NaN' AS DOUBLE)", vec![2, 4]),
                ("x IN (7.0, 8.0, 9.0, CAST('NaN' AS DOUBLE))", vec![2, 4]),
                ("x > 1.0", vec![1, 2, 4, 7]),
                ("x < 5.0", vec![1, 3, 6, 7]),
                ("x < -5.0", vec![6]),
                ("x <= -5.0", vec![6]),
            ] {
                let returned = ids(&ctx, &format!("SELECT id FROM t WHERE {filter}")).await;
                if returned != expected {
                    wrong.push(format!("{filter} returned {returned:?}, not {expected:?}"));
                }
            }
            assert!(wrong.is_empty(), "{sql_type}:\n{}", wrong.join("\n"));
        }
    }

    /// The Iceberg specification leaves `NaN` out of a data file's bounds, so a column that
    /// holds only `NaN` has none.
    #[tokio::test]
    async fn a_data_files_bounds_leave_nan_out() {
        let (catalog, ident) = catalog_with_table_of(
            vec![NestedField::optional(
                1,
                "x",
                Type::Primitive(PrimitiveType::Double),
            )],
            None,
        )
        .await;
        let config = SessionConfig::new().with_target_partitions(1);
        let ctx = session_over(&catalog, &ident, config).await;
        sql(&ctx, "INSERT INTO t SELECT CAST('NaN' AS DOUBLE)")
            .await
            .expect("the insert commits");

        let table = catalog.load_table(&ident).await.expect("table loads");
        let snapshot = table.metadata().current_snapshot().expect("a snapshot");
        let list = table
            .manifest_list_reader(snapshot)
            .load()
            .await
            .expect("the manifest list reads");
        let [manifest] = list.entries() else {
            panic!("one insert writes one manifest");
        };
        let manifest = table
            .manifest_reader()
            .read(manifest)
            .await
            .expect("the manifest reads");
        let [entry] = manifest.entries() else {
            panic!("one row writes one file");
        };
        let file = entry.data_file();
        assert_eq!(file.record_count(), 1);
        assert_eq!(file.nan_value_counts(), &HashMap::from([(1, 1)]));
        assert_eq!(file.lower_bounds(), &HashMap::new());
        assert_eq!(file.upper_bounds(), &HashMap::new());
    }

    /// Three partitions, and a join that repartitions its sides however few rows they hold.
    fn partitioned_joins() -> SessionConfig {
        let mut config = SessionConfig::new().with_target_partitions(3);
        let optimizer = &mut config.options_mut().optimizer;
        optimizer.hash_join_single_partition_threshold = 0;
        optimizer.hash_join_single_partition_threshold_rows = 0;
        config
    }

    /// A scan partitioned by a column's own value declares that partitioning, so a join on
    /// the column repartitions only the other side. The join loses rows if the scan files
    /// them under another hash than the repartitioning does.
    #[tokio::test]
    async fn a_join_on_the_partition_column_keeps_every_row() {
        let (catalog, ident) = catalog_with_table_of(categorized(), Some((2, "category"))).await;
        let ctx = session_over(&catalog, &ident, partitioned_joins()).await;
        for statement in [
            "CREATE TABLE source AS SELECT nullif(value, -1) AS id, \
             arrow_cast(concat('c', value % 20), 'Utf8') AS category \
             FROM generate_series(0, 99)",
            "INSERT INTO t SELECT * FROM source",
            "CREATE TABLE other AS SELECT arrow_cast(concat('c', value), 'Utf8') AS category \
             FROM generate_series(0, 19)",
        ] {
            sql(&ctx, statement).await.expect("the tables fill");
        }

        let join = "SELECT t.id FROM t JOIN other ON t.category = other.category";
        let plan = sql(&ctx, &format!("EXPLAIN FORMAT INDENT {join}"))
            .await
            .expect("the join plans");
        assert!(plan.contains("mode=Partitioned"), "{plan}");
        assert_eq!(
            plan.matches("RepartitionExec: partitioning=Hash").count(),
            1,
            "only the other side is repartitioned:\n{plan}"
        );
        assert_eq!(ids(&ctx, join).await, (0..100).collect::<Vec<i64>>());
    }

    /// A file of the `NULL` partition has no value to hash, so a scan that holds one does not
    /// declare a partitioning by the column. If it did, each partition with such a file would
    /// return its own `NULL` group.
    #[tokio::test]
    async fn null_partition_files_form_one_group() {
        let (catalog, ident) = catalog_with_table_of(categorized(), Some((2, "category"))).await;
        let config = SessionConfig::new().with_target_partitions(3);
        let ctx = session_over(&catalog, &ident, config).await;
        for id in 0..8 {
            sql(&ctx, &format!("INSERT INTO t VALUES ({id}, NULL)"))
                .await
                .expect("the insert commits");
        }

        let query = "SELECT category IS NULL AS no_value, count(*) AS n FROM t GROUP BY category";
        let plan = sql(&ctx, &format!("EXPLAIN FORMAT INDENT {query}"))
            .await
            .expect("the groups plan");
        assert!(
            plan.contains("RepartitionExec: partitioning=Hash"),
            "the groups are repartitioned:\n{plan}"
        );
        let groups = sql(&ctx, query).await.expect("the groups are counted");
        assert_eq!(
            groups,
            [
                "+----------+---+",
                "| no_value | n |",
                "+----------+---+",
                "| true     | 8 |",
                "+----------+---+",
            ]
            .join("\n")
        );
    }

    /// A file written under an earlier partition spec carries that spec's values, so a scan
    /// of a table with more than one spec declares no partitioning by the current one. If it
    /// did, a join on the current partition column would look for the rows by the value of
    /// the earlier one.
    #[tokio::test]
    async fn a_join_keeps_every_row_of_a_table_whose_partition_spec_changed() {
        let mut fields = categorized();
        fields.push(NestedField::optional(
            3,
            "region",
            Type::Primitive(PrimitiveType::String),
        ));
        let (catalog, ident) = catalog_with_table_of(fields, Some((2, "category"))).await;
        let ctx = session_over(&catalog, &ident, partitioned_joins()).await;
        for statement in [
            "CREATE TABLE source AS SELECT nullif(value, -1) AS id, \
             arrow_cast(concat('c', value % 20), 'Utf8') AS category, \
             arrow_cast(concat('r', value % 20), 'Utf8') AS region \
             FROM generate_series(0, 99)",
            "INSERT INTO t SELECT * FROM source",
            "CREATE TABLE other AS SELECT arrow_cast(concat('r', value), 'Utf8') AS region \
             FROM generate_series(0, 19)",
        ] {
            sql(&ctx, statement).await.expect("the tables fill");
        }

        let table = catalog.load_table(&ident).await.expect("table loads");
        let location = table.metadata_location().expect("a metadata file");
        let by_region = UnboundPartitionSpec::builder()
            .add_partition_field(3, "region", Transform::Identity)
            .expect("the partition column exists")
            .build();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(Some(location.to_string()))
            .add_default_partition_spec(by_region)
            .expect("the spec is added")
            .build()
            .expect("the metadata builds")
            .metadata;
        let location = MetadataLocation::from_str(location)
            .expect("the location parses")
            .with_next_version();
        metadata
            .write_to(table.file_io(), &location)
            .await
            .expect("the metadata is written");
        let changed = TableIdent::new(ident.namespace().clone(), "changed".to_string());
        catalog
            .register_table(&changed, location.to_string())
            .await
            .expect("the table registers");
        ctx.register_table("changed", Arc::new(provider_for(&catalog, &changed).await))
            .expect("provider registers");

        let join = "SELECT changed.id FROM changed JOIN other ON changed.region = other.region";
        let plan = sql(&ctx, &format!("EXPLAIN FORMAT INDENT {join}"))
            .await
            .expect("the join plans");
        assert!(plan.contains("mode=Partitioned"), "{plan}");
        assert_eq!(
            plan.matches("RepartitionExec: partitioning=Hash").count(),
            2,
            "both sides are repartitioned:\n{plan}"
        );
        assert_eq!(ids(&ctx, join).await, (0..100).collect::<Vec<i64>>());
    }

    /// A scan of several files is several partitions, so the work on their rows can be spread
    /// over cores.
    #[tokio::test]
    async fn a_scan_of_several_files_has_several_partitions() {
        let (catalog, ident) = catalog_with_empty_table().await;
        let config = SessionConfig::new().with_target_partitions(2);
        let ctx = session_over(&catalog, &ident, config).await;
        for id in 0..3 {
            sql(&ctx, &format!("INSERT INTO t VALUES ({id})"))
                .await
                .expect("the insert commits");
        }

        let plan = provider_for(&catalog, &ident)
            .await
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("the scan plans");
        assert_eq!(
            datafusion::physical_plan::ExecutionPlanProperties::output_partitioning(&plan)
                .partition_count(),
            2
        );
        assert_eq!(ids(&ctx, "SELECT id FROM t").await, [0, 1, 2]);
    }
}
