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

//! The dataset registry and catalog routing.

use super::{Domain, NativeCatalogConfig, OpenSummary, ValueChange, invalid, position, subject};
use crate::{
    catalog::{CatalogError, CatalogResult, MetadataCatalog},
    dataset_storage::{object_key_of_url, url_of_object_key},
    definition::{DatasetDefinition, DefinitionRecord},
    metadata::CreateTableOptions,
};
use cayenne_metastore_actions::proto;
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use object_store_occ::headlog::HeadLog;
use parking_lot::RwLock;
use prost::Message;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::Arc,
};

/// The registry's key for its entries: partition = dataset name, value = the
/// dataset's folder under `datasets/`. It has no `/`, so it names no dataset.
pub(super) const REGISTRY: &str = "cayenne:datasets";

/// The object in a dropped dataset's folder whose time is when it was dropped.
pub(super) const DROPPED: &str = "dropped";

/// The registry's bookkeeping key holding [`ObjectNativeCatalog::location_id`].
const LOCATION_ID_KEY: &str = "spice_sys_location_id";

/// The key in a dataset's log of the [`DefinitionRecord`] its copy was built from.
const DEFINITION_KEY: &str = "cayenne:definition";

/// The first byte of every registry entry. It is not valid text, so a build that
/// reads an entry as a bare folder name refuses the location rather than misread
/// the entry, and never takes a copy's folder for one nothing names.
const COPIES_MARKER: u8 = 0xFF;

/// A registry entry: the copies of one dataset. A copy per definition (#16252)
/// adds copies here, each keyed by its definition's id; this build writes and
/// serves one. Numbered fields are a persistent contract.
#[derive(Clone, PartialEq, Message)]
struct RegisteredDataset {
    #[prost(message, repeated, tag = "1")]
    copies: Vec<RegisteredCopy>,
}

#[derive(Clone, PartialEq, Message)]
struct RegisteredCopy {
    /// The copy's folder under `datasets/`.
    #[prost(string, tag = "1")]
    folder: String,
    /// [`DatasetDefinition::id`] of the definition the copy was built from; empty
    /// for a copy no Spicepod defines.
    #[prost(bytes = "vec", tag = "2")]
    definition: Vec<u8>,
}

/// The registry entry for a dataset with one copy, in `folder`.
fn registry_entry(folder: &str, definition: Option<&DatasetDefinition>) -> Vec<u8> {
    let entry = RegisteredDataset {
        copies: vec![RegisteredCopy {
            folder: folder.to_string(),
            definition: definition.map(|d| d.id().to_vec()).unwrap_or_default(),
        }],
    };
    let mut bytes = vec![COPIES_MARKER];
    bytes.extend(entry.encode_to_vec());
    bytes
}

/// Every copy's folder that the registry entry `value` of `dataset` names.
pub(super) fn registered_folders(dataset: &str, value: &[u8]) -> CatalogResult<Vec<String>> {
    let Some((&COPIES_MARKER, encoded)) = value.split_first() else {
        return Err(invalid(format!(
            "{} has a registry entry this version of Spice cannot read",
            subject(dataset)
        )));
    };
    let entry = RegisteredDataset::decode(encoded).map_err(|error| {
        invalid(format!(
            "{} has a registry entry this version of Spice cannot read: {error}",
            subject(dataset)
        ))
    })?;
    Ok(entry.copies.into_iter().map(|copy| copy.folder).collect())
}

/// The folder of the one copy of `dataset` this build serves.
fn registered_folder(dataset: &str, value: &[u8]) -> CatalogResult<String> {
    let mut folders = registered_folders(dataset, value)?;
    match folders.len() {
        1 => Ok(folders.remove(0)),
        copies => Err(invalid(format!(
            "{} has {copies} copies in the state location, one per definition, which this version of Spice does not serve. Upgrade Spice to serve it.",
            subject(dataset)
        ))),
    }
}

/// The name registry and every dataset's log.
pub struct ObjectNativeCatalog {
    pub(super) store: Arc<dyn ObjectStore>,
    /// The location's store as the data files of datasets in the location use
    /// it: the same bucket, its requests measured apart from the logs'.
    data_store: Option<Arc<dyn ObjectStore>>,
    pub(super) config: NativeCatalogConfig,
    /// The name registry's log, at the catalog's prefix. It also holds tables
    /// created before datasets had logs of their own, and positions whose key
    /// names no dataset.
    pub(super) registry: Arc<Domain>,
    /// The registry's prefix, and `datasets/` and `transactions/` beside it.
    pub(super) prefix: Path,
    pub(super) datasets: Path,
    pub(super) transactions: Path,
    /// Shared with each partition log's [`RouteHook`].
    routes: Arc<RwLock<Routes>>,
    /// Child names registered durably in the parent, including logs not created yet.
    partition_folders: RwLock<HashMap<String, PartitionEntry>>,
    /// The partitions of each dataset assigned to this instance
    /// ([`Self::hold_partitions`]), by their values: under a writer lease it
    /// writes these partitions' logs, and only these.
    held: parking_lot::Mutex<HashMap<String, BTreeSet<Vec<String>>>>,
    first_held: parking_lot::Mutex<HashMap<String, BTreeSet<Vec<String>>>>,
    /// Datasets that cannot load, with the reason: a dataset whose partition
    /// logs cannot be routed fails alone, not the whole catalog.
    unloadable: RwLock<HashMap<String, String>>,
    /// [`Self::location_id`], once read: it never changes after it is recorded.
    location_id: std::sync::OnceLock<String>,
    /// The write units and their leases, under [`super::Access::Leased`].
    units: Option<Arc<super::unit::Units>>,
    /// Serializes creating and dropping datasets, and deleting a dropped
    /// dataset's folder.
    pub(super) ddl: Arc<tokio::sync::Mutex<()>>,
    /// Folders of datasets dropped in this process whose deletion is pending.
    pub(super) dropping: Arc<parking_lot::Mutex<HashSet<String>>>,
    /// Restore-point and export holds on each table's deletions, by table id.
    deletion_holds: parking_lot::Mutex<HashMap<String, Vec<TableDeletionHolds>>>,
    /// The URL of the folder `datasets/` is in, when the catalog was opened at a
    /// location URL: a dataset's data path under it is recorded relative to it
    /// and resolved against it on every read, so a copy of the location opened
    /// at another URL reads its own data.
    anchor: Option<Arc<str>>,
    /// How each dataset's partition logs are read at one snapshot, by the
    /// dataset's folder ([`super::views`]).
    pub(super) partition_views:
        parking_lot::Mutex<HashMap<String, Arc<super::views::PartitionView>>>,
    /// The state location the catalog was opened at, as messages name it.
    location: Option<Arc<str>>,
}

/// A partition registered with its own log.
#[derive(Clone, Debug)]
struct PartitionEntry {
    /// Its log's folder under `datasets/`.
    folder: String,
    /// The dataset it is a partition of.
    dataset: String,
    values: Vec<String>,
    /// How it is named in what Spice reports ([`super::partition_label`]).
    label: String,
}

/// Which log holds each table.
#[derive(Default)]
struct Routes {
    by_name: HashMap<String, Arc<Domain>>,
    by_table: HashMap<String, Arc<Domain>>,
    /// The names a partition's child table may take, each routed to its
    /// parent's log in the dataset-log shape.
    children: HashMap<String, Arc<Domain>>,
    /// Each dataset's own log, by dataset name.
    datasets: HashMap<String, Arc<Domain>>,
    partitions: HashMap<String, Arc<Domain>>,
}

impl Routes {
    /// Route every table of `domain` to it, replacing what was routed there.
    fn refresh(&mut self, domain: &Arc<Domain>, tables: Vec<(String, String, Vec<String>)>) {
        self.by_name
            .retain(|_, routed| !Arc::ptr_eq(routed, domain));
        self.by_table
            .retain(|_, routed| !Arc::ptr_eq(routed, domain));
        self.children
            .retain(|_, routed| !Arc::ptr_eq(routed, domain));
        for (id, name, children) in tables {
            for child in children {
                self.children.insert(child, Arc::clone(domain));
            }
            self.by_table.insert(id, Arc::clone(domain));
            self.by_name.insert(name, Arc::clone(domain));
        }
    }
}

/// A log's tables as [`Routes::refresh`] takes them: each table's id, its
/// name, and the names its partitions' child tables may take.
type TableRoutes = Vec<(String, String, Vec<String>)>;

/// Routes a partition log's tables to it each time its state changes
/// ([`super::slot::StateSlot::routes`]). A partition log is opened, as a
/// replica, as soon as its head exists, and the instance that creates the
/// partition commits its child table only after it creates the head; the log
/// also changes whole when this instance takes it over, steps down, or reads it
/// again after being fenced. Each of those publishes a new state, so the names
/// the catalog resolves follow what the log holds, whichever way it changed.
pub(super) struct RouteHook {
    routes: std::sync::Weak<RwLock<Routes>>,
    domain: std::sync::Weak<Domain>,
    /// What this hook last routed, so a state that changed only rows routes
    /// nothing.
    last: parking_lot::Mutex<Option<TableRoutes>>,
}

impl RouteHook {
    fn new(routes: &Arc<RwLock<Routes>>, domain: &Arc<Domain>) -> Self {
        Self {
            routes: Arc::downgrade(routes),
            domain: Arc::downgrade(domain),
            last: parking_lot::Mutex::new(None),
        }
    }

    /// Route `inner`'s tables, called while its lease is held, so routes are
    /// written in the order the log's states are.
    pub(super) fn route(&self, inner: &super::Inner) {
        self.route_tables(inner.table_routes());
    }

    fn route_tables(&self, tables: TableRoutes) {
        let mut last = self.last.lock();
        if last.as_ref() == Some(&tables) {
            return;
        }
        let (Some(shared), Some(domain)) = (self.routes.upgrade(), self.domain.upgrade()) else {
            return;
        };
        let mut routes = shared.write();
        // A log no longer open here (its dataset dropped) is routed no more.
        if routes
            .partitions
            .get(&domain.folder)
            .is_some_and(|open| Arc::ptr_eq(open, &domain))
        {
            routes.refresh(&domain, tables.clone());
            *last = Some(tables);
        }
    }
}

/// `prefix`'s siblings: the folders beside the registry.
fn sibling(prefix: &Path, name: &str) -> Path {
    let mut parts: Vec<_> = prefix.parts().collect();
    parts.pop();
    Path::from_iter(parts).join(name)
}

/// The write units of a catalog at `prefix` opened with `config`: `None`
/// unless a writer lease decides which instance writes each log.
fn units_for(
    store: &Arc<dyn ObjectStore>,
    prefix: &Path,
    config: NativeCatalogConfig,
    groups: super::WriteUnits,
) -> Option<Arc<super::unit::Units>> {
    match config.access {
        super::Access::Leased(settings) => Some(super::unit::Units::new(
            Arc::clone(store),
            sibling(prefix, "leases"),
            settings,
            groups,
        )),
        super::Access::Writer | super::Access::Replica => None,
    }
}

/// A folder name a person browsing the bucket can match to its dataset.
fn slug(name: &str) -> String {
    let slug: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .take(40)
        .collect();
    if slug.is_empty() {
        "dataset".to_string()
    } else {
        slug
    }
}

/// Delete every object under `prefix`.
pub(super) async fn delete_under(store: &Arc<dyn ObjectStore>, prefix: &Path) -> CatalogResult<()> {
    let locations = store
        .list(Some(prefix))
        .map_ok(|meta| meta.location)
        .boxed();
    store
        .delete_stream(locations)
        .try_collect::<Vec<_>>()
        .await
        .map_err(invalid)?;
    Ok(())
}

/// The prefix of the log that holds `dataset` in the catalog at `prefix`, read
/// from storage alone, for tools and tests that read a dataset's log directly.
/// # Errors
/// Returns an error when the registry cannot be read.
pub async fn dataset_log_at(
    store: Arc<dyn ObjectStore>,
    prefix: &Path,
    dataset: &str,
) -> CatalogResult<Option<Path>> {
    let (_, opened) = object_store_occ::headlog::Reader::open(store, prefix.clone())
        .await
        .map_err(invalid)?;
    let state = super::replay_state(opened)?.state;
    state
        .positions
        .get(&(REGISTRY.to_string(), dataset.to_string()))
        .map(|entry| {
            let folder = registered_folder(dataset, entry)?;
            Ok(sibling(prefix, "datasets").join(folder.as_str()))
        })
        .transpose()
}

impl ObjectNativeCatalog {
    /// Create an empty catalog at a new prefix.
    /// # Errors
    /// Returns an error when conditional writes are unsupported or the prefix exists.
    pub async fn create(store: Arc<dyn ObjectStore>, prefix: Path) -> CatalogResult<Self> {
        Self::create_with_config(store, prefix, NativeCatalogConfig::default()).await
    }

    /// [`Self::create`] with explicit head-log tuning.
    /// # Errors
    /// Returns an error when conditional writes are unsupported or the prefix exists.
    pub async fn create_with_config(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
    ) -> CatalogResult<Self> {
        Self::create_at(store, prefix, config, None, super::WriteUnits::default()).await
    }

    /// Open the catalog kept in a local directory, creating it on first use. The
    /// directory is an fsync'd object store with conditional writes.
    /// # Errors
    /// Returns an error when the directory cannot be used or the history is invalid.
    pub async fn open_or_create_local(directory: &std::path::Path) -> CatalogResult<Self> {
        tokio::fs::create_dir_all(directory)
            .await
            .map_err(invalid)?;
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store_occ::LocalConditionalPut::new_durable(directory).map_err(invalid)?,
        );
        Self::open_or_create_at(
            store,
            Path::from("catalog"),
            &directory.display().to_string(),
        )
        .await
    }

    /// Open the catalog at `prefix` in `store`, creating it on first use.
    /// `location` names where it is, for the startup log. When `location` is the
    /// URL of the folder `prefix` is in (`s3://bucket/state/cayenne/v1` for
    /// `state/cayenne/v1/catalog`), a dataset's data path under it is recorded
    /// relative to it, so a copy of the location opened at another URL serves
    /// the same rows from its own objects.
    /// # Errors
    /// Returns an error when the store cannot be used or the history is invalid.
    pub async fn open_or_create_at(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        location: &str,
    ) -> CatalogResult<Self> {
        Self::open_or_create_at_with_config(store, prefix, location, NativeCatalogConfig::default())
            .await
    }

    /// Replay committed records, then fence the previous writers with the next lease.
    /// # Errors
    /// Returns an error on invalid history, takeover conflict, or storage failure.
    pub async fn open(store: Arc<dyn ObjectStore>, prefix: Path) -> CatalogResult<Self> {
        Self::open_with_config(store, prefix, NativeCatalogConfig::default()).await
    }

    /// [`Self::open`] with explicit head-log tuning.
    /// # Errors
    /// Returns an error on invalid history, takeover conflict, or storage failure.
    pub async fn open_with_config(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
    ) -> CatalogResult<Self> {
        Self::open_at(store, prefix, config, None, super::WriteUnits::default()).await
    }

    /// Open the log of every dataset the registry names, route each table to its
    /// log, and resolve every transaction a crash left prepared.
    async fn assemble(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        registry: Domain,
        anchor: Option<Arc<str>>,
        units: Option<Arc<super::unit::Units>>,
    ) -> CatalogResult<Self> {
        let datasets = sibling(&prefix, "datasets");
        let transactions = sibling(&prefix, "transactions");
        let registry = Arc::new(registry);
        registry.join_unit().await;
        let mut routes = Routes::default();
        routes.refresh(&registry, registry.tables().await);
        let entries = registry.positions_under(REGISTRY).await;
        let opened = futures::future::try_join_all(entries.into_iter().map(|(name, folder)| {
            let store = Arc::clone(&store);
            let datasets = datasets.clone();
            let anchor = anchor.clone();
            let units = units.clone();
            async move {
                let folder = registered_folder(&name, &folder)?;
                let prefix = datasets.join(folder.as_str());
                match store.head(&prefix.clone().join("head")).await {
                    Ok(_) => {}
                    // Registered, then the process stopped before its log was created.
                    Err(object_store::Error::NotFound { .. }) => return Ok((name, None)),
                    Err(error) => return Err(invalid(error)),
                }
                let mut domain = Domain::open_with_config(
                    store,
                    prefix,
                    config,
                    config.commit_each_change,
                    anchor,
                    &name,
                    units.as_ref(),
                )
                .await?;
                domain.folder = folder;
                Ok::<_, CatalogError>((name, Some(domain)))
            }
        }))
        .await?;
        let mut stale = Vec::new();
        for (name, domain) in opened {
            let Some(domain) = domain else {
                stale.push(position(REGISTRY, &name, None));
                continue;
            };
            let domain = Arc::new(domain);
            domain.join_unit().await;
            routes.refresh(&domain, domain.tables().await);
            routes.datasets.insert(name, domain);
        }
        if let Some(units) = &units
            && config.balance_writers
        {
            units.balance_while_open();
        }
        // Only the instance that writes the registry removes its stale entries.
        if registry.data_writes.allows() {
            registry.commit_actions(stale).await?;
        }
        let catalog = Self {
            store,
            data_store: None,
            config,
            registry,
            prefix,
            datasets,
            transactions,
            routes: Arc::new(RwLock::new(routes)),
            partition_folders: RwLock::new(HashMap::new()),
            held: parking_lot::Mutex::new(HashMap::new()),
            first_held: parking_lot::Mutex::new(HashMap::new()),
            unloadable: RwLock::new(HashMap::new()),
            location_id: std::sync::OnceLock::new(),
            units,
            ddl: Arc::new(tokio::sync::Mutex::new(())),
            dropping: Arc::new(parking_lot::Mutex::new(HashSet::new())),
            deletion_holds: parking_lot::Mutex::new(HashMap::new()),
            anchor,
            partition_views: parking_lot::Mutex::new(HashMap::new()),
            location: None,
        };
        if config.load_partition_logs {
            catalog.open_partition_logs().await?;
        }
        catalog.recover().await?;
        // What a replica serves of each dataset's partitions is whole from
        // its first read: what a crash left prepared shows from its decision.
        if catalog.config.access != super::Access::Writer {
            catalog.resolve_every_partition().await?;
        }
        catalog.reclaim().await?;
        Ok(catalog)
    }

    /// The number of datasets with their own log, of tables, and of commits
    /// replayed after the checkpoints.
    fn summary(&self) -> (usize, usize, usize) {
        let routes = self.routes.read();
        let replayed = routes
            .datasets
            .values()
            .chain(routes.partitions.values())
            .map(|domain| domain.opened.replayed)
            .sum::<usize>()
            + self.registry.opened.replayed;
        (routes.datasets.len(), routes.by_table.len(), replayed)
    }

    /// The prefix of the log that holds `dataset`, for tools and tests that read
    /// a dataset's log directly.
    #[must_use]
    pub fn dataset_log(&self, dataset: &str) -> Option<Path> {
        self.routes
            .read()
            .datasets
            .get(dataset)
            .map(|domain| self.log_prefix(&domain.folder))
    }

    /// Route every table of `domain`, and the child tables its partitions name,
    /// to it again.
    pub(super) async fn refresh_routes(&self, domain: &Arc<Domain>) {
        // Under the log's lease, so a change of the log's tables published
        // meanwhile is not overwritten with the older list.
        let inner = domain.inner.take().await;
        let tables = inner.table_routes();
        match domain.inner.routes.get() {
            Some(hook) => hook.route_tables(tables),
            None => self.routes.write().refresh(domain, tables),
        }
        drop(inner);
    }

    /// Create child table `name` of a registered partition whose open log
    /// lacks it, when this instance holds the partition and writes its log.
    /// Returns whether it tried.
    pub(super) async fn complete_partition_child(&self, name: &str) -> CatalogResult<bool> {
        let Some(entry) = self.partition_folders.read().get(name).cloned() else {
            return Ok(false);
        };
        let Some(domain) = self.routes.read().partitions.get(&entry.folder).cloned() else {
            return Ok(false);
        };
        if !self.completes(&entry.dataset, &entry.values)
            || domain.writer_generation().await.is_none()
        {
            return Ok(false);
        }
        let Some(parent) = self.routes.read().datasets.get(&entry.dataset).cloned() else {
            return Ok(false);
        };
        let _ddl = self.ddl.lock().await;
        self.open_partitions_of(&parent).await?;
        Ok(true)
    }

    /// The partition log open here that holds child table `name` once it is
    /// committed, while no table of that name is routed: the log was opened
    /// before the instance creating the partition committed the child.
    pub(super) fn unrouted_partition_log(&self, name: &str) -> Option<Arc<Domain>> {
        let folder = self.partition_folders.read().get(name)?.folder.clone();
        let routes = self.routes.read();
        if routes.by_name.contains_key(name) {
            return None;
        }
        routes.partitions.get(&folder).cloned()
    }

    pub(super) fn for_table(&self, table_id: &str) -> Arc<Domain> {
        self.routes
            .read()
            .by_table
            .get(table_id)
            .map_or_else(|| Arc::clone(&self.registry), Arc::clone)
    }

    pub(super) fn for_name(&self, name: &str) -> Arc<Domain> {
        self.routes
            .read()
            .by_name
            .get(name)
            .map_or_else(|| Arc::clone(&self.registry), Arc::clone)
    }

    /// The log of the dataset a bookkeeping key names (`<store>/<dataset>`); the
    /// registry's when it names none.
    fn for_key(&self, key: &str) -> Arc<Domain> {
        key.split_once('/').map_or_else(
            || Arc::clone(&self.registry),
            |(_, dataset)| self.for_name(dataset),
        )
    }

    /// Make partition data durable before accepting a position on its parent.
    /// A failed or cancelled drain leaves no new parent position buffered for
    /// an independent parent flush (registration or lease handover) to publish.
    async fn position_domain(&self, key: &str) -> CatalogResult<Arc<Domain>> {
        let domain = self.for_key(key);
        self.flush_partitions_of(&domain).await?;
        Ok(domain)
    }

    pub(super) async fn flush_partitions_of(&self, parent: &Arc<Domain>) -> CatalogResult<()> {
        let prefix = format!("{}/partitions/", parent.folder);
        for domain in self.partition_domains() {
            if domain.folder.starts_with(&prefix) {
                domain.commit_pending().await?;
            }
        }
        Ok(())
    }

    /// Every partition log this instance opened.
    pub(super) fn partition_domains(&self) -> Vec<Arc<Domain>> {
        self.routes.read().partitions.values().cloned().collect()
    }

    /// Whether `domain` is a dataset's own log.
    pub(super) fn is_dataset_log(&self, domain: &Arc<Domain>) -> bool {
        self.routes
            .read()
            .datasets
            .values()
            .any(|dataset| Arc::ptr_eq(dataset, domain))
    }

    /// The registry and every dataset's log.
    pub(super) fn domains(&self) -> Vec<Arc<Domain>> {
        let routes = self.routes.read();
        std::iter::once(Arc::clone(&self.registry))
            .chain(routes.datasets.values().cloned())
            .chain(routes.partitions.values().cloned())
            .collect()
    }

    /// Run `operation` on every log at once, and return the first error.
    pub(super) async fn on_every_log<F, Fut, T>(&self, operation: F) -> CatalogResult<Vec<T>>
    where
        F: Fn(Arc<Domain>) -> Fut,
        Fut: std::future::Future<Output = CatalogResult<T>>,
    {
        futures::future::join_all(self.domains().into_iter().map(operation))
            .await
            .into_iter()
            .collect()
    }

    /// A new dataset gets a log of its own. Registered children use the
    /// dataset's recorded shape to select their log.
    pub(super) async fn create_dataset(
        &self,
        options: CreateTableOptions,
        shape: proto::LogShape,
    ) -> CatalogResult<String> {
        let name = options.table_name.clone();
        // Another instance writes the registry: it creates the dataset when it
        // loads it, and this instance opens what it created.
        let known_name = {
            let routes = self.routes.read();
            routes.by_name.contains_key(&name) || routes.children.contains_key(&name)
        };
        if !self.registry.data_writes.allows() && !known_name {
            self.wait_for_registration(&name).await?;
        }
        let (existing, parent) = {
            let routes = self.routes.read();
            (
                routes.by_name.get(&name).cloned(),
                routes.children.get(&name).cloned(),
            )
        };
        let partition = self.partition_folders.read().get(&name).cloned();
        if let Some(message) = self
            .unloadable
            .read()
            .get(partition.as_ref().map_or(&name, |entry| &entry.dataset))
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: message.clone(),
            });
        }
        if let Some(entry) = partition {
            return self.create_partition_table(options, &entry).await;
        }
        let has_existing = existing.is_some();
        if let Some(domain) = existing.or(parent) {
            let own = self
                .routes
                .read()
                .datasets
                .get(&name)
                .is_some_and(|own| Arc::ptr_eq(own, &domain));
            if own {
                self.serve_only_its_definition(
                    &name,
                    &domain,
                    options.vortex_config.definition.as_deref(),
                )
                .await?;
            }
            if has_existing {
                self.check_shape(&domain, &name, shape).await?;
            }
            let id = domain.create_table(options).await?;
            self.refresh_routes(&domain).await;
            return Ok(id);
        }
        // A dataset whose data files go in the location names its folder in its
        // table path (`<datasets>/<folder>/data`, see [`new_dataset_folder`]), so the
        // files and the log share one folder and a drop reclaims both.
        let folder = self
            .folder_named_by(&name, &options.base_path)
            .unwrap_or_else(|| new_dataset_folder(&name));
        let mut domain = Domain::create_with_config(
            Arc::clone(&self.store),
            self.log_prefix(folder.as_str()),
            self.config,
            self.config.commit_each_change,
            self.anchor.clone(),
            &name,
            self.units.as_ref(),
        )
        .await?;
        domain.folder.clone_from(&folder);
        let domain = Arc::new(domain);
        domain.join_unit().await;
        let definition = options.vortex_config.definition.clone();
        // While another dataset on its consumer is refused its copy here, the
        // new log is created under its own lease, then followed as a replica.
        let alone = domain.write_alone().await?;
        let created = async {
            let id = domain
                .create_identified_with_shape(
                    options,
                    uuid::Uuid::now_v7().to_string(),
                    uuid::Uuid::now_v7().to_string(),
                    shape,
                )
                .await?;
            // The dataset's bookkeeping kept while it had no log moves to its log,
            // which commits before the registry names it: a crash between leaves a
            // log nothing names and the values where they were.
            let moved = self.registry.positions_of(&name).await;
            // The copy records the definition it is built from in the same commit.
            domain
                .commit_actions(
                    moved
                        .iter()
                        .map(|((source, partition), value)| {
                            position(source, partition, Some(value.clone()))
                        })
                        .chain(definition.as_deref().map(|definition| {
                            position(
                                DEFINITION_KEY,
                                "",
                                Some(definition.record().encode_to_vec()),
                            )
                        }))
                        .collect(),
                )
                .await?;
            domain.commit_pending().await?;
            Ok::<_, CatalogError>((id, moved))
        }
        .await;
        if alone {
            domain.end_alone().await;
        }
        let (id, moved) = created?;
        let mut register = vec![position(
            REGISTRY,
            &name,
            Some(registry_entry(&folder, definition.as_deref())),
        )];
        register.extend(
            moved
                .iter()
                .map(|((source, partition), _)| position(source, partition, None)),
        );
        self.registry.commit_actions(register).await?;
        // Under the log's lease, as [`Self::refresh_routes`].
        let inner = domain.inner.take().await;
        let tables = inner.table_routes();
        let mut routes = self.routes.write();
        routes.refresh(&domain, tables);
        routes.datasets.insert(name, Arc::clone(&domain));
        drop(routes);
        drop(inner);
        Ok(id)
    }

    /// Serve the copy of `name` in `domain` only when it was built from `requested`.
    /// A copy built from another definition, another Spicepod's or an earlier one of
    /// this Spicepod's, holds that definition's rows: serving it would return them,
    /// and writing it would mix this definition's rows into them. So the instance
    /// fails the dataset, and stops taking the copy's writer lease, so the instance
    /// whose definition matches keeps writing it. The app name is recorded and
    /// reported, never compared: a renamed app keeps its copies.
    async fn serve_only_its_definition(
        &self,
        name: &str,
        domain: &Arc<Domain>,
        requested: Option<&DatasetDefinition>,
    ) -> CatalogResult<()> {
        let Some(requested) = requested else {
            return Ok(());
        };
        // Every copy built for a Spicepod records its definition before the
        // registry names it, so one with none was built with no definition (by
        // DDL): its source cannot be known, and a Spicepod's dataset is refused it.
        let changes = match domain.sidecar_value(DEFINITION_KEY).await? {
            None => vec!["the copy records no definition".to_string()],
            Some(stored) => {
                let stored = DefinitionRecord::decode_stored(&stored).map_err(|reason| {
                    invalid(format!("{} cannot be opened: {reason}", subject(name)))
                })?;
                let changes = stored.changes(requested);
                if changes.is_empty() {
                    domain.accept_lease();
                    if !stored.app.is_empty() && stored.app != requested.app() {
                        tracing::info!(
                            "{}",
                            super::app_changed_message(
                                name,
                                &stored.app,
                                &self.location(),
                                requested.app()
                            )
                        );
                    }
                    // The same definition, under another app name or with a
                    // setting written another way that reads the same value:
                    // recorded as it is now, so a later change is named against
                    // the current Spicepod.
                    if stored != requested.record() {
                        self.record_definition(name, domain, requested).await;
                    }
                    return Ok(());
                }
                changes
            }
        };
        domain.decline_lease().await;
        Err(CatalogError::DefinitionChanged {
            table_name: name.to_string(),
            location: self.location(),
            changes: changes.join(", "),
        })
    }

    /// Record `definition`, with its app, as the one `name`'s copy was built from,
    /// when this instance writes the copy; a replica records nothing.
    async fn record_definition(&self, name: &str, domain: &Domain, definition: &DatasetDefinition) {
        if !domain.data_writes.allows() {
            return;
        }
        if let Err(error) = domain
            .set_sidecar_value(DEFINITION_KEY, Some(definition.record().encode_to_vec()))
            .await
        {
            tracing::warn!(
                "{} could not record that app '{}' now uses its copy, so its next load compares with, and reports, the copy's previous record again. Cause: {error}",
                subject(name),
                definition.app()
            );
        }
    }

    /// The state location, as messages name it.
    fn location(&self) -> String {
        self.location
            .as_deref()
            .or(self.anchor.as_deref())
            .map_or_else(|| self.prefix.to_string(), str::to_string)
    }

    /// Dropping a dataset removes its name from the registry, which ends its
    /// log, and forgets its bookkeeping (load record, append cursor and every
    /// source position) in the same commit: the next dataset created under the
    /// name starts empty, so its source must not resume from where this one
    /// stopped. Values the registry holds for the name while no log has it are
    /// forgotten with them.
    pub(super) async fn drop_dataset(&self, name: &str) -> CatalogResult<bool> {
        let (domain, own) = {
            let routes = self.routes.read();
            (
                routes.by_name.get(name).cloned(),
                routes.datasets.get(name).cloned(),
            )
        };
        let Some(domain) = domain else {
            return self.registry.drop_table(name).await;
        };
        domain.reclaim_declined_lease().await;
        // A drop replaces this dataset's copy alone, under its own lease, even
        // while another dataset on its consumer keeps the consumer declined.
        let alone = domain.write_alone().await?;
        let mut table_ids: Vec<String> = domain
            .tables()
            .await
            .into_iter()
            .map(|(id, _, _)| id)
            .collect();
        let partition_prefix = format!("{}/partitions/", domain.folder);
        let partition_domains: Vec<_> = self
            .routes
            .read()
            .partitions
            .iter()
            .filter(|(folder, _)| folder.starts_with(&partition_prefix))
            .map(|(_, domain)| Arc::clone(domain))
            .collect();
        for partition in &partition_domains {
            table_ids.extend(partition.tables().await.into_iter().map(|(id, _, _)| id));
        }
        let dropped = domain.drop_table(name).await;
        if alone {
            // Followed as a replica before the lease is handed back, so a log
            // the registry still names after a failed commit below is
            // written by no instance that holds no lease.
            domain.end_alone().await;
        }
        let dropped = dropped?;
        if own.is_some_and(|own| Arc::ptr_eq(&own, &domain)) {
            // Written before the registry forgets the name, so a log no name
            // refers to either has this marker or was never named.
            self.store
                .put(
                    &self
                        .datasets
                        .clone()
                        .join(domain.folder.as_str())
                        .join(DROPPED),
                    PutPayload::new(),
                )
                .await
                .map_err(invalid)?;
            let mut unregister = vec![position(REGISTRY, name, None)];
            unregister.extend(
                self.registry
                    .positions_of(name)
                    .await
                    .into_iter()
                    .map(|((source, partition), _)| position(&source, &partition, None)),
            );
            self.registry.commit_actions(unregister).await?;
            {
                let mut routes = self.routes.write();
                routes.refresh(&domain, Vec::new());
                routes.datasets.remove(name);
                for partition in &partition_domains {
                    routes.refresh(partition, Vec::new());
                }
                routes
                    .partitions
                    .retain(|folder, _| !folder.starts_with(&partition_prefix));
                self.partition_folders
                    .write()
                    .retain(|_, entry| !entry.folder.starts_with(&partition_prefix));
                self.held.lock().remove(name);
                self.first_held.lock().remove(name);
            }
            let readers: Vec<TableDeletionHolds> = {
                let mut registered = self.deletion_holds.lock();
                table_ids
                    .iter()
                    .filter_map(|id| registered.remove(id))
                    .flatten()
                    .collect()
            };
            self.reclaim_dropped_folder(name, &domain.folder, readers);
            return Ok(dropped);
        }
        self.refresh_routes(&domain).await;
        Ok(dropped)
    }

    /// The runtime's bookkeeping value under `key` (a CDC position, a dataset
    /// checkpoint), kept in the log of the dataset it names.
    /// # Errors
    /// Returns an error when the catalog must be reopened.
    pub async fn sidecar_value(&self, key: &str) -> CatalogResult<Option<Vec<u8>>> {
        self.for_key(key).sidecar_value(key).await
    }

    /// The bookkeeping value under `key`, recording `make()` first when there
    /// is none and this instance writes the log that holds it, so concurrent
    /// callers all get the one value recorded first. `None` on a replica while
    /// the writer has recorded none.
    /// # Errors
    /// Returns an error when the catalog must be reopened, or the commit is
    /// not accepted.
    pub async fn sidecar_value_or_record(
        &self,
        key: &str,
        make: impl FnOnce() -> Vec<u8>,
    ) -> CatalogResult<Option<Vec<u8>>> {
        self.for_key(key).sidecar_value_or_record(key, make).await
    }

    /// The counters kept under `key` by [`Self::advance_sidecar_counters`], by name.
    /// # Errors
    /// Returns an error when the catalog must be reopened.
    pub async fn sidecar_counters(&self, key: &str) -> CatalogResult<Vec<(String, i64)>> {
        self.for_key(key).sidecar_counters(key).await
    }

    /// Move each named counter under `key` up to its given value, keeping the
    /// larger of the stored and given values, in one commit (or in the enclosing
    /// deferred record). Names must not be empty: the empty name is the value of
    /// [`Self::set_sidecar_value`].
    /// # Errors
    /// Returns an error when a name is empty or the commit is not accepted.
    pub async fn advance_sidecar_counters(
        &self,
        key: &str,
        counters: &[(String, i64)],
    ) -> CatalogResult<()> {
        self.position_domain(key)
            .await?
            .set_sidecar_value_and_counters(key, ValueChange::Keep, counters)
            .await
    }

    /// [`Self::set_sidecar_value`] (when `value` is `Some`) and
    /// [`Self::advance_sidecar_counters`] in the same commit.
    /// # Errors
    /// Returns an error when a counter name is empty or the commit is not accepted.
    pub async fn set_sidecar_value_and_counters(
        &self,
        key: &str,
        value: Option<Option<Vec<u8>>>,
        counters: &[(String, i64)],
    ) -> CatalogResult<()> {
        let value = match value {
            None => ValueChange::Keep,
            Some(Some(value)) => ValueChange::Set(value),
            Some(None) => ValueChange::Remove,
        };
        self.position_domain(key)
            .await?
            .set_sidecar_value_and_counters(key, value, counters)
            .await
    }

    /// Set (`Some`) or remove (`None`) the bookkeeping value under `key`. Setting
    /// the value it already holds commits nothing.
    /// # Errors
    /// Returns an error when the commit is not accepted.
    pub async fn set_sidecar_value(&self, key: &str, value: Option<Vec<u8>>) -> CatalogResult<()> {
        self.position_domain(key)
            .await?
            .set_sidecar_value(key, value)
            .await
    }
}

/// A weak handle to a table's restore-point and export deletion hold.
#[derive(Clone, Debug)]
pub struct TableDeletionHolds {
    deletions: std::sync::Weak<tokio::sync::RwLock<()>>,
}

impl TableDeletionHolds {
    pub(crate) fn new(deletions: &Arc<tokio::sync::RwLock<()>>) -> Self {
        Self {
            deletions: Arc::downgrade(deletions),
        }
    }
    pub(super) fn held(&self) -> bool {
        self.deletions
            .upgrade()
            .is_some_and(|fence| fence.try_write().is_err())
    }
    fn gone(&self) -> bool {
        self.deletions.strong_count() == 0
    }
}

/// The URL of the folder holding the registry at `prefix` and `datasets/`, when
/// `location` is that folder's URL (`s3://bucket/state/cayenne/v1` for the
/// registry `state/cayenne/v1/catalog`).
fn location_anchor(location: &str, prefix: &Path) -> Option<Arc<str>> {
    let url = url::Url::parse(location).ok()?;
    if url.scheme() == "file" {
        return None;
    }
    let folder: Vec<_> = prefix.parts().collect();
    let folder = Path::from_iter(folder[..folder.len().checked_sub(1)?].iter().cloned());
    if object_key_of_url(&url).ok()? != folder {
        return None;
    }
    // Rebuilt from its keys, so a location that spells an escape differently
    // (`state%2Ddir`) is encoded as the data paths it is compared with are.
    let anchor = url_of_object_key(&url, &folder)?;
    Some(Arc::from(anchor.as_str().trim_end_matches('/')))
}

/// A new folder for dataset `name`: its slug and a fresh `UUIDv7`. A caller that
/// puts the dataset's data files in the location mints the folder first, so the
/// table path it creates the dataset with (`<datasets>/<folder>/data`) names it.
#[must_use]
pub fn new_dataset_folder(name: &str) -> String {
    format!("{}-{}", slug(name), uuid::Uuid::now_v7())
}

impl ObjectNativeCatalog {
    async fn create_at(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        anchor: Option<Arc<str>>,
        groups: super::WriteUnits,
    ) -> CatalogResult<Self> {
        let units = units_for(&store, &prefix, config, groups);
        let registry = Domain::create_with_config(
            Arc::clone(&store),
            prefix.clone(),
            config,
            true,
            anchor.clone(),
            "",
            units.as_ref(),
        )
        .await?;
        Self::assemble(store, prefix, config, registry, anchor, units).await
    }
    /// [`Self::open_or_create_at`] with explicit head-log tuning.
    /// # Errors
    /// Returns an error when the store cannot be used or the history is invalid.
    pub async fn open_or_create_at_with_config(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        location: &str,
        config: NativeCatalogConfig,
    ) -> CatalogResult<Self> {
        Self::open_or_create_at_with_units(
            store,
            prefix,
            location,
            config,
            super::WriteUnits::default(),
        )
        .await
    }
    /// [`Self::open_or_create_at_with_config`], with the datasets that share a
    /// change source's consumer, so one writer lease holds each group.
    /// # Errors
    /// Returns an error when the store cannot be used or the history is invalid.
    pub async fn open_or_create_at_with_units(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        location: &str,
        config: NativeCatalogConfig,
        groups: super::WriteUnits,
    ) -> CatalogResult<Self> {
        let anchor = location_anchor(location, &prefix);
        let (mut catalog, verb) = match store.head(&prefix.clone().join("head")).await {
            Ok(_) => (
                Self::open_at(store, prefix, config, anchor, groups).await?,
                "Opened",
            ),
            Err(object_store::Error::NotFound { .. }) => {
                match Self::create_at(
                    Arc::clone(&store),
                    prefix.clone(),
                    config,
                    anchor.clone(),
                    groups.clone(),
                )
                .await
                {
                    Ok(created) => (created, "Created"),
                    // Another instance created the metastore since the head
                    // was read (or this create landed with its answer lost):
                    // open the one that exists.
                    Err(error) => match store.head(&prefix.clone().join("head")).await {
                        Ok(_) => (
                            Self::open_at(store, prefix, config, anchor, groups).await?,
                            "Opened",
                        ),
                        Err(_) => return Err(error),
                    },
                }
            }
            Err(error) => return Err(invalid(error)),
        };
        catalog.location = Some(Arc::from(location.trim_end_matches('/')));
        let (datasets, tables, replayed) = catalog.summary();
        let OpenSummary { lease, .. } = catalog.registry.opened;
        tracing::info!(
            "{verb} the Cayenne object-native metastore at '{location}': {datasets} datasets with {tables} tables, plus {replayed} commits after their checkpoints, writing as lease {lease}"
        );
        // The instance that writes the registry records the location's identity
        // now, so the others can read it whether or not this one ever asks.
        if catalog.registry.data_writes.allows() {
            catalog.location_id().await?;
        }
        Ok(catalog)
    }
    async fn open_at(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        anchor: Option<Arc<str>>,
        groups: super::WriteUnits,
    ) -> CatalogResult<Self> {
        let units = units_for(&store, &prefix, config, groups);
        let registry = Domain::open_with_config(
            Arc::clone(&store),
            prefix.clone(),
            config,
            true,
            anchor.clone(),
            "",
            units.as_ref(),
        )
        .await?;
        Self::assemble(store, prefix, config, registry, anchor, units).await
    }
    /// The store the catalog's logs are in.
    #[must_use]
    pub fn store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.store)
    }
    /// Data files of datasets in the location go through `store`: the same
    /// location as [`Self::store`], measured as data rather than as the logs.
    #[must_use]
    pub fn with_data_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        self.data_store = Some(store);
        self
    }
    /// The store a dataset whose data files are in the location keeps them in,
    /// under [`Self::datasets_prefix`]: the one [`Self::with_data_store`] set,
    /// or else [`Self::store`].
    #[must_use]
    pub fn data_store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(self.data_store.as_ref().unwrap_or(&self.store))
    }
    /// Open the logs of datasets the registry names that this catalog has not
    /// opened yet: datasets another instance created since this one opened.
    async fn open_new_dataset_logs(&self) -> CatalogResult<()> {
        for (name, folder) in self.registry.positions_under(REGISTRY).await {
            if self.routes.read().datasets.contains_key(&name) {
                continue;
            }
            let folder = registered_folder(&name, &folder)?;
            let prefix = self.log_prefix(folder.as_str());
            match self.store.head(&prefix.clone().join("head")).await {
                Ok(_) => {}
                // Registered, and its log not created yet.
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(error) => return Err(invalid(error)),
            }
            let mut domain = Domain::open_with_config(
                Arc::clone(&self.store),
                prefix,
                self.config,
                self.config.commit_each_change,
                self.anchor.clone(),
                &name,
                self.units.as_ref(),
            )
            .await?;
            domain.folder = folder;
            let domain = Arc::new(domain);
            domain.join_unit().await;
            // Under the log's lease, as [`Self::refresh_routes`].
            let inner = domain.inner.take().await;
            let tables = inner.table_routes();
            let mut routes = self.routes.write();
            routes.refresh(&domain, tables);
            routes.datasets.insert(name, Arc::clone(&domain));
            drop(routes);
            drop(inner);
        }
        if self.config.load_partition_logs {
            self.open_partition_logs().await?;
        }
        Ok(())
    }

    /// Wait until the instance that writes the registry has registered dataset
    /// `name`, following the registry and opening the logs of the datasets it
    /// gains; or until this instance writes the registry itself, which then
    /// creates the dataset. Two instances started together on an empty location
    /// both load the dataset, and only the one writing the registry creates it.
    async fn wait_for_registration(&self, name: &str) -> CatalogResult<()> {
        let lease = match self.config.access {
            super::Access::Leased(settings) => settings.duration,
            super::Access::Writer | super::Access::Replica => {
                super::LeaseSettings::default().duration
            }
        };
        let deadline = tokio::time::Instant::now() + lease * 4;
        loop {
            if self.registry.data_writes.allows() {
                return Ok(());
            }
            self.registry.follow_commits("", 0).await?;
            self.open_new_dataset_logs().await?;
            if self.routes.read().by_name.contains_key(name) {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(invalid(format!(
                    "Dataset '{name}' (cayenne) is not in the shared state location yet, and another Spice instance writes the location, so this instance waits for that instance to create it rather than create a second copy. Load the dataset on the instance that writes the location, or retry once it has."
                )));
            }
            tokio::time::sleep((lease / 6).max(std::time::Duration::from_millis(50))).await;
        }
    }

    /// This location's identity: a UUID recorded once in the registry by the
    /// instance that writes it, the first time it is asked. Every instance on
    /// the location reads the same one, whatever URL or endpoint it reaches the
    /// location by, and another location never does, so a change source's
    /// consumer named for it is shared by exactly the instances that share the
    /// acceleration.
    ///
    /// # Errors
    ///
    /// Returns an error when the registry cannot be read or written, or on an
    /// instance that does not write the registry while the instance that does
    /// has not recorded the identity yet.
    pub async fn location_id(&self) -> CatalogResult<String> {
        if let Some(id) = self.location_id.get() {
            return Ok(id.clone());
        }
        let recorded = self
            .registry
            .sidecar_value_or_record(LOCATION_ID_KEY, || {
                uuid::Uuid::now_v7().to_string().into_bytes()
            })
            .await?;
        let Some(bytes) = recorded else {
            return Err(crate::catalog::CatalogError::InvalidOperationNoSource {
                message: "The state location has no identity yet: the Spice instance that writes it records one when it starts. Retry once that instance is running.".to_string(),
            });
        };
        let id = String::from_utf8(bytes).map_err(|error| {
            crate::catalog::CatalogError::InvalidOperationNoSource {
                message: format!("The state location's recorded identity is not text: {error}"),
            }
        })?;
        Ok(self.location_id.get_or_init(|| id).clone())
    }

    /// Follow whether this instance writes dataset `name`: `true` while it
    /// does, changing when another instance takes it over or this one does.
    /// `None` when no log holds the dataset.
    #[must_use]
    pub fn writer_watch(&self, name: &str) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.routes
            .read()
            .datasets
            .get(name)
            .map(|domain| domain.data_writes.watch())
    }

    /// Hand back every writer lease this instance holds, at a commit boundary,
    /// so other instances take its datasets over at once; nothing is acquired
    /// or renewed afterwards. For a graceful shutdown, before anything else
    /// stops.
    pub async fn release_writer_leases(&self) {
        if let Some(units) = &self.units {
            units.release_all().await;
        }
    }

    /// Follow which instance writes dataset `name`, by the identity its write
    /// unit's lease names: this instance's own while it writes the dataset.
    /// `None` for a dataset that is not open, or whose log has no writer
    /// lease; the value is `None` until the lease has been read, while it
    /// names no holder, and once this instance stops writing a dataset whose
    /// unit it declined.
    #[must_use]
    pub fn writer_identity(
        &self,
        name: &str,
    ) -> Option<tokio::sync::watch::Receiver<Option<Arc<str>>>> {
        self.routes
            .read()
            .datasets
            .get(name)
            .and_then(|domain| domain.writer_identity())
    }
    /// The prefix of the dataset folders (`…/cayenne/v1/datasets`) in [`Self::store`].
    #[must_use]
    pub fn datasets_prefix(&self) -> &Path {
        &self.datasets
    }
    /// The folder `base_path` names for a new dataset `name`, when it is a data path
    /// `…/<datasets>/<folder>/data` in this catalog's location whose folder is one
    /// [`new_dataset_folder`] makes for `name`.
    pub(super) fn folder_named_by(&self, name: &str, base_path: &str) -> Option<String> {
        let key = object_key_of_url(&url::Url::parse(base_path).ok()?).ok()?;
        let rest = key
            .as_ref()
            .strip_prefix(self.datasets.as_ref())?
            .strip_prefix('/')?;
        let folder = rest.strip_suffix("/data")?;
        let uuid = folder.strip_prefix(&format!("{}-", slug(name)))?;
        (!folder.contains('/') && uuid::Uuid::parse_str(uuid).is_ok()).then(|| folder.to_string())
    }
    /// Commit, on `dataset`'s log, a change its state refuses: the path a bug in
    /// this catalog's own checks would take. For tests of what a refused change
    /// does to the dataset.
    /// # Errors
    /// Returns the refusal.
    #[doc(hidden)]
    pub async fn commit_change_the_state_refuses(&self, dataset: &str) -> CatalogResult<()> {
        let domain = self.for_name(dataset);
        let table_id = domain
            .tables()
            .await
            .into_iter()
            .find(|(_, name, _)| name == dataset)
            .map(|(id, _, _)| id)
            .ok_or_else(|| CatalogError::TableNotFound {
                table_name: dataset.to_string(),
            })?;
        domain
            .commit_actions(vec![crate::metastore::actions::remove_groups(
                &table_id,
                proto::Select::Listed,
                &["not-a-registered-snapshot".to_string()],
                true,
            )])
            .await
    }
    /// Register the restore-point and export holds that delay folder deletion.
    pub fn register_deletion_holds(&self, table_id: &str, readers: TableDeletionHolds) {
        let mut registered = self.deletion_holds.lock();
        registered.retain(|_, tables| {
            tables.retain(|table| !table.gone());
            !tables.is_empty()
        });
        registered
            .entry(table_id.to_string())
            .or_default()
            .push(readers);
    }
    /// Whether `path`, a table's data path, is a dataset folder's data in this
    /// catalog's location: its files go with the dataset's folder when the dataset
    /// is dropped. `path` is either the absolute URL a read of the table returns
    /// (the state records it relative to the location and resolves it against the
    /// URL the catalog was opened at) or the relative form itself,
    /// `datasets/<folder>/data`.
    #[must_use]
    pub fn holds_data_at(&self, path: &str) -> bool {
        let Ok(url) = url::Url::parse(path) else {
            return path
                .trim_matches('/')
                .strip_prefix("datasets/")
                .and_then(|rest| rest.split_once('/'))
                .is_some_and(|(folder, rest)| {
                    !folder.is_empty() && (rest == "data" || rest.starts_with("data/"))
                });
        };
        let Ok(key) = object_key_of_url(&url) else {
            return false;
        };
        // Opened at a location URL: the data must be under that URL, not under
        // the same key prefix of another bucket. Both are compared as encoded
        // from their keys.
        if let Some(anchor) = self.anchor.as_deref()
            && !url_of_object_key(&url, &key).is_some_and(|canonical| {
                canonical
                    .as_str()
                    .strip_prefix(anchor)
                    .is_some_and(|rest| rest.starts_with('/'))
            })
        {
            return false;
        }
        // `<folder>/data[/…]` under the datasets prefix.
        key.prefix_match(&self.datasets).is_some_and(|mut rest| {
            rest.next().is_some() && rest.next().is_some_and(|part| part.as_ref() == "data")
        })
    }
}

impl ObjectNativeCatalog {
    /// Create or reopen a dataset with an explicit internal storage shape.
    /// # Errors
    /// Returns a structured error if its recorded shape differs or storage fails.
    pub async fn create_table_with_log_shape(
        &self,
        options: CreateTableOptions,
        shape: proto::LogShape,
    ) -> CatalogResult<String> {
        let name = options.table_name.clone();
        let id = {
            let _ddl = self.ddl.lock().await;
            self.create_dataset(options, shape).await?
        };
        self.settle_writer(&name).await;
        Ok(id)
    }

    /// Before dataset `name`'s table opens, wait for the unit this process
    /// writes it under to open its writes (see [`super::unit::UnitLease::settle`]).
    /// Called without the DDL lock, which the members it waits for are created
    /// under.
    pub(super) async fn settle_writer(&self, name: &str) {
        let domain = self.routes.read().datasets.get(name).cloned();
        if let Some(domain) = domain
            && let Some(unit) = &domain.unit
        {
            unit.settle(&domain).await;
        }
    }

    /// Check the stored shape without creating a dataset or waiting for registration.
    /// # Errors
    /// Returns the shape mismatch error when a registered dataset has another shape.
    pub async fn ensure_log_shape(
        &self,
        dataset: &str,
        shape: proto::LogShape,
    ) -> CatalogResult<()> {
        let domain = self.routes.read().datasets.get(dataset).cloned();
        if let Some(domain) = domain {
            self.check_shape(&domain, dataset, shape).await?;
        }
        Ok(())
    }

    async fn check_shape(
        &self,
        domain: &Domain,
        name: &str,
        requested: proto::LogShape,
    ) -> CatalogResult<()> {
        let inner = domain.inner.take().await;
        let table = inner
            .reader
            .state
            .tables
            .values()
            .find(|table| table.name == name)
            .ok_or_else(|| invalid("dataset table entry is missing"))?;
        let stored = proto::LogShape::try_from(table.log_shape).map_err(invalid)?;
        snafu::ensure!(
            stored == requested,
            crate::catalog::LogShapeMismatchSnafu {
                message: super::log_shape_mismatch_message(name, stored),
            }
        );
        Ok(())
    }

    /// The log folder registered for a partition, even before its head exists.
    #[must_use]
    pub fn partition_log(&self, dataset: &str, values: &[String]) -> Option<Path> {
        let names = crate::partition_naming::partition_child_candidate_names(dataset, values);
        let folders = self.partition_folders.read();
        names
            .iter()
            .find_map(|name| folders.get(name))
            .map(|entry| self.log_prefix(entry.folder.as_str()))
    }

    /// Resolve a folder containing path separators without encoding them as
    /// part of one object-store path segment.
    pub(super) fn log_prefix(&self, folder: &str) -> Path {
        Path::from(format!("{}/{folder}", self.datasets))
    }

    /// Recover registered partitions, completing an interrupted empty-log
    /// creation before partition discovery opens their child providers. A
    /// dataset whose partition cannot be read or whose partition's table name
    /// another dataset already uses is refused alone; other datasets open.
    /// Registry and shared transaction failures remain location-wide errors.
    pub(super) async fn open_partition_logs(&self) -> CatalogResult<()> {
        let parents: Vec<_> = self.routes.read().datasets.values().cloned().collect();
        for parent in parents {
            for (id, name, _) in parent.tables().await {
                match self.open_partitions_of_table(&parent, &id, &name).await {
                    Ok(()) => {}
                    Err(CatalogError::TableAlreadyExists { table_name }) => {
                        let message = super::partition_name_taken_message(&name, &table_name);
                        tracing::warn!("{message}");
                        self.unloadable.write().insert(name, message);
                    }
                    Err(error) => {
                        // The registry and parent log were already read. This
                        // failure belongs to one dataset's partition history;
                        // it does not prevent routing independent datasets.
                        let message =
                            super::partition_read_failed_message(&name, &error.to_string());
                        tracing::warn!("{message}");
                        self.unloadable.write().insert(name, message);
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn check_partition_child_route(
        &self,
        name: &str,
        folder: &str,
    ) -> CatalogResult<()> {
        let occupied = self
            .routes
            .read()
            .by_name
            .get(name)
            .is_some_and(|domain| domain.folder != folder);
        if occupied {
            return Err(CatalogError::TableAlreadyExists {
                table_name: name.to_string(),
            });
        }
        Ok(())
    }

    /// On registration, inspect only this parent's partitions; recovery visits
    /// every parent through `open_partition_logs`.
    pub(super) async fn open_partitions_of(&self, parent: &Arc<Domain>) -> CatalogResult<()> {
        for (id, name, _) in parent.tables().await {
            self.open_partitions_of_table(parent, &id, &name).await?;
        }
        Ok(())
    }

    /// Whether this instance completes partition `values` of `dataset`, whose
    /// log may have no head or child table yet (a crash between its
    /// registration and its creation): the instance that writes it does. A
    /// replica completes none, and under a writer lease the instance the
    /// partition is assigned to completes it, since it is the one that writes it.
    fn completes(&self, dataset: &str, values: &[String]) -> bool {
        match self.config.access {
            super::Access::Writer => true,
            super::Access::Replica => false,
            super::Access::Leased(_) => self.holds(dataset, values),
        }
    }

    /// The writer lease generation that registers partition `values` of
    /// `dataset`, whose log is at `folder`, with the partition's unit, which
    /// the caller keeps until the partition's log is open: under a writer
    /// lease, the instance the partition is assigned to takes the partition's
    /// lease first, so its registration is guarded by that lease, and a
    /// takeover since fences it at publication. `None` without a lease, or on
    /// an instance the partition is not assigned to.
    pub(super) async fn partition_registration_lease(
        &self,
        dataset: &str,
        label: &str,
        values: &[String],
        folder: &str,
    ) -> CatalogResult<(Option<Arc<super::unit::UnitLease>>, Option<u64>)> {
        let Some(units) = &self.units else {
            return Ok((None, None));
        };
        let prefix = self.log_prefix(folder);
        let unit = units.partition_unit(dataset, label, &prefix, self.holds(dataset, values));
        let generation = match unit.open_as(&prefix).await? {
            super::unit::OpenAs::Writer { generation, .. } => Some(generation),
            super::unit::OpenAs::Replica { .. } => None,
        };
        Ok((Some(unit), generation))
    }

    /// The values assigned to this instance, including partitions not yet materialized.
    #[must_use]
    pub fn held_partition_values(&self, dataset: &str) -> Vec<Vec<String>> {
        self.held
            .lock()
            .get(dataset)
            .map(|held| held.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Child names whose load state belongs to this executor's current assignments.
    #[must_use]
    pub fn held_partition_names(&self, dataset: &str) -> Vec<String> {
        self.held_partition_values(dataset)
            .iter()
            .map(|values| {
                let [current, legacy] =
                    crate::partition_naming::partition_child_candidate_names(dataset, values);
                if self.routes.read().by_name.contains_key(&current) {
                    current
                } else if self.routes.read().by_name.contains_key(&legacy) {
                    legacy
                } else {
                    current
                }
            })
            .collect()
    }

    /// Commit `overwrites`, of tables on the log that holds `name` (a dataset,
    /// or a partition's child table on a partition log), together with the
    /// removal of every bookkeeping value kept for `name` (its load checkpoint,
    /// append cursor and source positions), as one record of that log. For a
    /// recreate: the replaced rows and the state that described them go
    /// together, so no reader of the log, and no restart after a failure,
    /// finds rows without their state or state without its rows.
    /// # Errors
    /// Returns an error when `name` has no log here, an overwrite's table is on
    /// another log, or the record is not accepted (on a log this instance does
    /// not write, among others).
    pub async fn commit_overwrites_clearing_sidecars(
        &self,
        name: &str,
        overwrites: &[super::OverwriteCommit<'_>],
    ) -> CatalogResult<()> {
        let domain = self
            .routes
            .read()
            .by_name
            .get(name)
            .cloned()
            .ok_or_else(|| CatalogError::TableNotFound {
                table_name: name.to_string(),
            })?;
        if let Some(elsewhere) = overwrites
            .iter()
            .find(|overwrite| !Arc::ptr_eq(&self.for_table(overwrite.table_id), &domain))
        {
            return Err(invalid(format!(
                "table '{}' is not on the log of '{name}', so its overwrite cannot commit with that log's bookkeeping",
                elsewhere.table_id
            )));
        }
        domain
            .commit_overwrites_clearing_positions(name, overwrites)
            .await
    }

    /// Whether the partition was assigned at this instance's first hold of the dataset.
    #[must_use]
    pub fn initially_held_partition(&self, dataset: &str, values: &[String]) -> bool {
        self.first_held
            .lock()
            .get(dataset)
            .is_some_and(|held| held.contains(values))
    }

    /// Whether this instance may create and write a partition with these values.
    #[must_use]
    pub fn holds_partition(&self, dataset: &str, values: &[String]) -> bool {
        self.completes(dataset, values)
    }

    /// Refuse a write to a partition assigned to another executor.
    /// # Errors
    /// Returns the partition ownership error when this instance does not hold it.
    pub fn ensure_partition_held(
        &self,
        dataset: &str,
        labels: &[String],
        values: &[String],
    ) -> CatalogResult<()> {
        if !self.completes(dataset, values) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: super::partition_not_held_message(
                    dataset,
                    &super::partition_label(labels, values),
                ),
            });
        }
        Ok(())
    }

    fn holds(&self, dataset: &str, values: &[String]) -> bool {
        self.held
            .lock()
            .get(dataset)
            .is_some_and(|held| held.contains(values))
    }

    async fn open_partitions_of_table(
        &self,
        parent: &Arc<Domain>,
        id: &str,
        name: &str,
    ) -> CatalogResult<()> {
        let folders: HashMap<_, _> = {
            let inner = parent.inner.take().await;
            inner
                .table(id)?
                .partitions
                .iter()
                .filter_map(|(id, p)| {
                    p.log_folder
                        .as_ref()
                        .map(|folder| (id.clone(), folder.clone()))
                })
                .collect()
        };
        if folders.is_empty() {
            return Ok(());
        }
        let table = parent.get_table(name).await?;
        for partition in parent.get_partitions(id).await? {
            let Some(folder) = folders.get(&partition.partition_id) else {
                continue;
            };
            // This shape has no legacy children: preserve standalone names
            // that happen to match the shared-log shape's legacy alias.
            let child = crate::partition_naming::partition_child_candidate_names(
                name,
                &partition.partition_values,
            )[0]
            .clone();
            self.check_partition_child_route(&child, folder)?;
            let entry = PartitionEntry {
                folder: folder.clone(),
                dataset: name.to_string(),
                label: super::partition_label(
                    &partition.partition_columns,
                    &partition.partition_values,
                ),
                values: partition.partition_values.clone(),
            };
            self.partition_folders
                .write()
                .insert(child.clone(), entry.clone());
            let completes = self.completes(name, &entry.values);
            let open = self.routes.read().partitions.get(folder).cloned();
            if let Some(domain) = open {
                if self.routes.read().by_name.contains_key(&child) {
                    continue;
                }
                // Opened before the instance creating the partition committed
                // its child table: read the log again, which routes the child
                // once the log holds it.
                let served = domain.inner.take().await.revision;
                self.follow_partition(&domain, served).await?;
                // Only its writer adds the child to a log, so a log this
                // instance holds but has not taken over yet gets its child
                // once it has ([`Self::hold_partitions`]).
                if domain.writer_generation().await.is_none() {
                    continue;
                }
            } else {
                let prefix = self.log_prefix(folder);
                match self.store.head(&prefix.clone().join("head")).await {
                    Ok(_) => {
                        self.open_partition_log(&entry, false).await?;
                    }
                    // Registered, and its log not created yet: the instance that
                    // writes the partition creates it, below.
                    Err(object_store::Error::NotFound { .. }) if completes => {}
                    Err(object_store::Error::NotFound { .. }) => continue,
                    Err(error) => return Err(invalid(error)),
                }
            }
            let missing_child = !self.routes.read().by_name.contains_key(&child);
            if completes && missing_child {
                self.create_partition_table(
                    CreateTableOptions {
                        table_name: child,
                        schema: Arc::clone(&table.schema),
                        primary_key: table.primary_key.clone(),
                        on_conflict: table.on_conflict.clone(),
                        base_path: partition.path,
                        partition_column: None,
                        vortex_config: table.vortex_config.clone(),
                    },
                    &entry,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Open partition `entry`'s log, creating it first when `create` (or when
    /// a concurrent creator already did), and route it. Under a writer lease it
    /// is written under the partition's own unit, as the writer only when the
    /// partition is assigned to this instance.
    async fn open_partition_log(
        &self,
        entry: &PartitionEntry,
        create: bool,
    ) -> CatalogResult<Arc<Domain>> {
        let prefix = self.log_prefix(&entry.folder);
        if create
            && let Err(error) =
                HeadLog::create(Arc::clone(&self.store), prefix.clone(), self.config.log).await
        {
            // A concurrent creator, or an uncertain create, may already have
            // published the create-if-absent head.
            self.store
                .head(&prefix.clone().join("head"))
                .await
                .map_err(|_| invalid(error))?;
        }
        let unit = super::Domain::unit_of(
            self.config,
            &entry.dataset,
            self.units.as_ref().map(|units| {
                units.partition_unit(
                    &entry.dataset,
                    &entry.label,
                    &prefix,
                    self.holds(&entry.dataset, &entry.values),
                )
            }),
        )?;
        let mut domain = Domain::open_with_unit(
            Arc::clone(&self.store),
            prefix,
            self.config,
            self.config.commit_each_change,
            self.anchor.clone(),
            &entry.dataset,
            unit,
        )
        .await?;
        domain.folder.clone_from(&entry.folder);
        domain.partition = Some(Arc::from(entry.label.as_str()));
        let domain = Arc::new(domain);
        self.routes
            .write()
            .partitions
            .insert(entry.folder.clone(), Arc::clone(&domain));
        // Set once: the log is opened once per catalog and stays routed by it.
        let _ = domain
            .inner
            .routes
            .set(RouteHook::new(&self.routes, &domain));
        self.refresh_routes(&domain).await;
        domain.join_unit().await;
        Ok(domain)
    }

    async fn create_partition_table(
        &self,
        options: CreateTableOptions,
        entry: &PartitionEntry,
    ) -> CatalogResult<String> {
        let existing = self.routes.read().partitions.get(&entry.folder).cloned();
        let domain = if let Some(domain) = existing {
            domain
        } else {
            let prefix = self.log_prefix(&entry.folder);
            let exists = match self.store.head(&prefix.join("head")).await {
                Ok(_) => true,
                Err(object_store::Error::NotFound { .. }) => false,
                Err(error) => return Err(invalid(error)),
            };
            // Only the instance that writes a partition creates its log.
            if !exists && !self.completes(&entry.dataset, &entry.values) {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: super::partition_not_held_message(&entry.dataset, &entry.label),
                });
            }
            self.open_partition_log(entry, !exists).await?
        };
        let id = domain.create_table(options).await?;
        self.refresh_routes(&domain).await;
        Ok(id)
    }

    /// The partition log of `values` of `dataset`, once this instance opened it.
    fn partition_domain(&self, dataset: &str, values: &[String]) -> Option<Arc<Domain>> {
        let child =
            crate::partition_naming::partition_child_candidate_names(dataset, values)[0].clone();
        let folder = self.partition_folders.read().get(&child)?.folder.clone();
        self.routes.read().partitions.get(&folder).cloned()
    }

    /// Write exactly the partitions `partitions` (each by its values, in the
    /// dataset's partition column order) of dataset `dataset` from now on,
    /// as an assignment tells this instance to. Each partition newly held is
    /// taken over at once, whoever wrote it: from its log's committed state,
    /// at a new lease generation that fences the previous writer's next
    /// commit; a registered partition whose log was never created is created
    /// here. A partition no longer held is handed back at a commit boundary:
    /// its data writes close, what it accepted commits, and it follows the
    /// committed state as a replica. A partition not registered yet is taken
    /// once it is. Internal: the runtime calls it with the partitions it is
    /// assigned.
    ///
    /// Without a writer lease the assignment is recorded and changes nothing:
    /// a writer writes every partition, and a replica none.
    ///
    /// # Errors
    ///
    /// Returns an error when the dataset's log cannot be read. A newly held
    /// partition that could not be taken over is no error: it stays held and
    /// serves its committed state, and its unit takes it over at a later
    /// renewal of its lease for as long as it stays held, so the caller serves
    /// and loads the assignment as it would any other.
    pub async fn hold_partitions(
        &self,
        dataset: &str,
        partitions: &[Vec<String>],
    ) -> CatalogResult<()> {
        let _ddl = self.ddl.lock().await;
        let wanted: BTreeSet<Vec<String>> = partitions.iter().cloned().collect();
        // The first hold that takes a partition is the first assignment
        // (`file_create` recreates its partitions); a hold of none, as at
        // startup before any assignment arrives, is not it.
        if !wanted.is_empty() {
            self.first_held
                .lock()
                .entry(dataset.to_string())
                .or_insert_with(|| wanted.clone());
        }
        let previous = std::mem::replace(
            self.held.lock().entry(dataset.to_string()).or_default(),
            wanted.clone(),
        );
        if self.units.is_none() {
            return Ok(());
        }
        for values in previous.difference(&wanted) {
            if let Some(unit) = self
                .partition_domain(dataset, values)
                .and_then(|domain| domain.unit.clone())
            {
                unit.release().await;
            }
        }
        let gained: Vec<&Vec<String>> = wanted
            .iter()
            .filter(|values| {
                !previous.contains(*values)
                    || self
                        .partition_domain(dataset, values)
                        .is_none_or(|domain| !domain.data_writes.allows())
            })
            .collect();
        if gained.is_empty() {
            return Ok(());
        }
        // Partitions registered since this instance last read the dataset's
        // log, by the instance that writes it.
        let parent = self.routes.read().datasets.get(dataset).cloned();
        if let Some(parent) = &parent {
            parent.follow_commits("", 0).await?;
            self.refresh_routes(parent).await;
            self.open_partitions_of(parent).await?;
        }
        let mut lacking_child = false;
        for values in gained {
            let Some(unit) = self
                .partition_domain(dataset, values)
                .and_then(|domain| domain.unit.clone())
            else {
                continue;
            };
            if let Err(error) = unit.hold().await {
                tracing::warn!("{error}");
                continue;
            }
            let child =
                &crate::partition_naming::partition_child_candidate_names(dataset, values)[0];
            lacking_child |= !self.routes.read().by_name.contains_key(child);
        }
        // A partition log opened here before the instance creating it
        // committed its child table, and taken over just now, gets the child
        // it lacks. One taken over at a later renewal of its lease gets it at
        // its first lookup ([`Self::complete_partition_child`]).
        if lacking_child && let Some(parent) = parent {
            self.open_partitions_of(&parent).await?;
        }
        Ok(())
    }

    /// Follow whether this instance writes partition `values` of dataset
    /// `dataset`, as [`Self::writer_watch`] does for a dataset's own log.
    /// `None` until this instance opened the partition's log.
    #[must_use]
    pub fn partition_writer_watch(
        &self,
        dataset: &str,
        values: &[String],
    ) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.partition_domain(dataset, values)
            .map(|domain| domain.data_writes.watch())
    }
}
