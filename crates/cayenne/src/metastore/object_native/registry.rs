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

use super::{
    Domain, NativeCatalogConfig, OpenSummary, ValueChange, invalid, late_arrival::LateArrivalLag,
    position, store_error, subject,
};
use crate::{
    catalog::{CatalogError, CatalogResult, FollowedCommits, MetadataCatalog},
    dataset_storage::{object_key_of_url, url_of_object_key},
    definition::{DatasetDefinition, DefinitionRecord},
    metadata::CreateTableOptions,
    metastore::state_reader::DatasetStateReader,
};
use cayenne_metastore_actions::proto;
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use parking_lot::RwLock;
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

/// The registry's key for its entries: partition = dataset name, value = the
/// dataset's folder under `datasets/`. It has no `/`, so it names no dataset.
pub(super) const REGISTRY: &str = "cayenne:datasets";

/// The object in a dropped dataset's folder whose time is when it was dropped.
pub(super) const DROPPED: &str = "dropped";

/// The folder under the state location that holds the Cayenne catalog, which
/// the location a catalog is opened at ends with.
const STATE_LAYOUT: &str = "/cayenne/v1";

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
            definition: definition.map_or_default(|d| d.id().to_vec()),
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
    /// The node disk cache `data_store` reads through, if any.
    disk_cache: Option<crate::disk_cache::DiskCacheBinding>,
    /// The location's multipart uploads begun and never completed or aborted,
    /// when its store can list them.
    unfinished_uploads: Option<Arc<dyn object_store_occ::UnfinishedUploads>>,
    pub(super) config: NativeCatalogConfig,
    /// The name registry's log, at the catalog's prefix. It also holds tables
    /// created before datasets had logs of their own, and positions whose key
    /// names no dataset.
    pub(super) registry: Arc<Domain>,
    /// The registry's prefix, and `datasets/` and `transactions/` beside it.
    pub(super) prefix: Path,
    pub(super) datasets: Path,
    pub(super) transactions: Path,
    routes: RwLock<Routes>,
    /// [`Self::location_id`], once read: it never changes after it is recorded.
    location_id: std::sync::OnceLock<String>,
    /// The write units and their leases, under [`super::Access::Leased`].
    units: Option<Arc<super::unit::Units>>,
    /// Serializes creating and dropping datasets, and deleting a dropped
    /// dataset's folder.
    pub(super) ddl: Arc<tokio::sync::Mutex<()>>,
    /// Serializes discovering and opening new logs at the writer's location.
    opening_logs: tokio::sync::Mutex<()>,
    /// On a copy, only lookups of the same registered dataset share an open lock.
    opening_dataset_logs: parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Restore-point and export holds on each table's deletions, by table id.
    deletion_holds: parking_lot::Mutex<HashMap<String, Vec<TableDeletionHolds>>>,
    /// The URL of the folder `datasets/` is in, when the catalog was opened at a
    /// location URL: a dataset's data path under it is recorded relative to it
    /// and resolved against it on every read, so a copy of the location opened
    /// at another URL reads its own data.
    anchor: Option<Arc<str>>,
    /// The state location the catalog was opened at, as messages name it.
    location: Option<Arc<str>>,
    copy_of: Option<super::ReplicatedLocation>,
}

/// One file of a table's committed state, by its table-relative key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedFile {
    /// The file's table-relative key.
    pub key: String,
    /// The file's size in bytes, as its commit recorded it.
    pub size: u64,
    /// The newest sequence the file holds.
    pub seq: i64,
}

/// The files of a table's committed state ([`ObjectNativeCatalog::cacheable_files`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CacheableFiles {
    /// The data files of the snapshots a scan reads.
    pub data: Vec<CommittedFile>,
    /// Every deletion vector.
    pub deletions: Vec<CommittedFile>,
    /// The keys of data files recorded for a snapshot no scan reads yet, such
    /// as a compaction's output before the table switches to it.
    pub unpublished: Vec<String>,
    /// The keys of files that left the live set and are not deleted yet.
    pub retired: Vec<String>,
    /// The commit at which the table's retired set last changed: no listing of
    /// a live snapshot read at that commit or later names a file in
    /// `retired`.
    pub commit: u64,
}

/// Which log holds each table.
#[derive(Default)]
struct Routes {
    by_name: HashMap<String, Arc<Domain>>,
    by_table: HashMap<String, Arc<Domain>>,
    /// Tables whose partitions are child tables on the same log.
    partitioned: HashSet<String>,
    /// Each dataset's own log, by dataset name.
    datasets: HashMap<String, Arc<Domain>>,
}

impl Routes {
    /// Route every table of `domain` to it, replacing what was routed there.
    fn refresh(&mut self, domain: &Arc<Domain>, tables: Vec<(String, String, bool)>) {
        self.by_name
            .retain(|_, routed| !Arc::ptr_eq(routed, domain));
        self.by_table
            .retain(|_, routed| !Arc::ptr_eq(routed, domain));
        for (id, name, partitioned) in tables {
            if partitioned {
                self.partitioned.insert(name.clone());
            } else {
                self.partitioned.remove(&name);
            }
            self.by_table.insert(id, Arc::clone(domain));
            self.by_name.insert(name, Arc::clone(domain));
        }
    }
}

/// `prefix`'s siblings: the folders beside the registry.
fn sibling(prefix: &Path, name: &str) -> Path {
    let mut parts: Vec<_> = prefix.parts().collect();
    parts.pop();
    Path::from_iter(parts).join(name)
}

/// The key of the `datasets/` folder of the catalog whose log for `dataset` is
/// at `prefix`: a dataset's log is its folder, `<datasets>/<folder>`, and the
/// catalog's own log, which is for no dataset (`""`), is beside `datasets/`.
pub(super) fn datasets_of_log(prefix: &Path, dataset: &str) -> Path {
    if dataset.is_empty() {
        return sibling(prefix, "datasets");
    }
    let mut parts: Vec<_> = prefix.parts().collect();
    parts.pop();
    Path::from_iter(parts)
}

/// The write units of a catalog at `prefix` opened with `config`: `None`
/// unless a writer lease decides which instance writes each log. `shown` is
/// the configured state location the duplicate-identity error names; without
/// one (a catalog opened by object path alone) it names `prefix`.
fn units_for(
    store: &Arc<dyn ObjectStore>,
    prefix: &Path,
    config: NativeCatalogConfig,
    groups: super::WriteUnits,
    shown: Option<&Arc<str>>,
) -> Option<Arc<super::unit::Units>> {
    match config.access {
        super::Access::Leased(settings) => Some(super::unit::Units::new(
            Arc::clone(store),
            sibling(prefix, "leases"),
            settings,
            groups,
            shown.map_or_else(|| Arc::from(prefix.as_ref()), Arc::clone),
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

async fn open_registered_domain(
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    config: NativeCatalogConfig,
    anchor: Option<Arc<str>>,
    name: &str,
    units: Option<&Arc<super::unit::Units>>,
    copy: Option<super::ReplicatedLocation>,
) -> CatalogResult<Option<Domain>> {
    if let Some(copy) = copy {
        return match Domain::open_read_replica(store, prefix, config, anchor, name, copy).await {
            Ok(domain) => Ok(Some(domain)),
            Err(CatalogError::DatasetNotArrived { .. }) => Ok(None),
            Err(error) => Err(error),
        };
    }
    Domain::open_with_config(
        store,
        prefix,
        config,
        config.commit_each_change,
        anchor,
        name,
        units,
    )
    .await
    .map(Some)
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

/// The state of `dataset`'s log in the catalog at `prefix`, replayed from
/// storage alone as a reader that opens the log replays it, with the floor of
/// the checkpoint it starts from, if any. `None` for a dataset the registry
/// does not hold.
#[cfg(test)]
pub(crate) async fn replayed_dataset_at(
    store: Arc<dyn ObjectStore>,
    prefix: &Path,
    dataset: &str,
) -> CatalogResult<Option<(cayenne_metastore_actions::DatasetState, Option<u64>)>> {
    let Some(log) = dataset_log_at(Arc::clone(&store), prefix, dataset).await? else {
        return Ok(None);
    };
    let (_, opened) = object_store_occ::headlog::Reader::open(store, log)
        .await
        .map_err(invalid)?;
    let checkpoint = opened.checkpoint_root.is_some().then_some(opened.floor);
    Ok(Some((super::replay_state(opened)?.state, checkpoint)))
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
        Self::create_at(
            store,
            prefix,
            config,
            None,
            None,
            super::WriteUnits::default(),
        )
        .await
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
        Self::open_at(
            store,
            prefix,
            config,
            None,
            None,
            super::WriteUnits::default(),
            None,
        )
        .await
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
        copy_of: Option<super::ReplicatedLocation>,
    ) -> CatalogResult<Self> {
        let datasets = sibling(&prefix, "datasets");
        let transactions = sibling(&prefix, "transactions");
        let registry = Arc::new(registry);
        registry.join_unit().await;
        let mut routes = Routes::default();
        routes.refresh(&registry, registry.tables().await);
        let entries = if copy_of.is_some() {
            Vec::new()
        } else {
            registry.positions_under(REGISTRY).await
        };
        // Group every persisted log with the consumer it recorded before any
        // opens: a unit opens writes only once every dataset it expects is
        // written, so it must expect them all from the first.
        if let Some(units) = &units {
            futures::future::try_join_all(entries.iter().map(|(name, folder)| {
                let datasets = datasets.clone();
                async move {
                    let folder = registered_folder(name, folder)?;
                    units
                        .adopt_recorded_consumer(name, &datasets.join(folder.as_str()))
                        .await
                }
            }))
            .await?;
        }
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
                    Err(object_store::Error::NotFound { .. }) => return Ok((name, folder, None)),
                    Err(error) => return Err(store_error(error)),
                }
                let domain = open_registered_domain(
                    store,
                    prefix,
                    config,
                    anchor,
                    &name,
                    units.as_ref(),
                    None,
                )
                .await?;
                Ok::<_, CatalogError>((
                    name,
                    folder.clone(),
                    domain.map(|mut domain| {
                        domain.folder = folder;
                        domain
                    }),
                ))
            }
        }))
        .await?;
        let mut stale = Vec::new();
        for (name, folder, domain) in opened {
            let Some(domain) = domain else {
                stale.push((name, folder));
                continue;
            };
            let domain = Arc::new(domain);
            domain.join_unit().await;
            routes.refresh(&domain, domain.tables().await);
            routes.datasets.insert(name, domain);
        }
        if let Some(units) = &units {
            units.balance_while_open();
        }
        // Only the instance that writes the registry removes its stale entries.
        if registry.data_writes.allows() {
            for (name, folder) in stale {
                // Another instance may have created the dataset again since.
                registry
                    .unregister_if_named(
                        &(REGISTRY.to_string(), name.clone()),
                        |entry| Ok(registered_folder(&name, entry)? == folder),
                        vec![position(REGISTRY, &name, None)],
                    )
                    .await?;
            }
        }
        let catalog = Self {
            store,
            data_store: None,
            disk_cache: None,
            unfinished_uploads: None,
            config,
            registry,
            prefix,
            datasets,
            transactions,
            routes: RwLock::new(routes),
            location_id: std::sync::OnceLock::new(),
            units,
            ddl: Arc::new(tokio::sync::Mutex::new(())),
            opening_logs: tokio::sync::Mutex::new(()),
            opening_dataset_logs: parking_lot::Mutex::default(),
            deletion_holds: parking_lot::Mutex::new(HashMap::new()),
            anchor,
            location: None,
            copy_of,
        };
        if catalog.copy_of.is_none() {
            catalog.recover().await?;
            catalog.reclaim().await?;
        }
        Ok(catalog)
    }

    /// The number of datasets with their own log, of tables, and of commits
    /// replayed after the checkpoints.
    fn summary(&self) -> (usize, usize, usize) {
        let routes = self.routes.read();
        let replayed = routes
            .datasets
            .values()
            .map(|domain| domain.opened.replayed)
            .sum::<usize>()
            + self.registry.opened.replayed;
        (routes.datasets.len(), routes.by_table.len(), replayed)
    }

    /// The prefix of the open log that holds `dataset`, for tools and tests
    /// that read a dataset's log directly.
    #[must_use]
    pub fn dataset_log(&self, dataset: &str) -> Option<Path> {
        self.routes
            .read()
            .datasets
            .get(dataset)
            .map(|domain| self.datasets.clone().join(domain.folder.as_str()))
    }

    /// The log has switched to serving replica state. Closing the table's
    /// write gate alone does not establish this: the outgoing writer can
    /// still be committing its last batch.
    pub(crate) fn serves_replica_state(&self, table_id: &str) -> bool {
        self.for_table(table_id)
            .inner
            .replica
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) async fn follow_replica_view(
        &self,
        table_id: &str,
        served: u64,
    ) -> CatalogResult<super::ReplicaCatalogView> {
        self.for_table(table_id).follow_replica_view(served).await
    }

    /// Whether the log of the dataset that holds `table_id` is reading its
    /// state back, so that a read or commit for the table would wait for that
    /// first. Sends nothing to the store and waits for nothing.
    #[must_use]
    pub(crate) fn reads_state_back(&self, table_id: &str) -> bool {
        self.for_table(table_id).inner.reads_state_back()
    }

    /// The blob keys of `table_id` (`blobs/<id>`) a write of this process
    /// holds: each uploaded without the log's state, held from before its PUT
    /// until the commit that names it. Sends nothing to the store and waits
    /// for nothing.
    #[must_use]
    pub(crate) fn held_blob_keys(&self, table_id: &str) -> HashSet<String> {
        self.for_table(table_id)
            .inner
            .held_blobs
            .held(table_id)
            .into_iter()
            .collect()
    }

    /// The state reads of the table see now. A commit puts another in its
    /// place and leaves this one as it is.
    pub(crate) async fn current_state(
        &self,
        table_id: &str,
    ) -> CatalogResult<Arc<DatasetStateReader>> {
        self.for_table(table_id).read().await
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

    /// [`Self::for_key`] for a read: when the key names a dataset whose log this
    /// instance has not opened, and another instance writes the registry, follow the
    /// registry and open the logs of the datasets it gained first. That instance may
    /// have created the dataset since this one opened, and its log, not the
    /// registry's, holds the dataset's values.
    async fn for_key_followed(&self, key: &str) -> CatalogResult<Arc<Domain>> {
        if let Some((_, dataset)) = key.split_once('/')
            && !self.routes.read().by_name.contains_key(dataset)
            && !self.registry.data_writes.allows()
        {
            if self.copy_of.is_some() {
                return self.dataset_for_read(dataset).await;
            }
            self.registry.follow_commits("", 0).await?;
            self.open_new_dataset_logs(None).await?;
        }
        Ok(self.for_key(key))
    }

    /// The registry and every dataset's log.
    pub(super) fn domains(&self) -> Vec<Arc<Domain>> {
        let routes = self.routes.read();
        std::iter::once(Arc::clone(&self.registry))
            .chain(routes.datasets.values().cloned())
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

    /// A new dataset gets a log of its own; a partition's child table goes on its
    /// parent's log, so a drop takes both in one record.
    pub(super) async fn create_dataset(
        &self,
        options: CreateTableOptions,
    ) -> CatalogResult<String> {
        self.create_dataset_retrying(options, CREATE_RETRIES).await
    }

    /// [`Self::create_dataset`], which starts again, at most `retries` more
    /// times, when the registry moved to another instance while it created the
    /// dataset: it then waits for the dataset, or for the registry, again.
    async fn create_dataset_retrying(
        &self,
        options: CreateTableOptions,
        retries: u8,
    ) -> CatalogResult<String> {
        let name = options.table_name.clone();
        // Another instance writes the registry: it creates the dataset when it
        // loads it, and this instance opens what it created.
        if !self.registry.data_writes.allows() && !self.routes.read().by_name.contains_key(&name) {
            self.wait_for_registration(&name).await?;
        }
        let (existing, parent) = {
            let routes = self.routes.read();
            let parent = routes
                .partitioned
                .iter()
                .find(|parent| name.starts_with(&format!("{parent}_")))
                .and_then(|parent| routes.by_name.get(parent))
                .cloned();
            (routes.by_name.get(&name).cloned(), parent)
        };
        if let Some(domain) = existing.or(parent) {
            let own = self
                .routes
                .read()
                .datasets
                .get(&name)
                .is_some_and(|own| Arc::ptr_eq(own, &domain));
            let mut options = options;
            let retry = options.clone();
            let opened = async {
                if own {
                    if !self.registry_names(&name, &domain).await? {
                        return Err(CatalogError::TableNotFound {
                            table_name: name.clone(),
                        });
                    }
                    // A dropped log still records its last definition, which no
                    // dataset is compared with.
                    domain.get_table(&name).await?;
                    self.serve_only_its_definition(
                        &name,
                        &domain,
                        options.vortex_config.definition.as_deref(),
                    )
                    .await?;
                    options.base_path = self
                        .adopt_stored_folder(&name, &domain, options.base_path)
                        .await?;
                }
                domain.create_on_existing_dataset(options).await
            }
            .await;
            let id = match opened {
                // Another instance dropped the dataset: this one opens what was
                // created since, or creates it in a new folder.
                Err(CatalogError::TableNotFound { .. }) if own => {
                    self.forget_log(&name, &domain).await;
                    if retries == 0 {
                        return Err(invalid(bookkeeping_changed_message(
                            &name,
                            &self.location(),
                        )));
                    }
                    self.open_new_dataset_logs(None).await?;
                    return Box::pin(self.create_dataset_retrying(retry, retries - 1)).await;
                }
                opened => opened?,
            };
            let tables = domain.tables().await;
            self.routes.write().refresh(&domain, tables);
            return Ok(id);
        }
        // Registered after its table, so a registered log without the table is one
        // whose drop stopped before it unregistered the dataset.
        let dropped = self.routes.read().datasets.get(&name).cloned();
        if self.copy_of.is_none()
            && let Some(domain) = dropped
        {
            // Bookkeeping kept in the registry was recorded since the drop, so the
            // create moves it to the new log.
            if let Err(error) = self.unregister_dropped(&name, &domain, Vec::new()).await {
                if retries > 0 && !self.registry.data_writes.allows() {
                    return Box::pin(self.create_dataset_retrying(options, retries - 1)).await;
                }
                return Err(error);
            }
            self.forget_log(&name, &domain).await;
        }
        // A dataset whose data files go in the location names its folder in its
        // table path (`<datasets>/<folder>/data`), so the files and the log share one
        // folder and a drop reclaims both.
        // The folder is always a new one: the path may be a dropped dataset's,
        // read before the drop, whose log other instances may still follow.
        let mut options = options;
        let folder = new_dataset_folder(&name);
        if let Some(path) = self.in_folder(&folder, &options.base_path)? {
            options.base_path = path;
        }
        let mut domain = Domain::create_with_config(
            Arc::clone(&self.store),
            self.datasets.clone().join(folder.as_str()),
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
        // A failure from here on leaves the new log unnamed, and forgets it.
        // A create that finds the dataset registered meanwhile opens that copy.
        let retry = options.clone();
        let (alone, created) = match domain.write_alone().await {
            Err(error) => (false, Err(error)),
            Ok(alone) => (
                alone,
                async {
                    let id = domain.create_table(options).await?;
                    // The dataset's bookkeeping kept while it had no log moves
                    // to its log, which commits before the registry names it: a
                    // crash between leaves a log nothing names and the values
                    // where they were.
                    let moved = self.registry.positions_of(&name).await;
                    // The copy records the definition it is built from in the
                    // same commit.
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
                .await,
            ),
        };
        if alone {
            domain.end_alone().await;
        }
        let registration = async {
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
            // Registered only while no instance has registered the dataset and
            // its bookkeeping is what moved: the registry may have changed
            // writer since this create looked it up, and back again.
            let registered = self
                .registry
                .register_if_unregistered(
                    &(REGISTRY.to_string(), name.clone()),
                    &name,
                    &moved,
                    register,
                )
                .await?;
            Ok::<_, CatalogError>(registered.then_some(id))
        }
        .await;
        let failure = match registration {
            Ok(Some(id)) => {
                let tables = domain.tables().await;
                let mut routes = self.routes.write();
                routes.refresh(&domain, tables);
                routes.datasets.insert(name, domain);
                return Ok(id);
            }
            Ok(None) => None,
            Err(error) => Some(error),
        };
        // The log just created stays unnamed: its unit stops counting it and
        // hands its lease back, so the folder ages and a later open reclaims it.
        if let Some(unit) = &domain.unit {
            unit.forget_member(&domain, &self.datasets.clone().join(folder.as_str()))
                .await;
        }
        drop(domain);
        if let Some(error) = failure {
            // The registry moved to another instance during the create, so the
            // registration was fenced: wait for the dataset, or the registry,
            // again.
            if retries > 0 && !self.registry.data_writes.allows() {
                return Box::pin(self.create_dataset_retrying(retry, retries - 1)).await;
            }
            return Err(error);
        }
        // Another instance registered the dataset, or recorded its bookkeeping,
        // while this instance created it.
        self.open_new_dataset_logs(None).await?;
        if self.routes.read().by_name.contains_key(&name) {
            return Box::pin(self.create_dataset_retrying(retry, retries)).await;
        }
        let registered_elsewhere = self
            .registry
            .positions_under(REGISTRY)
            .await
            .iter()
            .any(|(registered, _)| *registered == name);
        Err(invalid(if registered_elsewhere {
            registered_log_unreadable_message(&name, &self.location())
        } else {
            bookkeeping_changed_message(&name, &self.location())
        }))
    }

    /// Whether the registry names `domain`, the log this instance routes dataset
    /// `name` to, as the dataset's. Another instance may have dropped the dataset,
    /// and created it again in another folder, since this one opened the log.
    async fn registry_names(&self, name: &str, domain: &Domain) -> CatalogResult<bool> {
        if self.copy_of.is_some() {
            return Ok(true);
        }
        if !self.registry.data_writes.allows() {
            self.registry.follow_commits("", 0).await?;
        }
        match self.dataset_registration(name).await {
            Some(entry) => Ok(registered_folder(name, &entry)? == domain.folder),
            None => Ok(false),
        }
    }

    /// Record that the dataset `name` of `domain`'s log is dropped: mark its folder for
    /// deletion, then unregister the dataset and commit `also` with it, unless the
    /// registry names another folder for it by now. Returns whether it did.
    async fn unregister_dropped(
        &self,
        name: &str,
        domain: &Domain,
        also: Vec<cayenne_metastore_actions::Action>,
    ) -> CatalogResult<bool> {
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
        unregister.extend(also);
        self.registry
            .unregister_if_named(
                &(REGISTRY.to_string(), name.to_string()),
                |entry| Ok(registered_folder(name, entry)? == domain.folder),
                unregister,
            )
            .await
    }

    /// Stop routing dataset `name` to `domain`, a dropped log, and hand its lease back.
    async fn forget_log(&self, name: &str, domain: &Arc<Domain>) {
        {
            let mut routes = self.routes.write();
            routes.refresh(domain, Vec::new());
            if routes
                .datasets
                .get(name)
                .is_some_and(|routed| Arc::ptr_eq(routed, domain))
            {
                routes.datasets.remove(name);
            }
        }
        if let Some(unit) = &domain.unit {
            unit.forget_member(domain, &self.datasets.clone().join(domain.folder.as_str()))
                .await;
        }
    }

    /// The table path dataset `name` opens at, for a create that asked for
    /// `base_path`. The folder a path in this location names is not part of the
    /// dataset's definition: a create puts the dataset in a folder of its own
    /// ([`Self::in_folder`]). So the dataset opens at its stored table's path. Any
    /// other path is returned as given, so a data location the Spicepod moved is
    /// still compared as a setting.
    async fn adopt_stored_folder(
        &self,
        name: &str,
        domain: &Domain,
        base_path: String,
    ) -> CatalogResult<String> {
        if domain.folder.is_empty() {
            return Ok(base_path);
        }
        if self.in_folder(&domain.folder, &base_path)?.is_none() {
            return Ok(base_path);
        }
        match domain.get_table(name).await {
            Ok(stored) if self.in_folder(&domain.folder, &stored.path)?.is_some() => {
                Ok(stored.path)
            }
            Ok(_) => Ok(base_path),
            Err(error) => Err(error),
        }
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
        self.drop_dataset_retrying(name, CREATE_RETRIES).await
    }

    /// [`Self::drop_dataset`], which starts again, at most `retries` more times, when
    /// another instance dropped the log this one routes the dataset to: it then drops
    /// what that instance created since.
    async fn drop_dataset_retrying(&self, name: &str, retries: u8) -> CatalogResult<bool> {
        let (domain, own) = {
            let routes = self.routes.read();
            (
                routes.by_name.get(name).cloned(),
                routes.datasets.get(name).cloned(),
            )
        };
        let Some(domain) = domain else {
            if self.copy_of.is_some() && self.dataset_registration(name).await.is_some() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: super::replica_change_message(name),
                });
            }
            // Another instance may have created the dataset since this one opened
            // the location, or since it opened a log whose table was dropped.
            if self.copy_of.is_none() && retries > 0 {
                if !self.registry.data_writes.allows() {
                    self.registry.follow_commits("", 0).await?;
                }
                self.open_new_dataset_logs(None).await?;
                if self.routes.read().by_name.contains_key(name) {
                    return Box::pin(self.drop_dataset_retrying(name, retries - 1)).await;
                }
            }
            return self.registry.drop_table(name).await;
        };
        let own = own.is_some_and(|own| Arc::ptr_eq(&own, &domain));
        if own && !self.registry_names(name, &domain).await? {
            return self.drop_what_replaced(name, &domain, retries).await;
        }
        domain.reclaim_declined_lease().await;
        // A drop replaces this dataset's copy alone, under its own lease, even
        // while another dataset on its consumer keeps the consumer declined.
        let alone = domain.write_alone().await?;
        let table_ids: Vec<String> = domain
            .tables()
            .await
            .into_iter()
            .map(|(id, _, _)| id)
            .collect();
        let dropped = async {
            // A drop refused by the registry after this log committed it leaves the
            // dataset registered without its table, and every query of it fails.
            if own {
                if !table_ids.is_empty() {
                    domain.ensure_accepting().await?;
                }
                self.take_registry().await?;
            }
            domain.drop_table(name).await
        }
        .await;
        if alone {
            // Followed as a replica before the lease is handed back, so a log
            // the registry still names after a failed commit below is
            // written by no instance that holds no lease.
            domain.end_alone().await;
        }
        let dropped = dropped?;
        if own {
            let bookkeeping = self
                .registry
                .positions_of(name)
                .await
                .into_iter()
                .map(|((source, partition), _)| position(&source, &partition, None))
                .collect();
            let unregistered = self.unregister_dropped(name, &domain, bookkeeping).await?;
            if !unregistered && !dropped {
                return self.drop_what_replaced(name, &domain, retries).await;
            }
            {
                let mut routes = self.routes.write();
                routes.refresh(&domain, Vec::new());
                routes.datasets.remove(name);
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
        let tables = domain.tables().await;
        self.routes.write().refresh(&domain, tables);
        Ok(dropped)
    }

    /// Wait until this instance writes the registry, asking the instance that writes
    /// it for its lease each lease duration, as [`Self::wait_for_registration`] does.
    /// Bounded by two lease durations: the lease of a holder that ended lapses by
    /// then, and one that runs has had two requests.
    /// # Errors
    /// Returns [`CatalogError::WrittenByAnotherInstance`] when another instance still
    /// writes the registry then, or the error of a registry that accepts no change.
    async fn take_registry(&self) -> CatalogResult<()> {
        let lease = self.lease_duration();
        let started = tokio::time::Instant::now();
        let deadline = started + lease * 2;
        let mut next_request = started;
        // Withdraws the requests when the wait ends, however it ends.
        let mut requested = self
            .registry
            .unit
            .as_ref()
            .map(|unit| super::unit::HandoffRequested::new(Arc::clone(unit)));
        loop {
            let refused = match self.registry.ensure_accepting().await {
                Err(refused @ CatalogError::WrittenByAnotherInstance { .. }) => refused,
                accepting => return accepting,
            };
            let now = tokio::time::Instant::now();
            let Some(requested) = requested.as_mut().filter(|_| now < deadline) else {
                return Err(refused);
            };
            if now >= next_request {
                // Bounded, so a stalled write does not hold the wait past its deadline.
                let _ = tokio::time::timeout(lease / 6, requested.request()).await;
                next_request = now + lease;
            }
            tokio::time::sleep((lease / 6).max(std::time::Duration::from_millis(50))).await;
        }
    }

    /// The duration of the writer leases of this location.
    fn lease_duration(&self) -> std::time::Duration {
        match self.config.access {
            super::Access::Leased(settings) => settings.duration,
            super::Access::Writer | super::Access::Replica => {
                super::LeaseSettings::default().duration
            }
        }
    }

    /// Drop the dataset another instance created as `name` after it dropped `domain`,
    /// the log this one still routes the name to.
    async fn drop_what_replaced(
        &self,
        name: &str,
        domain: &Arc<Domain>,
        retries: u8,
    ) -> CatalogResult<bool> {
        self.forget_log(name, domain).await;
        if retries == 0 {
            return Err(invalid(bookkeeping_changed_message(name, &self.location())));
        }
        self.open_new_dataset_logs(None).await?;
        Box::pin(self.drop_dataset_retrying(name, retries - 1)).await
    }

    /// The runtime's bookkeeping value under `key` (a CDC position, a dataset
    /// checkpoint), kept in the log of the dataset it names.
    /// # Errors
    /// Returns an error when the catalog must be reopened.
    pub async fn sidecar_value(&self, key: &str) -> CatalogResult<Option<Vec<u8>>> {
        self.for_key_followed(key).await?.sidecar_value(key).await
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
        self.for_key_followed(key)
            .await?
            .sidecar_counters(key)
            .await
    }

    /// The counter `name` kept under `key` by [`Self::advance_sidecar_counters`],
    /// read by its name alone, whatever else `key` keeps; `None` when none was
    /// kept, or for the empty name.
    /// # Errors
    /// Returns an error when the catalog must be reopened.
    pub async fn sidecar_counter(&self, key: &str, name: &str) -> CatalogResult<Option<i64>> {
        self.for_key_followed(key)
            .await?
            .sidecar_counter(key, name)
            .await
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
        self.for_key(key)
            .set_sidecar_value_and_counters(key, ValueChange::Keep, counters)
            .await
    }

    /// List `feature` in the head of the dataset that `key` names (`<group>/<dataset>`), or
    /// stop listing it, in a commit of its own. A build that does not know a listed feature
    /// refuses the dataset, so that it does not serve the dataset without the state the feature
    /// guards; see [`object_store_occ::headlog::KNOWN_FEATURES`].
    /// # Errors
    /// Returns an error on an instance that does not write the dataset, for a feature this
    /// version does not read, and when the commit is not accepted.
    pub async fn set_head_feature(
        &self,
        key: &str,
        feature: &'static str,
        listed: bool,
    ) -> CatalogResult<()> {
        self.for_key(key)
            .set_head_feature(key, feature, listed)
            .await
    }

    /// The features that the head of the dataset `key` names lists.
    /// # Errors
    /// Returns an error if the dataset's log cannot be read.
    pub async fn head_features(&self, key: &str) -> CatalogResult<Vec<String>> {
        self.for_key(key).head_features().await
    }

    /// Remove the counters `names` kept under `key` by
    /// [`Self::advance_sidecar_counters`], in one commit (or in the enclosing
    /// deferred record); a name with no counter is skipped.
    /// # Errors
    /// Returns an error when the commit is not accepted.
    pub async fn clear_sidecar_counters(&self, key: &str, names: &[String]) -> CatalogResult<()> {
        self.for_key(key).clear_sidecar_counters(key, names).await
    }

    /// Record `files`, all of one table and none of them named by it yet, in
    /// their snapshots' manifests and advance the counters under `key` as
    /// [`Self::advance_sidecar_counters`] does, in one commit: neither commits
    /// without the other. `key` must name the files' dataset
    /// (`<store>/<dataset>`), so both are in its log.
    ///
    /// Returns the path of a file the table already names, in any snapshot's
    /// manifest or retired, when there is one; nothing commits then.
    /// # Errors
    /// Returns an error when the files are of several tables or of none, `key`
    /// names another dataset, a counter name is empty, or the commit is not
    /// accepted.
    pub async fn add_new_snapshot_files_and_advance_counters(
        &self,
        files: &[crate::metadata::SnapshotFile],
        key: &str,
        counters: &[(String, i64)],
    ) -> CatalogResult<Option<String>> {
        self.add_new_snapshot_files_and_advance_counters_under(files, &[], &[(key, counters)], None)
            .await
    }

    /// [`Self::add_new_snapshot_files_and_advance_counters`] with counters
    /// under several keys, `(key, counters)`, each of which must name the
    /// files' dataset: the files, every counter, and the full-text run over
    /// the files (when given) commit together, or none.
    ///
    /// With `gate`, the write gate of the table that checked the files,
    /// nothing commits unless the gate allows the write when the files are
    /// recorded, under the log: after a takeover since that table opened,
    /// another instance may have removed files its checks covered.
    /// # Errors
    /// As [`Self::add_new_snapshot_files_and_advance_counters`], for any key,
    /// and the gate's refusal when it no longer allows the write.
    pub async fn add_new_snapshot_files_and_advance_counters_under(
        &self,
        files: &[crate::metadata::SnapshotFile],
        full_text_runs: &[crate::metadata::IndexRunRecord],
        groups: &[(&str, &[(String, i64)])],
        gate: Option<&crate::catalog::DataWriteGate>,
    ) -> CatalogResult<Option<String>> {
        let Some(first) = files.first() else {
            return Err(invalid(format!(
                "the counters under '{}' must commit with a table's files, and none were given",
                groups.first().map_or("", |(key, _)| key)
            )));
        };
        if files.iter().any(|file| file.table_id != first.table_id) {
            return Err(invalid(format!(
                "the counters under '{}' commit with the files of one table, and these are of several",
                groups.first().map_or("", |(key, _)| key)
            )));
        }
        let domain = self.for_table(&first.table_id);
        for (key, _) in groups {
            if !Arc::ptr_eq(&domain, &self.for_key(key)) {
                return Err(invalid(format!(
                    "the counters under '{key}' are not kept in the log of table '{}', so they cannot commit with its files",
                    first.table_id
                )));
            }
        }
        domain
            .add_new_snapshot_files_and_advance_counters(
                &first.table_id,
                files,
                full_text_runs,
                groups,
                gate,
            )
            .await
    }

    /// Add `data`, inline entries of one table that each carry the id to add
    /// them under, at `sequence`, and advance the counters under each key of
    /// `groups`, `(key, counters)`, as [`Self::advance_sidecar_counters`] does,
    /// in one commit: the entries and every counter commit together, or none.
    /// Each key must name the entries' dataset (`<store>/<dataset>`), so all
    /// of them are in its log.
    ///
    /// Returns the id of an entry the table already holds, when there is one;
    /// nothing commits then.
    ///
    /// With `gate`, the write gate of the table that checked the entries,
    /// nothing commits unless the gate allows the write when the entries are
    /// recorded, under the log: after a takeover since that table opened,
    /// another instance may have committed the same entries, and moved their
    /// rows to a file under another name.
    /// # Errors
    /// Returns an error when the entries are of several tables or of none,
    /// one carries no id, a key names another dataset, a counter name is
    /// empty, or the commit is not accepted, and the gate's refusal when it
    /// no longer allows the write.
    pub async fn add_inlined_data_and_advance_counters_under(
        &self,
        data: Vec<crate::metadata::InlinedData>,
        sequence: i64,
        groups: &[(&str, &[(String, i64)])],
        gate: Option<&crate::catalog::DataWriteGate>,
    ) -> CatalogResult<Option<String>> {
        let Some(first) = data.first() else {
            return Err(invalid(format!(
                "the counters under '{}' must commit with a table's inline rows, and none were given",
                groups.first().map_or("", |(key, _)| key)
            )));
        };
        if data.iter().any(|entry| entry.table_id != first.table_id) {
            return Err(invalid(format!(
                "the counters under '{}' commit with the inline rows of one table, and these are of several",
                groups.first().map_or("", |(key, _)| key)
            )));
        }
        let table_id = first.table_id.clone();
        let domain = self.for_table(&table_id);
        for (key, _) in groups {
            if !Arc::ptr_eq(&domain, &self.for_key(key)) {
                return Err(invalid(format!(
                    "the counters under '{key}' are not kept in the log of table '{table_id}', so they cannot commit with its inline rows"
                )));
            }
        }
        domain
            .add_inlined_data_and_advance_counters(&table_id, data, sequence, groups, gate)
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
        self.for_key(key)
            .set_sidecar_value_and_counters(key, value, counters)
            .await
    }

    /// Set (`Some`) or remove (`None`) the bookkeeping value under `key`. Setting
    /// the value it already holds commits nothing.
    /// # Errors
    /// Returns an error when the commit is not accepted.
    pub async fn set_sidecar_value(&self, key: &str, value: Option<Vec<u8>>) -> CatalogResult<()> {
        self.for_key(key).set_sidecar_value(key, value).await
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

/// How many times a create starts again after the registry moved to another
/// instance while it created the dataset.
const CREATE_RETRIES: u8 = 2;

/// Where the state location and its settings are documented.
const STATE_LOCATION_DOCS: &str =
    "https://spiceai.org/docs/reference/spicepod/runtime#runtimestate";

/// Why dataset `name` could not load: another instance registered it in the
/// state location at `location` while this instance created it, and its log
/// could not be read yet.
fn registered_log_unreadable_message(name: &str, location: &str) -> String {
    format!(
        "Dataset '{name}' (cayenne) was created by another Spice instance in the state location '{location}' while this instance created it, and its copy could not be read yet, so this instance does not serve the dataset yet. Retry loading the dataset. See: {STATE_LOCATION_DOCS}"
    )
}

/// Why dataset `name` could not load: its bookkeeping in the state location at
/// `location` changed while this instance created it.
fn bookkeeping_changed_message(name: &str, location: &str) -> String {
    format!(
        "Dataset '{name}' (cayenne) changed in the state location '{location}' while this instance created it, so this instance did not register its copy. Retry loading the dataset. See: {STATE_LOCATION_DOCS}"
    )
}

/// Why dataset `name` could not load: it is not registered in the state
/// location at `location`, and `holder`, the instance that writes the
/// location's registry when the lease names one, neither registered it nor
/// handed the registry to this instance.
fn unregistered_dataset_message(name: &str, holder: Option<&str>, location: &str) -> String {
    let holder = holder.map_or_else(
        || "another Spice instance".to_string(),
        |holder| format!("instance '{holder}'"),
    );
    format!(
        "Dataset '{name}' (cayenne) is not in the state location '{location}' yet, and {holder} writes the location's dataset registry and did not hand it to this instance, so this instance cannot create the dataset. Check that {holder} is running and can reach the state location, then retry loading the dataset. See: {STATE_LOCATION_DOCS}"
    )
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
/// puts the dataset's data files in the location names one in the table path it
/// creates the dataset with (`<datasets>/<folder>/data`). The create puts the
/// dataset in a folder of its own instead, so the caller reads the path back.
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
        shown: Option<Arc<str>>,
        groups: super::WriteUnits,
    ) -> CatalogResult<Self> {
        let units = units_for(&store, &prefix, config, groups, shown.as_ref());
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
        Self::assemble(store, prefix, config, registry, anchor, units, None).await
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
        // The configured `runtime.state.location`, which is what the duplicate-identity
        // error names: `location` is that URL plus the catalog's own `/cayenne/v1`, and
        // the anchor is `None` for a `file://` location and an object key otherwise.
        let location = location.trim_end_matches('/');
        let configured: Arc<str> =
            Arc::from(location.strip_suffix(STATE_LAYOUT).unwrap_or(location));
        let shown: Arc<str> = Arc::from(location);
        let (mut catalog, verb) = match store.head(&prefix.clone().join("head")).await {
            Ok(_) => (
                Self::open_at(
                    store,
                    prefix,
                    config,
                    anchor,
                    Some(Arc::clone(&configured)),
                    groups,
                    None,
                )
                .await?,
                "Opened",
            ),
            Err(object_store::Error::NotFound { .. }) => {
                match Self::create_at(
                    Arc::clone(&store),
                    prefix.clone(),
                    config,
                    anchor.clone(),
                    Some(Arc::clone(&configured)),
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
                            Self::open_at(
                                store,
                                prefix,
                                config,
                                anchor,
                                Some(Arc::clone(&configured)),
                                groups,
                                None,
                            )
                            .await?,
                            "Opened",
                        ),
                        Err(_) => return Err(error),
                    },
                }
            }
            Err(error) => return Err(store_error(error)),
        };
        catalog.location = Some(shown);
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
    /// Open an object-native catalog in a replicated copy without taking leases,
    /// creating missing state, or running recovery or reclamation.
    ///
    /// # Errors
    /// Returns an error when the catalog's log head has not arrived, the store
    /// cannot be read, or the catalog's history is invalid.
    pub async fn open_read_replica_at(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        copy_of: super::ReplicatedLocation,
        mut config: NativeCatalogConfig,
    ) -> CatalogResult<Self> {
        match store.head(&prefix.clone().join("head")).await {
            Ok(_) => {}
            Err(object_store::Error::NotFound { .. }) => {
                return Err(CatalogError::CatalogNotArrived {
                    location: copy_of.configured_address,
                });
            }
            Err(error) => return Err(store_error(error)),
        }
        config.access = super::Access::Replica;
        let location = format!(
            "{}{STATE_LAYOUT}",
            copy_of.configured_address.trim_end_matches('/')
        );
        let anchor = location_anchor(&location, &prefix);
        let mut catalog = Self::open_at(
            store,
            prefix,
            config,
            anchor,
            None,
            super::WriteUnits::default(),
            Some(copy_of),
        )
        .await?;
        catalog.location = Some(Arc::from(location));
        Ok(catalog)
    }

    /// The source and destination addresses when this catalog is a read-only copy.
    #[must_use]
    pub fn copy_of(&self) -> Option<&super::ReplicatedLocation> {
        self.copy_of.as_ref()
    }

    async fn open_at(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        anchor: Option<Arc<str>>,
        shown: Option<Arc<str>>,
        groups: super::WriteUnits,
        copy_of: Option<super::ReplicatedLocation>,
    ) -> CatalogResult<Self> {
        let units = units_for(&store, &prefix, config, groups, shown.as_ref());
        let registry = if let Some(copy) = copy_of.clone() {
            Domain::open_read_replica(
                Arc::clone(&store),
                prefix.clone(),
                config,
                anchor.clone(),
                "",
                copy,
            )
            .await?
        } else {
            Domain::open_with_config(
                Arc::clone(&store),
                prefix.clone(),
                config,
                true,
                anchor.clone(),
                "",
                units.as_ref(),
            )
            .await?
        };
        Self::assemble(store, prefix, config, registry, anchor, units, copy_of).await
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
    /// Datasets in the location read their data files through `cache`, which
    /// holds them under `namespace`: [`Self::data_store`] becomes the store set
    /// so far (by [`Self::with_data_store`]) wrapped by the cache, and the cache
    /// holds only the committed data files and deletion vectors under
    /// [`Self::datasets_prefix`].
    #[must_use]
    pub fn with_disk_cache(
        mut self,
        cache: Arc<object_store_cache::NodeCache>,
        namespace: &str,
    ) -> Self {
        let binding =
            crate::disk_cache::DiskCacheBinding::new(cache, namespace, self.datasets.clone());
        self.data_store = Some(binding.wrap(self.data_store()));
        self.disk_cache = Some(binding);
        self
    }
    /// The orphan sweep of each dataset in the location aborts, through
    /// `uploads`, the multipart uploads a write that stopped mid-upload left
    /// under its data path. `uploads` lists the same keys as [`Self::store`].
    #[must_use]
    pub fn with_unfinished_uploads(
        mut self,
        uploads: Arc<dyn object_store_occ::UnfinishedUploads>,
    ) -> Self {
        self.unfinished_uploads = Some(uploads);
        self
    }
    /// The location's unfinished uploads ([`Self::with_unfinished_uploads`]):
    /// `None` for a store that cannot list them, such as an in-memory one,
    /// whose uploads end with the process.
    #[must_use]
    pub fn unfinished_uploads(&self) -> Option<&Arc<dyn object_store_occ::UnfinishedUploads>> {
        self.unfinished_uploads.as_ref()
    }
    /// The node disk cache [`Self::data_store`] reads through, if any.
    #[must_use]
    pub fn disk_cache(&self) -> Option<&crate::disk_cache::DiskCacheBinding> {
        self.disk_cache.as_ref()
    }
    /// The files of `table_id`'s committed state: the data files and deletion
    /// vectors a scan reads, with their sizes, and the retired ones not yet
    /// deleted. `None` while a change to the table is applied but not
    /// committed, its last commit's outcome is unknown, or a transaction
    /// reserves it.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::TableNotFound`] for a table the catalog does not hold.
    pub async fn cacheable_files(&self, table_id: &str) -> CatalogResult<Option<CacheableFiles>> {
        self.for_table(table_id).cacheable_files(table_id).await
    }
    /// The keys of `table_id`'s retired files that are not deleted yet, on the
    /// writer or a replica, for releasing what the caches hold of them; never
    /// a license to delete one. With them, the commit at which the table's
    /// retired set last changed: no listing of a live snapshot read at that
    /// commit or later names one. `None` when [`Self::cacheable_files`] is.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::TableNotFound`] for a table the catalog does not hold.
    pub async fn retired_files_to_release(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<(Vec<String>, u64)>> {
        self.for_table(table_id)
            .retired_files_to_release(table_id)
            .await
    }

    /// [`crate::catalog::MetadataCatalog::retired_files`], with the commit at
    /// which the table's retired set last changed (see
    /// [`Self::retired_files_to_release`]).
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::TableNotFound`] for a table the catalog does not hold.
    pub async fn retired_files_at(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<(Vec<String>, u64)>> {
        self.for_table(table_id).retired_files_at(table_id).await
    }

    /// [`Self::retired_files_at`], with the size in bytes each file was retired
    /// at, which the sweep counts when it deletes the file.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::TableNotFound`] for a table the catalog does not hold.
    pub async fn retired_file_sizes_at(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<(Vec<(String, u64)>, u64)>> {
        self.for_table(table_id)
            .retired_file_sizes_at(table_id)
            .await
    }

    /// Read a table definition, following registrations that arrived after open.
    ///
    /// # Errors
    ///
    /// Returns the catalog error if the registry or table cannot be read.
    pub async fn stored_replica_table(
        &self,
        name: &str,
        declared: &DatasetDefinition,
    ) -> CatalogResult<crate::metadata::TableMetadata> {
        let reader = self
            .dataset_for_read(name)
            .await?
            .read_for_initialization()
            .await?;
        let table = reader.get_table(name).await?;
        // Use the same state for the definition and schema. A concurrent follow
        // can publish a newer state between two independent catalog reads.
        if let Some(bytes) = reader
            .state
            .positions
            .get(&(DEFINITION_KEY.to_string(), String::new()))
        {
            let stored = DefinitionRecord::decode_stored(bytes).map_err(|reason| {
                invalid(format!("{} cannot be opened: {reason}", subject(name)))
            })?;
            let changes = declared
                .record()
                .settings
                .into_iter()
                .filter_map(|expected| {
                    stored
                        .settings
                        .iter()
                        .find(|setting| setting.name == expected.name)
                        .filter(|stored| stored.digest != expected.digest)
                        .map(|_| format!("`{}` changed", expected.name))
                })
                .collect::<Vec<_>>();
            if !changes.is_empty() {
                return Err(CatalogError::DefinitionChanged {
                    table_name: name.to_string(),
                    location: self.location(),
                    changes: changes.join(", "),
                });
            }
        }
        Ok(table)
    }

    async fn dataset_registration(&self, name: &str) -> Option<Vec<u8>> {
        self.registry
            .inner
            .take()
            .await
            .reader
            .state
            .positions
            .get(&(REGISTRY.to_string(), name.to_string()))
            .cloned()
    }

    /// Open registered logs this catalog has yet to open. A copy opens only
    /// the dataset whose lookup prompted discovery.
    async fn open_new_dataset_logs(&self, only: Option<&str>) -> CatalogResult<()> {
        let dataset_opening;
        let _opening;
        let entries = if let Some(name) = only {
            if self.dataset_registration(name).await.is_none() {
                return Ok(());
            }
            dataset_opening = {
                let mut opening = self.opening_dataset_logs.lock();
                Arc::clone(opening.entry(name.to_string()).or_default())
            };
            _opening = dataset_opening.lock().await;
            self.dataset_registration(name)
                .await
                .map(|folder| (name.to_string(), folder))
                .into_iter()
                .collect()
        } else {
            _opening = self.opening_logs.lock().await;
            self.registry.positions_under(REGISTRY).await
        };
        let mut pending = Vec::new();
        for (name, folder) in entries {
            let routed = {
                let routes = self.routes.read();
                if routes.by_name.contains_key(&name) {
                    continue;
                }
                routes.datasets.get(&name).cloned()
            };
            let folder = registered_folder(&name, &folder)?;
            if let Some(routed) = routed {
                if routed.folder == folder {
                    continue;
                }
                // A dropped log, opened before the dataset was created again.
                self.forget_log(&name, &routed).await;
            }
            let prefix = self.datasets.clone().join(folder.as_str());
            match self.store.head(&prefix.clone().join("head")).await {
                Ok(_) => {}
                // Registered, and its log not created yet.
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(error) => return Err(store_error(error)),
            }
            pending.push((name, folder, prefix));
        }
        // As in `assemble`: every new log joins the group it recorded before
        // any opens, so a group's unit expects all of them from the first.
        if let Some(units) = &self.units {
            for (name, _, prefix) in &pending {
                units.adopt_recorded_consumer(name, prefix).await?;
            }
        }
        for (name, folder, prefix) in pending {
            let Some(mut domain) = open_registered_domain(
                Arc::clone(&self.store),
                prefix,
                self.config,
                self.anchor.clone(),
                &name,
                self.units.as_ref(),
                self.copy_of.clone(),
            )
            .await?
            else {
                continue;
            };
            domain.folder = folder;
            let domain = Arc::new(domain);
            domain.join_unit().await;
            let tables = domain.tables().await;
            domain.start_late_arrival_following();
            let mut routes = self.routes.write();
            routes.refresh(&domain, tables);
            routes.datasets.insert(name, domain);
        }
        Ok(())
    }

    pub(super) async fn dataset_for_read(&self, name: &str) -> CatalogResult<Arc<Domain>> {
        if let Some(copy) = &self.copy_of {
            self.discover_dataset_on_lookup(name).await?;
            let opened = {
                let routes = self.routes.read();
                routes
                    .by_name
                    .get(name)
                    .or_else(|| routes.datasets.get(name))
                    .cloned()
            };
            if let Some(domain) = opened {
                return Ok(domain);
            }
            if self.dataset_registration(name).await.is_some() {
                return Err(CatalogError::DatasetNotArrived {
                    dataset: name.to_string(),
                    location: Arc::clone(&copy.configured_address),
                });
            }
        }
        Ok(self.for_name(name))
    }

    pub(super) async fn discover_dataset_on_lookup(&self, name: &str) -> CatalogResult<()> {
        if self.routes.read().by_name.contains_key(name) {
            return Ok(());
        }
        let existing = self.routes.read().datasets.get(name).cloned();
        if let Some(domain) = existing {
            if domain
                .late_arrival_follower
                .as_ref()
                .is_some_and(|follower| follower.ready())
            {
                let tables = domain.tables().await;
                self.routes.write().refresh(&domain, tables);
            }
            return Ok(());
        }
        self.registry.follow_commits("", 0).await?;
        self.open_new_dataset_logs(Some(name)).await
    }

    pub(crate) async fn dataset_revision(&self, table_id: &str) -> u64 {
        self.for_table(table_id)
            .inner
            .take()
            .await
            .followed(0)
            .revision
    }

    /// The number of the last commit this process made to `table_id`'s dataset
    /// log since its checkpoint, or 0 when it made none: one per head written,
    /// unlike [`Self::dataset_revision`], which counts the changes applied.
    #[cfg(test)]
    pub(crate) async fn test_last_commit(&self, table_id: &str) -> u64 {
        self.for_table(table_id)
            .inner
            .take()
            .await
            .since_floor
            .last()
            .map_or(0, |(commit, _)| *commit)
    }

    /// Whether a change buffered on `table_id`'s dataset log is waiting to join
    /// another change's commit.
    #[cfg(test)]
    pub(crate) async fn test_joining(&self, table_id: &str) -> bool {
        self.for_table(table_id).test_joining().await
    }

    /// Status of the copy's served state. The caller holds the publication
    /// read lock through the provider reload so it uses this same revision.
    pub(crate) async fn published_late_arrival_commits(
        &self,
        table_id: &str,
        served_revision: u64,
    ) -> FollowedCommits {
        self.for_table(table_id)
            .inner
            .take()
            .await
            .followed(served_revision)
    }

    pub(crate) fn late_arrival_lag(&self, table_id: &str) -> Option<LateArrivalLag> {
        let domain = self.routes.read().by_table.get(table_id).cloned()?;
        domain
            .late_arrival_follower
            .as_ref()
            .map(|follower| follower.lag())
    }

    pub(crate) fn late_arrival_publication(
        &self,
        table_id: &str,
    ) -> Option<Arc<tokio::sync::RwLock<()>>> {
        let domain = self.routes.read().by_table.get(table_id).cloned()?;
        domain
            .late_arrival_follower
            .as_ref()
            .map(|follower| Arc::clone(&follower.publication))
    }

    /// Wait until dataset `name` is registered, following the registry and
    /// opening the logs of the datasets it gains, or until this instance writes
    /// the registry itself, which then creates the dataset.
    ///
    /// Instances started together with one Spicepod all load the dataset, and
    /// the one writing the registry creates it, so this instance waits while
    /// the registry still gains datasets, and a renewal period after its last
    /// one, for up to four lease durations. When the registry stays the same
    /// that long, or keeps changing longer, the instance writing it may not
    /// load the dataset at all, as an instance still running the
    /// previous Spicepod in a rolling update that adds the dataset does not:
    /// this instance then asks for the registry's lease, which its holder hands
    /// over at its next renewal, and creates the dataset itself. A create the
    /// handoff interrupts on the holder is fenced, and starts again
    /// ([`Self::create_dataset_retrying`]).
    async fn wait_for_registration(&self, name: &str) -> CatalogResult<()> {
        let lease = self.lease_duration();
        let unit = self.registry.unit.clone();
        let started = tokio::time::Instant::now();
        // The registry's progress defers the request only this long, about
        // as long as instances started together take to load a Spicepod: a
        // writer that keeps registering other datasets, but never this one, is
        // asked all the same.
        let patience = started + lease * 4;
        let mut deadline = patience;
        let mut next_request = started + lease / 3;
        let mut registered = self.registry.positions_under(REGISTRY).await.len();
        // Withdraws the last request when the wait ends, however it ends.
        let mut requested = unit
            .as_ref()
            .map(|unit| super::unit::HandoffRequested::new(Arc::clone(unit)));
        loop {
            if self.registry.data_writes.allows() {
                // Datasets the previous holder registered before it handed the
                // registry over are opened, so this instance creates none of
                // them a second time.
                return self.open_new_dataset_logs(None).await;
            }
            if self.copy_of.is_some() {
                self.discover_dataset_on_lookup(name).await?;
            } else {
                self.registry.follow_commits("", 0).await?;
                self.open_new_dataset_logs(None).await?;
            }
            if self.routes.read().by_name.contains_key(name) {
                return Ok(());
            }
            let now = tokio::time::Instant::now();
            // The registry gained datasets: its writer is loading them, and
            // may reach this one.
            let now_registered = self.registry.positions_under(REGISTRY).await.len();
            if now_registered != registered {
                registered = now_registered;
                if now < patience {
                    next_request = (now + lease / 3).min(patience);
                    deadline = deadline.max(now + lease * 4);
                }
            }
            if now >= deadline {
                let holder = unit.as_ref().and_then(|unit| unit.holder_elsewhere());
                return Err(invalid(unregistered_dataset_message(
                    name,
                    holder.as_deref(),
                    &self.location(),
                )));
            }
            if now >= next_request
                && let Some(requested) = &mut requested
            {
                // Bounded, so a stalled write does not hold the wait past its
                // deadline; a request cut short is withdrawn all the same.
                let _ = tokio::time::timeout(lease / 6, requested.request()).await;
                next_request = now + lease;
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

    /// Whether dataset `name` is reading its state back after a commit whose
    /// outcome is unknown, or after another instance fenced it: its reads wait
    /// until it finishes, and its changes are refused. `false` when no log
    /// holds the dataset.
    #[doc(hidden)]
    #[must_use]
    pub fn is_reading_back(&self, name: &str) -> bool {
        self.routes
            .read()
            .datasets
            .get(name)
            .is_some_and(|domain| domain.inner.reading_back.lock().is_some())
    }

    /// Table membership for accelerator initialization, which retries pending
    /// recovery itself. Other datasets' logs do not participate in this lookup.
    ///
    /// # Errors
    ///
    /// Returns a catalog read error, including pending recovery when the table's
    /// committed state cannot yet be read.
    #[doc(hidden)]
    pub async fn contains_table_for_initialization(&self, name: &str) -> CatalogResult<bool> {
        if self.copy_of.is_some() {
            self.discover_dataset_on_lookup(name).await?;
        }
        Ok(self
            .for_name(name)
            .read_for_initialization()
            .await?
            .list_table_names()
            .iter()
            .any(|table| table == name))
    }

    /// Follow requests to reopen dataset `name` from what committed while this
    /// instance's role is unchanged: the value rises with each request
    /// ([`Self::reopen_table_once_readable`]). `None` when no log holds the
    /// dataset, except on a copy, which uses a registry watch until the dataset opens.
    #[must_use]
    pub fn reopen_watch(&self, name: &str) -> Option<tokio::sync::watch::Receiver<u64>> {
        self.routes
            .read()
            .datasets
            .get(name)
            .or_else(|| self.copy_of.as_ref().map(|_| &self.registry))
            .map(|domain| domain.reopens.subscribe())
    }

    /// Ask for the dataset that holds table `table_id` to be reopened from what
    /// committed ([`Self::reopen_watch`]), once its log serves reads again: a
    /// table whose write could not learn whether it committed may hold in
    /// memory a view its state does not have, and reopening it replaces that
    /// view with one built from the state. Waits for the log to read its state
    /// back first, so the reopened table sees the outcome.
    ///
    /// Every change of the table that is buffered or in flight settles first,
    /// committed or failed: a write cancelled while its commit was in flight
    /// leaves that commit running, and it can still land. A table reopened
    /// before it lands would not hold its rows, and a source replaying the
    /// rows it never acknowledged would then store them twice.
    ///
    /// # Errors
    ///
    /// Returns the read's error while the log still cannot serve reads, and
    /// asks for nothing.
    pub async fn reopen_table_once_readable(
        &self,
        table_id: &str,
    ) -> crate::catalog::CatalogResult<()> {
        self.settle_table_once_readable(table_id).await?;
        self.for_table(table_id)
            .reopens
            .send_modify(|requests| *requests = requests.wrapping_add(1));
        Ok(())
    }

    /// Settle every change of table `table_id` that is buffered or in
    /// flight, committed or failed, then read its log's state back, so a
    /// table opened afterwards sees every change of it that committed and
    /// none can land later. [`Self::reopen_table_once_readable`] without the
    /// request to reopen, for a table that is being replaced already.
    ///
    /// # Errors
    ///
    /// Returns the read's error while the log still cannot serve reads.
    pub async fn settle_table_once_readable(
        &self,
        table_id: &str,
    ) -> crate::catalog::CatalogResult<()> {
        let domain = self.for_table(table_id);
        // Its outcome does not matter here: a change that failed will never
        // commit, and a log stopped by an unknown outcome is read back below.
        if let Err(error) = domain
            .group_flush(Some(table_id), super::group_commit::Flush::All)
            .await
        {
            tracing::debug!(
                table_id,
                %error,
                "a table's pending changes settled without committing before it was reopened"
            );
        }
        domain.read().await?;
        Ok(())
    }

    /// Follow whether this instance writes dataset `name`: `true` while it
    /// does, changing when another instance takes it over or this one does.
    /// `None` when no log holds the dataset, except on a copy, which always
    /// reports that it cannot write.
    #[must_use]
    pub fn writer_watch(&self, name: &str) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.routes
            .read()
            .datasets
            .get(name)
            .or_else(|| self.copy_of.as_ref().map(|_| &self.registry))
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

    /// The datasets reading from the change source consumer `consumer` are
    /// exactly `datasets`, so one writer lease holds them all, and none is
    /// written until all are. A catalog declares the tables it finds, on every
    /// discovery, before it opens any new one. A no-op where no lease is held:
    /// this instance then writes every dataset.
    pub fn declare_consumer(&self, consumer: &str, datasets: &[String]) {
        if let Some(units) = &self.units {
            units.set_consumer_members(consumer, datasets);
        }
    }

    /// Dataset `dataset` will not open in this process: the runtime refused
    /// it, or stopped retrying its load. The datasets that share its change
    /// source consumer stop waiting for it and are written without it. A no-op
    /// where no lease is held.
    pub fn refuse_dataset(&self, dataset: &str) {
        if let Some(units) = &self.units {
            units.refuse(dataset);
        }
    }

    /// Follow which instance writes dataset `name`, by the identity its write
    /// unit's lease names: this instance's own while it writes the dataset.
    /// `None` for a dataset that is not open, or whose log has no writer
    /// lease; the value is `None` until the lease has been read, while it
    /// names no holder, and once this instance stops writing a dataset whose
    /// unit it declined. A copy keeps a watch without an instance ID.
    #[must_use]
    pub fn writer_identity(
        &self,
        name: &str,
    ) -> Option<tokio::sync::watch::Receiver<Option<Arc<str>>>> {
        if self.copy_of.is_some() {
            return Some(self.registry.writer.subscribe());
        }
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
    /// The data path of dataset folder `folder` when `base_path` is in the
    /// dataset folders of this catalog's location, `None` when it is not.
    /// # Errors
    /// Returns an error when the URL cannot name another path.
    fn in_folder(&self, folder: &str, base_path: &str) -> CatalogResult<Option<String>> {
        let Some((url, key)) = url::Url::parse(base_path).ok().and_then(|url| {
            let key = object_key_of_url(&url).ok()?;
            key.prefix_matches(&self.datasets).then_some((url, key))
        }) else {
            return Ok(None);
        };
        let url_of = |key: &Path| {
            url_of_object_key(&url, key)
                .ok_or_else(|| invalid(format!("the data path '{base_path}' is not an object URL")))
        };
        if !under_anchor(self.anchor.as_deref(), &url_of(&key)?) {
            return Ok(None);
        }
        let key = self.datasets.clone().join(folder).join("data");
        Ok(Some(url_of(&key)?.to_string()))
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
        dataset_data_key(self.anchor.as_deref(), &self.datasets, &url).is_some()
    }
}

/// Whether `canonical`, encoded from its key, is under the location URL `anchor`;
/// always so for a catalog that has none.
fn under_anchor(anchor: Option<&str>, canonical: &url::Url) -> bool {
    anchor.is_none_or(|anchor| {
        canonical
            .as_str()
            .strip_prefix(anchor)
            .is_some_and(|rest| rest.starts_with('/'))
    })
}

/// The key of `url`, a table's data path, in the store of the location whose
/// dataset folders are under `datasets`, for a catalog opened at `anchor`, when
/// it is a dataset folder's data there
/// ([`ObjectNativeCatalog::holds_data_at`]); `None` otherwise.
pub(crate) fn dataset_data_key(
    anchor: Option<&str>,
    datasets: &Path,
    url: &url::Url,
) -> Option<Path> {
    let key = object_key_of_url(url).ok()?;
    // Opened at a location URL: the data must be under that URL, not under
    // the same key prefix of another bucket. Both are compared as encoded
    // from their keys.
    if anchor.is_some()
        && !url_of_object_key(url, &key).is_some_and(|canonical| under_anchor(anchor, &canonical))
    {
        return None;
    }
    under_dataset_data(datasets, &key)?;
    Some(key)
}

/// The part of `key` under a dataset folder's data path,
/// `<datasets>/<folder>/data`, without the separating `/`: empty for the data
/// path itself, `None` when `key` is not under one.
pub(crate) fn under_dataset_data<'a>(datasets: &Path, key: &'a Path) -> Option<&'a str> {
    let (_folder, rest) = crate::object_relative(datasets, key)?.split_once('/')?;
    match rest.strip_prefix("data")? {
        "" => Some(""),
        under => under.strip_prefix('/'),
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Access, LeaseSettings, NativeCatalogConfig, WriteUnits};
    use object_store::{ObjectStore, memory::InMemory, path::Path};
    use std::sync::Arc;

    /// The errors a dataset that cannot be registered fails with name the
    /// instance that holds the registry, or what changed, and the fix.
    #[test]
    fn the_registration_errors_name_the_cause_and_the_fix() {
        let docs = "See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate";
        assert_eq!(
            super::unregistered_dataset_message("t2", Some("spice-0"), "s3://bucket/state"),
            format!(
                "Dataset 't2' (cayenne) is not in the state location 's3://bucket/state' yet, and instance 'spice-0' writes the location's dataset registry and did not hand it to this instance, so this instance cannot create the dataset. Check that instance 'spice-0' is running and can reach the state location, then retry loading the dataset. {docs}"
            )
        );
        assert_eq!(
            super::unregistered_dataset_message("t2", None, "s3://bucket/state"),
            format!(
                "Dataset 't2' (cayenne) is not in the state location 's3://bucket/state' yet, and another Spice instance writes the location's dataset registry and did not hand it to this instance, so this instance cannot create the dataset. Check that another Spice instance is running and can reach the state location, then retry loading the dataset. {docs}"
            )
        );
        assert_eq!(
            super::registered_log_unreadable_message("t2", "s3://bucket/state"),
            format!(
                "Dataset 't2' (cayenne) was created by another Spice instance in the state location 's3://bucket/state' while this instance created it, and its copy could not be read yet, so this instance does not serve the dataset yet. Retry loading the dataset. {docs}"
            )
        );
        assert_eq!(
            super::bookkeeping_changed_message("t2", "s3://bucket/state"),
            format!(
                "Dataset 't2' (cayenne) changed in the state location 's3://bucket/state' while this instance created it, so this instance did not register its copy. Retry loading the dataset. {docs}"
            )
        );
    }

    /// A `file://` state location has no anchor, so the duplicate-identity
    /// error must name the configured location rather than the object key of
    /// the registry.
    #[test]
    fn the_duplicate_identity_error_names_the_configured_file_location() {
        let location = "file:///var/lib/spice/state/cayenne/v1";
        let prefix = Path::from("var/lib/spice/state/cayenne/v1/catalog");
        assert_eq!(super::location_anchor(location, &prefix), None);
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = NativeCatalogConfig {
            access: Access::Leased(LeaseSettings {
                duration: std::time::Duration::from_secs(60),
                identity: Some("w"),
                process: Some("p"),
            }),
            ..NativeCatalogConfig::default()
        };
        let shown: Arc<str> = Arc::from("file:///var/lib/spice/state");
        let units = super::units_for(&store, &prefix, config, WriteUnits::default(), Some(&shown))
            .expect("a leased catalog has write units");
        assert_eq!(units.location(), "file:///var/lib/spice/state");
        let unnamed = super::units_for(&store, &prefix, config, WriteUnits::default(), None)
            .expect("a leased catalog has write units");
        assert_eq!(unnamed.location(), prefix.as_ref());
    }

    /// Dataset `orders`, dropped and created again, over one location.
    struct Recreated {
        store: Arc<dyn ObjectStore>,
    }

    impl Recreated {
        fn new() -> Self {
            Self {
                store: Arc::new(InMemory::new()),
            }
        }

        async fn open(&self, identity: &'static str) -> super::ObjectNativeCatalog {
            self.open_with(
                identity,
                std::time::Duration::from_secs(60),
                std::time::Duration::from_millis(100),
            )
            .await
        }

        async fn open_with(
            &self,
            identity: &'static str,
            lease: std::time::Duration,
            dropped_grace: std::time::Duration,
        ) -> super::ObjectNativeCatalog {
            super::ObjectNativeCatalog::open_or_create_at_with_config(
                Arc::clone(&self.store),
                Path::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
                NativeCatalogConfig {
                    access: Access::Leased(LeaseSettings {
                        duration: lease,
                        identity: Some(identity),
                        process: Some(identity),
                    }),
                    dropped_grace,
                    ..NativeCatalogConfig::default()
                },
            )
            .await
            .expect("open the catalog")
        }

        /// Wait until `catalog` writes the registry and the log it routes `orders` to.
        async fn wait_until_writes(catalog: &super::ObjectNativeCatalog) {
            let log = catalog.routes.read().datasets.get("orders").cloned();
            Self::wait_until(&log.expect("the log of orders")).await;
            Self::wait_until(&catalog.registry).await;
        }

        /// Wait until this process writes `log`.
        async fn wait_until(log: &super::Domain) {
            let started = std::time::Instant::now();
            while !log.data_writes.allows() {
                assert!(
                    started.elapsed().as_secs() < 20,
                    "precondition: the instance writes the log"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }

        fn options(name: &str, path: String) -> crate::metadata::CreateTableOptions {
            crate::metadata::CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: path,
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            }
        }

        /// Create `orders` at `path`, and return its table's id, path and log.
        async fn create(
            catalog: &super::ObjectNativeCatalog,
            path: String,
        ) -> (String, String, Path) {
            Self::create_named(catalog, "orders", path)
                .await
                .expect("create orders")
        }

        async fn create_named(
            catalog: &super::ObjectNativeCatalog,
            name: &str,
            path: String,
        ) -> crate::catalog::CatalogResult<(String, String, Path)> {
            use crate::catalog::MetadataCatalog;
            let id = catalog.create_table(Self::options(name, path)).await?;
            let path = catalog.get_table(name).await?.path;
            let log = catalog.dataset_log(name).expect("its log");
            assert_eq!(
                path,
                format!("s3://bucket/{log}/data"),
                "its data and its log share a folder"
            );
            Ok((id, path, log))
        }

        fn new_path(catalog: &super::ObjectNativeCatalog) -> String {
            format!(
                "s3://bucket/{}/{}/data",
                catalog.datasets_prefix(),
                super::new_dataset_folder("orders")
            )
        }

        async fn stored_under(&self, prefix: &Path) -> Vec<Path> {
            use futures::TryStreamExt;
            self.store
                .list(Some(prefix))
                .map_ok(|object| object.location)
                .try_collect()
                .await
                .expect("list the folder")
        }

        async fn drop_and_wait_until_deleted(
            &self,
            catalog: &super::ObjectNativeCatalog,
            log: &Path,
        ) {
            use crate::catalog::MetadataCatalog;
            assert!(catalog.drop_table("orders").await.expect("drop orders"));
            self.wait_until_deleted(log).await;
        }

        async fn wait_until_deleted(&self, log: &Path) {
            let started = std::time::Instant::now();
            while !self.stored_under(log).await.is_empty() {
                assert!(
                    started.elapsed().as_secs() < 30,
                    "the dropped folder is deleted"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
    }

    /// A create given the path of a dataset dropped since the path was read
    /// creates its log in a folder of its own, on the instance that dropped the
    /// dataset and on another.
    #[tokio::test]
    async fn a_create_given_a_dropped_datasets_path_uses_a_folder_of_its_own() {
        let location = Recreated::new();
        let writer = location.open("w").await;
        let (first_id, dropped, first) =
            Recreated::create(&writer, Recreated::new_path(&writer)).await;
        location.drop_and_wait_until_deleted(&writer, &first).await;

        let (second_id, _, second) = Recreated::create(&writer, dropped.clone()).await;
        assert_ne!(
            second, first,
            "a log was created again at a dropped log's path"
        );
        assert_ne!(second_id, first_id);
        assert_eq!(location.stored_under(&first).await, Vec::<Path>::new());

        location.drop_and_wait_until_deleted(&writer, &second).await;
        writer.release_writer_leases().await;
        let other = location.open("x").await;
        let (third_id, live, third) = Recreated::create(&other, dropped).await;
        assert!(third != first && third != second, "{third}");
        assert_eq!(location.stored_under(&first).await, Vec::<Path>::new());

        // The log is live, so a restart opens the dataset in its folder.
        other.release_writer_leases().await;
        drop(other);
        let restarted = location.open("x").await;
        assert_eq!(
            Recreated::create(&restarted, live.clone()).await,
            (third_id, live, third)
        );
    }

    /// An instance drops a dataset only once it writes both the dataset and the
    /// registry. It does not ask for the registry while another instance writes the
    /// dataset. Then the instance that writes the registry hands it over when asked,
    /// and while it cannot, the refused drop leaves the table as it is.
    #[tokio::test]
    async fn a_drop_changes_nothing_until_this_instance_writes_the_registry() {
        use crate::catalog::MetadataCatalog;
        for registry_writer_runs in [true, false] {
            let location = Recreated::new();
            let grace = std::time::Duration::from_millis(100);
            let lease = std::time::Duration::from_secs(if registry_writer_runs { 2 } else { 60 });
            let first = location.open_with("first", lease, grace).await;
            Recreated::create(&first, Recreated::new_path(&first)).await;
            let second = location
                .open_with("second", std::time::Duration::from_secs(2), grace)
                .await;
            let orders = |catalog: &super::ObjectNativeCatalog| {
                let log = catalog.routes.read().datasets.get("orders").cloned();
                log.expect("the log of orders")
            };
            let refused = second.drop_table("orders").await;
            assert!(
                matches!(
                    refused,
                    Err(crate::CatalogError::WrittenByAnotherInstance { .. })
                ),
                "{refused:?}"
            );
            orders(&first).decline_lease().await;
            let first = registry_writer_runs.then_some(first);
            Recreated::wait_until(&orders(&second)).await;
            assert_eq!(
                second.registry.writer_generation().await,
                None,
                "precondition: the first instance writes the registry"
            );

            let dropped = second.drop_table("orders").await;
            let stored = second.get_table("orders").await;
            if registry_writer_runs {
                assert!(matches!(dropped, Ok(true)), "{dropped:?}");
                assert!(
                    matches!(stored, Err(crate::CatalogError::TableNotFound { .. })),
                    "{stored:?}"
                );
            } else {
                assert!(
                    matches!(
                        dropped,
                        Err(crate::CatalogError::WrittenByAnotherInstance { .. })
                    ),
                    "{dropped:?}"
                );
                assert_eq!(stored.expect("the table is kept").table_name, "orders");
            }
            drop(first);
        }
    }

    /// The same while the dropped folder waits to be deleted: the create does
    /// not take it, and it is still deleted.
    #[tokio::test]
    async fn a_create_does_not_take_a_dropped_folder_that_waits_to_be_deleted() {
        use crate::catalog::MetadataCatalog;
        let location = Recreated::new();
        let writer = location.open("w").await;
        let (first_id, dropped, first) =
            Recreated::create(&writer, Recreated::new_path(&writer)).await;
        let deletions = Arc::new(tokio::sync::RwLock::new(()));
        writer.register_deletion_holds(&first_id, super::TableDeletionHolds::new(&deletions));
        let hold = deletions.read().await;
        assert!(writer.drop_table("orders").await.expect("drop orders"));
        let (id, path, second) = Recreated::create(&writer, dropped).await;
        assert_ne!(second, first);
        assert!(
            !location.stored_under(&first).await.is_empty(),
            "precondition: the dropped folder still waits to be deleted"
        );
        let stored = location.stored_under(&second).await;
        drop(hold);
        let started = std::time::Instant::now();
        while !location.stored_under(&first).await.is_empty() {
            assert!(
                started.elapsed().as_secs() < 30,
                "the dropped folder is deleted"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            location.stored_under(&second).await,
            stored,
            "the deletion took something of the new dataset's"
        );
        let opened = location.open("n").await;
        let table = opened.get_table("orders").await.expect("orders");
        assert_eq!(
            (table.table_id, table.path, opened.dataset_log("orders")),
            (id, path, Some(second)),
            "(table, data path, log) as another instance opens it"
        );
    }

    /// Whichever way a path names a folder in the location, no create puts a
    /// log or data in that folder.
    #[tokio::test]
    async fn a_create_uses_no_folder_its_path_names_however_it_is_spelled() {
        let location = Recreated::new();
        let writer = location.open("w").await;
        let (_, dropped, first) = Recreated::create(&writer, Recreated::new_path(&writer)).await;
        location.drop_and_wait_until_deleted(&writer, &first).await;

        for (name, path) in [
            ("trailing_slash", format!("{dropped}/")),
            ("other_dataset", dropped.clone()),
            ("query", format!("{dropped}?version=1")),
            ("no_data_folder", format!("s3://bucket/{first}")),
        ] {
            let created = Recreated::create_named(&writer, name, path).await;
            let (_, _, log) = created.expect(name);
            assert_ne!(log, first, "{name}");
        }
        // A URL that cannot carry another path is refused.
        let refused = Recreated::create_named(&writer, "orders", format!("s3:{first}/data"))
            .await
            .expect_err("no data path");
        assert!(
            refused.to_string().contains("is not an object URL"),
            "{refused}"
        );
        assert_eq!(location.stored_under(&first).await, Vec::<Path>::new());
    }

    /// A path in another bucket is that dataset's own location, whatever its key,
    /// so a create keeps it.
    #[tokio::test]
    async fn a_create_keeps_a_data_path_in_another_bucket() {
        use crate::catalog::MetadataCatalog;
        let writer = Recreated::new().open("w").await;
        let path = "s3://other-bucket/state/cayenne/v1/datasets/orders/data";
        writer
            .create_table(Recreated::options("orders", path.to_string()))
            .await
            .expect("create orders");
        assert_eq!(writer.get_table("orders").await.expect("orders").path, path);
    }

    /// The same create again, here or on another instance, finds the dataset the
    /// first one made, though its data path names another folder.
    #[tokio::test]
    async fn a_repeated_create_finds_the_dataset_whatever_folder_its_path_names() {
        use crate::catalog::MetadataCatalog;
        let location = Recreated::new();
        let writer = location.open("w").await;
        let path = format!("s3://bucket/{}/orders/data", writer.datasets_prefix());
        let options = || {
            let mut options = Recreated::options("orders", path.clone());
            options.vortex_config.settings_change = crate::metadata::SettingsChangeAction::Rebuild;
            options
        };
        let id = writer.create_table(options()).await.expect("create orders");
        let stored = writer.get_table("orders").await.expect("orders").path;
        let other = location.open("n").await;
        for (instance, catalog) in [("the same instance", &writer), ("another", &other)] {
            let again = catalog
                .create_table(options())
                .await
                .unwrap_or_else(|error| panic!("create again on {instance}: {error}"));
            assert_eq!(again, id, "{instance}");
            let table = catalog.get_table("orders").await.expect("orders");
            assert_eq!(table.path, stored, "{instance}");
        }
    }

    /// Another instance's drop stops after the table is gone and before the dataset is
    /// unregistered. The next create, on an instance that opened the log before the
    /// drop or after it, finishes the drop and uses a new folder.
    #[tokio::test]
    async fn a_create_after_an_interrupted_drop_uses_a_new_folder() {
        use crate::catalog::MetadataCatalog;
        const LEASE: std::time::Duration = std::time::Duration::from_secs(1);
        const GRACE: std::time::Duration = std::time::Duration::from_secs(60);
        for opened_before in [true, false] {
            let location = Recreated::new();
            let writer = location.open_with("w", LEASE, GRACE).await;
            let proposed = Recreated::new_path(&writer);
            let built_from = |setting: &str, value: &str| {
                let mut options = Recreated::options("orders", proposed.clone());
                options.vortex_config.definition = Some(Arc::new(
                    crate::definition::DatasetDefinition::new("app").with_setting(setting, value),
                ));
                options
            };
            let first_id = writer
                .create_table(built_from("refresh_mode", "full"))
                .await
                .expect("create orders");
            let first = writer.dataset_log("orders").expect("its log");
            let early = location.open_with("o", LEASE, GRACE).await;
            let log = writer.for_name("orders");
            assert!(log.drop_table("orders").await.expect("drop the table"));
            writer.release_writer_leases().await;
            drop((log, writer));
            let other = if opened_before {
                early
            } else {
                early.release_writer_leases().await;
                drop(early);
                location.open_with("p", LEASE, GRACE).await
            };
            Recreated::wait_until_writes(&other).await;

            // Built from another definition, as a dataset dropped to be rebuilt is.
            let id = other
                .create_table(built_from("refresh_mode", "append"))
                .await
                .expect("create orders again");
            let path = other.get_table("orders").await.expect("orders").path;
            let second = other.dataset_log("orders").expect("its log");
            assert_ne!(second, first, "opened before the drop: {opened_before}");
            assert_ne!(id, first_id);
            assert!(
                location
                    .stored_under(&first)
                    .await
                    .contains(&first.clone().join(super::DROPPED)),
                "the dropped folder is marked for deletion"
            );
            let opened = location.open("n").await;
            let table = opened.get_table("orders").await.expect("orders");
            assert_eq!(
                (table.table_id, table.path, opened.dataset_log("orders")),
                (id, path, Some(second)),
                "opened before the drop: {opened_before}"
            );
        }
    }

    /// A drop on an instance that opened the location before the dataset was created
    /// again drops the new dataset, so a load that starts over starts empty. The
    /// instance opened it before the first drop, or after that drop removed the table
    /// and before it unregistered the dataset, or before the dataset existed.
    #[tokio::test]
    async fn a_drop_drops_the_dataset_another_instance_created_since() {
        use crate::catalog::MetadataCatalog;
        const LEASE: std::time::Duration = std::time::Duration::from_secs(1);
        const GRACE: std::time::Duration = std::time::Duration::from_secs(60);
        for opened in ["before the drop", "during the drop", "before any create"] {
            let location = Recreated::new();
            let writer = location.open_with("w", LEASE, GRACE).await;
            let proposed = Recreated::new_path(&writer);
            let open_when = async |now: &str| {
                if now == opened {
                    Some(location.open_with("o", LEASE, GRACE).await)
                } else {
                    None
                }
            };
            let early = open_when("before any create").await;
            let (_, _, first) = Recreated::create(&writer, proposed.clone()).await;
            let before = open_when("before the drop").await;
            let log = writer.for_name("orders");
            assert!(log.drop_table("orders").await.expect("drop the table"));
            let during = open_when("during the drop").await;
            let (second_id, _, second) = Recreated::create(&writer, proposed.clone()).await;
            assert_ne!(second, first);
            writer.release_writer_leases().await;
            drop((log, writer));
            let other = early.or(before).or(during).expect("one instance");
            let routed = (opened != "before any create").then(|| first.clone());
            assert_eq!(
                other.dataset_log("orders"),
                routed,
                "precondition: {opened}"
            );
            Recreated::wait_until(&other.registry).await;

            assert!(
                other.drop_table("orders").await.expect("drop orders"),
                "opened {opened}: the drop found no dataset"
            );
            let (third_id, _, third) = Recreated::create(&other, proposed).await;
            assert!(
                third != first && third != second,
                "opened {opened}: {third}"
            );
            assert_ne!(third_id, second_id, "opened {opened}");
        }
    }

    /// The registry named a log when an instance began to open the location, and that
    /// log was deleted and the dataset created again before the instance looked for it:
    /// the instance leaves the new dataset registered.
    #[tokio::test]
    async fn an_open_leaves_a_dataset_created_again_meanwhile_registered() {
        use crate::catalog::MetadataCatalog;
        use object_store::ObjectStoreExt as _;
        const LEASE: std::time::Duration = std::time::Duration::from_secs(1);
        let grace = std::time::Duration::from_millis(100);
        let location = Recreated::new();
        let writer = location.open_with("w", LEASE, grace).await;
        let proposed = Recreated::new_path(&writer);
        let (_, _, first) = Recreated::create(&writer, proposed.clone()).await;

        let reads = Arc::new(object_store_sim::fault::FaultStore::new(Arc::clone(
            &location.store,
        )));
        let gated = first.clone();
        reads.gate_reads(move |path| path.prefix_matches(&gated));
        let slow = Recreated {
            store: Arc::clone(&reads) as Arc<dyn ObjectStore>,
        };
        let opening = tokio::spawn(async move { slow.open_with("o", LEASE, grace).await });
        tokio::time::timeout(std::time::Duration::from_secs(20), reads.wait_gated(1))
            .await
            .expect("precondition: the open looks for the first log");

        location.drop_and_wait_until_deleted(&writer, &first).await;
        let (id, path, second) = Recreated::create(&writer, proposed).await;
        writer.release_writer_leases().await;
        drop(writer);
        // The opening instance takes the registry over, and with it the new entry: its
        // takeover follows the lease, and moves the registry's head.
        let registry = Path::from("state/cayenne/v1/catalog/head");
        let head = || async {
            let head = location.store.head(&registry).await.expect("its head");
            head.e_tag
        };
        let released = head().await;
        let started = std::time::Instant::now();
        while head().await == released {
            assert!(
                started.elapsed().as_secs() < 20,
                "precondition: the opening instance takes the registry over"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tokio::time::sleep(LEASE).await;
        reads.open_reads();
        tokio::time::timeout(std::time::Duration::from_secs(20), opening)
            .await
            .expect("the open returns")
            .expect("join the open")
            .release_writer_leases()
            .await;

        let opened = location.open("n").await;
        let table = opened.get_table("orders").await.expect("orders");
        assert_eq!(
            (table.table_id, table.path, opened.dataset_log("orders")),
            (id, path, Some(second)),
            "(table, data path, log)"
        );
    }

    /// A dataset this instance serves, whose registry entry a later version of Spice
    /// rewrote, keeps no other dataset from being created or dropped.
    #[tokio::test]
    async fn an_unreadable_entry_of_a_served_dataset_stops_no_other_dataset() {
        use crate::catalog::MetadataCatalog;
        let location = Recreated::new();
        let writer = location.open("w").await;
        let (_, path, _) = Recreated::create(&writer, Recreated::new_path(&writer)).await;
        let unreadable = Some(b"unreadable".to_vec());
        writer
            .registry
            .commit_actions(vec![super::position(super::REGISTRY, "orders", unreadable)])
            .await
            .expect("rewrite the entry");
        assert!(!writer.drop_table("lines").await.expect("drop no dataset"));
        Recreated::create_named(&writer, "lines", path)
            .await
            .expect("create lines");
        assert!(writer.drop_table("lines").await.expect("drop lines"));
    }

    /// An instance that still routes a partitioned dataset to its dropped log creates
    /// no partition table on it.
    #[tokio::test]
    async fn a_dropped_log_takes_no_partition_table() {
        use crate::catalog::MetadataCatalog;
        const LEASE: std::time::Duration = std::time::Duration::from_secs(1);
        const GRACE: std::time::Duration = std::time::Duration::from_secs(60);
        let location = Recreated::new();
        let writer = location.open_with("w", LEASE, GRACE).await;
        let mut parent = Recreated::options("orders", Recreated::new_path(&writer));
        parent.partition_column = Some("id".to_string());
        writer.create_table(parent).await.expect("create orders");
        let other = location.open_with("o", LEASE, GRACE).await;
        let path = other.get_table("orders").await.expect("orders").path;
        assert!(writer.drop_table("orders").await.expect("drop orders"));
        writer.release_writer_leases().await;
        Recreated::wait_until_writes(&other).await;

        let refused = other
            .create_table(Recreated::options("orders_id=1", path))
            .await;
        assert!(
            matches!(
                &refused,
                Err(crate::catalog::CatalogError::TableNotFound { table_name })
                    if table_name == "orders"
            ),
            "{refused:?}"
        );
        assert_eq!(other.for_name("orders").tables().await, Vec::new());
    }

    /// An instance opened the dataset before another one dropped it, takes the
    /// dropped log's lease before its folder is deleted, and creates the dataset
    /// again: it uses a new folder, which the deletion leaves alone.
    #[tokio::test]
    async fn an_instance_that_routes_to_a_dropped_log_creates_the_dataset_in_a_new_folder() {
        use crate::catalog::MetadataCatalog;
        const LEASE: std::time::Duration = std::time::Duration::from_secs(1);
        const GRACE: std::time::Duration = std::time::Duration::from_secs(5);
        let location = Recreated::new();
        let writer = location.open_with("w", LEASE, GRACE).await;
        let (first_id, dropped, first) =
            Recreated::create(&writer, Recreated::new_path(&writer)).await;
        let other = location.open_with("o", LEASE, GRACE).await;
        assert_eq!(other.dataset_log("orders"), Some(first.clone()));

        let dropped_at = std::time::Instant::now();
        assert!(writer.drop_table("orders").await.expect("drop orders"));
        writer.release_writer_leases().await;
        Recreated::wait_until_writes(&other).await;
        assert!(
            dropped_at.elapsed() < GRACE,
            "precondition: before the deletion"
        );
        assert!(
            !location.stored_under(&first).await.is_empty(),
            "precondition: the dropped folder is not deleted yet"
        );

        let (id, path, second) = Recreated::create(&other, dropped).await;
        assert_ne!(
            second, first,
            "created in the folder that waits to be deleted"
        );
        assert_ne!(id, first_id);
        location.wait_until_deleted(&first).await;

        other.release_writer_leases().await;
        drop(other);
        let opened = location.open("n").await;
        let table = opened.get_table("orders").await.expect("orders");
        assert_eq!(
            (table.table_id, table.path, opened.dataset_log("orders")),
            (id, path, Some(second)),
            "(table, data path, log) once the dropped folder is deleted"
        );
    }

    /// An instance that still routes the dataset to its dropped log, and loads it
    /// after another instance created it again, opens the dataset that one created,
    /// before and after the dropped folder is deleted.
    #[tokio::test]
    async fn an_instance_that_routes_to_a_dropped_log_loads_the_dataset_created_again() {
        use crate::catalog::MetadataCatalog;
        let location = Recreated::new();
        let writer = location.open("w").await;
        let (_, dropped, first) = Recreated::create(&writer, Recreated::new_path(&writer)).await;
        let before = location.open("b").await;
        let after = location.open("a").await;
        for other in [&before, &after] {
            assert_eq!(other.dataset_log("orders"), Some(first.clone()));
        }
        assert!(writer.drop_table("orders").await.expect("drop orders"));
        let again = Recreated::create(&writer, dropped.clone()).await;
        assert_ne!(again.2, first);
        assert_eq!(Recreated::create(&before, dropped.clone()).await, again);
        location.wait_until_deleted(&first).await;
        assert_eq!(Recreated::create(&after, dropped).await, again);
    }

    /// An instance that still follows a dropped log never finds another log at
    /// its path, and one that opens after the dataset is created again reads it
    /// from its new folder.
    #[tokio::test]
    async fn a_replica_of_a_dropped_dataset_never_finds_another_log_at_its_path() {
        use crate::catalog::MetadataCatalog;
        let location = Recreated::new();
        let writer = location.open("w").await;
        let (first_id, dropped, first) =
            Recreated::create(&writer, Recreated::new_path(&writer)).await;
        let replica = location.open("r").await;
        assert_eq!(
            replica.dataset_log("orders"),
            Some(first.clone()),
            "precondition: another instance follows it"
        );
        location.drop_and_wait_until_deleted(&writer, &first).await;
        let (second_id, path, second) = Recreated::create(&writer, dropped).await;

        let followed = replica.follow_commits(&first_id, 0).await;
        eprintln!("the replica of the dropped log follows: {followed:?}");
        let found = replica
            .get_table("orders")
            .await
            .map(|table| table.table_id);
        eprintln!("the replica of the dropped log finds: {found:?}, created again as {second_id}");
        for answer in [followed.map(drop), found.map(drop)] {
            let error = format!("{:?}", answer.expect_err("the dropped log answered"));
            assert!(
                error.contains("NotFound") && error.contains(first.as_ref()),
                "not the dropped log's missing object: {error}"
            );
        }
        assert_eq!(
            location.stored_under(&first).await,
            Vec::<Path>::new(),
            "a log is stored at the path a replica still follows"
        );
        assert_ne!(first, second);

        let opened = location.open("n").await;
        let table = opened.get_table("orders").await.expect("orders");
        assert_eq!(
            (table.table_id, table.path, opened.dataset_log("orders")),
            (second_id, path, Some(second)),
            "(table, data path, log)"
        );
    }
}
