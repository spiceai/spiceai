/*
Copyright 2025 The Spice.ai OSS Authors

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

//! Decides and opens a dataset's Cayenne metastore.

use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use super::{
    AccelerationCreationFailedSnafu, RefreshMode, data_in_state_location,
    placed_acceleration_dropped_message, placed_dataset_folder, resolved_refresh_mode,
    spice_data_base_path,
};
use cayenne::metastore::object_native::{
    Access, LeaseSettings, NativeCatalogConfig, ObjectNativeCatalog, ReplicatedLocation, WriteUnits,
};
use data_accelerator_api::{AccelerationSource, DataAccelerator};
use futures::FutureExt;
use runtime_acceleration::acceleration::Mode;
use runtime_acceleration::sidecar::{AcceleratorSidecar, OpenOption};
use runtime_checkpoint_api::CheckpointError;
use runtime_checkpoint_sqlite::SqliteSidecar;
use runtime_component::ClusterRole;
use runtime_state_location::{
    CheckAttempt, CheckError, LocationStore, StateFeature, StateLocationCheck, StateLocationRole,
    canonical_location,
};
use snafu::prelude::*;
use spicepod::component::runtime::{StateLocation, StateSource};
use tokio::sync::OnceCell;

use super::{
    AccelerationInitializationFailedSnafu, CAYENNE_MIGRATION_DOCS, CayenneAccelerator, Error,
    InvalidConfigurationSnafu, NativeCatalogCell, Result, TursoMetastoreOnDiskSnafu,
    UnsupportedSetting, ensure_setting_supported, native_sidecar, overlapping_metastore_dir,
    path_exists,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Metastore {
    Sqlite,
    ObjectNative,
}

/// The shared catalog and the native handle used by checkpoint sidecars.
pub(super) struct OpenedCatalog {
    pub(super) catalog: Arc<dyn cayenne::MetadataCatalog>,
    native: Option<Arc<ObjectNativeCatalog>>,
}

impl OpenedCatalog {
    /// The object-native catalog, when the dataset is in the state location.
    pub(super) fn native(&self) -> Option<&Arc<ObjectNativeCatalog>> {
        self.native.as_ref()
    }
}

const OBJECT_NATIVE_DIR: &str = "object_native";

pub(super) use cayenne::CAYENNE_VNEXT_PARAM;

/// The `SQLite` database a Cayenne metastore lives in, inside its metadata
/// directory. Every metastore connection string in this file ends in this name.
pub(super) const METASTORE_DB_FILE: &str = "cayenne.db";

/// The `cayenne_metastore` value that selected the retired Turso metastore.
const TURSO_METASTORE: &str = "turso";

/// The warning for a dataset that still sets `cayenne_metastore: turso` over a metastore
/// Turso did not write. The param has no effect, so the dataset loads and the warning says
/// to remove it.
fn turso_metastore_param_warning(dataset: &str) -> String {
    format!(
        "Dataset '{dataset}' sets `cayenne_metastore: turso`, which is no longer supported and has no effect: \
        the dataset uses the built-in metastore. Remove `cayenne_metastore` from this dataset. \
        See: {CAYENNE_MIGRATION_DOCS}"
    )
}

/// Whether the `cayenne_metastore: turso` warning for `dataset` has yet to be emitted: once
/// per dataset, however often its load is retried or the Spicepod reloaded.
fn turso_metastore_param_unreported(dataset: &str) -> bool {
    static REPORTED: LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

    REPORTED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(dataset.to_string())
}

/// Whether the metastore at `db_path` was written by the retired Turso metastore.
///
/// Turso's MVCC journal mode stamps `0xFF` into both file-format version bytes of the
/// database header (offsets 18 and 19), where `SQLite` writes 1 (rollback journal) or
/// 2 (WAL), and keeps its commit log beside the database in `cayenne.db-log`. Either
/// one marks the catalog as Turso's.
///
/// `SQLite` refuses to open such a file ("file is not a database"), so this check is
/// not what keeps the catalog from being misread. It turns that refusal into an error
/// that says what to do, and it runs before anything opens or creates the database, so
/// the Turso files are left exactly as they were.
///
/// A header that cannot be read is reported as not Turso: opening the database
/// reports that failure itself.
async fn is_turso_metastore(db_path: &Path) -> bool {
    use tokio::io::AsyncReadExt;

    const FILE_FORMAT_VERSION_OFFSET: usize = 18;
    const MVCC_FILE_FORMAT_VERSION: [u8; 2] = [0xFF, 0xFF];

    let mut log_path = db_path.as_os_str().to_owned();
    log_path.push("-log");
    if tokio::fs::try_exists(&log_path).await.unwrap_or(false) {
        return true;
    }

    let Ok(mut file) = tokio::fs::File::open(db_path).await else {
        return false;
    };
    let mut header = [0_u8; FILE_FORMAT_VERSION_OFFSET + MVCC_FILE_FORMAT_VERSION.len()];
    if file.read_exact(&mut header).await.is_err() {
        return false;
    }
    header[FILE_FORMAT_VERSION_OFFSET..] == MVCC_FILE_FORMAT_VERSION
}

impl CayenneAccelerator {
    /// Get or create the shared in-memory (`memdb`) catalog for `mode: memory`
    /// tables. The DSN uses `SQLite`'s `memdb` VFS keyed by this accelerator's
    /// instance id, so the metastore lives entirely in RAM (nothing on disk) and
    /// distinct accelerator instances stay isolated.
    pub(super) async fn get_or_create_memory_catalog(
        &self,
    ) -> Result<Arc<dyn cayenne::MetadataCatalog>> {
        let connection_string =
            format!("sqlite://file:/cayenne-mem-{}?vfs=memdb", self.instance_id);
        Self::init_cayenne_catalog(&self.memory_catalog, connection_string).await
    }

    /// Whether the local SQLite metastore database exists.
    pub(super) fn metadata_db_exists(&self, source: &dyn AccelerationSource) -> bool {
        let metadata_dir = self.metadata_dir_for(source.acceleration());
        let metadata_db_path = format!("{metadata_dir}/{METASTORE_DB_FILE}");
        PathBuf::from(metadata_db_path).exists()
    }

    /// Open a concrete catalog for transactions spanning a dataset's partitions.
    pub(super) async fn open_partition_catalog(
        metadata_dir: &str,
    ) -> Result<Arc<cayenne::CayenneCatalog>> {
        // Relies on metastore selection keeping `partition_by` on SQLite.
        let catalog_connection_string = format!("sqlite://{metadata_dir}/{METASTORE_DB_FILE}");
        let catalog_concrete: Arc<cayenne::CayenneCatalog> = Arc::new(
            cayenne::CayenneCatalog::new(catalog_connection_string)
                .boxed()
                .context(AccelerationInitializationFailedSnafu)?,
        );
        // Initialize the catalog (creates tables if needed)
        cayenne::MetadataCatalog::init(catalog_concrete.as_ref())
            .await
            .boxed()
            .context(AccelerationInitializationFailedSnafu)?;

        Ok(catalog_concrete)
    }

    /// Lazily initialize a Cayenne catalog into `cell` from `connection_string`,
    /// sharing the init/`OnceCell` machinery between the file-mode and memory-mode
    /// catalog getters.
    pub(super) async fn init_cayenne_catalog(
        cell: &OnceCell<Arc<dyn cayenne::MetadataCatalog>>,
        connection_string: String,
    ) -> Result<Arc<dyn cayenne::MetadataCatalog>> {
        cell.get_or_try_init(move || {
            let connection_string = connection_string;
            async move {
                let catalog = Arc::new(
                    cayenne::CayenneCatalog::new(connection_string)
                        .boxed()
                        .context(AccelerationInitializationFailedSnafu)?,
                ) as Arc<dyn cayenne::MetadataCatalog>;

                catalog
                    .init()
                    .await
                    .boxed()
                    .context(AccelerationInitializationFailedSnafu)?;

                Ok::<Arc<dyn cayenne::MetadataCatalog>, Error>(catalog)
            }
        })
        .await
        .map(Arc::clone)
    }

    /// Refuse a configuration whose recreate would delete the shared metastore — see
    /// [`overlapping_metastore_dir`] for the shape and how the defaults reach it.
    ///
    /// Called at open time, where the operator can still fix the spicepod, and again
    /// immediately before each recursive delete: at open time neither directory need
    /// exist yet, so the resolution falls back to a lexical one, and an overlap that
    /// only a symlink reveals appears once the directories are real.
    ///
    /// A path that cannot be placed refuses the recreate. The guard's whole job is to
    /// prove the delete cannot reach the metastore, and it cannot prove that about a
    /// path it failed to resolve.
    pub(super) async fn ensure_metastore_outside_data_dir(
        source: &dyn AccelerationSource,
        data_dir: &str,
    ) -> Result<()> {
        // With `cayenne_vnext` enabled, the object-native metastore lives in the state
        // location, which is `.spice/data` when `runtime.state.location` is unset.
        // Disabled, Cayenne reads no metastore there, so the state location is not
        // checked.
        let state_dir = if Self::vnext_enabled(source)? {
            Some(object_native_location(source)?)
        } else {
            None
        };
        let state_dir = state_dir
            .and_then(|state| url::Url::parse(&state.location).ok())
            .filter(|url| url.scheme() == "file")
            .and_then(|url| url.to_file_path().ok())
            .map(|path| path.to_string_lossy().into_owned());
        let metadata_dir = Self::resolve_metadata_dir(source.acceleration());
        let candidates = std::iter::once((metadata_dir, false))
            .chain(state_dir.map(|state_dir| (state_dir, true)));
        for (metastore_dir, is_state_location) in candidates {
            let overlap = overlapping_metastore_dir(data_dir, &metastore_dir)
                .await
                .map_err(|source_error| Error::CayenneDirsUnresolvable {
                    table_name: source.name().to_string(),
                    data_dir: data_dir.to_string(),
                    metadata_dir: metastore_dir.clone(),
                    source: source_error,
                })?;
            if let Some((data, metastore)) = overlap {
                let table_name = source.name().to_string();
                let data_dir = data.to_string_lossy().into_owned();
                let metastore = metastore.to_string_lossy().into_owned();
                return Err(if is_state_location {
                    Error::StateLocationInsideDataDir {
                        table_name,
                        data_dir,
                        state_dir: metastore,
                    }
                } else {
                    Error::MetastoreInsideDataDir {
                        table_name,
                        data_dir,
                        metadata_dir: metastore,
                    }
                });
            }
        }
        Ok(())
    }

    /// Whether `runtime.params.cayenne_vnext` is `enabled`: new file-mode datasets
    /// then use the object-native metastore.
    pub(super) fn vnext_enabled(source: &dyn AccelerationSource) -> Result<bool> {
        cayenne::vnext_enabled(&source.app().runtime.params).map_err(|error| {
            Error::InvalidConfiguration {
                detail: Arc::from(error.to_string()),
            }
        })
    }

    /// The metastore holding `source`'s file-mode acceleration.
    ///
    /// With `runtime.params.cayenne_vnext` on, every dataset goes to the
    /// object-native metastore: one an earlier release kept on SQLite loads from its
    /// source there, as a new one does, and its SQLite copy is not opened.
    ///
    /// With the flag off it is SQLite: a dataset SQLite holds is served from it, a
    /// new one is created there, and one only the object-native metastore holds is
    /// refused unless `mode: file_create` reloads it into SQLite.
    ///
    /// On an object-store state location, the executors of a cluster share each
    /// dataset through it as instances on one location do: the one holding its
    /// writer lease writes all of it and the others serve it as replicas, and a
    /// cluster scheduler opens none: it keeps an empty table on SQLite in its own
    /// directory, which it neither loads nor reads. On a `file://` location, which
    /// can be a different disk on each node, every dataset of a cluster scheduler
    /// or executor stays on SQLite under the flag. A partitioned dataset in the
    /// object-native metastore keeps its partitions in its one table, tagging each
    /// data file with its key; on SQLite it keeps a child table per key.
    pub(super) async fn metastore_type_for(
        &self,
        source: &dyn AccelerationSource,
        metadata_dir: &str,
    ) -> Result<Metastore> {
        // A `mode: memory` table keeps its metastore in RAM.
        if !source.is_file_accelerated() {
            return Ok(Metastore::Sqlite);
        }
        let requested = Self::vnext_enabled(source)?;
        // A cluster on a `file://` state location keeps SQLite under the flag: its
        // executors may each see a different disk at that path, while the
        // object-native metastore allows one writer per dataset log.
        let clustered = self.clustered_on_local_location(source);
        // A cluster scheduler opens no acceleration of a dataset or view: the
        // runtime stands an empty table in for it, since its queries run on the
        // executors. Should one ask anyway, it never opens the state location,
        // where its executors share the dataset.
        if !clustered && matches!(self.cluster_role, Some(ClusterRole::Scheduler)) {
            return Ok(Metastore::Sqlite);
        }
        let vnext = requested && !clustered;
        let recreated = source
            .acceleration()
            .is_some_and(|acceleration| acceleration.mode == Mode::FileCreate);
        let table_name = source.name().to_string();
        if vnext {
            ensure_object_native_supported(source).await?;
        }
        // With the flag on, a copy an earlier release kept in the SQLite metastore is
        // neither read nor written, not even opened (opening it writes its files):
        // the dataset loads from its source into the object-native metastore, and that
        // copy stays as the release left it, for a rollback. With the flag off, a
        // dataset SQLite holds is served from it, as the release would serve it, even
        // when the object-native metastore holds a later copy; deciding that needs
        // nothing from the state location, which may be unreachable.
        //
        // A dataset no refresh loads (refresh mode `disabled`, such as a `sink`) is the
        // exception under the flag: its rows arrived by write and its source cannot give
        // them back, so a copy SQLite holds keeps serving from SQLite rather than leaving
        // those rows behind for an empty acceleration in the object-native metastore.
        // A cluster executor on an object-store location shares its datasets through
        // it, so it keeps no such copy: one left on its disk is not opened, as above, and
        // serves again with the flag off. A cluster forwards no write that goes
        // only to an acceleration, so no executor copy holds rows that arrived
        // by write.
        if vnext
            && self
                .keeps_written_rows_on_sqlite(source, metadata_dir)
                .await?
        {
            self.vnext_notice(&table_name, "keeps the SQLite Cayenne metastore although `runtime.params.cayenne_vnext` is enabled: its rows arrived by write rather than from its source, so the new metastore could not load them again.");
            return Ok(Metastore::Sqlite);
        }
        if !vnext && self.sqlite_holds(source, metadata_dir).await? {
            if requested {
                self.vnext_notice(&table_name, "uses the SQLite Cayenne metastore although `runtime.params.cayenne_vnext` is enabled, because the new metastore does not support cluster mode yet.");
            }
            return Ok(Metastore::Sqlite);
        }
        // A table only the object-native catalog holds stays there: with the flag off
        // it is refused rather than created empty on SQLite. With the flag off, the
        // state location is read only on an instance that has used the catalog.
        // A caching population is disposable: with the flag off it starts again on
        // SQLite rather than being refused for a copy in this instance's catalog.
        let in_native = if caches_locally(source) && !vnext {
            false
        } else {
            self.existing_native_catalog_holds(metadata_dir, source, &table_name)
                .await?
        };
        // Without the flag, an instance that never used the object-native metastore
        // keeps SQLite after one local check.
        if !vnext && !in_native {
            if requested {
                self.vnext_notice(&table_name, "uses the SQLite Cayenne metastore although `runtime.params.cayenne_vnext` is enabled, because the new metastore does not support cluster mode yet.");
            }
            return Ok(Metastore::Sqlite);
        }
        if in_native {
            ensure!(
                !clustered || recreated,
                InvalidConfigurationSnafu {
                    detail: Arc::from(format!(
                        "Dataset '{table_name}' is accelerated in the object-native Cayenne metastore, which does not support cluster mode yet. Run it outside a cluster to keep serving it, or start it once with `acceleration.mode: file_create` to reload it from its source into the SQLite metastore."
                    )),
                }
            );
            if !vnext
                && !caches_locally(source)
                && let Some(catalog) = self.opened_native_catalog(source)
                && let Some(copy) = catalog.copy_of()
            {
                return InvalidConfigurationSnafu {
                    detail: Arc::from(replica_vnext_disabled_message(
                        &table_name,
                        &copy.recorded_address,
                    )),
                }
                .fail();
            }
            ensure!(
                vnext || recreated,
                InvalidConfigurationSnafu {
                    detail: Arc::from(format!(
                        "Dataset '{table_name}' is accelerated in the object-native Cayenne metastore, but `runtime.params.{CAYENNE_VNEXT_PARAM}` is not enabled, and an existing acceleration is not moved to the SQLite metastore. Set `runtime.params.{CAYENNE_VNEXT_PARAM}: enabled` to keep serving it, or start it once with `acceleration.mode: file_create` to reload it from its source into the SQLite metastore."
                    )),
                }
            );
        }
        // `cayenne_file_path` places only a SQLite copy: one kept on SQLite above still
        // uses it, so only a dataset in the object-native metastore is told it is ignored.
        if vnext {
            self.ignored_file_path_notice(source);
            self.ignored_cdc_durability_notice(source);
        }
        // `mode: file_create` with the flag disabled drops the object-native copy
        // and recreates the table, which then lands in SQLite.
        Ok(Metastore::ObjectNative)
    }

    /// Warns, once per dataset, that `cayenne_file_path` no longer places the
    /// acceleration: under `runtime.params.cayenne_vnext` its data is in the state
    /// location, and a copy an earlier release kept at that path is left there.
    fn ignored_file_path_notice(&self, source: &dyn AccelerationSource) {
        let set = source.acceleration().is_some_and(|acceleration| {
            acceleration
                .params
                .get("cayenne_file_path")
                .is_some_and(|value| !value.trim().is_empty())
        });
        let dataset = source.name().to_string();
        if set
            && self
                .vnext_notices
                .lock()
                .insert(format!("{dataset}\0cayenne_file_path"))
        {
            let location = object_native_location(source)
                .map_or_else(|_| String::new(), |location| location.location);
            let message = if caches_locally(source) {
                ignored_caching_file_path_message(&dataset, &location)
            } else {
                ignored_file_path_message(&dataset, &location)
            };
            // The accelerator crate's own target is below the default log level;
            // this line is for the operator.
            tracing::warn!(target: "spiced::acceleration::cayenne", "{message}");
        }
    }

    /// Warns, once per dataset, that `cayenne_cdc_durability` no longer applies:
    /// in the state location a CDC row is visible once its commit lands there, on
    /// the writer as on every replica.
    fn ignored_cdc_durability_notice(&self, source: &dyn AccelerationSource) {
        let Some(param) = source.acceleration().and_then(|acceleration| {
            crate::CDC_DURABILITY_PARAMS
                .into_iter()
                .find(|key| acceleration.params.contains_key(*key))
        }) else {
            return;
        };
        let dataset = source.name().to_string();
        if self
            .vnext_notices
            .lock()
            .insert(format!("{dataset}\0{param}"))
        {
            // The accelerator crate's own target is below the default log level;
            // this line is for the operator.
            tracing::warn!(
                target: "spiced::acceleration::cayenne",
                "{}",
                ignored_obsolete_param_message(&dataset, param)
            );
        }
    }

    fn vnext_notice(&self, dataset: &str, outcome: &str) {
        if self.vnext_notices.lock().insert(dataset.to_string()) {
            // The accelerator crate's own target is below the default log level;
            // this line is for the operator, like the auto-tuned config line.
            tracing::info!(target: "spiced::acceleration::cayenne", "Dataset '{dataset}' {outcome}");
        }
    }

    /// Whether this instance is a node of a cluster whose state location is not
    /// an object store ([`state_location_is_object_store`]). A `file://` path
    /// can be a different disk on each node, so its datasets stay on `SQLite`
    /// and each executor keeps its own copy of its partitions.
    pub(super) fn clustered_on_local_location(&self, source: &dyn AccelerationSource) -> bool {
        self.cluster_role.is_some() && !state_location_is_object_store(&source.app())
    }

    /// Whether `source`'s acceleration keeps its metastore and data files in the
    /// shared state location, as [`Self::metastore_type_for`] decides when the
    /// dataset opens: a file-mode acceleration under
    /// `runtime.params.cayenne_vnext` the object-native metastore can hold,
    /// other than a caching population, which keeps them in this instance's own
    /// directory, or a single instance's copy of written rows kept on `SQLite`.
    /// On a cluster scheduler, which opens no acceleration, it is whether its
    /// executors keep the dataset in the location.
    pub(super) async fn keeps_state_in_location(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<bool> {
        if !executors_share(source) || self.clustered_on_local_location(source) {
            return Ok(false);
        }
        ensure_object_native_supported(source).await?;
        let metadata_dir = self.metadata_dir_for(source.acceleration());
        Ok(!self
            .keeps_written_rows_on_sqlite(source, &metadata_dir)
            .await?)
    }

    /// Whether `source` stays on the copy an earlier release kept in the `SQLite`
    /// metastore under `runtime.params.cayenne_vnext`: a single instance's
    /// dataset no refresh loads (refresh mode `disabled`, such as a `sink`),
    /// whose rows arrived by write and which its source cannot give back. A
    /// cluster executor keeps no such copy (see [`Self::metastore_type_for`]).
    async fn keeps_written_rows_on_sqlite(
        &self,
        source: &dyn AccelerationSource,
        metadata_dir: &str,
    ) -> Result<bool> {
        let written = self.cluster_role.is_none()
            && source.acceleration().is_some_and(|acceleration| {
                resolved_refresh_mode(source, acceleration) == RefreshMode::Disabled
            });
        Ok(written && self.sqlite_holds(source, metadata_dir).await?)
    }

    /// Whether the `SQLite` metastore in `metadata_dir` holds `source`'s table,
    /// opening it only when its file exists.
    async fn sqlite_holds(
        &self,
        source: &dyn AccelerationSource,
        metadata_dir: &str,
    ) -> Result<bool> {
        Ok(path_exists(format!("{metadata_dir}/cayenne.db")).await
            && self
                .catalog_holds(
                    metadata_dir,
                    Metastore::Sqlite,
                    source,
                    &source.name().to_string(),
                )
                .await?)
    }

    async fn catalog_holds(
        &self,
        metadata_dir: &str,
        metastore_type: Metastore,
        source: &dyn AccelerationSource,
        table_name: &str,
    ) -> Result<bool> {
        let catalog = self
            .get_or_create_catalog(metadata_dir, metastore_type, source)
            .await?;
        if let Some(native) = &catalog.native {
            return native
                .contains_table_for_initialization(table_name)
                .await
                .boxed()
                .context(AccelerationInitializationFailedSnafu);
        }
        Ok(catalog
            .catalog
            .list_table_names()
            .await
            .boxed()
            .context(AccelerationInitializationFailedSnafu)?
            .iter()
            .any(|name| name == table_name))
    }

    pub(super) async fn get_or_create_catalog(
        &self,
        metadata_dir: &str,
        metastore_type: Metastore,
        source: &dyn AccelerationSource,
    ) -> Result<OpenedCatalog> {
        match metastore_type {
            Metastore::ObjectNative => {
                let location = object_native_location(source)?;
                let cell = self.native_catalog_cell(source, &location.location);
                let native = Self::init_object_native_catalog(
                    &cell,
                    source,
                    location,
                    |secrets, location, replica| async move {
                        build_native_location_store(secrets, &location, replica).await
                    },
                )
                .await?;
                // Every dataset refused before this catalog opened. One refused
                // later applies itself, as it finds the catalog open. `source`
                // is opening, as after a Spicepod edit repaired it, so its own
                // refusal no longer holds: its unit waits for it again once it
                // opens.
                {
                    let mut refused = self.refused_datasets.lock();
                    refused.remove(&source.name().to_string());
                    for dataset in refused.iter() {
                        native.refuse_dataset(dataset);
                    }
                }
                Ok(OpenedCatalog {
                    catalog: Arc::clone(&native) as Arc<dyn cayenne::MetadataCatalog>,
                    native: Some(native),
                })
            }
            Metastore::Sqlite => {
                let connection_string = format!("sqlite://{metadata_dir}/{METASTORE_DB_FILE}");
                let cell = {
                    let mut catalogs = self.catalogs.lock();
                    Arc::clone(
                        catalogs
                            .entry(connection_string.clone())
                            .or_insert_with(|| Arc::new(OnceCell::new())),
                    )
                };
                let catalog = Self::init_cayenne_catalog(&cell, connection_string).await?;
                Ok(OpenedCatalog {
                    catalog,
                    native: None,
                })
            }
        }
    }

    fn native_catalog_cell(
        &self,
        source: &dyn AccelerationSource,
        location: &str,
    ) -> NativeCatalogCell {
        if caches_locally(source) {
            return Arc::clone(&self.instance_catalog);
        }
        let key = native_catalog_key(location);
        if let Some(cell) = self.native_catalogs.read().get(&key) {
            return Arc::clone(cell);
        }
        Arc::clone(self.native_catalogs.write().entry(key).or_default())
    }

    pub(super) fn opened_native_catalog(
        &self,
        source: &dyn AccelerationSource,
    ) -> Option<Arc<ObjectNativeCatalog>> {
        if caches_locally(source) {
            return self.instance_catalog.get().cloned();
        }
        let location = effective_state_location(&source.app()).ok()?;
        self.native_catalogs
            .read()
            .get(&native_catalog_key(&location.location))?
            .get()
            .cloned()
    }

    /// The shared file-mode catalog for `source`, once [`Self::ensure_supported_metastore`]
    /// has ruled out a retired Turso metastore, in the metastore
    /// [`Self::metastore_type_for`] chooses.
    pub(super) async fn catalog_for_source(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<Arc<dyn cayenne::MetadataCatalog>> {
        self.ensure_supported_metastore(source).await?;
        let metadata_dir = self.metadata_dir_for(source.acceleration());
        let metastore_type = self.metastore_type_for(source, &metadata_dir).await?;
        self.get_or_create_catalog(&metadata_dir, metastore_type, source)
            .await
            .map(|opened| opened.catalog)
    }

    /// Refuses a dataset whose metastore on disk the retired Turso metastore wrote, and
    /// warns, once per dataset, about one that still sets `cayenne_metastore: turso`.
    ///
    /// A Turso catalog has to be deleted and every dataset in it reloaded, so it fails
    /// the dataset before anything opens, creates, or changes a file. Otherwise the param
    /// has no effect: the dataset runs on the `SQLite` metastore and loads, including in
    /// `mode: memory`, which never had a Turso metastore to select.
    pub(super) async fn ensure_supported_metastore(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<()> {
        let acceleration = source.acceleration();
        if source.is_file_accelerated() {
            let metadata_dir = self.metadata_dir_for(acceleration);
            let metastore_path = Path::new(&metadata_dir).join(METASTORE_DB_FILE);
            if is_turso_metastore(&metastore_path).await {
                return TursoMetastoreOnDiskSnafu {
                    dataset: Arc::from(source.name().to_string()),
                    metastore_path: metastore_path.to_string_lossy().into_owned(),
                    metadata_dir,
                }
                .fail();
            }
        }

        let configured_turso = acceleration
            .and_then(|acceleration| acceleration.params.get("cayenne_metastore"))
            .is_some_and(|metastore| metastore.trim().eq_ignore_ascii_case(TURSO_METASTORE));
        let dataset = source.name().to_string();
        if configured_turso && turso_metastore_param_unreported(&dataset) {
            tracing::warn!(
                target: "spiced::acceleration::cayenne",
                "{}",
                turso_metastore_param_warning(&dataset)
            );
        }
        Ok(())
    }

    /// Get or create the object-native catalog, with no SQL metastore. Its head log
    /// is kept in the `cayenne/v1/` folder of the state location
    /// ([`effective_state_location`]): `runtime.state.location`, or `.spice/data`
    /// when that is unset.
    async fn init_object_native_catalog<F>(
        cell: &OnceCell<Arc<cayenne::metastore::object_native::ObjectNativeCatalog>>,
        source: &dyn AccelerationSource,
        location: StateLocation,
        build_store: impl FnOnce(
            Arc<tokio::sync::RwLock<runtime_secrets::Secrets>>,
            StateLocation,
            bool,
        ) -> F
        + Send,
    ) -> Result<Arc<cayenne::metastore::object_native::ObjectNativeCatalog>>
    where
        F: Future<Output = Result<LocationStore>> + Send,
    {
        let app = source.app();
        let location_url = location.location.clone();
        let instance_local = caches_locally(source);
        let replica = shared_location_replica(source, &location, instance_local).await?;
        let secrets = source.secrets();
        let catalog = cell
            .get_or_try_init(move || async move {
                // Datasets that share a change source's consumer are written
                // by one instance together, so a consumer is never split. The
                // consumer is named by the resolved slot, so it is decided
                // before any store is opened.
                let mut groups = WriteUnits::default();
                if replica.is_none() {
                    for dataset in &app.datasets {
                        if let Some(consumer) =
                            runtime_acceleration::acceleration::shared_change_consumer(
                                dataset, &secrets,
                            )
                            .await
                            .boxed()
                            .context(AccelerationInitializationFailedSnafu)?
                        {
                            groups.insert(dataset.name.clone(), consumer);
                        }
                    }
                }
                // One client for the location.
                let LocationStore {
                    store,
                    prefix,
                    identity,
                    unfinished_uploads,
                } = build_store(secrets, location.clone(), replica.is_some()).await?;
                let prefix = object_store::path::Path::parse(&prefix)
                    .boxed()
                    .context(AccelerationInitializationFailedSnafu)?;
                // The location's requests are measured, the logs' apart from the data
                // files'. This instance's own catalog is not `runtime.state.location`,
                // whose request metrics would otherwise count its local requests.
                let (log_store, data_store) = if instance_local {
                    (Arc::clone(&store), store)
                } else {
                    (
                        runtime_state_location::metrics::metered(
                            Arc::clone(&store),
                            runtime_state_location::StateFeature::CayenneMetastore,
                        ),
                        runtime_state_location::metrics::metered(
                            store,
                            runtime_state_location::StateFeature::CayenneData,
                        ),
                    )
                };
                let prefix = prefix.join("v1").join("catalog");
                let config = NativeCatalogConfig {
                    access: if instance_local {
                        Access::Writer
                    } else {
                        Access::Leased(LeaseSettings::default())
                    },
                    ..NativeCatalogConfig::default()
                };
                let (opened, data_store) = if let Some((check, copy_of)) = replica {
                    let log_store = check.guard(StateFeature::CayenneMetastore, log_store);
                    let data_store = check.guard(StateFeature::CayenneData, data_store);
                    (
                        ObjectNativeCatalog::open_read_replica_at(
                            log_store, prefix, copy_of, config,
                        )
                        .await,
                        data_store,
                    )
                } else {
                    let catalog_location =
                        format!("{}/cayenne/v1", location.location.trim_end_matches('/'));
                    (
                        ObjectNativeCatalog::open_or_create_at_with_units(
                            log_store,
                            prefix,
                            &catalog_location,
                            config,
                            groups,
                        )
                        .await,
                        data_store,
                    )
                };
                let native = opened
                    .map_err(|error| open_failure(&location.location, instance_local, error))?
                    .with_data_store(data_store);
                let native = match unfinished_uploads {
                    Some(uploads) => native.with_unfinished_uploads(uploads),
                    None => native,
                };
                // The node disk cache reads data files through the meter, so the
                // data requests measured are the cache's misses.
                let native = match cayenne::disk_cache::process_disk_cache_or_open()
                    .await
                    .zip(identity)
                {
                    Some((cache, identity)) => native.with_disk_cache(cache, &identity.namespace()),
                    None => native,
                };
                let catalog = Arc::new(native);
                cayenne::MetadataCatalog::init(catalog.as_ref())
                    .await
                    .map_err(|error| open_failure(&location.location, instance_local, error))?;
                Ok::<_, Error>(catalog)
            })
            .boxed()
            .await
            .map(Arc::clone)?;
        // A local record that this instance uses the catalog in the state location, so
        // a start with `cayenne_vnext` disabled finds it on local disk and reads the
        // state location only then. Caching populations need none: with the flag off
        // they start again on SQLite.
        let marker = native_marker_dir(source);
        if !instance_local
            && catalog.copy_of().is_none()
            && !path_exists(marker.join("state_location")).await
        {
            tokio::fs::create_dir_all(&marker)
                .await
                .boxed()
                .context(AccelerationInitializationFailedSnafu)?;
            tokio::fs::write(marker.join("state_location"), &location_url)
                .await
                .boxed()
                .context(AccelerationInitializationFailedSnafu)?;
        }
        Ok(catalog)
    }

    /// Initializes a `Cayenne` database for the dataset
    /// If the dataset is not file-accelerated, this is a no-op
    /// Creates the data directory if it doesn't exist
    /// Cayenne keeps its sidecar tables in the metastore database beside the dataset's
    /// Cayenne directory, not in the dataset's own store.
    pub(super) async fn open_checkpoint_sidecar(
        &self,
        source: &dyn AccelerationSource,
        open_option: OpenOption,
    ) -> Result<Arc<dyn AcceleratorSidecar>, CheckpointError> {
        {
            // Resolving the data directory validates the acceleration configuration; the
            // metastore path below is derived independently of it.
            self.file_path(source)
                .map_err(|source| CheckpointError::Store {
                    source: Box::new(source),
                })?;

            // The sidecar opens `cayenne.db` itself, so it refuses a Turso metastore
            // here as well as through the catalog.
            self.ensure_supported_metastore(source)
                .await
                .map_err(|source| CheckpointError::Store {
                    source: Box::new(source),
                })?;

            let metadata_dir = self.metadata_dir_for(source.acceleration());
            let metastore_type = self
                .metastore_type_for(source, &metadata_dir)
                .await
                .map_err(|source| CheckpointError::Store {
                    source: Box::new(source),
                })?;
            self.sidecar_in(source, &metadata_dir, metastore_type, open_option)
                .await
        }
    }
}

fn native_catalog_key(location: &str) -> String {
    canonical_location(location).unwrap_or_else(|_| location.to_owned())
}

/// Async equivalent of [`Path::exists`]: `true` only when the path is present.
/// I/O errors (including permission denied) are `false`, matching `Path::exists`,
/// so converting the accelerator's existence gates does not change who proceeds.
/// The local directory recording that this instance has used the object-native
/// catalog in the state location: in `source`'s `cayenne_metadata_dir`, or the
/// default metadata directory. Never under `cayenne_file_path`, which the
/// object-native metastore ignores, and where an earlier release's copy may be.
fn native_marker_dir(source: &dyn AccelerationSource) -> PathBuf {
    let metadata_dir = util::spice_paths::cayenne_metastore_dir(
        None,
        source
            .acceleration()
            .and_then(|acceleration| acceleration.params.get("cayenne_metadata_dir"))
            .map(String::as_str),
    );
    Path::new(&metadata_dir).join(OBJECT_NATIVE_DIR)
}

impl CayenneAccelerator {
    /// `source`'s sidecar in the `metastore_type` metastore under `metadata_dir`, which
    /// is where its dataset checkpoint, append cursor and connector offsets are kept.
    async fn sidecar_in(
        &self,
        source: &dyn AccelerationSource,
        metadata_dir: &str,
        metastore_type: Metastore,
        open_option: OpenOption,
    ) -> Result<Arc<dyn AcceleratorSidecar>, CheckpointError> {
        use datafusion_table_providers::sqlite::SqliteTableProviderFactory;

        if metastore_type == Metastore::ObjectNative {
            // The catalog in the state location is checked when it is opened.
            let opened = self
                .get_or_create_catalog(metadata_dir, metastore_type, source)
                .await
                .map_err(|source| CheckpointError::Store {
                    source: Box::new(source),
                })?;
            let Some(native) = opened.native else {
                return Err(CheckpointError::Store {
                    source: format!(
                        "Cayenne object-native catalog for dataset '{}' did not open",
                        source.name()
                    )
                    .into(),
                });
            };
            return Ok(Arc::new(native_sidecar::NativeSidecar::new(
                native,
                source.name().to_string(),
            )));
        }

        let metadata_db_path = format!("{metadata_dir}/{METASTORE_DB_FILE}");
        if open_option == OpenOption::OpenExisting {
            match tokio::fs::try_exists(&metadata_db_path).await {
                Ok(true) => {}
                Ok(false) => {
                    return Err(CheckpointError::NotFound {
                        source: format!(
                            "Cayenne metadata directory does not exist at {metadata_db_path}"
                        )
                        .into(),
                    });
                }
                Err(source) => {
                    return Err(CheckpointError::Store {
                        source: Box::new(source),
                    });
                }
            }
        }

        if let Some(parent) = std::path::Path::new(&metadata_db_path).parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|source| CheckpointError::Store {
                    source: Box::new(source),
                })?;
        }

        let sqlite_factory = SqliteTableProviderFactory::new();
        // As long as the metastore waits: a restore writes here while the restores of
        // other datasets in the same database hold its write lock.
        let pool = sqlite_factory
            .get_or_init_instance(
                Arc::from(metadata_db_path.as_str()),
                datafusion_table_providers::sql::db_connection_pool::Mode::File,
                std::time::Duration::from_millis(
                    cayenne::sqlite_metastore_config().busy_timeout_ms,
                ),
            )
            .await
            .map_err(|source| CheckpointError::Store {
                source: Box::new(source),
            })?;

        Ok(Arc::new(SqliteSidecar::new(
            Arc::new(pool),
            source.name().to_string(),
        )))
    }
    /// Clears the dataset checkpoint, append cursor and source positions `source` has
    /// in the `metastore_type` metastore, whose catalog does not hold its table: the
    /// table is about to be created there empty. A checkpoint or cursor left from a
    /// table that metastore held before (a `mode: file_create` drop, a dataset moved to
    /// the other metastore and back) would mark the empty table loaded and skip its
    /// initial load, and a source position would resume a connector that reads it after
    /// this point past every row the table lost. Kafka and Debezium read theirs when
    /// they are built, before the table opens. Without such a load record the positions
    /// stay: they are this start's own, as a connector records its consumer group
    /// before the table opens.
    pub(super) async fn clear_load_state_of_new_table(
        &self,
        source: &dyn AccelerationSource,
        metadata_dir: &str,
        metastore_type: Metastore,
    ) -> Result<()> {
        let table_name = source.name().to_string();
        // The SQLite sidecar is the dataset's own `cayenne.db` under its metadata
        // directory, which is not the shared catalog's when datasets set different
        // `cayenne_metadata_dir`s. With no such file there is no load record to clear.
        if metastore_type != Metastore::ObjectNative
            && !path_exists(&format!("{metadata_dir}/{METASTORE_DB_FILE}")).await
        {
            return Ok(());
        }
        let sidecar = self
            .sidecar_in(
                source,
                metadata_dir,
                metastore_type,
                OpenOption::OpenExisting,
            )
            .await
            .boxed()
            .context(AccelerationCreationFailedSnafu)?;
        let checkpoint = sidecar
            .dataset_checkpointer(runtime_acceleration::snapshot::SnapshotBehavior::Disabled)
            .await
            .boxed()
            .context(AccelerationCreationFailedSnafu)?;
        let cursor = sidecar
            .blob_checkpoint_store(runtime_checkpoint_api::APPEND_CURSOR_TABLE)
            .boxed()
            .context(AccelerationCreationFailedSnafu)?;
        let had_checkpoint = checkpoint.exists().await;
        let had_cursor = cursor
            .get()
            .await
            .boxed()
            .context(AccelerationCreationFailedSnafu)?
            .is_some();
        if had_checkpoint {
            checkpoint
                .delete()
                .await
                .context(AccelerationCreationFailedSnafu)?;
        }
        if had_cursor {
            cursor
                .delete()
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;
        }
        if had_checkpoint || had_cursor {
            sidecar
                .clear_source_positions()
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;
            tracing::info!(
                target: "spiced::acceleration::cayenne",
                "Dataset '{table_name}' (cayenne) has no table in its metastore, so it is created empty and loaded from its source; the load record left from an earlier table of the same name is cleared."
            );
        }
        Ok(())
    }
    /// Drops `table_name`'s copy in the object-native metastore, when one exists, for
    /// a `mode: file_create` start on `SQLite`, so the table it creates is new and the
    /// next start does not find the dataset in both metastores. A copy whose data is
    /// in the state location has its folder deleted by the catalog, as for any placed
    /// dataset that drops its acceleration; one at the data path shares the local
    /// directory the recreate deletes.
    pub(super) async fn drop_older_object_native_copy(
        &self,
        source: &dyn AccelerationSource,
        table_name: &str,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let metadata_dir = self.metadata_dir_for(source.acceleration());
        if !self
            .existing_native_catalog_holds(&metadata_dir, source, table_name)
            .await?
        {
            return Ok(());
        }
        let native = self
            .get_or_create_catalog(&metadata_dir, Metastore::ObjectNative, source)
            .await?
            .catalog;
        let placed = match native.get_table(table_name).await {
            Ok(stored) if data_in_state_location(native.as_ref(), &stored.path) => {
                Some(stored.path)
            }
            Ok(_) | Err(_) => None,
        };
        if native
            .drop_table(table_name)
            .await
            .boxed()
            .context(AccelerationInitializationFailedSnafu)?
        {
            tracing::info!(
                "Dropped the older object-native Cayenne table metadata for '{table_name}' (file_create mode)"
            );
        }
        if let Some(data_path) = placed.as_deref() {
            tracing::info!(
                target: "spiced::acceleration::cayenne",
                "{}",
                placed_acceleration_dropped_message(
                    table_name,
                    placed_dataset_folder(data_path),
                    true
                )
            );
        }
        Ok(())
    }

    /// Whether an object-native catalog already exists for `source` and holds
    /// `table_name`. It is opened only when it exists: deciding this never
    /// creates one.
    async fn existing_native_catalog_holds(
        &self,
        metadata_dir: &str,
        source: &dyn AccelerationSource,
        table_name: &str,
    ) -> Result<bool> {
        if self.opened_native_catalog(source).is_none() {
            // With the flag off, only an instance that has opened the object-native
            // catalog (its local marker) asks the state location; any other flag-off
            // dataset is decided by one local check and never reads the location.
            let vnext = Self::vnext_enabled(source)?
                && !matches!(self.cluster_role, Some(ClusterRole::Scheduler))
                && !self.clustered_on_local_location(source);
            if !vnext && !path_exists(native_marker_dir(source)).await {
                return Ok(false);
            }
            let location = object_native_location(source)?;
            // Executors of a cluster on a `file://` location run no check of it.
            let unchecked = caches_locally(source) || self.clustered_on_local_location(source);
            if shared_location_replica(source, &location, unchecked)
                .await?
                .is_some()
            {
                // A replica's missing registry is a catalog-open failure. It cannot
                // create a registry or decide that the location contains no tables.
                return self
                    .catalog_holds(metadata_dir, Metastore::ObjectNative, source, table_name)
                    .await;
            }
            let runtime_state_location::LocationStore { store, prefix, .. } =
                build_native_location_store(source.secrets(), &location, false).await?;
            let head = object_store::path::Path::parse(&prefix)
                .boxed()
                .context(AccelerationInitializationFailedSnafu)?
                .join("v1")
                .join("catalog")
                .join("head");
            match object_store::ObjectStoreExt::head(store.as_ref(), &head).await {
                Ok(_) => {}
                Err(object_store::Error::NotFound { .. }) => return Ok(false),
                Err(error) => {
                    return Err(open_failure(
                        &location.location,
                        caches_locally(source),
                        error,
                    ));
                }
            }
        }
        self.catalog_holds(metadata_dir, Metastore::ObjectNative, source, table_name)
            .await
    }
}

fn replica_vnext_disabled_message(dataset: &str, recorded_address: &str) -> String {
    format!(
        "Failed to load dataset '{dataset}' (cayenne): this instance is a read replica of '{recorded_address}' and serves the dataset as the writing deployment stored it. Set `runtime.params.cayenne_vnext: enabled` to serve it here. To recreate it with `acceleration.mode: file_create`, run it on the deployment that writes that location."
    )
}

pub(super) fn unfinished_startup_check_message(dataset: &str, location: &str) -> String {
    format!(
        "Failed to open dataset '{dataset}' (cayenne): state location '{location}' has not finished its startup check. This instance retries."
    )
}

/// Wait for the check of an explicitly configured shared location before
/// opening its store. The default local directory has no state-location check.
async fn shared_location_replica(
    source: &dyn AccelerationSource,
    location: &StateLocation,
    instance_local: bool,
) -> Result<Option<(Arc<StateLocationCheck>, ReplicatedLocation)>> {
    let check = source.state_location_check();
    if instance_local
        || match check {
            Some(check) => {
                check.location() != location.location
                    && native_catalog_key(check.location())
                        != native_catalog_key(&location.location)
            }
            None => source.app().runtime.state.is_none(),
        }
    {
        return Ok(None);
    }
    let check = check.ok_or_else(|| {
        pending_state(unfinished_startup_check_message(
            &source.name().to_string(),
            &location.location,
        ))
    })?;
    match check.wait_for_attempt().await {
        CheckAttempt::Refused(detail) => Err(Error::InvalidConfiguration { detail }),
        CheckAttempt::Retrying(error) => Err(check_failure(&location.location, &error)),
        CheckAttempt::Passed(StateLocationRole::Writer) => Ok(None),
        CheckAttempt::Passed(StateLocationRole::ReadReplica { recorded_address }) => Ok(Some((
            Arc::clone(check),
            ReplicatedLocation {
                recorded_address,
                configured_address: Arc::from(location.location.as_str()),
            },
        ))),
    }
}

async fn build_native_location_store(
    secrets: Arc<tokio::sync::RwLock<runtime_secrets::Secrets>>,
    location: &StateLocation,
    replica: bool,
) -> Result<runtime_state_location::LocationStore> {
    let runtime = tokio::runtime::Handle::current();
    let built = if replica {
        runtime_state_location::build_unmetered_replica_store(
            secrets,
            runtime,
            location,
            StateFeature::CayenneMetastore,
        )
        .await
    } else {
        runtime_state_location::build_unmetered_object_store(
            secrets,
            runtime,
            location,
            StateFeature::CayenneMetastore,
        )
        .await
    };
    built.boxed().context(AccelerationInitializationFailedSnafu)
}

/// The folder of `.spice/data` holding this instance's own object-native catalog
/// and data files, which no other instance reads.
/// Its name starts with a `.`, which no dataset's default data directory under
/// `.spice/data` can (a dataset name's `.` and `/` become `_` there), so a caching
/// dataset of any name keeps its own directory apart from this catalog.
const INSTANCE_STATE_DIR: &str = ".instance";

/// Whether `source` is a `refresh_mode: caching` population, which under
/// `runtime.params.cayenne_vnext` each instance fills from its own misses and keeps
/// in its own catalog: local to the instance, disposable, and never written by, or
/// forwarded to, the instance that writes the shared location.
pub(super) fn caches_locally(source: &dyn AccelerationSource) -> bool {
    source.acceleration().is_some_and(|acceleration| {
        resolved_refresh_mode(source, acceleration) == RefreshMode::Caching
    })
}

/// Whether the instances of a cluster share `source`'s acceleration through the
/// state location: a file-mode acceleration under `runtime.params.cayenne_vnext`,
/// other than a caching population ([`caches_locally`]), which each instance
/// keeps for itself. Decided from the configuration alone: a cluster scheduler,
/// which opens no acceleration, decides it as its executors do.
pub(super) fn executors_share(source: &dyn AccelerationSource) -> bool {
    source.is_file_accelerated()
        && !caches_locally(source)
        && matches!(
            cayenne::vnext_enabled(&source.app().runtime.params),
            Ok(true)
        )
}

/// Whether `app`'s state location is an object store, which every node of a
/// cluster reaches as one store. A `file://` location names a path on each
/// node's own filesystem, which need not be one disk.
pub(super) fn state_location_is_object_store(app: &app::App) -> bool {
    effective_state_location(app).is_ok_and(|state| is_object_store_location(&state.location))
}

pub(super) fn is_object_store_location(location: &str) -> bool {
    url::Url::parse(location).is_ok_and(|location| location.scheme() != "file")
}

/// Refuses a file-mode acceleration the object-native metastore cannot hold
/// under `runtime.params.cayenne_vnext`: a setting it does not support, or a
/// state location it cannot keep data files in.
async fn ensure_object_native_supported(source: &dyn AccelerationSource) -> Result<()> {
    let table_name = source.name().to_string();
    ensure_setting_supported(&table_name, object_native_data_unsupported(source))?;
    ensure_state_location_is_shared(source).await?;
    let location_supported =
        url::Url::parse(&object_native_location(source)?.location).is_ok_and(|location| {
            location_datasets_url(&location, &object_store::path::Path::default()).is_some()
        });
    ensure!(
        location_supported,
        InvalidConfigurationSnafu {
            detail: Arc::from(cayenne::metastore_layout::object_native_data_path_refusal(
                &table_name
            )),
        }
    );
    Ok(())
}

/// Refuses a `runtime.state.location` that is this instance's own state directory
/// (`.spice/data/.instance/`), where the shared catalog and the instance's caching
/// catalog would be the same catalog, opened by two writers with different access.
async fn ensure_state_location_is_shared(source: &dyn AccelerationSource) -> Result<()> {
    let shared = effective_state_location(&source.app())?;
    let Some(shared_dir) = url::Url::parse(&shared.location)
        .ok()
        .filter(|url| url.scheme() == "file")
        .and_then(|url| url.to_file_path().ok())
    else {
        return Ok(());
    };
    let instance = Path::new(&spice_data_base_path()).join(INSTANCE_STATE_DIR);
    let resolve = |path: PathBuf| async move {
        resolved_path(&path)
            .await
            .boxed()
            .context(AccelerationInitializationFailedSnafu)
    };
    let same = resolve(shared_dir).await? == resolve(instance).await?;
    ensure!(
        !same,
        InvalidConfigurationSnafu {
            detail: Arc::from(instance_state_location_refusal(&shared.location)),
        }
    );
    Ok(())
}

/// `path` with every symbolic link resolved, including when `path` does not exist
/// yet: the deepest ancestor that exists is resolved, and the rest of `path` is
/// appended to it, so two spellings of one directory compare equal before it is
/// created. A component that is a symbolic link to a target that does not exist yet
/// (a dangling link) resolves through its target. Any failure other than a missing
/// directory is returned, and so is a chain of more than 40 links.
async fn resolved_path(path: &Path) -> std::io::Result<PathBuf> {
    const MAX_LINKS: usize = 40;
    let mut path = path.to_path_buf();
    let mut links = 0;
    'resolve: loop {
        let mut missing = Vec::new();
        let mut existing = path.as_path();
        loop {
            match tokio::fs::canonicalize(existing).await {
                Ok(resolved) => {
                    return Ok(missing
                        .iter()
                        .rev()
                        .fold(resolved, |resolved, component| resolved.join(component)));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            // A dangling link: follow it, then resolve the target with the rest of the
            // path appended.
            if let Ok(metadata) = tokio::fs::symlink_metadata(existing).await
                && metadata.file_type().is_symlink()
            {
                links += 1;
                if links > MAX_LINKS {
                    return Err(std::io::Error::other(format!(
                        "more than {MAX_LINKS} symbolic links resolving '{}'",
                        path.display()
                    )));
                }
                let target = tokio::fs::read_link(existing).await?;
                let target = match existing.parent() {
                    Some(parent) if target.is_relative() => parent.join(target),
                    _ => target,
                };
                path = missing
                    .iter()
                    .rev()
                    .fold(target, |target, component| target.join(component));
                continue 'resolve;
            }
            match (existing.parent(), existing.file_name()) {
                (Some(parent), Some(name)) => {
                    missing.push(name.to_os_string());
                    existing = parent;
                }
                _ => return Ok(path),
            }
        }
    }
}

/// The refusal for a `runtime.state.location` that is this instance's own state
/// directory.
fn instance_state_location_refusal(location: &str) -> String {
    format!(
        "`runtime.state.location` is '{location}', which is this instance's own state directory, where it keeps its `refresh_mode: caching` datasets. Remove `runtime.state.location` to use the default, or set it to another `file://` directory or an object store URL. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// The location holding `source`'s object-native catalog and data files: this
/// instance's `.spice/data/.instance/` directory for a caching population
/// ([`caches_locally`]), and the shared state location
/// ([`effective_state_location`]) for any other acceleration.
pub(super) fn object_native_location(source: &dyn AccelerationSource) -> Result<StateLocation> {
    if !caches_locally(source) {
        return effective_state_location(&source.app());
    }
    let directory = Path::new(&spice_data_base_path()).join(INSTANCE_STATE_DIR);
    let location = url::Url::from_directory_path(&directory).map_err(|()| {
        Error::InvalidConfiguration {
            detail: Arc::from(format!(
                "The instance state directory '{}' is not an absolute directory. Start Spice from a directory with an absolute path.",
                directory.display()
            )),
        }
    })?;
    Ok(StateLocation {
        location: location.into(),
        params: None,
        source: StateSource::RuntimeState,
    })
}

/// Reuse the failed request so a dataset does not spend another client retry
/// interval trying to diagnose the same outage.
pub(super) fn check_failure(location: &str, error: &CheckError) -> Error {
    match error {
        CheckError::Store { source, .. } => {
            open_failure(location, false, CheckedStoreError(Arc::clone(source)))
        }
        _ => open_failure(location, false, error.to_string()),
    }
}

/// The store error of a failed check attempt. Its source is the store error itself, so a
/// reader of the error chain classifies it as it does a dataset's own failed request.
#[derive(Debug)]
struct CheckedStoreError(Arc<object_store::Error>);

impl std::fmt::Display for CheckedStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for CheckedStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// The error of a failure to open the object-native catalog at `location`: one that names
/// the `runtime.state` setting to fix when [`state_location_problem`] finds one, and
/// [`Error::AccelerationInitializationFailed`] otherwise. An `instance_local` catalog is in
/// this instance's own directory, not in `runtime.state.location`.
fn open_failure(
    location: &str,
    instance_local: bool,
    error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> Error {
    let source: Box<dyn std::error::Error + Send + Sync> = error.into();
    if matches!(
        source.downcast_ref::<cayenne::CatalogError>(),
        Some(
            cayenne::CatalogError::CatalogNotArrived { .. }
                | cayenne::CatalogError::DatasetNotArrived { .. }
        )
    ) {
        return Error::AccelerationInitializationFailed {
            source: Box::new(util::retry_strategy::StateRecoveryError::PendingWithCause { source }),
        };
    }
    let problem = if instance_local {
        None
    } else {
        state_location_problem(source.as_ref(), location)
    };
    match problem {
        Some((problem, cause)) => Error::StateLocationUnusable {
            message: state_location_unusable_message(location, problem, &cause),
            // The store answered with a problem to correct, which a generic store error
            // does not show: a caller that classifies the source would retry it as an
            // outage. Expired credentials do keep their error, so that a load is retried
            // until the identity refreshes them.
            source: if problem != StateLocationProblem::ExpiredCredentials
                && runtime_acceleration::is_transient_object_store_failure(source.as_ref())
            {
                cause.into()
            } else {
                source
            },
        },
        None => Error::AccelerationInitializationFailed { source },
    }
}

fn pending_state(message: String) -> Error {
    Error::AccelerationInitializationFailed {
        source: Box::new(util::retry_strategy::StateRecoveryError::Pending { message }),
    }
}

/// A problem with `runtime.state` that keeps Cayenne from opening its catalog there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StateLocationProblem {
    /// The location's bucket (or container) does not exist.
    MissingBucket,
    /// The location rejected the credentials `runtime.state.params` give: a wrong or
    /// expired key, or a bad signature.
    RejectedCredentials,
    /// The credentials expired, which the identity `runtime.state.params` select may
    /// correct by itself when it refreshes them.
    ExpiredCredentials,
    /// The location accepted the credentials but denied the identity access to it, as a
    /// bucket policy, IAM policy or KMS key can.
    AccessDenied,
    /// The location refused the request, and its answer does not say why: it may have
    /// rejected the credentials, denied the identity, or hidden a missing bucket (an S3
    /// `HEAD` answers 403 without a body).
    RefusedRequest,
}

/// The error codes an object store answers when the bucket or container a request names
/// does not exist: S3 and S3-compatible stores (`NoSuchBucket`), and Azure
/// (`ContainerNotFound`).
const MISSING_BUCKET_CODES: &[&str] = &["NoSuchBucket", "ContainerNotFound"];

/// The error codes an object store answers when it rejects the credentials themselves
/// rather than what they may reach: S3 and S3-compatible stores, and Azure.
const REJECTED_CREDENTIALS_CODES: &[&str] = &[
    "SignatureDoesNotMatch",
    "InvalidAccessKeyId",
    "InvalidToken",
    "AuthenticationFailed",
];

/// The error codes an object store answers when temporary credentials have expired.
const EXPIRED_CREDENTIALS_CODES: &[&str] = &["ExpiredToken"];

/// The error codes an object store answers when it denies an identity access.
const ACCESS_DENIED_CODES: &[&str] = &["AccessDenied", "AuthorizationPermissionMismatch"];

/// The problem `text`, an object store's answer, names, if any. Only the error code in the
/// answer's XML body (`<Code>NoSuchBucket</Code>`, as S3, S3-compatible stores and Azure
/// answer) counts: the text also holds the request's path, which may contain any of these
/// words.
fn problem_named_in(text: &str) -> Option<StateLocationProblem> {
    let names = |codes: &[&str]| {
        codes
            .iter()
            .any(|code| text.contains(&format!("<Code>{code}</Code>")))
    };
    if names(MISSING_BUCKET_CODES) {
        Some(StateLocationProblem::MissingBucket)
    } else if names(REJECTED_CREDENTIALS_CODES) {
        Some(StateLocationProblem::RejectedCredentials)
    } else if names(EXPIRED_CREDENTIALS_CODES) {
        Some(StateLocationProblem::ExpiredCredentials)
    } else if names(ACCESS_DENIED_CODES) {
        Some(StateLocationProblem::AccessDenied)
    } else {
        None
    }
}

/// The problem with `runtime.state` that `error` (or an error it was caused by) shows, with
/// the store's own words for it, or `None` when it shows none. An error's text also names
/// the object it was about, under `location`'s path, which a user chose and which may hold
/// any text, so only the store's answer is read: an object store error's source, or the
/// probe's text with the object's name left out.
fn state_location_problem(
    error: &(dyn std::error::Error + 'static),
    location: &str,
) -> Option<(StateLocationProblem, String)> {
    let location_path = location_object_path(location);
    // The probe's text names an object in the phrases an object store error prints it in
    // ("at location state/…", "for path state/…"), which a store's answer never holds.
    let answer_in = |text: &str| match location_path.as_deref() {
        Some(path) => text
            .replace(&format!("at location {path}"), "at location ")
            .replace(&format!("for path {path}"), "for path "),
        None => text.to_string(),
    };
    std::iter::successors(Some(error), |error| error.source()).find_map(|error| {
        if let Some(store_error) = error.downcast_ref::<object_store::Error>() {
            let text = store_error.to_string();
            let answer = std::error::Error::source(store_error).map_or_default(ToString::to_string);
            let problem = match store_error {
                object_store::Error::Unauthenticated { .. } => {
                    Some(StateLocationProblem::RejectedCredentials)
                }
                // A store answers 403 both for credentials it rejects and for an identity
                // it denies; its answer tells which, when it has a body.
                object_store::Error::PermissionDenied { .. } => {
                    Some(problem_named_in(&answer).unwrap_or(StateLocationProblem::RefusedRequest))
                }
                // The client reports a refusal without an error kind of its own, such as
                // S3's 400 for an expired token, as a generic error.
                object_store::Error::Generic { .. } => problem_named_in(&answer),
                _ => problem_named_in(&answer)
                    .filter(|problem| *problem == StateLocationProblem::MissingBucket),
            };
            return problem.map(|problem| (problem, text));
        }
        // The probe that checks the store puts the store's answer in its text.
        if let Some(
            object_store_occ::headlog::Error::UnsuitableStore { reason }
            | object_store_occ::headlog::Error::UnconfirmedStore { reason, .. },
        ) = error.downcast_ref::<object_store_occ::headlog::Error>()
        {
            return problem_named_in(&answer_in(reason)).map(|problem| (problem, reason.clone()));
        }
        None
    })
}

/// The path of `location` in its store, as an object store error names the objects under
/// it (`state/` for `s3://bucket/state/`); `None` when it has none.
fn location_object_path(location: &str) -> Option<String> {
    let url = url::Url::parse(location).ok()?;
    let path = object_store::path::Path::from_url_path(url.path()).ok()?;
    let path = path.as_ref();
    (!path.is_empty()).then(|| format!("{path}/"))
}

/// Whether `location` is in Azure storage, whose buckets are called containers.
fn is_azure_location(location: &str) -> bool {
    ["az://", "azure://", "abfs://", "abfss://", "adl://"]
        .iter()
        .any(|scheme| location.starts_with(scheme))
}

/// The bucket (or container) of an object store URL such as `s3://bucket/state/`, or
/// `abfss://container@account.dfs.core.windows.net/state/` in Azure.
fn location_bucket(location: &str) -> Option<&str> {
    let (_, rest) = location.split_once("://")?;
    let authority = rest.split('/').next()?;
    let bucket = if is_azure_location(location) {
        authority
            .split_once('@')
            .map_or(authority, |(container, _)| container)
    } else {
        authority
    };
    (!bucket.is_empty()).then_some(bucket)
}

const RUNTIME_STATE_DOCS: &str = "https://spiceai.org/docs/reference/spicepod/runtime#runtimestate";

/// The error a dataset reports when Cayenne cannot open its catalog in `runtime.state.location`
/// because of `problem`; `cause` is the store's answer.
fn state_location_unusable_message(
    location: &str,
    problem: StateLocationProblem,
    cause: &str,
) -> String {
    let (what, fix) = match problem {
        StateLocationProblem::MissingBucket => {
            let kind = if is_azure_location(location) {
                "container"
            } else {
                "bucket"
            };
            (
                match location_bucket(location) {
                    Some(bucket) => format!("its {kind} '{bucket}' does not exist"),
                    None => format!("its {kind} does not exist"),
                },
                format!(
                    "Create the {kind}, or set `runtime.state.location` to a location in a {kind} that exists."
                ),
            )
        }
        StateLocationProblem::RejectedCredentials | StateLocationProblem::ExpiredCredentials => (
            "the location rejected the credentials in `runtime.state.params`".to_string(),
            if location.starts_with("s3://") || location.starts_with("s3a://") {
                "Correct `s3_key` and `s3_secret` (or the identity `s3_auth` selects) in `runtime.state.params`.".to_string()
            } else {
                "Correct the credentials in `runtime.state.params`.".to_string()
            },
        ),
        StateLocationProblem::RefusedRequest => (
            "the location refused the request without saying why".to_string(),
            if location.starts_with("s3://") || location.starts_with("s3a://") {
                "Check that the bucket exists, that `s3_key` and `s3_secret` (or the identity `s3_auth` selects) in `runtime.state.params` are correct, and that the identity has read and write access to the location.".to_string()
            } else {
                "Check that the location exists, that the credentials in `runtime.state.params` are correct, and that the identity they configure has read and write access to the location.".to_string()
            },
        ),
        StateLocationProblem::AccessDenied => (
            "the location denied the identity `runtime.state.params` configure access to it".to_string(),
            "Grant that identity read and write access to the location (for example in the bucket policy, IAM policy or KMS key policy), or set `runtime.state.params` to credentials that have it.".to_string(),
        ),
    };
    format!(
        "Failed to open `runtime.state.location` '{location}' for Cayenne: {what}, so datasets accelerated there cannot load. {fix} See: {RUNTIME_STATE_DOCS} Cause: {cause}"
    )
}

/// A dataset's data files in its dataset folder in the object-native location.
/// The URL of the location's dataset folders, `datasets_prefix` in the
/// location's store, when the location holds data files: an `s3://` bucket,
/// whose store is keyed from the bucket's root, or a local directory, whose
/// store is keyed by absolute paths (`runtime_state_location`), so the
/// `file://` URL of the same path names the same objects.
/// The state location the object-native metastore keeps its logs and its
/// datasets' data files in: `runtime.state` when it is set, otherwise the local
/// `.spice/data` directory as a `file://` location. Both take the same
/// object-store path, so a local install needs no object store or credentials.
pub(super) fn effective_state_location(app: &app::App) -> Result<StateLocation> {
    if let Some(state) = app.runtime.state.as_ref() {
        return Ok(StateLocation {
            location: state.location.clone(),
            params: state.params.clone(),
            source: StateSource::RuntimeState,
        });
    }
    let directory = spice_data_base_path();
    let location = url::Url::from_directory_path(&directory).map_err(|()| {
        Error::InvalidConfiguration {
            detail: Arc::from(format!(
                "The default state location '{directory}' is not an absolute directory. Set `runtime.state.location` to a local directory or an S3 location."
            )),
        }
    })?;
    Ok(StateLocation {
        location: location.into(),
        params: None,
        source: StateSource::RuntimeState,
    })
}

pub(super) fn location_datasets_url(
    location: &url::Url,
    datasets_prefix: &object_store::path::Path,
) -> Option<String> {
    let root = match (location.scheme(), location.host_str()) {
        ("s3", Some(bucket)) => url::Url::parse(&format!("s3://{bucket}/")).ok()?,
        ("file", None | Some("" | "localhost")) => url::Url::parse("file:///").ok()?,
        _ => return None,
    };
    cayenne::dataset_storage::url_of_object_key(&root, datasets_prefix).map(Into::into)
}

/// What `source` needs that data in the object-native location does not support yet;
/// `None` when its data can go there. Covered:
/// `refresh_mode: full`, `append`, `changes`, `caching` (in this instance's own
/// catalog, [`object_native_location`]) and `disabled`, with or without a primary key.
/// Upserts and deletes write deletion vectors through the dataset's store, and a
/// change stream's acknowledged position commits with the data it covers, so a
/// dataset reopened from the location alone resumes from it.
pub(super) fn object_native_data_unsupported(
    source: &dyn AccelerationSource,
) -> Option<UnsupportedSetting> {
    let acceleration = source.acceleration()?;
    match resolved_refresh_mode(source, acceleration) {
        RefreshMode::Full
        | RefreshMode::Append
        | RefreshMode::Changes
        | RefreshMode::Caching
        | RefreshMode::Disabled => {}
        RefreshMode::Snapshot => return Some(UnsupportedSetting::RefreshMode("snapshot")),
    }
    // A local `cayenne_file_path` is ignored, with a warning: it names where an
    // earlier release kept the acceleration, which is left there. One in an object
    // store (S3 Express) is not supported yet, as `cayenne_s3_zone_ids` is not.
    if acceleration
        .params
        .get("cayenne_file_path")
        .is_some_and(|path| cayenne::is_object_store_path(path.trim()))
    {
        return Some(UnsupportedSetting::Param("cayenne_file_path"));
    }
    ["cayenne_s3_zone_ids", "cayenne_datalake_location"]
        .into_iter()
        .find(|param| {
            acceleration
                .params
                .get(*param)
                .is_some_and(|value| !value.trim().is_empty())
        })
        .map(UnsupportedSetting::Param)
}

/// The warning for a dataset that sets `cayenne_file_path` under
/// `runtime.params.cayenne_vnext`.
fn ignored_file_path_message(dataset: &str, location: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) ignores `cayenne_file_path`, because its acceleration is now in '{location}'. To keep acceleration data on that disk, set `runtime.state.location` to it. Remove `cayenne_file_path` from this dataset. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// The warning for a caching dataset that sets `cayenne_file_path` under
/// `runtime.params.cayenne_vnext`.
fn ignored_caching_file_path_message(dataset: &str, location: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) ignores `cayenne_file_path`, because its `refresh_mode: caching` population is kept in '{location}', this instance's own state directory. Remove `cayenne_file_path` from this dataset. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// The warning for a dataset in the state location that sets a parameter which
/// no longer applies there.
fn ignored_obsolete_param_message(dataset: &str, param: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) ignores `{param}`, which no longer applies. Remove it. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The load retries an open whose probe lost the store, and reports one whose probe
    /// found the store unsuitable, or was refused, at once.
    #[test]
    fn an_open_whose_probe_lost_the_store_is_retried() {
        use object_store_occ::headlog::Error as HeadLogError;

        let reason = "could not confirm that the store enforces conditional writes: an update at the current version failed with: connection reset";
        let unconfirmed = |source| HeadLogError::UnconfirmedStore {
            reason: reason.to_string(),
            source,
        };
        for (error, expected, retried) in [
            (
                unconfirmed(object_store::Error::Generic {
                    store: "S3",
                    source: "connection reset".into(),
                }),
                format!("Acceleration initialization failed: Invalid operation: {reason}"),
                true,
            ),
            (
                unconfirmed(object_store::Error::NotFound {
                    path: "state/cayenne/v1/catalog/.probe".to_string(),
                    source: "404 Not Found".into(),
                }),
                format!("Acceleration initialization failed: Invalid operation: {reason}"),
                false,
            ),
            (
                HeadLogError::UnsuitableStore {
                    reason: "the store does not support conditional writes".to_string(),
                },
                "Acceleration initialization failed: Invalid operation: the store does not support conditional writes".to_string(),
                false,
            ),
        ] {
            let error = open_failure(
                "s3://bucket/state/",
                false,
                cayenne::CatalogError::InvalidOperationCausedBy {
                    source: Box::new(error),
                },
            );
            assert_eq!(error.to_string(), expected);
            assert_eq!(
                runtime_acceleration::is_transient_object_store_failure(&error),
                retried,
                "{expected}"
            );
        }

        // S3 answers a token it rejects with a 400, which the store client reports as a
        // generic error. The answer names a setting to correct, so it is not retried,
        // unless the token expired: the identity may refresh it.
        for (code, retried) in [("InvalidToken", false), ("ExpiredToken", true)] {
            let answer = format!("400 Bad Request: <Code>{code}</Code>");
            let error = open_failure(
                "s3://bucket/state/",
                false,
                cayenne::CatalogError::InvalidOperationCausedBy {
                    source: Box::new(HeadLogError::UnconfirmedStore {
                        reason: format!("could not write a probe object: {answer}"),
                        source: object_store::Error::Generic {
                            store: "S3",
                            source: answer.into(),
                        },
                    }),
                },
            );
            assert!(
                error
                    .to_string()
                    .contains("the location rejected the credentials in `runtime.state.params`"),
                "{error}"
            );
            assert_eq!(
                runtime_acceleration::is_transient_object_store_failure(&error),
                retried,
                "{error}"
            );
        }
    }

    /// A missing bucket, rejected credentials and a denied identity each name the
    /// `runtime.state` setting to fix,
    /// whichever layer the store's answer arrives through; anything else keeps its own error.
    #[test]
    fn state_location_failures_name_the_setting_to_fix() {
        let missing = "could not confirm that the store enforces conditional writes: could not write a probe object: 404 Not Found: <Code>NoSuchBucket</Code>";
        let error = open_failure(
            "s3://absent/state/",
            false,
            cayenne::CatalogError::InvalidOperationCausedBy {
                source: Box::new(object_store_occ::headlog::Error::UnsuitableStore {
                    reason: missing.to_string(),
                }),
            },
        );
        assert_eq!(
            error.to_string(),
            format!(
                "Failed to open `runtime.state.location` 's3://absent/state/' for Cayenne: its bucket 'absent' does not exist, so datasets accelerated there cannot load. Create the bucket, or set `runtime.state.location` to a location in a bucket that exists. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {missing}"
            )
        );

        let refused = || object_store::Error::PermissionDenied {
            path: "state/cayenne/v1/catalog/head".to_string(),
            source: "403 Forbidden: <Code>SignatureDoesNotMatch</Code>".into(),
        };
        let error = open_failure(
            "s3://bucket/state/",
            false,
            cayenne::CatalogError::ObjectStore { source: refused() },
        );
        assert_eq!(
            error.to_string(),
            format!(
                "Failed to open `runtime.state.location` 's3://bucket/state/' for Cayenne: the location rejected the credentials in `runtime.state.params`, so datasets accelerated there cannot load. Correct `s3_key` and `s3_secret` (or the identity `s3_auth` selects) in `runtime.state.params`. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {}",
                refused()
            )
        );

        // A `HEAD` answered 403 without a body says nothing about why, so no cause is claimed.
        let bodiless = || object_store::Error::PermissionDenied {
            path: "state/cayenne/v1/catalog/head".to_string(),
            source: "Error performing HEAD - Server returned non-2xx status code: 403 Forbidden: "
                .into(),
        };
        let error = open_failure(
            "s3://bucket/state/",
            false,
            cayenne::CatalogError::ObjectStore { source: bodiless() },
        );
        assert_eq!(
            error.to_string(),
            format!(
                "Failed to open `runtime.state.location` 's3://bucket/state/' for Cayenne: the location refused the request without saying why, so datasets accelerated there cannot load. Check that the bucket exists, that `s3_key` and `s3_secret` (or the identity `s3_auth` selects) in `runtime.state.params` are correct, and that the identity has read and write access to the location. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {}",
                bodiless()
            )
        );

        // A 403 for an identity a policy denies is not a credential to correct.
        let denied = || object_store::Error::PermissionDenied {
            path: "state/cayenne/v1/catalog/head".to_string(),
            source: "403 Forbidden: <Code>AccessDenied</Code>".into(),
        };
        let error = open_failure(
            "s3://bucket/state/",
            false,
            cayenne::CatalogError::ObjectStore { source: denied() },
        );
        assert_eq!(
            error.to_string(),
            format!(
                "Failed to open `runtime.state.location` 's3://bucket/state/' for Cayenne: the location denied the identity `runtime.state.params` configure access to it, so datasets accelerated there cannot load. Grant that identity read and write access to the location (for example in the bucket policy, IAM policy or KMS key policy), or set `runtime.state.params` to credentials that have it. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {}",
                denied()
            )
        );

        // The probe keeps only the store's text, which still names the problem.
        let probe_denied = "could not confirm that the store enforces conditional writes: could not write a probe object: 403 Forbidden: <Code>AccessDenied</Code>";
        let error = open_failure(
            "s3://bucket/state/",
            false,
            cayenne::CatalogError::InvalidOperationCausedBy {
                source: Box::new(object_store_occ::headlog::Error::UnsuitableStore {
                    reason: probe_denied.to_string(),
                }),
            },
        );
        assert!(
            error.to_string().contains(
                "the location denied the identity `runtime.state.params` configure access to it"
            ),
            "{error}"
        );

        // A path that holds a code's name is not the store's answer: a denied request for
        // a path under `NoSuchBucket/` is an access denial, and a bodiless refusal for one
        // under `ExpiredToken/` claims no cause.
        let under_misleading_path =
            |path: &str, answer: &str| object_store::Error::PermissionDenied {
                path: path.to_string(),
                source: answer.to_string().into(),
            };
        for (path, answer, expected) in [
            (
                "NoSuchBucket/state/cayenne/v1/catalog/head",
                "403 Forbidden: <Code>AccessDenied</Code>",
                "the location denied the identity",
            ),
            (
                "ExpiredToken/state/cayenne/v1/catalog/head",
                "403 Forbidden: ",
                "the location refused the request without saying why",
            ),
        ] {
            let error = open_failure(
                "s3://bucket/state/",
                false,
                cayenne::CatalogError::ObjectStore {
                    source: under_misleading_path(path, answer),
                },
            );
            assert!(error.to_string().contains(expected), "{path}: {error}");
        }
        // Nor is a path that holds a whole error code, which a location may (`%3C` is `<`).
        let error = open_failure(
            "s3://bucket/%3CCode%3ENoSuchBucket%3C/Code%3E/state/",
            false,
            cayenne::CatalogError::ObjectStore {
                source: under_misleading_path(
                    "<Code>NoSuchBucket</Code>/state/cayenne/v1/catalog/head",
                    "403 Forbidden: <Code>AccessDenied</Code>",
                ),
            },
        );
        assert!(
            error
                .to_string()
                .contains("the location denied the identity"),
            "{error}"
        );
        let probe = "could not confirm that the store enforces conditional writes: could not write a probe object: Object at location <Code>NoSuchBucket</Code>/state/cayenne/v1/catalog/.probe not found: 404 Not Found: <Code>NoSuchKey</Code>";
        let error = open_failure(
            "s3://bucket/%3CCode%3ENoSuchBucket%3C/Code%3E/state/",
            false,
            cayenne::CatalogError::InvalidOperationCausedBy {
                source: Box::new(object_store_occ::headlog::Error::UnsuitableStore {
                    reason: probe.to_string(),
                }),
            },
        );
        assert!(
            matches!(error, Error::AccelerationInitializationFailed { .. }),
            "{error}"
        );
        // A short path that also occurs in the answer (`</`, for `%3C/`) leaves the answer
        // whole.
        let error = open_failure(
            "s3://bucket/%3C/",
            false,
            cayenne::CatalogError::ObjectStore {
                source: under_misleading_path(
                    "</cayenne/v1/catalog/head",
                    "403 Forbidden: <Code>AccessDenied</Code>",
                ),
            },
        );
        assert!(
            error
                .to_string()
                .contains("the location denied the identity"),
            "{error}"
        );
        let probe = "could not confirm that the store enforces conditional writes: could not write a probe object: Object at location </cayenne/v1/catalog/.probe not found: 404 Not Found: <Code>NoSuchBucket</Code>";
        let error = open_failure(
            "s3://bucket/%3C/",
            false,
            cayenne::CatalogError::InvalidOperationCausedBy {
                source: Box::new(object_store_occ::headlog::Error::UnsuitableStore {
                    reason: probe.to_string(),
                }),
            },
        );
        assert!(
            error
                .to_string()
                .contains("its bucket 'bucket' does not exist"),
            "{error}"
        );
        // Nor a path that overlaps a code the answer holds after a space.
        let probe = "could not confirm that the store enforces conditional writes: could not write a probe object: Object at location <Code>NoSuchBucket</cayenne/v1/catalog/.probe not found: 404 Not Found: <Error> <Code>NoSuchBucket</Code></Error>";
        let error = open_failure(
            "s3://bucket/%3CCode%3ENoSuchBucket%3C/",
            false,
            cayenne::CatalogError::InvalidOperationCausedBy {
                source: Box::new(object_store_occ::headlog::Error::UnsuitableStore {
                    reason: probe.to_string(),
                }),
            },
        );
        assert!(
            error
                .to_string()
                .contains("its bucket 'bucket' does not exist"),
            "{error}"
        );
        // An Azure container is named as one, not as its whole account address.
        let error = open_failure(
            "abfss://missing@account.dfs.core.windows.net/state/",
            false,
            cayenne::CatalogError::ObjectStore {
                source: object_store::Error::NotFound {
                    path: "state/cayenne/v1/catalog/head".to_string(),
                    source: "404 Not Found: <Code>ContainerNotFound</Code>".into(),
                },
            },
        );
        assert!(
            error.to_string().contains(
                "its container 'missing' does not exist, so datasets accelerated there cannot load. Create the container, or set `runtime.state.location` to a location in a container that exists."
            ),
            "{error}"
        );
        // An object missing under a `NoSuchBucket/` prefix is not a missing bucket.
        let error = open_failure(
            "s3://bucket/NoSuchBucket/",
            false,
            cayenne::CatalogError::ObjectStore {
                source: object_store::Error::NotFound {
                    path: "NoSuchBucket/cayenne/v1/catalog/head".to_string(),
                    source: "404 Not Found: <Code>NoSuchKey</Code>".into(),
                },
            },
        );
        assert!(
            matches!(error, Error::AccelerationInitializationFailed { .. }),
            "{error}"
        );

        // This instance's own catalog is not in `runtime.state.location`.
        let error = open_failure(
            "file:///data/.instance/",
            true,
            cayenne::CatalogError::ObjectStore { source: refused() },
        );
        assert!(
            matches!(error, Error::AccelerationInitializationFailed { .. }),
            "{error}"
        );
        // A failure that names nothing to fix in `runtime.state` keeps its own error.
        let error = open_failure(
            "s3://bucket/state/",
            false,
            cayenne::CatalogError::ObjectStore {
                source: object_store::Error::Generic {
                    store: "S3",
                    source: "connection reset".into(),
                },
            },
        );
        assert!(
            matches!(error, Error::AccelerationInitializationFailed { .. }),
            "{error}"
        );
    }

    /// A directory that does not exist yet resolves through a symbolic link in its
    /// existing ancestors, so the state location and the instance directory compare
    /// equal however either is spelled.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_missing_directory_resolves_through_symlinked_ancestors() {
        let root = tempfile::tempdir().expect("tempdir");
        let real = root.path().join("real");
        std::fs::create_dir(&real).expect("create the real directory");
        let link = root.path().join("link");
        std::os::unix::fs::symlink(&real, &link).expect("symlink");
        let through_link = resolved_path(&link.join(".spice/data/.instance"))
            .await
            .expect("resolve through the link");
        let direct = resolved_path(&real.join(".spice/data/.instance"))
            .await
            .expect("resolve directly");
        assert_eq!(through_link, direct);
        assert!(
            !through_link.exists(),
            "the compared directory does not exist: {}",
            through_link.display()
        );
        // A dangling link to the directory, before it exists, resolves to it too.
        let dangling = root.path().join("dangling");
        std::os::unix::fs::symlink(real.join(".spice/data/.instance"), &dangling)
            .expect("dangling symlink");
        assert_eq!(
            resolved_path(&dangling)
                .await
                .expect("resolve the dangling link"),
            direct
        );
        assert_eq!(
            resolved_path(&dangling.join("cayenne"))
                .await
                .expect("resolve beneath the dangling link"),
            direct.join("cayenne")
        );
        // A link that points at itself is an error, not a loop.
        let looped = root.path().join("looped");
        std::os::unix::fs::symlink(&looped, &looped).expect("self link");
        resolved_path(&looped.join("x"))
            .await
            .expect_err("a self-referencing link is an error");
        assert_ne!(
            resolved_path(&real.join(".spice/data/.instance"))
                .await
                .expect("resolve instance"),
            resolved_path(&real.join(".spice/data/other"))
                .await
                .expect("resolve other")
        );
    }

    #[test]
    fn the_instance_state_location_refusal_names_the_location_and_the_fix() {
        assert_eq!(
            instance_state_location_refusal("file:///srv/app/.spice/data/.instance/"),
            "`runtime.state.location` is 'file:///srv/app/.spice/data/.instance/', which is this instance's own state directory, where it keeps its `refresh_mode: caching` datasets. Remove `runtime.state.location` to use the default, or set it to another `file://` directory or an object store URL. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn the_ignored_cdc_durability_warning_names_the_dataset_the_parameter_and_the_fix() {
        assert_eq!(
            ignored_obsolete_param_message("orders", "cayenne_cdc_durability"),
            "Dataset 'orders' (cayenne) ignores `cayenne_cdc_durability`, which no longer applies. Remove it. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn the_ignored_file_path_warning_names_the_dataset_the_location_and_the_fix() {
        assert_eq!(
            ignored_file_path_message("orders", "s3://bucket/state/"),
            "Dataset 'orders' (cayenne) ignores `cayenne_file_path`, because its acceleration is now in 's3://bucket/state/'. To keep acceleration data on that disk, set `runtime.state.location` to it. Remove `cayenne_file_path` from this dataset. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn turso_metastore_messages_name_the_dataset_the_fix_and_the_docs() {
        assert_eq!(
            turso_metastore_param_warning("orders"),
            "Dataset 'orders' sets `cayenne_metastore: turso`, which is no longer supported and has no effect: \
             the dataset uses the built-in metastore. Remove `cayenne_metastore` from this dataset. \
             See: https://spiceai.org/docs/components/data-accelerators/cayenne/migration"
        );
        // Once per dataset: an init retry or a reload that keeps the param stays quiet.
        assert!(turso_metastore_param_unreported("turso_param_dedupe"));
        assert!(!turso_metastore_param_unreported("turso_param_dedupe"));
        assert!(turso_metastore_param_unreported("turso_param_dedupe_other"));

        let on_disk = Error::TursoMetastoreOnDisk {
            dataset: Arc::from("orders"),
            metastore_path: "/data/metadata/cayenne.db".to_string(),
            metadata_dir: "/data/metadata".to_string(),
        }
        .to_string();
        assert_eq!(
            on_disk,
            "Failed to load dataset 'orders' (cayenne): the Cayenne metastore '/data/metadata/cayenne.db' was written by the Turso metastore, which is no longer supported, so it cannot be opened. \
             Stop Spice, remove `cayenne_metastore` from every dataset that sets it, delete the Cayenne metastore directory '/data/metadata', then start Spice to reload the datasets from their sources. \
             Every Cayenne dataset that uses this metastore also reloads from its source. \
             See: https://spiceai.org/docs/components/data-accelerators/cayenne/migration"
        );
    }

    /// The detection reads only the header and the `-log` sidecar. A real Turso
    /// catalog is exercised end to end; these pin the byte-level rule against a
    /// database `SQLite` itself wrote, which must never read as Turso.
    #[tokio::test]
    async fn turso_metastore_detection_reads_the_header_and_the_mvcc_log() {
        let dir = tempfile::tempdir().expect("temp dir");

        let missing = dir.path().join("missing").join(METASTORE_DB_FILE);
        assert!(
            !is_turso_metastore(&missing).await,
            "no metastore is not Turso"
        );

        let sqlite = dir.path().join("sqlite").join(METASTORE_DB_FILE);
        std::fs::create_dir_all(sqlite.parent().expect("parent")).expect("sqlite dir");
        {
            let conn = rusqlite::Connection::open(&sqlite).expect("open sqlite");
            conn.pragma_update(None, "journal_mode", "WAL")
                .expect("wal mode");
            conn.execute("CREATE TABLE t (a INTEGER)", [])
                .expect("create table");
        }
        assert!(
            !is_turso_metastore(&sqlite).await,
            "a WAL-mode SQLite metastore is not Turso"
        );

        let mvcc = dir.path().join("mvcc").join(METASTORE_DB_FILE);
        std::fs::create_dir_all(mvcc.parent().expect("parent")).expect("mvcc dir");
        let mut header = std::fs::read(&sqlite).expect("read sqlite header");
        header[18] = 0xFF;
        header[19] = 0xFF;
        std::fs::write(&mvcc, &header).expect("write mvcc header");
        assert!(
            is_turso_metastore(&mvcc).await,
            "0xFF file-format versions are Turso's MVCC journal mode"
        );

        let log_only = dir.path().join("log").join(METASTORE_DB_FILE);
        std::fs::create_dir_all(log_only.parent().expect("parent")).expect("log dir");
        std::fs::write(log_only.with_file_name("cayenne.db-log"), b"").expect("write log");
        assert!(
            is_turso_metastore(&log_only).await,
            "a Turso MVCC log beside the database marks the catalog as Turso's"
        );

        let short = dir.path().join("short").join(METASTORE_DB_FILE);
        std::fs::create_dir_all(short.parent().expect("parent")).expect("short dir");
        std::fs::write(&short, b"SQLite").expect("write short file");
        assert!(
            !is_turso_metastore(&short).await,
            "a truncated header is left for SQLite to report"
        );
    }
}

#[cfg(test)]
mod replica_open_tests {
    use super::*;
    use cayenne::{
        MetadataCatalog,
        metadata::{CreateTableOptions, VortexConfig},
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use object_store::{ObjectStoreExt, path::Path as ObjectPath};
    use runtime_acceleration::{acceleration::Acceleration, testing::TestAccelerationSource};
    use runtime_state_location::{StateLocationCheck, StateLocationRole};
    use std::time::Duration;

    fn source(
        directory: &Path,
        metadata_dir: &str,
        check: &Arc<StateLocationCheck>,
    ) -> TestAccelerationSource {
        let mut app = app::AppBuilder::new("test").build();
        app.runtime
            .params
            .insert("cayenne_vnext".to_string(), "enabled".into());
        app.runtime.state = Some(spicepod::component::runtime::RuntimeState {
            location: check.location().to_string(),
            params: None,
        });
        TestAccelerationSource::new("orders")
            .with_app(Arc::new(app))
            .with_state_location_check(Arc::clone(check))
            .with_acceleration(Acceleration {
                enabled: true,
                mode: Mode::File,
                params: [(
                    "cayenne_metadata_dir".to_string(),
                    directory.join(metadata_dir).to_string_lossy().into_owned(),
                )]
                .into_iter()
                .collect(),
                ..Acceleration::default()
            })
    }

    #[test]
    fn object_native_replica_open_reports_an_unfinished_check() {
        assert_eq!(
            unfinished_startup_check_message("orders", "s3://copy/state"),
            "Failed to open dataset 'orders' (cayenne): state location 's3://copy/state' has not finished its startup check. This instance retries."
        );
    }

    #[test]
    fn object_native_replica_missing_state_is_retriable_during_startup() {
        use cayenne::CatalogError;
        use std::error::Error as _;
        use util::retry_strategy::StateRecoveryError;

        let location = Arc::from("s3://copy/state");
        for missing in [
            CatalogError::CatalogNotArrived {
                location: Arc::clone(&location),
            },
            CatalogError::DatasetNotArrived {
                location: Arc::clone(&location),
                dataset: "orders".to_string(),
            },
        ] {
            let message = missing.to_string();
            let error = open_failure(&location, false, missing);
            let pending = error
                .source()
                .and_then(|cause| cause.downcast_ref::<StateRecoveryError>());
            assert!(
                matches!(pending, Some(StateRecoveryError::PendingWithCause { source })
                    if source.is::<CatalogError>() && source.to_string() == message),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn stored_replica_table_distinguishes_missing_copy_state_from_corruption() {
        use data_accelerator_api::{StoredReplicaTable, StoredReplicaTableError};
        use futures::TryStreamExt;
        use object_store::ObjectStore;

        let directory = tempfile::tempdir().expect("test directory");
        let state = directory.path().join("state");
        let location = url::Url::from_directory_path(&state).expect("copy URL");
        let recorded = "s3://writer/state";
        let prefix = ObjectPath::from_absolute_path(&state).expect("state prefix");
        tokio::fs::create_dir(&state)
            .await
            .expect("create fixture state directory");
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store_occ::LocalConditionalPut::new_durable_keyed_by_absolute_path(&state)
                .expect("open a conditional-write fixture store"),
        );
        let format = prefix.clone().join("_spice");
        store
            .put(
                &format.clone().join("format.json"),
                format!(r#"{{"format-version":1,"location":"{recorded}"}}"#).into(),
            )
            .await
            .expect("deliver the format file");
        let check = StateLocationCheck::new(location.as_str());
        check.pass(
            runtime_state_location::check_location(store.as_ref(), &format, location.as_str())
                .await
                .expect("recognize the copy from its format file"),
        );
        let replica = CayenneAccelerator::new();
        let replica_source = source(directory.path(), "replica", &check);
        assert!(matches!(
            replica.stored_replica_table(&replica_source, "sink:").await,
            Ok(StoredReplicaTable::NotArrived { recorded_address, configured_address })
                if recorded_address.as_ref() == recorded
                    && configured_address == location.as_str()
        ));

        let catalog_prefix = prefix.join("cayenne").join("v1").join("catalog");
        let head = catalog_prefix.clone().join("head");
        store
            .put(&head, "corrupt head".into())
            .await
            .expect("deliver a corrupt head");
        assert!(matches!(
            replica.stored_replica_table(&replica_source, "sink:").await,
            Err(StoredReplicaTableError::Storage { .. })
        ));
        store
            .delete(&head)
            .await
            .expect("remove the corrupt test head");

        let writer = ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            catalog_prefix,
            &format!("{}/cayenne/v1", location.as_str().trim_end_matches('/')),
        )
        .await
        .expect("create complete state for the test");
        let datasets =
            location_datasets_url(&location, writer.datasets_prefix()).expect("datasets URL");
        let folder = cayenne::metastore::object_native::new_dataset_folder("orders");
        let table_id = writer
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new(
                    "OrderId",
                    DataType::Int64,
                    false,
                )])),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: format!("{datasets}/{folder}/data"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("create orders");
        let log = writer.dataset_log("orders").expect("orders log");
        drop(writer);
        let blobs = log
            .clone()
            .join("data")
            .join(table_id.as_str())
            .join("blobs");
        let schema_objects = store
            .list(Some(&blobs))
            .try_collect::<Vec<_>>()
            .await
            .expect("list orders schema objects");
        assert_eq!(schema_objects.len(), 1, "the table has one schema blob");
        store
            .delete(&schema_objects[0].location)
            .await
            .expect("hide the schema from the copy");
        store
            .head(&log.join("head"))
            .await
            .expect("the dataset head arrived");
        assert!(matches!(
            replica.stored_replica_table(&replica_source, "sink:").await,
            Ok(StoredReplicaTable::NotArrived { recorded_address, configured_address })
                if recorded_address.as_ref() == recorded
                    && configured_address == location.as_str()
        ));
    }

    /// Failed attempts of the startup check: what a dataset reports for each, and whether
    /// its load retries it.
    fn failed_attempts() -> [(String, object_store::Error, bool); 6] {
        let missing = object_store::Error::NotFound {
            path: "state/_spice/probe".into(),
            source: "404 Not Found: <Code>NoSuchBucket</Code>".into(),
        };
        let denied = object_store::Error::PermissionDenied {
            path: "state/_spice/format.json".into(),
            source: "403 Forbidden: <Code>SignatureDoesNotMatch</Code>".into(),
        };
        // S3 answers a token it rejects with a 400, which the store client reports as a
        // generic error, as it does an outage. An expired one can be refreshed.
        let refused = |code: &str| object_store::Error::Generic {
            store: "S3",
            source: format!("400 Bad Request: <Code>{code}</Code>").into(),
        };
        let expired = refused("ExpiredToken");
        let invalid = refused("InvalidToken");
        let no_bucket = refused("NoSuchBucket");
        let down = object_store::Error::Generic {
            store: "S3",
            source: "connection refused".into(),
        };
        [
            (
                format!(
                    "Failed to open `runtime.state.location` 's3://bucket/state/' for Cayenne: its bucket 'bucket' does not exist, so datasets accelerated there cannot load. Create the bucket, or set `runtime.state.location` to a location in a bucket that exists. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {missing}"
                ),
                missing,
                false,
            ),
            (
                format!(
                    "Failed to open `runtime.state.location` 's3://bucket/state/' for Cayenne: the location rejected the credentials in `runtime.state.params`, so datasets accelerated there cannot load. Correct `s3_key` and `s3_secret` (or the identity `s3_auth` selects) in `runtime.state.params`. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {denied}"
                ),
                denied,
                false,
            ),
            (
                format!(
                    "Failed to open `runtime.state.location` 's3://bucket/state/' for Cayenne: the location rejected the credentials in `runtime.state.params`, so datasets accelerated there cannot load. Correct `s3_key` and `s3_secret` (or the identity `s3_auth` selects) in `runtime.state.params`. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {expired}"
                ),
                expired,
                true,
            ),
            (
                format!(
                    "Failed to open `runtime.state.location` 's3://bucket/state/' for Cayenne: the location rejected the credentials in `runtime.state.params`, so datasets accelerated there cannot load. Correct `s3_key` and `s3_secret` (or the identity `s3_auth` selects) in `runtime.state.params`. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {invalid}"
                ),
                invalid,
                false,
            ),
            (
                format!(
                    "Failed to open `runtime.state.location` 's3://bucket/state/' for Cayenne: its bucket 'bucket' does not exist, so datasets accelerated there cannot load. Create the bucket, or set `runtime.state.location` to a location in a bucket that exists. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate Cause: {no_bucket}"
                ),
                no_bucket,
                false,
            ),
            (
                "Acceleration initialization failed: Generic S3 error: connection refused"
                    .to_string(),
                down,
                true,
            ),
        ]
    }

    #[tokio::test]
    async fn stored_replica_table_reports_failed_attempts() {
        let directory = tempfile::tempdir().expect("test directory");
        let check = StateLocationCheck::new("s3://bucket/state/");
        let dataset = source(directory.path(), "orders", &check);
        let accelerator = CayenneAccelerator::new();
        for (expected, error, _) in failed_attempts() {
            check.retrying(CheckError::Store {
                cause: format!("failed check: {error}"),
                source: Arc::new(error),
            });
            let result = accelerator
                .stored_replica_table(&dataset, "sink:")
                .now_or_never()
                .expect("a dataset must not wait for another attempt");
            assert_eq!(result.expect_err("unknown role").to_string(), expected);
        }
        check.pass(StateLocationRole::Writer);
        assert!(matches!(
            accelerator.stored_replica_table(&dataset, "sink:").await,
            Ok(data_accelerator_api::StoredReplicaTable::NotReplicated)
        ));
    }

    #[tokio::test]
    async fn shared_location_replica_reports_failed_attempts() {
        let directory = tempfile::tempdir().expect("test directory");
        let check = StateLocationCheck::new("s3://bucket/state/");
        let dataset = source(directory.path(), "orders", &check);
        let location = object_native_location(&dataset).expect("shared location");
        for (expected, error, outage) in failed_attempts() {
            check.retrying(CheckError::Store {
                cause: format!("failed check: {error}"),
                source: Arc::new(error),
            });
            let error = shared_location_replica(&dataset, &location, false)
                .now_or_never()
                .expect("a catalog open must not wait for another attempt")
                .expect_err("unknown role");
            assert_eq!(error.to_string(), expected);
            // The load retries an outage and reports a refusal at once, as it does when
            // the dataset's own request fails.
            assert_eq!(
                runtime_acceleration::is_transient_object_store_failure(&error),
                outage,
                "{expected}"
            );
        }
    }

    #[tokio::test]
    async fn stored_replica_table_reports_a_change_to_the_state_location() {
        use data_accelerator_api::StoredReplicaTableError;

        let directory = tempfile::tempdir().expect("test directory");
        let state = directory.path().join("state");
        let location = url::Url::from_directory_path(&state).expect("dataset location");
        let dataset_check = StateLocationCheck::new(location.as_str());
        let startup_check = StateLocationCheck::new("s3://copy/state");
        startup_check.pass(StateLocationRole::ReadReplica {
            recorded_address: Arc::from("s3://writer/state"),
        });
        let dataset = source(directory.path(), "orders", &dataset_check)
            .with_state_location_check(startup_check);

        let error = CayenneAccelerator::new()
            .stored_replica_table(&dataset, "sink:")
            .await
            .expect_err("the checked location differs from the dataset's location");
        let StoredReplicaTableError::Storage { source } = error else {
            panic!("expected a state location error, got {error}");
        };
        assert_eq!(
            source.to_string(),
            format!(
                "Failed to open dataset 'orders' (cayenne): state location '{location}' has not finished its startup check. This instance retries."
            ),
        );
    }

    #[test]
    fn object_native_replica_vnext_disabled_message_names_the_writer_and_the_fix() {
        assert_eq!(
            replica_vnext_disabled_message("orders", "s3://writer/state"),
            "Failed to load dataset 'orders' (cayenne): this instance is a read replica of 's3://writer/state' and serves the dataset as the writing deployment stored it. Set `runtime.params.cayenne_vnext: enabled` to serve it here. To recreate it with `acceleration.mode: file_create`, run it on the deployment that writes that location."
        );
    }

    #[tokio::test]
    async fn object_native_replica_check_does_not_gate_another_location() {
        let directory = tempfile::tempdir().expect("test directory");
        let remote_check = StateLocationCheck::new("s3://runtime/state");
        let default_source = source(directory.path(), "default", &remote_check)
            .with_app(app::AppBuilder::new("test").build());
        let default_location = object_native_location(&default_source).expect("default location");
        assert!(default_location.location.starts_with("file://"));
        assert!(
            matches!(
                futures::poll!(std::pin::pin!(shared_location_replica(
                    &default_source,
                    &default_location,
                    false,
                ))),
                std::task::Poll::Ready(Ok(None))
            ),
            "an unrelated pending check must leave the default location usable"
        );

        let state = directory.path().join("state");
        let location = url::Url::from_directory_path(&state).expect("local location URL");
        let local = source(
            directory.path(),
            "local",
            &StateLocationCheck::new(location.as_str()),
        )
        .with_state_location_check(Arc::clone(&remote_check));
        let accelerator = CayenneAccelerator::new();
        let opened = tokio::time::timeout(
            Duration::from_secs(5),
            accelerator.get_or_create_catalog("", Metastore::ObjectNative, &local),
        )
        .await
        .expect("the unrelated check does not delay the open")
        .expect("the local catalog opens");
        assert!(
            opened
                .native()
                .expect("object-native catalog")
                .copy_of()
                .is_none()
        );
        assert!(state.join("cayenne/v1/catalog/head").is_file());

        let checked = source(directory.path(), "checked", &remote_check);
        let opening = accelerator.get_or_create_catalog("", Metastore::ObjectNative, &checked);
        tokio::pin!(opening);
        assert!(
            futures::poll!(opening.as_mut()).is_pending(),
            "the open local catalog must not satisfy a pending check for a different address"
        );

        let mut app = checked.app().as_ref().clone();
        app.runtime
            .state
            .as_mut()
            .expect("checked location")
            .location
            .push('/');
        let alias = checked.clone().with_app(app);
        let alias_location = object_native_location(&alias).expect("alias location");
        assert!(
            futures::poll!(std::pin::pin!(shared_location_replica(
                &alias,
                &alias_location,
                false,
            )))
            .is_pending(),
            "a trailing slash must not let the same location bypass its check"
        );
        let reason = "This state location format requires a newer version of Spice.";
        remote_check.refuse(reason);
        let result = tokio::time::timeout(Duration::from_secs(5), opening)
            .await
            .expect("the checked open finishes once the check is refused");
        let Err(Error::InvalidConfiguration { detail }) = result else {
            panic!(
                "the checked location must return its refusal instead of the cached local catalog"
            );
        };
        assert_eq!(detail.as_ref(), reason);
    }

    #[tokio::test]
    async fn object_native_replica_startup_refusal_is_not_retriable() {
        use data_accelerator_api::AcceleratorEngineRegistry;
        use datafusion::prelude::SessionContext;
        use runtime_acceleration::Engine;

        let directory = tempfile::tempdir().expect("test directory");
        let state = directory.path().join("state");
        let location = url::Url::from_directory_path(&state).expect("location URL");
        let check = StateLocationCheck::new(location.as_str());
        let reason = "Upgrade Spice to read the state location's format.";
        check.refuse(reason);
        let source = source(directory.path(), "refused", &check);
        let mut app = source.app().as_ref().clone();
        app.runtime
            .params
            .insert(CAYENNE_VNEXT_PARAM.to_string(), "enabled".to_string());
        let source = source.with_app(app);
        let mut acceleration = source.acceleration().expect("acceleration").clone();
        acceleration.engine = Engine::Cayenne;
        let source = source.with_acceleration(acceleration.clone());

        let registry = AcceleratorEngineRegistry::new();
        registry
            .register_accelerator_engine(Engine::Cayenne, Arc::new(CayenneAccelerator::new()))
            .await;
        let error = registry
            .create_accelerator_table(
                source.name().clone(),
                Arc::new(Schema::new(vec![Field::new(
                    "OrderId",
                    DataType::Int64,
                    false,
                )])),
                None,
                &acceleration,
                source.secrets(),
                Some(&source),
                Arc::new(SessionContext::new()),
            )
            .await
            .expect_err("start-up refusal must prevent table creation");
        assert!(!error.is_retriable(), "{error}");
        assert!(error.to_string().contains(reason), "{error}");
        assert!(!state.exists(), "a refused location was never opened");
    }

    #[tokio::test]
    async fn object_native_replica_waits_for_the_check_and_never_writes() {
        use object_store::ObjectStore;
        use object_store_sim::fault::FaultStore;
        use runtime_state_location::LocationStore;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let directory = tempfile::tempdir().expect("test directory");
        let state = directory.path().join("state");
        let location = url::Url::from_directory_path(&state).expect("location URL");
        let prefix = ObjectPath::from_absolute_path(&state)
            .expect("state prefix")
            .join("cayenne");
        let requests = Arc::new(FaultStore::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        let builds = AtomicUsize::new(0);
        let build_store = |_, _, _| {
            builds.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Ok(LocationStore {
                store: Arc::clone(&requests) as Arc<dyn ObjectStore>,
                prefix: prefix.to_string(),
                identity: None,
                unfinished_uploads: None,
            }))
        };
        let check = StateLocationCheck::new(location.as_str());
        let writer = CayenneAccelerator::new();
        let writer_source = source(directory.path(), "writer", &check);
        let writer_location = object_native_location(&writer_source).expect("writer location");
        let writer_cell = writer.native_catalog_cell(&writer_source, &writer_location.location);
        let opening = CayenneAccelerator::init_object_native_catalog(
            &writer_cell,
            &writer_source,
            writer_location,
            build_store,
        );
        tokio::pin!(opening);

        assert!(
            futures::poll!(opening.as_mut()).is_pending(),
            "a pending check must block the catalog open"
        );
        assert_eq!(builds.load(Ordering::Relaxed), 0);
        assert_eq!(
            requests.log().len(),
            0,
            "no state store requests while pending"
        );
        assert!(!state.exists(), "no store was provisioned while pending");
        check.pass(StateLocationRole::Writer);
        let native = tokio::time::timeout(Duration::from_secs(5), opening)
            .await
            .expect("writer open completes")
            .expect("writer catalog");
        assert!(requests.log().iter().any(|request| {
            request.op == object_store_sim::Op::Create
                && request.path == prefix.clone().join("v1").join("catalog").join("head")
        }));
        assert!(native.copy_of().is_none());
        let datasets =
            location_datasets_url(&location, native.datasets_prefix()).expect("datasets URL");
        let folder = cayenne::metastore::object_native::new_dataset_folder("orders");
        native
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new(
                    "OrderId",
                    DataType::Int64,
                    false,
                )])),
                primary_key: vec!["OrderId".to_string()],
                on_conflict: None,
                base_path: format!("{datasets}/{folder}/data"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("register writer's table");
        let role = writer
            .writer_role(&writer_source)
            .await
            .expect("writer role");
        assert!(*role.writes.borrow());
        assert_eq!(role.read_replica_of, None);

        let check = StateLocationCheck::new(location.as_str());
        let recorded_address: Arc<str> = Arc::from("s3://writer/state");
        check.pass(StateLocationRole::ReadReplica {
            recorded_address: Arc::clone(&recorded_address),
        });
        let replica = CayenneAccelerator::new();
        let replica_source = source(directory.path(), "replica", &check);
        let replica_location = object_native_location(&replica_source).expect("copy location");
        let replica_cell = replica.native_catalog_cell(&replica_source, &replica_location.location);
        let copy = CayenneAccelerator::init_object_native_catalog(
            &replica_cell,
            &replica_source,
            replica_location,
            build_store,
        )
        .await
        .expect("copy opens");
        let copy_of = copy.copy_of().expect("addresses of the replicated state");
        assert_eq!(copy_of.configured_address.as_ref(), location.as_str());
        assert_eq!(copy_of.recorded_address, recorded_address);
        assert_eq!(
            copy.get_table("orders")
                .await
                .expect("orders on the copy")
                .table_name,
            "orders"
        );
        assert!(matches!(
            replica.stored_replica_table(&replica_source, "sink:").await,
            Ok(data_accelerator_api::StoredReplicaTable::AwaitingInitialLoad {
                recorded_address: stored_writer,
                configured_address,
            }) if stored_writer == recorded_address && configured_address == location.as_str()
        ));
        writer
            .open_checkpoint_sidecar(&writer_source, OpenOption::OpenExisting)
            .await
            .expect("writer sidecar")
            .blob_checkpoint_store(runtime_checkpoint_api::INITIAL_LOAD_TABLE)
            .expect("initial load record")
            .upsert("loaded")
            .await
            .expect("record the initial load");
        let stored = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                match replica
                    .stored_replica_table(&replica_source, "sink:")
                    .await
                    .expect("read stored schema and primary key")
                {
                    data_accelerator_api::StoredReplicaTable::AwaitingInitialLoad { .. } => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    stored => return stored,
                }
            }
        })
        .await
        .expect("the copy follows the record");
        let data_accelerator_api::StoredReplicaTable::Present {
            schema,
            primary_key,
            recorded_address: stored_writer,
        } = stored
        else {
            panic!("orders is present in the copy");
        };
        assert_eq!(
            schema.as_ref(),
            &Schema::new(vec![Field::new("OrderId", DataType::Int64, false)])
        );
        assert_eq!(primary_key, ["OrderId"]);
        assert_eq!(stored_writer, recorded_address);
        let role = replica
            .writer_role(&replica_source)
            .await
            .expect("replica role");
        assert!(!*role.writes.borrow());
        assert_eq!(role.read_replica_of, Some(recorded_address));

        let unexpected = state.join("unexpected");
        let key = ObjectPath::from_absolute_path(&unexpected).expect("object key");
        for store in [copy.store(), copy.data_store()] {
            let error = store
                .put(&key, "unexpected".into())
                .await
                .expect_err("guarded store");
            assert!(
                matches!(
                    error,
                    object_store::Error::Generic {
                        store: "runtime.state",
                        ..
                    }
                ),
                "{error}"
            );
            assert!(!unexpected.exists());
        }
    }
}
