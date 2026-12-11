/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Cayenne catalog and schema provider implementations for `DataFusion`.
//!
//! Provides a dynamic-namespace catalog backed by a Cayenne [`MetadataCatalog`]
//! (`SQLite`) and local file storage for data files.
//!
//! Tables are organized into namespaces (schemas) specified at DDL time.
//! In the metadata catalog, table names are stored with a namespace prefix
//! (`namespace/table_name`) so that namespace membership survives restarts.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;

use data_components::RefreshableCatalogProvider;
use data_components::catalog_filter::TableSelector;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::Result as DFResult;
use datafusion::execution::runtime_env::RuntimeEnv;
use parking_lot::{Mutex, RwLock};
use snafu::prelude::*;

use crate::catalog::CatalogError;
use crate::metadata::{CompressionStrategy, DeletionMode, PkConflictDetection, VortexConfig};
use crate::{CayenneCatalog, CayenneContext, CayenneTableProviderBuilder, MetadataCatalog};

/// Catalog tables whose data files were found damaged, by `(table id, current
/// snapshot id)`. A catalog refresh and a query naming the table both try to
/// load it again; checking it once per state, rather than hashing its files on
/// every attempt, keeps a damaged table from costing a full read each minute.
/// A table that is dropped and recreated, or that moves to another snapshot,
/// has another key and is checked again; files restored in place are picked
/// up by a restart.
static DAMAGED_CATALOG_TABLES: std::sync::LazyLock<Mutex<HashMap<(String, String), String>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Open the catalog table `table_name` (stored as `metadata`) and check its
/// stored data files, as a dataset's are checked when it opens: a file that is
/// missing, resized, or whose bytes no longer match the digest recorded for it
/// is not served as rows. Every path that loads a catalog table outside
/// `create_table` goes through here: discovery, a lazy lookup, and
/// `CREATE TABLE IF NOT EXISTS` re-registering an existing table.
///
/// # Errors
///
/// Returns [`CatalogError::CatalogTableDataFilesDamaged`] when the files are
/// damaged (also for a table whose current state was already found damaged in
/// this process, without checking again), or the error opening it reports.
pub(crate) async fn open_catalog_table(
    catalog: &Arc<dyn MetadataCatalog>,
    runtime_env: &Arc<RuntimeEnv>,
    table_name: &str,
    metadata: &crate::metadata::TableMetadata,
) -> std::result::Result<crate::CayenneTableProvider, crate::provider::Error> {
    let state = (
        metadata.table_id.clone(),
        metadata.current_snapshot_id.clone(),
    );
    if let Some(damage) = DAMAGED_CATALOG_TABLES.lock().get(&state) {
        return Err(CatalogError::CatalogTableDataFilesDamaged {
            table_name: table_name.to_string(),
            damage: damage.clone(),
        }
        .into());
    }
    let provider = catalog_table_builder(catalog, runtime_env, table_name, &metadata.vortex_config)
        .open(table_name)
        .await?;
    match catalog
        .verify_catalog_table_data_files(
            table_name,
            metadata.vortex_config.verifies_data_file_digests(),
        )
        .await
    {
        Ok(()) => Ok(provider),
        Err(error) => {
            if let CatalogError::CatalogTableDataFilesDamaged { damage, .. } = &error {
                DAMAGED_CATALOG_TABLES.lock().insert(state, damage.clone());
            }
            Err(error.into())
        }
    }
}

/// Configuration for constructing a [`CayenneCatalogProvider`].
#[derive(Debug, Clone)]
pub struct CayenneCatalogProviderConfig {
    /// Local directory for table data files.
    pub data_dir: Option<String>,
    /// Local directory for Cayenne metadata files.
    pub metadata_dir: Option<String>,
    /// Base path used when data/metadata directories are not explicitly set.
    pub spice_data_base_path: String,
    /// The catalog's configured name, for diagnostics only.
    ///
    /// Deliberately *not* used to build the default storage paths: those are keyed on
    /// [`DEFAULT_CATALOG_NAME`] so that renaming a catalog in the spicepod does not move
    /// its data on disk. `None` falls back to that constant, which is all a caller with
    /// no separate name to give — a single-catalog tool — can say.
    pub catalog_name: Option<String>,
    /// Runtime-global footer cache size in MB, when explicitly configured by a caller.
    pub footer_cache_mb: Option<usize>,
    /// Segment cache size in MB.
    pub segment_cache_mb: Option<usize>,
    /// Target file size in MB.
    pub target_file_size_mb: Option<usize>,
    /// Compression strategy for generated Vortex files.
    pub compression_strategy: Option<CompressionStrategy>,
    /// Maximum number of concurrent file uploads when writing multiple Vortex files.
    pub upload_concurrency: Option<usize>,
    /// Number of writer partitions to use when ingesting unsorted data.
    pub write_concurrency: Option<usize>,
    /// Maximum rows in a single write that can be inlined into the metastore.
    pub inline_max_rows: Option<usize>,
    /// Maximum serialized IPC bytes in a single inlined metastore entry.
    pub inline_max_bytes: Option<usize>,
    /// Maximum Arrow in-memory bytes buffered while deciding whether to inline.
    pub inline_max_buffer_bytes: Option<usize>,
    /// Maximum inline rows before checkpointing to Vortex.
    pub inline_flush_max_rows: Option<i64>,
    /// Maximum inline entries before checkpointing to Vortex.
    pub inline_flush_max_segments: Option<i64>,
    /// Maximum inline IPC bytes before checkpointing to Vortex.
    pub inline_flush_max_bytes: Option<i64>,
    /// Primary-key conflict detection behavior for inserts.
    pub pk_conflict_detection: Option<PkConflictDetection>,
    /// Enable the closed-loop adaptive tuner (`runtime.adaptive_tuning: enabled`). When
    /// `true`, the per-table controller in `provider::context` adapts the
    /// inline-flush caps, compaction cadence/trigger, and write concurrency over
    /// time, anchored to the seeded knob values below.
    pub dynamic_tuning: bool,
    /// The runtime-wide `target_*` setpoints (`runtime.params`), carried to every table
    /// the catalog creates. They steer the closed loop and never enable it.
    /// `target_replication_lag`, in seconds.
    pub target_replication_lag_secs: Option<f64>,
    /// `target_freshness`, in seconds.
    pub target_freshness_secs: Option<f64>,
    /// `target_query_latency`, in milliseconds.
    pub target_query_latency_ms: Option<f64>,
    /// `target_convergence_window`, in seconds.
    pub target_convergence_window_secs: Option<f64>,
    /// `target_qph`, in queries per hour.
    pub target_qph: Option<f64>,
    /// Hardware-seeded background compaction interval (ms). Seeds the adaptive
    /// controller's starting point; `None` keeps the engine default.
    pub compaction_background_interval_ms: Option<u64>,
    /// Hardware-seeded small-file compaction trigger. Seeds the adaptive
    /// controller's starting point; `None` keeps the engine default.
    pub compaction_trigger_files: Option<usize>,
    /// Hardware-seeded deletion-index size that triggers the seq-prefix bake.
    /// Seeds the adaptive controller's starting point; `None` keeps the engine
    /// default.
    pub bake_deletion_index_trigger: Option<usize>,
}

/// Errors that can occur when interacting with a Cayenne catalog.
#[derive(Debug, Snafu)]
pub enum Error {
    /// Failed to initialize the Cayenne catalog.
    #[snafu(display("Failed to initialize Cayenne catalog: {source}"))]
    CatalogInit {
        /// The underlying catalog error.
        source: CatalogError,
    },

    /// The Cayenne catalog configuration is invalid.
    #[snafu(display("Invalid Cayenne catalog configuration: {message}"))]
    InvalidConfiguration {
        /// A description of the configuration problem.
        message: String,
    },

    /// Failed to create a table provider from the Cayenne catalog.
    #[snafu(display("Failed to create Cayenne table provider: {source}"))]
    TableProvider {
        /// The underlying catalog error.
        source: CatalogError,
    },

    /// The catalog's data directory contains its own metastore.
    #[snafu(display(
        "Failed to load catalog '{catalog_name}' (cayenne): its data directory '{data_dir}' contains the metastore at '{metadata_dir}', so clearing the data directory would delete the catalog that holds the manifests, snapshot pointers and partition rows for every Cayenne table in this instance. Move that metastore directory — `cayenne.db` and its `-wal`/`-shm` sidecars — to a location outside '{data_dir}', then set `cayenne_metadata_dir` to where you moved it; repointing `cayenne_metadata_dir` without moving the files opens a new empty catalog and every existing table stops resolving. See: https://spiceai.org/docs/components/catalogs/cayenne"
    ))]
    MetastoreInsideDataDir {
        /// The catalog whose configuration was refused.
        catalog_name: String,
        /// The resolved data directory.
        data_dir: String,
        /// The resolved metastore directory it contains.
        metadata_dir: String,
    },

    /// Neither directory could be placed on the filesystem, so the check cannot run.
    #[snafu(display(
        "Failed to load catalog '{catalog_name}' (cayenne): could not resolve its data directory '{data_dir}' or metastore directory '{metadata_dir}', so Spice cannot establish that they are separate and will not open a catalog it might later delete. Check that both paths and their parents exist and are readable. Cause: {source}. See: https://spiceai.org/docs/components/catalogs/cayenne"
    ))]
    CayenneDirsUnresolvable {
        /// The catalog whose configuration was refused.
        catalog_name: String,
        /// The resolved data directory.
        data_dir: String,
        /// The resolved metastore directory.
        metadata_dir: String,
        /// Why the path could not be resolved.
        source: std::io::Error,
    },
}

/// A specialized [`Result`](std::result::Result) type for Cayenne catalog operations.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Default catalog name used when no catalog ID is specified.
const DEFAULT_CATALOG_NAME: &str = "cayenne";

/// `DataFusion` [`CatalogProvider`] backed by a Cayenne metadata catalog.
///
/// Schemas are created dynamically when tables are created via DDL.
/// There are no automatic "default" or "public" schemas; tables are only
/// accessible through the namespace they were explicitly created in
/// (e.g., `my_catalog.my_namespace.my_table`).
///
/// Data is stored on local disk, metadata in local `SQLite`.
pub struct CayenneCatalogProvider {
    /// The underlying Cayenne metadata catalog (`SQLite`).
    catalog: Arc<dyn MetadataCatalog>,
    /// Vortex configuration for table providers.
    vortex_config: VortexConfig,
    /// Base path for table data on local disk.
    data_base_path: String,
    /// Local metadata directory.
    metadata_dir: String,
    /// Shared `RuntimeEnv` from the main Spice runtime for cache coherence.
    runtime_env: Arc<RuntimeEnv>,
    /// Which of the catalog's tables the configuration selects. Applied to the
    /// namespace-qualified name (`"{namespace}.{table}"`), matching the naming
    /// the SQL catalog connectors match `include`/`exclude` against.
    table_selector: TableSelector,
    /// Schema providers keyed by namespace name, created dynamically via DDL.
    schemas: RwLock<HashMap<String, Arc<dyn SchemaProvider>>>,
}

impl std::fmt::Debug for CayenneCatalogProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneCatalogProvider")
            .field("data_base_path", &self.data_base_path)
            .field("metadata_dir", &self.metadata_dir)
            .finish_non_exhaustive()
    }
}

impl CayenneCatalogProvider {
    /// Refuse a catalog whose data directory would contain its metastore.
    ///
    /// The dataset-level accelerator runs the same by-name check immediately before the
    /// recursive delete a schema recreate performs. This path has no such delete today,
    /// so the check runs at open time instead — the point where the operator can still
    /// edit the spicepod, rather than on the first teardown a later change introduces.
    /// Both call the one implementation in [`crate::metastore_layout`], so the two
    /// surfaces cannot drift into disagreeing about what overlaps.
    ///
    /// Neither directory need exist yet: an unresolvable *component* is taken as itself
    /// and the comparison degrades to a lexical one. An unresolvable *path* is a
    /// different matter and refuses, because an overlap that cannot be ruled out is one
    /// that has to be assumed.
    ///
    /// A data directory naming an object store is compared rather than exempted, because
    /// this provider creates whatever it is given — see the call below.
    async fn ensure_metastore_outside_data_dir(
        catalog_name: &str,
        data_dir: &str,
        metadata_dir: &str,
    ) -> Result<()> {
        // The local variant, not the exempting one: this provider creates both directories
        // with `create_dir_all` exactly as configured, so every value here is a filesystem
        // path and neither URI accommodation applies. The object-store exemption is a
        // substring test for `://`, which would wave through a local directory whose name
        // merely contains it; and the `file:` stripping would compare `{cwd}/data` while
        // the directory actually created is named `file:data`. Unlike the accelerator,
        // this path has no second, exemption-free scan of the disk behind it to catch
        // either.
        let overlap =
            crate::metastore_layout::overlapping_metastore_dir_local(data_dir, metadata_dir)
                .await
                .map_err(|source| Error::CayenneDirsUnresolvable {
                    catalog_name: catalog_name.to_string(),
                    data_dir: data_dir.to_string(),
                    metadata_dir: metadata_dir.to_string(),
                    source,
                })?;

        if let Some((data, metadata)) = overlap {
            return Err(Error::MetastoreInsideDataDir {
                catalog_name: catalog_name.to_string(),
                data_dir: data.to_string_lossy().into_owned(),
                metadata_dir: metadata.to_string_lossy().into_owned(),
            });
        }
        Ok(())
    }

    /// Create a new Cayenne catalog provider.
    ///
    /// Initializes the `SQLite` metadata catalog and local file storage.
    ///
    /// `table_selector` carries the catalog's `include`/`exclude` patterns;
    /// pass [`TableSelector::select_all`] for a catalog that configured
    /// neither. It is taken as its own argument rather than a
    /// [`CayenneCatalogProviderConfig`] field because it decides which tables
    /// exist for this catalog, not how they are stored or tuned.
    ///
    /// # Errors
    ///
    /// Returns an error if the metadata or data directories cannot be created,
    /// if the metadata catalog fails to initialize, or if the data directory would
    /// contain the metastore — see [`Self::ensure_metastore_outside_data_dir`].
    pub async fn try_new(
        config: CayenneCatalogProviderConfig,
        runtime_env: Arc<RuntimeEnv>,
        table_selector: TableSelector,
    ) -> Result<Self> {
        let catalog_name = DEFAULT_CATALOG_NAME;
        // Storage paths stay keyed on the constant above; only diagnostics use the
        // configured name, so an operator with several Cayenne catalogs is told which one
        // was refused without a rename relocating anybody's data.
        let reported_name = config
            .catalog_name
            .as_deref()
            .unwrap_or(DEFAULT_CATALOG_NAME);
        let spice_data_base_path = config.spice_data_base_path.as_str();

        // Resolve metadata directory
        let metadata_dir = config
            .metadata_dir
            .clone()
            .unwrap_or_else(|| format!("{spice_data_base_path}/cayenne_{catalog_name}/metadata"));

        // Resolved before either directory is created, because the check below refuses a
        // configuration and a refused catalog must not leave a metastore behind it.
        let data_dir = config
            .data_dir
            .clone()
            .unwrap_or_else(|| format!("{spice_data_base_path}/cayenne_{catalog_name}/data"));

        Self::ensure_metastore_outside_data_dir(reported_name, &data_dir, &metadata_dir).await?;

        // Ensure metadata directory exists
        tokio::fs::create_dir_all(&metadata_dir)
            .await
            .map_err(|e| Error::InvalidConfiguration {
                message: format!("Failed to create metadata directory '{metadata_dir}': {e}"),
            })?;

        // Asked a second time, and both calls are load-bearing. A path component that does
        // not exist resolves to itself, and `canonicalize` reports a *dangling symlink* as
        // `NotFound` exactly as it reports an absent entry — so a `cayenne_data_dir` that is
        // a symlink to a not-yet-existing directory compares as the literal link path, and
        // the check above cannot see that creating the metadata directory is what makes the
        // link live and points it at that very directory. Re-asking here closes that
        // creation-order window, and it must happen *before* the metastore is opened below:
        // by then a refusal would leave a `cayenne.db` behind for the next start to find.
        Self::ensure_metastore_outside_data_dir(reported_name, &data_dir, &metadata_dir).await?;

        // Initialize SQLite catalog
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).context(CatalogInitSnafu)?)
            as Arc<dyn MetadataCatalog>;

        catalog.init().await.context(CatalogInitSnafu)?;

        // Initialize local file storage
        tokio::fs::create_dir_all(&data_dir)
            .await
            .map_err(|e| Error::InvalidConfiguration {
                message: format!("Failed to create data directory '{data_dir}': {e}"),
            })?;

        // Ensure trailing slash for consistent path joining
        let data_base_path = if data_dir.ends_with('/') {
            data_dir
        } else {
            format!("{data_dir}/")
        };

        tracing::info!("Cayenne catalog using local file storage at '{data_base_path}'");

        // Parse Vortex config from parameters
        let vortex_config = Self::vortex_config_from_config(&config);

        let provider = Self {
            catalog,
            vortex_config,
            data_base_path,
            metadata_dir,
            runtime_env,
            table_selector,
            schemas: RwLock::new(HashMap::new()),
        };

        Ok(provider)
    }

    /// Returns a reference to the underlying Cayenne metadata catalog.
    #[must_use]
    pub fn metadata_catalog(&self) -> &Arc<dyn MetadataCatalog> {
        &self.catalog
    }

    /// Returns the base data path on local disk.
    #[must_use]
    pub fn data_base_path(&self) -> &str {
        &self.data_base_path
    }

    /// Returns the Vortex configuration.
    #[must_use]
    pub fn vortex_config(&self) -> &VortexConfig {
        &self.vortex_config
    }

    /// Returns the shared `RuntimeEnv`.
    #[must_use]
    pub fn runtime_env(&self) -> &Arc<RuntimeEnv> {
        &self.runtime_env
    }

    /// Returns the metadata directory path.
    #[must_use]
    pub fn metadata_dir(&self) -> &str {
        &self.metadata_dir
    }

    /// Returns which of the catalog's tables the configuration selects.
    ///
    /// Schema providers built outside [`Self::refresh`] -- the DDL path -- take
    /// their selector from here, so every namespace in the catalog resolves a
    /// table name the same way.
    #[must_use]
    pub fn table_selector(&self) -> &TableSelector {
        &self.table_selector
    }

    /// Returns the schema provider for a namespace if it exists.
    #[must_use]
    pub fn schema_provider(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schemas.read().get(name).cloned()
    }

    /// Registers or replaces a schema provider for a namespace.
    ///
    /// # Errors
    ///
    pub fn register_schema_provider(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> DFResult<Option<Arc<dyn SchemaProvider>>> {
        Ok(self.schemas.write().insert(name.to_string(), schema))
    }

    fn vortex_config_from_config(provider_config: &CayenneCatalogProviderConfig) -> VortexConfig {
        let mut config = VortexConfig {
            footer_cache_mb: provider_config.footer_cache_mb,
            ..Default::default()
        };
        if let Some(v) = provider_config.segment_cache_mb {
            config.segment_cache_mb = v;
        }
        if let Some(v) = provider_config.target_file_size_mb {
            config.target_vortex_file_size_mb = v;
        }
        if let Some(v) = provider_config.compression_strategy.as_ref() {
            config.compression_strategy = v.clone();
        }
        if let Some(v) = provider_config.upload_concurrency {
            config.upload_concurrency = v.max(1);
        }
        if let Some(v) = provider_config.write_concurrency {
            config.write_concurrency = Some(v.max(1));
        }
        if let Some(v) = provider_config.inline_max_rows {
            config.inline_max_rows = v;
        }
        if let Some(v) = provider_config.inline_max_bytes {
            config.inline_max_bytes = v;
        }
        if let Some(v) = provider_config.inline_max_buffer_bytes {
            config.inline_max_buffer_bytes = v;
        }
        if let Some(v) = provider_config.inline_flush_max_rows {
            config.inline_flush_max_rows = v.max(0);
        }
        if let Some(v) = provider_config.inline_flush_max_segments {
            config.inline_flush_max_segments = v.max(0);
        }
        if let Some(v) = provider_config.inline_flush_max_bytes {
            config.inline_flush_max_bytes = v.max(0);
        }
        if let Some(v) = provider_config.pk_conflict_detection {
            config.pk_conflict_detection = v;
        }
        if let Some(v) = provider_config.compaction_background_interval_ms {
            config.compaction_background_interval_ms = v;
        }
        if let Some(v) = provider_config.compaction_trigger_files {
            config.compaction_trigger_files = v;
        }
        if let Some(v) = provider_config.bake_deletion_index_trigger {
            config.bake_deletion_index_trigger = v;
        }
        // Enable the closed loop last so it anchors to the seeded knob values
        // above (the controller bounds derive from `[floor, 4×seed]`).
        config.dynamic_tuning = provider_config.dynamic_tuning;
        config.goal_replication_lag_secs = provider_config.target_replication_lag_secs;
        config.goal_freshness_secs = provider_config.target_freshness_secs;
        config.goal_query_latency_ms = provider_config.target_query_latency_ms;
        config.goal_convergence_window_secs = provider_config.target_convergence_window_secs;
        config.goal_qph = provider_config.target_qph;
        config
    }
}

impl CatalogProvider for CayenneCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.schemas.read().keys().cloned().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schema_provider(name)
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> DFResult<Option<Arc<dyn SchemaProvider>>> {
        self.register_schema_provider(name, schema)
    }
}

#[async_trait]
impl RefreshableCatalogProvider for CayenneCatalogProvider {
    async fn refresh(&self) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let table_names = self.catalog.list_table_names().await.unwrap_or_else(|e| {
            tracing::warn!("Failed to list existing Cayenne tables: {e}");
            Vec::new()
        });

        // Group tables by namespace (tables stored as "namespace/table_name" in metadata).
        let mut grouped: HashMap<String, Vec<String>> = HashMap::new();
        for full_name in &table_names {
            if let Some((ns, table)) = full_name.split_once('/') {
                // The catalog's `include`/`exclude` decide membership here, at
                // the point the catalog discovers a table, so a withheld table
                // never reaches a schema provider.
                if let Some(reason) = self
                    .table_selector
                    .rejection_reason(&format!("{ns}.{table}"))
                {
                    tracing::debug!("Cayenne table '{ns}.{table}' {reason}, skipping");
                    continue;
                }
                grouped
                    .entry(ns.to_string())
                    .or_default()
                    .push(full_name.clone());
            } else {
                tracing::debug!("Cayenne table '{full_name}' has no namespace prefix, skipping");
            }
        }

        let existing_schemas = self.schemas.read().clone();

        let mut new_schemas: HashMap<String, Arc<dyn SchemaProvider>> = HashMap::new();
        for (ns, full_names) in &grouped {
            let existing_cayenne_schema = existing_schemas
                .get(ns)
                .and_then(|schema| schema.downcast_ref::<CayenneSchemaProvider>());
            // A table this catalog already loaded keeps its provider (see
            // `refresh_from`), so it is not opened, and its files are not
            // checked, again: only tables new to the catalog are loaded.
            let prefix = format!("{ns}/");
            let to_load: Vec<String> = full_names
                .iter()
                .filter(|full_name| {
                    existing_cayenne_schema.is_none_or(|schema| {
                        !schema.table_exist(full_name.strip_prefix(&prefix).unwrap_or(full_name))
                    })
                })
                .cloned()
                .collect();
            let refreshed_schema = CayenneSchemaProvider::try_new(
                Arc::clone(&self.catalog),
                ns,
                &to_load,
                Arc::clone(&self.runtime_env),
                self.table_selector.clone(),
            )
            .await?;

            if let Some(existing_schema) = existing_schemas.get(ns)
                && let Some(existing_cayenne_schema) = existing_cayenne_schema
            {
                let listed: std::collections::HashSet<&str> = full_names
                    .iter()
                    .map(|full_name| full_name.strip_prefix(&prefix).unwrap_or(full_name))
                    .collect();
                existing_cayenne_schema.refresh_from(&refreshed_schema, &listed);
                new_schemas.insert(ns.clone(), Arc::clone(existing_schema));
            } else {
                new_schemas.insert(ns.clone(), Arc::new(refreshed_schema));
            }
        }

        for (ns, existing_schema) in &existing_schemas {
            if grouped.contains_key(ns) {
                continue;
            }

            if let Some(existing_cayenne_schema) =
                existing_schema.downcast_ref::<CayenneSchemaProvider>()
            {
                existing_cayenne_schema.clear_tables();
            }
        }

        if !new_schemas.is_empty() {
            let total_tables: usize = grouped.values().map(Vec::len).sum();
            tracing::debug!(
                "Loaded {total_tables} existing Cayenne table{} across {} namespace{}",
                if total_tables == 1 { "" } else { "s" },
                new_schemas.len(),
                if new_schemas.len() == 1 { "" } else { "s" },
            );
        }

        *self.schemas.write() = new_schemas;

        Ok(())
    }
}

/// Schema provider for a single namespace within a Cayenne catalog.
///
/// Tables in the Cayenne metadata catalog are stored with namespace-prefixed
/// names (`namespace/table_name`). This schema provider manages tables for
/// one namespace, exposing them under their short (unqualified) names.
pub struct CayenneSchemaProvider {
    /// The underlying Cayenne metadata catalog.
    catalog: Arc<dyn MetadataCatalog>,
    /// The namespace this schema provider represents.
    namespace: String,
    /// Shared `RuntimeEnv` for cache coherence with the main runtime.
    runtime_env: Arc<RuntimeEnv>,
    /// The catalog's selector, carried down so the lazy-load path in
    /// [`SchemaProvider::table`] withholds the same tables discovery does.
    table_selector: TableSelector,
    /// Table providers keyed by short (unqualified) table name.
    tables: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
}

impl std::fmt::Debug for CayenneSchemaProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneSchemaProvider").finish()
    }
}

impl CayenneSchemaProvider {
    /// Create a new schema provider for a namespace, loading specified tables.
    ///
    /// `full_table_names` are namespace-prefixed names (`namespace/table_name`) as
    /// stored in the Cayenne metadata catalog.
    ///
    /// # Errors
    ///
    /// Returns an error if any table fails to load from the catalog.
    pub async fn try_new(
        catalog: Arc<dyn MetadataCatalog>,
        namespace: &str,
        full_table_names: &[String],
        runtime_env: Arc<RuntimeEnv>,
        table_selector: TableSelector,
    ) -> Result<Self> {
        let ns_prefix = format!("{namespace}/");
        let mut tables: HashMap<String, Arc<dyn TableProvider>> = HashMap::new();
        for full_name in full_table_names {
            let short_name = full_name.strip_prefix(&ns_prefix).unwrap_or(full_name);
            match Self::load_table(&catalog, full_name, &runtime_env).await {
                Ok(Some(provider)) => {
                    tables.insert(short_name.to_string(), provider);
                }
                Ok(None) => {
                    tracing::debug!(
                        "Table '{full_name}' listed in catalog but could not be loaded"
                    );
                }
                Err(e) => {
                    tracing::warn!("Failed to load Cayenne table '{full_name}': {e}");
                }
            }
        }

        Ok(Self {
            catalog,
            namespace: namespace.to_string(),
            runtime_env,
            table_selector,
            tables: RwLock::new(tables),
        })
    }

    /// Create an empty schema provider for a namespace (used by DDL).
    ///
    /// Callers pass the owning catalog's
    /// [`CayenneCatalogProvider::table_selector`] so a namespace created by DDL
    /// resolves table names the same way a discovered one does.
    #[must_use]
    pub fn new_empty(
        catalog: Arc<dyn MetadataCatalog>,
        namespace: String,
        runtime_env: Arc<RuntimeEnv>,
        table_selector: TableSelector,
    ) -> Self {
        Self {
            catalog,
            namespace,
            runtime_env,
            table_selector,
            tables: RwLock::new(HashMap::new()),
        }
    }

    fn tables_snapshot(&self) -> HashMap<String, Arc<dyn TableProvider>> {
        self.tables.read().clone()
    }

    /// Synchronous lookup of a cached table provider by name. Unlike the async
    /// [`SchemaProvider::table`], this reads the in-memory table cache directly,
    /// so callers that need a table's schema from a sync context (e.g. the
    /// `executor_table` UDTF's `TableFunctionImpl::call`) can avoid blocking.
    #[must_use]
    pub fn table_sync(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.tables.read().get(name).cloned()
    }

    fn replace_tables(&self, tables: HashMap<String, Arc<dyn TableProvider>>) {
        *self.tables.write() = tables;
    }

    /// Take the tables `source` loaded, keeping each table this schema already
    /// holds that the catalog still lists (`listed`, short names).
    fn refresh_from(&self, source: &Self, listed: &std::collections::HashSet<&str>) {
        let existing_tables = self.tables_snapshot();
        let refreshed_tables = source.tables_snapshot();
        let mut merged_tables = HashMap::with_capacity(listed.len());
        for (table_name, existing_provider) in &existing_tables {
            if listed.contains(table_name.as_str()) {
                merged_tables.insert(table_name.clone(), Arc::clone(existing_provider));
            }
        }

        for (table_name, refreshed_provider) in refreshed_tables {
            let provider_to_use = if let Some(existing_provider) = existing_tables.get(&table_name)
            {
                // Existing providers are authoritative — their in-memory state is kept up-to-date by writes (insert, delete, etc).
                // Reloading from the catalog is redundant and leads to unnecessary work and side effects including cache invalidations
                Arc::clone(existing_provider)
            } else {
                refreshed_provider
            };

            merged_tables.insert(table_name, provider_to_use);
        }

        self.replace_tables(merged_tables);
    }

    fn clear_tables(&self) {
        self.replace_tables(HashMap::new());
    }

    /// Returns a reference to the underlying Cayenne metadata catalog.
    #[must_use]
    pub fn metadata_catalog(&self) -> &Arc<dyn MetadataCatalog> {
        &self.catalog
    }

    /// Returns the namespace this schema provider represents.
    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// Whether the catalog selects `short_name` in this namespace.
    ///
    /// For callers that enumerate the metadata catalog themselves instead of
    /// reading this provider's tables -- cluster table discovery does, to avoid
    /// depending on the in-memory cache. Asking here keeps them from picking up
    /// a table the catalog's `include`/`exclude` withheld.
    #[must_use]
    pub fn selects_table(&self, short_name: &str) -> bool {
        self.table_selector
            .selects_table(&self.namespace, short_name)
    }

    /// Construct the full metadata table name for a short table name.
    fn full_table_name(&self, short_name: &str) -> String {
        format!("{}/{short_name}", self.namespace)
    }

    /// Create a [`CayenneTableProvider`] for a table by its full metadata name.
    async fn load_table(
        catalog: &Arc<dyn MetadataCatalog>,
        table_name: &str,
        runtime_env: &Arc<RuntimeEnv>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        // Check if the table exists in the catalog
        match catalog.get_table(table_name).await {
            Ok(metadata) => {
                let known_damaged = DAMAGED_CATALOG_TABLES.lock().contains_key(&(
                    metadata.table_id.clone(),
                    metadata.current_snapshot_id.clone(),
                ));
                let opened = open_catalog_table(catalog, runtime_env, table_name, &metadata).await;
                match opened {
                    Ok(provider) => Ok(Some(Arc::new(provider) as Arc<dyn TableProvider>)),
                    // Reported when it was found; a later refresh or lookup does
                    // not repeat the WARN.
                    Err(e) if known_damaged => {
                        tracing::debug!("Cayenne table '{table_name}' is not loaded: {e}");
                        Ok(None)
                    }
                    Err(e) => {
                        tracing::warn!("Failed to open Cayenne table '{table_name}': {e}");
                        Ok(None)
                    }
                }
            }
            Err(CatalogError::TableNotFound { .. }) => Ok(None),
            Err(e) => Err(Error::TableProvider { source: e }),
        }
    }
}

#[async_trait]
impl SchemaProvider for CayenneSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        self.tables.read().keys().cloned().collect()
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables.read().contains_key(name)
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        // Check in-memory cache first. The cache holds what this catalog has
        // already registered -- discovery filtered it on the way in, and DDL
        // registers deliberately -- so it is served without re-deciding, which
        // also keeps `table` and `table_names` reporting the same set.
        if let Some(provider) = self.tables.read().get(name) {
            return Ok(Some(Arc::clone(provider)));
        }

        // A miss falls through to the catalog, which would otherwise re-admit a
        // table `refresh` withheld: naming it in a query is enough. Apply the
        // same decision here so `exclude` cannot be bypassed that way.
        if let Some(reason) = self
            .table_selector
            .rejection_reason(&format!("{}.{name}", self.namespace))
        {
            tracing::debug!(
                "Cayenne table '{}.{name}' {reason}, not loading it",
                self.namespace
            );
            return Ok(None);
        }

        // Try to load from catalog (lazy loading) using namespace-prefixed name
        let full_name = self.full_table_name(name);
        match Self::load_table(&self.catalog, &full_name, &self.runtime_env).await {
            Ok(Some(provider)) => {
                self.tables
                    .write()
                    .insert(name.to_string(), Arc::clone(&provider));
                Ok(Some(provider))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(datafusion::error::DataFusionError::External(Box::new(e))),
        }
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DFResult<Option<Arc<dyn TableProvider>>> {
        Ok(self.tables.write().insert(name, table))
    }

    fn deregister_table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        Ok(self.tables.write().remove(name))
    }
}

/// A builder that opens a table of a Cayenne catalog with its stored
/// configuration, and with `deletion_mode: auto` set up for this runtime as the
/// accelerator sets it up for a dataset. On a runtime where `auto` may not keep a
/// small table compacted whole alongside its writes, with fewer than 8 physical CPU
/// cores or not on Linux ([`crate::auto_keeps_small_tables_compacted`]), an `auto` table
/// keeps key deletes from the start ([`VortexConfig::auto_keeps_key_deletes`]). The
/// setting is not stored, so the table chooses again wherever it next opens.
pub(crate) fn catalog_table_builder(
    catalog: &Arc<dyn MetadataCatalog>,
    runtime_env: &Arc<RuntimeEnv>,
    table_name: &str,
    stored: &VortexConfig,
) -> CayenneTableProviderBuilder {
    let mut config = stored.clone();
    if config.deletion_mode == DeletionMode::Auto && !crate::auto_keeps_small_tables_compacted() {
        config.auto_keeps_key_deletes = true;
    }
    CayenneTableProviderBuilder::new(Arc::clone(catalog), Arc::clone(runtime_env)).with_context(
        CayenneContext::new(&config, Arc::clone(runtime_env), table_name),
    )
}

#[cfg(test)]
mod tests {
    use super::{CayenneCatalogProvider, CayenneCatalogProviderConfig, Error};

    /// A config that configures nothing but the base path, so each test states only the
    /// two directories it is about.
    fn config(base: &str) -> CayenneCatalogProviderConfig {
        CayenneCatalogProviderConfig {
            data_dir: None,
            metadata_dir: None,
            spice_data_base_path: base.to_string(),
            catalog_name: None,
            footer_cache_mb: None,
            segment_cache_mb: None,
            target_file_size_mb: None,
            compression_strategy: None,
            upload_concurrency: None,
            write_concurrency: None,
            inline_max_rows: None,
            inline_max_bytes: None,
            inline_max_buffer_bytes: None,
            inline_flush_max_rows: None,
            inline_flush_max_segments: None,
            inline_flush_max_bytes: None,
            pk_conflict_detection: None,
            dynamic_tuning: false,
            target_replication_lag_secs: None,
            target_freshness_secs: None,
            target_query_latency_ms: None,
            target_convergence_window_secs: None,
            target_qph: None,
            compaction_background_interval_ms: None,
            compaction_trigger_files: None,
            bake_deletion_index_trigger: None,
        }
    }

    /// The defaults this connector ships are structurally disjoint — `…/data` beside
    /// `…/metadata` — so the guard must not refuse a catalog that configured nothing.
    /// Without this, "the guard fires" and "the guard fires on everything" look alike.
    #[tokio::test]
    async fn the_default_layout_is_accepted() {
        let base = tempfile::tempdir().expect("temp dir");
        let base = base.path().to_string_lossy();

        // The two spellings `try_new` falls back to when neither is configured.
        let data_dir = format!("{base}/cayenne_cayenne/data");
        let metadata_dir = format!("{base}/cayenne_cayenne/metadata");

        CayenneCatalogProvider::ensure_metastore_outside_data_dir(
            "cayenne",
            &data_dir,
            &metadata_dir,
        )
        .await
        .expect("the shipped defaults are disjoint");
    }

    /// Regression test for #13105: the catalog connector carries the same
    /// `data_dir`/`metadata_dir` pair as the dataset-level accelerator and validated
    /// neither, so an operator could point the metastore inside the directory a
    /// teardown clears. Refused at open time, where the spicepod can still be edited.
    #[tokio::test]
    async fn a_metastore_inside_the_data_dir_is_refused() {
        let base = tempfile::tempdir().expect("temp dir");
        let data_dir = base.path().join("data").to_string_lossy().into_owned();
        let metadata_dir = format!("{data_dir}/catalog");

        let error = CayenneCatalogProvider::ensure_metastore_outside_data_dir(
            "trades",
            &data_dir,
            &metadata_dir,
        )
        .await
        .expect_err("a metastore inside the data directory must be refused");

        assert!(
            matches!(error, Error::MetastoreInsideDataDir { .. }),
            "expected a metastore-overlap refusal, got: {error}"
        );

        let rendered = error.to_string();
        for expected in [
            "trades",
            "cayenne_metadata_dir",
            // The remedy has to say *move*, not merely repoint: an operator who only
            // changes `cayenne_metadata_dir` gets a new empty catalog and every existing
            // table stops resolving, which is the failure this refusal exists to prevent.
            "Move that metastore directory",
            "opens a new empty catalog",
            "https://spiceai.org/docs/components/catalogs/cayenne",
        ] {
            assert!(
                rendered.contains(expected),
                "the refusal must name `{expected}` so an operator can act on it: {rendered}"
            );
        }
    }

    /// The two directories being one directory is the same catalog loss, and is what a
    /// single `cayenne_data_dir` pointed at the metastore produces.
    #[tokio::test]
    async fn a_metastore_at_the_data_dir_itself_is_refused() {
        let base = tempfile::tempdir().expect("temp dir");
        let shared = base.path().join("shared").to_string_lossy().into_owned();

        let error =
            CayenneCatalogProvider::ensure_metastore_outside_data_dir("trades", &shared, &shared)
                .await
                .expect_err("one directory serving as both must be refused");
        assert!(
            matches!(error, Error::MetastoreInsideDataDir { .. }),
            "expected a metastore-overlap refusal, got: {error}"
        );
    }

    /// The refusal has to land before either directory is created: a catalog that is
    /// refused must not leave a metastore — or the directory that would hold one —
    /// behind it, since the next start would then find a catalog where the operator
    /// never put one.
    #[tokio::test]
    async fn a_refused_catalog_creates_no_directories() {
        let base = tempfile::tempdir().expect("temp dir");
        let mut config = config(&base.path().to_string_lossy());
        let data_dir = base.path().join("data");
        config.data_dir = Some(data_dir.to_string_lossy().into_owned());
        config.metadata_dir = Some(data_dir.join("catalog").to_string_lossy().into_owned());

        let error = CayenneCatalogProvider::try_new(
            config,
            std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()),
            data_components::catalog_filter::TableSelector::select_all(),
        )
        .await
        .expect_err("an overlapping catalog configuration must be refused");

        assert!(
            matches!(error, Error::MetastoreInsideDataDir { .. }),
            "expected a metastore-overlap refusal, got: {error}"
        );
        assert!(
            !data_dir.exists(),
            "a refused catalog must not have created {}",
            data_dir.display()
        );
    }

    /// Regression test for the creation-order bypass: `canonicalize` reports a dangling
    /// symlink as `NotFound`, exactly as it reports an absent entry, so a `data_dir` that
    /// is a symlink to a directory that does not exist yet compares as the literal link
    /// path and reads as disjoint. Creating the metadata directory is then what makes the
    /// link live and aims it at that directory, so the catalog would open with its data
    /// and its metastore in one physical directory. `try_new` re-asks after the metadata
    /// directory exists and before the metastore is opened, which is what catches it.
    #[tokio::test]
    async fn a_data_dir_symlinked_onto_a_not_yet_created_metastore_is_refused() {
        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("meta");
        let data_dir = base.path().join("data");

        // Dangling on purpose: `meta` does not exist yet, so neither path resolves.
        std::os::unix::fs::symlink(&metadata_dir, &data_dir).expect("create a dangling link");
        assert!(
            !metadata_dir.exists(),
            "the link must dangle for this to be the case under test"
        );

        let mut config = config(&base.path().to_string_lossy());
        config.data_dir = Some(data_dir.to_string_lossy().into_owned());
        config.metadata_dir = Some(metadata_dir.to_string_lossy().into_owned());

        let error = CayenneCatalogProvider::try_new(
            config,
            std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()),
            data_components::catalog_filter::TableSelector::select_all(),
        )
        .await
        .expect_err("a data directory that resolves onto the metastore must be refused");

        assert!(
            matches!(error, Error::MetastoreInsideDataDir { .. }),
            "expected a metastore-overlap refusal, got: {error}"
        );
        assert!(
            !metadata_dir.join("cayenne.db").exists(),
            "the refusal must land before the metastore is created"
        );
    }

    /// A sibling that merely shares a name prefix is disjoint. Refusing it would break
    /// a working configuration, which is the cost of a containment test that compares
    /// strings rather than path components.
    #[tokio::test]
    async fn a_sibling_sharing_a_name_prefix_is_accepted() {
        let base = tempfile::tempdir().expect("temp dir");
        let data_dir = base.path().join("meta").to_string_lossy().into_owned();
        let metadata_dir = base.path().join("metadata").to_string_lossy().into_owned();

        CayenneCatalogProvider::ensure_metastore_outside_data_dir(
            "trades",
            &data_dir,
            &metadata_dir,
        )
        .await
        .expect("`meta` and `metadata` are siblings, not nested");
    }

    /// An object-store-looking data directory is accepted because it does not contain the
    /// metastore, not because it was waved past the comparison. This provider creates
    /// `data_dir` locally whatever it says, so nothing here may be exempted on the
    /// strength of a `://` in its name.
    #[tokio::test]
    async fn an_object_store_shaped_data_dir_is_compared_not_exempted() {
        CayenneCatalogProvider::ensure_metastore_outside_data_dir(
            "trades",
            "s3://bucket/trades/",
            "/var/spice/metadata",
        )
        .await
        .expect("a data directory that does not contain the metastore is accepted");
    }

    /// Regression test for the sibling of the exemption hole, and the same root cause: the
    /// URI reading strips a `file:` prefix, so `file:data` was compared as `{cwd}/data`
    /// while `create_dir_all` creates a directory literally named `file:data`. A metastore
    /// configured inside the directory that actually gets created was therefore never
    /// compared — the guard answering confidently about a path that does not exist.
    #[tokio::test]
    async fn a_data_dir_spelled_as_a_file_uri_is_compared_where_it_is_created() {
        let cwd = std::env::current_dir().expect("a working directory");

        // What `create_dir_all("file:data")` actually makes, and a metastore inside it.
        let created = cwd.join("file:data");
        let metadata_dir = created.join("catalog").to_string_lossy().into_owned();

        let error = CayenneCatalogProvider::ensure_metastore_outside_data_dir(
            "trades",
            "file:data",
            &metadata_dir,
        )
        .await
        .expect_err("the directory that gets created is the one that must be compared");
        assert!(
            matches!(error, Error::MetastoreInsideDataDir { .. }),
            "expected a metastore-overlap refusal, got: {error}"
        );
    }

    /// Regression test for the exemption hole: `is_local_path` is a substring test for
    /// `://`, so a perfectly ordinary local directory whose *name* contains it would be
    /// treated as object storage and skip the comparison entirely — while `create_dir_all`
    /// still creates it and a metastore configured inside it is still reachable. The
    /// accelerator can afford that exemption because an exemption-free on-disk scan gates
    /// its delete; this path has no such second check.
    #[tokio::test]
    async fn a_local_data_dir_whose_name_contains_a_scheme_is_still_compared() {
        let base = tempfile::tempdir().expect("temp dir");
        let data_dir = base.path().join("q://data").to_string_lossy().into_owned();
        let metadata_dir = format!("{data_dir}/catalog");

        let error = CayenneCatalogProvider::ensure_metastore_outside_data_dir(
            "trades",
            &data_dir,
            &metadata_dir,
        )
        .await
        .expect_err("a local directory is compared however its name is spelled");
        assert!(
            matches!(error, Error::MetastoreInsideDataDir { .. }),
            "expected a metastore-overlap refusal, got: {error}"
        );
    }

    /// A Cayenne catalog on `base`, and a two-column `id`/`v` schema.
    async fn small_host_catalog(
        base: &std::path::Path,
        runtime_env: &std::sync::Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) -> CayenneCatalogProvider {
        CayenneCatalogProvider::try_new(
            config(&base.to_string_lossy()),
            std::sync::Arc::clone(runtime_env),
            data_components::catalog_filter::TableSelector::select_all(),
        )
        .await
        .expect("open the catalog")
    }

    fn id_value_schema() -> std::sync::Arc<arrow::datatypes::Schema> {
        use arrow::datatypes::{DataType, Field, Schema};
        std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, true),
        ]))
    }

    /// Whether an opened table records position deletes, and whether it is `auto`.
    fn deletion_mode_of(
        table: &std::sync::Arc<dyn datafusion::catalog::TableProvider>,
    ) -> (bool, bool) {
        let table = table
            .downcast_ref::<crate::CayenneTableProvider>()
            .expect("a Cayenne table");
        (
            table.pk_deletion_mode.uses_positions(),
            table.pk_deletion_mode.auto().is_some(),
        )
    }

    /// On a runtime with fewer than 8 CPU cores, a primary-key table that a Cayenne
    /// catalog loads opens as `auto` on key deletes, as the accelerator opens a
    /// dataset, so it keeps `auto`'s reclaim of rows the bake cannot reach. Its stored
    /// configuration is unchanged, so it chooses again wherever it next opens. Runs
    /// under an installed budget of two or three cores.
    #[tokio::test]
    async fn a_catalog_table_loads_on_key_deletes_on_a_small_host() {
        use std::sync::Arc;

        use datafusion::execution::runtime_env::RuntimeEnv;
        use datafusion_table_providers::util::column_reference::ColumnReference;
        use datafusion_table_providers::util::on_conflict::OnConflict;

        use super::CayenneSchemaProvider;
        use crate::metadata::{CreateTableOptions, DeletionMode};

        let cpu_budget::testing::Isolation::Child { cores } = cpu_budget::testing::isolated_budget(
            "catalog_provider::tests::a_catalog_table_loads_on_key_deletes_on_a_small_host",
        )
        .expect("an isolated run with an installed CPU budget") else {
            return;
        };
        assert!(
            !cpu_budget::cpu_budget().cayenne_keeps_small_tables_compacted(),
            "premise: a {cores}-core budget is a small host"
        );
        let base = tempfile::tempdir().expect("temp dir");
        let runtime_env = Arc::new(RuntimeEnv::default());
        let provider = small_host_catalog(base.path(), &runtime_env).await;
        provider
            .metadata_catalog()
            .create_table(CreateTableOptions {
                table_name: "public/t".to_string(),
                schema: id_value_schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: provider.data_base_path().to_string(),
                partition_column: None,
                vortex_config: provider.vortex_config().clone(),
            })
            .await
            .expect("create a primary-key table");

        let loaded = CayenneSchemaProvider::load_table(
            provider.metadata_catalog(),
            "public/t",
            &runtime_env,
        )
        .await
        .expect("load the table")
        .expect("the table exists");
        assert_eq!(
            deletion_mode_of(&loaded),
            (false, true),
            "the catalog loads it as `auto` on key deletes: (records position deletes, is auto)"
        );
        let stored = provider
            .metadata_catalog()
            .get_table("public/t")
            .await
            .expect("the stored table");
        assert_eq!(
            stored.vortex_config.deletion_mode,
            DeletionMode::Auto,
            "the resolution is not stored"
        );
    }

    /// On a runtime with fewer than 8 CPU cores, a primary-key table that `CREATE
    /// TABLE` makes in a Cayenne catalog opens as `auto` on key deletes. Runs under
    /// an installed budget of two or three cores.
    #[cfg(feature = "partition-table-provider")]
    #[tokio::test]
    async fn a_table_created_in_a_catalog_opens_on_key_deletes_on_a_small_host() {
        use std::sync::Arc;

        use datafusion::catalog::CatalogProvider;
        use datafusion::execution::runtime_env::RuntimeEnv;

        use crate::ddl::operations::{CreateTableParams, create_table};

        let cpu_budget::testing::Isolation::Child { cores } = cpu_budget::testing::isolated_budget(
            "catalog_provider::tests::a_table_created_in_a_catalog_opens_on_key_deletes_on_a_small_host",
        )
        .expect("an isolated run with an installed CPU budget") else {
            return;
        };
        assert!(
            !cpu_budget::cpu_budget().cayenne_keeps_small_tables_compacted(),
            "premise: a {cores}-core budget is a small host"
        );
        let base = tempfile::tempdir().expect("temp dir");
        let runtime_env = Arc::new(RuntimeEnv::default());
        let provider = small_host_catalog(base.path(), &runtime_env).await;
        create_table(
            CreateTableParams {
                table_name: "t".to_string(),
                schema_name: "public".to_string(),
                catalog_name: "cayenne".to_string(),
                arrow_schema: id_value_schema(),
                primary_key: vec!["id".to_string()],
                partition_expr_sql: None,
                cluster_by: vec![],
                if_not_exists: false,
                like_source_table: None,
                ctx: None,
            },
            &provider,
            Arc::clone(&runtime_env),
        )
        .await
        .expect("create a primary-key table");

        let created = provider
            .schema("public")
            .expect("the schema CREATE TABLE made")
            .table("t")
            .await
            .expect("look up the created table")
            .expect("the created table");
        assert_eq!(
            deletion_mode_of(&created),
            (false, true),
            "CREATE TABLE opens it as `auto` on key deletes: (records position deletes, is auto)"
        );
    }

    /// Opens `public/orders` through the check every load of a catalog table goes
    /// through, with data-file digests on. A catalog has no parameter for them.
    async fn open_with_digests(
        provider: &CayenneCatalogProvider,
    ) -> Result<crate::CayenneTableProvider, crate::provider::Error> {
        let mut metadata = provider
            .catalog
            .get_table("public/orders")
            .await
            .expect("the stored table");
        metadata.vortex_config.data_file_digests = true;
        super::open_catalog_table(
            &provider.catalog,
            &provider.runtime_env,
            "public/orders",
            &metadata,
        )
        .await
    }

    /// A table a Cayenne catalog reloads goes through the same open-time check of
    /// its data files as an accelerated dataset: a data file whose bytes changed
    /// but whose size did not is damage, so the table is not served with silently
    /// wrong rows.
    #[tokio::test]
    async fn a_catalog_table_with_a_same_size_damaged_data_file_is_not_loaded() {
        use std::sync::Arc;

        use arrow::array::{Int64Array, RecordBatch, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use data_components::RefreshableCatalogProvider;
        use datafusion::catalog::{CatalogProvider, TableProvider};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::runtime_env::RuntimeEnv;
        use datafusion::logical_expr::dml::InsertOp;
        use datafusion::prelude::SessionContext;

        use crate::metadata::{CreateTableOptions, VortexConfig};

        let base = tempfile::tempdir().expect("temp dir");
        let open_catalog = async || {
            CayenneCatalogProvider::try_new(
                config(&base.path().to_string_lossy()),
                Arc::new(RuntimeEnv::default()),
                data_components::catalog_filter::TableSelector::select_all(),
            )
            .await
            .expect("open the catalog")
        };

        let provider = open_catalog().await;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        provider
            .metadata_catalog()
            .create_table(CreateTableOptions {
                table_name: "public/orders".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: provider.data_base_path().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    compaction_background_interval_ms: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table");

        let table = open_with_digests(&provider)
            .await
            .expect("the table loads before any damage");
        let ids: Vec<i64> = (0..20_000).collect();
        let values: Vec<String> = ids.iter().map(|id| format!("value-{id:012}")).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(values)),
            ],
        )
        .expect("rows");
        let ctx = SessionContext::new();
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)
            .expect("input");
        let insert = table
            .insert_into(&ctx.state(), input, InsertOp::Append)
            .await
            .expect("plan the insert");
        datafusion::physical_plan::collect(insert, ctx.task_ctx())
            .await
            .expect("insert");

        let metadata = provider
            .metadata_catalog()
            .get_table("public/orders")
            .await
            .expect("the stored table");
        // The post-write maintenance records the files in the manifest.
        table
            .flush_pending_maintenance()
            .await
            .expect("record the files");
        let files = provider
            .metadata_catalog()
            .get_snapshot_files(&metadata.table_id, &metadata.current_snapshot_id)
            .await
            .expect("the recorded files");
        assert!(!files.is_empty(), "the insert records its data files");
        assert!(
            files.iter().all(|file| file.digest.is_some()),
            "every recorded file has a digest: {files:?}"
        );
        let path = std::path::PathBuf::from(&metadata.path)
            .join(&metadata.table_id)
            .join(&metadata.current_snapshot_id)
            .join(&files[0].file_path);
        drop(table);
        drop(provider);

        // A restart with the files intact loads the table.
        let provider = open_catalog().await;
        open_with_digests(&provider)
            .await
            .expect("an undamaged table opens");
        provider.refresh().await.expect("refresh");
        assert!(
            provider
                .schema("public")
                .expect("the namespace")
                .table_exist("orders"),
            "an undamaged table is loaded"
        );
        drop(provider);

        // Flip 4 KiB in the middle of the file, keeping its size.
        let mut bytes = std::fs::read(&path).expect("read the file");
        let size = bytes.len();
        let start = size / 3;
        for byte in &mut bytes[start..(start + 4096).min(size)] {
            *byte ^= 0xFF;
        }
        std::fs::write(&path, &bytes).expect("damage the file");
        assert_eq!(
            std::fs::metadata(&path).expect("stat the file").len(),
            u64::try_from(size).expect("small size")
        );

        // The restart finds the damage and does not serve the table.
        let provider = open_catalog().await;
        let error = open_with_digests(&provider)
            .await
            .map(|_| ())
            .expect_err("the damaged table does not open");
        assert!(
            error
                .to_string()
                .contains("do not match the content digest"),
            "{error}"
        );
        provider.refresh().await.expect("refresh");
        let namespace = provider.schema("public").expect("the namespace");
        assert!(
            !namespace.table_exist("orders"),
            "a table with a same-size damaged data file is not loaded"
        );

        // `CREATE TABLE IF NOT EXISTS` re-registers an existing table it finds
        // missing from the schema; it refuses the damaged one too.
        #[cfg(feature = "partition-table-provider")]
        {
            use crate::ddl::operations::{CreateTableParams, create_table};
            let error = create_table(
                CreateTableParams {
                    table_name: "orders".to_string(),
                    schema_name: "public".to_string(),
                    catalog_name: "cayenne".to_string(),
                    arrow_schema: Arc::clone(&schema),
                    primary_key: vec![],
                    partition_expr_sql: None,
                    cluster_by: vec![],
                    if_not_exists: true,
                    like_source_table: None,
                    ctx: None,
                },
                &provider,
                Arc::new(RuntimeEnv::default()),
            )
            .await
            .expect_err("re-registering a damaged table is refused");
            assert!(error.to_string().contains("is not loaded"), "{error}");
            assert!(!namespace.table_exist("orders"));
            assert!(
                namespace
                    .table("orders")
                    .await
                    .expect("look up the table")
                    .is_none(),
                "a query naming the table does not load it either"
            );
        }
    }
}
