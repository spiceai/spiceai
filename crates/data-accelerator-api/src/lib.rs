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

//! Data-accelerator **contract**.
//!
//! Holds the [`DataAccelerator`] trait, the accelerator registry
//! ([`AcceleratorEngineRegistry`], the `register_data_accelerator!` self-registration
//! slice), the accelerated-table creation flow
//! ([`AcceleratorEngineRegistry::create_accelerator_table`] and
//! [`AcceleratorExternalTableBuilder`]), and the shared table-provider seams
//! ([`swappable`], [`upsert_dedup`]).
//!
//! It names nothing from the `runtime` orchestrator — the trait is abstracted behind
//! [`runtime_acceleration::AccelerationSource`], and secrets/parameters/partitioning are
//! passed in via below-runtime crates — so an accelerator engine (and the `AcceleratedTable`
//! machinery) can implement or consume the contract without depending on `runtime`.

use ::arrow::datatypes::SchemaRef;
use arrow_tools::type_rewrite::TypeRewriteRules;
use async_trait::async_trait;
use datafusion::common::{Constraint, DFSchema};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::SessionContext;
use datafusion::{
    common::{Constraints, TableReference, ToDFSchema},
    datasource::TableProvider,
    logical_expr::CreateExternalTable,
};
use datafusion_table_providers::util::{
    column_reference::ColumnReference, constraints::UpsertOptions, on_conflict::OnConflict,
};
use linkme::distributed_slice;
use runtime_acceleration::Engine;
use runtime_acceleration::acceleration::{self, Acceleration, IndexType, Mode};
use runtime_acceleration::sidecar::{AcceleratorSidecar, OpenOption};
use runtime_acceleration::snapshot::AccelerationLayout;
use runtime_checkpoint_api::CheckpointError;
use runtime_parameters::ParameterSpec;
use runtime_parameters::{Diagnostics, Parameters};
use runtime_secrets::{
    ExposeSecret, Secrets, get_params_with_secrets, secret_sources_from_templates,
};
use runtime_table_partition::expression::{PartitionedBy, partition_by_expressions};
use snafu::prelude::*;
use std::path::PathBuf;
use std::{any::Any, collections::HashMap, sync::Arc};
use tokio::sync::RwLock;

pub mod catalog;
pub mod hooks;
pub use hooks::{
    engine_metadata_schema, engine_store, engine_table_statistics, find_engine_store,
    has_engine_transaction, is_engine_catalog, is_engine_partition_creator, is_engine_table,
};
pub mod planning;
pub mod store;
pub use catalog::MetadataSchema;
pub use planning::{
    AccelerationRead, AccelerationReadLookup, CayenneOptimizerRules, EnginePhysicalCodec,
    LocalMergePlanInput, OptimizerConfigSettings, TableProviderPredicate,
};
pub use store::{
    AcceleratedStore, EngineTransaction, HeldRows, IngestLogHome, MergeCommitOutcome,
    PublishOutcome, StageBatchAs, StagedAppend, StagedBatch, StagedBatchForm, StagedCheckpoint,
    StagedRowsBound, TransactionCommitError,
};

pub mod keep_first;
pub mod pk_write_guard;
pub mod snapshots;
pub mod storage;
pub mod swappable;
pub mod types;
pub mod upsert_dedup;

/// Base directory Spice stores accelerator data under (`<cwd>/.spice/data`).
///
/// Defined in `util` so the Spicepod validation in `app` and every engine below
/// `runtime` resolve the same directory; `runtime` re-exports it from here.
pub use util::spice_paths::spice_data_base_path;

/// Creates [`spice_data_base_path`] if it does not already exist, so a file-mode
/// engine can open its database under it.
///
/// # Errors
///
/// Returns the underlying [`std::io::Error`] when the directory cannot be created.
pub fn make_spice_data_directory() -> std::io::Result<()> {
    std::fs::create_dir_all(spice_data_base_path())
}

pub use runtime_acceleration::BootstrapStatus;
pub use types::{AccelerationSource, AcceleratorEngineRegistry};

/// The Cayenne engine's runtime-level settings.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CayenneRuntimeConfig {
    /// `runtime.params.cayenne_footer_cache_mb`: how much the engine may spend on its
    /// Vortex footer-metadata cache. `None` when the operator set none, which is distinct
    /// from `Some(0)` — no footer cache at all.
    pub footer_cache_mb: Option<usize>,
    /// Compression for disk spills in Cayenne maintenance sessions.
    pub spill_compression: datafusion::config::SpillCompression,
    /// The cluster membership of the `spiced` process, from `--role`: `None` for a
    /// server or sidecar.
    pub cluster_role: Option<runtime_component::ClusterRole>,
}

/// Runtime-level (not per-dataset) settings for one engine, at construction.
///
/// An engine is built by its registration constructor, which the registration slice calls
/// with no knowledge of the engine's type. Passing the resolved settings *here* is what
/// keeps them per-`Runtime`: an engine built for one `Runtime` cannot see another's, and
/// there is no process-global channel to publish them through — nor a window between
/// publishing and constructing for a concurrent build to interleave in.
///
/// One variant per [`Engine`], carrying that engine's own settings type rather than a
/// shared struct of engine-prefixed fields. The set is closed because [`Engine`] is
/// already closed; a variant that carries nothing is an engine that takes no runtime-level
/// configuration, which is all of them but Cayenne today.
///
/// The payload is a struct rather than inline fields so that a `&CayenneRuntimeConfig` can
/// be passed on: the one fallible step is getting *out* of this enum, and everything after
/// it — including each engine's own constructor — is total.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcceleratorRuntimeConfig {
    Cayenne(CayenneRuntimeConfig),
}

impl AcceleratorRuntimeConfig {
    /// The engine these settings configure.
    #[must_use]
    pub fn engine(&self) -> Engine {
        match self {
            Self::Cayenne(_) => Engine::Cayenne,
        }
    }

    /// The unconfigured settings for `engine` — what an engine gets when the operator set
    /// nothing, and what a caller building an engine only to ask it a question passes.
    ///
    /// The variant always matches `engine`, which is what makes
    /// [`AcceleratorRegistration::build_with_defaults`] unable to fail in practice.
    #[must_use]
    pub fn default_for(engine: Engine) -> Self {
        match engine {
            Engine::Cayenne => Self::Cayenne(CayenneRuntimeConfig::default()),
        }
    }
}

#[derive(Clone, Copy)]
pub struct AcceleratorRegistration {
    pub engine: Engine,
    /// Builds the engine from settings that must be [`Engine`]-matched to `engine`.
    ///
    /// Fallible because the registration slice stores one function type for every engine,
    /// so a mismatched variant cannot be rejected at compile time. Call it through
    /// [`AcceleratorEngineRegistry::register_all`] or
    /// [`AcceleratorRegistration::build_with_defaults`], both of which choose the config by
    /// engine and so cannot mismatch.
    pub constructor: fn(&AcceleratorRuntimeConfig) -> Result<Arc<dyn DataAccelerator>>,
}

impl AcceleratorRegistration {
    pub const fn new(
        engine: Engine,
        constructor: fn(&AcceleratorRuntimeConfig) -> Result<Arc<dyn DataAccelerator>>,
    ) -> Self {
        Self {
            engine,
            constructor,
        }
    }

    /// Builds this engine with no runtime-level settings, for a caller that only wants to
    /// ask it a question — what it makes of an acceleration, what parameters it accepts.
    ///
    /// Returns `None` only if the constructor rejects
    /// [`AcceleratorRuntimeConfig::default_for`] of its own engine, which it cannot; the
    /// case is logged rather than propagated so that asking an engine a question needs no
    /// error handling.
    #[must_use]
    pub fn build_with_defaults(&self) -> Option<Arc<dyn DataAccelerator>> {
        match (self.constructor)(&AcceleratorRuntimeConfig::default_for(self.engine)) {
            Ok(accelerator) => Some(accelerator),
            Err(error) => {
                tracing::error!(
                    "Failed to prepare the '{}' accelerator engine, so Spice cannot determine how it handles an acceleration and datasets using `engine: {}` may not load. Cause: {error}. This is an internal error, not a configuration mistake — please report it at https://github.com/spiceai/spiceai/issues",
                    self.engine,
                    self.engine
                );
                None
            }
        }
    }
}

/// Distributed slice that automatically collects all data accelerator registrations at link time
/// via the `linkme` crate. Entries are added using the [`register_data_accelerator!`] macro.
#[distributed_slice]
pub static DATA_ACCELERATOR_REGISTRATIONS: [AcceleratorRegistration] = [..];

/// The accelerator engines this build actually linked, as the names a user writes in
/// `acceleration.engine`, sorted and de-duplicated.
///
/// Reads the registration slice rather than a hand-maintained list, so a build that
/// omits an engine crate cannot advertise it.
#[must_use]
pub fn registered_engine_names() -> Vec<String> {
    let mut names: Vec<String> = DATA_ACCELERATOR_REGISTRATIONS
        .iter()
        .map(|registration| registration.engine.to_string())
        .collect();
    names.sort();
    names.dedup();
    names
}

/// [`registered_engine_names`] as a user-facing list — `"cayenne"`.
///
/// Separate from the message that embeds it so the wording can be asserted directly;
/// the link order of the registration slice is not stable, hence the sort above.
#[must_use]
pub fn registered_engine_list() -> String {
    format_engine_list(&registered_engine_names())
}

fn format_engine_list(names: &[String]) -> String {
    match names {
        [] => "none — this build links no accelerator engine".to_string(),
        [only] => only.clone(),
        [first, second] => format!("{first} and {second}"),
        [rest @ .., last] => format!("{}, and {last}", rest.join(", ")),
    }
}

/// Registers a data accelerator for a given engine.
///
/// This macro creates a constructor function for the specified accelerator type and
/// registers it in the global distributed slice of data accelerators. This allows
/// the runtime to discover and instantiate accelerators for supported engines.
///
/// # Example (simple form)
///
/// ```ignore
/// register_data_accelerator!(Engine::Foo, FooAccelerator);
/// ```
///
/// # Example (configured form)
///
/// For an engine that takes a runtime-level setting at construction. It must implement
/// `from_runtime_config(&AcceleratorRuntimeConfig) -> Self`; the simple forms above call
/// `new()` and ignore the configuration.
///
/// ```ignore
/// register_data_accelerator!(configured: Engine::Foo, Foo, FooAccelerator);
/// ```
///
/// The middle argument is the [`AcceleratorRuntimeConfig`] variant carrying this engine's
/// settings; the accelerator must implement
/// `from_runtime_config(&FooRuntimeConfig) -> Self`.
///
/// # Example (explicit form)
///
/// ```ignore
/// register_data_accelerator!(
///     my_accel_fn,
///     MY_ACCEL_STATIC,
///     Engine::Bar,
///     BarAccelerator
/// );
/// ```
///
/// Using this macro automatically adds the accelerator to the distributed slice,
/// making it available for discovery by the runtime.
#[macro_export]
macro_rules! register_data_accelerator {
    ($fn_name:ident, $static_name:ident, $engine:expr, $accelerator:path) => {
        fn $fn_name(
            _config: &$crate::AcceleratorRuntimeConfig,
        ) -> $crate::Result<::std::sync::Arc<dyn $crate::DataAccelerator>> {
            Ok(::std::sync::Arc::new(<$accelerator>::new()))
        }

        #[linkme::distributed_slice($crate::DATA_ACCELERATOR_REGISTRATIONS)]
        pub static $static_name: $crate::AcceleratorRegistration =
            $crate::AcceleratorRegistration::new($engine, $fn_name);
    };

    (configured: $fn_name:ident, $static_name:ident, $engine:expr, $variant:ident, $accelerator:path) => {
        fn $fn_name(
            config: &$crate::AcceleratorRuntimeConfig,
        ) -> $crate::Result<::std::sync::Arc<dyn $crate::DataAccelerator>> {
            // Matched without a catch-all arm: a second `AcceleratorRuntimeConfig` variant
            // makes this fail to compile until the mismatch is handled.
            match config {
                $crate::AcceleratorRuntimeConfig::$variant(engine_config) => Ok(
                    ::std::sync::Arc::new(<$accelerator>::from_runtime_config(engine_config)),
                ),
            }
        }

        #[linkme::distributed_slice($crate::DATA_ACCELERATOR_REGISTRATIONS)]
        pub static $static_name: $crate::AcceleratorRegistration =
            $crate::AcceleratorRegistration::new($engine, $fn_name);
    };

    ($engine:expr, $accelerator:ident) => {
        ::paste::paste! {
            $crate::register_data_accelerator!(
                [<__register_data_accelerator_fn_ $accelerator:snake>],
                [<__REGISTER_DATA_ACCELERATOR_ $accelerator:upper>],
                $engine,
                $accelerator
            );
        }
    };

    (configured: $engine:expr, $variant:ident, $accelerator:ident) => {
        ::paste::paste! {
            $crate::register_data_accelerator!(
                configured:
                [<__register_data_accelerator_fn_ $accelerator:snake>],
                [<__REGISTER_DATA_ACCELERATOR_ $accelerator:upper>],
                $engine,
                $variant,
                $accelerator
            );
        }
    };
}

#[derive(Debug, Snafu)]
// Selectors are `pub`: runtime-side engine impls construct e.g. `InvalidConfigurationSnafu` across the crate boundary.
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("Invalid configuration: {msg}"))]
    InvalidConfiguration { msg: String },

    #[snafu(display(
        "Unknown acceleration engine '{engine}'. Valid engines are: cayenne/vortex. Docs: https://spiceai.org/docs/components/data-accelerators"
    ))]
    UnknownEngine { engine: Arc<str> },

    #[snafu(display("Acceleration creation failed: {source}"))]
    AccelerationCreationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The engine rejected the acceleration settings while creating the table.
    #[snafu(display("Acceleration creation failed: {source}"))]
    EngineRejectedConfiguration {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The engine's stored table was built with settings it cannot adopt in place, and
    /// the dataset's settings let it be rebuilt from the source
    /// ([`DataAccelerator::requires_rebuild`]): the caller drops the table and creates
    /// it again. Displays as the engine's cause clause.
    #[snafu(display("{source}"))]
    RebuildRequired {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

#[derive(Debug, Snafu)]
pub enum FilePathError {
    #[snafu(display("Could not resolve file path. Acceleration is not enabled."))]
    AccelerationNotEnabled,

    #[snafu(display("{engine:?} accelerator engine not available."))]
    AcceleratorEngineUnavailable { engine: Engine },

    #[snafu(display("File mode is not supported for this accelerator engine."))]
    FileModeUnsupported {},

    #[snafu(display("Failed to get file path for {engine} acceleration: {source}"))]
    External {
        engine: Engine,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether creating the table again with the same settings could succeed.
    #[must_use]
    pub fn is_retriable(&self) -> bool {
        !matches!(
            self,
            Self::InvalidConfiguration { .. } | Self::EngineRejectedConfiguration { .. }
        )
    }
}

impl AcceleratorEngineRegistry {
    /// Builds the accelerator [`TableProvider`] for a dataset from its acceleration settings.
    ///
    /// # Errors
    ///
    /// Returns an error if the configured engine is unknown or unregistered, or if the
    /// engine fails to create its external table.
    #[expect(clippy::too_many_arguments)]
    pub async fn create_accelerator_table(
        &self,
        table_name: TableReference,
        schema: SchemaRef,
        constraints: Option<&Constraints>,
        acceleration_settings: &acceleration::Acceleration,
        secrets: Arc<RwLock<Secrets>>,
        source: Option<&dyn AccelerationSource>,
        ctx: Arc<SessionContext>,
    ) -> Result<Arc<dyn TableProvider>> {
        let engine = acceleration_settings.engine;

        let accelerator = self
            .get_accelerator_engine(acceleration_settings.engine)
            .await
            .ok_or_else(|| Error::InvalidConfiguration {
                msg: format!("Unknown engine: {engine}"),
            })?;

        if let Err(e) = acceleration_settings.validate_indexes(&schema) {
            InvalidConfigurationSnafu {
                msg: format!("{e}"),
            }
            .fail()?;
        }

        if let Err(e) = acceleration_settings.validate_primary_key(&schema) {
            InvalidConfigurationSnafu {
                msg: format!("{e}"),
            }
            .fail()?;
        }

        let params = acceleration_parameters(
            accelerator.as_ref(),
            acceleration_settings,
            secrets,
            Diagnostics::Report,
        )
        .await
        .context(AccelerationCreationFailedSnafu)?;

        // Not all acceleration engines support creating tables with schemas so we include the schema as part of the table name.
        // For example, Table {schema: "schema", table: "table_name"} is converted to Table {table: "schema.table_name"}.
        let accelerated_table_name = TableReference::bare(table_name.to_string());

        let mut external_table_builder =
            AcceleratorExternalTableBuilder::new(accelerated_table_name, Arc::clone(&schema))
                .mode(acceleration_settings.mode)
                .options(params)
                .indexes(acceleration_settings.indexes.clone());
        let suppress_auto_on_conflict = cayenne_pk_conflict_detection_none(acceleration_settings);
        // Cayenne keeps the last version of each key whatever `on_conflict` says: a
        // primary key alone makes its table upsert on that key. The setting still
        // decides where a read-write dataset's writes go (see the accelerated
        // table), so it stays on the acceleration and is only ignored here.
        let honors_on_conflict =
            acceleration_settings.engine != runtime_acceleration::Engine::Cayenne;

        // If there are constraints from the federated table, then add them to the accelerated table
        // For Arrow/MemTable accelerator, on_conflict will be automatically derived from primary key constraints
        if let Some(constraints) = constraints
            && !constraints.is_empty()
        {
            external_table_builder = external_table_builder.constraints(constraints.clone());
            if !suppress_auto_on_conflict {
                let primary_keys: Vec<String> =
                    get_primary_keys_from_constraints(constraints, &schema);
                external_table_builder = external_table_builder
                    .on_conflict(OnConflict::Upsert(ColumnReference::new(primary_keys)));
            }
        }

        if honors_on_conflict
            && let Some(on_conflict) =
                acceleration_settings
                    .on_conflict()
                    .map_err(|e| Error::InvalidConfiguration {
                        msg: format!("on_conflict invalid: {e}"),
                    })?
        {
            external_table_builder = external_table_builder.on_conflict(on_conflict);
        }

        // Pass UpsertOptions for constraint validation behavior
        if honors_on_conflict {
            external_table_builder =
                external_table_builder.upsert_options(acceleration_settings.upsert_options());
        }

        match acceleration_settings.table_constraints(Arc::clone(&schema)) {
            Ok(Some(constraints)) => {
                if !constraints.is_empty() {
                    external_table_builder =
                        external_table_builder.constraints(constraints.clone());
                    // Update on_conflict to match the new constraints' primary key
                    // if user hasn't explicitly configured on_conflict (or the engine
                    // ignores it)
                    if (acceleration_settings.on_conflict.is_empty() || !honors_on_conflict)
                        && !suppress_auto_on_conflict
                    {
                        let primary_keys: Vec<String> =
                            get_primary_keys_from_constraints(&constraints, &schema);
                        if !primary_keys.is_empty() {
                            external_table_builder = external_table_builder.on_conflict(
                                OnConflict::Upsert(ColumnReference::new(primary_keys)),
                            );
                        }
                    }
                }
            }
            Ok(None) => {}
            Err(e) => {
                InvalidConfigurationSnafu {
                    msg: format!("{e}"),
                }
                .fail()?;
            }
        }

        let external_table = external_table_builder.build()?;

        let df_schema = DFSchema::try_from(schema)
            .map_err(|e| Error::AccelerationCreationFailed { source: e.into() })?;

        let partition_by = if acceleration_settings.partition_by.is_empty() {
            vec![]
        } else {
            partition_by_expressions(&acceleration_settings.partition_by, &ctx, &df_schema)
                .map_err(|e| Error::AccelerationCreationFailed { source: e.into() })?
        };

        let table_provider = accelerator
            .create_external_table(
                external_table,
                source,
                partition_by,
                Some(ctx.runtime_env()),
            )
            .await
            .map_err(|source| {
                if accelerator.requires_rebuild(source.as_ref()) {
                    Error::RebuildRequired { source }
                } else if accelerator.rejects_configuration(source.as_ref()) {
                    Error::EngineRejectedConfiguration { source }
                } else {
                    Error::AccelerationCreationFailed { source }
                }
            })?;

        Ok(table_provider)
    }
}

/// Availability of a dataset's stored schema and key on a replicated state location.
#[derive(Debug)]
pub enum StoredReplicaTable {
    /// The dataset's acceleration is not on a replicated copy.
    NotReplicated,
    /// The catalog or table has not arrived. Carries the writer and copy addresses.
    NotArrived {
        recorded_address: Arc<str>,
        configured_address: String,
    },
    /// The table has arrived, but its writer had not completed the initial load
    /// (`INITIAL_LOAD_TABLE`) in the version that has.
    AwaitingInitialLoad {
        recorded_address: Arc<str>,
        configured_address: String,
    },
    /// The table's Arrow schema and primary key column names, with the writer's address.
    Present {
        schema: SchemaRef,
        primary_key: Vec<String>,
        recorded_address: Arc<str>,
    },
}

#[derive(Debug, Snafu)]
pub enum StoredReplicaTableError {
    #[snafu(display("This accelerator does not support reading a replicated table definition"))]
    Unsupported,
    /// The state location is still being checked. Retry bootstrap once its role is known.
    #[snafu(display("{source}"))]
    StateLocationCheck {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[snafu(display("Failed to read the replicated table definition: {source}"))]
    Storage {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// [`DataAccelerator::init`] could not drop a shared acceleration for
/// `mode: file_create`, because another instance writes it. Nothing was changed:
/// initializing the dataset again drops it once this instance writes it
/// ([`WriterRole::writes`]).
#[derive(Debug, Snafu)]
#[snafu(display(
    "Dataset '{dataset}' ({engine}) is written by another Spice instance, so `mode: file_create` cannot replace its copy yet. This instance loads the dataset once the other instance stops writing it."
))]
pub struct RecreateAwaitsWriter {
    pub dataset: String,
    pub engine: &'static str,
}

/// Which instance writes an acceleration shared with other instances, and
/// when it must be reopened; see [`DataAccelerator::writer_role`].
#[derive(Clone, Debug)]
pub struct WriterRole {
    /// Where the writer keeps its state when this instance serves a replicated copy.
    pub read_replica_of: Option<Arc<str>>,
    /// `true` while this instance writes the acceleration.
    pub writes: tokio::sync::watch::Receiver<bool>,
    /// The instance that writes it, by its instance ID (`SPICE_INSTANCE_ID`):
    /// this instance's own while it writes. `None` while it is not known.
    pub writer: tokio::sync::watch::Receiver<Option<Arc<str>>>,
    /// Rises each time the acceleration must be reopened from what its
    /// location committed while the role stays the same: a write whose outcome
    /// could not be learned may have left the open table's in-memory view
    /// different from the committed state.
    pub reopens: tokio::sync::watch::Receiver<u64>,
}

/// Process-global engine limits computed by the runtime, including their startup diagnostics.
pub struct EngineBudgets {
    pub encode_budget: usize,
    pub query_admission: Option<(Arc<tokio::sync::Semaphore>, usize)>,
    pub memory_budget: u64,
    pub pk_keyset_budget_bytes: u64,
    pub mem_tier_budget_bytes: Option<u64>,
    pub query_memory_pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    pub query_memory_pool_bytes: u64,
    pub compaction_memory_bytes: Option<u64>,
    pub cayenne_configured: bool,
}

/// Result of waiting for the engine's maintenance passes to drain.
pub struct DrainOutcome {
    pub drained: bool,
    pub remaining: usize,
}

/// The runtime settings an engine reads while the runtime is built.
#[derive(Clone, Copy)]
pub struct EngineConfig<'a> {
    pub runtime_params: &'a HashMap<String, String>,
    pub state: Option<&'a spicepod::component::runtime::RuntimeState>,
    pub cluster_role: Option<&'a runtime_component::ClusterRole>,
    /// Bytes the engine's process-wide scan caches may hold together. The
    /// runtime counts them in the memory it reserves for the engine.
    pub scan_cache_budget_bytes: u64,
}

/// A `DataAccelerator` knows how to read, write and create new tables.
#[async_trait]
pub trait DataAccelerator: Send + Sync {
    /// Read the schema and primary key recorded with a dataset on a copy, without
    /// consulting the source or attempting to create the table. `declared_from`
    /// is the literal `from` in the Spicepod.
    async fn stored_replica_table(
        &self,
        source: &dyn AccelerationSource,
        declared_from: &str,
    ) -> Result<StoredReplicaTable, StoredReplicaTableError>;

    /// Whether this exact provider is native storage whose read-only physical
    /// scan preparation can be repeated before execution. The caller must also
    /// establish that the whole plan consists of one such scan and pure operations.
    fn supports_scan_replanning(&self, provider: &dyn TableProvider) -> bool;

    // Lifecycle. The engine's maintenance, budgets and metastore settings are
    // process-global: each call below applies to every engine table in the
    // process, whichever runtime makes it.

    /// Applies the engine's runtime settings (for Cayenne, the metastore
    /// tunables and the process-wide node disk cache decision). Called while
    /// the runtime is built, before a catalog can be created; a parameter left
    /// unset keeps the engine's default, and a process keeps the first
    /// runtime's disk cache decision.
    fn configure(&self, config: &EngineConfig<'_>);

    /// Installs the process-wide write and memory budgets. They apply to every
    /// engine table, including ones created later through DDL.
    fn install_budgets(&self, budgets: &EngineBudgets);

    /// The Tokio runtime (and optional `DataFusion` runtime environment) the
    /// engine's background maintenance runs on.
    fn set_compaction_runtime(&self, handle: tokio::runtime::Handle, env: Option<Arc<RuntimeEnv>>);

    /// Bytes the engine's in-memory tier currently mirrors into the query
    /// memory pool, or `None` when no pool account is installed.
    fn mem_tier_pool_account_bytes(&self) -> Option<usize>;

    /// Resizes the in-memory tier's global budget to `bytes` in place, keeping
    /// live reservations. Ignored when no budget is installed or `bytes` is 0.
    fn update_mem_tier_total(&self, bytes: u64);

    /// Stops new maintenance passes from starting. Passes already running
    /// continue; [`Self::drain`] waits for them. Process-wide until
    /// [`Self::reset_shutdown`].
    fn begin_shutdown(&self);

    /// Waits up to `timeout` for running maintenance passes to finish, after
    /// [`Self::begin_shutdown`]. On timeout, reports how many are still
    /// running instead of cancelling them.
    async fn drain(&self, timeout: std::time::Duration) -> DrainOutcome;

    /// Maintenance passes running now.
    fn in_flight_tasks(&self) -> usize;

    /// Clears a [`Self::begin_shutdown`] so maintenance may start again. Called
    /// while a runtime is built, so a runtime started in a process that shut
    /// one down earlier still maintains its tables.
    fn reset_shutdown(&self);

    /// Records one completed query's latency against each engine table it
    /// read (`tables` may include tables of other engines, which are ignored).
    /// A query touching several engine tables counts once toward throughput.
    fn record_query(&self, tables: &mut dyn Iterator<Item = &TableReference>, latency_ms: f64);

    fn ddl_handler(&self) -> Arc<dyn datafusion_ddl::CatalogDdlHandler>;
    fn dml_handler(
        &self,
        catalog: &'static str,
        schema: &'static str,
    ) -> Arc<dyn datafusion_dml::CatalogDmlHandler>;
    #[expect(clippy::too_many_arguments)]
    async fn merge_input(
        &self,
        session: &datafusion::execution::SessionState,
        default_catalog: &str,
        default_schema: &str,
        target_table: &TableReference,
        source_table: &TableReference,
        target_qualifier: &str,
        source_qualifier: &str,
        on_keys: &[(String, String)],
        assignment_sql: &[(String, String)],
    ) -> datafusion::error::Result<LocalMergePlanInput>;
    /// Adds the engine's logical rules to `rules`. `is_engine_table` tells a
    /// rule whether a scan reads one of the engine's tables, and
    /// `acceleration_read` finds the accelerated table a scan reads through,
    /// whose acceleration a rule may then plan against directly.
    fn install_logical_rules(
        &self,
        rules: &mut Vec<Arc<dyn datafusion::optimizer::OptimizerRule + Send + Sync>>,
        flags: CayenneOptimizerRules,
        cte: spicepod::component::runtime::CteMaterialization,
        is_engine_table: TableProviderPredicate,
        acceleration_read: AccelerationReadLookup,
    );
    fn install_physical_rules(
        &self,
        state: datafusion::execution::SessionStateBuilder,
        flags: CayenneOptimizerRules,
        exact_join_filter_memory_limit: usize,
    ) -> datafusion::execution::SessionStateBuilder;
    fn extension_planners(
        &self,
    ) -> Vec<Arc<dyn datafusion::physical_planner::ExtensionPlanner + Send + Sync>>;
    fn physical_codec(&self) -> Arc<dyn EnginePhysicalCodec>;

    /// Starts, off the async runtime, the CPU work an append of `batches` to
    /// one of the engine's tables does inside that table's serialized write, so
    /// the append finds it done while it waits its turn. The append matches
    /// the work by the batches' buffers: one handed other batches, or that
    /// takes another write path, does the work itself and leaves this unused.
    /// An engine with no such work does nothing.
    fn prepare_append(&self, batches: &[arrow::array::RecordBatch]);

    /// Starts a multi-statement transaction over this engine's tables.
    fn begin_transaction(&self) -> Arc<dyn EngineTransaction>;

    /// The partition label recorded for `schema_name.table_name` in one of this
    /// engine's catalogs, or `None` when `catalog` is not one of them.
    async fn table_partition_expr(
        &self,
        catalog: &dyn datafusion::catalog::CatalogProvider,
        schema_name: &str,
        table_name: &str,
    ) -> Option<Result<Option<String>, catalog::PartitionMetadataReadError>>;

    /// Adds the engine's optimizer configuration to a session config.
    fn with_optimizer_config(
        &self,
        config: datafusion::prelude::SessionConfig,
        settings: OptimizerConfigSettings,
    ) -> datafusion::prelude::SessionConfig;

    /// The DDL handler a cluster scheduler uses for this engine's catalogs.
    fn distributed_ddl_handler(
        &self,
        executor_registry: Arc<runtime_cluster::ExecutorRegistry>,
    ) -> Arc<dyn datafusion_ddl::CatalogDdlHandler>;

    /// Opens one of this engine's catalogs.
    ///
    /// # Errors
    /// Returns an error if the engine cannot open the catalog.
    async fn catalog_provider(
        &self,
        request: catalog::CatalogProviderRequest,
    ) -> Result<Arc<dyn data_components::RefreshableCatalogProvider>, store::BoxError>;

    /// The DML handler a cluster scheduler uses for this engine's catalogs.
    fn distributed_dml_handler(
        &self,
        executor_registry: Arc<runtime_cluster::ExecutorRegistry>,
        io_runtime: Option<tokio::runtime::Handle>,
        partition_exprs: Arc<dyn catalog::PartitionExprResolver>,
    ) -> Arc<dyn datafusion_dml::CatalogDmlHandler>;

    fn as_any(&self) -> &dyn Any;

    /// Binds engine-specific change capabilities to the composed write target.
    /// Wrappers must preserve every write transformation. The caller supplies
    /// a default provider-backed sink when the engine provides no binding.
    ///
    /// # Errors
    /// Returns an error if the engine cannot bind a writer to the supplied context.
    async fn change_sink(
        &self,
        _context: runtime_acceleration::change_sink::ChangeSinkContext,
        _runtime: &tokio::runtime::Handle,
        _capacity: usize,
    ) -> datafusion::error::Result<Option<runtime_acceleration::change_sink::ChangeSink>> {
        Ok(None)
    }

    /// Creates a new table in the accelerator engine, returning a `TableProvider` that supports reading and writing.
    async fn create_external_table(
        &self,
        cmd: CreateExternalTable,
        source: Option<&dyn AccelerationSource>,
        partition_by: Vec<PartitionedBy>,
        runtime_env: Option<Arc<RuntimeEnv>>,
    ) -> Result<Arc<dyn TableProvider>, Box<dyn std::error::Error + Send + Sync>>;

    /// Whether `error`, returned by [`Self::create_external_table`], rejects the
    /// acceleration settings, so creating the table again with them cannot succeed.
    fn rejects_configuration(
        &self,
        error: &(dyn std::error::Error + Send + Sync + 'static),
    ) -> bool {
        matches!(
            error.downcast_ref::<Error>(),
            Some(Error::InvalidConfiguration { .. })
        )
    }

    /// Whether `error`, returned by [`Self::create_external_table`], reports that the
    /// dataset's stored table was built with settings it cannot adopt in place — a
    /// different primary key or partitioning, for example — for a dataset whose settings
    /// let it be rebuilt from the source
    /// ([`runtime_acceleration::acceleration_source::rebuilds_on_settings_change`]).
    ///
    /// The caller answers it by dropping the table with [`Self::drop_table`], clearing
    /// the dataset checkpoint, and creating the table again, which then reloads from the
    /// source as on a first start. An engine reports this only for a dataset that
    /// predicate admits; for any other it opens the table with the settings it was
    /// built with. The default reports nothing, for engines that never rebuild.
    fn requires_rebuild(&self, _error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
        false
    }

    /// The name of the accelerator
    fn name(&self) -> &'static str;

    /// The prefix of the table name
    fn prefix(&self) -> &'static str;

    /// The parameters of the accelerator
    fn parameters(&self) -> &'static [ParameterSpec];

    /// The type rewrites this engine always applies to a schema when it creates a
    /// table, because the storage format cannot represent the incoming type.
    ///
    /// These are *not* schema drift: the accelerated table holding the rewritten type
    /// is the engine working as designed, so a writer comparing the incoming schema
    /// against the accelerated one must normalize with these rules first. Reporting
    /// such a difference as a stale acceleration points operators at
    /// `on_schema_change`, which cannot change what the engine is able to store.
    ///
    /// The default is "no rewrites", which is correct for any engine that stores the
    /// incoming types verbatim.
    fn type_rewrite_rules(&self) -> TypeRewriteRules {
        &[]
    }

    /// Returns the storage layout configuration for this accelerator.
    ///
    /// Returns the appropriate `AccelerationLayout` for this engine type:
    /// - File-based accelerators (`SQLite`) return `AccelerationLayout::file`
    /// - Directory-based accelerators (Cayenne) return `AccelerationLayout::cayenne`
    ///
    /// This is used for snapshots and size metrics.
    fn acceleration_layout(&self, source: &dyn AccelerationSource) -> AccelerationLayout {
        // Default: use file-based layout if file_path is available
        if let Ok(path) = self.file_path(source) {
            AccelerationLayout::file(PathBuf::from(path))
        } else {
            AccelerationLayout::default()
        }
    }

    /// Validate initialization without changing storage or starting background work.
    ///
    /// The runtime calls this while the installed generation can still write. Engines
    /// must also validate inside [`Self::init`] because filesystem state can change
    /// between validation and initialization. Decorators must forward this method.
    async fn validate_init(
        &self,
        _source: &dyn AccelerationSource,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    /// Initialize the accelerator for a component
    /// Returns `WasBootstrapped::yes()` if the accelerator was initialized from existing data,
    /// `WasBootstrapped::no()` otherwise.
    async fn init(
        &self,
        _source: &dyn AccelerationSource,
    ) -> Result<BootstrapStatus, Box<dyn std::error::Error + Send + Sync>> {
        Ok(BootstrapStatus::none())
    }

    /// This engine's sidecar tables for `source` — the `spice_sys_*` metadata the
    /// runtime keeps beside the accelerated data (CDC stream positions, the dataset
    /// schema checkpoint, the caching engine's fetch marker).
    ///
    /// The runtime calls this instead of naming a concrete accelerator to borrow its
    /// connection pool, which is what keeps the engine crates off `runtime`'s
    /// dependency graph.
    ///
    /// Deliberately has no default: an engine that hosts nothing must say so with
    /// [`runtime_acceleration::sidecar::unsupported_sidecar`], because a defaulted
    /// no-op would silently disable checkpointing for it.
    async fn sidecar(
        &self,
        source: &dyn AccelerationSource,
        open_option: OpenOption,
    ) -> Result<Arc<dyn AcceleratorSidecar>, CheckpointError>;

    /// Seeds this engine's adaptive-tuning knobs for a catalog, whose tables are
    /// configured before any of them exists.
    ///
    /// `adaptive_tuning` is the runtime's `runtime.adaptive_tuning` switch and
    /// `runtime_params` its `runtime.params`, from which the engine reads the `target_*`
    /// targets because it owns that vocabulary; `data_path` and `metastore_path` are the
    /// directories to probe. A catalog has no schema inference, so the seed comes from
    /// the host alone — which is precisely why it must come from the engine, and why an
    /// engine with no adaptive controller returns the default outcome and keeps its
    /// static values.
    async fn adaptive_tuning_seeds(
        &self,
        _adaptive_tuning: spicepod::component::runtime::AdaptiveTuning,
        _runtime_params: &std::collections::HashMap<String, String>,
        _data_path: &str,
        _metastore_path: &str,
    ) -> AdaptiveTuningOutcome {
        AdaptiveTuningOutcome::default()
    }

    /// How this engine's writes accumulate for `acceleration`, or `None` when the engine
    /// is not the one that acceleration uses.
    ///
    /// `unset_refresh_mode` is what an absent `refresh_mode` resolves to for the source's
    /// connector, which the caller resolves because only it knows the `from:` value (see
    /// `runtime_acceleration::acceleration::unset_refresh_mode_for_connector`), and
    /// `connector` is that connector's name (`sink`, `postgres`, …), or `None` for an
    /// acceleration with no `from:` of its own (a view's; a catalog passes its own).
    /// `config` is the runtime configuration the engine is built with, which decides
    /// where a table is placed (in `runtime.state.location` or not) and so how its
    /// writes are held.
    ///
    /// Asked of the engine rather than recomputed by the runtime so the budget cannot
    /// disagree with the tables it is budgeting for: the same classification configures
    /// the table itself.
    fn spicepod_write_profile(
        &self,
        _acceleration: &spicepod::acceleration::Acceleration,
        _unset_refresh_mode: runtime_acceleration::acceleration::RefreshMode,
        _connector: Option<&str>,
        _config: &EngineConfig<'_>,
    ) -> Option<SpicepodWriteProfile> {
        None
    }

    /// Whether the stored table's data lives in a location other instances may serve.
    /// Recreating such a table must not remove another instance's copy. This asks
    /// about the stored table, rather than the placement of a newly created table.
    /// Decorators must forward this method.
    ///
    /// # Errors
    /// Returns an error if the stored table's placement cannot be determined.
    async fn stored_data_is_shared(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>>;

    /// Drops an existing table from the acceleration engine.
    ///
    /// Used by `file_update` mode to remove a table whose schema is incompatible with
    /// the current source, so it can be recreated with the correct schema.
    ///
    /// The default implementation is a no-op; engines that support file-based acceleration
    /// should override this.
    async fn drop_table(
        &self,
        _table_name: &str,
        _source: &dyn AccelerationSource,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    /// Applies a widening schema-evolution plan to an existing table in the acceleration
    /// engine, in place (without dropping the table or its data).
    ///
    /// Implementations must be idempotent: re-applying a plan that was already partially
    /// or fully applied (e.g. after a crash between the engine DDL and the checkpoint
    /// update) must succeed without error, so restart-time re-classification self-heals.
    ///
    /// The default implementation rejects the call; engines that support in-place schema
    /// evolution must override this.
    async fn evolve_table_schema(
        &self,
        _table_name: &str,
        _source: &dyn AccelerationSource,
        _plan: &arrow_tools::schema_evolution::WideningPlan,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Err(Box::new(SchemaEvolutionUnsupported {
            engine: self.name(),
        }))
    }

    /// Check if the accelerator is initialized for a component
    fn is_initialized(&self, _source: &dyn AccelerationSource) -> bool {
        true
    }

    /// For file-based accelerators, return the valid file extensions for the file path
    fn valid_file_extensions(&self) -> Vec<&'static str> {
        vec![]
    }

    /// For file-based accelerators, return the file path
    /// For any other accelerator, return None
    ///
    /// # Errors
    ///
    /// Returns an error if the accelerator does not support file mode, or if the engine
    /// cannot resolve a file path for the source.
    fn file_path(&self, _source: &dyn AccelerationSource) -> Result<String, FilePathError> {
        Err(FilePathError::FileModeUnsupported {})
    }

    /// Check if the file path is valid
    fn is_valid_file(&self, source: &dyn AccelerationSource) -> bool {
        if let Ok(path) = self.file_path(source) {
            let path = std::path::Path::new(&path);

            !path.is_dir()
                && path
                    .extension()
                    .is_some_and(|ext| self.valid_file_extensions().iter().any(|&e| e == ext))
        } else {
            false
        }
    }

    /// Check if the file path exists
    fn has_existing_file(&self, source: &dyn AccelerationSource) -> bool {
        if let Ok(path) = self.file_path(source) {
            let path = std::path::Path::new(&path);
            path.is_file()
        } else {
            false
        }
    }

    /// Shutdown the accelerator, performing any necessary cleanup
    /// Default implementation does nothing
    async fn shutdown(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    /// Whether this accelerator supports reloading its data from a freshly
    /// downloaded snapshot file after [`DataAccelerator::init`] has already
    /// produced a [`TableProvider`].
    ///
    /// Returning `true` indicates that [`DataAccelerator::reload_from_snapshot`]
    /// is implemented; in-memory accelerators (e.g. Arrow) and accelerators
    /// without a stable on-disk snapshot format must return `false`.
    fn supports_snapshot_reload(&self) -> bool {
        false
    }

    /// Reload the accelerator from a snapshot file that has already been
    /// downloaded and written to the accelerator's primary path on disk
    /// (i.e. `acceleration_layout(source).primary_path()`).
    ///
    /// The runtime guarantees the per-dataset accelerator write mutex is held
    /// for the duration of this call. Implementations must:
    ///   1. Drop or clear any cached engine state (open connections, pool
    ///      entries, file handles, cached schema views, etc.) holding the
    ///      previous file open.
    ///   2. Invoke `provider_factory` to construct a fresh [`TableProvider`]
    ///      backed by the now-replaced file at the primary path.
    ///
    /// `provider_factory` re-runs the same `create_accelerator_table` flow
    /// used at startup, so the returned provider has the same logical schema,
    /// constraints, and indexes as `previous_provider`.
    ///
    /// The default implementation rejects the call. File-based accelerators
    /// that participate in `refresh_mode: snapshot` must override this.
    async fn reload_from_snapshot(
        &self,
        _source: &dyn AccelerationSource,
        _previous_provider: Arc<dyn TableProvider>,
        _provider_factory: ReloadProviderFactory,
    ) -> Result<Arc<dyn TableProvider>, Box<dyn std::error::Error + Send + Sync>> {
        Err(Box::new(SnapshotReloadUnsupported {
            engine: self.name(),
        }))
    }

    /// Make the next table this engine creates for `source` take the table
    /// over from `previous`, which keeps serving the dataset until the runtime
    /// registers the new table in its place: writes still running through
    /// `previous` end before the new table reads the stored state, and
    /// `previous` refuses the writes sent to it afterwards, before they change
    /// anything, for their senders to send again. Hold the returned guard
    /// until the new table is created; dropped before, the next table created
    /// takes nothing over.
    ///
    /// Without it, a write that commits through `previous` after the new
    /// table read the stored state is stored and acknowledged, but not in what
    /// the new table serves.
    ///
    /// The default takes nothing over, which suits an engine whose tables keep
    /// nothing of the stored state in memory. A wrapper around an engine must
    /// forward this to it.
    fn hand_over_to_next_table(
        &self,
        _source: &dyn AccelerationSource,
        _previous: &Arc<dyn TableProvider>,
    ) -> Box<dyn Any + Send + Sync> {
        Box::new(())
    }

    /// Perform the engine's maintenance after a snapshot was restored and
    /// `provider` serves it: after the initial provider is installed, and after
    /// each reload's replacement is swapped in — never before a swap, since the
    /// replaced provider keeps serving if the swap is refused. An engine may record
    /// `provider` here as the one a later restore into the same location must stop
    /// first (see `SnapshotEngine::prepare_directory_restore`). The default does
    /// nothing.
    async fn maintain_after_snapshot_restore(
        &self,
        _source: &dyn AccelerationSource,
        _provider: &Arc<dyn TableProvider>,
    ) {
    }

    /// Optional engine-specific [`SnapshotEngine`] used for snapshot create/extract.
    ///
    /// Engines that need to customise the on-disk archive contents (e.g.
    /// Cayenne, which ships a per-dataset metastore-slice JSON instead of
    /// the raw `cayenne.db` file) override this to return their engine.
    /// File-based accelerators (`SQLite`) return `None` and
    /// the default `SnapshotManager` engine selection applies.
    async fn snapshot_engine_for_source(
        &self,
        _source: &dyn AccelerationSource,
    ) -> Option<Arc<dyn runtime_acceleration::snapshot::engine::SnapshotEngine>> {
        None
    }

    /// Whether this instance writes `source`'s acceleration, for an engine
    /// whose accelerations several instances share through one location:
    /// `true` while it does, changing when another instance takes it over or
    /// this one does. An instance that does not write an acceleration serves
    /// its queries but runs no refresh and consumes no change stream. The
    /// dataset is reloaded when the role changes, and when the engine asks for
    /// the acceleration to be reopened ([`WriterRole::reopens`]).
    ///
    /// `None` when this instance always writes the acceleration (it is the
    /// only one that can). No default, so every engine states which it is.
    async fn writer_role(&self, source: &dyn AccelerationSource) -> Option<WriterRole>;

    /// Whether `source` started with `mode: file_create` while this instance
    /// waited to write its shared acceleration, so [`Self::init`] kept the
    /// committed state instead of dropping it. The runtime then serves the
    /// dataset as a replica, keeps the state the drop would clear, and once
    /// this instance writes the dataset loads it through [`Self::init`] again,
    /// which drops it then. No default, so every engine states which it is;
    /// a wrapper forwards it.
    fn recreate_awaits_writer(&self, source: &dyn AccelerationSource) -> bool;

    /// Whether the executors of a cluster share `source`'s acceleration through
    /// one location, each able to serve any of its partitions: one executor
    /// writes all of it ([`Self::writer_role`]) and the others serve it as
    /// replicas. A scheduler then reads each partition from a ready executor
    /// with a filter for that partition, and an executor keeps the dataset's
    /// `partition_by` instead of loading its assigned partitions into a table
    /// of its own. `false` when each executor keeps the partitions assigned to
    /// it in an acceleration only it reads.
    ///
    /// Decided from the configuration alone, so a scheduler, which opens no
    /// acceleration, decides it as its executors do. No default, so every
    /// engine states which it is; a wrapper forwards it.
    fn executors_share(&self, source: &dyn AccelerationSource) -> bool;

    /// The state `source`'s acceleration keeps in `runtime.state.location`,
    /// decided before it opens: the runtime declares it to the location's
    /// startup check, whose log line names it, before any dataset opens the
    /// location. Empty when it keeps nothing there, including when the answer
    /// cannot be decided; the dataset's load reports that error.
    ///
    /// No default, so every engine states what it keeps; a wrapper forwards it.
    async fn location_state(
        &self,
        source: &dyn AccelerationSource,
    ) -> Vec<runtime_state_location::StateFeature>;

    /// The identity of the location through which `source`'s acceleration is
    /// shared with other instances, when it is: the same for every instance on
    /// that location however it reaches it, and different for any other
    /// location. A change source's consumer (a `PostgreSQL` replication slot) is
    /// named for it, so the instances sharing the acceleration share exactly
    /// one consumer, which only the writer consumes. `None` when this instance
    /// alone writes the acceleration. Decided by where the engine places the
    /// acceleration, not by whether it is open yet. No default, so every engine
    /// states which it is.
    ///
    /// # Errors
    ///
    /// Returns an error when the location's identity cannot be read.
    async fn shared_location_id(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>>;

    /// Hand every acceleration this instance writes for other instances
    /// sharing its location back to them, each at a commit boundary, so they
    /// take over at once rather than once a lease lapses; this instance writes
    /// none of them afterwards. Called first on a graceful shutdown. A no-op
    /// for an engine whose accelerations no other instance writes. No default,
    /// so every engine states which it is.
    async fn release_writer_leases(&self);

    /// Dataset `dataset` will not open in this process: the runtime refused
    /// its configuration, or stopped retrying its load. Datasets the engine
    /// writes together with it, such as those sharing its change source
    /// consumer ([`Self::declare_change_consumer`]), stop waiting for it and
    /// are written without it. A no-op for an engine that never makes one
    /// dataset wait for another. No default, so every engine states which it
    /// is.
    fn dataset_will_not_open(&self, dataset: &TableReference);

    /// Declare that the datasets reading from one change source consumer named
    /// `consumer` (a `PostgreSQL` replication slot's, named as for a dataset
    /// that names the slot) are exactly `datasets`, all accelerated as
    /// `source` is, so the instances sharing the acceleration's location write
    /// them together: one instance writes all of them, and none until all are
    /// open. A dataset declared before and absent now is no longer waited
    /// for. Called by a catalog on every discovery, before any table it found
    /// is created.
    /// A no-op where this instance alone writes the acceleration. No default,
    /// so every engine states which it is.
    ///
    /// # Errors
    ///
    /// Returns an error when the location cannot be opened.
    async fn declare_change_consumer(
        &self,
        source: &dyn AccelerationSource,
        consumer: &str,
        datasets: &[String],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

/// Factory that re-runs the `create_accelerator_table` registry flow to
/// produce a fresh [`TableProvider`] for an already-initialized dataset.
///
/// Used by [`DataAccelerator::reload_from_snapshot`] so engines don't need
/// to re-derive table options, attach databases, write handlers, etc.
pub type ReloadProviderFactory = Arc<
    dyn Fn() -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<
                            Arc<dyn TableProvider>,
                            Box<dyn std::error::Error + Send + Sync>,
                        >,
                    > + Send,
            >,
        > + Send
        + Sync,
>;

/// Error returned by the default [`DataAccelerator::reload_from_snapshot`]
/// implementation when an engine does not support snapshot-based reloads.
#[derive(Debug, Snafu)]
#[snafu(display(
    "Acceleration engine '{engine}' does not support reloading from a snapshot. \
     `refresh_mode: snapshot` requires a snapshot-capable file-based engine \
     (Cayenne or SQLite)."
))]
pub struct SnapshotReloadUnsupported {
    pub engine: &'static str,
}

/// Error returned by the default [`DataAccelerator::evolve_table_schema`]
/// implementation when an engine does not support in-place schema evolution.
#[derive(Debug, Snafu)]
#[snafu(display(
    "Acceleration engine '{engine}' does not support in-place schema evolution. \
     The acceleration must be recreated to apply the new schema."
))]
pub struct SchemaEvolutionUnsupported {
    pub engine: &'static str,
}

pub struct AcceleratorExternalTableBuilder {
    table_name: TableReference,
    schema: SchemaRef,
    mode: Mode,
    options: Option<Parameters>,
    indexes: HashMap<ColumnReference, IndexType>,
    constraints: Option<Constraints>,
    on_conflict: Option<OnConflict>,
    upsert_options: UpsertOptions,
}

impl AcceleratorExternalTableBuilder {
    #[must_use]
    pub fn new(table_name: TableReference, schema: SchemaRef) -> Self {
        Self {
            table_name,
            schema,
            mode: Mode::Memory,
            options: None,
            indexes: HashMap::new(),
            constraints: None,
            on_conflict: None,
            upsert_options: UpsertOptions::default(),
        }
    }

    #[must_use]
    pub fn indexes(mut self, indexes: HashMap<ColumnReference, IndexType>) -> Self {
        self.indexes = indexes;
        self
    }

    #[must_use]
    pub fn on_conflict(mut self, on_conflict: OnConflict) -> Self {
        self.on_conflict = Some(on_conflict);
        self
    }

    #[must_use]
    pub fn mode(mut self, mode: Mode) -> Self {
        self.mode = mode;
        self
    }

    #[must_use]
    pub fn options(mut self, options: Parameters) -> Self {
        self.options = Some(options);
        self
    }

    #[must_use]
    pub fn constraints(mut self, constraints: Constraints) -> Self {
        self.constraints = Some(constraints);
        self
    }

    #[must_use]
    pub fn upsert_options(mut self, upsert_options: UpsertOptions) -> Self {
        self.upsert_options = upsert_options;
        self
    }

    /// Builds the `CREATE EXTERNAL TABLE` command from the accumulated builder state.
    ///
    /// # Errors
    ///
    /// Returns an error if the accumulated acceleration settings are invalid for the
    /// selected engine.
    pub fn build(self) -> Result<CreateExternalTable> {
        let mut options: HashMap<String, String> =
            self.options.map(|x| x.to_secret_map()).map_or_default(|x| {
                x.into_iter()
                    .map(|(k, v)| (k, v.expose_secret().to_string()))
                    .collect::<HashMap<_, _>>()
            });

        options.insert("data_directory".to_string(), spice_data_base_path());

        let df_schema = ToDFSchema::to_dfschema_ref(Arc::clone(&self.schema));

        let mode = self.mode;
        options.insert("mode".to_string(), mode.to_string());

        if !self.indexes.is_empty() {
            let indexes_option_str = Acceleration::hashmap_to_option_string(&self.indexes);
            options.insert("indexes".to_string(), indexes_option_str);
        }

        if let Some(on_conflict) = self.on_conflict {
            let on_conflict_str = on_conflict.to_string();
            tracing::debug!("Adding on_conflict to options: {}", on_conflict_str);
            options.insert("on_conflict".to_string(), on_conflict_str);
        }

        // Pass upsert_options as JSON serialized string
        if self.upsert_options.remove_duplicates || self.upsert_options.last_write_wins {
            options.insert(
                "upsert_remove_duplicates".to_string(),
                self.upsert_options.remove_duplicates.to_string(),
            );
            options.insert(
                "upsert_last_write_wins".to_string(),
                self.upsert_options.last_write_wins.to_string(),
            );
        }

        let constraints = match self.constraints {
            Some(constraints) => constraints,
            None => Constraints::new_unverified(vec![]),
        };

        let external_table = CreateExternalTable {
            schema: df_schema.map_err(|e| {
                InvalidConfigurationSnafu {
                    msg: format!("Failed to convert schema: {e}"),
                }
                .build()
            })?,
            name: self.table_name.clone(),
            locations: vec![],
            file_type: String::new(),
            table_partition_cols: vec![],
            if_not_exists: true,
            or_replace: false,
            definition: None,
            order_exprs: vec![],
            unbounded: false,
            options,
            constraints,
            column_defaults: HashMap::default(),
            temporary: false,
        };

        Ok(external_table)
    }
}

/// Resolves an acceleration's `params` into the [`Parameters`] its engine is configured
/// with: `${secrets:…}` and `${env:…}` references expanded, the engine prefix removed,
/// secrets autoloaded, and defaults applied.
///
/// Anything an engine opens from its acceleration settings — the accelerated table and
/// its sidecar alike — must resolve them through this, so both connect to the same
/// place with the same credentials. Only the accelerated table's creation reports
/// ignored or deprecated parameters; a sidecar resolves them again on every open, so it
/// passes [`Diagnostics::Suppress`].
///
/// # Errors
///
/// Returns an error when the parameters do not satisfy the engine's [`ParameterSpec`]s.
pub async fn acceleration_parameters(
    accelerator: &dyn DataAccelerator,
    acceleration: &Acceleration,
    secrets: Arc<RwLock<Secrets>>,
    diagnostics: Diagnostics,
) -> Result<Parameters, Box<dyn std::error::Error + Send + Sync>> {
    // No lock is held over the expansion: `Parameters::try_new` below
    // takes the same lock for its autoload pass, and tokio's `RwLock` is
    // write-preferring, so nesting the two would deadlock as soon as a
    // writer queued between them.
    let params_with_secrets =
        get_params_with_secrets(Arc::clone(&secrets), &acceleration.params).await;
    let secret_sources = secret_sources_from_templates(&acceleration.params);

    Parameters::try_new_with_secret_sources(
        &format!("accelerator {}", accelerator.name()),
        params_with_secrets.into_iter().collect::<Vec<_>>(),
        accelerator.prefix(),
        secrets,
        accelerator.parameters(),
        diagnostics,
        Some(secret_sources),
    )
    .await
}

/// Resolves the on-disk file path for a file-based acceleration source.
///
/// # Errors
///
/// Returns an error if acceleration is not enabled, the engine is unavailable, or the
/// engine does not support file mode.
pub async fn acceleration_file_path(
    source: &dyn AccelerationSource,
    registry: &AcceleratorEngineRegistry,
) -> Result<PathBuf, FilePathError> {
    let acceleration_settings = source.acceleration().context(AccelerationNotEnabledSnafu)?;

    let accelerator = registry
        .get_accelerator_engine(acceleration_settings.engine)
        .await
        .context(AcceleratorEngineUnavailableSnafu {
            engine: acceleration_settings.engine,
        })?;

    let file = accelerator.file_path(source)?;

    Ok(PathBuf::from(file))
}

/// Gets the storage layout for the given acceleration source.
///
/// This function retrieves the registered accelerator for the source's engine
/// and returns the engine-specific layout. Different engines use
/// different layout types:
/// - File-based engines (`SQLite`): `AccelerationLayout::file`
/// - Directory-based engines (Cayenne): `AccelerationLayout::cayenne`
///
/// This is used for snapshots and size metrics.
///
/// # Errors
///
/// Returns an error if acceleration is not enabled or the engine is unavailable.
pub async fn get_acceleration_layout(
    source: &dyn AccelerationSource,
    registry: &AcceleratorEngineRegistry,
) -> Result<AccelerationLayout, FilePathError> {
    let acceleration_settings = source.acceleration().context(AccelerationNotEnabledSnafu)?;

    let accelerator = registry
        .get_accelerator_engine(acceleration_settings.engine)
        .await
        .context(AcceleratorEngineUnavailableSnafu {
            engine: acceleration_settings.engine,
        })?;

    Ok(accelerator.acceleration_layout(source))
}

#[must_use]
pub fn get_primary_keys_from_constraints(
    constraints: &Constraints,
    schema: &SchemaRef,
) -> Vec<String> {
    constraints
        .iter()
        .filter_map(|constraint| {
            if let Constraint::PrimaryKey(col_indexes) = constraint {
                Some(
                    col_indexes
                        .iter()
                        .map(|&col_index| schema.field(col_index).name().clone()),
                )
            } else {
                None
            }
        })
        .flatten()
        .collect()
}

/// The parameter that turns Cayenne's primary-key conflict detection off, or
/// `None` when detection stays on.
///
/// Resolves the two spellings the way the Cayenne accelerator does:
/// `cayenne_pk_conflict_detection` takes precedence over the unprefixed
/// `pk_conflict_detection`, and the value is matched without regard to case.
/// Table creation and the runtime's registration refusal both read it here, so
/// they cannot disagree about whether a dataset turned detection off.
#[must_use]
pub fn cayenne_pk_conflict_detection_disabled_by(
    acceleration_settings: &Acceleration,
) -> Option<&'static str> {
    if !matches!(acceleration_settings.engine, Engine::Cayenne) {
        return None;
    }
    ["cayenne_pk_conflict_detection", "pk_conflict_detection"]
        .into_iter()
        .find_map(|key| {
            acceleration_settings
                .params
                .get(key)
                .map(|value| (key, value))
        })
        .filter(|(_, value)| value.eq_ignore_ascii_case("none"))
        .map(|(key, _)| key)
}

#[must_use]
pub fn cayenne_pk_conflict_detection_none(acceleration_settings: &Acceleration) -> bool {
    cayenne_pk_conflict_detection_disabled_by(acceleration_settings).is_some()
}

/// Starting values for an engine's adaptive-tuning knobs, derived from the host.
///
/// The controller anchors its bounds to whatever it starts from, so a seed that ignores
/// the host leaves it riding the wrong window. Only the engine can derive these — it
/// probes the storage under its own directories — which is why the caller asks rather
/// than computing them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdaptiveTuningSeeds {
    pub compaction_background_interval_ms: u64,
    pub compaction_trigger_files: usize,
    /// The inline-flush caps are `i64` because that is what the engine derives and what
    /// its config takes; converting here would only invite a lossy round trip.
    pub inline_flush_max_rows: i64,
    pub inline_flush_max_segments: i64,
    pub inline_flush_max_bytes: i64,
    pub write_concurrency: usize,
}

/// The outcome of asking an engine to seed adaptive tuning.
#[derive(Debug, Clone, Copy, Default)]
pub struct AdaptiveTuningOutcome {
    /// `None` when the operator did not ask for adaptive tuning, in which case the engine
    /// keeps its static defaults.
    pub seeds: Option<AdaptiveTuningSeeds>,
    /// The `target_*` targets the operator configured, resolved whether or not adaptive
    /// tuning is on, so the caller can report targets that will have no effect.
    pub targets: TuningTargets,
}

/// The runtime-wide `target_*` targets the adaptive controller steers toward.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct TuningTargets {
    pub replication_lag_secs: Option<f64>,
    pub freshness_secs: Option<f64>,
    pub query_latency_ms: Option<f64>,
    /// Paces how fast the loop chases the targets; it is not a target itself.
    pub convergence_window_secs: Option<f64>,
    pub qph: Option<f64>,
}

impl TuningTargets {
    /// Whether any `runtime.params.target_*` key is set. Every one of them, the
    /// pacing-only convergence window included, is inert while adaptive tuning is
    /// disabled, so this decides whether that is reported.
    #[must_use]
    pub fn any_set(&self) -> bool {
        self.replication_lag_secs.is_some()
            || self.freshness_secs.is_some()
            || self.query_latency_ms.is_some()
            || self.convergence_window_secs.is_some()
            || self.qph.is_some()
    }
}

/// Whether an acceleration's writes arrive continuously as small batches, which the
/// table keys against a primary-key keyset and coalesces in memory before writing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SmallWrites {
    /// Writes arrive in whole refreshes.
    #[default]
    None,
    /// A cache or a frequent append, which writes through the append path.
    Batches,
    /// A source's change stream (`refresh_mode: changes`), which the change sink
    /// buffers per table until each burst is published.
    ChangeStream,
}

impl SpicepodWriteProfile {
    /// Writes arrive continuously as small batches, of either kind.
    #[must_use]
    pub fn writes_small_batches(&self) -> bool {
        self.small_writes != SmallWrites::None
    }

    /// The small batches are a source's change stream.
    #[must_use]
    pub fn streams_changes(&self) -> bool {
        self.small_writes == SmallWrites::ChangeStream
    }
}

/// How an engine's writes accumulate for one acceleration, classified from the Spicepod
/// *before* initialization.
///
/// The runtime sizes thread pools and carves memory from the pod's declared
/// accelerations, which means classifying each one before any component exists. The
/// classification is the engine's own — it decides what a given `refresh_mode` does to
/// its files — while enumerating the component kinds that declare an acceleration is the
/// runtime's. This type is the boundary between the two.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpicepodWriteProfile {
    /// Whether, and how, writes arrive continuously as small batches.
    pub small_writes: SmallWrites,
    /// The small batches land in an in-memory tier first, so the table demands host
    /// memory beyond its files. Only for a table with [`SmallWrites`]; false for one
    /// that commits each coalesced burst before serving it, whose change stream the
    /// sink bounds per table instead.
    pub uses_cdc_tier: bool,
    /// Files accumulate across writes, so a background compactor has something to
    /// consolidate. A whole-table replace discards what the previous refresh wrote and
    /// therefore does not.
    pub needs_compaction: bool,
    /// Small writes are inlined rather than written straight through, which needs a write
    /// buffer sized per table.
    pub inlines_small_writes: bool,
    /// The largest inline entry, in serialized bytes, the engine admits when no param
    /// sets it; 0 when it inlines nothing.
    pub inline_max_bytes: usize,
    /// The most bytes the engine buffers while deciding whether to inline a write, when no
    /// param sets it; 0 when it inlines nothing.
    pub inline_max_buffer_bytes: usize,
}

#[cfg(test)]
mod tests {
    use super::{
        AcceleratorExternalTableBuilder, AcceleratorRuntimeConfig,
        cayenne_pk_conflict_detection_disabled_by, cayenne_pk_conflict_detection_none,
        format_engine_list, get_primary_keys_from_constraints,
        upsert_dedup::extract_upsert_options,
    };
    use ::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::{Constraint, Constraints, TableReference};
    use datafusion_table_providers::util::{constraints::UpsertOptions, on_conflict::OnConflict};
    use runtime_acceleration::Engine;
    use runtime_acceleration::acceleration::{Acceleration, Mode};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Int32, false),
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Utf8, true),
        ]))
    }

    fn builder() -> AcceleratorExternalTableBuilder {
        AcceleratorExternalTableBuilder::new(TableReference::bare("orders"), schema())
    }

    fn pk(columns: Vec<usize>) -> Constraints {
        Constraints::new_unverified(vec![Constraint::PrimaryKey(columns)])
    }

    /// The builder writes the upsert flags into the `CREATE EXTERNAL TABLE`
    /// options and `extract_upsert_options` reads them back out on the
    /// accelerator side. A rename on either side would silently disable
    /// deduplication and let duplicate keys through, so pin the round trip.
    #[test]
    fn upsert_options_survive_the_round_trip_through_table_options() {
        for options in [
            UpsertOptions::default().with_remove_duplicates(true),
            UpsertOptions::default().with_last_write_wins(true),
            UpsertOptions::default()
                .with_remove_duplicates(true)
                .with_last_write_wins(true),
        ] {
            let table = builder()
                .upsert_options(options.clone())
                .build()
                .expect("build succeeds");

            let extracted = extract_upsert_options(&table.options);
            assert_eq!(
                extracted.remove_duplicates, options.remove_duplicates,
                "remove_duplicates lost in transit"
            );
            assert_eq!(
                extracted.last_write_wins, options.last_write_wins,
                "last_write_wins lost in transit"
            );
        }
    }

    /// With both flags off the builder writes nothing, and the reader must land
    /// on the same "no deduplication" answer.
    #[test]
    fn no_upsert_options_means_no_keys_written_and_none_read_back() {
        let table = builder().build().expect("build succeeds");

        assert!(!table.options.contains_key("upsert_remove_duplicates"));
        assert!(!table.options.contains_key("upsert_last_write_wins"));

        let extracted = extract_upsert_options(&table.options);
        assert!(!extracted.remove_duplicates);
        assert!(!extracted.last_write_wins);
    }

    /// Constraints carry the primary key the accelerator deduplicates and
    /// upserts on. Dropping them turns every upsert into a blind append.
    #[test]
    fn constraints_reach_the_created_table() {
        let table = builder()
            .constraints(pk(vec![0, 1]))
            .build()
            .expect("build succeeds");

        assert_eq!(table.constraints, pk(vec![0, 1]));
    }

    #[test]
    fn a_table_built_without_constraints_has_none_rather_than_a_stale_key() {
        let table = builder().build().expect("build succeeds");
        assert!(table.constraints.is_empty());
    }

    #[test]
    fn the_on_conflict_behavior_reaches_the_created_table() {
        let table = builder()
            .on_conflict(OnConflict::Upsert(
                datafusion_table_providers::util::column_reference::ColumnReference::try_from("id")
                    .expect("column reference"),
            ))
            .build()
            .expect("build succeeds");

        assert!(
            table.options.contains_key("on_conflict"),
            "on_conflict must be encoded into the table options"
        );
    }

    #[test]
    fn the_write_mode_reaches_the_created_table() {
        let table = builder().mode(Mode::File).build().expect("build succeeds");

        assert_eq!(table.options.get("mode"), Some(&Mode::File.to_string()));
    }

    #[test]
    fn primary_key_columns_are_resolved_to_names_in_declaration_order() {
        assert_eq!(
            get_primary_keys_from_constraints(&pk(vec![0, 1]), &schema()),
            vec!["tenant_id".to_string(), "id".to_string()]
        );
    }

    /// A `UNIQUE` constraint is not a primary key: treating it as one would key
    /// upserts on the wrong columns.
    #[test]
    fn unique_constraints_are_not_reported_as_primary_keys() {
        let constraints = Constraints::new_unverified(vec![Constraint::Unique(vec![2])]);
        assert_eq!(
            get_primary_keys_from_constraints(&constraints, &schema()),
            [] as [String; 0]
        );
    }

    #[test]
    fn no_constraints_yields_no_primary_keys() {
        assert_eq!(
            get_primary_keys_from_constraints(&Constraints::default(), &schema()),
            [] as [String; 0]
        );
    }

    #[test]
    fn pk_conflict_detection_none_is_recognised() {
        for key in ["cayenne_pk_conflict_detection", "pk_conflict_detection"] {
            for value in ["none", "NONE", "None"] {
                let mut acceleration = Acceleration {
                    engine: Engine::Cayenne,
                    ..Acceleration::default()
                };
                acceleration
                    .params
                    .insert((*key).to_string(), (*value).to_string());
                assert!(
                    cayenne_pk_conflict_detection_none(&acceleration),
                    "{key}={value} must disable pk conflict detection"
                );
            }
        }
    }

    #[test]
    fn pk_conflict_detection_stays_on_for_any_other_value() {
        for value in ["auto", "", "off", "false"] {
            let mut acceleration = Acceleration {
                engine: Engine::Cayenne,
                ..Acceleration::default()
            };
            acceleration.params.insert(
                "cayenne_pk_conflict_detection".to_string(),
                (*value).to_string(),
            );
            assert!(
                !cayenne_pk_conflict_detection_none(&acceleration),
                "{value:?} must leave pk conflict detection on"
            );
        }
    }

    /// Both spellings set: the prefixed one decides, as it does in the Cayenne
    /// accelerator. Reading either `none` as authoritative created a table with no
    /// key resolution while the accelerator ran with detection on.
    #[test]
    fn pk_conflict_detection_prefixed_spelling_takes_precedence() {
        for (prefixed, unprefixed, expected) in [
            ("auto", "none", None),
            ("none", "auto", Some("cayenne_pk_conflict_detection")),
            ("NONE", "none", Some("cayenne_pk_conflict_detection")),
        ] {
            let mut acceleration = Acceleration {
                engine: Engine::Cayenne,
                ..Acceleration::default()
            };
            acceleration.params.insert(
                "cayenne_pk_conflict_detection".to_string(),
                prefixed.to_string(),
            );
            acceleration
                .params
                .insert("pk_conflict_detection".to_string(), unprefixed.to_string());
            assert_eq!(
                cayenne_pk_conflict_detection_disabled_by(&acceleration),
                expected,
                "cayenne_pk_conflict_detection={prefixed}, pk_conflict_detection={unprefixed}"
            );
            assert_eq!(
                cayenne_pk_conflict_detection_none(&acceleration),
                expected.is_some()
            );
        }
    }

    #[test]
    fn pk_conflict_detection_stays_on_when_unconfigured() {
        let acceleration = Acceleration {
            engine: Engine::Cayenne,
            params: HashMap::new(),
            ..Acceleration::default()
        };
        assert!(!cayenne_pk_conflict_detection_none(&acceleration));
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    /// The wording a user reads when they name an engine this build does not have.
    #[test]
    fn engine_list_reads_as_prose() {
        assert_eq!(format_engine_list(&names(&["arrow"])), "arrow");
        assert_eq!(
            format_engine_list(&names(&["arrow", "duckdb"])),
            "arrow and duckdb"
        );
        assert_eq!(
            format_engine_list(&names(&["arrow", "cayenne", "duckdb"])),
            "arrow, cayenne, and duckdb"
        );
    }

    /// A build with no engine linked must not claim an empty set is valid.
    #[test]
    fn engine_list_says_so_when_empty() {
        assert_eq!(
            format_engine_list(&[]),
            "none — this build links no accelerator engine"
        );
    }

    /// The property that keeps a mismatched configuration unreachable: the defaults for an
    /// engine are that engine's own variant, so `register_all` and `build_with_defaults`
    /// — which both select by engine — cannot hand a constructor another engine's settings.
    ///
    /// Listing the engines here is enough without an exhaustiveness guard: adding an
    /// `Engine` variant fails to compile in `default_for`, and adding a config variant
    /// fails to compile in `engine`.
    #[test]
    fn the_default_config_for_an_engine_is_that_engines_own_variant() {
        let engine = Engine::Cayenne;
        assert_eq!(
            AcceleratorRuntimeConfig::default_for(engine).engine(),
            engine,
            "default_for({engine}) must produce the {engine} variant"
        );
    }
}

#[cfg(test)]
mod tuning_targets_tests {
    use super::TuningTargets;

    #[test]
    fn convergence_window_alone_counts_as_set() {
        let targets = TuningTargets {
            convergence_window_secs: Some(120.0),
            ..TuningTargets::default()
        };
        assert!(
            targets.any_set(),
            "a lone `target_convergence_window` is inert while adaptive tuning is disabled, so it must be reported"
        );
    }

    #[test]
    fn nothing_set_is_not_reported() {
        assert!(!TuningTargets::default().any_set());
    }
}
