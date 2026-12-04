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

use crate::Engine;
use crate::snapshot::SnapshotBehavior;
use arrow::datatypes::SchemaRef;
use datafusion::common::{Constraint, Constraints};
use datafusion_table_providers::util::{
    column_reference::ColumnReference, constraints::UpsertOptions, on_conflict::OnConflict,
};
use serde::{Deserialize, Serialize};
use snafu::Snafu;
use spicepod::acceleration::{SnapshotsCompaction, SnapshotsCreationPolicy, SnapshotsTrigger};
use spicepod::{
    acceleration::{self as spicepod_acceleration},
    param::Params,
    partitioning::PartitionedBy,
};
use std::{collections::HashMap, fmt::Display, sync::Arc, time::Duration};

/// Default polling interval for snapshot readers, including initial bootstrap.
pub const DEFAULT_SNAPSHOT_REFRESH_CHECK_INTERVAL: Duration = Duration::from_mins(1);

/// Errors that can occur when parsing acceleration configuration.
#[derive(Debug, Snafu)]
pub enum ParseError {
    #[snafu(display("Failed to parse the column reference '{column_ref}': {source}"))]
    UnableToParseColumnReference {
        column_ref: String,
        source: util::column_reference::Error,
    },

    #[snafu(display("Error parsing {field} as duration: {source}"))]
    UnableToParseFieldAsDuration {
        field: String,
        source: fundu::ParseError,
    },

    #[snafu(display("Both 'refresh_cron' and 'refresh_check_interval' were specified"))]
    MultipleRefreshExpressionSpecified,

    #[snafu(display("Unknown acceleration engine '{name}'"))]
    AcceleratorEngineNotAvailable { name: String },

    #[snafu(display("{}", crate::removed_engine_message(name)))]
    AcceleratorEngineRemoved { name: &'static str },

    #[snafu(display("Invalid acceleration configuration: {detail}"))]
    InvalidAccelerationConfiguration { detail: String },

    #[snafu(display(
        "Column for index '{index}' was not found in the schema. Valid columns: {valid_columns}"
    ))]
    IndexColumnNotFound {
        index: String,
        valid_columns: String,
    },

    #[snafu(display(
        "Primary key column '{invalid_column}' was not found in the schema. Valid columns: {valid_columns}"
    ))]
    PrimaryKeyColumnNotFound {
        invalid_column: String,
        valid_columns: String,
    },

    #[snafu(display(
        "Cannot configure {constraint} because the dataset schema has no columns. This usually means the source table does not exist or could not be read. Verify the dataset's `from` target exists and is accessible, then try again."
    ))]
    AcceleratedSchemaEmpty { constraint: String },

    #[snafu(display("Failed to retrieve table constraints: {source}"))]
    UnableToGetTableConstraints {
        source: datafusion::error::DataFusionError,
    },

    #[snafu(display("Only one on_conflict target can be specified: {extra_detail}"))]
    OnConflictTargetMismatch { extra_detail: String },
}

// ── Enums ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum RefreshMode {
    Disabled,
    Full,
    Append,
    Changes,
    Caching,
    /// Reload accelerator data from newer snapshots only; the federated
    /// source is never queried for refreshes.
    Snapshot,
}

impl RefreshMode {
    /// Returns true if this refresh mode never reads from the federated source.
    #[must_use]
    pub const fn is_snapshot_only(&self) -> bool {
        matches!(self, RefreshMode::Snapshot)
    }
}

impl From<spicepod_acceleration::RefreshMode> for RefreshMode {
    fn from(refresh_mode: spicepod_acceleration::RefreshMode) -> Self {
        match refresh_mode {
            spicepod_acceleration::RefreshMode::Full => RefreshMode::Full,
            spicepod_acceleration::RefreshMode::Append => RefreshMode::Append,
            spicepod_acceleration::RefreshMode::Changes => RefreshMode::Changes,
            spicepod_acceleration::RefreshMode::Caching => RefreshMode::Caching,
            spicepod_acceleration::RefreshMode::Snapshot => RefreshMode::Snapshot,
        }
    }
}

/// The refresh mode a dataset runs with when its `refresh_mode` is left unset, keyed
/// by CONNECTOR NAME.
///
/// An unset mode is filled in by the *connector*
/// (`DataConnector::resolve_refresh_mode`), not by a fixed default, and that result is
/// never written back into [`Acceleration`] — so `acceleration.refresh_mode` stays
/// `None` for a genuine `debezium:`/`cdc:` stream. A consumer that must know the mode
/// a source will actually run with maps the source's connector name through here.
/// Mirrors the three overrides that differ from the trait default; keep it in sync with
/// them.
///
/// Getting this wrong in the `full` direction is the dangerous one — it would classify
/// an unannotated CDC dataset as a whole-table replace and under-provision its memory —
/// so an unrecognized connector resolves to `full` only because that IS the trait
/// default, not as a guess.
///
/// Takes the parsed connector name, never a raw `from:` value: re-parsing an
/// already-parsed name would be wrong, because `debezium` has no delimiter and a second
/// parse would read it as the `spice.ai` connector. Parsing is the caller's job.
#[must_use]
pub fn unset_refresh_mode_for_connector(connector: &str) -> RefreshMode {
    match connector {
        // Both resolve an unset mode to `changes`.
        "debezium" | "cdc" => RefreshMode::Changes,
        // Resolves to `disabled`: no refresh runs, but rows arrive by `INSERT INTO`
        // and accumulate, so files still need consolidating.
        "sink" => RefreshMode::Disabled,
        // `DataConnector::resolve_refresh_mode`'s default is `full`.
        _ => RefreshMode::Full,
    }
}

/// The change-source consumer `dataset` reads through when other datasets may
/// share it, named so every instance running the same Spicepod computes the
/// same name: a PostgreSQL replication slot named by `pg_replication_slot`,
/// which every dataset naming it on one connection reads through one
/// replication connection. `None` for a dataset that reads through a consumer
/// of its own, or none.
///
/// Datasets on one consumer must be written by one instance. The name is the
/// slot alone, whatever the connection: two datasets naming one slot on
/// different databases are then written together too, which is coarser than
/// needed but never splits a consumer.
///
/// The slot is the value the connector reads: `${ store:key }` references are
/// resolved through `secrets` as the connector resolves them, so a literal
/// slot and a reference resolving to the same name share one consumer. A
/// reference that does not resolve is an error rather than a guess, because
/// grouping on anything but the resolved name could split one slot across
/// instances.
///
/// Only a dataset the object-native Cayenne metastore holds is named: a
/// `cayenne` acceleration in a file mode without `partition_by`. A dataset
/// accelerated elsewhere never opens in that metastore, so a write unit
/// waiting for it would never open its writes.
///
/// # Errors
///
/// Returns [`UnresolvedReplicationSlot`] when the slot names a secret or
/// environment reference that does not resolve.
pub async fn shared_change_consumer(
    dataset: &spicepod::component::dataset::Dataset,
    secrets: &Arc<tokio::sync::RwLock<runtime_secrets::Secrets>>,
) -> Result<Option<String>, UnresolvedReplicationSlot> {
    use secrecy::ExposeSecret;
    use snafu::ResultExt;

    let in_object_native_metastore = dataset.acceleration.as_ref().is_some_and(|acceleration| {
        acceleration.enabled
            && matches!(
                Engine::try_from(acceleration.engine_name()),
                Ok(Engine::Cayenne)
            )
            && !matches!(acceleration.mode, spicepod_acceleration::Mode::Memory)
            && acceleration.partition_by.is_empty()
    });
    if !in_object_native_metastore
        || dataset.from.split_once(':').map(|(connector, _)| connector) != Some("postgres")
    {
        return Ok(None);
    }
    let Some(slot) = dataset
        .params
        .as_ref()
        .and_then(|params| params.data.get(REPLICATION_SLOT_PARAM))
    else {
        return Ok(None);
    };
    let template = HashMap::from([(REPLICATION_SLOT_PARAM.to_string(), slot.as_string())]);
    let resolved = runtime_secrets::try_get_params_with_secrets(Arc::clone(secrets), &template)
        .await
        .context(UnresolvedReplicationSlotSnafu {
            dataset: dataset.name.clone(),
        })?;
    let slot = resolved
        .get(REPLICATION_SLOT_PARAM)
        .map(|slot| slot.expose_secret().trim().to_string())
        .unwrap_or_default();
    Ok((!slot.is_empty()).then(|| format!("postgres slot {slot}")))
}

/// The change source consumer every table of a `PostgreSQL` catalog accelerated
/// in the object-native Cayenne metastore shares, with the start of those
/// tables' dataset names: `(name prefix, consumer)`.
///
/// A catalog accelerates each of its tables as a dataset of its own, all on the
/// catalog's one replication slot, so they are written by one instance together
/// as the datasets naming one `pg_replication_slot` are. The tables are found
/// only once the catalog loads, after the metastore decides its groups, so the
/// group names them by the prefix their names start with
/// ([`catalog_dataset_name_prefix`]). The consumer is named as
/// [`shared_change_consumer`] names a dataset's, so a dataset that names the
/// catalog's slot joins the same group.
///
/// Only a catalog whose tables the object-native metastore holds is named: a
/// `cayenne` acceleration in a file mode, of a catalog whose `provider` (the
/// part of `from` its connector is chosen by) is `pg`.
///
/// [`catalog_dataset_name_prefix`]: data_components::postgres_replication::config::catalog_dataset_name_prefix
#[must_use]
pub fn shared_catalog_change_consumer(
    catalog: &spicepod::component::catalog::Catalog,
    provider: &str,
) -> Option<(String, String)> {
    use data_components::postgres_replication::config::{
        catalog_dataset_name_prefix, catalog_slot_name,
    };
    let acceleration = catalog.acceleration.as_ref()?;
    if matches!(acceleration.mode, spicepod_acceleration::Mode::Memory) || provider != "pg" {
        return None;
    }
    Some((
        catalog_dataset_name_prefix(&catalog.name),
        format!("postgres slot {}", catalog_slot_name(&catalog.name)),
    ))
}

/// The PostgreSQL connector parameter that names a shareable replication slot.
const REPLICATION_SLOT_PARAM: &str = "pg_replication_slot";

/// A dataset's `pg_replication_slot` names a reference that does not resolve,
/// so the instance that writes its slot cannot be decided.
#[derive(Debug, Snafu)]
#[snafu(display(
    "Failed to resolve `pg_replication_slot` of dataset '{dataset}' (postgres), so no instance can be chosen to write the datasets on its replication slot and file-mode Cayenne accelerations will not load. Cause: {source}"
))]
pub struct UnresolvedReplicationSlot {
    dataset: String,
    source: runtime_secrets::UnresolvedSecretsError,
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Mode {
    #[default]
    Memory,
    /// Open an existing file if it exists, otherwise create a new one.
    /// This is the default file behavior that preserves data across restarts.
    File,
    /// Always create a new file, truncating/overwriting any existing file on startup.
    /// Use this when you want a fresh acceleration on each startup.
    /// With `snapshots: enabled` the outgoing file is still snapshotted, but no
    /// snapshot is bootstrapped back in — the next refresh rebuilds from the
    /// source. Datasets whose refresh never reads a source still bootstrap,
    /// because there the snapshot is the only copy of the data: `refresh_mode:
    /// snapshot`, whose source is the snapshot store, and `sink:` datasets,
    /// which never refresh at all.
    FileCreate,
    /// Open an existing file if it exists, then check schema compatibility on refresh.
    /// If the source schema is incompatible (non-additive change), snapshot (if enabled)
    /// and recreate the acceleration file from scratch.
    FileUpdate,
}

impl From<spicepod_acceleration::Mode> for Mode {
    fn from(mode: spicepod_acceleration::Mode) -> Self {
        match mode {
            spicepod_acceleration::Mode::Memory => Mode::Memory,
            spicepod_acceleration::Mode::File => Mode::File,
            spicepod_acceleration::Mode::FileCreate => Mode::FileCreate,
            spicepod_acceleration::Mode::FileUpdate => Mode::FileUpdate,
        }
    }
}

/// The inverse mapping, for callers that synthesize a Spicepod component from
/// already-parsed runtime config (see the `PostgreSQL` catalog connector, which
/// builds a Spicepod `Dataset` per discovered table from the catalog's own
/// acceleration settings).
impl From<Mode> for spicepod_acceleration::Mode {
    fn from(mode: Mode) -> Self {
        match mode {
            Mode::Memory => spicepod_acceleration::Mode::Memory,
            Mode::File => spicepod_acceleration::Mode::File,
            Mode::FileCreate => spicepod_acceleration::Mode::FileCreate,
            Mode::FileUpdate => spicepod_acceleration::Mode::FileUpdate,
        }
    }
}

impl Display for Mode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Mode::Memory => write!(f, "memory"),
            Mode::File => write!(f, "file"),
            Mode::FileCreate => write!(f, "file_create"),
            Mode::FileUpdate => write!(f, "file_update"),
        }
    }
}

/// Whether a registration may rebuild an existing acceleration whose stored table was
/// built with settings it cannot adopt in place
/// ([`Acceleration::rebuilds_on_settings_change`]). Runtime state, never configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SettingsRebuild {
    /// The storage and refresh modes decide.
    #[default]
    Allowed,
    /// The source cannot be read on the schema the existing acceleration was built with
    /// — it is unreachable, or the dataset's `on_schema_change` policy holds back its
    /// schema change — so the runtime keeps serving that acceleration. A rebuilt table
    /// could not reload until the source can be read again, so the stored settings are
    /// kept meanwhile.
    HeldUntilSourceReadable,
    /// The caller has no way to rebuild the acceleration (an Iceberg DDL table, whose
    /// acceleration its `CREATE TABLE` creates), so a stored table keeps the settings it
    /// was built with, as under a refresh mode a reload cannot restore.
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageProfile {
    #[default]
    Auto,
    LocalSsd,
    Ebs,
    Tmpfs,
}

impl From<spicepod_acceleration::StorageProfile> for StorageProfile {
    fn from(storage: spicepod_acceleration::StorageProfile) -> Self {
        match storage {
            spicepod_acceleration::StorageProfile::Auto => StorageProfile::Auto,
            spicepod_acceleration::StorageProfile::LocalSsd => StorageProfile::LocalSsd,
            spicepod_acceleration::StorageProfile::Ebs => StorageProfile::Ebs,
            spicepod_acceleration::StorageProfile::Tmpfs => StorageProfile::Tmpfs,
        }
    }
}

impl Display for StorageProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageProfile::Auto => write!(f, "auto"),
            StorageProfile::LocalSsd => write!(f, "local_ssd"),
            StorageProfile::Ebs => write!(f, "ebs"),
            StorageProfile::Tmpfs => write!(f, "tmpfs"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum RefreshOnStartup {
    /// Always start a new refresh when Spice starts.
    Always,
    /// Keep the refresh schedule across restarts: refresh at startup only when there
    /// is no existing acceleration, or when `refresh_check_interval` has elapsed since
    /// its last refresh.
    #[default]
    Auto,
}

impl From<spicepod_acceleration::RefreshOnStartup> for RefreshOnStartup {
    fn from(refresh_on_startup: spicepod_acceleration::RefreshOnStartup) -> Self {
        match refresh_on_startup {
            spicepod_acceleration::RefreshOnStartup::Always => RefreshOnStartup::Always,
            spicepod_acceleration::RefreshOnStartup::Auto => RefreshOnStartup::Auto,
        }
    }
}

impl Display for RefreshOnStartup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RefreshOnStartup::Always => write!(f, "always"),
            RefreshOnStartup::Auto => write!(f, "auto"),
        }
    }
}

/// Behavior when a query on an accelerated table returns zero results.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum ZeroResultsAction {
    /// Return an empty result set. This is the default.
    #[default]
    ReturnEmpty,
    /// Fallback to querying the source table.
    UseSource,
}

impl From<spicepod_acceleration::ZeroResultsAction> for ZeroResultsAction {
    fn from(zero_results_action: spicepod_acceleration::ZeroResultsAction) -> Self {
        match zero_results_action {
            spicepod_acceleration::ZeroResultsAction::ReturnEmpty => ZeroResultsAction::ReturnEmpty,
            spicepod_acceleration::ZeroResultsAction::UseSource => ZeroResultsAction::UseSource,
        }
    }
}

impl Display for ZeroResultsAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ZeroResultsAction::ReturnEmpty => write!(f, "return_empty"),
            ZeroResultsAction::UseSource => write!(f, "use_source"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum IndexType {
    #[default]
    Enabled,
    Unique,
}

impl From<spicepod_acceleration::IndexType> for IndexType {
    fn from(index_type: spicepod_acceleration::IndexType) -> Self {
        match index_type {
            spicepod_acceleration::IndexType::Enabled => IndexType::Enabled,
            spicepod_acceleration::IndexType::Unique => IndexType::Unique,
        }
    }
}

impl From<&str> for IndexType {
    fn from(index_type: &str) -> Self {
        match index_type.to_lowercase().as_str() {
            "unique" => IndexType::Unique,
            _ => IndexType::Enabled,
        }
    }
}

impl Display for IndexType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IndexType::Enabled => write!(f, "enabled"),
            IndexType::Unique => write!(f, "unique"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub enum OnConflictBehavior {
    #[default]
    Drop,
    Upsert(UpsertOptions),
}

impl From<spicepod_acceleration::OnConflictBehavior> for OnConflictBehavior {
    fn from(index_type: spicepod_acceleration::OnConflictBehavior) -> Self {
        match index_type {
            spicepod_acceleration::OnConflictBehavior::Drop => OnConflictBehavior::Drop,
            spicepod_acceleration::OnConflictBehavior::Upsert => {
                OnConflictBehavior::Upsert(UpsertOptions::default())
            }
            spicepod_acceleration::OnConflictBehavior::UpsertDedup => {
                OnConflictBehavior::Upsert(UpsertOptions::default().with_remove_duplicates(true))
            }
            spicepod_acceleration::OnConflictBehavior::UpsertDedupByRowId => {
                OnConflictBehavior::Upsert(UpsertOptions::default().with_last_write_wins(true))
            }
        }
    }
}

impl From<&str> for OnConflictBehavior {
    fn from(index_type: &str) -> Self {
        match index_type.to_lowercase().as_str() {
            "upsert" => OnConflictBehavior::Upsert(UpsertOptions::default()),
            _ => OnConflictBehavior::Drop,
        }
    }
}

impl Display for OnConflictBehavior {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OnConflictBehavior::Drop => write!(f, "drop"),
            OnConflictBehavior::Upsert(_options) => write!(f, "upsert"),
        }
    }
}

/// How long a cached entry stays fresh when a `refresh_mode: caching` dataset
/// sets no `caching_ttl`.
///
/// Defined here, below every crate that reads it, so the parser that checks the
/// caching windows fit a `Duration`, the scan that decides whether a row may be
/// served and the sweep that decides whether it may be kept all read one value:
/// a sweep with a shorter default than the scan would delete rows the scan still
/// calls fresh.
pub const DEFAULT_CACHING_TTL: Duration = Duration::from_secs(30);

/// Behavior when a caching-mode origin fetch fails and an expired entry is still
/// held. Models RFC 5861 `stale-if-error`: how much staleness — measured from the
/// point the entry passed `caching_ttl` — an operator will tolerate before the
/// origin error is propagated instead of the stale copy.
///
/// `Enabled` is `stale-if-error=∞` (always serve stale, unbounded retention),
/// `Disabled` is `stale-if-error=0` (never serve stale), and `For(d)` is
/// `stale-if-error=d` (serve stale only while its staleness is provably `≤ d`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StaleIfError {
    /// Do not serve stale data on error - propagate the error to the client.
    #[default]
    Disabled,
    /// Serve expired data if the upstream source returns an error, with no upper
    /// bound on the entry's age — and so no derived retention that could evict it.
    Enabled,
    /// Serve expired data on error only while the entry's staleness past
    /// `caching_ttl` is provably at most this duration; beyond it, propagate the
    /// error. A finite window, so retention stays bounded.
    For(Duration),
}

impl StaleIfError {
    /// Whether an expired entry may ever be served when the origin fails, and so
    /// whether the read path must keep the expired batches around to fall back to.
    /// Only `Disabled` never serves stale.
    #[must_use]
    pub fn serves_stale_on_error(self) -> bool {
        !matches!(self, StaleIfError::Disabled)
    }

    /// Whether an entry with the given staleness (past `caching_ttl`) may be served
    /// on an origin error.
    ///
    /// `None` staleness means the entry's age is unknown — a missing or null
    /// `_fetched_at`. `For(d)` fails closed on that (cannot prove `≤ d`), while
    /// `Enabled` serves regardless because it has no bound to check.
    #[must_use]
    pub fn within_error_window(self, staleness: Option<Duration>) -> bool {
        match self {
            StaleIfError::Disabled => false,
            StaleIfError::Enabled => true,
            StaleIfError::For(d) => matches!(staleness, Some(s) if s <= d),
        }
    }

    /// The window beyond `caching_ttl` that retention must keep an entry for, so a
    /// finite `stale-if-error` fallback is not evicted before it can be served.
    ///
    /// `None` means no finite cutoff at all — `Enabled`'s unbounded retention, the
    /// one case with no deadline. Every other variant returns `Some`, a concrete
    /// grace of at least zero: `Disabled` keeps only the stale-while-revalidate
    /// grace (zero when unset), and `For(d)` keeps the larger of `d` and that
    /// grace. The `Some`/`None` split is load-bearing — `expiry_cutoff` reads
    /// `None` as "never expires", so `Disabled` must not collapse to it when SWR
    /// is unset, or the default caching cache would stop evicting.
    #[must_use]
    pub fn error_retention_window(self, swr: Option<Duration>) -> Option<Duration> {
        match self {
            StaleIfError::Disabled => Some(swr.unwrap_or_default()),
            StaleIfError::For(d) => Some(d.max(swr.unwrap_or_default())),
            StaleIfError::Enabled => None,
        }
    }
}

impl Display for StaleIfError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StaleIfError::Disabled => write!(f, "disabled"),
            StaleIfError::Enabled => write!(f, "enabled"),
            // Round-trips through `fundu::parse_duration`, so a `Display`ed value
            // re-parses to the same `For`. Whole seconds read naturally; a
            // sub-second window keeps full precision as nanoseconds.
            StaleIfError::For(d) if d.subsec_nanos() == 0 => write!(f, "{}s", d.as_secs()),
            StaleIfError::For(d) => write!(f, "{}ns", d.as_nanos()),
        }
    }
}

// ── Acceleration struct ───────────────────────────────────────────────────────

/// Why snapshots are neither created nor restored for an acceleration that
/// [uses a Cayenne datalake tier](Acceleration::uses_cayenne_datalake), worded as the
/// cause that follows a log line's consequence.
pub const CAYENNE_DATALAKE_SNAPSHOT_REASON: &str = "it uses a Cayenne datalake tier, which snapshots do not cover: a snapshot refers to datalake files that the instance that created it later deletes, and a copy restored from it would share that instance's datalake, where each instance's cleanup deletes the other's files. See: https://spiceai.org/docs/components/data-accelerators/cayenne";

#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq)]
pub struct Acceleration {
    pub enabled: bool,

    pub mode: Mode,

    pub engine: Engine,

    pub refresh_mode: Option<RefreshMode>,

    pub refresh_on_startup: RefreshOnStartup,

    pub refresh_check_interval: Option<Duration>,

    pub caching_ttl: Option<Duration>,

    pub caching_stale_while_revalidate_ttl: Option<Duration>,

    pub caching_stale_if_error: StaleIfError,

    /// Byte budget for a `refresh_mode: caching` accelerator, from
    /// `caching_max_size`. `None` is no byte budget: what remains is expiry by
    /// `caching_ttl` — and with `caching_stale_if_error: enabled` not even that,
    /// since expired entries are deliberately kept as fallback for a failing
    /// origin, leaving nothing to bound the acceleration.
    ///
    /// The budget measures the payload each entry holds — its text and
    /// fixed-width columns — not bytes on disk, which the engine's own indexes
    /// and compression decide. Two things it does not charge for: a response's
    /// header map, whose size no expression here can measure, and any other
    /// column of a type that cannot be weighed, which is warned about by name at
    /// load. An origin sending unusually large headers therefore holds bytes
    /// outside this ceiling.
    pub caching_max_size: Option<u64>,

    /// Row budget for a `refresh_mode: caching` accelerator, from
    /// `caching_max_items`. `None` is no row budget; see [`Self::caching_max_size`]
    /// for what is left bounding the acceleration.
    pub caching_max_items: Option<u64>,

    pub refresh_cron: Option<Arc<str>>,

    pub refresh_sql: Option<String>,

    pub refresh_data_window: Option<String>,

    pub refresh_append_overlap: Option<Duration>,

    pub refresh_retry_enabled: bool,

    pub refresh_retry_max_attempts: Option<usize>,

    pub refresh_jitter_enabled: bool,

    pub refresh_jitter_max: Option<Duration>,

    pub params: HashMap<String, String>,

    pub retention_period: Option<String>,

    pub retention_sql: Option<String>,

    pub retention_check_interval: Option<String>,

    pub retention_check_enabled: bool,

    pub on_zero_results: ZeroResultsAction,

    pub indexes: HashMap<ColumnReference, IndexType>,

    pub primary_key: Option<ColumnReference>,

    pub on_conflict: HashMap<ColumnReference, OnConflictBehavior>,

    pub maintained_aggregates: spicepod_acceleration::MaintainedAggregates,

    pub write_mode: spicepod_acceleration::WriteMode,

    pub storage_profile: StorageProfile,

    pub disable_federation: bool,

    pub partition_by: Vec<PartitionedBy>,

    pub snapshot_behavior: SnapshotBehavior,

    pub snapshots_trigger: Option<SnapshotsTrigger>,

    pub snapshots_trigger_threshold: Option<String>,

    pub snapshots_compaction: SnapshotsCompaction,

    pub snapshots_creation_policy: SnapshotsCreationPolicy,

    /// Whether this registration may rebuild the existing acceleration for changed
    /// settings. Runtime state set for a single registration, never configured; see
    /// [`SettingsRebuild`].
    pub settings_rebuild: SettingsRebuild,
}

/// What durable write-back has to deliver on, given a primary key's columns.
#[derive(Debug, PartialEq, Eq)]
pub enum DurableWriteBackKey<'a> {
    /// Exactly one column: the shape the delivery worker can build its filter from.
    Single(&'a str),
    /// No primary key at all.
    Undeclared,
    /// More than one column.
    Composite(&'a [String]),
}

/// Classify a primary key's columns for durable write-back.
///
/// The delivery worker turns each batch of claimed markers into a `pk IN (...)`
/// filter over ONE column, so anything but exactly one column leaves it with
/// nothing to deliver with — and a dataset in that state accepts writes, marks
/// them, and never delivers any of them.
///
/// Both sides of that rule classify through here: the registration preflight over
/// the key the Spicepod declares, and the delivery worker over the key the
/// accelerator resolved. Sharing the classifier is what stops the rule holding in
/// one and not the other.
#[must_use]
pub fn classify_durable_write_back_key(columns: &[String]) -> DurableWriteBackKey<'_> {
    match columns {
        [single] => DurableWriteBackKey::Single(single.as_str()),
        [] => DurableWriteBackKey::Undeclared,
        composite => DurableWriteBackKey::Composite(composite),
    }
}

impl Acceleration {
    /// Whether this is a Cayenne acceleration with a datalake (cold object-store) tier.
    ///
    /// Snapshots do not cover the datalake tier. A snapshot's metastore slice refers to
    /// datalake files by URL, the instance that owns the datalake deletes the files it
    /// supersedes, and a copy restored from the snapshot inherits the owner's table id —
    /// and with it the same datalake prefix, whose cleanup each instance runs against its
    /// own file list, deleting the other's files. Snapshot creation and bootstrap are
    /// therefore skipped for these accelerations.
    /// See [`CAYENNE_DATALAKE_SNAPSHOT_REASON`] for the wording that explains it.
    #[must_use]
    pub fn uses_cayenne_datalake(&self) -> bool {
        self.engine == Engine::Cayenne && self.cayenne_datalake_location().is_some()
    }

    /// The `cayenne_datalake_location` parameter, trimmed, when it is set. A non-empty
    /// location is what enables a Cayenne acceleration's datalake tier.
    #[must_use]
    pub fn cayenne_datalake_location(&self) -> Option<&str> {
        self.params
            .get("cayenne_datalake_location")
            .map(|location| location.trim())
            .filter(|location| !location.is_empty())
    }

    /// Whether an existing acceleration whose stored table was built with settings it
    /// cannot adopt in place — a different primary key or partitioning, for example — may
    /// be rebuilt from the source with the current settings, rather than kept with the
    /// settings it was built with, judged from the storage and refresh modes alone. A
    /// source's own answer also depends on its connector:
    /// [`crate::acceleration_source::rebuilds_on_settings_change`].
    ///
    /// `refresh_mode` is the mode the dataset runs with
    /// ([`crate::acceleration_source::resolved_refresh_mode`]), not the raw field.
    ///
    /// Only `refresh_mode: full`, in a storage mode that keeps a table across restarts
    /// (`file` or `file_update`), with `write_mode: write_through`, qualifies: every full
    /// refresh rewrites every row from the source, and every acknowledged write is in the
    /// source too, so dropping the stored rows loses nothing a reload does not bring back.
    /// Every other refresh mode can hold rows a reload would not bring back — an append
    /// window, or a change stream that resumes from a position recorded outside the table
    /// and so never re-delivers what was dropped — as can `write_mode: acceleration`, whose
    /// writes never reach the source, and `write_mode: write_back`, whose writes reach it
    /// only once delivered. `mode: memory` and `mode: file_create` keep no table across a
    /// restart.
    ///
    /// A registration that cannot read its source on the acceleration's schema never
    /// rebuilds ([`SettingsRebuild::HeldUntilSourceReadable`]).
    #[must_use]
    pub fn rebuilds_on_settings_change(&self, refresh_mode: RefreshMode) -> bool {
        self.settings_rebuild == SettingsRebuild::Allowed
            && matches!(self.mode, Mode::File | Mode::FileUpdate)
            && refresh_mode == RefreshMode::Full
            && self.write_mode == spicepod_acceleration::WriteMode::WriteThrough
    }

    #[must_use]
    pub fn with_primary_key(mut self, primary_key: ColumnReference) -> Self {
        self.primary_key = Some(primary_key);
        self
    }

    #[must_use]
    pub fn with_on_conflict(
        mut self,
        on_conflict: HashMap<ColumnReference, OnConflictBehavior>,
    ) -> Self {
        self.on_conflict = on_conflict;
        self
    }

    /// Returns whether this configuration resolves to durable federated
    /// write-back: a Cayenne `write_mode: write_back` dataset that is CDC-fed
    /// (`refresh_mode: changes`).
    ///
    /// `on_conflict` plays no part: Cayenne keeps one row per primary key
    /// whatever it says, and a transactional commit records its markers from the
    /// keys it validated against that primary key. The key itself is judged at
    /// registration over the declared `primary_key`.
    ///
    /// Such a dataset marks every committed write's primary keys so a delivery
    /// worker can reconcile them to the federated source. Delivery mutates the
    /// source, so the source connector must advertise a delivery primitive that
    /// cannot lose the write; callers gate on
    /// `DataConnector::supports_durable_write_back_delivery` and reject the
    /// dataset at registration otherwise.
    ///
    /// This is the single source of truth for the condition: both the
    /// registration gate and the Cayenne provider that turns the marking on
    /// call it, so the check and the behavior cannot drift apart.
    #[must_use]
    pub fn resolves_to_durable_write_back(&self) -> bool {
        self.write_mode == spicepod_acceleration::WriteMode::WriteBack
            && self.durable_write_back_gaps().iter().all(Option::is_none)
    }

    /// Each durable-write-back prerequisite this acceleration fails, named as the
    /// setting that would satisfy it.
    ///
    /// One list serves both the predicate and the refusal message, so "durable"
    /// cannot come to mean one thing to the check and another to what the user is
    /// told to add. Naming the settings only — the sentence around them belongs to
    /// the error that renders it.
    fn durable_write_back_gaps(&self) -> [Option<&'static str>; 2] {
        [
            (self.engine != Engine::Cayenne).then_some("acceleration.engine: cayenne"),
            (self.refresh_mode != Some(RefreshMode::Changes))
                .then_some("acceleration.refresh_mode: changes"),
        ]
    }

    /// The durable-write-back prerequisites this acceleration does not meet, named
    /// as the settings a user would add, or `None` when it asks for no write-back
    /// or already meets them.
    ///
    /// `write_back` selects the write-back write mode on its own, but only a
    /// configuration meeting these records markers and runs a delivery worker. One
    /// that asks for write-back without them has no path to the source at all, so
    /// it must be refused rather than loaded and then refuse every write.
    #[must_use]
    pub fn unmet_durable_write_back_prerequisites(&self) -> Option<Vec<&'static str>> {
        if self.write_mode != spicepod_acceleration::WriteMode::WriteBack {
            return None;
        }
        let missing: Vec<&'static str> = self
            .durable_write_back_gaps()
            .into_iter()
            .flatten()
            .collect();
        (!missing.is_empty()).then_some(missing)
    }

    /// The primary key durable write-back can deliver this acceleration on.
    ///
    /// Classifies the key the Spicepod *declares*. Inference cannot stand in for a
    /// declaration here: it runs after the dataset has been accepted, so a key it
    /// supplies — or fails to — cannot decide whether the dataset may be accepted
    /// at all, and a composite key it adds would arrive behind the refusal.
    #[must_use]
    pub fn durable_write_back_primary_key(&self) -> DurableWriteBackKey<'_> {
        match &self.primary_key {
            Some(primary_key) => classify_durable_write_back_key(&primary_key.columns),
            None => DurableWriteBackKey::Undeclared,
        }
    }

    // ── Constraints methods ───────────────────────────────────────────────────

    #[must_use]
    pub fn hashmap_to_option_string<K, V>(map: &HashMap<K, V>) -> String
    where
        K: Display,
        V: Display,
    {
        map.iter()
            .map(|(k, v)| format!("{k}:{v}"))
            .collect::<Vec<String>>()
            .join(";")
    }

    fn valid_columns(schema: &SchemaRef) -> String {
        schema
            .flattened_fields()
            .into_iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Validates that all configured index columns exist in the source schema.
    ///
    /// # Errors
    ///
    /// Returns an error if an index is configured against an empty schema or if any configured
    /// index column is missing from the source schema.
    pub fn validate_indexes(&self, schema: &SchemaRef) -> Result<(), ParseError> {
        if !self.indexes.is_empty() {
            Self::ensure_schema_populated(schema, "indexes")?;
        }
        for column in self.indexes.keys() {
            for index_column in column.iter() {
                if schema.field_with_name(index_column).is_err() {
                    return IndexColumnNotFoundSnafu {
                        index: index_column.to_string(),
                        valid_columns: Self::valid_columns(schema),
                    }
                    .fail();
                }
            }
        }

        Ok(())
    }

    /// Validates that all configured primary key columns exist in the source schema.
    ///
    /// # Errors
    ///
    /// Returns an error if a primary key is configured against an empty schema or if any
    /// configured primary key column is missing from the source schema.
    pub fn validate_primary_key(&self, schema: &SchemaRef) -> Result<(), ParseError> {
        if let Some(columns) = &self.primary_key {
            Self::ensure_schema_populated(schema, "a primary key")?;
            for column in columns.iter() {
                if schema.field_with_name(column).is_err() {
                    return PrimaryKeyColumnNotFoundSnafu {
                        invalid_column: column.to_string(),
                        valid_columns: Self::valid_columns(schema),
                    }
                    .fail();
                }
            }
        }

        Ok(())
    }

    /// A configured constraint (primary key or index) can only be validated against a schema
    /// that actually has columns. An empty schema means the source table could not be resolved
    /// (e.g. it does not exist), so report that root cause instead of a misleading
    /// "column was not found. Valid columns: " message listing no valid columns.
    fn ensure_schema_populated(schema: &SchemaRef, constraint: &str) -> Result<(), ParseError> {
        if schema.fields().is_empty() {
            return AcceleratedSchemaEmptySnafu {
                constraint: constraint.to_string(),
            }
            .fail();
        }
        Ok(())
    }

    #[expect(clippy::needless_pass_by_value)]
    /// Builds `DataFusion` table constraints from configured indexes and primary keys.
    ///
    /// # Errors
    ///
    /// This method preserves a `Result`-based API for callers but does not currently return an
    /// error.
    pub fn table_constraints(&self, schema: SchemaRef) -> Result<Option<Constraints>, ParseError> {
        if self.indexes.is_empty() && self.primary_key.is_none() {
            tracing::trace!(
                "No indexes or primary key identified for accelerator table constraints",
            );
            return Ok(None);
        }

        tracing::trace!("Primary key definition: {:?}", self.primary_key);
        tracing::trace!("Indexes: {:?}", self.indexes);

        let mut table_constraints: Vec<Constraint> = Vec::new();

        for (column, index_type) in &self.indexes {
            match index_type {
                IndexType::Enabled => {}
                IndexType::Unique => {
                    let index_indices: Vec<usize> = column
                        .iter()
                        .filter_map(|c| schema.index_of(c).ok())
                        .collect();
                    let tc = Constraint::Unique(index_indices);

                    table_constraints.push(tc);
                }
            }
        }

        if let Some(primary_key) = &self.primary_key {
            let pk_indices: Vec<usize> = primary_key
                .iter()
                .filter_map(|c| schema.index_of(c).ok())
                .collect();
            let tc = Constraint::PrimaryKey(pk_indices);

            table_constraints.push(tc);
        }

        tracing::trace!("Table constraints: {table_constraints:?}");

        Ok(Some(Constraints::new_unverified(table_constraints)))
    }

    // ── On-conflict methods ───────────────────────────────────────────────────

    fn on_conflict_targets(&self) -> Vec<ColumnReference> {
        let mut on_conflict_targets: Vec<ColumnReference> = Vec::new();
        for (column, index_type) in &self.indexes {
            if *index_type == IndexType::Unique {
                on_conflict_targets.push(column.clone());
            }
        }
        if let Some(primary_key) = &self.primary_key {
            on_conflict_targets.push(primary_key.clone());
        }

        on_conflict_targets
    }

    /// Returns the conflict behavior implied by the configured unique constraints and primary key.
    ///
    /// # Errors
    ///
    /// Returns an error when the configured `on_conflict` targets do not match the available
    /// primary key and unique-index targets.
    pub fn on_conflict(&self) -> Result<Option<OnConflict>, ParseError> {
        let on_conflict_all_targets = self.on_conflict_targets();

        if self.on_conflict.len() > 1 && on_conflict_all_targets.len() != self.on_conflict.len() {
            return OnConflictTargetMismatchSnafu {
                extra_detail: format!(
                    "The number of column references gathered from primary key/unique indexes ({}) does not match the number of on_conflict targets ({})",
                    on_conflict_all_targets.len(),
                    self.on_conflict.len()
                ),
            }
            .fail();
        }

        if self.on_conflict.len() > 1
            && !self
                .on_conflict
                .iter()
                .all(|c| *c.1 == OnConflictBehavior::Drop)
        {
            return OnConflictTargetMismatchSnafu {
                extra_detail: String::new(),
            }
            .fail();
        } else if self.on_conflict.len() > 1 {
            return Ok(Some(OnConflict::DoNothingAll));
        }

        let Some(on_conflict) = self.on_conflict.iter().next() else {
            return Ok(None);
        };

        match on_conflict.1 {
            OnConflictBehavior::Drop => Ok(Some(OnConflict::DoNothing(on_conflict.0.clone()))),
            OnConflictBehavior::Upsert(_options) => {
                Ok(Some(OnConflict::Upsert(on_conflict.0.clone())))
            }
        }
    }

    /// Whether a refresh keeps the newest version of each key by the dataset's
    /// `time_column` rather than the last to arrive: a Cayenne acceleration with a
    /// time column, refreshed `full` or `append` (#14576). A change stream applies
    /// changes in order. The refresh still keeps the last arrival when its table has
    /// no primary key, its key holds the time column, or the rows it reads lack it.
    #[must_use]
    pub fn orders_versions_by_time(
        &self,
        time_column: Option<&str>,
        refresh_mode: RefreshMode,
    ) -> bool {
        self.engine == Engine::Cayenne
            && time_column.is_some()
            && matches!(refresh_mode, RefreshMode::Full | RefreshMode::Append)
    }

    /// Returns the `UpsertOptions` if the `on_conflict` behavior is `Upsert`.
    /// Returns `UpsertOptions::default()` if no `on_conflict` is set.
    #[must_use]
    pub fn upsert_options(&self) -> UpsertOptions {
        self.on_conflict
            .values()
            .find_map(|behavior| {
                if let OnConflictBehavior::Upsert(options) = behavior {
                    Some(options.clone())
                } else {
                    None
                }
            })
            .unwrap_or_default()
    }
}

impl TryFrom<spicepod_acceleration::Acceleration> for Acceleration {
    type Error = ParseError;

    fn try_from(
        acceleration: spicepod_acceleration::Acceleration,
    ) -> std::result::Result<Self, Self::Error> {
        let try_parse_column_reference = |column: &str| {
            util::column_reference::parse(column)
                .map(ColumnReference::new)
                .map_err(|e| ParseError::UnableToParseColumnReference {
                    column_ref: column.to_string(),
                    source: e,
                })
        };

        let try_parse_duration = |field: &str, duration: Option<String>| {
            let Some(duration) = duration else {
                return Ok(None);
            };
            fundu::parse_duration(&duration).map(Some).map_err(|e| {
                ParseError::UnableToParseFieldAsDuration {
                    source: e,
                    field: field.into(),
                }
            })
        };

        let primary_key = match acceleration.primary_key {
            Some(pk) => Some(try_parse_column_reference(pk.as_str())?),
            None => None,
        };

        let mut indexes = HashMap::new();
        for (k, v) in acceleration.indexes {
            indexes.insert(try_parse_column_reference(k.as_str())?, IndexType::from(v));
        }

        let mut on_conflict = HashMap::new();
        for (k, v) in acceleration.on_conflict {
            on_conflict.insert(
                try_parse_column_reference(k.as_str())?,
                OnConflictBehavior::from(v),
            );
        }

        let mut params = acceleration.params.clone();

        let engine_str = acceleration
            .engine
            .as_deref()
            .unwrap_or(spicepod_acceleration::DEFAULT_ENGINE);
        let engine = Engine::try_from(engine_str).map_err(|err| match err {
            crate::Error::AcceleratorEngineRemoved { name } => {
                ParseError::AcceleratorEngineRemoved { name }
            }
            crate::Error::AcceleratorEngineNotAvailable { .. } => {
                ParseError::AcceleratorEngineNotAvailable {
                    name: engine_str.to_string(),
                }
            }
        })?;

        if matches!(
            acceleration.snapshots_reset_expiry_on_load,
            spicepod_acceleration::SnapshotsResetExpiryOnLoad::Enabled
        ) {
            tracing::warn!(
                "Resetting expiry on load is not supported by the `{engine}` acceleration engine. Ignoring snapshots_reset_expiry_on_load."
            );
        }

        let disable_federation = parse_is_query_federation_disabled(&mut params)?;

        let caching_ttl = parse_caching_ttl(&mut params)?;
        let caching_stale_while_revalidate_ttl =
            parse_caching_stale_while_revalidate_ttl(&mut params)?;
        let caching_stale_if_error = parse_caching_stale_if_error(&mut params)?;
        ensure_caching_windows_fit(
            caching_ttl,
            caching_stale_while_revalidate_ttl,
            caching_stale_if_error,
        )?;
        let caching_max_size = parse_caching_max_size(&mut params)?;
        let caching_max_items = parse_caching_max_items(&mut params)?;

        let refresh_check_interval = try_parse_duration(
            "refresh_check_interval",
            acceleration.refresh_check_interval,
        )?;

        let refresh_cron = acceleration.refresh_cron.map(Into::into);
        if refresh_cron.is_some() && refresh_check_interval.is_some() {
            return Err(ParseError::MultipleRefreshExpressionSpecified);
        }

        let refresh_jitter_max =
            try_parse_duration("refresh_jitter_max", acceleration.refresh_jitter_max)?;

        Ok(Acceleration {
            enabled: acceleration.enabled,
            mode: Mode::from(acceleration.mode),
            engine,
            refresh_mode: acceleration.refresh_mode.map(RefreshMode::from),
            refresh_on_startup: RefreshOnStartup::from(acceleration.refresh_on_startup),
            refresh_check_interval,
            caching_ttl,
            caching_stale_while_revalidate_ttl,
            caching_stale_if_error,
            caching_max_size,
            caching_max_items,
            refresh_cron,
            refresh_sql: acceleration.refresh_sql,
            refresh_data_window: acceleration.refresh_data_window,
            refresh_append_overlap: try_parse_duration(
                "refresh_append_overlap",
                acceleration.refresh_append_overlap,
            )?,
            refresh_retry_enabled: acceleration.refresh_retry_enabled,
            refresh_retry_max_attempts: acceleration.refresh_retry_max_attempts,
            refresh_jitter_max,
            refresh_jitter_enabled: acceleration.refresh_jitter_enabled,
            params: params
                .as_ref()
                .map(Params::as_string_map)
                .unwrap_or_default(),
            retention_period: acceleration.retention_period,
            retention_sql: acceleration.retention_sql,
            retention_check_interval: acceleration.retention_check_interval,
            retention_check_enabled: acceleration.retention_check_enabled,
            disable_federation,
            on_zero_results: ZeroResultsAction::from(acceleration.on_zero_results),
            indexes,
            primary_key,
            on_conflict,
            maintained_aggregates: acceleration.maintained_aggregates,
            write_mode: acceleration.write_mode,
            storage_profile: StorageProfile::from(acceleration.storage_profile),
            partition_by: acceleration.partition_by,
            snapshot_behavior: SnapshotBehavior::disabled(),
            snapshots_trigger: acceleration.snapshots_trigger,
            snapshots_trigger_threshold: acceleration.snapshots_trigger_threshold,
            snapshots_compaction: acceleration.snapshots_compaction,
            snapshots_creation_policy: acceleration.snapshots_creation_policy,
            settings_rebuild: SettingsRebuild::default(),
        })
    }
}

impl Default for Acceleration {
    fn default() -> Self {
        Self {
            enabled: true,
            mode: Mode::Memory,
            engine: Engine::default(),
            refresh_mode: None,
            refresh_check_interval: None,
            caching_ttl: None,
            caching_stale_while_revalidate_ttl: None,
            caching_stale_if_error: StaleIfError::default(),
            caching_max_size: None,
            caching_max_items: None,
            refresh_cron: None,
            refresh_sql: None,
            refresh_data_window: None,
            refresh_append_overlap: None,
            refresh_retry_enabled: true,
            refresh_retry_max_attempts: None,
            refresh_jitter_enabled: false,
            refresh_jitter_max: None,
            params: HashMap::default(),
            retention_period: None,
            retention_sql: None,
            retention_check_interval: None,
            retention_check_enabled: false,
            on_zero_results: ZeroResultsAction::ReturnEmpty,
            indexes: HashMap::default(),
            primary_key: None,
            on_conflict: HashMap::default(),
            maintained_aggregates: spicepod_acceleration::MaintainedAggregates::default(),
            write_mode: spicepod_acceleration::WriteMode::default(),
            storage_profile: StorageProfile::default(),
            disable_federation: false,
            refresh_on_startup: RefreshOnStartup::default(),
            partition_by: vec![],
            snapshot_behavior: SnapshotBehavior::Disabled,
            snapshots_trigger: None,
            snapshots_trigger_threshold: None,
            snapshots_compaction: SnapshotsCompaction::Disabled,
            snapshots_creation_policy: SnapshotsCreationPolicy::default(),
            settings_rebuild: SettingsRebuild::default(),
        }
    }
}

// ── Private parse helpers ─────────────────────────────────────────────────────

/// Returns true if the `query_federation` parameter is set to "disabled".
fn parse_is_query_federation_disabled(params: &mut Option<Params>) -> Result<bool, ParseError> {
    if let Some(params) = params
        && let Some(value) = params.data.remove("query_federation")
    {
        match value {
            spicepod::param::ParamValue::String(s) if s == "enabled" => return Ok(false),
            spicepod::param::ParamValue::String(s) if s == "disabled" => return Ok(true),
            _ => {
                return Err(ParseError::InvalidAccelerationConfiguration {
                    detail: format!(
                        "Invalid 'query_federation' param value: {value:?}. Expected 'enabled' or 'disabled'."
                    ),
                });
            }
        }
    }
    Ok(false)
}

/// Parse the caching-mode entry TTL, accepted under either of its two names.
///
/// `caching_item_ttl` spells the suffix the runtime's other caches use
/// (`item_ttl` on the SQL-results, search-results and embeddings caches);
/// `caching_ttl` is the name this parameter shipped under. Both are read so
/// neither spelling is silently ignored, and setting both to different values
/// is an error rather than a coin flip.
fn parse_caching_ttl(params: &mut Option<Params>) -> Result<Option<Duration>, ParseError> {
    // Both are removed unconditionally: leaving one behind would let it read
    // as an unrecognised parameter later.
    let ttl = parse_duration_param(params, "caching_ttl")?;
    let item_ttl = parse_duration_param(params, "caching_item_ttl")?;

    match (ttl, item_ttl) {
        (Some(ttl), Some(item_ttl)) if ttl != item_ttl => {
            Err(ParseError::InvalidAccelerationConfiguration {
                detail: format!(
                    "Conflicting cache TTLs: 'caching_ttl' is {ttl:?} but 'caching_item_ttl' is {item_ttl:?}. They name the same setting — set only one."
                ),
            })
        }
        (Some(ttl), _) => Ok(Some(ttl)),
        (None, item_ttl) => Ok(item_ttl),
    }
}

/// Parse `caching_max_size`, the byte budget a caching accelerator's stored
/// rows may occupy, e.g. `512MiB`.
fn parse_caching_max_size(params: &mut Option<Params>) -> Result<Option<u64>, ParseError> {
    let Some(params) = params else {
        return Ok(None);
    };
    let Some(value) = params.data.remove("caching_max_size") else {
        return Ok(None);
    };
    match &value {
        // A plain YAML integer is a byte count, so `caching_max_size: 1048576`
        // means the same as `'1048576'` rather than being rejected.
        spicepod::param::ParamValue::Int(n) => {
            u64::try_from(*n)
                .map(Some)
                .map_err(|_| ParseError::InvalidAccelerationConfiguration {
                    detail: format!(
                        "Invalid 'caching_max_size' value: {n}. Expected a byte size such as '256MiB' or '1GB'."
                    ),
                })
        }
        spicepod::param::ParamValue::String(s) => {
            // Refuse an unparseable budget rather than falling back to
            // unbounded: this parameter is the bound, and a silent default
            // would leave an operator believing a limit they set is in force.
            let bytes = byte_unit::Byte::parse_str(s, true).map_err(|e| {
                ParseError::InvalidAccelerationConfiguration {
                    detail: format!(
                        "Invalid 'caching_max_size' value: '{s}' ({e}). Expected a byte size such as '256MiB' or '1GB'."
                    ),
                }
            })?;
            Ok(Some(bytes.as_u64()))
        }
        _ => Err(ParseError::InvalidAccelerationConfiguration {
            detail: format!(
                "Invalid 'caching_max_size' param value: {value:?}. Expected a byte size such as '256MiB' or '1GB'."
            ),
        }),
    }
}

/// Parse `caching_max_items`, the number of rows a caching accelerator may
/// keep.
fn parse_caching_max_items(params: &mut Option<Params>) -> Result<Option<u64>, ParseError> {
    let Some(params) = params else {
        return Ok(None);
    };
    let Some(value) = params.data.remove("caching_max_items") else {
        return Ok(None);
    };
    let detail = || {
        format!(
            "Invalid 'caching_max_items' param value: {value:?}. Expected a whole number of rows, such as '10000'."
        )
    };
    match &value {
        spicepod::param::ParamValue::String(s) => s
            .trim()
            .parse::<u64>()
            .map(Some)
            .map_err(|_| ParseError::InvalidAccelerationConfiguration { detail: detail() }),
        spicepod::param::ParamValue::Int(n) => u64::try_from(*n)
            .map(Some)
            .map_err(|_| ParseError::InvalidAccelerationConfiguration { detail: detail() }),
        _ => Err(ParseError::InvalidAccelerationConfiguration { detail: detail() }),
    }
}

/// Parse `caching_stale_while_revalidate_ttl` duration from params for caching mode.
fn parse_caching_stale_while_revalidate_ttl(
    params: &mut Option<Params>,
) -> Result<Option<Duration>, ParseError> {
    parse_duration_param(params, "caching_stale_while_revalidate_ttl")
}

/// Parse `caching_stale_if_error` from params for caching mode.
///
/// Accepts (RFC 5861 `stale-if-error`):
/// - `enabled` → `Enabled` (∞ — always serve stale, unbounded retention),
/// - `disabled` → `Disabled` (0 — never serve stale),
/// - a duration such as `600s` or `10m` → `For(d)` (serve stale only while its
///   staleness is at most `d`); `0` normalizes to `Disabled`.
///
/// The two keywords match case-insensitively. A duration is handed to `fundu`
/// as written, the way `caching_ttl` and the other duration params are, because
/// its units are case-sensitive: `Ms` is microseconds and `ms` milliseconds.
///
/// `infinity`/`inf` is deliberately not an alias — use `enabled`. Booleans
/// (`true`/`false` strings, or a YAML bool) are rejected: the setting names a
/// behavior, not a switch.
fn parse_caching_stale_if_error(params: &mut Option<Params>) -> Result<StaleIfError, ParseError> {
    let Some(params) = params else {
        return Ok(StaleIfError::default());
    };
    let Some(value) = params.data.remove("caching_stale_if_error") else {
        return Ok(StaleIfError::default());
    };
    match value {
        spicepod::param::ParamValue::String(s) => match s.to_lowercase().as_str() {
            "enabled" => Ok(StaleIfError::Enabled),
            "disabled" => Ok(StaleIfError::Disabled),
            _ => {
                let invalid = || ParseError::InvalidAccelerationConfiguration {
                    detail: format!(
                        "Invalid 'caching_stale_if_error' value: '{s}'. Expected a duration such as '600s', or 'enabled'/'disabled'."
                    ),
                };
                // `s` as written, not the lowercased match key: `fundu`'s time
                // units are case-sensitive.
                match fundu::parse_duration(&s) {
                    // A zero window can never serve stale, so it is exactly
                    // `Disabled` — normalized here to avoid a `staleness <= 0`
                    // boundary case.
                    Ok(d) if d.is_zero() => Ok(StaleIfError::Disabled),
                    // `fundu` accepts `inf`/`infinity` as a saturated
                    // `Duration::MAX`. That is not a finite window, and infinity
                    // is deliberately not an alias for `enabled` (decision 3), so
                    // reject it rather than store a ~584-billion-year window.
                    Ok(d) if d == Duration::MAX => Err(invalid()),
                    Ok(d) => Ok(StaleIfError::For(d)),
                    Err(_) => Err(invalid()),
                }
            }
        },
        _ => Err(ParseError::InvalidAccelerationConfiguration {
            detail: format!(
                "Invalid 'caching_stale_if_error' param value: {value:?}. Expected a duration such as '600s', or 'enabled'/'disabled'."
            ),
        }),
    }
}

/// Reject caching windows whose eviction deadline does not fit a `Duration`.
///
/// The retention paths compute the deadline as `caching_ttl` plus the longer of
/// a finite `caching_stale_if_error` and `caching_stale_while_revalidate_ttl`.
/// `fundu` saturates an oversized duration at `Duration::MAX` rather than
/// failing, so without this check such a value parses and the addition panics
/// while the dataset loads. `enabled` derives no deadline and has nothing to
/// overflow.
fn ensure_caching_windows_fit(
    caching_ttl: Option<Duration>,
    caching_stale_while_revalidate_ttl: Option<Duration>,
    caching_stale_if_error: StaleIfError,
) -> Result<(), ParseError> {
    let Some(window) =
        caching_stale_if_error.error_retention_window(caching_stale_while_revalidate_ttl)
    else {
        return Ok(());
    };
    let ttl = caching_ttl.unwrap_or(DEFAULT_CACHING_TTL);
    if ttl.checked_add(window).is_some() {
        return Ok(());
    }
    Err(ParseError::InvalidAccelerationConfiguration {
        detail: format!(
            "Invalid caching windows: 'caching_ttl' ({ttl:?}) plus the longer of 'caching_stale_if_error' and 'caching_stale_while_revalidate_ttl' ({window:?}) exceeds the longest supported duration. Lower one of them so the sum fits."
        ),
    })
}

/// Helper to parse a duration parameter from params.
fn parse_duration_param(
    params: &mut Option<Params>,
    param_name: &str,
) -> Result<Option<Duration>, ParseError> {
    let Some(params) = params else {
        return Ok(None);
    };
    let Some(value) = params.data.remove(param_name) else {
        return Ok(None);
    };
    match value {
        spicepod::param::ParamValue::String(s) => {
            fundu::parse_duration(&s).map(Some).map_err(|e| {
                ParseError::UnableToParseFieldAsDuration {
                    source: e,
                    field: param_name.into(),
                }
            })
        }
        _ => Err(ParseError::InvalidAccelerationConfiguration {
            detail: format!(
                "Invalid '{param_name}' param value: {value:?}. Expected a duration string."
            ),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use spicepod::param::ParamValue;
    use std::sync::Arc;

    fn slot_dataset(acceleration: &serde_json::Value) -> spicepod::component::dataset::Dataset {
        serde_json::from_value(serde_json::json!({
            "from": "postgres:public.orders",
            "name": "orders",
            "params": { "pg_replication_slot": "orders_slot" },
            "acceleration": acceleration,
        }))
        .expect("parse the dataset")
    }

    /// A secret store holding `PG_SLOT = orders_slot`, registered as `env`.
    struct SlotStore;

    #[async_trait::async_trait]
    impl runtime_secrets::SecretStore for SlotStore {
        async fn get_secret(
            &self,
            key: &str,
        ) -> runtime_secrets::AnyErrorResult<Option<secrecy::SecretString>> {
            Ok((key == "PG_SLOT").then(|| secrecy::SecretString::from("orders_slot")))
        }
    }

    fn slot_secrets() -> Arc<tokio::sync::RwLock<runtime_secrets::Secrets>> {
        let mut secrets = runtime_secrets::Secrets::new();
        secrets.register_store("env", Arc::new(SlotStore));
        Arc::new(tokio::sync::RwLock::new(secrets))
    }

    /// Only a dataset the object-native Cayenne metastore holds is grouped
    /// on its replication slot: a unit waiting for any other would never open.
    #[tokio::test]
    async fn only_an_object_native_cayenne_dataset_shares_its_slot_consumer() {
        let cases = [
            (serde_json::json!({ "enabled": true, "mode": "file" }), true),
            (
                serde_json::json!({ "enabled": true, "engine": "cayenne", "mode": "file_create" }),
                true,
            ),
            (
                serde_json::json!({ "enabled": true, "engine": "cayenne", "mode": "memory" }),
                false,
            ),
            (
                serde_json::json!({ "enabled": true, "engine": "arrow", "mode": "file" }),
                false,
            ),
            (
                serde_json::json!({ "enabled": false, "engine": "cayenne", "mode": "file" }),
                false,
            ),
            (
                serde_json::json!({ "enabled": true, "engine": "cayenne", "mode": "file", "partition_by": ["bucket(4, id)"] }),
                false,
            ),
        ];
        let secrets = slot_secrets();
        for (acceleration, grouped) in cases {
            let expected = grouped.then(|| "postgres slot orders_slot".to_string());
            assert_eq!(
                shared_change_consumer(&slot_dataset(&acceleration), &secrets)
                    .await
                    .expect("a literal slot resolves"),
                expected,
                "{acceleration}"
            );
        }
    }

    fn slot_dataset_named(name: &str, slot: &str) -> spicepod::component::dataset::Dataset {
        serde_json::from_value(serde_json::json!({
            "from": "postgres:public.orders",
            "name": name,
            "params": { "pg_replication_slot": slot },
            "acceleration": { "enabled": true, "engine": "cayenne", "mode": "file" },
        }))
        .expect("parse the dataset")
    }

    /// A literal slot and a reference that resolves to the same name are one
    /// consumer, so they form one write unit: grouping on the unresolved
    /// template would let two instances each write half of one slot.
    #[tokio::test]
    async fn a_slot_named_through_an_env_reference_shares_the_literal_slots_consumer() {
        let secrets = slot_secrets();
        let mut units = std::collections::BTreeSet::new();
        for dataset in [
            slot_dataset_named("orders", "orders_slot"),
            slot_dataset_named("orders_copy", "${ env:PG_SLOT }"),
        ] {
            let consumer = shared_change_consumer(&dataset, &secrets)
                .await
                .expect("both slots resolve");
            assert_eq!(
                consumer.as_deref(),
                Some("postgres slot orders_slot"),
                "{}",
                dataset.name
            );
            units.extend(consumer);
        }
        assert_eq!(units.len(), 1, "{units:?}");
    }

    /// A reference that does not resolve cannot be grouped, so it fails
    /// naming the dataset instead of grouping on the template.
    #[tokio::test]
    async fn an_unresolved_slot_reference_is_a_configuration_error() {
        let error = shared_change_consumer(
            &slot_dataset_named("orders_copy", "${ env:MISSING_SLOT }"),
            &slot_secrets(),
        )
        .await
        .expect_err("an unresolved reference cannot be grouped");
        let message = error.to_string();
        assert!(
            message.starts_with(
                "Failed to resolve `pg_replication_slot` of dataset 'orders_copy' (postgres), so no instance can be chosen to write the datasets on its replication slot and file-mode Cayenne accelerations will not load. Cause: Unable to resolve secret reference(s): parameter `pg_replication_slot`:"
            ),
            "{message}"
        );
        assert!(
            message.ends_with("Docs: https://spiceai.org/docs/components/secret-stores"),
            "{message}"
        );
    }

    #[test]
    fn only_a_cayenne_acceleration_with_a_datalake_location_uses_the_datalake() {
        let mut acceleration = Acceleration {
            engine: Engine::Cayenne,
            ..Acceleration::default()
        };
        assert!(
            !acceleration.uses_cayenne_datalake(),
            "no location configured"
        );

        acceleration
            .params
            .insert("cayenne_datalake_location".to_string(), "  ".to_string());
        assert!(
            !acceleration.uses_cayenne_datalake(),
            "a blank location leaves the tier disabled"
        );

        acceleration.params.insert(
            "cayenne_datalake_location".to_string(),
            "s3://lake/prefix".to_string(),
        );
        assert!(acceleration.uses_cayenne_datalake());
    }

    /// The three connectors that override `DataConnector::resolve_refresh_mode`, plus
    /// the default. Asserted directly rather than only through a caller, because a
    /// caller that classifies a pod *and* checks itself against this table would agree
    /// with a wrong table.
    #[test]
    fn unset_refresh_mode_matches_the_connector_overrides() {
        assert_eq!(
            unset_refresh_mode_for_connector("debezium"),
            RefreshMode::Changes
        );
        assert_eq!(
            unset_refresh_mode_for_connector("cdc"),
            RefreshMode::Changes
        );
        assert_eq!(
            unset_refresh_mode_for_connector("sink"),
            RefreshMode::Disabled
        );
        // Every other connector keeps the trait default.
        for connector in ["postgres", "s3", "spice.ai", "mysql", ""] {
            assert_eq!(
                unset_refresh_mode_for_connector(connector),
                RefreshMode::Full,
                "connector '{connector}' should keep the `resolve_refresh_mode` default"
            );
        }
    }

    #[test]
    fn test_parse_federation_disabled_param() {
        let params_enabled = Params::from_string_map(HashMap::from([(
            "query_federation".to_string(),
            "enabled".to_string(),
        )]));
        let is_disabled =
            parse_is_query_federation_disabled(&mut Some(params_enabled)).expect("to parse");
        assert!(!is_disabled);

        let params_disabled = Params::from_string_map(HashMap::from([(
            "query_federation".to_string(),
            "disabled".to_string(),
        )]));
        let is_disabled =
            parse_is_query_federation_disabled(&mut Some(params_disabled)).expect("to parse");
        assert!(is_disabled);

        let params_invalid = Params::from_string_map(HashMap::from([(
            "query_federation".to_string(),
            "invalid".to_string(),
        )]));
        let result_invalid = parse_is_query_federation_disabled(&mut Some(params_invalid));
        result_invalid.expect_err("should error parsing query_federation param");

        let params_missing = Params::from_string_map(HashMap::new());
        let is_disabled =
            parse_is_query_federation_disabled(&mut Some(params_missing)).expect("to parse");
        assert!(!is_disabled);
    }

    /// Parse one `caching_stale_if_error` string value in isolation.
    fn parse_sie(value: &str) -> Result<StaleIfError, ParseError> {
        let params = Params::from_string_map(HashMap::from([(
            "caching_stale_if_error".to_string(),
            value.to_string(),
        )]));
        parse_caching_stale_if_error(&mut Some(params))
    }

    #[test]
    fn test_parse_caching_stale_if_error() {
        // The two words keep their meaning (∞ and 0).
        assert_eq!(parse_sie("enabled").expect("parse"), StaleIfError::Enabled);
        assert_eq!(
            parse_sie("disabled").expect("parse"),
            StaleIfError::Disabled
        );

        // The keywords match regardless of case.
        assert_eq!(parse_sie("Enabled").expect("parse"), StaleIfError::Enabled);
        assert_eq!(
            parse_sie("DISABLED").expect("parse"),
            StaleIfError::Disabled
        );

        // Booleans are not spellings of this setting: the setting names a
        // behavior, not a switch, so `true`/`false` strings and a YAML bool
        // are rejected, and the error names the accepted forms.
        for s in ["true", "false"] {
            let err = parse_sie(s).expect_err("boolean strings are rejected");
            let msg = format!("{err}");
            assert!(msg.contains("'enabled'/'disabled'"), "{msg}");
        }
        for b in [true, false] {
            let mut params = Some(Params::from_string_map(HashMap::new()));
            if let Some(p) = params.as_mut() {
                p.data
                    .insert("caching_stale_if_error".to_string(), ParamValue::Bool(b));
            }
            let err =
                parse_caching_stale_if_error(&mut params).expect_err("a YAML boolean is rejected");
            let msg = format!("{err}");
            assert!(msg.contains("'enabled'/'disabled'"), "{msg}");
        }

        // A duration is the new form.
        assert_eq!(
            parse_sie("600s").expect("parse"),
            StaleIfError::For(Duration::from_mins(10))
        );
        assert_eq!(
            parse_sie("10m").expect("parse"),
            StaleIfError::For(Duration::from_mins(10))
        );

        // Zero normalizes to `Disabled`, so no `staleness <= 0` boundary exists.
        assert_eq!(parse_sie("0").expect("parse"), StaleIfError::Disabled);
        assert_eq!(parse_sie("0s").expect("parse"), StaleIfError::Disabled);

        // `infinity`/`inf` is not an alias for `enabled` — it must error.
        parse_sie("infinity").expect_err("infinity is not an alias");
        parse_sie("inf").expect_err("inf is not an alias");

        // Garbage errors and names the parameter and the accepted forms.
        let err = parse_sie("soon").expect_err("garbage should error");
        let msg = format!("{err}");
        assert!(msg.contains("caching_stale_if_error"), "{msg}");
        assert!(msg.contains("enabled"), "{msg}");

        // Missing parameter is the default (`Disabled`).
        assert_eq!(
            parse_caching_stale_if_error(&mut None).expect("parse"),
            StaleIfError::Disabled
        );
    }

    /// `fundu` time units are case-sensitive — `Ms` is microseconds, `ms` is
    /// milliseconds, and `M` (month) is not a unit it accepts at all. The value
    /// must reach it as written: lowercasing it first would turn a 500µs window
    /// into a 500ms one and read `1M` as one minute.
    #[test]
    fn stale_if_error_duration_units_keep_their_case() {
        assert_eq!(
            parse_sie("500Ms").expect("parse"),
            StaleIfError::For(Duration::from_micros(500))
        );
        assert_eq!(
            parse_sie("500ms").expect("parse"),
            StaleIfError::For(Duration::from_millis(500))
        );
        parse_sie("1M").expect_err("`M` is not a supported unit and must not be read as `m`");
        // The same value through the sibling duration parser `caching_ttl`
        // uses, so the two cannot disagree on what a unit means.
        let params = Params::from_string_map(HashMap::from([(
            "caching_ttl".to_string(),
            "500Ms".to_string(),
        )]));
        assert_eq!(
            parse_caching_ttl(&mut Some(params)).expect("parse"),
            Some(Duration::from_micros(500))
        );
    }

    /// `fundu` saturates an oversized duration at `Duration::MAX` instead of
    /// failing, and the retention paths add the stale window to `caching_ttl`.
    /// A window that fits on its own but not in that sum is a configuration
    /// error when the Spicepod is parsed, not a panic when the dataset loads.
    #[test]
    fn caching_windows_that_overflow_the_eviction_deadline_are_rejected() {
        // `Duration::MAX` is 18446744073709551615.999999999s; two seconds under
        // it parses as a finite window that no `caching_ttl` can be added to.
        const NEAR_MAX: &str = "18446744073709551613s";

        for (param, other) in [
            (
                "caching_stale_if_error",
                "caching_stale_while_revalidate_ttl",
            ),
            (
                "caching_stale_while_revalidate_ttl",
                "caching_stale_if_error",
            ),
        ] {
            let acceleration = spicepod_acceleration::Acceleration {
                refresh_mode: Some(spicepod_acceleration::RefreshMode::Caching),
                params: Some(Params::from_string_map(HashMap::from([(
                    param.to_string(),
                    NEAR_MAX.to_string(),
                )]))),
                ..Default::default()
            };
            let err = Acceleration::try_from(acceleration)
                .expect_err("a window that overflows `caching_ttl` + window is rejected");
            let msg = format!("{err}");
            assert!(msg.contains("caching_ttl"), "{msg}");
            assert!(msg.contains(param), "{msg}");
            assert!(msg.contains(other), "{msg}");
            assert!(!msg.contains('\n'), "{msg}");
        }

        // The check is on the sum: an explicit `caching_ttl` counts too.
        let acceleration = spicepod_acceleration::Acceleration {
            refresh_mode: Some(spicepod_acceleration::RefreshMode::Caching),
            params: Some(Params::from_string_map(HashMap::from([
                (
                    "caching_ttl".to_string(),
                    "18446744073709551600s".to_string(),
                ),
                ("caching_stale_if_error".to_string(), "1m".to_string()),
            ]))),
            ..Default::default()
        };
        Acceleration::try_from(acceleration).expect_err("`caching_ttl` + 1m overflows");

        // `enabled` derives no deadline, so it has no sum to overflow, and a
        // window that fits is accepted unchanged.
        for (value, expected) in [
            ("enabled", StaleIfError::Enabled),
            ("10m", StaleIfError::For(Duration::from_mins(10))),
        ] {
            let acceleration = spicepod_acceleration::Acceleration {
                refresh_mode: Some(spicepod_acceleration::RefreshMode::Caching),
                params: Some(Params::from_string_map(HashMap::from([(
                    "caching_stale_if_error".to_string(),
                    value.to_string(),
                )]))),
                ..Default::default()
            };
            let parsed = Acceleration::try_from(acceleration).expect("a window that fits parses");
            assert_eq!(parsed.caching_stale_if_error, expected);
        }
    }

    #[test]
    fn stale_if_error_helpers_gate_the_read_and_retention_paths() {
        let d = Duration::from_mins(1);

        // Only `Disabled` refuses to keep expired batches to fall back to.
        assert!(!StaleIfError::Disabled.serves_stale_on_error());
        assert!(StaleIfError::Enabled.serves_stale_on_error());
        assert!(StaleIfError::For(d).serves_stale_on_error());

        // `Disabled` never serves; `Enabled` always serves, even with unknown age.
        assert!(!StaleIfError::Disabled.within_error_window(Some(Duration::ZERO)));
        assert!(StaleIfError::Enabled.within_error_window(None));

        // `For(N)` serves at or inside N and refuses past it — and fails closed
        // when the staleness is unknown (missing/null `_fetched_at`).
        assert!(StaleIfError::For(d).within_error_window(Some(Duration::from_secs(59))));
        assert!(StaleIfError::For(d).within_error_window(Some(d)));
        assert!(!StaleIfError::For(d).within_error_window(Some(Duration::from_secs(61))));
        assert!(!StaleIfError::For(d).within_error_window(None));

        // Retention window: `Disabled` honors only SWR, `Enabled` has no finite
        // cutoff, `For(N)` takes the larger of N and SWR.
        let swr = Duration::from_secs(30);
        assert_eq!(
            StaleIfError::Disabled.error_retention_window(Some(swr)),
            Some(swr)
        );
        // Disabled with no SWR is a zero grace, NOT "no cutoff" — else the
        // default caching cache stops expiring (`expiry_cutoff` reads None as
        // never-expires). Only Enabled is the None case.
        assert_eq!(
            StaleIfError::Disabled.error_retention_window(None),
            Some(Duration::ZERO)
        );
        assert_eq!(
            StaleIfError::Enabled.error_retention_window(Some(swr)),
            None
        );
        assert_eq!(
            StaleIfError::For(d).error_retention_window(Some(swr)),
            Some(d)
        );
        assert_eq!(
            StaleIfError::For(swr).error_retention_window(Some(d)),
            Some(d),
            "SWR wins when it is the larger window"
        );
        assert_eq!(StaleIfError::For(d).error_retention_window(None), Some(d));
    }

    #[test]
    fn stale_if_error_display_round_trips() {
        for value in [
            StaleIfError::Disabled,
            StaleIfError::Enabled,
            StaleIfError::For(Duration::from_mins(10)),
            StaleIfError::For(Duration::from_millis(500)),
        ] {
            let rendered = value.to_string();
            assert_eq!(
                parse_sie(&rendered).expect("Display output must re-parse"),
                value,
                "round-trip failed for {rendered}"
            );
        }
    }

    #[test]
    fn caching_max_size_accepts_byte_sizes_and_refuses_anything_else() {
        for (input, expected) in [
            ("1024", 1024_u64),
            ("256MiB", 256 * 1024 * 1024),
            ("1GB", 1_000_000_000),
        ] {
            let params = Params::from_string_map(HashMap::from([(
                "caching_max_size".to_string(),
                input.to_string(),
            )]));
            let parsed = parse_caching_max_size(&mut Some(params))
                .unwrap_or_else(|e| panic!("'{input}' should parse: {e}"));
            assert_eq!(parsed, Some(expected), "for '{input}'");
        }

        // An unparseable budget must fail the dataset rather than silently
        // leaving the cache unbounded — the parameter *is* the bound.
        let params = Params::from_string_map(HashMap::from([(
            "caching_max_size".to_string(),
            "lots".to_string(),
        )]));
        let err = parse_caching_max_size(&mut Some(params)).expect_err("should error");
        assert!(
            err.to_string().contains("caching_max_size"),
            "error must name the parameter: {err}"
        );

        // A YAML integer is a byte count, not a type error.
        let mut params = Params::from_string_map(HashMap::new());
        params
            .data
            .insert("caching_max_size".to_string(), ParamValue::Int(1_048_576));
        assert_eq!(
            parse_caching_max_size(&mut Some(params)).expect("to parse"),
            Some(1_048_576)
        );

        assert_eq!(parse_caching_max_size(&mut None).expect("to parse"), None);
    }

    #[test]
    fn caching_max_items_accepts_a_row_count_and_refuses_anything_else() {
        let params = Params::from_string_map(HashMap::from([(
            "caching_max_items".to_string(),
            "10000".to_string(),
        )]));
        assert_eq!(
            parse_caching_max_items(&mut Some(params)).expect("to parse"),
            Some(10_000)
        );

        for invalid in ["-1", "1.5", "many", ""] {
            let params = Params::from_string_map(HashMap::from([(
                "caching_max_items".to_string(),
                invalid.to_string(),
            )]));
            let err = parse_caching_max_items(&mut Some(params))
                .err()
                .unwrap_or_else(|| panic!("'{invalid}' must be refused, not silently ignored"));
            assert!(
                err.to_string().contains("caching_max_items"),
                "error must name the parameter: {err}"
            );
        }

        assert_eq!(parse_caching_max_items(&mut None).expect("to parse"), None);
    }

    #[test]
    fn caching_item_ttl_is_accepted_as_the_entry_ttl() {
        // `item_ttl` is the suffix the runtime's other caches use, so both
        // spellings must reach the same setting rather than one being ignored.
        let params = Params::from_string_map(HashMap::from([(
            "caching_item_ttl".to_string(),
            "45s".to_string(),
        )]));
        assert_eq!(
            parse_caching_ttl(&mut Some(params)).expect("to parse"),
            Some(Duration::from_secs(45))
        );

        let params = Params::from_string_map(HashMap::from([(
            "caching_ttl".to_string(),
            "45s".to_string(),
        )]));
        assert_eq!(
            parse_caching_ttl(&mut Some(params)).expect("to parse"),
            Some(Duration::from_secs(45))
        );
    }

    #[test]
    fn conflicting_ttl_spellings_are_an_error_not_a_coin_flip() {
        let params = Params::from_string_map(HashMap::from([
            ("caching_ttl".to_string(), "30s".to_string()),
            ("caching_item_ttl".to_string(), "10m".to_string()),
        ]));
        let err = parse_caching_ttl(&mut Some(params)).expect_err("should error");
        let msg = err.to_string();
        assert!(
            msg.contains("caching_ttl") && msg.contains("caching_item_ttl"),
            "error must name both spellings: {msg}"
        );

        // Agreeing values are fine.
        let params = Params::from_string_map(HashMap::from([
            ("caching_ttl".to_string(), "30s".to_string()),
            ("caching_item_ttl".to_string(), "30s".to_string()),
        ]));
        assert_eq!(
            parse_caching_ttl(&mut Some(params)).expect("to parse"),
            Some(Duration::from_secs(30))
        );
    }

    #[test]
    fn an_acceleration_without_an_engine_uses_the_default_engine() {
        let parsed = Acceleration::try_from(spicepod_acceleration::Acceleration::default())
            .expect("acceleration should parse");
        assert_eq!(parsed.engine, Engine::default());
        assert_eq!(parsed.engine, Engine::Cayenne);
    }

    #[test]
    fn a_partitioned_acceleration_without_an_engine_uses_cayenne() {
        let acceleration = spicepod_acceleration::Acceleration {
            partition_by: vec![PartitionedBy {
                name: "bucket".to_string(),
                expression: "bucket(4, id)".to_string(),
            }],
            ..Default::default()
        };

        let parsed = Acceleration::try_from(acceleration).expect("acceleration should parse");
        assert_eq!(parsed.engine, Engine::Cayenne);
    }

    #[test]
    fn test_storage_profile_is_parsed_from_spicepod_acceleration() {
        let acceleration = spicepod_acceleration::Acceleration {
            storage_profile: spicepod_acceleration::StorageProfile::Ebs,
            ..Default::default()
        };

        let parsed = Acceleration::try_from(acceleration).expect("acceleration should parse");
        assert_eq!(parsed.storage_profile, StorageProfile::Ebs);
    }

    #[test]
    fn test_maintained_aggregates_are_preserved_from_spicepod_acceleration() {
        let maintained = spicepod_acceleration::MaintainedAggregate {
            group_by: vec!["customer_id".to_string()],
            aggregates: vec![spicepod_acceleration::MaintainedAggregateExpr {
                function: spicepod_acceleration::MaintainedAggregateFunction::Count,
                column: None,
            }],
            filter_sql: None,
        };
        let acceleration = spicepod_acceleration::Acceleration {
            maintained_aggregates: spicepod_acceleration::MaintainedAggregates::new(
                spicepod_acceleration::MaintainAggregates::Disabled,
                vec![maintained.clone()],
            ),
            ..Default::default()
        };

        let parsed = Acceleration::try_from(acceleration).expect("acceleration should parse");
        assert_eq!(parsed.maintained_aggregates.as_slice(), &[maintained]);
        assert!(!parsed.maintained_aggregates.is_enabled());
    }

    fn empty_schema() -> SchemaRef {
        Arc::new(Schema::empty())
    }

    fn schema_with(columns: &[&str]) -> SchemaRef {
        Arc::new(Schema::new(
            columns
                .iter()
                .map(|c| Field::new(*c, DataType::Int32, false))
                .collect::<Vec<_>>(),
        ))
    }

    fn acceleration_with_primary_key(pk: &str) -> Acceleration {
        Acceleration {
            primary_key: Some(ColumnReference::try_from(pk).expect("valid column reference")),
            ..Acceleration::default()
        }
    }

    fn acceleration_with_index(index: &str) -> Acceleration {
        let mut indexes = HashMap::new();
        indexes.insert(
            ColumnReference::try_from(index).expect("valid column reference"),
            IndexType::Enabled,
        );
        Acceleration {
            indexes,
            ..Acceleration::default()
        }
    }

    #[test]
    fn empty_schema_with_primary_key_reports_empty_schema_not_missing_column() {
        let acceleration = acceleration_with_primary_key("marker_id");
        let err = acceleration
            .validate_primary_key(&empty_schema())
            .expect_err("empty schema with a primary key must fail");

        assert!(
            matches!(err, ParseError::AcceleratedSchemaEmpty { .. }),
            "expected AcceleratedSchemaEmpty, got: {err}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("no columns") && msg.contains("does not exist"),
            "message should point at the empty schema / missing table: {msg}"
        );
        assert!(
            !msg.contains("was not found in the schema"),
            "message should not be the misleading column-not-found error: {msg}"
        );
    }

    #[test]
    fn empty_schema_with_index_reports_empty_schema_not_missing_column() {
        let acceleration = acceleration_with_index("marker_id");
        let err = acceleration
            .validate_indexes(&empty_schema())
            .expect_err("empty schema with an index must fail");

        assert!(
            matches!(err, ParseError::AcceleratedSchemaEmpty { .. }),
            "expected AcceleratedSchemaEmpty, got: {err}"
        );
    }

    #[test]
    fn empty_schema_without_constraints_is_ok() {
        let acceleration = Acceleration::default();
        acceleration
            .validate_primary_key(&empty_schema())
            .expect("no primary key configured, so an empty schema is fine");
        acceleration
            .validate_indexes(&empty_schema())
            .expect("no indexes configured, so an empty schema is fine");
    }

    #[test]
    fn populated_schema_missing_primary_key_column_keeps_column_not_found_error() {
        let acceleration = acceleration_with_primary_key("marker_id");
        let err = acceleration
            .validate_primary_key(&schema_with(&["id", "value"]))
            .expect_err("missing primary key column must fail");

        assert!(
            matches!(err, ParseError::PrimaryKeyColumnNotFound { .. }),
            "expected PrimaryKeyColumnNotFound, got: {err}"
        );
        assert!(err.to_string().contains("was not found in the schema"));
    }

    #[test]
    fn populated_schema_with_primary_key_column_is_ok() {
        let acceleration = acceleration_with_primary_key("marker_id");
        acceleration
            .validate_primary_key(&schema_with(&["marker_id", "value"]))
            .expect("primary key column present, so validation passes");
    }

    /// A column whose name contains dots is referenced the way it would be written in
    /// SQL, so the quotes are not part of the name.
    #[test]
    fn quoted_primary_key_column_resolves_to_the_schema_column() {
        let acceleration = spicepod_acceleration::Acceleration {
            primary_key: Some(r#"(time_unix_nano, "service.instance.id")"#.to_string()),
            ..Default::default()
        };
        let parsed = Acceleration::try_from(acceleration).expect("acceleration should parse");

        let schema = schema_with(&["time_unix_nano", "service.instance.id", "value"]);
        parsed
            .validate_primary_key(&schema)
            .expect("quoted primary key column present, so validation passes");

        let constraints = parsed
            .table_constraints(Arc::clone(&schema))
            .expect("constraints should build")
            .expect("a primary key was configured");
        assert_eq!(
            constraints,
            Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![1, 0])]),
            "the primary key must point at both configured columns"
        );
    }

    #[test]
    fn quoted_index_column_resolves_to_the_schema_column() {
        let acceleration = spicepod_acceleration::Acceleration {
            indexes: HashMap::from([(
                r#""service.instance.id""#.to_string(),
                spicepod_acceleration::IndexType::Enabled,
            )]),
            ..Default::default()
        };
        let parsed = Acceleration::try_from(acceleration).expect("acceleration should parse");

        parsed
            .validate_indexes(&schema_with(&["service.instance.id", "value"]))
            .expect("quoted index column present, so validation passes");
    }

    #[test]
    fn malformed_primary_key_reference_names_the_reference() {
        let acceleration = spicepod_acceleration::Acceleration {
            primary_key: Some(r#"(time_unix_nano, "service.instance.id"#.to_string()),
            ..Default::default()
        };
        let err = Acceleration::try_from(acceleration).expect_err("unterminated quote must fail");

        assert!(
            matches!(err, ParseError::UnableToParseColumnReference { .. }),
            "expected UnableToParseColumnReference, got: {err}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(r#"(time_unix_nano, "service.instance.id"#)
                && msg.contains("must end with ')'"),
            "message should name the reference and what is missing: {msg}"
        );
    }

    /// The exact configuration that turns durable federated write-back on.
    fn durable_write_back_acceleration() -> Acceleration {
        Acceleration {
            engine: Engine::Cayenne,
            write_mode: spicepod_acceleration::WriteMode::WriteBack,
            refresh_mode: Some(RefreshMode::Changes),
            ..Acceleration::default()
        }
    }

    /// The rule both the registration preflight and the delivery worker classify
    /// through: exactly one column, or there is nothing to key a delivery on.
    #[test]
    fn only_a_single_column_key_can_be_delivered_on() {
        assert_eq!(
            classify_durable_write_back_key(&["id".to_string()]),
            DurableWriteBackKey::Single("id")
        );
        assert_eq!(
            classify_durable_write_back_key(&[]),
            DurableWriteBackKey::Undeclared
        );

        let composite = ["id".to_string(), "region".to_string()];
        assert_eq!(
            classify_durable_write_back_key(&composite),
            DurableWriteBackKey::Composite(&composite),
            "the columns come back so the refusal can name them"
        );
    }

    #[test]
    fn durable_write_back_is_recognized() {
        assert!(durable_write_back_acceleration().resolves_to_durable_write_back());
    }

    /// Regression test for #14886: Cayenne keeps one row per primary key without
    /// `on_conflict`, so write-back must neither require it nor change its answer
    /// when it is set.
    #[test]
    fn durable_write_back_does_not_depend_on_on_conflict() {
        let without = durable_write_back_acceleration();
        assert!(without.on_conflict.is_empty());
        assert!(without.resolves_to_durable_write_back());
        assert_eq!(without.unmet_durable_write_back_prerequisites(), None);

        let mut on_conflict = HashMap::new();
        on_conflict.insert(
            ColumnReference::try_from("id").expect("valid column reference"),
            OnConflictBehavior::Upsert(UpsertOptions::default()),
        );
        let with = Acceleration {
            on_conflict,
            ..durable_write_back_acceleration()
        };
        assert!(with.resolves_to_durable_write_back());
        assert_eq!(with.unmet_durable_write_back_prerequisites(), None);
    }

    /// Every conjunct must be load-bearing: if dropping one still reports
    /// durable write-back, the registration gate would fire on datasets that
    /// never mark keys (or, worse, stay silent on ones that do).
    #[test]
    fn every_condition_is_required_for_durable_write_back() {
        let not_write_back = Acceleration {
            write_mode: spicepod_acceleration::WriteMode::WriteThrough,
            ..durable_write_back_acceleration()
        };
        assert!(
            !not_write_back.resolves_to_durable_write_back(),
            "write-through commits to the source directly, with no delivery worker"
        );

        for refresh_mode in [
            RefreshMode::Disabled,
            RefreshMode::Full,
            RefreshMode::Append,
            RefreshMode::Caching,
            RefreshMode::Snapshot,
        ] {
            let not_changes = Acceleration {
                refresh_mode: Some(refresh_mode),
                ..durable_write_back_acceleration()
            };
            assert!(
                !not_changes.resolves_to_durable_write_back(),
                "{refresh_mode:?} is not CDC-fed, so no delivery worker runs"
            );
        }

        let unset_refresh_mode = Acceleration {
            refresh_mode: None,
            ..durable_write_back_acceleration()
        };
        assert!(
            !unset_refresh_mode.resolves_to_durable_write_back(),
            "an unset refresh_mode is not 'changes'"
        );
    }

    #[test]
    fn a_default_acceleration_is_not_durable_write_back() {
        assert!(
            !Acceleration::default().resolves_to_durable_write_back(),
            "the gate must not fire on ordinary datasets"
        );
    }

    /// Every storage mode against every refresh mode. A `true` where a reload cannot
    /// bring every stored row back drops rows that exist nowhere else, so the table is
    /// exhaustive rather than sampled.
    #[test]
    fn rebuilds_on_settings_change_only_where_a_reload_restores_every_row() {
        let refresh_modes = [
            RefreshMode::Disabled,
            RefreshMode::Full,
            RefreshMode::Append,
            RefreshMode::Changes,
            RefreshMode::Caching,
            RefreshMode::Snapshot,
        ];
        let cases = [
            (Mode::Memory, [false, false, false, false, false, false]),
            (Mode::FileCreate, [false, false, false, false, false, false]),
            (Mode::File, [false, true, false, false, false, false]),
            (Mode::FileUpdate, [false, true, false, false, false, false]),
        ];
        for (mode, expected) in cases {
            let acceleration = Acceleration {
                mode,
                ..Acceleration::default()
            };
            let held = Acceleration {
                settings_rebuild: SettingsRebuild::HeldUntilSourceReadable,
                ..acceleration.clone()
            };
            let unsupported = Acceleration {
                settings_rebuild: SettingsRebuild::Unsupported,
                ..acceleration.clone()
            };
            // Writes that only the acceleration holds, for good or until delivered, are
            // rows no reload brings back, whatever the refresh mode.
            let writes_only_here = [
                spicepod_acceleration::WriteMode::Acceleration,
                spicepod_acceleration::WriteMode::WriteBack,
            ]
            .map(|write_mode| Acceleration {
                write_mode,
                ..acceleration.clone()
            });
            for (refresh_mode, expected) in refresh_modes.iter().zip(expected) {
                assert_eq!(
                    acceleration.rebuilds_on_settings_change(*refresh_mode),
                    expected,
                    "mode: {mode}, refresh_mode: {refresh_mode:?}"
                );
                assert!(
                    !held.rebuilds_on_settings_change(*refresh_mode),
                    "a source that cannot be read holds the rebuild: mode: {mode}, refresh_mode: {refresh_mode:?}"
                );
                assert!(
                    !unsupported.rebuilds_on_settings_change(*refresh_mode),
                    "a caller with no rebuild path keeps the stored settings: mode: {mode}, refresh_mode: {refresh_mode:?}"
                );
                for writes in &writes_only_here {
                    assert!(
                        !writes.rebuilds_on_settings_change(*refresh_mode),
                        "write_mode: {:?} keeps writes a reload would not bring back: mode: {mode}, refresh_mode: {refresh_mode:?}",
                        writes.write_mode
                    );
                }
            }
        }
    }
}
