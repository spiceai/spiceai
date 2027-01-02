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

// `pub(crate)` (not private) so the Cayenne *catalog* connector
// (the runtime's Cayenne catalog connector) can seed the adaptive-tuning knobs from
// the same hardware-derived profile this accelerator path uses.
pub(crate) mod autotune;
mod catalog;
pub mod cayenne_ddl;
mod change_sink;
mod disk_cache;
mod hooks;
mod imds;
mod metastore;
mod planning;
pub mod store;
use metastore::{
    effective_state_location, location_datasets_url, object_native_data_unsupported,
    object_native_location,
};
mod native_sidecar;
pub mod partitioned_insert_strategy;
pub mod s3;
pub mod snapshot_engine;
#[cfg(test)]
mod table_create_tests;

use cayenne::CayenneCteMaterializationPlanner;
use data_accelerator_api::{CayenneOptimizerRules, LocalMergePlanInput};
use datafusion::execution::SessionStateBuilder;
use datafusion::optimizer::OptimizerRule;
use planning::{
    CayennePhysicalCodec, insert_cayenne_cross_join_reassociation_rule,
    insert_cayenne_cte_materialization, insert_cayenne_filter_propagation_rule,
    insert_cayenne_inlist_to_range_rewrite, insert_cayenne_json_key_rewrite,
    insert_cayenne_push_down_semi_join, seeing_through_json_key_scans,
};

use cayenne::optimizer_rules::{
    CayenneAntiJoinSortMergeRewriter, CayenneDynamicFilterSharing,
    CayenneFileAggregateCacheRewriter, CayenneJoinRewriter, CayenneMaintainedAggregateRewriter,
    CayenneStatsAggregateRewriter, CayenneTopKFileOrder,
};
use datafusion::common::TableReference;
use runtime_datafusion::join_accumulator::clamp_maximum_shared_inlist_memory_bytes;

use std::any::Any;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow_schema::{DataType, Schema};
use async_trait::async_trait;
use cayenne::{CayennePartitionCreator, ScanViewReuse};
// The by-name half of the metastore-collision check is shared with the Cayenne catalog
// connector, so both configuration surfaces refuse the same overlap. The delete-path
// half — a metastore on disk that no parameter names — stays in this file, beside the
// teardown it guards.
use cayenne::metastore_layout::{
    absolute_data_dir, fs_probe_path, overlapping_metastore_dir, resolved_data_dir,
};
use data_components::poly::PolyTableProvider;
use datafusion::common::arrow::datatypes::SchemaRef;
use datafusion::datasource::TableProvider;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::CreateExternalTable;
use datafusion::prelude::Expr;
use datafusion_table_providers::UnsupportedTypeAction;
use runtime_table_partition::expression::PartitionedBy;
use runtime_table_partition::provider::PartitionTableProvider;
use snafu::prelude::*;
use tokio::sync::OnceCell;
use util::concat_arrays;
use util::spice_paths::{absolute_dir, is_local_path};

use crate::metastore::METASTORE_DB_FILE;
use crate::s3::{S3_PARAMETERS, S3_PARAMS_LEN};
use data_accelerator_api::FilePathError;
use data_accelerator_api::snapshots::{
    download_snapshot, refuses_datalake_bootstrap, snapshot_bootstrap_enabled,
};
use data_accelerator_api::spice_data_base_path;
use data_accelerator_api::{
    AccelerationSource, BootstrapStatus, DataAccelerator, get_primary_keys_from_constraints,
};
use runtime_acceleration::Engine;
use runtime_acceleration::OnSchemaChange;
use runtime_acceleration::acceleration::{Acceleration, Mode, RefreshMode, SettingsRebuild};
use runtime_acceleration::acceleration_source::{
    rebuilds_on_settings_change, resolved_refresh_mode,
};
use runtime_acceleration::sidecar::{AcceleratorSidecar, OpenOption};
use runtime_acceleration::snapshot::{AccelerationEngine, AccelerationLayout};
use runtime_checkpoint_api::CheckpointError;
use runtime_parameters::ParameterSpec;
use search::index::native_vector::NativeVectorIndex;
use spice_table::{Index, IndexLayer, LayerWalk, find_concrete};
use spicepod::acceleration as spicepod_acceleration;

/// Metadata key to identify the accelerator type in the schema metadata.
const SPICE_ACCELERATOR_METADATA_KEY: &str = "spice.accelerator";

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to create table: {source}"))]
    UnableToCreateTable {
        source: datafusion::error::DataFusionError,
    },

    #[snafu(display(
        "Failed to configure dataset {table_name} (cayenne): Invalid 'cayenne_scan_concurrency' value '{value}'. \
        Expected 'auto', 'off', or a positive number of splits. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    InvalidScanConcurrency { table_name: String, value: String },

    #[snafu(display("Acceleration creation failed: {source}"))]
    AccelerationCreationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Acceleration initialization failed: {source}"))]
    AccelerationInitializationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The Cayenne catalog in `runtime.state.location` could not be opened for a reason the
    /// operator fixes in `runtime.state` (a missing bucket, refused credentials). Displays
    /// the message that names the setting and the fix; `source` is the failure.
    #[snafu(display("{message}"))]
    StateLocationUnusable {
        message: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Acceleration not enabled for dataset: {dataset}"))]
    AccelerationNotEnabled { dataset: Arc<str> },

    #[snafu(display("Invalid Cayenne acceleration configuration: {detail}"))]
    InvalidConfiguration { detail: Arc<str> },

    #[snafu(display(
        "Failed to evolve the schema of dataset {dataset} (cayenne): in-place schema evolution is not supported for a partitioned acceleration, \
        because each partition stores its own schema. \
        Set 'mode: file_update', or 'on_schema_change: drop_and_recreate' with 'refresh_mode: full', to rebuild the acceleration with the new schema. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    PartitionedEvolutionUnsupported { dataset: Arc<str> },

    #[snafu(display(
        "Failed to load dataset {dataset} (cayenne): its acceleration data was written {}, but the dataset now sets {}. \
        Cayenne does not re-partition existing acceleration data. \
        To keep using the existing data, {}. \
        To apply the new 'partition_by' instead, stop Spice, delete the acceleration data directory '{data_dir}' and the Cayenne metastore directory '{metadata_dir}', then start Spice to reload the dataset from the source. \
        Other Cayenne datasets that use this metastore also reload from their sources. \
        See: https://spiceai.org/docs/features/data-acceleration/partitioning",
        stored_partitioning(stored),
        configured_partition_by(configured),
        restore_partition_by(stored)
    ))]
    PartitionByChanged {
        dataset: Arc<str>,
        stored: StoredPartitioning,
        /// The dataset's `partition_by` entries, as it writes them.
        configured: Vec<String>,
        data_dir: String,
        metadata_dir: String,
    },

    /// [`Self::PartitionByChanged`] for a dataset the runtime would rebuild, but holds
    /// until its source can be read (`SettingsRebuild::HeldUntilSourceReadable`): the
    /// stored rows cannot be served under the new partitioning meanwhile.
    #[snafu(display(
        "Failed to load dataset {dataset} (cayenne): its acceleration data was written {}, but the dataset now sets {}. \
        Applying it rebuilds the acceleration from the source, which cannot be read on the acceleration's schema yet. \
        To keep using the existing data, {}. \
        To apply the new 'partition_by', restart once the source is reachable and any change to its schema is resolved (revert it, or set 'on_schema_change' to adopt it). \
        See: https://spiceai.org/docs/features/data-acceleration/partitioning",
        stored_partitioning(stored),
        configured_partition_by(configured),
        restore_partition_by(stored)
    ))]
    PartitionByChangeHeld {
        dataset: Arc<str>,
        stored: StoredPartitioning,
        /// The dataset's `partition_by` entries, as it writes them.
        configured: Vec<String>,
    },

    /// The dataset's stored table was built with settings it cannot adopt in place, or
    /// its data files no longer match the metastore, and its settings let it be rebuilt
    /// from the source (`acceleration_source::rebuilds_on_settings_change`). Displays as
    /// the catalog's cause clause, which the runtime's rebuild message embeds.
    #[snafu(display("{source}"))]
    SettingsChangeRequiresRebuild { source: cayenne::CatalogError },

    /// The dataset's stored acceleration was written under a partitioning its
    /// `partition_by` no longer has, and its settings let it be rebuilt from the source
    /// (`acceleration_source::rebuilds_on_settings_change`). Worded as the cause clause the
    /// runtime's rebuild message embeds, like the catalog's
    /// `SettingsChangeRequiresRebuild`.
    #[snafu(display(
        "the existing acceleration of dataset '{dataset}' was built with settings it cannot adopt in place (`partition_by`: {} -> {})",
        stored_partitioning_setting_value(stored),
        partitioning_setting_value(configured)
    ))]
    PartitionByChangeRequiresRebuild {
        dataset: Arc<str>,
        stored: StoredPartitioning,
        configured: Vec<String>,
    },

    /// The dataset's acceleration, in the state location under
    /// `runtime.params.cayenne_vnext`, tags every data file with its key under a
    /// partitioning its `partition_by` no longer has, and its settings neither rebuild
    /// it nor hold it.
    #[snafu(display(
        "Failed to load dataset {dataset} (cayenne): its acceleration data was written {}, but the dataset now sets {}. \
        Cayenne does not re-partition existing acceleration data. \
        To keep using the existing data, {}. \
        To apply the new 'partition_by' instead, start Spice once with `acceleration.mode: file_create` to reload the dataset from the source. \
        See: https://spiceai.org/docs/features/data-acceleration/partitioning",
        stored_partitioning(stored),
        configured_partition_by(configured),
        restore_partition_by(stored)
    ))]
    PartitionByChangedInStateLocation {
        dataset: Arc<str>,
        stored: StoredPartitioning,
        /// The dataset's `partition_by` entries, as it writes them.
        configured: Vec<String>,
    },

    #[snafu(display(
        "Failed to configure dataset {table_name} (cayenne): The acceleration data directory '{data_dir}' contains `runtime.state.location` '{state_dir}', which holds the Cayenne metastore. \
        Recreating this dataset deletes its data directory, which would take the metastore — the catalog for every Cayenne dataset in this instance — with it. \
        Set `runtime.state.location` to a directory outside every dataset's data directory, or set 'cayenne_file_path' for this dataset elsewhere. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    StateLocationInsideDataDir {
        table_name: String,
        data_dir: String,
        state_dir: String,
    },

    #[snafu(display(
        "Failed to configure dataset {table_name} (cayenne): The acceleration data directory '{data_dir}' contains the Cayenne metastore directory '{metadata_dir}'. \
        Recreating this dataset deletes its data directory, which would take the metastore — the catalog for every Cayenne dataset in this instance — with it. \
        Set 'cayenne_metadata_dir' to a directory outside the data directory, or rename the dataset. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    MetastoreInsideDataDir {
        table_name: String,
        data_dir: String,
        metadata_dir: String,
    },

    #[snafu(display(
        "Failed to configure dataset {table_name} (cayenne): Could not resolve the acceleration data directory '{data_dir}' or the Cayenne metastore directory '{metadata_dir}' against the working directory ({source}). \
        Recreating this dataset deletes its data directory, and Spice will not do that without first proving the metastore is outside it. \
        Set 'cayenne_file_path' and 'cayenne_metadata_dir' to absolute paths. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    CayenneDirsUnresolvable {
        table_name: String,
        data_dir: String,
        metadata_dir: String,
        source: std::io::Error,
    },

    #[snafu(display(
        "Failed to recreate dataset '{table_name}' (cayenne): The acceleration data directory '{data_dir}' holds a Cayenne metastore at '{metastore_path}'. \
        Recreating this dataset deletes its data directory, which would take that catalog — and every Cayenne dataset recorded in it — with it. \
        Move the metastore out of the data directory, or set `cayenne_file_path` for this dataset to a directory that does not contain one. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    MetastoreFileInsideDataDir {
        table_name: String,
        data_dir: String,
        metastore_path: String,
    },

    #[snafu(display(
        "Failed to recreate dataset '{table_name}' (cayenne): Could not read the acceleration data directory '{data_dir}' to check it for a Cayenne metastore ({source}). \
        Recreating this dataset deletes that directory, and Spice will not do that without first proving no metastore is inside it. \
        Restore read permission on '{data_dir}', or set `cayenne_file_path` to a directory Spice can read. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    MetastoreScanFailed {
        table_name: String,
        data_dir: String,
        source: std::io::Error,
    },

    #[snafu(display(
        "Failed to recreate dataset '{table_name}' (cayenne): Could not delete the acceleration data directory '{data_dir}' ({source}). \
        This dataset's rows are already out of the Cayenne metastore and '{data_dir}' may be partly deleted, so the acceleration serves no data until a recreate completes — retrying it is safe and resumes from here. \
        Check that Spice can write to '{data_dir}' and that nothing else is holding files open in it. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    AccelerationDataDirRemovalFailed {
        table_name: String,
        data_dir: String,
        source: std::io::Error,
    },

    /// [`Self::AccelerationDataDirRemovalFailed`] for a previous acceleration stored
    /// somewhere other than the configured location, whose files a recreate removes before
    /// its rows, so the rows are still in the metastore.
    #[snafu(display(
        "Failed to recreate dataset '{table_name}' (cayenne): Could not delete the data directory '{data_dir}' of its previous acceleration ({source}). \
        The Cayenne metastore still records that acceleration and '{data_dir}' may be partly deleted, so the dataset serves no accelerated data until a recreate completes — retrying it is safe and resumes from here. \
        Check that Spice can write to '{data_dir}' and that nothing else is holding files open in it. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    PreviousAccelerationDataDirRemovalFailed {
        table_name: String,
        data_dir: String,
        source: std::io::Error,
    },

    /// The Cayenne metastore on disk was written by the Turso metastore. The metastore
    /// is shared by every file-mode Cayenne dataset in the instance, so recovering means
    /// rebuilding all of them.
    #[snafu(display(
        "Failed to load dataset '{dataset}' (cayenne): the Cayenne metastore '{metastore_path}' was written by the Turso metastore, which is no longer supported, so it cannot be opened. \
        Stop Spice, remove `cayenne_metastore` from every dataset that sets it, delete the Cayenne metastore directory '{metadata_dir}', then start Spice to reload the datasets from their sources. \
        Every Cayenne dataset that uses this metastore also reloads from its source. \
        See: {CAYENNE_MIGRATION_DOCS}"
    ))]
    TursoMetastoreOnDisk {
        dataset: Arc<str>,
        metastore_path: String,
        metadata_dir: String,
    },

    /// An object-store data path (an `s3://` `cayenne_file_path`, or
    /// `cayenne_s3_zone_ids`) with `runtime.params.cayenne_vnext` off.
    #[snafu(display("{}", object_store_data_path_refusal(dataset, path.as_deref())))]
    ObjectStoreDataPathRefused {
        dataset: Arc<str>,
        /// The `cayenne_file_path` value; `None` when only `cayenne_s3_zone_ids` is set.
        path: Option<String>,
    },

    /// A setting that data in the object-native location does not support yet, on
    /// a file-mode dataset with `runtime.params.cayenne_vnext` enabled.
    #[snafu(display("{}", setting_under_vnext_refusal(dataset, *setting)))]
    SettingUnderVnextRefused {
        dataset: Arc<str>,
        setting: UnsupportedSetting,
    },

    #[snafu(display(
        "Unsupported data type(s) in schema: {details}. By default, unsupported types cause an error. To convert unsupported types to strings, set 'unsupported_type_action: string'; otherwise, remove the unsupported columns."
    ))]
    UnsupportedDataTypes { details: String },

    #[snafu(display(
        "A single partition by expression is required for Partitioned Cayenne acceleration"
    ))]
    PartitionByRequired,

    #[snafu(display("Cayenne S3 acceleration error: {source}"))]
    S3Error { source: s3::Error },

    #[snafu(display("RuntimeEnv is required for Cayenne accelerator but was not provided"))]
    RuntimeEnvRequired,
}

type Result<T, E = Error> = std::result::Result<T, E>;

fn maintained_aggregate_specs_for_cayenne(
    acceleration: Option<&Acceleration>,
    schema: &Schema,
    primary_keys: &[String],
) -> Result<Vec<cayenne::maintained_aggregate::MaintainedAggregateSpec>> {
    let Some(acceleration) = acceleration else {
        return Ok(Vec::new());
    };

    let maintained_aggregates = acceleration.maintained_aggregates.enabled_aggregates();
    if maintained_aggregates.is_empty() {
        return Ok(Vec::new());
    }

    if !acceleration.partition_by.is_empty() {
        return Err(Error::InvalidConfiguration {
            detail: Arc::from(
                "Cayenne maintained_aggregates is not yet supported on partitioned tables. Remove maintained_aggregates or remove partition_by from the acceleration configuration.",
            ),
        });
    }

    let has_min_or_max = maintained_aggregates.iter().any(|aggregate| {
        aggregate.aggregates.iter().any(|expr| {
            matches!(
                expr.function,
                spicepod_acceleration::MaintainedAggregateFunction::Min
                    | spicepod_acceleration::MaintainedAggregateFunction::Max
            )
        })
    });
    if has_min_or_max && primary_keys.is_empty() {
        return Err(Error::InvalidConfiguration {
            detail: Arc::from(
                "Cayenne maintained_aggregates MIN/MAX require a primary key so UPDATE and DELETE changes can retract prior extrema within the retained-index cap. Set acceleration.primary_key, ensure the source table has a primary key that schema inference can read (the connection role needs catalog read access), or remove MIN/MAX from maintained_aggregates.",
            ),
        });
    }

    maintained_aggregates
        .iter()
        .map(|aggregate| {
            // An optional `filter` is the maintained equivalent of a query
            // `WHERE`: it is parsed against the table schema into a physical
            // predicate so the view maintains only the matching rows and the
            // optimizer can serve a query carrying the identical predicate.
            let filter = aggregate
                .filter_sql
                .as_deref()
                .map(|sql| parse_maintained_aggregate_filter(sql, schema))
                .transpose()?;

            let aggregates = aggregate
                .aggregates
                .iter()
                .map(|expr| {
                    let function = match expr.function {
                        spicepod_acceleration::MaintainedAggregateFunction::Count => {
                            cayenne::maintained_aggregate::MaintainedAggregateFunction::Count
                        }
                        spicepod_acceleration::MaintainedAggregateFunction::Sum => {
                            cayenne::maintained_aggregate::MaintainedAggregateFunction::Sum
                        }
                        spicepod_acceleration::MaintainedAggregateFunction::Avg => {
                            cayenne::maintained_aggregate::MaintainedAggregateFunction::Avg
                        }
                        spicepod_acceleration::MaintainedAggregateFunction::Min => {
                            cayenne::maintained_aggregate::MaintainedAggregateFunction::Min
                        }
                        spicepod_acceleration::MaintainedAggregateFunction::Max => {
                            cayenne::maintained_aggregate::MaintainedAggregateFunction::Max
                        }
                    };

                    cayenne::maintained_aggregate::MaintainedAggregateExpr {
                        function,
                        column: expr.column.clone(),
                    }
                })
                .collect();

            Ok(cayenne::maintained_aggregate::MaintainedAggregateSpec {
                filter,
                group_by: aggregate.group_by.clone(),
                aggregates,
            })
        })
        .collect()
}

/// Parse a maintained-aggregate `filter` SQL predicate into a physical
/// expression over the table `schema`. The resulting expression references the
/// table columns by their schema position, so it lines up with the CDC batches
/// the view is maintained from. For serving, the view answers a query only when
/// the query's scan applies the same conjuncts (see
/// `cayenne::maintained_aggregate::PredicateConjuncts`), so the predicate is
/// folded the way the planner folds a query's `WHERE`.
fn parse_maintained_aggregate_filter(
    sql: &str,
    schema: &Schema,
) -> Result<Arc<dyn datafusion::physical_expr::PhysicalExpr>> {
    use datafusion::common::ToDFSchema;

    let df_schema = schema
        .clone()
        .to_dfschema()
        .map_err(|source| Error::InvalidConfiguration {
            detail: Arc::from(format!(
                "Cayenne maintained_aggregates filter '{sql}' could not bind to the table schema: {source}"
            )),
        })?;
    let context = datafusion::prelude::SessionContext::new_with_config(
        runtime_datafusion::session_config::get_df_default_config(),
    );
    let logical = context
        .parse_sql_expr(sql, &df_schema)
        .map_err(|source| Error::InvalidConfiguration {
            detail: Arc::from(format!(
                "Cayenne maintained_aggregates filter '{sql}' is not a valid SQL predicate over the table columns: {source}"
            )),
        })?;
    // Fold the predicate the way the planner folds a query's `WHERE`, so it has
    // the shape the query's scan applies: `ts_col > '2007-01-02 00:00:00'`
    // compares against a `Timestamp` literal rather than a `CAST` of a string,
    // and `BETWEEN` becomes the two comparisons the planner rewrites it to. A
    // predicate that does not fold is kept as written; it is maintained the same
    // way and only ever loses the match.
    let logical =
        util::expr::coerce_and_simplify_exprs([logical.clone()], &Arc::new(schema.clone()))
            .ok()
            .and_then(|mut folded| folded.pop())
            .unwrap_or(logical);
    // Plan through the session rather than calling `create_physical_expr`
    // directly: the session coerces the expression against the schema first, and
    // a filter written the way SQL is normally written needs that. A predicate
    // like `ts_col > '2007-01-02 00:00:00'` parses to a `Timestamp` compared
    // against a `Utf8` literal, which builds a physical expression happily and
    // then fails at evaluation with "Invalid comparison operation:
    // Timestamp(µs) > Utf8" — the maintained aggregate goes stale on its first
    // delta, and every query silently falls back to a base-table scan for the
    // life of the process.
    let physical = context
        .create_physical_expr(logical, &df_schema)
        .map_err(|source| Error::InvalidConfiguration {
            detail: Arc::from(format!(
                "Cayenne maintained_aggregates filter '{sql}' could not be planned: {source}"
            )),
        })?;
    // A filter is a `WHERE` condition, so it must evaluate to Boolean. Reject a
    // non-Boolean predicate (e.g. `filter: 1`) at config time with a clear error,
    // rather than letting it fail later during maintenance.
    let data_type = physical
        .data_type(schema)
        .map_err(|source| Error::InvalidConfiguration {
            detail: Arc::from(format!(
                "Cayenne maintained_aggregates filter '{sql}' could not be type-checked: {source}"
            )),
        })?;
    if data_type != DataType::Boolean {
        return Err(Error::InvalidConfiguration {
            detail: Arc::from(format!(
                "Cayenne maintained_aggregates filter '{sql}' must be a Boolean predicate (a WHERE condition), but it evaluates to {data_type}"
            )),
        });
    }
    Ok(physical)
}

/// Transform schema according to `unsupported_type_action` policy.
/// Delegates to `cayenne::transform_schema_for_vortex`.
pub(crate) fn transform_schema_for_vortex(
    schema: &arrow::datatypes::Schema,
    unsupported_type_action: UnsupportedTypeAction,
) -> Result<arrow::datatypes::Schema> {
    match cayenne::transform_schema_for_vortex(schema, unsupported_type_action) {
        Ok(schema) => Ok(schema),
        Err(datafusion::error::DataFusionError::Execution(msg))
            if msg.starts_with("Unsupported data type(s) in schema:") =>
        {
            // Extract just the field list from the structured error message.
            let details = msg
                .strip_prefix("Unsupported data type(s) in schema: ")
                .and_then(|s| s.split(". By default").next())
                .unwrap_or(&msg)
                .to_string();
            Err(Error::UnsupportedDataTypes { details })
        }
        Err(source) => Err(Error::UnableToCreateTable { source }),
    }
}

type FileCatalogCell = Arc<OnceCell<Arc<dyn cayenne::MetadataCatalog>>>;
type NativeCatalogCell = Arc<OnceCell<Arc<cayenne::metastore::object_native::ObjectNativeCatalog>>>;

pub struct CayenneAccelerator {
    /// File-mode catalogs keyed by SQLite connection string (the metadata
    /// directory). One accelerator may open more than one directory; each
    /// directory is its own catalog so tables of the same name in different
    /// directories do not collide.
    catalogs: parking_lot::Mutex<HashMap<String, FileCatalogCell>>,
    /// Catalogs are keyed by the resolved state location so that a dataset
    /// using the local default cannot reuse a different location's catalog.
    native_catalogs: parking_lot::RwLock<HashMap<String, NativeCatalogCell>>,
    /// This instance's own object-native catalog, which no other instance reads:
    /// under `runtime.params.cayenne_vnext`, `refresh_mode: caching` populations
    /// live here, in `.spice/data/.instance/`, rather than in the shared location
    /// (see [`metastore::object_native_location`]).
    instance_catalog: NativeCatalogCell,
    /// Datasets the runtime will not open in this process
    /// ([`DataAccelerator::dataset_will_not_open`]), applied to each
    /// object-native catalog once it is open. Held while a catalog is checked
    /// for and while one just opened applies them, so a refusal racing a
    /// catalog's opening reaches it either way.
    refused_datasets: parking_lot::Mutex<BTreeSet<String>>,
    /// Datasets started with `mode: file_create` while this instance waited to
    /// write them under its own instance ID: the drop is a write, so it waits
    /// until this instance writes the dataset
    /// ([`DataAccelerator::recreate_awaits_writer`]).
    deferred_recreates: parking_lot::Mutex<BTreeSet<String>>,
    /// Datasets already told that they stay on SQLite under `cayenne_vnext`, so
    /// the line is logged once per dataset, not on every metastore lookup.
    vnext_notices: parking_lot::Mutex<HashSet<String>>,
    /// Separate catalog for `mode: memory` (in-RAM) tables, backed by an in-memory
    /// `SQLite` `memdb` metastore. File-mode and memory-mode tables cannot share one
    /// metastore (memory-mode data must never touch disk), so memory tables use this.
    memory_catalog: Arc<OnceCell<Arc<dyn cayenne::MetadataCatalog>>>,
    /// Process-unique id for this accelerator instance, used to name the in-memory
    /// `memdb` metastore so separate instances (e.g. per-test runtimes) never share
    /// one in-memory database.
    instance_id: u64,
    /// Local directories this instance has claimed in [`LOCAL_DIR_OWNERS`], so
    /// [`Drop`] can release them. Keyed by the configured path; value is the
    /// directory actually used (the configured path, or an instance-suffixed
    /// sibling when another instance already owned it).
    isolated_dirs: parking_lot::Mutex<HashMap<String, String>>,
    footer_cache_mb: Option<usize>,
    spill_compression: datafusion::config::SpillCompression,
    /// The cluster membership of this process. A scheduler or executor keeps the
    /// SQLite metastore under `cayenne_vnext` (see [`Self::metastore_type_for`]).
    cluster_role: Option<runtime_component::ClusterRole>,
    /// The process-wide semaphore that bounds concurrent per-table background
    /// compactions, held here so the registration path can hand it to each
    /// table. Sized at `cpu_budget().cayenne_compaction_permits()` so a fleet of
    /// tables can't oversubscribe the writer pool. Every Cayenne table draws
    /// on this one budget, including those created by `CREATE TABLE …
    /// PARTITIONED BY`, which belong to no accelerator.
    compaction_semaphore: Arc<tokio::sync::Semaphore>,
    /// Pins a snapshot reload hands from the replaced provider to the one the
    /// factory creates, keyed by dataset. An entry lives only for that reload:
    /// inserted before the factory runs, removed when the reload completes or
    /// is dropped (`InheritedPinsEntry`).
    inherited_snapshot_dir_pins: Arc<
        parking_lot::Mutex<HashMap<datafusion::common::TableReference, cayenne::SnapshotDirPins>>,
    >,
    /// The provider serving each dataset's restored snapshot, which the snapshot
    /// engine quiesces before extracting a newer one.
    serving_snapshot_providers: Arc<crate::snapshot_engine::ServingProviders>,
}

/// Removes a dataset's hand-off entry when dropped, so a reload cancelled
/// mid-create leaves no pins for a later create to inherit.
struct InheritedPinsEntry {
    slot: Arc<
        parking_lot::Mutex<HashMap<datafusion::common::TableReference, cayenne::SnapshotDirPins>>,
    >,
    dataset: datafusion::common::TableReference,
}

impl Drop for InheritedPinsEntry {
    fn drop(&mut self) {
        self.slot.lock().remove(&self.dataset);
    }
}

impl CayenneAccelerator {
    /// Park the pins of the Cayenne table `previous` serves `source` from, for
    /// the next table created for `source` to open over: that table takes the
    /// table over from `previous` (`cayenne`'s hand-over), which stops writing
    /// it once its running writes have ended, and keeps the snapshot
    /// directories queries planned on `previous` still read. The entry stays
    /// until the returned guard drops, so a table opened again meanwhile takes
    /// over from the one opened before it. `None` when `previous` is not a
    /// single Cayenne table.
    fn inherit_pins_on_next_create(
        &self,
        source: &dyn AccelerationSource,
        previous: &Arc<dyn TableProvider>,
    ) -> Option<InheritedPinsEntry> {
        let pins =
            find_concrete::<cayenne::CayenneTableProvider>(previous.as_ref(), LayerWalk::Write)
                .map(cayenne::CayenneTableProvider::snapshot_dir_pins)?;
        let dataset = source.name().clone();
        self.inherited_snapshot_dir_pins
            .lock()
            .insert(dataset.clone(), pins);
        Some(InheritedPinsEntry {
            slot: Arc::clone(&self.inherited_snapshot_dir_pins),
            dataset,
        })
    }
}

impl Drop for CayenneAccelerator {
    fn drop(&mut self) {
        self.release_local_dirs();
    }
}

/// `(available, total)` permits of the fleet-wide compaction budget.
///
/// Read straight from the `cayenne` crate's process-global budget rather than
/// from a handle the accelerator publishes, because a `CREATE TABLE …
/// PARTITIONED BY` table draws on that same budget while belonging to no
/// accelerator: keying the gauges off accelerator registration would leave them
/// silent in a process whose only compaction work is DDL-created.
fn compaction_budget_snapshot() -> (u64, u64) {
    (
        cayenne::compaction_budget().available_permits() as u64,
        cayenne::compaction_budget_permits() as u64,
    )
}

/// The warm tier's counters and contents
/// ([`cayenne::disk_cache::process_disk_cache_metrics`]) and the bytes the
/// memory segment cache served, read at scrape time. A process where the warm
/// tier does not apply reports none of them.
fn register_disk_cache_metrics(meter: &opentelemetry::metrics::Meter) {
    register_disk_cache_instruments(
        meter,
        cayenne::disk_cache::process_disk_cache_metrics,
        vortex_datafusion::segment_cache_hit_bytes,
    );
}

/// Whether a tier instrument is an observable counter or gauge.
#[derive(Clone, Copy)]
enum DiskCacheInstrumentKind {
    Counter,
    Gauge,
}

/// The tier a series describes: memory, local disk or the object store.
#[derive(Clone, Copy)]
enum Tier {
    Hot,
    Warm,
    Cold,
}

impl Tier {
    /// The `tier` label of the tier's series.
    const fn label(self) -> (&'static str, &'static str) {
        (
            "tier",
            match self {
                Self::Hot => "hot",
                Self::Warm => "warm",
                Self::Cold => "cold",
            },
        )
    }
}

/// What one scrape reads for a warm tier that holds data.
struct TierReadings {
    /// The warm tier's statistics, which count its warm and cold read bytes.
    warm: Box<object_store_cache::NodeCacheStats>,
    /// Bytes every Vortex segment cache of the process has served since it
    /// started, in whole segment buffers.
    hot_read_bytes: u64,
}

/// One series of a tier instrument: its value in a scrape's readings, and its
/// labels.
type DiskCacheSeries = (
    fn(&TierReadings) -> u64,
    &'static [(&'static str, &'static str)],
);

/// One tier instrument and the series it reports.
struct DiskCacheInstrument {
    name: &'static str,
    kind: DiskCacheInstrumentKind,
    description: &'static str,
    unit: &'static str,
    series: &'static [DiskCacheSeries],
    /// Whether a warm tier that holds nothing publishes the series, at `0`.
    published_when_holding_nothing: bool,
}

const HOT: (&str, &str) = Tier::Hot.label();
const WARM: (&str, &str) = Tier::Warm.label();
const COLD: (&str, &str) = Tier::Cold.label();

const DISK_CACHE_INSTRUMENTS: &[DiskCacheInstrument] = &[
    DiskCacheInstrument {
        name: "cayenne_read_bytes",
        kind: DiskCacheInstrumentKind::Counter,
        description: "Cumulative bytes of Cayenne data read, by tier.",
        unit: "By",
        series: &[
            (|r| r.hot_read_bytes, &[HOT]),
            (|r| r.warm.warm_read_bytes, &[WARM]),
            (|r| r.warm.cold_read_bytes, &[COLD]),
        ],
        published_when_holding_nothing: false,
    },
    DiskCacheInstrument {
        name: "cayenne_tier_errors",
        kind: DiskCacheInstrumentKind::Counter,
        description: "Cumulative errors of a Cayenne tier, by operation.",
        unit: "{error}",
        series: &[
            (|r| r.warm.read_errors, &[WARM, ("operation", "read")]),
            (|r| r.warm.fill_errors, &[WARM, ("operation", "fill")]),
            (|r| r.warm.evict_errors, &[WARM, ("operation", "evict")]),
            (
                |r| r.warm.lookup_timeouts,
                &[WARM, ("operation", "read_timeout")],
            ),
        ],
        published_when_holding_nothing: false,
    },
    DiskCacheInstrument {
        name: "cayenne_resident_bytes",
        kind: DiskCacheInstrumentKind::Gauge,
        description: "Bytes a Cayenne tier uses on disk.",
        unit: "By",
        series: &[(|r| r.warm.used_bytes, &[WARM])],
        published_when_holding_nothing: true,
    },
    DiskCacheInstrument {
        name: "cayenne_capacity_bytes",
        kind: DiskCacheInstrumentKind::Gauge,
        description: "Bytes a Cayenne tier may use now.",
        unit: "By",
        series: &[(|r| r.warm.capacity_bytes, &[WARM])],
        published_when_holding_nothing: true,
    },
];

/// Register [`DISK_CACHE_INSTRUMENTS`] on `meter`, each observing what
/// `metrics` and `hot_read_bytes` read at scrape time: every series for a
/// warm tier that holds data, only those published when holding nothing, at
/// `0`, for one that holds nothing, and none where there is no warm tier.
fn register_disk_cache_instruments(
    meter: &opentelemetry::metrics::Meter,
    metrics: fn() -> Option<cayenne::disk_cache::ProcessDiskCacheMetrics>,
    hot_read_bytes: fn() -> u64,
) {
    fn configure<'a, I>(
        builder: opentelemetry::metrics::AsyncInstrumentBuilder<'a, I, u64>,
        instrument: &'static DiskCacheInstrument,
        metrics: fn() -> Option<cayenne::disk_cache::ProcessDiskCacheMetrics>,
        hot_read_bytes: fn() -> u64,
    ) -> opentelemetry::metrics::AsyncInstrumentBuilder<'a, I, u64> {
        use cayenne::disk_cache::ProcessDiskCacheMetrics;
        builder
            .with_description(instrument.description)
            .with_unit(instrument.unit)
            .with_callback(move |obs| {
                let readings = match metrics() {
                    Some(ProcessDiskCacheMetrics::HoldsData(warm)) => Some(TierReadings {
                        warm,
                        hot_read_bytes: hot_read_bytes(),
                    }),
                    Some(ProcessDiskCacheMetrics::HoldsNothing)
                        if instrument.published_when_holding_nothing =>
                    {
                        None
                    }
                    Some(ProcessDiskCacheMetrics::HoldsNothing) | None => return,
                };
                for (value, labels) in instrument.series {
                    let labels: Vec<opentelemetry::KeyValue> = labels
                        .iter()
                        .map(|(key, label)| opentelemetry::KeyValue::new(*key, *label))
                        .collect();
                    obs.observe(readings.as_ref().map_or(0, value), &labels);
                }
            })
    }
    for instrument in DISK_CACHE_INSTRUMENTS {
        match instrument.kind {
            DiskCacheInstrumentKind::Counter => {
                let _ = configure(
                    meter.u64_observable_counter(instrument.name),
                    instrument,
                    metrics,
                    hot_read_bytes,
                )
                .build();
            }
            DiskCacheInstrumentKind::Gauge => {
                let _ = configure(
                    meter.u64_observable_gauge(instrument.name),
                    instrument,
                    metrics,
                    hot_read_bytes,
                )
                .build();
            }
        }
    }
}

#[cfg(test)]
mod disk_cache_metrics_tests {
    use cayenne::disk_cache::ProcessDiskCacheMetrics;
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::Resource;
    use opentelemetry_sdk::metrics::SdkMeterProvider;

    use super::register_disk_cache_instruments;

    /// Bytes the memory segment cache served, in every scrape of these tests.
    const HOT_READ_BYTES: u64 = 11;

    /// Each `name{label}` series a scrape reports, with its value.
    fn scrape(metrics: fn() -> Option<ProcessDiskCacheMetrics>) -> Vec<String> {
        let registry = prometheus::Registry::new();
        let exporter = opentelemetry_prometheus::exporter()
            .with_registry(registry.clone())
            .without_scope_info()
            .without_units()
            .without_counter_suffixes()
            .without_target_info()
            .build()
            .expect("build the Prometheus exporter");
        let provider = SdkMeterProvider::builder()
            .with_resource(Resource::builder_empty().build())
            .with_reader(exporter)
            .build();
        register_disk_cache_instruments(&provider.meter("cayenne"), metrics, || HOT_READ_BYTES);
        let mut series = Vec::new();
        for family in registry.gather() {
            for metric in family.get_metric() {
                let labels: Vec<String> = metric
                    .get_label()
                    .iter()
                    .map(|l| format!("{}={}", l.name(), l.value()))
                    .collect();
                let value = match family.get_field_type() {
                    prometheus::proto::MetricType::COUNTER => metric.get_counter().value(),
                    _ => metric.get_gauge().value(),
                };
                series.push(format!("{}{{{}}} {value}", family.name(), labels.join(",")));
            }
        }
        series.sort();
        series
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "the metrics source it stands in for returns an `Option`"
    )]
    fn holding(stats: object_store_cache::NodeCacheStats) -> Option<ProcessDiskCacheMetrics> {
        Some(ProcessDiskCacheMetrics::HoldsData(Box::new(stats)))
    }

    /// Where the warm tier does not apply a scrape reports no tier series;
    /// where it holds nothing, only its capacity and resident bytes, at 0;
    /// where it holds data, exactly the four tier families with every series
    /// and label value from the start, the warm tier's at 0.
    #[test]
    fn series_are_absent_without_a_cache_and_all_published_with_one() {
        assert_eq!(scrape(|| None), Vec::<String>::new());
        assert_eq!(
            scrape(|| Some(ProcessDiskCacheMetrics::HoldsNothing)),
            [
                "cayenne_capacity_bytes{tier=warm} 0",
                "cayenne_resident_bytes{tier=warm} 0",
            ]
        );
        assert_eq!(
            scrape(|| holding(object_store_cache::NodeCacheStats::default())),
            [
                "cayenne_capacity_bytes{tier=warm} 0",
                "cayenne_read_bytes{tier=cold} 0",
                &format!("cayenne_read_bytes{{tier=hot}} {HOT_READ_BYTES}"),
                "cayenne_read_bytes{tier=warm} 0",
                "cayenne_resident_bytes{tier=warm} 0",
                "cayenne_tier_errors{operation=evict,tier=warm} 0",
                "cayenne_tier_errors{operation=fill,tier=warm} 0",
                "cayenne_tier_errors{operation=read,tier=warm} 0",
                "cayenne_tier_errors{operation=read_timeout,tier=warm} 0",
            ]
        );
    }

    /// Each series reads its own counter: read bytes per tier, capacity,
    /// resident bytes and each error operation. The warm tier's block counts
    /// and copy counters are not published.
    #[test]
    fn tier_series_read_their_own_counters() {
        let series = scrape(|| {
            holding(object_store_cache::NodeCacheStats {
                warm_read_bytes: 9,
                cold_read_bytes: 10,
                capacity_bytes: 7,
                used_bytes: 6,
                read_errors: 1,
                fill_errors: 2,
                evict_errors: 4,
                lookup_timeouts: 3,
                accesses: 12,
                hits: 13,
                entries: 14,
                read_fill_bytes: 15,
                written_through_bytes: 16,
                evicted_bytes_size: 17,
                ..object_store_cache::NodeCacheStats::default()
            })
        });
        assert_eq!(
            series,
            [
                "cayenne_capacity_bytes{tier=warm} 7",
                "cayenne_read_bytes{tier=cold} 10",
                &format!("cayenne_read_bytes{{tier=hot}} {HOT_READ_BYTES}"),
                "cayenne_read_bytes{tier=warm} 9",
                "cayenne_resident_bytes{tier=warm} 6",
                "cayenne_tier_errors{operation=evict,tier=warm} 4",
                "cayenne_tier_errors{operation=fill,tier=warm} 2",
                "cayenne_tier_errors{operation=read,tier=warm} 1",
                "cayenne_tier_errors{operation=read_timeout,tier=warm} 3",
            ]
        );
    }

    /// `read_timeout` publishes the cache's lookup timeouts, not its
    /// shared-fetch wait timeouts.
    #[test]
    fn timeouts_are_the_lookup_timeouts() {
        let series = scrape(|| {
            holding(object_store_cache::NodeCacheStats {
                lookup_timeouts: 3,
                shared_wait_timeouts: 5,
                ..object_store_cache::NodeCacheStats::default()
            })
        });
        let timeouts: Vec<&String> = series
            .iter()
            .filter(|s| s.contains("operation=read_timeout"))
            .collect();
        assert_eq!(
            timeouts,
            ["cayenne_tier_errors{operation=read_timeout,tier=warm} 3"]
        );
    }
}

/// Reads Cayenne's test-only settings at startup, so one that is set but
/// ignored is logged once, before any write.
pub fn check_test_settings() {
    cayenne::check_staged_test_settings();
}

/// Register the Cayenne write-path backpressure gauges (pull-based observable
/// gauges on the global `cayenne` meter) so `/metrics` localizes *where* the CDC
/// apply path is stalling: the process-global encode budget, the in-memory CDC
/// tier byte budget, and the fleet-wide compaction semaphore. Each callback reads
/// a cheap live snapshot at Prometheus scrape time — no sampler task, near-zero
/// cost between scrapes.
///
/// Like [`telemetry::cayenne::register_compaction_metrics`], the binary MUST call
/// this once AFTER `init_metrics` has installed the Prometheus meter provider;
/// otherwise the instruments bind to the early noop meter and never export.
pub fn register_cayenne_telemetry() {
    use opentelemetry::global;
    let meter = global::meter("cayenne");

    // Process-wide Vortex segment cache: fill vs capacity, entries, and the
    // access/hit counters. Registered here rather than where the cache is
    // installed, because the cache must exist before any table is registered —
    // well before the real meter provider replaces the startup noop one.
    vortex_datafusion::register_segment_cache_metrics();

    // The warm tier, and the bytes each tier served while it holds data; no
    // series where the warm tier does not apply.
    register_disk_cache_metrics(&meter);

    // --- Replicas: how far each dataset served from another instance's
    // writes is behind them. Only a replica reports a dataset, so the series
    // is absent on the instance that writes it.
    let _ = meter
        .u64_observable_gauge("dataset_acceleration_replica_lag_ms")
        .with_description(
            "Time from the writer's commit of a dataset version until this replica serves it; grows while a version waits.",
        )
        .with_unit("ms")
        .with_callback(|obs| {
            for (dataset, lag) in cayenne::replica_lags() {
                obs.observe(
                    u64::try_from(lag.as_millis()).unwrap_or(u64::MAX),
                    &[opentelemetry::KeyValue::new("dataset", dataset)],
                );
            }
        })
        .build();

    // --- Ingest logs: how long the oldest acknowledged export of a dataset has
    // waited for its commit. Only a dataset whose exports are acknowledged at an
    // ingest log reports, so the series is absent for every other dataset.
    let _ = meter
        .u64_observable_gauge("dataset_acceleration_commit_lag_ms")
        .with_description(
            "Age of the oldest export acknowledged at the dataset's ingest log and not yet committed; 0 when none waits.",
        )
        .with_unit("ms")
        .with_callback(|obs| {
            for (dataset, lag) in cayenne::commit_lags() {
                obs.observe(
                    u64::try_from(lag.as_millis()).unwrap_or(u64::MAX),
                    &[opentelemetry::KeyValue::new("dataset", dataset)],
                );
            }
        })
        .build();

    // --- Process-global encode-concurrency budget ---
    let _ = meter
        .u64_observable_gauge("cayenne_encode_permits_available")
        .with_description(
            "Available permits in the process-global Cayenne encode-concurrency budget; 0 under a growing backlog is the encode-semaphore stall signature.",
        )
        .with_unit("{permit}")
        .with_callback(|obs| {
            if let Some(s) = cayenne::encode_budget_snapshot() {
                obs.observe(s.available, &[]);
            }
        })
        .build();
    let _ = meter
        .u64_observable_gauge("cayenne_encode_permits_total")
        .with_description(
            "Total permits (ceiling) of the process-global Cayenne encode-concurrency budget.",
        )
        .with_unit("{permit}")
        .with_callback(|obs| {
            if let Some(s) = cayenne::encode_budget_snapshot() {
                obs.observe(s.total, &[]);
            }
        })
        .build();
    let _ = meter
        .u64_observable_gauge("cayenne_encode_maintenance_gate_available")
        .with_description(
            "Available permits in the reserved maintenance slice of the Cayenne encode budget (compaction/rewrite outputs).",
        )
        .with_unit("{permit}")
        .with_callback(|obs| {
            if let Some(s) = cayenne::encode_budget_snapshot() {
                obs.observe(s.maintenance_gate_available, &[]);
            }
        })
        .build();

    // --- Process-global in-memory CDC tier byte budget (cdc_durability: memory) ---
    let _ = meter
        .u64_observable_gauge("cayenne_mem_tier_budget_used_bytes")
        .with_description(
            "Currently-reserved bytes across all in-memory CDC tiers; approaching the total forces writes to spill/fall back to the durable path.",
        )
        .with_unit("By")
        .with_callback(|obs| {
            if let Some(used) = cayenne::global_mem_tier_used() {
                obs.observe(used, &[]);
            }
        })
        .build();
    let _ = meter
        .u64_observable_gauge("cayenne_mem_tier_budget_total_bytes")
        .with_description("Total byte ceiling of the process-global in-memory CDC tier budget.")
        .with_unit("By")
        .with_callback(|obs| {
            if let Some(total) = cayenne::global_mem_tier_total() {
                obs.observe(total, &[]);
            }
        })
        .build();

    // --- Process-global primary-key keyset byte budget ---
    // The per-table ceiling (`cayenne_pk_index_budget_bytes`) is derived from
    // host memory with no view of sibling tables, so several tables can each
    // believe they may hold gigabytes. This is the aggregate that actually binds:
    // a table whose index refuses to grow because the FLEET is exhausted looks,
    // in every per-table gauge, exactly like a table that is simply small.
    let _ = meter
        .u64_observable_gauge("cayenne_pk_keyset_budget_used_bytes")
        .with_description(
            "Currently-reserved bytes across all Cayenne primary-key keyset caches; at the total, a table's exact keyset degrades to a bloom instead of growing.",
        )
        .with_unit("By")
        .with_callback(|obs| {
            if let Some(used) = cayenne::global_pk_keyset_used() {
                obs.observe(used, &[]);
            }
        })
        .build();
    let _ = meter
        .u64_observable_gauge("cayenne_pk_keyset_budget_total_bytes")
        .with_description(
            "Total byte ceiling of the process-global Cayenne primary-key keyset budget.",
        )
        .with_unit("By")
        .with_callback(|obs| {
            if let Some(total) = cayenne::global_pk_keyset_total() {
                obs.observe(total, &[]);
            }
        })
        .build();

    // --- Fleet-wide compaction semaphore ---
    let _ = meter
        .u64_observable_gauge("cayenne_compaction_permits_available")
        .with_description(
            "Available permits in the fleet-wide Cayenne compaction semaphore; 0 means every compaction slot is in use and peers queue.",
        )
        .with_unit("{permit}")
        .with_callback(|obs| {
            let (available, _total) = compaction_budget_snapshot();
            obs.observe(available, &[]);
        })
        .build();
    let _ = meter
        .u64_observable_gauge("cayenne_compaction_permits_total")
        .with_description("Total permits of the fleet-wide Cayenne compaction semaphore.")
        .with_unit("{permit}")
        .with_callback(|obs| {
            let (_available, total) = compaction_budget_snapshot();
            obs.observe(total, &[]);
        })
        .build();
}

const CAYENNE_METASTORE_CACHE_MB_PARAM: &str = "cayenne_metastore_cache_mb";
const CAYENNE_METASTORE_MMAP_MB_PARAM: &str = "cayenne_metastore_mmap_mb";
const CAYENNE_METASTORE_BUSY_TIMEOUT_MS_PARAM: &str = "cayenne_metastore_busy_timeout_ms";
const CAYENNE_METASTORE_WAL_AUTOCHECKPOINT_PAGES_PARAM: &str =
    "cayenne_metastore_wal_autocheckpoint_pages";
const CAYENNE_METASTORE_WAL_TRUNCATE_THRESHOLD_MB_PARAM: &str =
    "cayenne_metastore_wal_truncate_threshold_mb";
const CAYENNE_METASTORE_AUTO_VACUUM_PARAM: &str = "cayenne_metastore_auto_vacuum";
const CAYENNE_METASTORE_INCREMENTAL_VACUUM_PAGES_PARAM: &str =
    "cayenne_metastore_incremental_vacuum_pages";

fn log_applied_cayenne_param<V: std::fmt::Display>(key: &str, value: Option<V>) {
    if let Some(value) = value {
        tracing::info!(target: "runtime::builder", "Cayenne runtime tunable applied: runtime.params.{key}={value}");
    }
}

fn parse_usize_runtime_param(params: &HashMap<String, String>, key: &str) -> Option<usize> {
    let raw = params.get(key)?;
    if raw.eq_ignore_ascii_case("usize::MAX") || raw.eq_ignore_ascii_case("max") {
        return Some(usize::MAX);
    }

    match raw.parse::<usize>() {
        Ok(value) => Some(value),
        Err(e) => {
            tracing::warn!(target: "runtime::builder",
                "runtime.params.{key}={raw:?} is not a valid usize ({e}); using default"
            );
            None
        }
    }
}

impl Default for CayenneAccelerator {
    fn default() -> Self {
        Self::new()
    }
}

/// Parse a goal duration param (e.g. `"5s"`, `"1m"`, `"250ms"`) to seconds, via
/// `fundu` for consistency with the other Spice duration knobs (e.g.
/// `retention_period`). `None` when unset; a warning + `None` when present but
/// unparseable.
/// Parse a goal duration setpoint (`5s`/`1m`/`250ms`) from its already-resolved
/// raw value. `None` when unset; a warning + `None` when present but unparseable.
/// `source_desc` names where the value applies, for the diagnostic.
fn parse_goal_duration_secs(raw: Option<&str>, key: &str, source_desc: &str) -> Option<f64> {
    let raw = raw?;
    match fundu::parse_duration(raw) {
        Ok(d) => Some(d.as_secs_f64()),
        Err(e) => {
            tracing::warn!(
                target: "spiced::acceleration::cayenne",
                "Invalid '{key}' duration '{raw}' ({source_desc}): {e}; ignoring. Expected a duration like '5s' or '1m'."
            );
            None
        }
    }
}

/// Parse a positive goal float param (e.g. queries-per-hour) from its resolved raw
/// value. `None` when unset; a warning + `None` when present but unparseable or
/// non-positive. `source_desc` names where the value applies, for the diagnostic.
fn parse_goal_f64(raw: Option<&str>, key: &str, source_desc: &str) -> Option<f64> {
    let raw = raw?;
    match raw.parse::<f64>() {
        Ok(v) if v.is_finite() && v > 0.0 => Some(v),
        _ => {
            tracing::warn!(
                target: "spiced::acceleration::cayenne",
                "Invalid '{key}' value '{raw}' ({source_desc}); expected a positive number, ignoring."
            );
            None
        }
    }
}

/// Resolve the runtime-wide `target_*` setpoints from `runtime.params`. Times are duration
/// strings (`5s`/`1m`/`250ms`) and QPH is a number; an invalid value warns and is ignored.
/// Query latency is stored in ms. QPH is a system-wide metric: a query (e.g. a join)
/// spans datasets and is counted once globally. The convergence window paces how the
/// loop chases the SLOs rather than declaring an outcome.
fn parse_tuning_targets(
    runtime_params: &std::collections::HashMap<String, String>,
) -> data_accelerator_api::TuningTargets {
    let duration = |key: &str| {
        parse_goal_duration_secs(
            runtime_params.get(key).map(String::as_str),
            key,
            "runtime.params",
        )
    };
    data_accelerator_api::TuningTargets {
        replication_lag_secs: duration("target_replication_lag"),
        freshness_secs: duration("target_freshness"),
        query_latency_ms: duration("target_query_latency").map(|secs| secs * 1000.0),
        convergence_window_secs: duration("target_convergence_window"),
        qph: parse_goal_f64(
            runtime_params.get("target_qph").map(String::as_str),
            "target_qph",
            "runtime.params",
        ),
    }
}

/// The warning for a dataset that asked for adaptive tuning while background compaction is
/// off. `targets_set` appends that the `target_*` targets are ignored too, so one message
/// covers both.
fn compaction_fallback_warning(table_name: &str, targets_set: bool) -> String {
    let targets = if targets_set {
        " The `runtime.params.target_*` targets are ignored too."
    } else {
        ""
    };
    format!(
        "Dataset '{table_name}' cannot use adaptive tuning because `cayenne_compaction_background_interval_ms` is 0 and the tuner runs on the background compaction tick, so it uses static tuning even though `runtime.adaptive_tuning` is `enabled`.{targets} Set `cayenne_compaction_background_interval_ms` to a non-zero value to enable adaptive tuning for it."
    )
}

const SMALL_WRITE_COMPACTION_TRIGGER_FILES: usize = 4;
const SMALL_WRITE_COMPACTION_TRIGGER_PROTECTED_SNAPSHOTS: usize = 4;
const SMALL_WRITE_COMPACTION_TRIGGER_SNAPSHOT_AGE_MS: u64 = 60_000;
const SMALL_WRITE_COMPACTION_BACKGROUND_INTERVAL_MS: u64 = 10_000;
const SMALL_WRITE_INLINE_MAX_ROWS: usize = cayenne::metadata::DEFAULT_INLINE_MAX_ROWS;
const SMALL_WRITE_INLINE_MAX_BYTES: usize = cayenne::metadata::DEFAULT_INLINE_MAX_BYTES;
const SMALL_WRITE_INLINE_MAX_BUFFER_BYTES: usize =
    cayenne::metadata::DEFAULT_INLINE_MAX_BUFFER_BYTES;
/// Per-write inline admission caps of a [`RefreshWriteProfile::StreamAppend`] table:
/// the most rows and bytes of a small group of concurrent appends the runtime writes
/// to one dataset (`SMALL_GROUP_MAX_ROWS` and `SMALL_GROUP_MAX_BYTES` in the runtime's
/// append coalescer), so a small group is inlined whole. The runtime writes a larger
/// group only for a backlog the size of a data file, and that group is written as
/// data files: its rows skip the inline tier and its flush. What a scan reads from
/// the inline tier is bounded by the flush caps, not these.
const STREAM_APPEND_INLINE_MAX_ROWS: usize = 32_768;
const STREAM_APPEND_INLINE_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Longest `refresh_check_interval` at which a scheduled `append` still counts as
/// a small-write (CDC-shaped) stream rather than a bulk load. Shared by both
/// classification entry points ([`refresh_write_profile`] and
/// [`RefreshWriteProfile::from_spicepod`]) so the pre-init and post-init views of a
/// pod agree.
pub(crate) const APPEND_SMALL_WRITE_REFRESH_INTERVAL_THRESHOLD: Duration = Duration::from_mins(5);

/// Map the runtime's detected acceleration storage class onto the Cayenne-local
/// [`cayenne::metadata::StorageClass`] (the crates can't share the enum — `runtime`
/// depends on `cayenne`). The continuous slow-tier bias is refined further by the
/// measured throughput threaded alongside it.
fn to_cayenne_storage_class(
    storage: data_accelerator_api::storage::ResolvedAccelerationStorage,
) -> cayenne::metadata::StorageClass {
    use cayenne::metadata::StorageClass as Class;
    use data_accelerator_api::storage::ResolvedAccelerationStorage as Resolved;
    match storage {
        Resolved::LocalSsd => Class::LocalSsd,
        Resolved::Ebs => Class::Ebs,
        Resolved::Tmpfs => Class::Tmpfs,
        Resolved::Unknown => Class::Unknown,
    }
}

/// Warn (once per canonicalized path) when the filesystem backing `path` is low on
/// free space.
/// Under memory pressure the in-memory CDC tier spills to this volume; if it fills,
/// ingestion fails — so surface it at startup rather than discovering it on a crash.
async fn warn_if_low_disk(label: &str, path: &str) {
    // `disk_space_bytes` is a blocking `statvfs`; run it off the Tokio runtime so it
    // can't stall a worker during concurrent table registration.
    let label = label.to_string();
    let path = path.to_string();
    let _ = tokio::task::spawn_blocking(move || warn_if_low_disk_blocking(&label, &path)).await;
}

fn warn_if_low_disk_blocking(label: &str, path: &str) {
    use std::sync::{LazyLock, Mutex};
    /// Below this fraction free OR this many absolute bytes free ⇒ warn.
    const LOW_DISK_FRACTION_DENOM: u64 = 10; // < 10% free
    const LOW_DISK_FLOOR_BYTES: u64 = 2 * 1024 * 1024 * 1024; // < 2 GiB free
    static CHECKED: LazyLock<Mutex<std::collections::HashSet<std::path::PathBuf>>> =
        LazyLock::new(|| Mutex::new(std::collections::HashSet::new()));

    // Check each distinct canonicalized path once per process, BEFORE probing free
    // space (`disk_space_bytes` is a blocking syscall). Canonicalizing collapses
    // equivalent paths (trailing slash, symlinks); distinct dirs on the same mount
    // each warn once — keyed by path, not mount point.
    let key = std::path::Path::new(path)
        .canonicalize()
        .unwrap_or_else(|_| std::path::PathBuf::from(path));
    if !CHECKED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(key)
    {
        return;
    }
    let Some((available, total)) = data_accelerator_api::storage::disk_space_bytes(path) else {
        return;
    };
    if total == 0
        || (available >= total / LOW_DISK_FRACTION_DENOM && available >= LOW_DISK_FLOOR_BYTES)
    {
        return;
    }
    tracing::warn!(
        label,
        path,
        available_mib = available / (1024 * 1024),
        total_mib = total / (1024 * 1024),
        // saturating_mul so `available * 100` can't overflow u64 on a very large
        // volume; a purely-informational percentage in a low-disk warning.
        percent_free = available.saturating_mul(100) / total,
        "Cayenne {label} volume is low on free space. Under memory pressure the in-memory CDC tier spills here; if it fills, ingestion fails. Free space or point the acceleration at a larger volume."
    );
}

/// Fingerprint of everything the `Cayenne auto-tuned config` line prints for one
/// table, used to emit it once per resolved configuration instead of once per
/// provider construction.
///
/// Hashes the *rendered* values rather than a hand-listed tuple of typed fields:
/// `{config:?}` covers every [`cayenne::metadata::VortexConfig`] knob, so a knob
/// added to the line later cannot silently fall out of the key and start hiding
/// re-tunes. The measured members of `hw` (`data_perf`, `metastore_perf`) are
/// deliberately excluded — they are calibration readings the line does not print;
/// they still reach the fingerprint where they matter, through the knobs they
/// resolved.
///
/// `metastore_dir` is keyed as well as printed: a table whose metastore path moves is
/// reading a different catalog, and re-emitting the line is what makes that visible.
fn auto_tuned_config_fingerprint(
    table_name: &str,
    metastore_dir: &str,
    hw: &autotune::HardwareProfile,
    workload: &autotune::WorkloadProfile,
    config: &cayenne::metadata::VortexConfig,
) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};

    let mut hasher = DefaultHasher::new();
    format!(
        "{table_name}|{metastore_dir}|{cores}|{total_mem_bytes}|{data_storage:?}|{metastore_storage:?}|\
         {row_count:?}|{table_bytes:?}|{schema_present}|{has_primary_key}|{is_upsert}|{config:?}",
        cores = hw.cores,
        total_mem_bytes = hw.total_mem_bytes,
        data_storage = hw.data_storage,
        metastore_storage = hw.metastore_storage,
        row_count = workload.row_count,
        table_bytes = workload.table_bytes,
        schema_present = workload.inferred_metadata.is_present(),
        has_primary_key = workload.has_primary_key,
        is_upsert = workload.is_upsert,
    )
    .hash(&mut hasher);
    hasher.finish()
}

/// Whether the `Cayenne auto-tuned config` line for `table_name` should be emitted
/// for this `fingerprint`: true the first time the table is resolved, and again
/// whenever the resolution *changes*.
///
/// Dataset initialization retries with unbounded backoff and rebuilds the table
/// provider on every attempt, so a dataset that never loads would otherwise repeat
/// its ~1 KB config line at fibonacci-spaced intervals for the life of the process,
/// burying the WARN that explains why it is unhealthy. Keying on the resolved values
/// (rather than logging once per table) keeps the two cases worth seeing: the first
/// resolution, and a genuine re-tune — adaptive tuning moving a knob, or a config
/// edit after a hot reload.
fn auto_tuned_config_is_newly_resolved(table_name: &str, fingerprint: u64) -> bool {
    static LOGGED: LazyLock<std::sync::Mutex<HashMap<String, u64>>> =
        LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

    let mut logged = LOGGED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if logged.get(table_name) == Some(&fingerprint) {
        return false;
    }
    logged.insert(table_name.to_string(), fingerprint);
    true
}

/// The retired-parameter warnings for `table_name` that have not been emitted yet: once per
/// table per retired key, however often the table is re-resolved by an init retry or a hot
/// reload, and again for a key a reload newly adds.
fn unreported_retired_param_warnings<S: std::hash::BuildHasher>(
    table_name: &str,
    params: &HashMap<String, String, S>,
) -> Vec<String> {
    static REPORTED: LazyLock<std::sync::Mutex<std::collections::HashSet<(String, String)>>> =
        LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

    let mut reported = REPORTED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    spicepod::component::runtime::RETIRED_DATASET_TUNING_PARAMS
        .iter()
        .filter(|key| params.contains_key(**key))
        .filter(|key| reported.insert((table_name.to_string(), (**key).to_string())))
        .flat_map(|key| {
            let only_this_key = HashMap::from([((*key).to_string(), String::new())]);
            spicepod::component::runtime::retired_tuning_param_warnings(
                "dataset",
                table_name,
                &only_this_key,
                &[key],
            )
        })
        .collect()
}

/// Default `WithinLag` for `refresh_mode: changes`, in milliseconds.
const DEFAULT_CHANGES_SCAN_VIEW_LAG_MS: u64 = 1000;

/// The share of a freshness goal a reused scan view may lag by: the rest of the
/// goal is the source's replication lag, the apply, and the query itself.
const FRESHNESS_GOAL_SCAN_VIEW_SHARE: f64 = 1.0 / 8.0;

/// `CAYENNE_SCAN_VIEW_FRESHNESS_MS` when set (`0` recaptures every scan),
/// parsed — and an invalid value warned — once per process.
fn configured_changes_scan_view_lag() -> Option<Duration> {
    static CONFIGURED: LazyLock<Option<Duration>> = LazyLock::new(|| {
        let raw = std::env::var("CAYENNE_SCAN_VIEW_FRESHNESS_MS").ok()?;
        // A set-but-invalid value is a misconfiguration; warn (don't silently
        // swallow it) before falling back, mirroring `parse_env_u64`. `{raw:?}`
        // escapes control characters so untrusted input cannot inject log lines.
        if let Ok(ms) = raw.trim().parse::<u64>() {
            Some(Duration::from_millis(ms))
        } else {
            tracing::warn!(
                "Ignoring invalid CAYENNE_SCAN_VIEW_FRESHNESS_MS={raw:?}: expected a non-negative integer (milliseconds); using the default bound ({DEFAULT_CHANGES_SCAN_VIEW_LAG_MS} ms, or an eighth of the freshness goal when adaptive tuning runs toward one, whichever is shorter)."
            );
            None
        }
    });
    *CONFIGURED
}

/// `WithinLag` for **read-only** `refresh_mode: changes`, and the view lag of
/// every dataset an instance follows rather than writes (a replica): the
/// configured `CAYENNE_SCAN_VIEW_FRESHNESS_MS`, else
/// [`DEFAULT_CHANGES_SCAN_VIEW_LAG_MS`], tightened to
/// [`FRESHNESS_GOAL_SCAN_VIEW_SHARE`] of the freshness goal the closed-loop
/// tuner runs toward (`runtime.params.target_freshness`) when one is set. A
/// query reads rows only as fresh as its reused view, so a fixed one-second lag
/// spends half of a two-second goal before the data is even applied. The
/// writer of a writable `changes` dataset (write-back) does not use this lag —
/// see [`scan_view_reuse_for`].
fn changes_scan_view_lag(freshness_goal_secs: Option<f64>) -> Duration {
    if let Some(configured) = configured_changes_scan_view_lag() {
        return configured;
    }
    let default = Duration::from_millis(DEFAULT_CHANGES_SCAN_VIEW_LAG_MS);
    freshness_goal_secs
        .filter(|secs| *secs > 0.0)
        .and_then(|secs| Duration::try_from_secs_f64(secs * FRESHNESS_GOAL_SCAN_VIEW_SHARE).ok())
        .map_or(default, |share| default.min(share))
}

/// `WithinLag` only for **read-only** `refresh_mode: changes` (analytical CDC
/// replicas that batch applies). Everything else — `full` / `append` /
/// `snapshot` / `caching`, and **writable** `changes` (write-back UPDATE/DML)
/// — is [`ScanViewReuse::UntilInvalidated`], so a mutation cannot read a
/// lag-cached view of its own table. `freshness_goal_secs` is the goal the
/// table's closed-loop tuner runs toward, `None` when it runs toward none.
fn scan_view_reuse_for(
    source: &dyn AccelerationSource,
    freshness_goal_secs: Option<f64>,
) -> ScanViewReuse {
    let is_readonly_changes = !source.allows_write()
        && source.acceleration().is_some_and(|acceleration| {
            resolved_refresh_mode(source, acceleration) == RefreshMode::Changes
        });
    if is_readonly_changes {
        ScanViewReuse::WithinLag(changes_scan_view_lag(freshness_goal_secs))
    } else {
        ScanViewReuse::UntilInvalidated
    }
}

/// The freshness goal a table's closed-loop tuner runs toward: none unless the
/// tuner runs for it (a target alone never enables it).
fn tuner_freshness_goal_secs(config: &cayenne::metadata::VortexConfig) -> Option<f64> {
    config
        .dynamic_tuning
        .then_some(config.goal_freshness_secs)
        .flatten()
}

/// How a dataset's refresh mode writes to its Cayenne table. The three shapes want
/// materially different compaction defaults, so they are named rather than inferred
/// at each use site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefreshWriteProfile {
    /// A continuous stream of small deltas (`changes` / `caching`, or a
    /// fast-cadence `append`). Files accumulate between refreshes, so compaction is
    /// load-bearing and runs on a tight cadence; small deltas are inlined into the
    /// metastore instead of becoming tiny Vortex files.
    SmallWrite,
    /// Every refresh REPLACES the whole table (`full`). Nothing accumulates across
    /// refreshes — the previous snapshot is dropped wholesale — so compaction has
    /// nothing to consolidate and is off by default; the write should just reach the
    /// target file size as fast as it can.
    BulkOverwrite,
    /// Bulk data arrives incrementally and accumulates (`append` on a slow cadence,
    /// `snapshot`, or refresh `disabled` with writes arriving another way). Files
    /// build up across writes, so compaction stays on at the conservative cadence.
    BulkAppend,
    /// Rows arrive only through writes to a `sink` dataset (OpenTelemetry exports,
    /// `INSERT INTO`), many small appends at a time. No source refreshes the table,
    /// so the appends are the whole load: each one that fits the admission caps is
    /// inlined into the metastore and the inline tier is flushed to Vortex in large
    /// files, instead of every append writing a Vortex file of its own. The caps admit
    /// a whole group of appends the runtime writes together, short of a backlog the
    /// size of a data file, which is written as one. Durability stays `file`:
    /// there is no source to replay an acknowledged write from, so the in-memory CDC
    /// tier does not apply.
    StreamAppend,
}

impl RefreshWriteProfile {
    /// The single classification. Every caller — pre-init and post-init alike —
    /// funnels through this, so the two views of a pod cannot drift.
    pub(crate) fn classify(
        refresh_mode: RefreshMode,
        refresh_check_interval: Option<Duration>,
        connector: Option<&str>,
    ) -> Self {
        // A sink (`sink` or `otlp`) has no source, so its refresh mode only says how its
        // writes are applied: `append` and `disabled` both mean rows arrive as appends.
        if connector.is_some_and(runtime_acceleration::acceleration::is_sink_connector)
            && matches!(refresh_mode, RefreshMode::Append | RefreshMode::Disabled)
        {
            return Self::StreamAppend;
        }
        match refresh_mode {
            RefreshMode::Caching | RefreshMode::Changes => Self::SmallWrite,
            RefreshMode::Append => {
                if refresh_check_interval
                    .is_some_and(|i| i <= APPEND_SMALL_WRITE_REFRESH_INTERVAL_THRESHOLD)
                {
                    Self::SmallWrite
                } else {
                    Self::BulkAppend
                }
            }
            RefreshMode::Full => Self::BulkOverwrite,
            // `snapshot` reloads whole snapshot files rather than issuing an
            // overwrite through the sink, and `disabled` means rows arrive by some
            // other write path entirely (e.g. `INSERT INTO` on a read-write
            // dataset). Neither is a whole-table replace this module can prove, so
            // both keep compaction on.
            RefreshMode::Snapshot | RefreshMode::Disabled => Self::BulkAppend,
        }
    }

    /// Classify a Spicepod acceleration, BEFORE component initialization has turned
    /// it into an [`Acceleration`]. The runtime builder uses this to size host memory
    /// and decide which thread pools to bring up.
    ///
    /// Two things are not yet resolved at this point, and the caller supplies one:
    ///
    /// * `unset_refresh_mode` — an absent `refresh_mode` is filled in by the
    ///   *connector* (`DataConnector::resolve_refresh_mode`), not by a fixed
    ///   default: `debezium` and `cdc` resolve it to `changes`, `sink` to
    ///   `disabled`, everything else to `full`. Assuming `full` here would classify
    ///   an unannotated CDC dataset as a whole-table replace and under-provision its
    ///   memory. See
    ///   [`runtime_acceleration::acceleration::unset_refresh_mode_for_connector`].
    /// * `refresh_check_interval` is still an unparsed string. An unparseable one is
    ///   treated as absent — the same conservative direction the component builder
    ///   takes when it later rejects the value, and the same `fundu` parser it uses.
    pub(crate) fn from_spicepod(
        accel: &spicepod::acceleration::Acceleration,
        unset_refresh_mode: RefreshMode,
        connector: Option<&str>,
    ) -> Self {
        let refresh_mode = accel
            .refresh_mode
            .as_ref()
            .map_or(unset_refresh_mode, |mode| RefreshMode::from(mode.clone()));
        let interval = accel
            .refresh_check_interval
            .as_deref()
            .and_then(|raw| fundu::parse_duration(raw).ok());
        Self::classify(refresh_mode, interval, connector)
    }

    /// Whether a table on this profile ever accumulates files for compaction to
    /// consolidate. False only for the whole-table replace, where each refresh
    /// discards everything the previous one wrote.
    pub(crate) const fn needs_compaction(self) -> bool {
        !matches!(self, RefreshWriteProfile::BulkOverwrite)
    }

    /// Whether a table on this profile can hold rows in the off-pool in-memory CDC
    /// tier. `get_vortex_config` forces `cdc_durability` back to `file` for every
    /// other profile, so this is exactly the set that makes the tier reachable.
    pub(crate) const fn uses_cdc_tier(self) -> bool {
        matches!(self, RefreshWriteProfile::SmallWrite)
    }

    /// Whether a table on this profile keeps small writes in the metastore inline
    /// tier instead of turning them into tiny Vortex files.
    ///
    /// True for the two profiles whose writes are small by shape: a CDC-style
    /// stream of deltas, and a whole-table replace of a table small enough to fit
    /// the admission caps. The whole-table replace is the one that most needs it —
    /// nothing accumulates across its refreshes, so its background compactor is
    /// off and the tiny files one refresh writes would never be merged.
    pub(crate) const fn inlines_small_writes(self) -> bool {
        matches!(
            self,
            RefreshWriteProfile::SmallWrite
                | RefreshWriteProfile::BulkOverwrite
                | RefreshWriteProfile::StreamAppend
        )
    }

    /// Whether inlined writes accumulate in the inline tier until a flush, so its
    /// flush caps are sized from the host: true for the profiles that inline and keep
    /// files across writes. A whole-table replace leaves one inline entry.
    pub(crate) const fn accumulates_inline_writes(self) -> bool {
        self.inlines_small_writes() && self.needs_compaction()
    }

    /// The per-write inline admission caps `(rows, entry bytes, buffer bytes)` this
    /// profile applies when no param sets them; all zero when it inlines nothing.
    pub(crate) const fn inline_admission_caps(self) -> (usize, usize, usize) {
        match self {
            RefreshWriteProfile::SmallWrite | RefreshWriteProfile::BulkOverwrite => (
                SMALL_WRITE_INLINE_MAX_ROWS,
                SMALL_WRITE_INLINE_MAX_BYTES,
                SMALL_WRITE_INLINE_MAX_BUFFER_BYTES,
            ),
            RefreshWriteProfile::StreamAppend => (
                STREAM_APPEND_INLINE_MAX_ROWS,
                STREAM_APPEND_INLINE_MAX_BYTES,
                STREAM_APPEND_INLINE_MAX_BYTES,
            ),
            RefreshWriteProfile::BulkAppend => (0, 0, 0),
        }
    }
}

fn apply_refresh_mode_defaults(
    config: &mut cayenne::metadata::VortexConfig,
    source: &dyn AccelerationSource,
    acceleration: &Acceleration,
    inline_flush_caps: autotune::InlineFlushCaps,
) {
    let profile = refresh_write_profile(source, acceleration);
    match profile {
        RefreshWriteProfile::SmallWrite | RefreshWriteProfile::StreamAppend => {
            config.compaction_trigger_files = SMALL_WRITE_COMPACTION_TRIGGER_FILES;
            config.compaction_trigger_protected_snapshots =
                SMALL_WRITE_COMPACTION_TRIGGER_PROTECTED_SNAPSHOTS;
            config.compaction_trigger_snapshot_age_ms =
                SMALL_WRITE_COMPACTION_TRIGGER_SNAPSHOT_AGE_MS;
            config.compaction_background_interval_ms =
                SMALL_WRITE_COMPACTION_BACKGROUND_INTERVAL_MS;
            // The per-write inline admission caps are fixed per profile, not sized
            // from the host: a small write admits one CDC delta, and a stream append
            // a whole group of appends the runtime writes together (a backlog the
            // size of a data file is written as files instead). Inlined entries
            // are re-read on every scan with no zone-map pruning, so how much a scan
            // reads from the inline tier is bounded by the flush caps below.
            (
                config.inline_max_rows,
                config.inline_max_bytes,
                config.inline_max_buffer_bytes,
            ) = profile.inline_admission_caps();
            // Memtable flush caps scale with machine memory + metastore storage class
            // (see `autotune::HardwareProfile::inline_flush_caps`). Explicit operator
            // params still override these in the param-resolution pass below.
            config.inline_flush_max_rows = inline_flush_caps.max_rows;
            config.inline_flush_max_segments = inline_flush_caps.max_segments;
            config.inline_flush_max_bytes = inline_flush_caps.max_bytes;
        }
        RefreshWriteProfile::BulkOverwrite => {
            // Nothing survives a whole-table replace for compaction to consolidate:
            // the overwrite publishes a fresh snapshot, `update_current_snapshot_id`
            // resets the small-file counter, and no protected snapshot is ever
            // created. So the background compactor would wake forever only to re-run
            // its early-outs. Turn it off and let the refresh spend the whole machine
            // on ingest instead. Inline compaction on writes is unaffected, so a
            // table that also takes `INSERT`s still consolidates; an operator can
            // also set `cayenne_compaction_background_interval_ms` explicitly.
            config.compaction_background_interval_ms = 0;
            // Same static admission caps as a CDC delta, for the same reason and
            // then some: a refresh that fits them becomes ONE metastore row
            // instead of `write_concurrency` tiny Vortex files that — with the
            // background compactor off, above — nothing would ever merge. The
            // `inline_flush_*` memtable caps are deliberately left at their
            // defaults: a whole-table replace leaves exactly one inline entry, so
            // the flush caps never bind.
            (
                config.inline_max_rows,
                config.inline_max_bytes,
                config.inline_max_buffer_bytes,
            ) = profile.inline_admission_caps();
        }
        RefreshWriteProfile::BulkAppend => {
            (
                config.inline_max_rows,
                config.inline_max_bytes,
                config.inline_max_buffer_bytes,
            ) = profile.inline_admission_caps();
        }
    }
}

/// Classify a post-initialization [`Acceleration`], using `resolved_refresh_mode`
/// for the connector-filled value rather than reading `acceleration.refresh_mode`
/// raw.
///
/// That distinction is load-bearing: `DataConnector::resolve_refresh_mode` is never
/// written back into the `Acceleration`, so an unannotated `debezium:`/`cdc:`
/// dataset is a real `changes` stream while its `refresh_mode` field is still
/// `None`. Reading the field raw would classify it as a whole-table replace and
/// switch off its background compactor.
fn refresh_write_profile_for(
    acceleration: &Acceleration,
    resolved_refresh_mode: RefreshMode,
    connector: Option<&str>,
) -> RefreshWriteProfile {
    RefreshWriteProfile::classify(
        resolved_refresh_mode,
        acceleration.refresh_check_interval,
        connector,
    )
}

fn refresh_write_profile(
    source: &dyn AccelerationSource,
    acceleration: &Acceleration,
) -> RefreshWriteProfile {
    refresh_write_profile_for(
        acceleration,
        resolved_refresh_mode(source, acceleration),
        source.connector_name(),
    )
}

/// Whether the dataset writes small batches continuously, which is what the
/// CDC-shaped defaults (inline memtable, aggressive compaction triggers,
/// `cdc_durability: memory`) are for. It is also exactly the set of tables that can
/// reach the off-pool in-memory CDC tier, so the runtime builder gates the tier's
/// aggregate byte budget — and the reduced query-pool default that leaves room for
/// it — on a pod containing one (see `runtime_acceleration::CayenneWorkload`).
fn uses_small_write_refresh_profile(
    source: &dyn AccelerationSource,
    acceleration: &Acceleration,
) -> bool {
    refresh_write_profile(source, acceleration).uses_cdc_tier()
}

/// Whether gated SQL transactions stage writes on `source`: its writes go to
/// the acceleration alone (`write_mode: acceleration`, or a sink source), or
/// through durable write-back. Only those datasets take Cayenne's automatic
/// primary-key index, through which their writes validate keys, so no other
/// dataset pays for one.
fn stages_transactional_writes(source: &dyn AccelerationSource, durable_write_back: bool) -> bool {
    durable_write_back
        || (source.allows_write()
            && (source
                .connector_name()
                .is_some_and(runtime_acceleration::acceleration::is_sink_connector)
                || source.acceleration().is_some_and(|acceleration| {
                    acceleration.write_mode == spicepod_acceleration::WriteMode::Acceleration
                })))
}

/// Whether the resolved `on_conflict` performs an upsert (replace existing rows
/// on a primary-key conflict) versus do-nothing. This is the heavy-update CDC
/// signal the keyset auto-derivation keys off: upsert tables can size the keyset
/// to the source cardinality (then fall to the cheap bloom past the budget),
/// whereas a do-nothing table cannot use the bloom (its false positives would
/// wrongly drop rows) and keeps the conservative default.
fn is_upsert_on_conflict(
    on_conflict: Option<&datafusion_table_providers::util::on_conflict::OnConflict>,
) -> bool {
    matches!(
        on_conflict,
        Some(datafusion_table_providers::util::on_conflict::OnConflict::Upsert(_))
    )
}

/// Build the auto-tune [`autotune::WorkloadProfile`] from the dataset's refresh
/// mode, its resolved primary keys / `on_conflict`, and any schema-inference
/// metadata carried on the Arrow schema (`spice.inferred_row_count` /
/// `spice.inferred_table_bytes`, see `data_components::inferred_schema`). Every
/// signal degrades gracefully: an unknown one falls back to the hardware-only
/// derivation.
fn build_workload_profile(
    source: &dyn AccelerationSource,
    acceleration: Option<&Acceleration>,
    schema: &Schema,
    primary_keys: &[String],
    on_conflict: Option<&datafusion_table_providers::util::on_conflict::OnConflict>,
) -> autotune::WorkloadProfile {
    let small_write = acceleration
        .is_some_and(|acceleration| uses_small_write_refresh_profile(source, acceleration));
    let inferred =
        data_components::inferred_schema::InferredSchema::from_metadata(schema.metadata());
    autotune::WorkloadProfile::from_inferred(
        small_write,
        primary_keys,
        is_upsert_on_conflict(on_conflict),
        &inferred,
    )
}

/// Whether opening the dataset's stored table reported settings it cannot adopt in
/// place for a dataset that is rebuilt rather than kept. The catalog error arrives
/// wrapped by the table-provider build, so the whole chain is searched.
/// The error of removing a previous acceleration's files before its rows
/// (for a table stored elsewhere, or sharing its data directory): a failed removal
/// leaves the rows in the metastore, which [`Error::PreviousAccelerationDataDirRemovalFailed`]
/// says, where [`Error::AccelerationDataDirRemovalFailed`] says they are gone.
fn previous_acceleration_still_recorded(
    error: Box<dyn std::error::Error + Send + Sync>,
) -> Box<dyn std::error::Error + Send + Sync> {
    match error.downcast::<Error>() {
        Ok(error) => match *error {
            Error::AccelerationDataDirRemovalFailed {
                table_name,
                data_dir,
                source,
            } => Box::new(Error::PreviousAccelerationDataDirRemovalFailed {
                table_name,
                data_dir,
                source,
            }),
            other => Box::new(other),
        },
        Err(error) => error,
    }
}

fn requires_rebuild(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        matches!(
            error.downcast_ref::<Error>(),
            Some(
                Error::SettingsChangeRequiresRebuild { .. }
                    | Error::PartitionByChangeRequiresRebuild { .. }
            )
        ) || matches!(
            error.downcast_ref::<cayenne::CatalogError>(),
            Some(
                cayenne::CatalogError::SettingsChangeRequiresRebuild { .. }
                    | cayenne::CatalogError::StoredDataFilesRequireRebuild { .. }
            )
        )
    })
}

/// The source `declared` describes, for app `app`: its `from`, the connection
/// settings that identify it, and the source of each table it reads.
fn source_definition(
    app: &str,
    declared: &runtime_acceleration::SourceDefinition,
) -> cayenne::DatasetDefinition {
    use secrecy::ExposeSecret;
    let mut definition = cayenne::DatasetDefinition::new(app)
        .with_setting("from", &declared.from)
        .with_connection(declared.connection.iter().map(|setting| {
            (
                setting.name.as_str(),
                setting.value.expose_secret(),
                setting.secret,
            )
        }));
    for (table, read) in &declared.reads {
        definition = definition.with_read(table, &source_definition(app, read));
    }
    definition
}

/// Whether opening the dataset's stored table failed on a setting the table
/// cannot change, which no retry with the same Spicepod can clear. The catalog
/// error arrives wrapped by the table-provider build, so the whole chain is
/// searched.
fn rejects_stored_table(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        matches!(
            error.downcast_ref::<cayenne::CatalogError>(),
            Some(
                cayenne::CatalogError::PkConflictDetectionEnabledOnExistingTable { .. }
                    | cayenne::CatalogError::PkConflictDetectionChangeHeld { .. }
                    | cayenne::CatalogError::DefinitionChanged { .. }
            )
        )
    })
}

/// Whether `error`, or an error it was caused by, is Cayenne refusing a table option the
/// table's columns cannot take, such as a lookup index on a list column. The option fails
/// the same way on every attempt until the dataset's configuration changes.
fn rejects_table_options(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        matches!(
            error.downcast_ref::<cayenne::provider::Error>(),
            Some(cayenne::provider::Error::InvalidConfiguration { .. })
        )
    })
}

/// The object-store prefixes holding a stored table's files: the table's own, and each
/// of its partitions' child tables', which write under `{path}/{table_id}/`. Read before
/// the table is dropped, while the catalog still has the child tables.
///
/// # Errors
///
/// Any catalog read that fails, other than a child table name that is not there: the
/// caller drops nothing then, so the prefixes can still be read when it is retried.
async fn object_store_table_prefixes(
    catalog: &dyn cayenne::MetadataCatalog,
    table_name: &str,
    table: &cayenne::metadata::TableMetadata,
) -> std::result::Result<Vec<String>, cayenne::CatalogError> {
    let prefix = |path: &str, table_id: &str| format!("{}/{table_id}/", path.trim_end_matches('/'));
    let mut prefixes = vec![prefix(&table.path, &table.table_id)];
    for partition in catalog.get_partitions(&table.table_id).await? {
        for child_name in [
            cayenne::partition_naming::partition_child_table_name(
                table_name,
                &partition.composite_key(),
            ),
            cayenne::partition_naming::legacy_partition_child_table_name(
                table_name,
                &partition.partition_values,
            ),
        ] {
            match catalog.get_table(&child_name).await {
                Ok(child) if child.path == partition.path => {
                    prefixes.push(prefix(&child.path, &child.table_id));
                    break;
                }
                Ok(_) | Err(cayenne::CatalogError::TableNotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(prefixes)
}

/// What tearing down a table's acceleration removes from the local filesystem.
#[derive(Default)]
struct Teardown {
    dirs: Vec<String>,
    /// Set when the data directory itself stays: `dirs` are then only the table's own, and
    /// these are the partitioned-write journals naming its partitions, which are kept
    /// beside the partitions of every table there. One left behind refuses the next open,
    /// since the tables it names are gone.
    shared: Option<Vec<PathBuf>>,
}

/// The folder a dataset named `name` keeps its files in, under its data path.
fn data_folder_name(name: &str) -> String {
    name.replace(['.', '/'], "_")
}

/// The paths by which a local directory can be lost: as written, since a link on the way
/// to it can be inside what is removed, and as the filesystem resolves it. In lowercase,
/// because a filesystem may ignore case. Empty for an object-store location.
async fn directory_forms(path: &str) -> std::io::Result<Vec<PathBuf>> {
    let fold = |path: PathBuf| PathBuf::from(path.to_string_lossy().to_lowercase());
    Ok(absolute_data_dir(path)?
        .into_iter()
        .chain(resolved_data_dir(path).await?)
        .map(fold)
        .collect())
}

/// Whether removing the directory with the forms `outer` takes the one with `inner` with it.
fn removal_reaches(outer: &[PathBuf], inner: &[PathBuf]) -> bool {
    inner
        .iter()
        .any(|inner| outer.iter().any(|outer| inner.starts_with(outer)))
}

/// Whether the catalog holds a table other than `table_name` with its files in `data_dir`.
/// Only a table whose name gives the same folder can, so only those are read: reading all
/// of them for each recreate took most of a start with hundreds of datasets. One whose
/// record cannot be read counts, since where its files are is not known.
async fn holds_another_table(
    catalog: &dyn cayenne::MetadataCatalog,
    table_name: &str,
    data_dir: &str,
) -> std::result::Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let folder = data_folder_name(table_name).to_lowercase();
    for name in catalog.list_table_names().await.boxed()? {
        if name == table_name || data_folder_name(&name).to_lowercase() != folder {
            continue;
        }
        match catalog.get_table(&name).await {
            Ok(table) => {
                let stored = directory_forms(&table.path).await.boxed()?;
                if removal_reaches(&directory_forms(data_dir).await.boxed()?, &stored) {
                    return Ok(true);
                }
            }
            Err(cayenne::CatalogError::TableNotFound { .. }) => {}
            Err(_) => return Ok(true),
        }
    }
    Ok(false)
}

/// The warning an operator reads when a dataset's acceleration was recreated, and the
/// files of the previous one, in an object store, are left in place under `prefixes`.
fn previous_acceleration_left_in_place_warning(table_name: &str, prefixes: &[String]) -> String {
    format!(
        "Dataset '{table_name}' recreated its acceleration, and the files of the previous one were not removed from the object store, so they keep using storage. Delete the objects under {}, and under the same paths in any other S3 Express One Zone bucket the dataset replicates to, to reclaim it.",
        prefixes
            .iter()
            .map(|prefix| format!("'{prefix}'"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// Whether the runtime holds this registration's rebuild for changed settings until its
/// source can be read ([`SettingsRebuild::HeldUntilSourceReadable`]).
fn rebuild_held(acceleration: Option<&Acceleration>) -> bool {
    acceleration.is_some_and(|acceleration| {
        acceleration.settings_rebuild == SettingsRebuild::HeldUntilSourceReadable
    })
}

/// The lock at the root of a local conditional-write store, where the
/// object-native metastore keeps its log.
const OBJECT_STORE_ROOT_LOCK: &str = ".spice-object-store-occ.lock";

/// The directory, under the object-native metastore's prefix in a local state
/// location, that holds its catalog and datasets (`<prefix>/v1/`).
const OBJECT_NATIVE_STORE_DIR: &str = "v1";

/// Where a user with a Turso-written Cayenne metastore learns how to move off it.
const CAYENNE_MIGRATION_DOCS: &str =
    "https://spiceai.org/docs/components/data-accelerators/cayenne/migration";

/// True for the metastore database or one of the sidecars `SQLite` keeps beside it
/// (`-wal`, `-shm`, `-journal`). Any of them means a catalog lives in this directory:
/// the sidecars can hold committed transactions the database file does not yet, so
/// finding one is finding a metastore even if the `.db` itself is elsewhere or absent.
///
/// The suffix must start with `-`, so a dataset directory that happens to be named
/// `cayenne.db.backup` is not mistaken for one.
///
/// With `object_native` (`runtime.params.cayenne_vnext` enabled), the lock at the root
/// of a local conditional-write store marks one too: the object-native metastore keeps
/// its log there. With the flag off nothing reads that log, so it is not a metastore.
fn is_metastore_file(file_name: &std::ffi::OsStr, object_native: bool) -> bool {
    if object_native && file_name == OBJECT_STORE_ROOT_LOCK {
        return true;
    }
    match file_name.to_string_lossy().strip_prefix(METASTORE_DB_FILE) {
        Some(sidecar) => sidecar.is_empty() || sidecar.starts_with('-'),
        None => false,
    }
}

/// The path of a Cayenne metastore living anywhere under `data_dir`, if there is one.
///
/// [`CayenneAccelerator::ensure_metastore_outside_data_dir`] can only reason about the
/// metastore this dataset's own params *name*. A metastore belonging to another dataset
/// is in no part of that answer: with `cayenne_file_path: /x` for dataset `orders` and
/// `cayenne_metadata_dir: /x/orders/catalog` for another, `orders`'s check compares its
/// data directory against its own sibling metastore, finds no overlap, and the recreate
/// unlinks a catalog holding every Cayenne dataset in the instance. Reading the
/// directory needs no such knowledge: whatever is about to be unlinked is right there to
/// be found, including a metastore left by a configuration nothing names any more.
///
/// The walk itself does not descend symlinks, matching `remove_dir_all`, which unlinks a
/// link rather than walking it — but a directory link is *examined* rather than skipped.
/// The file it points at survives the teardown; the name does not, and a dataset
/// configured with `cayenne_metadata_dir` set to that name gets a fresh empty directory
/// where the link was and opens an empty catalog inside it, leaving every manifest on
/// disk with nothing able to reach it. Nothing on this path can tell an alias somebody
/// configured from an incidental one, so a link whose target directly holds a catalog
/// refuses the teardown: a false refusal is loud and an operator can move the link, while
/// the orphaning is silent and permanent. A `data_dir` that is *itself* a link is
/// dereferenced once and then walked, for the same reason and with the same rule.
///
/// The examination is one level deep by design: an alias points *at* a metadata directory,
/// so the catalog is directly inside it, and following further would have to guard against
/// link cycles. A link to some ancestor of a metadata directory is out of reach here and is
/// the by-name half's to answer — #13465.
///
/// The walk is linear in the entries under `data_dir` — the work the `remove_dir_all`
/// immediately after it was going to do regardless. A missing `data_dir` is not an error
/// here, so the removal is left to report it.
async fn metastore_file_under(
    data_dir: &Path,
    object_native: bool,
) -> std::io::Result<Option<PathBuf>> {
    let root = match tokio::fs::symlink_metadata(data_dir).await {
        // A `data_dir` that is itself a link is dereferenced once and then walked. The
        // teardown unlinks the link and the caller recreates a real, empty directory in
        // its place, so *every* name under the alias dies even though the files behind it
        // live — which is the same loss as a catalog directly inside the directory, and
        // is refused the same way.
        Ok(metadata) if metadata.is_symlink() => match tokio::fs::canonicalize(data_dir).await {
            Ok(resolved) => match tokio::fs::metadata(&resolved).await {
                Ok(resolved_meta) if resolved_meta.is_dir() => resolved,
                // Dangling, or naming a file: no catalog is reachable through it.
                Ok(_) => return Ok(None),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error),
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        },
        Ok(_) => data_dir.to_path_buf(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };

    let mut pending = vec![root];
    while let Some(dir) = pending.pop() {
        let mut entries = match tokio::fs::read_dir(&dir).await {
            Ok(entries) => entries,
            // Something else removed it mid-walk; it holds no catalog to protect once
            // it is gone. Every other error propagates — a directory this cannot
            // inspect must never be deleted on the assumption it was safe.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };

        while let Some(entry) = entries.next_entry().await? {
            // Reports on the entry itself, so a link to a directory is a link here and
            // is never pushed onto the walk.
            let file_type = match entry.file_type().await {
                Ok(file_type) => file_type,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };

            if file_type.is_dir() {
                pending.push(entry.path());
            } else if is_metastore_file(&entry.file_name(), object_native) {
                // Classified by name before the link check, because the name is what a
                // `cayenne_metadata_dir` points at: SQLite opens the database through a
                // link occupying it just as it does a file, and the teardown unlinks the
                // name either way, so the catalog is orphaned the same. Sending it to
                // `catalog_directly_inside` instead would answer `None` for it, that
                // helper's subject being a link to a metadata *directory*.
                return Ok(Some(entry.path()));
            } else if file_type.is_symlink()
                && let Some(aliased) = catalog_directly_inside(&entry.path(), object_native).await?
            {
                return Ok(Some(aliased));
            }
        }
    }

    Ok(None)
}

/// The metastore file directly inside the directory `link` resolves to, if `link` resolves
/// to a directory holding one.
///
/// Deliberately not recursive and deliberately not part of the walk in
/// [`metastore_file_under`]: this answers only "is this link an alias for a metadata
/// directory", the shape that costs a catalog its name when the link is unlinked. A link
/// resolving to a file, to nothing, or to a directory with no catalog in it is not one.
async fn catalog_directly_inside(
    link: &Path,
    object_native: bool,
) -> std::io::Result<Option<PathBuf>> {
    match tokio::fs::metadata(link).await {
        Ok(metadata) if metadata.is_dir() => {}
        // A dangling link, or one naming a file, aliases no metadata directory.
        Ok(_) => return Ok(None),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    }

    let mut entries = match tokio::fs::read_dir(link).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    while let Some(entry) = entries.next_entry().await? {
        if !is_metastore_file(&entry.file_name(), object_native) {
            continue;
        }
        // Reports on the entry itself, as the main walk's does; an entry that vanished
        // mid-read is nothing to protect.
        let file_type = match entry.file_type().await {
            Ok(file_type) => file_type,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        // The name is not sufficient on its own: a *directory* of that name is not a
        // database `SQLite` could open, so reporting it would refuse a teardown over a
        // catalog that cannot exist — the same asymmetry the main walk avoids by testing
        // `is_dir()` first. A regular file or a link occupying the name still counts, since
        // both are openable.
        if !file_type.is_dir() {
            return Ok(Some(entry.path()));
        }
    }
    Ok(None)
}

/// Removes everything under `dir` but `kept`, a path inside it, and the
/// directories on the way to it.
async fn remove_all_but(dir: &Path, kept: &Path) -> std::io::Result<()> {
    let dir = tokio::fs::canonicalize(dir).await?;
    let mut entries = tokio::fs::read_dir(&dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        if path == kept {
            continue;
        }
        let file_type = entry.file_type().await?;
        if file_type.is_dir() && kept.starts_with(&path) {
            Box::pin(remove_all_but(&path, kept)).await?;
        } else if file_type.is_dir() {
            tokio::fs::remove_dir_all(&path).await?;
        } else {
            tokio::fs::remove_file(&path).await?;
        }
    }
    Ok(())
}

async fn path_exists(path: impl AsRef<Path>) -> bool {
    matches!(tokio::fs::try_exists(path).await, Ok(true))
}

/// Whether the local directory `inner` lies inside the local directory `outer` as the
/// filesystem resolves them ([`resolved_data_dir`]): through a symlink that aliases
/// `outer` too. Paths compare component by component, so `/data/orders2` is not inside
/// `/data/orders`. An object-store location lies inside nothing local.
async fn lies_inside(inner: &str, outer: &str) -> std::io::Result<bool> {
    Ok(
        match (
            resolved_data_dir(inner).await?,
            resolved_data_dir(outer).await?,
        ) {
            (Some(inner), Some(outer)) => inner.starts_with(outer),
            _ => false,
        },
    )
}

/// Process-wide counter giving each [`CayenneAccelerator`] instance a unique id,
/// used to name its in-memory (`memdb`) metastore so distinct instances never
/// share one in-memory database.
static CAYENNE_ACCELERATOR_INSTANCE_COUNTER: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Which accelerator instance currently owns each local Cayenne directory in
/// this process. Two instances that would otherwise open the same `cayenne.db`
/// (the default `.spice/data/metadata`, or a `cayenne_file_path` copied to every
/// in-process cluster executor) must not share a catalog: tables are unique on
/// name, so the second instance would serve the first's rows.
static LOCAL_DIR_OWNERS: std::sync::LazyLock<parking_lot::Mutex<HashMap<String, u64>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

/// A stable key for a local directory: absolute, with a `file://` scheme
/// stripped and no trailing slash. Directories that do not exist yet compare
/// lexically; existing ones are not canonicalized so a symlink stays as
/// configured (the same rule [`absolute_dir`] uses).
fn local_dir_key(dir: &str) -> String {
    let probed = fs_probe_path(dir);
    absolute_dir(probed).map_or_else(
        |_| probed.trim_end_matches('/').to_string(),
        |path| path.to_string_lossy().trim_end_matches('/').to_string(),
    )
}

impl CayenneAccelerator {
    /// Builds the engine with no footer cache configured.
    #[must_use]
    pub fn new() -> Self {
        Self::with_footer_cache_mb(None)
    }

    /// Builds the engine for the `Runtime` whose settings these are.
    ///
    /// Total: the registration extracts this engine's own settings from the shared enum, so
    /// by the time they reach here there is nothing left to reject.
    #[must_use]
    pub fn from_runtime_config(config: &data_accelerator_api::CayenneRuntimeConfig) -> Self {
        let mut accelerator = Self::with_footer_cache_mb(config.footer_cache_mb);
        accelerator.spill_compression = config.spill_compression;
        accelerator.cluster_role.clone_from(&config.cluster_role);
        accelerator
    }

    /// The footer-cache size this engine was configured with.
    #[must_use]
    pub fn footer_cache_mb(&self) -> Option<usize> {
        self.footer_cache_mb
    }

    #[must_use]
    pub fn with_footer_cache_mb(footer_cache_mb: Option<usize>) -> Self {
        Self {
            catalogs: parking_lot::Mutex::new(HashMap::new()),
            native_catalogs: parking_lot::RwLock::new(HashMap::new()),
            instance_catalog: Arc::new(OnceCell::new()),
            refused_datasets: parking_lot::Mutex::new(BTreeSet::new()),
            deferred_recreates: parking_lot::Mutex::new(BTreeSet::new()),
            vnext_notices: parking_lot::Mutex::new(HashSet::new()),
            memory_catalog: Arc::new(OnceCell::new()),
            instance_id: CAYENNE_ACCELERATOR_INSTANCE_COUNTER
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            isolated_dirs: parking_lot::Mutex::new(HashMap::new()),
            footer_cache_mb,
            spill_compression: datafusion::config::SpillCompression::default(),
            cluster_role: None,
            compaction_semaphore: cayenne::compaction_budget(),
            inherited_snapshot_dir_pins: Arc::default(),
            serving_snapshot_providers: Arc::default(),
        }
    }

    /// The directory this instance should use for `dir`. A local path another
    /// accelerator instance in this process already opened is placed beside it
    /// as `{dir}-instance-{id}` so the two catalogs do not share tables. Object
    /// store URLs and a path this instance already claimed are unchanged. A
    /// dropped instance releases its claim, so a later accelerator reopening
    /// the same directories (a restart) finds the original path.
    ///
    /// Ownership is keyed without a trailing slash so `/data/orders` and
    /// `/data/orders/` are the same directory. The returned path keeps the
    /// caller's trailing slash: data dirs are `{base}/{dataset}/`, and callers
    /// treat that suffix as part of the path contract.
    fn isolate_local_dir(&self, dir: &str) -> String {
        if !is_local_path(dir) {
            return dir.to_string();
        }
        let key = local_dir_key(dir);
        {
            let isolated = self.isolated_dirs.lock();
            if let Some(actual) = isolated.get(&key) {
                return actual.clone();
            }
        }

        let trimmed = dir.trim_end_matches('/');
        let with_dir_slash = |path: String| {
            if dir.ends_with('/') && !path.ends_with('/') {
                format!("{path}/")
            } else {
                path
            }
        };
        let actual = {
            let mut owners = LOCAL_DIR_OWNERS.lock();
            match owners.get(&key).copied() {
                Some(id) if id != self.instance_id => {
                    let isolated = format!("{trimmed}-instance-{}", self.instance_id);
                    owners.insert(local_dir_key(&isolated), self.instance_id);
                    with_dir_slash(isolated)
                }
                _ => {
                    owners.insert(key.clone(), self.instance_id);
                    dir.to_string()
                }
            }
        };
        self.isolated_dirs.lock().insert(key, actual.clone());
        actual
    }

    /// Releases every local directory this instance claimed in
    /// [`LOCAL_DIR_OWNERS`], so the next accelerator in this process (a
    /// restarted `Runtime`) reopens the configured paths rather than an
    /// instance-suffixed sibling. [`DataAccelerator::shutdown`] calls it because
    /// tables and background tasks can keep the engine alive after its
    /// `Runtime` shuts down; [`Drop`] calls it for an instance never shut down.
    fn release_local_dirs(&self) {
        // Take the claims first so this lock is not held with
        // [`LOCAL_DIR_OWNERS`]: [`Self::isolate_local_dir`] takes the owners
        // lock, then this map.
        let claimed = std::mem::take(&mut *self.isolated_dirs.lock());
        if claimed.is_empty() {
            return;
        }
        let mut owners = LOCAL_DIR_OWNERS.lock();
        for (key, actual) in claimed {
            if owners.get(&key).copied() == Some(self.instance_id) {
                owners.remove(&key);
            }
            let actual_key = local_dir_key(&actual);
            if owners.get(&actual_key).copied() == Some(self.instance_id) {
                owners.remove(&actual_key);
            }
        }
    }

    /// Shuts down every catalog this instance opened.
    async fn shutdown_catalogs(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let catalogs: Vec<Arc<dyn cayenne::MetadataCatalog>> = self
            .catalogs
            .lock()
            .values()
            .filter_map(|cell| cell.get().map(Arc::clone))
            .collect();
        let memory_catalog = self.memory_catalog.get().map(Arc::clone);

        if catalogs.is_empty() && memory_catalog.is_none() {
            tracing::debug!("Cayenne catalog was never initialized, skipping shutdown");
            return Ok(());
        }

        for catalog in catalogs.into_iter().chain(memory_catalog) {
            catalog.shutdown().await.map_err(|e| {
                tracing::warn!("Failed to shutdown Cayenne catalog: {e}");
                Box::new(e) as Box<dyn std::error::Error + Send + Sync>
            })?;
        }
        Ok(())
    }

    /// [`Self::resolve_metadata_dir`] after [`Self::isolate_local_dir`], so two
    /// accelerator instances in one process do not share a catalog file.
    fn metadata_dir_for(&self, acceleration: Option<&Acceleration>) -> String {
        self.isolate_local_dir(&Self::resolve_metadata_dir(acceleration))
    }

    /// Returns the `Cayenne` data directory path that would be used for a file-based `Cayenne` accelerator from this dataset.
    /// Cayenne uses a directory-based approach to support append operations.
    ///
    /// If `cayenne_file_path` is an S3 Express One Zone path (e.g., `s3://{bucket}--{zone-id}--x-s3/`),
    /// data files will be stored exclusively in S3 Express One Zone while metadata remains on local disk.
    ///
    /// If `cayenne_s3_zone_ids` is specified (without `cayenne_file_path`), a bucket name will be
    /// auto-generated from the spicepod name and dataset name, and created if it doesn't exist.
    /// The first zone in the comma-separated list is used as the primary zone for reads.
    ///
    /// Order:
    /// 1. `cayenne_file_path` - Custom path (local or S3 Express One Zone)
    /// 2. Auto-generated S3 Express path if `cayenne_s3_zone_ids` is specified (uses first zone)
    /// 3. Default: `spice_data_base_path()/{dataset_name}/`
    /// # Errors
    ///
    /// Returns [`Error::AccelerationNotEnabled`] when the source declares no acceleration,
    /// and [`Error::InvalidConfiguration`] when it is not file-accelerated — a memory-mode
    /// table has no data directory to name.
    pub fn cayenne_data_dir(&self, source: &dyn AccelerationSource) -> Result<String> {
        Ok(self.isolate_local_dir(&Self::configured_cayenne_data_dir(source)?))
    }

    /// The data directory the Spicepod names, before this instance isolates it
    /// from another accelerator in the same process. Hardware detection and S3
    /// path classification use this so they do not claim the directory as a
    /// throwaway instance.
    fn configured_cayenne_data_dir(source: &dyn AccelerationSource) -> Result<String> {
        if !source.is_file_accelerated() {
            return Err(Error::InvalidConfiguration {
                detail: Arc::from("Dataset is not file accelerated"),
            });
        }

        let Some(acceleration) = source.acceleration() else {
            return Err(Error::AccelerationNotEnabled {
                dataset: Arc::from(source.name().to_string()),
            });
        };

        Self::ensure_data_path_supported(source)?;
        let acceleration_params = acceleration.params.clone();
        let dataset_name = source.name().to_string().replace(['.', '/'], "_");

        if let Some(custom_path) = acceleration_params.get("cayenne_file_path") {
            return Ok(Self::resolve_custom_data_path(&dataset_name, custom_path));
        }

        if let Some(zone_ids) = acceleration_params.get("cayenne_s3_zone_ids") {
            // Use the first zone ID as the primary zone for data path
            let primary_zone = zone_ids
                .split(',')
                .next()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::InvalidConfiguration {
                    detail: Arc::from("cayenne_s3_zone_ids is empty or contains no valid zone IDs"),
                })?;
            return Self::resolve_auto_s3_data_path(
                &source.app().name,
                &dataset_name,
                primary_zone,
            );
        }

        Ok(Self::resolve_default_data_path(&dataset_name))
    }

    /// Generates data paths for all configured S3 Express One Zone zones.
    ///
    /// Returns a vector of S3 paths, one for each zone. The first zone is the primary zone
    /// used for reads; all zones are used for writes (ACID replication).
    fn cayenne_data_dirs_multi_zone(&self, source: &dyn AccelerationSource) -> Result<Vec<String>> {
        Self::ensure_data_path_supported(source)?;
        let zone_ids = s3::get_s3_zone_ids(source).context(S3Snafu)?;
        if zone_ids.is_empty() {
            // No multi-zone config, return single path
            return Ok(vec![self.cayenne_data_dir(source)?]);
        }

        let acceleration = source.acceleration().ok_or(Error::AccelerationNotEnabled {
            dataset: Arc::from(source.name().to_string()),
        })?;

        // If explicit file_path is provided, we can't do multi-zone
        if acceleration.params.contains_key("cayenne_file_path") {
            return Err(Error::InvalidConfiguration {
                detail: Arc::from(
                    "Cannot use 'cayenne_file_path' with multi-zone configuration. \
                    Use 'cayenne_s3_zone_ids' to specify zones and let Spice auto-generate bucket names.",
                ),
            });
        }

        let dataset_name = source.name().to_string().replace(['.', '/'], "_");
        let app_name = source.app().name.clone();

        let paths: Result<Vec<String>, Error> = zone_ids
            .iter()
            .map(|zone_id| {
                let bucket_name =
                    s3::generate_bucket_name(&app_name, &dataset_name, zone_id).context(S3Snafu)?;
                Ok(format!("s3://{bucket_name}/{dataset_name}/"))
            })
            .collect();

        paths
    }

    fn resolve_custom_data_path(dataset_name: &str, custom_path: &str) -> String {
        let base = custom_path.trim_end_matches('/');
        format!("{base}/{dataset_name}/")
    }

    fn resolve_auto_s3_data_path(
        app_name: &str,
        dataset_name: &str,
        zone_id: &str,
    ) -> Result<String> {
        let bucket_name =
            s3::generate_bucket_name(app_name, dataset_name, zone_id).context(S3Snafu)?;
        Ok(format!("s3://{bucket_name}/{dataset_name}/"))
    }

    fn resolve_default_data_path(dataset_name: &str) -> String {
        format!("{}/{dataset_name}/", spice_data_base_path())
    }

    /// The directory the Cayenne catalog is stored in for `acceleration`.
    ///
    /// The rule is [`util::spice_paths::cayenne_metastore_dir`], which the
    /// Spicepod validation in `app` applies to the same parameters, so a
    /// configuration that passes validation resolves here to the directory it was
    /// validated against.
    pub(crate) fn resolve_metadata_dir(acceleration: Option<&Acceleration>) -> String {
        let params = acceleration.map(|accel| &accel.params);
        let param = |key: &str| {
            params
                .and_then(|params| params.get(key))
                .map(String::as_str)
        };
        util::spice_paths::cayenne_metastore_dir(
            param("cayenne_file_path"),
            param("cayenne_metadata_dir"),
        )
    }

    /// Delete an acceleration's data directory, having first proved it holds no Cayenne
    /// metastore.
    ///
    /// Every teardown goes through here rather than calling `remove_dir_all` beside its
    /// own copy of the proof, so a teardown path added later cannot forget one half of
    /// it. Both halves are needed and neither implies the other:
    ///
    /// - [`Self::ensure_metastore_outside_data_dir`] answers for the metastore this
    ///   dataset's params name, including one that only exists once Cayenne creates it,
    ///   and including one reached through a symlink it would recreate.
    /// - [`metastore_file_under`] answers for a metastore that is on disk under the
    ///   directory whoever configured it — another dataset, or a configuration nothing
    ///   names any more. Nothing on the params path can see those.
    async fn remove_acceleration_data_dir(
        source: &dyn AccelerationSource,
        data_dir: &str,
    ) -> Result<()> {
        Self::ensure_metastore_outside_data_dir(source, data_dir).await?;
        Self::ensure_no_catalog_under_data_dir(source, data_dir).await?;

        let failed = |source_error| Error::AccelerationDataDirRemovalFailed {
            table_name: source.name().to_string(),
            data_dir: data_dir.to_string(),
            source: source_error,
        };
        // The state location, or the object-native metastore in it, can be inside
        // this directory: a dataset named `cayenne` keeps its data in
        // `.spice/data/cayenne/` by default, which is also where the default
        // location's object-native metastore keeps everything (`v1/`), and a location
        // can be configured inside any dataset's directory. Whichever of them is inside
        // is kept, with the path to it, and the rest is removed: the dataset's own
        // tables are directories named by table id, never `v1`.
        if let Some(kept) = Self::state_kept_under(source, Path::new(data_dir)).await {
            remove_all_but(Path::new(data_dir), &kept)
                .await
                .map_err(failed)?;
            return Ok(());
        }
        tokio::fs::remove_dir_all(data_dir).await.map_err(failed)?;
        Ok(())
    }

    /// The local state location, or the object-native metastore in it
    /// (`<location>/cayenne/v1`), when it is inside `data_dir`: the location when it
    /// is, else the metastore when that is. `None` for a location in an object store,
    /// or one that `data_dir` does not contain.
    async fn state_kept_under(source: &dyn AccelerationSource, data_dir: &Path) -> Option<PathBuf> {
        let location = effective_state_location(&source.app()).ok()?;
        let location = url::Url::parse(&location.location)
            .ok()?
            .to_file_path()
            .ok()?;
        let data_dir = tokio::fs::canonicalize(data_dir).await.ok()?;
        let location = tokio::fs::canonicalize(&location).await.unwrap_or(location);
        if location != data_dir && location.starts_with(&data_dir) {
            return Some(location);
        }
        let store = location.join("cayenne").join(OBJECT_NATIVE_STORE_DIR);
        (store.starts_with(&data_dir) && path_exists(&store).await).then_some(store)
    }

    /// What to remove when `table_name`'s acceleration is torn down: `data_dir`, or only the
    /// table's own files in it when another table keeps files there. A data directory is
    /// named after its dataset with `.` and `/` replaced by `_`, so `sales.orders` and
    /// `sales_orders` share one. Read before the table is dropped, while the catalog still
    /// names its partitions.
    async fn teardown(
        source: &dyn AccelerationSource,
        catalog: &dyn cayenne::MetadataCatalog,
        table_name: &str,
        stored: Option<&cayenne::metadata::TableMetadata>,
        data_dir: &str,
    ) -> Result<Teardown, Box<dyn std::error::Error + Send + Sync>> {
        // Decided even for a directory that is absent now: another dataset can create it
        // before this one's removal runs.
        if absolute_data_dir(data_dir).boxed()?.is_none() {
            return Ok(Teardown::default());
        }
        if Self::configured_for_another_dataset(source, data_dir).await?
            || holds_another_table(catalog, table_name, data_dir).await?
        {
            return match stored {
                Some(stored) => Self::own_files(catalog, table_name, stored).await,
                None => Ok(Teardown {
                    dirs: vec![],
                    shared: Some(vec![]),
                }),
            };
        }
        Ok(Teardown {
            dirs: vec![data_dir.to_string()],
            shared: None,
        })
    }

    /// Only the table's own files: its directories, its partitions', and the journals
    /// naming them.
    async fn own_files(
        catalog: &dyn cayenne::MetadataCatalog,
        table_name: &str,
        stored: &cayenne::metadata::TableMetadata,
    ) -> Result<Teardown, Box<dyn std::error::Error + Send + Sync>> {
        let dirs = object_store_table_prefixes(catalog, table_name, stored)
            .await
            .boxed()?;
        let own: HashSet<&str> = dirs
            .iter()
            .filter_map(|dir| dir.trim_end_matches('/').rsplit('/').next())
            .collect();
        let journals = match absolute_data_dir(&stored.path).boxed()? {
            Some(root) => cayenne::PartitionedWal::read_all_in(&root).await.boxed()?,
            None => vec![],
        };
        let journals = journals
            .into_iter()
            .filter(|(journal, _)| {
                journal
                    .partitions
                    .iter()
                    .any(|partition| own.contains(partition.table_id.as_str()))
            })
            .map(|(_, path)| path)
            .collect();
        Ok(Teardown {
            dirs,
            shared: Some(journals),
        })
    }

    /// Removes what [`Self::teardown`] chose. For a shared directory this goes before the
    /// table's rows: only they say which files are its own, so a retry after a failure
    /// here still finds them.
    async fn remove_teardown(
        source: &dyn AccelerationSource,
        table_name: &str,
        teardown: &Teardown,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Self::remove_local_data_dirs(source, table_name, &teardown.dirs).await?;
        for journal in teardown.shared.iter().flatten() {
            tokio::fs::remove_file(journal).await.boxed()?;
        }
        Ok(())
    }

    /// Whether another dataset or view of the app is configured to keep its Cayenne
    /// files in `data_dir`, or in a directory inside it.
    async fn configured_for_another_dataset(
        source: &dyn AccelerationSource,
        data_dir: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let app = source.app();
        let accelerations = app
            .datasets
            .iter()
            .map(|dataset| (&dataset.name, dataset.acceleration.as_ref()))
            .chain(
                app.views
                    .iter()
                    .map(|view| (&view.name, view.acceleration.as_ref())),
            );
        let own_name = source.name().to_string();
        let data_dir = directory_forms(data_dir).await.boxed()?;
        let default_base = spice_data_base_path();
        let mut bases: HashMap<String, Vec<PathBuf>> = HashMap::new();
        for (name, acceleration) in accelerations {
            let Some(acceleration) = acceleration.filter(|acceleration| acceleration.enabled)
            else {
                continue;
            };
            if *name == own_name || TableReference::parse_str(name) == *source.name() {
                continue;
            }
            let base = acceleration
                .params
                .as_ref()
                .and_then(|params| params.data.get("cayenne_file_path"))
                .map_or_else(
                    || default_base.clone(),
                    spicepod::param::ParamValue::as_string,
                );
            if !bases.contains_key(&base) {
                let forms = directory_forms(&base).await.boxed()?;
                bases.insert(base.clone(), forms);
            }
            let folder = data_folder_name(name).to_lowercase();
            let configured: Vec<PathBuf> =
                bases[&base].iter().map(|base| base.join(&folder)).collect();
            if removal_reaches(&data_dir, &configured) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Removes each local directory among `dirs` that exists, through
    /// [`Self::remove_acceleration_data_dir`], to recreate `table_name`'s acceleration. A
    /// local location can be spelled as a `file://` URI: the directory it names is what
    /// exists, and what is removed.
    async fn remove_local_data_dirs(
        source: &dyn AccelerationSource,
        table_name: &str,
        dirs: &[String],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        for dir in dirs {
            if let Some(local_dir) = absolute_data_dir(dir).boxed()?
                && path_exists(&local_dir).await
            {
                let local_dir = local_dir.to_string_lossy().into_owned();
                Self::remove_acceleration_data_dir(source, &local_dir).await?;
                tracing::info!(
                    "Removed the Cayenne data directory '{local_dir}' of dataset '{table_name}' to recreate its acceleration"
                );
            }
        }
        Ok(())
    }

    /// Refuse when a Cayenne catalog is on disk under `data_dir`, whoever configured it.
    ///
    /// Called twice on every teardown, and both calls are load-bearing. At the delete it
    /// is the proof [`Self::remove_acceleration_data_dir`] rests on. *Before* the
    /// teardown's catalog mutations it is a preflight, because both teardown paths drop
    /// this dataset's rows from the metastore before they reach the directory: a refusal
    /// raised only at the delete would leave the rows gone and the files still there —
    /// the half-torn-down state the ordering comment at each call site exists to prevent.
    /// The preflight cannot make the delete-time call redundant, since the directory can
    /// change in between (#13109), and the delete-time call cannot make the preflight
    /// redundant, since by then the catalog rows are already gone.
    ///
    /// Reads `data_dir` exactly as written, with neither the object-store exemption nor
    /// the `file:` stripping [`overlapping_metastore_dir`] applies. Both would make the
    /// proof describe a different tree from the one that gets deleted: `is_local_path` is
    /// a substring test, so a local directory whose name merely contains `://` would be
    /// waved through while `remove_dir_all` still walked it; and `remove_dir_all` — like
    /// the existence test each delete is gated on — is handed the string itself. A path that
    /// is genuinely remote is simply absent from the filesystem, and the walk answers
    /// `None` for it at the cost of one `stat`.
    async fn ensure_no_catalog_under_data_dir(
        source: &dyn AccelerationSource,
        data_dir: &str,
    ) -> Result<()> {
        let found = metastore_file_under(Path::new(data_dir), Self::vnext_enabled(source)?)
            .await
            .map_err(|source_error| Error::MetastoreScanFailed {
                table_name: source.name().to_string(),
                data_dir: data_dir.to_string(),
                source: source_error,
            })?;
        if let Some(metastore_path) = found {
            return Err(Error::MetastoreFileInsideDataDir {
                table_name: source.name().to_string(),
                data_dir: data_dir.to_string(),
                metastore_path: metastore_path.to_string_lossy().into_owned(),
            });
        }
        Ok(())
    }

    fn resolve_storage_config(&self, source: &dyn AccelerationSource) -> Result<String> {
        let paths = self
            .cayenne_data_dirs_multi_zone(source)
            .boxed()
            .context(AccelerationCreationFailedSnafu)?;

        paths
            .first()
            .cloned()
            .ok_or_else(|| Error::InvalidConfiguration {
                detail: Arc::from("Unable to resolve Cayenne storage path"),
            })
    }

    pub(crate) fn get_unsupported_type_action(
        source: &dyn AccelerationSource,
    ) -> UnsupportedTypeAction {
        // Check if unsupported_type_action is specified in acceleration params
        if let Some(acceleration) = source.acceleration()
            && let Some(action_str) = acceleration
                .params
                .get("cayenne_unsupported_type_action")
                .or_else(|| acceleration.params.get("unsupported_type_action"))
        {
            match action_str.to_lowercase().as_str() {
                "error" => return UnsupportedTypeAction::Error,
                "warn" => return UnsupportedTypeAction::Warn,
                "ignore" => return UnsupportedTypeAction::Ignore,
                "string" => return UnsupportedTypeAction::String,
                _ => {
                    tracing::warn!(
                        "Invalid unsupported_type_action value '{}', defaulting to 'error'",
                        action_str
                    );
                }
            }
        }
        // Default to Error - fail fast when encountering unsupported types
        // This provides clear feedback about schema compatibility issues
        UnsupportedTypeAction::Error
    }

    /// Parse Vortex encoding configuration from acceleration parameters.
    /// This allows fine-grained control over which SIMD-optimized encodings to use.
    ///
    #[cfg(test)]
    async fn get_vortex_config(
        table_name: &str,
        source: &dyn AccelerationSource,
    ) -> Result<cayenne::metadata::VortexConfig> {
        let small_write = source
            .acceleration()
            .is_some_and(|acceleration| uses_small_write_refresh_profile(source, acceleration));
        let workload = autotune::WorkloadProfile::hardware_only(small_write);
        Self::get_vortex_config_with_footer_cache(table_name, source, None, &workload).await
    }

    async fn table_config(
        &self,
        table_name: &str,
        source: &dyn AccelerationSource,
        workload: &autotune::WorkloadProfile,
    ) -> Result<cayenne::metadata::VortexConfig> {
        let mut config = Self::get_vortex_config_with_footer_cache(
            table_name,
            source,
            self.footer_cache_mb,
            workload,
        )
        .await?;
        config.spill_compression = self.spill_compression;
        Ok(config)
    }

    async fn get_vortex_config_with_footer_cache(
        table_name: &str,
        source: &dyn AccelerationSource,
        footer_cache_mb: Option<usize>,
        workload: &autotune::WorkloadProfile,
    ) -> Result<cayenne::metadata::VortexConfig> {
        let mut config = cayenne::metadata::VortexConfig {
            footer_cache_mb,
            // Default the query/scan path to native Arrow types (Utf8/Binary).
            force_view_read_schema: false,
            ..Default::default()
        };
        if let Some(acceleration) = source.acceleration()
            && let Some(v) = acceleration.params.get("cayenne_force_view_types")
        {
            // Any value other than `false` enables view types
            config.force_view_read_schema = !v.trim().eq_ignore_ascii_case("false");
        }
        if let Some(acceleration) = source.acceleration()
            && let Some(v) = acceleration.params.get("cayenne_integrity_checksums")
        {
            // Opt in to end-to-end WAL/data-file integrity checksums. Any value
            // other than `false` enables the feature; unset keeps it off.
            config.integrity_checksums = !v.trim().eq_ignore_ascii_case("false");
            // Local data-file digests are on unless the param is explicitly
            // `false`, which opts out of every integrity check.
            config.data_file_digests = config.integrity_checksums;
        }

        // Auto-tune the memory-/cpu-/storage-sensitive Vortex knobs from a
        // single detected host profile so they move together for the host
        // instead of being set in isolation. Every numeric knob below also
        // accepts the literal `auto` (or being left unset) to opt into this
        // derivation; an explicit value always overrides it. See `autotune`.
        if let Some(acceleration) = source.acceleration() {
            let is_s3 = acceleration
                .params
                .get("cayenne_s3_zone_ids")
                .is_some_and(|v| !v.trim().is_empty())
                || acceleration
                    .params
                    .get("cayenne_file_path")
                    .is_some_and(|p| p.starts_with("s3://"));
            let small_write = uses_small_write_refresh_profile(source, acceleration);

            // Detect the host profile once: cores, cgroup-aware memory, and the
            // storage medium under both the Vortex data files and the metastore
            // (where the inline-memtable BLOBs live and the per-scan re-read cost
            // is paid). A remote (`s3://`) or empty data path classifies as
            // Unknown — correct, since the storage-aware file-size override below
            // is skipped for object stores. `*_dir` may be a `file://` URI, so
            // strip the scheme before probing the real filesystem path.
            // An object-store data path has no local volume to probe.
            let data_dir = Self::configured_cayenne_data_dir(source)
                .ok()
                .filter(|dir| !cayenne::is_object_store_path(dir));
            let metadata_dir = CayenneAccelerator::resolve_metadata_dir(Some(acceleration));
            let hw = autotune::HardwareProfile::detect(
                acceleration.storage_profile,
                data_dir.as_deref().map_or("", fs_probe_path),
                fs_probe_path(&metadata_dir),
            )
            .await;

            // Thread the detected storage medium + measured throughput onto the
            // Cayenne config so the closed-loop tuner reasons over them. Previously
            // these were left at the `StorageClass::Unknown` default (never wired
            // from `hw`), so the loop applied the EBS slow-tier bias even on local
            // NVMe; mapping the real class fixes that, and the measured throughput
            // refines the class into a *continuous* bias (see `tuning::tier_scale`).
            config.data_storage_class = to_cayenne_storage_class(hw.data_storage);
            config.metastore_storage_class = to_cayenne_storage_class(hw.metastore_storage);
            config.data_storage_write_mbps = hw.data_perf.write_mbps;
            config.metastore_storage_write_mbps = hw.metastore_perf.write_mbps;

            // Bound the process-global encode budget by the instance EBS write
            // bandwidth: a single EBS volume is a shared, bandwidth-bounded pipe, so
            // many parallel uploads to it just fan out small files without adding
            // throughput (the regression that made a lag-violated EBS table keep
            // ADDING write shards). Only ever lowers the budget; local NVMe /
            // instance store propose no cap.
            if let Some(cap) = hw.ebs_upload_concurrency_cap() {
                cayenne::cap_global_encode_concurrency(cap);
            }
            // T-family burstable CPU (IMDS): the tuner withholds CPU-stealing moves
            // at a lower busy-fraction, since CPU credits deplete under sustained
            // load and throttle the vCPUs to a low baseline.
            cayenne::set_cpu_burstable(hw.burstable);

            // Low-disk startup warning: a full data/spill volume turns a
            // memory-pressure spill into a crash. Best-effort, once per path.
            if let Some(dir) = data_dir.as_deref() {
                warn_if_low_disk("data", fs_probe_path(dir)).await;
            }
            warn_if_low_disk("metastore", fs_probe_path(&metadata_dir)).await;

            // Storage-aware target Vortex file size on local disk (the `auto`
            // baseline): smaller files reduce write amplification on EBS-class
            // network storage; larger files improve scan throughput on RAM-backed
            // mounts. On S3, where objects are immutable and billed per request
            // (no fsync), a larger default cuts object count and per-request cost.
            // An explicit operator value (or `auto`) is then applied on top.
            if !is_s3 && let Some(size_mb) = hw.target_file_size_mb_override() {
                config.target_vortex_file_size_mb = size_mb;
            } else if is_s3 {
                // S3 favors large immutable objects: default to 512 MiB (2× the
                // local default) when the operator hasn't set a size.
                config.target_vortex_file_size_mb = config.target_vortex_file_size_mb.max(512);
            }
            config.target_vortex_file_size_mb = autotune::auto_or_usize(
                acceleration,
                &["cayenne_target_file_size_mb"],
                config.target_vortex_file_size_mb,
            );

            // Inline-memtable flush caps scale with memory + the metastore's
            // storage medium on every profile whose inline tier accumulates writes
            // until a flush; the others keep the floor (the caps are then ignored
            // downstream, or bind on a single entry).
            let inline_flush_caps =
                if refresh_write_profile(source, acceleration).accumulates_inline_writes() {
                    hw.inline_flush_caps(workload)
                } else {
                    autotune::InlineFlushCaps::FLOOR
                };
            apply_refresh_mode_defaults(&mut config, source, acceleration, inline_flush_caps);

            // In-RAM CDC tier caps (`cdc_durability: memory`) scale with host
            // memory only — see `autotune::HardwareProfile::mem_tier_caps`.
            // Derived for the small-write/CDC profile (memory mode is forced
            // back to `file` for every other profile below, where these knobs
            // are inert); explicit operator params still override in the
            // param-resolution pass below. The age cap and checkpoint interval
            // deliberately keep their static defaults: they are time-domain
            // durability bounds (crash-replay window / slot-ack cadence), not
            // hardware-capacity quantities.
            if small_write {
                let tier_caps = hw.mem_tier_caps();
                config.cdc_mem_tier_max_bytes = tier_caps.max_bytes;
                config.cdc_mem_tier_min_flush_bytes = tier_caps.min_flush_bytes;
            }

            // Vortex segment cache: one cache serves every table, so its budget is
            // set once at the runtime level and a per-table value has nothing to
            // size. This memory-aware default only reaches a process with no
            // installed cache (an embedded host that skips the runtime builder).
            config.segment_cache_mb = hw.segment_cache_mb();
            // Report on the key being *present*, not on it parsing: `read_knob`
            // folds `auto` and malformed values alike into `Knob::Auto`, so
            // matching on `Set` would leave those operators unaware their setting
            // no longer does anything.
            if let Some(requested_mb) = acceleration.params.get("cayenne_segment_cache_mb") {
                tracing::warn!(
                    "Dataset {table_name}: acceleration.params.cayenne_segment_cache_mb={requested_mb} is ignored. The Vortex segment cache is now a single budget shared by every table instead of one cache per table, so a per-table size has nothing to size. To control it, set runtime.params.cayenne_segment_cache_mb (in MB; 0 disables caching). See: https://spiceai.org/docs/components/data-accelerators/cayenne"
                );
            }

            // PK keyset cache: `auto`/unset → memory-derived default; 0 → warn +
            // minimum 1 MiB (mirroring upload_concurrency); else the operator value.
            config.pk_keyset_cache_mb = Some(
                match autotune::read_knob(
                    acceleration,
                    &["cayenne_pk_keyset_cache_mb", "pk_keyset_cache_mb"],
                ) {
                    autotune::Knob::Auto => hw.pk_keyset_cache_mb(workload),
                    autotune::Knob::Set(0) => {
                        tracing::warn!(
                            "Invalid cayenne_pk_keyset_cache_mb value of 0. Using minimum value of 1 MB."
                        );
                        1
                    }
                    autotune::Knob::Set(mb) => mb,
                },
            );

            // Intra-file scan concurrency: `auto` derives it from target
            // partitions and the planned file count, `off` decodes serially, an
            // explicit count pins it. The scan charges the query pool for every
            // concurrent split, so this is the lever for trading resident decode
            // memory against scan throughput without moving the whole query
            // fan-out via `runtime.query.target_partitions`.
            //
            // A bad value FAILS the dataset rather than warning and continuing.
            // The siblings below fall back to their defaults, but this one bounds
            // memory: falling back would resolve a value meant to REDUCE the
            // fan-out into `auto`, the widest one, and surface as pool exhaustion
            // under load rather than as the typo it is.
            if let Some(concurrency_str) = acceleration.params.get("cayenne_scan_concurrency") {
                config.scan_concurrency = concurrency_str
                    .parse::<cayenne::metadata::ScanConcurrency>()
                    .ok()
                    .context(InvalidScanConcurrencySnafu {
                        table_name,
                        value: concurrency_str,
                    })?;
            }

            // Parse compression strategy
            if let Some(strategy_str) = acceleration.params.get("cayenne_compression_strategy") {
                match strategy_str.to_lowercase().as_str() {
                    "btrblocks" => {
                        config.compression_strategy =
                            cayenne::metadata::CompressionStrategy::Btrblocks;
                    }
                    "zstd" => {
                        config.compression_strategy = cayenne::metadata::CompressionStrategy::Zstd;
                    }
                    _ => {
                        tracing::warn!(
                            "Dataset '{table_name}' contains an invalid `cayenne_compression_strategy` - '{strategy_str}'. Only options of 'btrblocks' or 'zstd' are supported. Defaulting to 'btrblocks'",
                        );
                    }
                }
            }

            // Parse delta-write encoding level ('auto' or 0..=10, zstd-style).
            // Applies only to fresh delta writes; compaction outputs always use
            // the full default encoding. See `cayenne::metadata::DeltaEncoding`.
            if let Some(encoding_str) = acceleration.params.get("cayenne_delta_encoding") {
                match encoding_str.parse::<cayenne::metadata::DeltaEncoding>() {
                    Ok(encoding) => {
                        config.delta_encoding = encoding;
                    }
                    Err(reason) => {
                        tracing::warn!(
                            "Dataset '{table_name}' contains an invalid `cayenne_delta_encoding` - {reason}. Defaulting to 'auto'.",
                        );
                    }
                }
            }

            // In-memory CDC tier PK-hash shard count (intra-apply fan-out on the
            // `cdc_durability: memory` path). Default 1 = the unchanged serial
            // path; N>1 partitions the PK space into N independent serial
            // domains. Clamped to >=1 in `Table::new_internal`.
            config.cdc_mem_tier_shards = autotune::auto_or_usize(
                acceleration,
                &["cayenne_cdc_mem_tier_shards", "cdc_mem_tier_shards"],
                config.cdc_mem_tier_shards,
            )
            .max(1);

            if let Some((key, value)) = ["cayenne_pk_conflict_detection", "pk_conflict_detection"]
                .iter()
                .find_map(|key| acceleration.params.get(*key).map(|value| (*key, value)))
            {
                if let Some(mode) = cayenne::metadata::PkConflictDetection::parse(value) {
                    config.pk_conflict_detection = mode;
                } else {
                    tracing::warn!(
                        "Dataset '{table_name}' contains an invalid `{key}` value: '{value}'. Expected one of: auto, none. Defaulting to auto."
                    );
                }
            }

            if let Some((key, value)) = ["cayenne_deletion_mode", "deletion_mode"]
                .iter()
                .find_map(|key| acceleration.params.get(*key).map(|value| (*key, value)))
            {
                if let Some(mode) = cayenne::metadata::DeletionMode::parse(value) {
                    config.deletion_mode = mode;
                } else {
                    tracing::warn!(
                        "Dataset '{table_name}' contains an invalid `{key}` value: '{value}'. Expected one of: auto, key, position. Defaulting to auto."
                    );
                }
            }

            // Auto-resolve the deletion mode for delete-receiving CDC tables:
            // under `refresh_mode: changes`, position mode is pathological when
            // DELETE events arrive continuously — position-delete compaction
            // must serialize with writers (`try_lock`), so a continuously
            // written table starves its own compaction and file count grows
            // unboundedly, while key mode compacts concurrently with writers
            // and rides the in-memory CDC tier. A schema-time auto cannot know
            // the delete rate, so prefer the mode that degrades gracefully in
            // both cases. Gated strictly: only an unresolved `auto`, only the
            // changes/CDC refresh mode, and only when a primary key exists
            // (key mode requires one) — explicit `position`/`key` configs and
            // every non-CDC profile keep their config as-is.
            // The mode as configured, before this and the datalake pin below resolve
            // `auto`: the auto-tuned config line names it with the reason.
            let configured_deletion_mode = config.deletion_mode;
            if config.deletion_mode == cayenne::metadata::DeletionMode::Auto
                && acceleration.refresh_mode == Some(RefreshMode::Changes)
                && workload.has_primary_key
            {
                config.deletion_mode = cayenne::metadata::DeletionMode::Key;
            }

            // `auto` keeps a small primary-key table on position deletes, compacted
            // whole alongside its writes, only where compaction can do that without
            // slowing queries and writes: on Linux, with 8 or more physical CPU cores
            // (`cayenne::auto_key_deletes_reason`). Elsewhere the table stays `auto`
            // but keeps key deletes from the start, so it never records a position
            // delete and still reclaims, by `auto`'s paced whole-table rewrite,
            // deletes of rows the bake cannot reach. The auto-tuned config line below
            // names the choice and its reason.
            let auto_key_deletes = cayenne::auto_key_deletes_reason();
            if config.deletion_mode == cayenne::metadata::DeletionMode::Auto
                && workload.has_primary_key
                && auto_key_deletes.is_some()
            {
                config.auto_keeps_key_deletes = true;
            }

            // CDC durability mode (file | memory). Memory mode appends CDC
            // batches to an in-RAM tier and defers the source slot ack to a
            // checkpoint; it is only meaningful for the small-write/CDC
            // profile, so it is forced back to `file` for other profiles
            // below. Memory is the DEFAULT (A/B-validated faster than `file`
            // on the CDC profile end-to-end: analytical QPH, replication lag,
            // and disk footprint, at identical convergence); `file` remains
            // the explicit conservative opt-out.
            let mut cdc_durability_explicit = false;
            if workload.placement == autotune::DataPlacement::StateLocation {
                // In the state location a CDC row is visible once its commit lands
                // there, on the writer as on every replica: every apply commits
                // before its rows are served or its source position acknowledged,
                // so the in-memory tier never holds rows. `cayenne_cdc_durability`
                // is ignored, with a warning when the dataset opens.
                config.cdc_durability = cayenne::metadata::CdcDurability::File;
            } else if let Some((key, value)) = CDC_DURABILITY_PARAMS
                .iter()
                .find_map(|key| acceleration.params.get(*key).map(|value| (*key, value)))
            {
                if let Some(mode) = cayenne::metadata::CdcDurability::parse(value) {
                    config.cdc_durability = mode;
                    cdc_durability_explicit = true;
                } else {
                    tracing::warn!(
                        "Dataset '{table_name}' contains an invalid `{key}` value: '{value}'. Expected one of: file, memory. Using the default (memory, eligibility-gated)."
                    );
                }
            }
            if config.cdc_durability.is_memory()
                && !uses_small_write_refresh_profile(source, acceleration)
            {
                // Warn only when memory was explicitly requested: memory is
                // the DEFAULT now, so every full/snapshot-profile dataset
                // lands here by design and silently keeps the durable path.
                if cdc_durability_explicit {
                    tracing::warn!(
                        "Dataset '{table_name}' set `cayenne_cdc_durability: memory` but is not using the small-write/CDC refresh profile (refresh_mode: changes/caching, or append with refresh_check_interval <= 5m). In-memory CDC durability only applies to that profile; using `file`."
                    );
                }
                config.cdc_durability = cayenne::metadata::CdcDurability::File;
            }
            config.cdc_mem_tier_max_bytes = autotune::auto_or_i64(
                acceleration,
                &["cayenne_cdc_mem_tier_max_bytes", "cdc_mem_tier_max_bytes"],
                config.cdc_mem_tier_max_bytes,
            );
            config.cdc_mem_tier_max_age_ms = autotune::auto_or_u64(
                acceleration,
                &["cayenne_cdc_mem_tier_max_age_ms", "cdc_mem_tier_max_age_ms"],
                config.cdc_mem_tier_max_age_ms,
            );
            config.cdc_mem_tier_min_flush_bytes = autotune::auto_or_i64(
                acceleration,
                &[
                    "cayenne_cdc_mem_tier_min_flush_bytes",
                    "cdc_mem_tier_min_flush_bytes",
                ],
                config.cdc_mem_tier_min_flush_bytes,
            );
            config.cdc_mem_tier_checkpoint_interval_ms = autotune::auto_or_u64(
                acceleration,
                &[
                    "cayenne_cdc_mem_tier_checkpoint_interval_ms",
                    "cdc_mem_tier_checkpoint_interval_ms",
                ],
                config.cdc_mem_tier_checkpoint_interval_ms,
            );
            config.cdc_mem_tier_seal_age_ms = autotune::auto_or_u64(
                acceleration,
                &[
                    "cayenne_cdc_mem_tier_seal_age_ms",
                    "cdc_mem_tier_seal_age_ms",
                ],
                config.cdc_mem_tier_seal_age_ms,
            );

            // A partitioned table is excluded here, where the config is built,
            // rather than only where the partition wrapper is: this same config
            // opens the PARENT catalog entry, which is created first. Leaving
            // evolution on for that open lets the catalog widen the parent's
            // stored schema while every partition keeps its own — the accelerated
            // table then advertises a schema its data does not have, which is the
            // silent narrowing cast of #12999 reached through the open path
            // instead of `evolve_table_schema`. A partitioned table that keeps its
            // partitions in one table, tagging each file with its key, evolves as
            // an unpartitioned one does: `create_cayenne_table_provider` sets it.
            config.schema_evolution = if acceleration.partition_by.is_empty() {
                schema_evolution_mode(source, acceleration)
            } else {
                cayenne::metadata::SchemaEvolutionMode::Disabled
            };

            // Parse sort columns
            if let Some(sort_cols_str) = acceleration
                .params
                .get("cayenne_sort_columns")
                .or_else(|| acceleration.params.get("sort_columns"))
            {
                config.sort_columns = sort_cols_str
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            }

            // Provenance of the sort order. Schema inference sets this to
            // `inferred` when it fills `cayenne_sort_columns` itself; an operator
            // who configured the sort order explicitly leaves it absent, which
            // defaults to `user` (authoritative). Only an authoritative order may
            // shadow the hot filter columns observed on scans — see
            // `SortColumnsOrigin`. Unrecognized values fall back to the
            // conservative `user`, which preserves pre-existing behavior.
            if let Some(origin) = acceleration
                .params
                .get("cayenne_sort_columns_origin")
                .or_else(|| acceleration.params.get("sort_columns_origin"))
                && origin.trim().eq_ignore_ascii_case("inferred")
            {
                config.sort_columns_origin = cayenne::metadata::SortColumnsOrigin::Inferred;
            }

            // Parse shard key columns (the hash-clustering key for intra-write
            // sharding; the engine derives it from the primary key when unset)
            if let Some(shard_cols_str) = acceleration
                .params
                .get("cayenne_shard_key_columns")
                .or_else(|| acceleration.params.get("shard_key_columns"))
            {
                config.shard_key_columns = shard_cols_str
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            }

            // Datalake / cold object-store tier (storage-cascade bottom tier).
            // Presence of a non-empty `cayenne_datalake_location` enables it; the
            // rest tune the clustering key, cold file size, and the warm→cold
            // promotion trigger.
            if let Some(loc) = acceleration.cayenne_datalake_location() {
                config.cold_tier_location = Some(loc.to_string());
            }
            if let Some(cols) = acceleration.params.get("cayenne_cluster_by") {
                config.cluster_by = cols
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            }
            // Numeric cold knobs go through the same `auto_or_*` helpers as the
            // warm tuning params, so they honor `auto`, warn on invalid input,
            // and clamp consistently with the rest of the config surface.
            config.cold_target_file_size_mb = autotune::auto_or_usize(
                acceleration,
                &["cayenne_datalake_target_file_size_mb"],
                config.cold_target_file_size_mb,
            )
            .max(1);
            config.cold_tier_warm_max_bytes = autotune::auto_or_i64(
                acceleration,
                &["cayenne_datalake_warm_max_bytes"],
                config.cold_tier_warm_max_bytes,
            );
            config.cold_tier_warm_max_files = autotune::auto_or_usize(
                acceleration,
                &["cayenne_datalake_warm_max_files"],
                config.cold_tier_warm_max_files,
            );
            config.cold_tier_background_interval_ms = autotune::auto_or_u64(
                acceleration,
                &["cayenne_datalake_tiering_check_interval_ms"],
                config.cold_tier_background_interval_ms,
            );
            config.cold_tier_gc_interval_ms = autotune::auto_or_u64(
                acceleration,
                &["cayenne_datalake_gc_interval_ms"],
                config.cold_tier_gc_interval_ms,
            );
            // Default promotion trigger when the tier is enabled but neither
            // expert trigger is set (both `VortexConfig` defaults are 0 = never
            // promote, which would leave a location-only config silently
            // inert): promote once warm accumulates 16 target cold files'
            // worth of data. Data is sorted per clustering run, so a larger
            // accumulation yields better zone-map pruning in the written files.
            if config.cold_tier_enabled()
                && config.cold_tier_warm_max_bytes == 0
                && config.cold_tier_warm_max_files == 0
            {
                config.cold_tier_warm_max_bytes = i64::try_from(
                    config
                        .cold_target_file_size_mb
                        .saturating_mul(16 * 1024 * 1024),
                )
                .unwrap_or(i64::MAX);
                tracing::info!(
                    "Dataset '{table_name}': warm-tier data will move to the datalake once it reaches {} bytes (default). Set 'cayenne_datalake_warm_max_bytes' to override.",
                    config.cold_tier_warm_max_bytes
                );
            }
            // The datalake (cold) tier requires key-based deletes: position
            // deletes are file-path scoped and cannot survive the warm→cold
            // rewrite. Pinning an unresolved `auto` to `key` here is redundant
            // with the engine's own resolution (a primary key already resolves
            // to `key`, and this branch requires one), but it keeps the stored
            // config self-describing for a datalake table. An EXPLICIT
            // `position` is left as-is and rejected with a structured error at
            // registration (`validate_datalake_table_options`) — never silently
            // overridden.
            // Must run AFTER cayenne_datalake_location is parsed above.
            if config.cold_tier_enabled()
                && workload.has_primary_key
                && config.deletion_mode == cayenne::metadata::DeletionMode::Auto
            {
                config.deletion_mode = cayenne::metadata::DeletionMode::Key;
                tracing::warn!(
                    "Dataset '{table_name}': auto-resolved cayenne_deletion_mode to 'key' (the datalake tier requires key-based deletes)."
                );
            }

            // Upload concurrency: `auto`/unset keeps the available-parallelism
            // default; 0 → warn + minimum 1. The aggregate across all tables is
            // separately bounded by the process-global encode budget.
            match autotune::read_knob(
                acceleration,
                &["cayenne_upload_concurrency", "upload_concurrency"],
            ) {
                autotune::Knob::Auto => {}
                autotune::Knob::Set(0) => {
                    tracing::warn!(
                        "Invalid cayenne_upload_concurrency value of 0. Using minimum value of 1."
                    );
                    config.upload_concurrency = 1;
                }
                autotune::Knob::Set(n) => config.upload_concurrency = n,
            }

            // Write concurrency: `auto`/unset leaves the per-write default
            // (session target_partitions, capped at the CPU budget's core count
            // and the global encode budget); 0 → warn + minimum 1.
            match autotune::read_knob(
                acceleration,
                &["cayenne_write_concurrency", "write_concurrency"],
            ) {
                autotune::Knob::Auto => {}
                autotune::Knob::Set(0) => {
                    tracing::warn!(
                        "Invalid cayenne_write_concurrency value of 0. Using minimum value of 1."
                    );
                    config.write_concurrency = Some(1);
                }
                autotune::Knob::Set(n) => config.write_concurrency = Some(n),
            }

            config.compaction_trigger_files = autotune::auto_or_usize(
                acceleration,
                &["cayenne_compaction_trigger_files"],
                config.compaction_trigger_files,
            );
            config.bake_deletion_index_trigger = autotune::auto_or_usize(
                acceleration,
                &["cayenne_bake_deletion_index_trigger"],
                config.bake_deletion_index_trigger,
            );
            config.compaction_trigger_protected_snapshots = autotune::auto_or_usize(
                acceleration,
                &["cayenne_compaction_trigger_protected_snapshots"],
                config.compaction_trigger_protected_snapshots,
            );
            config.compaction_trigger_snapshot_age_ms = autotune::auto_or_u64(
                acceleration,
                &["cayenne_compaction_trigger_snapshot_age_ms"],
                config.compaction_trigger_snapshot_age_ms,
            );
            config.compaction_max_levels = autotune::auto_or_usize(
                acceleration,
                &["cayenne_compaction_max_levels"],
                config.compaction_max_levels,
            );
            config.compaction_max_files_per_pick = autotune::auto_or_usize(
                acceleration,
                &["cayenne_compaction_max_files_per_pick"],
                config.compaction_max_files_per_pick,
            );

            config.inline_max_rows = autotune::auto_or_usize(
                acceleration,
                &["cayenne_inline_max_rows", "inline_max_rows"],
                config.inline_max_rows,
            );
            config.inline_max_bytes = autotune::auto_or_usize(
                acceleration,
                &["cayenne_inline_max_bytes", "inline_max_bytes"],
                config.inline_max_bytes,
            );
            config.inline_max_buffer_bytes = autotune::auto_or_usize(
                acceleration,
                &["cayenne_inline_max_buffer_bytes", "inline_max_buffer_bytes"],
                config.inline_max_buffer_bytes,
            );
            config.inline_flush_max_rows = autotune::auto_or_i64(
                acceleration,
                &[
                    "cayenne_inline_flush_max_rows",
                    "inline_flush_max_rows",
                    "cayenne_inline_memtable_max_rows",
                    "inline_memtable_max_rows",
                ],
                config.inline_flush_max_rows,
            );
            config.inline_flush_max_segments = autotune::auto_or_i64(
                acceleration,
                &[
                    "cayenne_inline_flush_max_segments",
                    "inline_flush_max_segments",
                    "cayenne_inline_memtable_max_segments",
                    "inline_memtable_max_segments",
                ],
                config.inline_flush_max_segments,
            );
            config.inline_flush_max_bytes = autotune::auto_or_i64(
                acceleration,
                &[
                    "cayenne_inline_flush_max_bytes",
                    "inline_flush_max_bytes",
                    "cayenne_inline_memtable_max_bytes",
                    "inline_memtable_max_bytes",
                ],
                config.inline_flush_max_bytes,
            );

            config.compaction_background_interval_ms = autotune::auto_or_u64(
                acceleration,
                &["cayenne_compaction_background_interval_ms"],
                config.compaction_background_interval_ms,
            );

            // Tuning mode (`runtime.adaptive_tuning`, runtime-wide): `disabled` derives the
            // knobs statically from the detected environment + inferred schema;
            // `enabled` also runs the closed-feedback loop that moves them within
            // the environment-derived [floor, ceiling]. the closed loop is reached ONLY by
            // asking for it there — unset and every other signal (inferred schema, a
            // configured `target_*`) resolve to `disabled`. Independently of the mode, an
            // explicit per-knob value overrides the derived one, and when `enabled`
            // it *pins* that knob so the loop leaves it alone.
            let app = source.app();
            let runtime_params = &app.runtime.params;
            config.dynamic_tuning = app.runtime.adaptive_tuning.is_enabled();
            // Inferred schema metadata SHARPENS the adaptive warm start (row_count/
            // table_bytes refine the memory sizing; inferred PK/index/sort metadata
            // feeds the query-health surface), but it is not REQUIRED for
            // `adaptive`: the controller relearns the observed mean row width from
            // live ingest and converges its actuators from the hardware-derived
            // warm start regardless. When the metadata is absent (the source may not
            // expose catalog metadata, or the connection role lacks read access),
            // note that the warm start is coarser but still let the closed loop run.
            if config.dynamic_tuning && !workload.inferred_metadata.is_present() {
                tracing::info!(
                    target: "spiced::acceleration::cayenne",
                    table = %table_name,
                    "`runtime.adaptive_tuning` is `enabled`: no inferred schema metadata available for this table (the source may not expose catalog metadata or the connection role lacks read access); starting from the hardware-derived config and adapting from observed ingest."
                );
            }
            // The targets are parsed first because the compaction fallback below mentions them.
            let targets = parse_tuning_targets(runtime_params);
            // Whether the operator asked for the closed loop, before any fallback turns it
            // off: targets are inert only when it was not asked for.
            let requested_adaptive = config.dynamic_tuning;
            // The closed-loop controller rides the per-table background compaction
            // task's tick; with that task disabled (interval == 0) it would never
            // run (nor emit the autotune gauges), so adaptive falls back to static tuning.
            if config.dynamic_tuning && config.compaction_background_interval_ms == 0 {
                tracing::warn!(
                    "{}",
                    compaction_fallback_warning(table_name, targets.any_set())
                );
                config.dynamic_tuning = false;
            }
            // Target-driven tuning: parse the high-level SLO targets from
            // `runtime.params` (runtime-wide; there is no per-dataset override).
            // Times are duration strings (`5s`/`1m`/`250ms`); QPH is a number. The
            // targets steer the closed loop but never ENABLE it: `adaptive` is reached
            // only by `runtime.adaptive_tuning: enabled`, so a target set without it is
            // inert and warns below. Query latency is stored in ms.
            config.goal_replication_lag_secs = targets.replication_lag_secs;
            config.goal_freshness_secs = targets.freshness_secs;
            config.goal_query_latency_ms = targets.query_latency_ms;
            config.goal_convergence_window_secs = targets.convergence_window_secs;
            config.goal_qph = targets.qph;
            let any_target = targets.any_set();
            // A target never switches the mode: `adaptive` is a preview feature and
            // is entered only by asking for it, so a target configured while the
            // loop is off is reported as ignored (below, under the newly-resolved
            // guard so a dataset that keeps failing to load does not repeat it)
            // rather than silently promoting the table into a different regime.
            let targets_are_inert = any_target && !requested_adaptive;
            if config.dynamic_tuning {
                tracing::warn!(
                    target: "spiced::acceleration::cayenne",
                    table = %table_name,
                    "`runtime.adaptive_tuning: enabled` is in preview; verify query correctness and performance before using it for production workloads"
                );
            }
            config.pinned_tuning_actuators = cayenne::metadata::PinnedTuningActuators {
                inline_flush: autotune::is_pinned(
                    acceleration,
                    &[
                        "cayenne_inline_flush_max_bytes",
                        "inline_flush_max_bytes",
                        "cayenne_inline_memtable_max_bytes",
                        "inline_memtable_max_bytes",
                        "cayenne_inline_flush_max_rows",
                        "inline_flush_max_rows",
                        "cayenne_inline_memtable_max_rows",
                        "inline_memtable_max_rows",
                        "cayenne_inline_flush_max_segments",
                        "inline_flush_max_segments",
                        "cayenne_inline_memtable_max_segments",
                        "inline_memtable_max_segments",
                    ],
                ),
                compaction_interval: autotune::is_pinned(
                    acceleration,
                    &["cayenne_compaction_background_interval_ms"],
                ),
                compaction_trigger: autotune::is_pinned(
                    acceleration,
                    &["cayenne_compaction_trigger_files"],
                ),
                bake_deletion_index_trigger: autotune::is_pinned(
                    acceleration,
                    &["cayenne_bake_deletion_index_trigger"],
                ),
                write_concurrency: autotune::is_pinned(
                    acceleration,
                    &["cayenne_write_concurrency", "write_concurrency"],
                ),
                mem_tier: autotune::is_pinned(acceleration, &["cayenne_cdc_mem_tier_max_bytes"]),
                target_file_size: autotune::is_pinned(
                    acceleration,
                    &["cayenne_target_file_size_mb"],
                ),
            };

            // Report the resolution once per *resolved configuration*, not once per
            // provider construction: this function runs on every
            // `create_external_table` / `create_cayenne_table_provider`, and a
            // dataset that keeps failing to load is rebuilt on every retry. Every
            // emit below is a pure function of `config` and `hw.cores`, so the one
            // fingerprint covers them all.

            // The catalog this table's metadata actually lives in. Printed because it is
            // the one input to Cayenne's identity that nothing else reports: a pod that
            // resolves a different path finds an empty metastore and creates a new table,
            // leaving the previous table's files on disk under its old id.
            let metastore_dir = Self::resolve_metadata_dir(source.acceleration());
            let fingerprint =
                auto_tuned_config_fingerprint(table_name, &metastore_dir, &hw, workload, &config);
            // A retired dataset parameter is not read, so say so once rather than leave the
            // operator assuming it took effect. It never changes the resolved config, so it
            // is deduplicated by its own key rather than by the config fingerprint below: a
            // reload that only adds one must still warn.
            for warning in unreported_retired_param_warnings(table_name, &acceleration.params) {
                tracing::warn!(target: "spiced::acceleration::cayenne", "{warning}");
            }
            if auto_tuned_config_is_newly_resolved(table_name, fingerprint) {
                // `cayenne_deletion_mode` as it resolves for this table, and why.
                let deletion_mode = cayenne::DeletionModeChoice::resolve(
                    configured_deletion_mode,
                    workload.has_primary_key,
                    if acceleration.refresh_mode == Some(RefreshMode::Changes) {
                        Some(cayenne::AutoKeyTableKind::Cdc)
                    } else {
                        cayenne::AutoKeyTableKind::of(
                            if !source.is_file_accelerated() {
                                cayenne::TableStorage::Memory
                            } else if is_s3 {
                                cayenne::TableStorage::ObjectStorage
                            } else {
                                cayenne::TableStorage::LocalDisk
                            },
                            !acceleration.partition_by.is_empty(),
                            config.cold_tier_enabled(),
                        )
                    },
                    auto_key_deletes,
                    config
                        .target_vortex_file_size_mb
                        .saturating_mul(1024 * 1024),
                );
                // A `target_*` SLO with the closed loop off does nothing, and it is easy
                // to set one and assume it took effect.
                if targets_are_inert {
                    tracing::warn!(
                        target: "spiced::acceleration::cayenne",
                        table = %table_name,
                        "`runtime.params.target_*` is set but `runtime.adaptive_tuning` is `disabled`, so dataset '{table_name}' ignores the targets. Set `runtime.adaptive_tuning` to `enabled` to enable target-seeking. See: https://spiceai.org/docs/reference/spicepod/runtime"
                    );
                }

                // Surface cross-parameter and out-of-range issues that parse cleanly
                // but won't behave as intended (silently clamped at use, or don't
                // compose with each other) — see `VortexConfig::config_warnings`.
                for warning in config.config_warnings(hw.cores) {
                    tracing::warn!(
                        "Dataset '{table_name}': {warning} For details, visit: https://spiceai.org/docs/components/data-accelerators/cayenne#configuration"
                    );
                }

                // One structured line per table recording the host basis and the
                // knobs `auto` resolved to, so an operator (or a benchmark sweep) can
                // see exactly what was chosen on this host — the observability that
                // makes "works regardless of the host machine" verifiable.
                tracing::info!(
                    target: "spiced::acceleration::cayenne",
                    table = %table_name,
                    cores = hw.cores,
                    total_mem_mib = hw.total_mem_bytes / (1024 * 1024),
                    data_storage = %hw.data_storage,
                    metastore_storage = %hw.metastore_storage,
                    metastore_dir = %metastore_dir,
                    runtime_footer_cache_mb = ?config.footer_cache_mb,
                    tuning = if config.dynamic_tuning { "adaptive" } else { "auto" },
                    // Inferred workload signals (from schema inference). When these are
                    // `None`/false the source exposed no inferred metadata for this
                    // table (no catalog access, or nothing to infer), so the data-aware
                    // sizing fell back to hardware-only — makes that immediately visible.
                    inferred_row_count = ?workload.row_count,
                    inferred_table_bytes = ?workload.table_bytes,
                    inferred_schema_present = workload.inferred_metadata.is_present(),
                    has_primary_key = workload.has_primary_key,
                    is_upsert = workload.is_upsert,
                    "Cayenne auto-tuned config: pk_keyset_cache={:?}MB, target_file_size={}MB, upload_concurrency={}, write_concurrency_override={:?}, sort_columns={:?}, compression_strategy={:?}, delta_encoding={}, pk_conflict_detection={}, deletion_mode={}, compaction_trigger_files={}, compaction_trigger_protected_snapshots={}, compaction_trigger_snapshot_age_ms={}, compaction_max_levels={}, compaction_max_files_per_pick={}, compaction_background_interval_ms={}, inline_max_rows={}, inline_max_bytes={}, inline_max_buffer_bytes={}, inline_flush_max_rows={}, inline_flush_max_segments={}, inline_flush_max_bytes={}, cdc_durability={}, cdc_mem_tier_max_bytes={}, cdc_mem_tier_min_flush_bytes={}",
                    config.pk_keyset_cache_mb,
                    config.target_vortex_file_size_mb,
                    config.upload_concurrency,
                    config.write_concurrency,
                    config.sort_columns,
                    config.compression_strategy,
                    config.delta_encoding,
                    config.pk_conflict_detection.as_str(),
                    deletion_mode,
                    config.compaction_trigger_files,
                    config.compaction_trigger_protected_snapshots,
                    config.compaction_trigger_snapshot_age_ms,
                    config.compaction_max_levels,
                    config.compaction_max_files_per_pick,
                    config.compaction_background_interval_ms,
                    config.inline_max_rows,
                    config.inline_max_bytes,
                    config.inline_max_buffer_bytes,
                    config.inline_flush_max_rows,
                    config.inline_flush_max_segments,
                    config.inline_flush_max_bytes,
                    config.cdc_durability.as_str(),
                    config.cdc_mem_tier_max_bytes,
                    config.cdc_mem_tier_min_flush_bytes,
                );
            }
        }

        Ok(config)
    }

    fn transformed_arrow_schema(
        cmd: &CreateExternalTable,
        source: &dyn AccelerationSource,
    ) -> Result<SchemaRef> {
        let full_schema: arrow::datatypes::Schema = cmd.schema.as_arrow().clone();
        let unsupported_type_action = Self::get_unsupported_type_action(source);
        let transformed_schema =
            transform_schema_for_vortex(&full_schema, unsupported_type_action)?;
        Ok(Arc::new(transformed_schema))
    }

    async fn ensure_directory(dir_path: &str) -> Result<PathBuf> {
        // Skip directory creation for S3 object store URLs
        if dir_path.starts_with("s3://") {
            return Ok(PathBuf::from(dir_path));
        }

        let path_buf = PathBuf::from(dir_path);
        if !path_exists(&path_buf).await {
            tokio::fs::create_dir_all(&path_buf)
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;
        }

        Ok(path_buf)
    }

    /// Apply the `mode: memory` overrides to a table's [`cayenne::metadata::VortexConfig`]:
    /// make the mem-tier the permanent in-RAM store — never checkpoint/seal to
    /// Vortex, no compaction/cold tier, single shard (so a full-refresh overwrite is
    /// one atomic swap), and no inline-corpus publishing. The per-table byte cap
    /// becomes the hard RAM bound (breach => error, never spill); default `0` =
    /// unbounded (Arrow parity) unless the operator sets an explicit
    /// `cayenne_cdc_mem_tier_max_bytes`.
    ///
    /// Note: with the drain disabled, an `append`/`changes` memory table accumulates
    /// mem-tier segments with no in-RAM coalesce valve, so append cost grows with the
    /// segment count. `full` refresh is unaffected (each overwrite resets the tier to
    /// a single segment). A periodic in-RAM segment coalesce is a future follow-up.
    fn apply_memory_mode_overrides(
        config: &mut cayenne::metadata::VortexConfig,
        acceleration: Option<&Acceleration>,
    ) {
        config.memory_mode = true;
        config.cdc_mem_tier_shards = 1;
        config.cdc_mem_tier_max_age_ms = 0;
        config.cdc_mem_tier_checkpoint_interval_ms = 0;
        config.cdc_mem_tier_seal_age_ms = 0;
        config.compaction_background_interval_ms = 0;
        config.cold_tier_location = None;
        config.inline_max_rows = 0;
        config.inline_max_bytes = 0;
        config.inline_max_buffer_bytes = 0;
        // Only a number the config field can actually hold is an explicit limit.
        // `auto` is a request for the derived default, which in memory mode is "no
        // cap" — reading mere key presence would turn
        // `cayenne_cdc_mem_tier_max_bytes: auto` into the file-mode host-derived
        // cap, and memory mode has no spill path to fall back on, so crossing it
        // fails the write. A value above `i64::MAX` is the same story: knobs parse
        // as `usize`, so it reads as set, but `auto_or_i64` cannot represent it and
        // has already fallen back to the derived value — treating it as explicit
        // would pin a cap the operator never asked for.
        let explicit_limit = acceleration.is_some_and(|a| {
            matches!(
                autotune::read_knob(
                    a,
                    &["cayenne_cdc_mem_tier_max_bytes", "cdc_mem_tier_max_bytes"],
                ),
                autotune::Knob::Set(bytes) if i64::try_from(bytes).is_ok()
            )
        });
        if !explicit_limit {
            config.cdc_mem_tier_max_bytes = 0;
        }
    }

    /// Builds a [`cayenne::TimeRetentionFilterBuilder`] from the acceleration
    /// `retention_period` and `time_column` configuration.
    ///
    /// Returns `Ok(None)` when `retention_period` or `time_column` is not
    /// configured.  Returns `Err` when the configuration is present but
    /// invalid (unparseable duration, missing/unsupported column).
    fn build_time_retention_filter_builder(
        source: &dyn AccelerationSource,
        schema: &SchemaRef,
    ) -> Result<Option<cayenne::TimeRetentionFilterBuilder>> {
        let Some(acceleration) = source.acceleration() else {
            return Ok(None);
        };
        let Some(retention_period_str) = acceleration.retention_period.as_deref() else {
            return Ok(None);
        };
        let Some(time_column) = source.time_column() else {
            return Ok(None);
        };

        let retention_duration = fundu::parse_duration(retention_period_str).map_err(|e| {
            Error::InvalidConfiguration {
                detail: Arc::from(format!(
                    "Failed to parse retention_period '{retention_period_str}': {e}"
                )),
            }
        })?;

        let retention_seconds = retention_duration.as_secs();

        let builder = cayenne::TimeRetentionFilterBuilder::try_new_with_unix_scale(
            time_column,
            retention_seconds,
            schema,
            source.unix_timestamp_scale(),
        )
        .boxed()
        .context(AccelerationCreationFailedSnafu)?;

        tracing::debug!(
            dataset = %source.name(),
            "Built time retention filter builder for column '{time_column}' with {retention_seconds}s retention"
        );

        Ok(Some(builder))
    }

    /// `source`'s definition: which source its rows come from, and the settings
    /// that decide how its stored rows are keyed and partitioned, which cannot
    /// change in place. `None` for a source no Spicepod defines. Every other
    /// setting applies to the stored acceleration in place, as on one instance.
    async fn dataset_definition(
        source: &dyn AccelerationSource,
        primary_keys: &[String],
        on_conflict: Option<&datafusion_table_providers::util::on_conflict::OnConflict>,
    ) -> Result<Option<cayenne::DatasetDefinition>> {
        let declared = source
            .definition()
            .await
            .map_err(|error| Error::InvalidConfiguration {
                detail: Arc::from(format!(
                    "Failed to load dataset '{}' (cayenne): its source settings could not be resolved. Cause: {error}",
                    source.name()
                )),
            })?;
        let Some(declared) = declared else {
            return Ok(None);
        };
        let partition_by: Vec<String> = source.acceleration().map_or_default(|acceleration| {
            acceleration
                .partition_by
                .iter()
                .map(|partition| format!("{}\u{0}{}", partition.name, partition.expression))
                .collect()
        });
        Ok(Some(
            source_definition(&source.app().name, &declared)
                .with_key(primary_keys, on_conflict)
                .with_list_setting("partition_by", &partition_by),
        ))
    }

    #[expect(clippy::too_many_arguments)]
    async fn create_cayenne_table_provider(
        &self,
        table_name: &str,
        dir_path: &str,
        schema: Arc<Schema>,
        source: &dyn AccelerationSource,
        retention_filters: Vec<Expr>,
        time_retention_filter_builder: Option<cayenne::TimeRetentionFilterBuilder>,
        primary_keys: Vec<String>,
        on_conflict: Option<datafusion_table_providers::util::on_conflict::OnConflict>,
        partition_by: &[PartitionedBy],
        runtime_env: Arc<RuntimeEnv>,
    ) -> Result<CreatedCayenneTable> {
        use cayenne::{CayenneTableProviderBuilder, metadata::CreateTableOptions};

        tracing::debug!("create_cayenne_table_provider: starting for table {table_name}");

        let acceleration = source.acceleration();
        let metadata_dir = self.metadata_dir_for(acceleration);

        // Memory mode (`mode: memory`): fully in-RAM — an in-memory `memdb`
        // metastore (nothing on disk) and no metadata directory. File mode creates
        // the metadata dir and uses the shared on-disk catalog as before.
        let memory_mode = !source.is_file_accelerated();
        let (catalog, metastore_type, read_only) = if memory_mode {
            self.ensure_supported_metastore(source).await?;
            (self.get_or_create_memory_catalog().await?, None, false)
        } else {
            // Refuse a Turso metastore before the directory is created, so a dataset
            // that fails here leaves nothing behind.
            self.ensure_supported_metastore(source).await?;
            let metastore_type = self.metastore_type_for(source, &metadata_dir).await?;
            // Only the SQLite metastore lives in the metadata directory. The
            // object-native one is in the state location, and creating the directory
            // for it would write under a `cayenne_file_path` it ignores.
            if metastore_type == crate::metastore::Metastore::Sqlite {
                tokio::fs::create_dir_all(&metadata_dir)
                    .await
                    .boxed()
                    .context(AccelerationCreationFailedSnafu)?;
            }
            // Get or create the shared catalog (lazy initialization)
            let opened = self
                .get_or_create_catalog(&metadata_dir, metastore_type, source)
                .await?;
            let read_only = opened
                .native()
                .is_some_and(|native| native.copy_of().is_some());
            let catalog = opened.catalog;
            // A table this metastore does not hold is created empty below; nothing may
            // mark it loaded. A snapshot bootstrap imports the table before this point,
            // so a restored table keeps the state it came with.
            if !read_only
                && matches!(
                    catalog.get_table(table_name).await,
                    Err(cayenne::CatalogError::TableNotFound { .. })
                )
            {
                self.clear_load_state_of_new_table(source, &metadata_dir, metastore_type)
                    .await?;
            }
            (catalog, Some(metastore_type), read_only)
        };
        // The object-native metastore keeps a partitioned table's partitions in the
        // table itself, each data file tagged with the key of the rows it holds. The
        // SQLite one keeps them in a child table per key, behind this parent table.
        let layout = partition_layout(!partition_by.is_empty(), metastore_type);

        // Maintained aggregates hold for the primary key the table has once it opens: a
        // stored table keeps its own unless this open rebuilds it, which a key it keeps
        // through a change must not fail for. A new table, or a rebuilt one, has the
        // requested key.
        let aggregates_primary_keys = if rebuilds_on_settings_change(source) {
            primary_keys.clone()
        } else {
            match catalog.get_table(table_name).await {
                Ok(stored) => stored.primary_key,
                Err(cayenne::CatalogError::TableNotFound { .. }) => primary_keys.clone(),
                Err(error) => return Err(error).boxed().context(AccelerationCreationFailedSnafu),
            }
        };
        let maintained_aggregate_specs = maintained_aggregate_specs_for_cayenne(
            acceleration,
            &schema,
            &aggregates_primary_keys,
        )?;

        // S3 Express One Zone is file-mode only. Memory mode never builds an
        // object store; if S3 Express params linger while mode is memory, treat
        // them as inactive so we don't fail with a missing object-store error.
        let is_s3_express = !memory_mode && s3::is_s3_express_data_path(source);
        let placement = if !memory_mode
            && catalog
                .as_any()
                .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
                .is_some()
        {
            autotune::DataPlacement::StateLocation
        } else {
            autotune::DataPlacement::DataPath
        };
        let workload = build_workload_profile(
            source,
            acceleration,
            schema.as_ref(),
            &primary_keys,
            on_conflict.as_ref(),
        )
        .with_placement(placement);
        let mut vortex_config = self.table_config(table_name, source, &workload).await?;
        if layout == PartitionLayout::FileTags
            && let Some(acceleration) = acceleration
        {
            vortex_config.schema_evolution = schema_evolution_mode(source, acceleration);
        }

        // Memory mode: make the mem-tier the permanent in-RAM store — never
        // checkpoint/seal to Vortex, no compaction/cold tier, single shard (so a
        // full-refresh overwrite is one atomic swap), no inline-corpus publishing.
        if memory_mode {
            Self::apply_memory_mode_overrides(&mut vortex_config, acceleration);
        }

        // A stored table built with settings it cannot adopt in place is rebuilt from the
        // source when the dataset can lose nothing by it, and kept with its stored
        // settings otherwise. Set on this table only: partition children are opened as
        // they are and dropped with their parent.
        if rebuilds_on_settings_change(source) {
            vortex_config.settings_change = cayenne::metadata::SettingsChangeAction::Rebuild;
        } else if rebuild_held(acceleration) {
            vortex_config.settings_change =
                cayenne::metadata::SettingsChangeAction::HoldUntilSourceReadable;
        }

        // The table records the expressions its partitions are written with, and opens
        // only under the same ones: partitions record only their labels, so a changed
        // expression under the same label would otherwise be pruned by an expression
        // its rows were not written with. Set on this table only, as above.
        // Recorded as written, so a refusal names them as the dataset wrote them; the
        // comparison reads both sides as SQL tokens (`cayenne::metadata::same_partition_expression`).
        // A table that tags its files records its key itself (`with_partition_key`),
        // so only a table in child tables records the expressions here.
        let configured_expressions = partition_expressions(acceleration);
        vortex_config.partition_by = (layout == PartitionLayout::ChildTables
            && !configured_expressions.is_empty())
        .then_some(configured_expressions);

        // A copy in the state location records the definition it was built from,
        // and opens only for the same one (see `cayenne::DatasetDefinition`).
        if !memory_mode && !read_only && Self::vnext_enabled(source)? {
            vortex_config.definition =
                Self::dataset_definition(source, &primary_keys, on_conflict.as_ref())
                    .await?
                    .map(Arc::new);
        }

        // Build S3 object store if using S3 Express One Zone storage. Memory mode
        // has no data directory or object store (and `cayenne_data_dir` errors for
        // it), so skip this entirely — memory-mode data lives only in RAM.
        // With the object-native metastore in an object-store `runtime.state.location`,
        // a dataset created there keeps its data files in its dataset folder too.
        let placement = if memory_mode {
            None
        } else {
            Self::object_native_data_placement(source, &catalog, table_name).await?
        };
        let object_store = if memory_mode || placement.is_some() {
            None
        } else {
            s3::build_s3_object_store(source, self.cayenne_data_dir(source)?)
                .await
                .context(S3Snafu)?
        };

        // Under `cayenne_vnext`, a local file-mode table is addressed as `file://` and
        // goes through the durable local object store, so local and S3 run one code
        // path. With the flag off, local tables keep today's file I/O.
        let local_through_store = !memory_mode && Self::vnext_enabled(source)?;
        let placed = placement.is_some();
        let new_in_location = placement.as_ref().is_some_and(|placement| placement.new);
        let mut disk_cache = None;
        let configured_data_dir = dir_path;
        let (dir_path, object_store) = if let Some(placement) = placement {
            disk_cache = placement.disk_cache;
            (placement.base_path, Some(placement.store))
        } else if local_through_store && object_store.is_none() && !dir_path.starts_with("s3://") {
            // A dataset that left the state location (a rebuild that now needs
            // something it does not support) may have no local directory yet.
            tokio::fs::create_dir_all(dir_path)
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;
            let abs = tokio::fs::canonicalize(dir_path)
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;
            let dir_url =
                url::Url::from_directory_path(&abs).map_err(|()| Error::InvalidConfiguration {
                    detail: Arc::from(format!(
                        "Cannot address data directory '{}' as a file:// URL",
                        abs.display()
                    )),
                })?;
            let root = url::Url::parse("file:///")
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;
            (
                dir_url.to_string(),
                Some(cayenne::metadata::ObjectStoreConfig {
                    url: root,
                    store: cayenne::dataset_storage::local_directory_store(),
                }),
            )
        } else {
            (dir_path.to_string(), object_store)
        };

        // Log S3 Express configuration
        if is_s3_express {
            tracing::info!(
                "Cayenne acceleration for {} configured with S3 Express One Zone storage (target file size: {} MB)",
                table_name,
                vortex_config.target_vortex_file_size_mb
            );
        }

        let mut table_options = CreateTableOptions {
            table_name: table_name.to_string(),
            schema: Arc::<arrow_schema::Schema>::clone(&schema),
            primary_key: primary_keys,
            on_conflict,
            base_path: dir_path.clone(),
            partition_column: None, // Non-partitioned table
            vortex_config,
        };

        // Every table in the object-native location (`placed`) keeps its
        // full-text index as runs beside its data, whatever its refresh mode,
        // layout, access or store, when its source (a dataset or a view) asks
        // for one. The runtime decides from the same spec and then builds no
        // other index.
        let native_text = source
            .native_full_text_column()
            .filter(|_| placed)
            .map(|column| {
                cayenne::full_text_index::FullTextWrite::for_local_search(column.to_string())
            });
        if native_text.is_some() {
            table_options.vortex_config.inline_max_rows = 0;
            table_options.vortex_config.inline_max_bytes = 0;
        }

        // Create shared Cayenne context with the runtime's RuntimeEnv
        let context = cayenne::CayenneContext::new(
            &table_options.vortex_config,
            Arc::clone(&runtime_env),
            table_name,
        );

        // Durable federated write-back (#11838): a `write_mode: write_back` +
        // `refresh_mode: changes` Cayenne dataset. When so configured, every
        // committed write durably marks its PKs so the delivery worker
        // reconciles them to the federated source.
        // `resolves_to_durable_write_back` is shared with the registration gate
        // that requires the source connector to advertise a safe delivery
        // primitive, so marking can never be switched on for a dataset the gate
        // would have rejected.
        let durable_write_back = !read_only
            && source
                .acceleration()
                .is_some_and(Acceleration::resolves_to_durable_write_back);

        let freshness_goal_secs = tuner_freshness_goal_secs(&table_options.vortex_config);
        let scan_view_reuse = scan_view_reuse_for(source, freshness_goal_secs);

        // Create CayenneTableProvider with object store for S3 Express One Zone
        let mut builder = CayenneTableProviderBuilder::new(catalog, runtime_env)
            .with_context(context)
            .with_retention_filters(retention_filters)
            .with_maintained_aggregates(maintained_aggregate_specs)
            .with_durable_write_back(durable_write_back)
            .with_scan_view_reuse(scan_view_reuse)
            .with_replica_view_lag(changes_scan_view_lag(freshness_goal_secs))
            .with_secondary_indexes(secondary_index_columns(source))
            .with_schema_indexes(&schema);
        if stages_transactional_writes(source, durable_write_back) {
            builder = builder.with_automatic_primary_key_index();
        }
        if let Some(index) = native_text {
            builder = builder.with_full_text_write(index);
        }
        if layout == PartitionLayout::FileTags {
            builder = builder.with_partition_key(partition_key_fields(source, partition_by)?);
        }
        // The dataset's writer moves a large write buffer into data files before
        // it serves. A `refresh_mode: snapshot` dataset serves state restored
        // from another writer, whose next restore brings the same rows back.
        if !source.acceleration().is_some_and(|acceleration| {
            resolved_refresh_mode(source, acceleration) == RefreshMode::Snapshot
        }) {
            builder = builder.with_inline_backlog_drain();
        }
        if let Some(retention_builder) = time_retention_filter_builder {
            builder = builder.with_time_retention_filter_builder(retention_builder);
        }
        // The datalake tier supports `s3://` locations only. Anything else
        // would be silently treated as a local directory by the engine's write
        // path — reject it at registration instead.
        if let Some(location) = table_options.vortex_config.cold_tier_location.as_deref()
            && !location.starts_with("s3://")
        {
            return Err(Error::AccelerationCreationFailed {
                source: Box::new(std::io::Error::other(format!(
                    "Failed to register dataset {table_name} (cayenne): unsupported datalake location '{location}'. Expected 's3://bucket/prefix'. Update 'cayenne_datalake_location'."
                ))),
            });
        }
        // The datalake tier supports only continuously-ingesting refresh modes:
        // 'changes' (CDC) and 'append'. A 'full' refresh re-materializes the
        // whole table on every refresh — an overwrite that discards the
        // promoted datalake generation each time, defeating the tier.
        if table_options.vortex_config.cold_tier_enabled() {
            let refresh_mode = source
                .acceleration()
                .and_then(|a| a.refresh_mode)
                .unwrap_or(RefreshMode::Full);
            if !matches!(refresh_mode, RefreshMode::Changes | RefreshMode::Append) {
                return Err(Error::AccelerationCreationFailed {
                    source: Box::new(std::io::Error::other(format!(
                        "Failed to register dataset {table_name} (cayenne): the datalake tier supports refresh_mode 'changes' or 'append'; found '{refresh_mode:?}'. \
                        Set 'refresh_mode: changes' or 'refresh_mode: append', or remove 'cayenne_datalake_location'."
                    ))),
                });
            }
        }
        // Reject configurations that would leave the datalake tier silently
        // inert or unsafe (explicit position deletes, disabled promotion/GC
        // loops) and WARN on degraded ones (PK-less table → tier inactive,
        // unknown clustering columns) — a diagnostic at registration beats a
        // tier that never promotes with no explanation.
        match validate_datalake_table_options(table_name, &table_options) {
            Ok(warnings) => {
                for warning in warnings {
                    tracing::warn!("{warning}");
                }
            }
            Err(message) => {
                return Err(Error::InvalidConfiguration {
                    detail: message.into(),
                });
            }
        }
        // Datalake (cold) tier object store: built from the dedicated
        // `cayenne_datalake_s3_*` params (default `iam_role` auth falls back to environment/SDK credentials).
        let cold_object_store = if table_options.vortex_config.cold_tier_enabled()
            && table_options
                .vortex_config
                .cold_tier_location
                .as_deref()
                .is_some_and(|l| l.starts_with("s3://"))
        {
            let location = table_options
                .vortex_config
                .cold_tier_location
                .clone()
                .unwrap_or_default();
            s3::build_datalake_object_store(source, &location)
                .await
                .context(S3Snafu)?
        } else {
            None
        };
        // Fail fast at registration on datalake-store misconfiguration: verify
        // write access to the location prefix before the table is created.
        if let Some(ref cold) = cold_object_store {
            s3::validate_datalake_store_access(cold, table_name)
                .await
                .context(S3Snafu)?;
        }
        if let Some(object_store) = object_store {
            // Every object-store data path and, under `cayenne_vnext`, every local one
            // has a store here; only an S3 Express data path is S3 Express storage.
            if is_s3_express {
                tracing::info!(
                    "Using S3 Express One Zone storage for {} acceleration: {}",
                    table_name,
                    object_store.url.as_str()
                );
            }
            builder = builder.with_object_store(object_store);
            if let Some(binding) = disk_cache {
                builder = builder.with_disk_cache(binding);
            }
        } else if is_s3_express {
            return Err(Error::AccelerationCreationFailed {
                source: Box::new(std::io::Error::other(
                    "S3 Express One Zone storage detected but object store configuration is missing",
                )),
            });
        }
        if let Some(cold) = cold_object_store {
            builder = builder.with_cold_object_store(cold);
        }
        // A reload's replacement sweeps against the replaced instance's pins, so
        // queries still reading the replaced snapshot keep their directories.
        if let Some(pins) = self
            .inherited_snapshot_dir_pins
            .lock()
            .get(source.name())
            .cloned()
        {
            builder = builder.with_snapshot_dir_pins(pins);
        }
        tracing::debug!("create_cayenne_table_provider: calling builder.create for {table_name}");
        let cayenne_table = match builder.create(table_options).await {
            Ok(cayenne_table) => cayenne_table,
            // Passed through as it is: a cause clause the runtime's rebuild message
            // embeds, not a failure to create the table.
            Err(
                error @ (cayenne::CatalogError::SettingsChangeRequiresRebuild { .. }
                | cayenne::CatalogError::StoredDataFilesRequireRebuild { .. }),
            ) => {
                return Err(Error::SettingsChangeRequiresRebuild { source: error });
            }
            // Named as `ensure_stored_partitioning_matches` names them: the dataset's
            // `partition_by` as written, its configured data directory and metastore.
            Err(cayenne::CatalogError::PartitionExpressionsChanged {
                stored,
                stored_labels,
                ..
            }) => {
                let dataset = Arc::from(source.name().to_string());
                let stored = StoredPartitioning::PartitionBy(
                    cayenne::metadata::stored_partition_by_entries(&stored, &stored_labels),
                );
                let configured = configured_partition_by_entries(acceleration);
                if rebuild_held(acceleration) {
                    return Err(Error::PartitionByChangeHeld {
                        dataset,
                        stored,
                        configured,
                    });
                }
                return Err(Error::PartitionByChanged {
                    dataset,
                    stored,
                    configured,
                    data_dir: configured_data_dir.to_string(),
                    metadata_dir: Self::resolve_metadata_dir(acceleration),
                });
            }
            Err(error) => {
                if let Some((stored, configured)) = partition_key_change(&error) {
                    return Err(partition_by_change_in_state_location(
                        source, stored, configured,
                    ));
                }
                return Err(Error::AccelerationCreationFailed {
                    source: Box::new(error),
                });
            }
        };

        tracing::debug!("create_cayenne_table_provider: table {table_name} created successfully");
        if new_in_location {
            // Named after the create: the folder the table opened in, which is
            // another instance's when it registered the dataset first.
            tracing::info!(
                target: "spiced::acceleration::cayenne",
                "Dataset '{table_name}' (cayenne) keeps its data files in '{}', beside its metadata in the state location.",
                cayenne_table.table_path_str()
            );
        }
        let provider = Arc::new(cayenne_table);
        // Initialize the demand scan-view cache (weak self-reference for its
        // `spawn_blocking` builds + the periodic eviction sweep that releases idle
        // cached views' pinned snapshot dirs for GC). Must run once, after `Arc::new`.
        provider.init_scan_view_cache();
        // Memory mode never drains to Vortex (no compaction, no mem-tier
        // checkpoint/seal, no cold tier), so skip the background drain tasks
        // entirely; the provider's own guards also no-op them defensively.
        if !memory_mode {
            let spawned =
                provider.spawn_background_compaction(Arc::clone(&self.compaction_semaphore));
            if spawned {
                tracing::debug!(
                    "Background compaction task spawned for Cayenne table {table_name}",
                );
            }
            // Periodic mem-tier checkpoint (cdc_durability: memory only); a no-op for
            // file-mode tables. This is what advances the deferred source slot ack on
            // an idle/pure-upsert stream so replication lag stays bounded.
            if provider.spawn_background_mem_tier_checkpoint() {
                tracing::debug!(
                    "Background mem-tier checkpoint task spawned for Cayenne table {table_name}",
                );
            }
            // Cold-tier promotion (storage-cascade bottom tier); a no-op unless
            // cayenne_datalake_location is set. Runs on the same internal
            // background-worker infra as the mem-tier checkpointer, on its own
            // cadence — no spicepod `workers:` section, nothing user-facing.
            if provider.spawn_background_cold_tier_promotion() {
                tracing::debug!(
                    "Background datalake tiering task spawned for Cayenne table {table_name}",
                );
            }
        }
        Ok(CreatedCayenneTable { provider, layout })
    }
}

/// Registration-time validation for datalake (cold) tier table options: the
/// misconfigurations rejected here would otherwise leave the tier silently
/// inert (a promoter that early-returns forever) or unsafe (a GC grace of
/// zero). A no-op when the tier is disabled.
///
/// Returns `Err(message)` for configurations that must fail registration and
/// `Ok(warnings)` for configurations that register but degrade — including a
/// PK-less table, where the tier stays INACTIVE rather than failing (the
/// dataset is fully serviceable from the warm tier, so a fleet-wide datalake
/// location must not block PK-less datasets).
/// Pure (no I/O, no logging) so each rule stays unit-testable.
fn validate_datalake_table_options(
    table_name: &str,
    options: &cayenne::metadata::CreateTableOptions,
) -> Result<Vec<String>, String> {
    let vc = &options.vortex_config;
    let mut warnings = Vec::new();

    if !vc.cluster_by.is_empty()
        && !vc.sort_columns.is_empty()
        && vc.sort_columns_origin == cayenne::metadata::SortColumnsOrigin::User
    {
        return Err(format!(
            "Failed to register dataset '{table_name}' (cayenne): `cayenne_cluster_by` cannot be combined with `cayenne_sort_columns`. Remove one of these parameters. Sorting within clusters is not supported yet. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        ));
    }
    for column in &vc.cluster_by {
        let Some((_, field)) = options.schema.column_with_name(column) else {
            return Err(format!(
                "Failed to register dataset '{table_name}' (cayenne): clustering column '{column}' configured in `cayenne_cluster_by` does not exist. Update `cayenne_cluster_by` to use an existing column. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            ));
        };
        if !cayenne::is_clusterable_type(field.data_type()) {
            return Err(format!(
                "Failed to register dataset '{table_name}' (cayenne): clustering column '{column}' configured in `cayenne_cluster_by` has unsupported type '{}'. Use a Boolean, numeric (except Decimal256), temporal, string, or binary column, or remove '{column}' from `cayenne_cluster_by`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                field.data_type()
            ));
        }
    }

    if !vc.cold_tier_enabled() {
        return Ok(warnings);
    }
    if options.primary_key.is_empty() {
        // Promotion classifies and rewrites cold files by primary key, and
        // deletes against cold-resident rows are key-based, so the promoter
        // early-returns for PK-less tables — the tier is configured but
        // inactive. Warn loudly instead of failing registration.
        warnings.push(format!(
            "Dataset '{table_name}': 'cayenne_datalake_location' is set but the dataset has no primary key, so the datalake tier stays INACTIVE (data never moves to the datalake and stays in the warm tier). Add 'primary_key' to the acceleration to activate it, or remove 'cayenne_datalake_location'."
        ));
    }
    // Position deletes are file-path scoped and cannot survive the warm→cold
    // rewrite; the engine skips promotion for position-mode tables. An
    // explicit conflict is an error, not a silent override.
    if vc.deletion_mode == cayenne::metadata::DeletionMode::Position {
        return Err(format!(
            "Failed to register dataset {table_name} (cayenne): the datalake tier requires key-based deletes, but 'cayenne_deletion_mode: position' is set. \
            Set 'cayenne_deletion_mode: key' (or remove it), or remove 'cayenne_datalake_location'."
        ));
    }
    // Default values quoted in the error hints, derived so they can never
    // drift from the actual `VortexConfig` defaults.
    let defaults = cayenne::metadata::VortexConfig::default();
    // The tiering-check interval drives BOTH the data-move evaluation and the
    // physical GC loop; 0 means the background task is never spawned, so warm
    // data never moves to the datalake and superseded objects are never reclaimed.
    if vc.cold_tier_background_interval_ms == 0 {
        return Err(format!(
            "Failed to register dataset {table_name} (cayenne): 'cayenne_datalake_tiering_check_interval_ms' is 0, which disables the datalake tiering loop — warm-tier data would never move to the datalake and superseded objects would never be reclaimed. \
            Set a positive interval (default {}), or remove 'cayenne_datalake_location'.",
            defaults.cold_tier_background_interval_ms
        ));
    }
    // The GC interval doubles as the orphan grace: 0 would let a superseded
    // object be deleted while a running scan still reads it.
    if vc.cold_tier_gc_interval_ms == 0 {
        return Err(format!(
            "Failed to register dataset {table_name} (cayenne): 'cayenne_datalake_gc_interval_ms' is 0, which collapses the garbage-collection grace period to zero — a superseded datalake object could be deleted while a running query still reads it. \
            Set a positive interval (default {}), or remove 'cayenne_datalake_location'.",
            defaults.cold_tier_gc_interval_ms
        ));
    }
    Ok(warnings)
}

/// Build a [`NativeVectorIndex`] for each `FixedSizeList<Float32, N>` column in
/// the schema. These indexes are attached to the accelerated table via
/// [`IndexLayer`] so the search engine's `get_vector_index()` can
/// discover them and route `vector_search()` queries through the SIMD distance
/// UDFs rather than the on-the-fly `embed()` fallback.
///
/// This pairs with the existing auto-embedding mechanism: when a dataset
/// declares `columns: [{name: body, embeddings: [{use: model}]}]`,
/// `EmbeddingConnector::wrap_table` produces an `EmbeddingTable` that adds
/// `body_embedding: FixedSizeList<Float32, N>` to the schema handed to
/// `create_external_table`. This helper picks that column up without any
/// additional spicepod configuration.
///
/// Empty schemas and schemas without vector columns return an empty vec — the
/// caller should skip the `IndexLayer` wrap in that case.
fn native_vector_indexes_for_schema(
    schema: &Schema,
    table_name: &str,
    primary_keys: &[String],
) -> Vec<Arc<dyn Index + Send + Sync>> {
    let pk_fields: Vec<arrow_schema::Field> = primary_keys
        .iter()
        .filter_map(|pk_name| {
            schema
                .column_with_name(pk_name)
                .map(|(_, f)| f.as_ref().clone())
        })
        .collect();
    let table_ref = datafusion::common::TableReference::bare(table_name.to_string());

    schema
        .fields()
        .iter()
        .filter_map(|f| match f.data_type() {
            DataType::FixedSizeList(inner, dim)
                if inner.data_type() == &DataType::Float32 && *dim > 0 =>
            {
                let idx = NativeVectorIndex::new(
                    table_ref.clone(),
                    f.name().clone(),
                    pk_fields.clone(),
                    *dim,
                );
                tracing::debug!(
                    table = table_name,
                    column = f.name(),
                    dimension = dim,
                    "attaching NativeVectorIndex to Cayenne table"
                );
                Some(Arc::new(idx) as Arc<dyn Index + Send + Sync>)
            }
            _ => None,
        })
        .collect()
}

/// Wrap a table provider in [`IndexLayer`] when the schema has at
/// least one vector column.
fn wrap_with_native_vector_indexes(
    provider: Arc<dyn TableProvider>,
    schema: &Schema,
    table_name: &str,
    primary_keys: &[String],
) -> Arc<dyn TableProvider> {
    let indexes = native_vector_indexes_for_schema(schema, table_name, primary_keys);
    if indexes.is_empty() {
        provider
    } else {
        spice_table::SpiceTable::over(Arc::new(IndexLayer::with_indexes(indexes)), provider)
            as Arc<dyn TableProvider>
    }
}

/// The column sets of the acceleration's `indexes`, one per entry, in a stable
/// order: the entries arrive as a map, and a lookup is answered by the first
/// index whose columns it pins.
fn secondary_index_columns(source: &dyn AccelerationSource) -> Vec<Vec<String>> {
    let mut indexes: Vec<Vec<String>> = source.acceleration().map_or_default(|acceleration| {
        acceleration
            .indexes
            .keys()
            .map(|columns| columns.iter().map(str::to_string).collect())
            .collect()
    });
    indexes.sort();
    indexes
}

/// Whether the acceleration declares an index as `unique`.
fn declares_unique_index(source: &dyn AccelerationSource) -> bool {
    source.acceleration().is_some_and(|acceleration| {
        acceleration.indexes.values().any(|index_type| {
            matches!(
                index_type,
                runtime_acceleration::acceleration::IndexType::Unique
            )
        })
    })
}

/// The warning an acceleration gets when it declares a `unique` index.
///
/// Cayenne builds the index and uses it for lookups, but on the other engines a
/// `unique` entry also constrains writes, and here it does not — the kind of
/// difference an operator has to be told about rather than discover from
/// duplicate rows.
fn unique_index_warning(table_name: &str) -> String {
    format!(
        "Dataset '{table_name}' (cayenne): a `unique` entry in `indexes` speeds up lookups but does not constrain writes, so duplicate rows are not rejected. Set `primary_key`, with `cayenne_pk_conflict_detection` left at its default `auto`, to keep one row per value of a column set. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// Whether a `retention_period` acceleration warrants
/// [`retention_period_never_reclaimed_warning`].
///
/// `retention_period` is only ever a scan-time KEEP filter in Cayenne: expired rows are
/// excluded from every read, and nothing on the engine's write or checkpoint paths
/// deletes them. Compaction does drop them, but incidentally and only from the files it
/// happens to rewrite — a full rewrite builds its input from `TableProvider::scan`
/// (`visible_file_stream_for_rewrite`), and that scan appends the same keep filter, so an
/// expired row never reaches the new file. Nothing schedules a rewrite on retention's
/// account, so the reclamation is unpredictable rather than absent, which is what the
/// warning has to say. The DELETE that reclaims on a schedule comes from the runtime's
/// periodic retention check, and
/// `Retention::build` returns `None` unless BOTH `retention_check_enabled` is true and
/// `retention_check_interval` is set — the interval has no default, so enabling the flag
/// alone is not enough. Keyed on both for that reason.
///
/// `retention_sql` is deliberately absent from this condition: Cayenne applies it through
/// its own engine-level maintenance, armed by every write, overwrite, and mem-tier
/// checkpoint, so it runs whatever the periodic check is set to. That includes a
/// `mode: memory` acceleration, which reaches none of those three and arms from the
/// memory-mode write itself — so this warning's advice to "use `retention_sql`" holds in
/// either mode. `cayenne_memory_mode_applies_retention_sql` is what pins that; without
/// it this sentence would send a memory-mode operator to a setting that did nothing.
const fn retention_period_never_reclaimed_warning_applies(
    has_retention_period: bool,
    retention_check_enabled: bool,
    has_retention_check_interval: bool,
) -> bool {
    has_retention_period && !(retention_check_enabled && has_retention_check_interval)
}

fn retention_period_never_reclaimed_warning(table_name: &str) -> String {
    format!(
        "Dataset '{table_name}' (cayenne): `retention_period` hides expired rows from every read, but no scheduled pass deletes them, so their storage comes back only if a compaction happens to rewrite the files holding them — not on any predictable schedule. Reclaiming it reliably needs both `retention_check_enabled: true` and `retention_check_interval` (which has no default). Set both, or use `retention_sql`, which Cayenne applies on every write. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

const PARAMETERS: &[ParameterSpec] = &concat_arrays::<
    ParameterSpec,
    S3_PARAMS_LEN,
    66,
    { S3_PARAMS_LEN + 66 },
>(
    S3_PARAMETERS,
    [
        ParameterSpec::component("file_path")
            .description("Path for storing Cayenne data files (Vortex files). Can be a local path or an S3 Express One Zone path. For S3 Express One Zone, use format: 's3://{bucket-name}--{zone-id}--x-s3/{prefix}/'. When S3 Express One Zone is specified, data files are stored exclusively in S3 while metadata (SQLite) remains on local disk."),
        ParameterSpec::component("metadata_dir")
            .description("Path for storing Cayenne metadata (SQLite catalog). If not specified, defaults to '{cayenne_file_path}/metadata'."),
        ParameterSpec::component("metastore")
            .description("Metastore backend for the Cayenne catalog. 'sqlite' is the only supported value and the default. 'turso' is no longer supported and has no effect: a dataset that sets it loads on 'sqlite' and logs a warning to remove it.")
            // 'turso' stays accepted here so a leftover value reaches the specific
            // warning in `ensure_supported_metastore` rather than a generic
            // invalid-value error.
            .one_of(&["sqlite", "turso"])
            .default("sqlite"),
        ParameterSpec::runtime("file_watcher"),
        ParameterSpec::component("unsupported_type_action")
            .description("How to handle data types not natively supported by Cayenne (internally using Vortex format) (Time32, Time64, Duration, Interval, etc.). Options: 'string' (convert schema to Utf8, default - requires data source to provide string data), 'error' (fail on unsupported types), 'warn' (include in schema, may fail on insert), 'ignore' (skip unsupported fields)")
            .one_of(&["string", "error", "ignore", "warn"])
            .default("string"),
        ParameterSpec::component("segment_cache_mb")
            .description("Ignored: the in-memory Vortex segment cache is now one budget shared by every Cayenne table rather than a cache per table, so a per-table size no longer has anything to size. Set runtime.params.cayenne_segment_cache_mb instead (unset: ~1/64 of the available memory, clamped to [256 MB, 2048 MB]; 0 disables caching). A value set here is reported at startup and otherwise has no effect."),
        ParameterSpec::component("scan_concurrency")
            .description("How many splits a single Vortex file scan decodes concurrently. 'auto' (default) derives it from the query fan-out and the number of files a scan plans, so a table held in few files still decodes in parallel. 'off' decodes each file serially. An explicit count pins it. Each concurrent split holds a decoded batch, and all of them are charged to 'runtime.query.memory_limit', so lowering this cuts a scan's resident decode memory without shrinking query parallelism everywhere the way 'runtime.query.target_partitions' does.")
            .default("auto"),
        ParameterSpec::component("pk_keyset_cache_mb")
            .description("Byte budget (in MB) for the in-memory primary-key index used to detect upsert conflicts during CDC ingestion. Within budget an exact keyset is kept; over budget, upsert tables fall back to a bounded bloom existence filter (avoiding the per-batch full-table rebuild) while DoNothing tables rebuild from a scan. When unset, an optimal default is derived from available machine memory."),
        ParameterSpec::component("target_file_size_mb")
            .description("Target size for Vortex data files in MB. 'auto' (default, or when unset) is storage-aware: 256 MB on EBS-class network storage, 64 MB on RAM-backed (tmpfs) mounts, and the 256 MB engine default on local SSD / unknown / S3. Set an explicit MB value to override.")
            .default("auto"),
        ParameterSpec::component("force_view_types")
            .description("When 'true' (default), Cayenne advertises and decodes string and binary columns as Arrow view types (Utf8View/BinaryView) on the query/scan path so DataFusion plans joins and aggregates on view arrays, avoiding the i32 2 GiB offset overflow in hash-join build-side batch concatenation at scale. The stored schema keeps Utf8/Binary for writes, CDC, and stats. Set 'false' to opt out.")
            .one_of(&["true", "false"])
            .default("true"),
        ParameterSpec::component("integrity_checksums")
            .description("By default, Cayenne checks recorded data file ETags on the original state location and verifies local data file digests. Set 'true' to also verify WAL and data file checksums, or 'false' to disable integrity checks."),
        ParameterSpec::component("datalake_location")
            .description("Object-store URL prefix for the datalake tier, e.g. 's3://bucket/prefix' — the storage-cascade bottom tier. When set, a background tiering loop moves warm local-disk data to read-optimized, Hilbert-clustered Vortex files on this store, and queries span warm + datalake with per-tier pushdown. Unset (default) disables the tier. Requires key-based deletes and a primary key (auto-resolved). Partitioned and position-delete tables are not supported."),
        ParameterSpec::component("cluster_by")
            .description("Comma-separated columns used to Hilbert-cluster both warm and datalake files, e.g. 'tenant_id,ts'. Every column must exist and have a supported scalar type. Cannot be combined with cayenne_sort_columns. When set, automatic and inferred sort columns are not applied."),
        ParameterSpec::component("datalake_s3_auth")
            .description("Authentication method for the datalake S3 store. 'iam_role' (default) uses environment/SDK credentials; 'key' uses cayenne_datalake_s3_key/_secret.")
            .one_of(&["iam_role", "key"])
            .default("iam_role"),
        ParameterSpec::component("datalake_s3_key")
            .description("Access key ID for the datalake S3 store (with cayenne_datalake_s3_auth: key).")
            .secret(),
        ParameterSpec::component("datalake_s3_secret")
            .description("Secret access key for the datalake S3 store (with cayenne_datalake_s3_auth: key).")
            .secret(),
        ParameterSpec::component("datalake_s3_session_token")
            .description("Optional session token for the datalake S3 store (with cayenne_datalake_s3_auth: key).")
            .secret(),
        ParameterSpec::component("datalake_s3_region")
            .description("AWS region of the datalake S3 bucket. Defaults to the environment region (AWS_REGION/AWS_DEFAULT_REGION), then us-east-1; inert for S3-compatible endpoints."),
        ParameterSpec::component("datalake_s3_endpoint")
            .description("Custom S3 endpoint URL for the datalake store (e.g. an S3-compatible store such as MinIO). http:// endpoints implicitly allow HTTP."),
        ParameterSpec::component("datalake_s3_allow_http")
            .description("Allow plain-HTTP connections to the datalake S3 endpoint. Default: false.")
            .one_of(&["true", "false"])
            .default("false"),
        ParameterSpec::component("datalake_s3_client_timeout")
            .description("HTTP client timeout for datalake store requests, as a duration (e.g. '2m'). Default: 2m."),
        ParameterSpec::component("datalake_s3_unsigned_payload")
            .description("Use unsigned payloads for datalake S3 uploads. Default: true.")
            .one_of(&["true", "false"])
            .default("true"),
        ParameterSpec::component("datalake_target_file_size_mb")
            .description("Target size for datalake (cold) tier Vortex files in MB. Larger than the warm cayenne_target_file_size_mb because object stores favor fewer, larger objects and cold scans are range reads. Default: 512."),
        ParameterSpec::component("datalake_warm_max_bytes")
            .description("Warm-tier data moves to the datalake once the warm tier's total Vortex bytes reach this threshold. Pairs with cayenne_datalake_warm_max_files; 0 disables the byte trigger, but when BOTH triggers are 0/unset this one defaults to 16 x cayenne_datalake_target_file_size_mb."),
        ParameterSpec::component("datalake_warm_max_files")
            .description("Warm-tier data moves to the datalake once the warm tier's Vortex file count reaches this threshold. 0 (default) disables the file-count trigger; when cayenne_datalake_warm_max_bytes is also 0/unset, the byte trigger defaults to 16 x cayenne_datalake_target_file_size_mb."),
        ParameterSpec::component("datalake_tiering_check_interval_ms")
            .description("How often the background loop checks whether warm-tier data should move to the datalake (a check does not guarantee a move). Normally auto-tuned; override for testing. Default: 60000 (60s)."),
        ParameterSpec::component("datalake_gc_interval_ms")
            .description("Physical-GC cadence and orphan grace for superseded datalake objects: the background sweep runs about this often and deletes an object no longer referenced by the manifest only once it has been observed orphaned for at least this long (so an in-flight scan has a full interval to finish). Default: 300000 (5min)."),
        ParameterSpec::component("sort_columns")
            .description("Comma-separated list of columns to sort data by during inserts (e.g., 'timestamp,user_id')."),
        ParameterSpec::component("sort_columns_origin")
            .description("Provenance of 'sort_columns'. Normally set by schema inference rather than by hand: 'user' (the default when absent) means the sort order was configured explicitly and is authoritative, while 'inferred' means schema inference filled it from the source's declared order (the primary key, for most CDC tables), which is a guess and is outranked by the filter columns actually observed on scans, so the adaptive layout can cluster for the real workload. Setting it explicitly is supported and is useful for reproducing the inferred configuration in a benchmark or test.")
            .one_of(&["user", "inferred"]),
        ParameterSpec::component("shard_key_columns")
            .description("Comma-separated list of columns to hash-cluster rows by during intra-write sharding (the parallel encode fan-out), e.g. 'tenant_id'. When unset, the shard key derives from the primary key (PK-hash clustering); tables without a primary key shard round-robin. Schema inference fills this from the source's declared partition/shard key when the user leaves it unset. Ignored for sorted tables: sort_columns forces a single serial writer."),
        ParameterSpec::component("compression_strategy")
            .description("Compression strategy to use for Vortex files. Options: 'btrblocks' (default), 'zstd'")
            .one_of(&["btrblocks", "zstd"])
            .default("btrblocks"),
        ParameterSpec::component("delta_encoding")
            .description("Encoding effort for fresh delta writes (CDC/append snapshot files), zstd-style. 'auto' (default) size-gates: deltas smaller than a quarter of the target file size encode with a light scheme set (skipping the per-file encoder-strategy search and FSST training) and are re-encoded by compaction; larger or unknown-size writes use the full default. Explicit levels 0..=10 pin the effort (0 = uncompressed canonical, 7 = the full default cascade i.e. the explicit opt-out, 8..=10 reserved). Compaction and rewrite outputs always use the full default encoding regardless of this setting.")
            .default("auto"),
        ParameterSpec::component("pk_conflict_detection")
            .description("Whether Cayenne scans existing primary keys on insert. 'auto' (default) detects conflicts and keeps one row per primary key. 'none' skips conflict detection and is only safe when the source enforces primary-key uniqueness and no row reaches the table twice; a full or append refresh does not guarantee that (an append without a time_column re-appends stored rows). 'none' is refused on a dataset that rewrites stored keys: refresh_mode: changes, or a writable dataset whose writes go to Cayenne (write_mode: write_back, write_mode: acceleration, or a sink source). A table created with 'none' keeps it: switching to 'auto' is refused until the acceleration is rebuilt, for example by one restart with mode: file_create.")
            .one_of(&["auto", "none"])
            .default("auto"),
        ParameterSpec::component("deletion_mode")
            .description("How primary-key deletions are recorded and applied. 'auto' (default) chooses per table: on Linux with 8 or more physical CPU cores, a small table on local disk (at most 8 MiB, and 1/32 of cayenne_target_file_size_mb) uses position deletes and is compacted whole alongside writers; other tables with a primary key use key deletes. 'key' records each delete by primary key and folds deletes in incrementally, alongside writers. 'position' records deletes by file position and folds them in by rewriting the whole table, pausing writes while that runs. A table without a primary key always uses position deletes.")
            .one_of(&["auto", "key", "position"])
            .default("auto"),
        ParameterSpec::component("upload_concurrency")
            .description("Maximum number of concurrent file uploads when writing multiple Vortex files. 'auto' (or unset) uses the runtime's CPU budget (see `runtime.cpu.cores`). The aggregate encode concurrency across all Cayenne tables is separately bounded by a process-global budget sized from that same value."),
        ParameterSpec::component("write_concurrency")
            .description("Writer partition override (parallel encoders) for unsorted Cayenne ingests. 'auto' (or unset) uses a small fixed default of 4, capped at the runtime's CPU budget (= runtime.query.target_partitions) and the process-global encode budget — deliberately not the full core count, because each table is sized independently and the per-table values sum across tables under concurrent CDC. Raise it explicitly for a table that needs more encode parallelism."),
        ParameterSpec::component("compaction_trigger_files")
            .description("Minimum number of small Vortex files in the current snapshot before tiered compaction runs. A 'small' file is one whose size is below cayenne_target_file_size_mb / 4. Default: 4 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 8 otherwise."),
        ParameterSpec::component("bake_deletion_index_trigger")
            .description("Deletion-index size (count of live primary-key tombstones) at or above which the seq-prefix bake (key-delete merge-on-read compaction) runs. The bake consolidates the settled older prefix of protected snapshots so their tombstones drop out of the live deletion index, lowering per-query merge-on-read probe cost at the cost of write amplification. A larger value bakes less often (bounds write-amp); a smaller value bakes more often (smaller index, cheaper probe). Key-delete tables only. Default: 50000."),
        ParameterSpec::component("compaction_trigger_protected_snapshots")
            .description("Number of protected snapshots before snapshot-maintenance compaction runs. This is separate from compaction_trigger_files so small-file tuning does not silently change scan amplification behavior. Default: 4 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 8 otherwise."),
        ParameterSpec::component("compaction_trigger_snapshot_age_ms")
            .description("Maximum age in milliseconds of the oldest protected snapshot before snapshot-maintenance compaction runs. Set to 0 to disable the age trigger. Default: 60000 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 300000 otherwise."),
        ParameterSpec::component("compaction_max_levels")
            .description("Maximum number of consecutive compaction passes per trigger. Bounds write amplification when tiered compaction keeps producing new candidates. Default: 3.")
            .default("3"),
        ParameterSpec::component("compaction_max_files_per_pick")
            .description("Maximum number of eligible file paths retained in one compaction candidate for trigger selection and observability. The current compactor rewrites the whole current snapshot once triggered, so this does not bound rewrite IO or memory. Default: 32.")
            .default("32"),
        ParameterSpec::component("compaction_background_interval_ms")
            .description("Background compaction interval in milliseconds. The accelerator runs a per-table background task at this interval. Set to 0 to disable the background task — inline compaction on writes still runs. Default: 10000 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 0 (disabled) for refresh_mode: full, whose whole-table replace leaves nothing to consolidate; 30000 otherwise."),
        ParameterSpec::component("inline_max_rows")
            .description("Maximum rows in a single write that can be inlined into the Cayenne metastore instead of writing a Vortex file. Set to 0 to disable write-entry inlining. Default: 1024 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 0 otherwise."),
        ParameterSpec::component("inline_max_bytes")
            .description("Maximum serialized Arrow IPC bytes in a single inlined Cayenne metastore entry. Set to 0 to disable write-entry inlining. Default: 1048576 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 0 otherwise."),
        ParameterSpec::component("inline_max_buffer_bytes")
            .description("Maximum Arrow in-memory bytes buffered while deciding whether to inline a write. Set to 0 to force the Vortex write path after the first buffered batch. Default: 4194304 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 0 otherwise."),
        ParameterSpec::component("inline_flush_max_rows")
            .description("Maximum inline rows before checkpointing inline data to Vortex. Default: 2048 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 10000 otherwise."),
        ParameterSpec::component("inline_flush_max_segments")
            .description("Maximum inline entries before checkpointing inline data to Vortex. Default: 16 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 64 otherwise."),
        ParameterSpec::component("inline_flush_max_bytes")
            .description("Maximum inline IPC bytes before checkpointing inline data to Vortex. Default: 2097152 for refresh_mode: caching, changes, or append with refresh_check_interval <= 5m; 8388608 otherwise."),
        ParameterSpec::component("cdc_durability")
            .description("Durability mode for the inline CDC write path. 'memory' (default, eligibility-gated) appends batches to an in-RAM tier and defers the source slot ack to a periodic/cap-triggered checkpoint, collapsing per-batch durability cost; on crash the un-checkpointed tail is replayed from the source slot (the apply is PK-idempotent, so exactly-once). Bounded by a per-table byte cap and a process-global byte budget so it cannot OOM. The memory path applies only to the small-write/CDC profile and non-partitioned tables; other profiles use 'file'. 'file' persists each CDC batch durably before advancing the source slot and remains the explicit conservative opt-out. Ignored, with a warning, for a dataset whose acceleration is in `runtime.state.location` (`runtime.params.cayenne_vnext`): there a change is visible once it is committed to the location, on every instance.")
            .one_of(&["file", "memory"])
            .default("memory"),
        ParameterSpec::component("cdc_mem_tier_max_bytes")
            .description("Per-table RAM-tier byte cap before a forced spill (checkpoint) and slot advance, in cdc_durability: memory mode only. Auto-derived from host memory (~1/64 of RAM, clamped to 256 MiB - 1 GiB; 256 MiB on hosts at or under 16 GiB) — a rare backstop now that the non-fence-blocking background checkpointer is the primary flush. Set 0 to disable the per-table cap; the process-global byte budget still bounds aggregate resident memory. When both are set, whichever is breached first triggers the spill."),
        ParameterSpec::component("cdc_mem_tier_max_age_ms")
            .description("Max wall-clock milliseconds a RAM-tier epoch may age before a forced checkpoint, in cdc_durability: memory mode only. Bounds the crash-replay window and the deferred source-slot ack for tables that never reach a byte threshold. Default 10000 (10 s). Set 0 to disable the age trigger."),
        ParameterSpec::component("cdc_mem_tier_min_flush_bytes")
            .description("Minimum resident RAM-tier bytes before the periodic background tick durably checkpoints, in cdc_durability: memory mode only. Bounds snapshot/delete-file churn: below this size a tick is skipped unless the tier age reached cdc_mem_tier_max_age_ms. Query freshness is unaffected (RAM rows are visible immediately); only the deferred slot ack waits. The write-path byte-cap spill is not gated. Auto-derived as 1/8 of the derived cdc_mem_tier_max_bytes (clamped to 32-128 MiB; 32 MiB on hosts at or under 16 GiB). Set 0 to flush on every tick."),
        ParameterSpec::component("cdc_mem_tier_checkpoint_interval_ms")
            .description("Periodic background mem-tier checkpoint interval in milliseconds, in cdc_durability: memory mode only. The accelerator spawns a per-table background task that checkpoints the RAM tier every interval (mirroring the background compactor); this advances the deferred source slot ack on an idle or pure-upsert stream that never trips a delete/truncate event trigger or a write-path cap. Default 1000 (1 s). Set 0 to disable the periodic task."),
        ParameterSpec::component("cdc_mem_tier_shards")
            .description("Number of PK-hash shards the in-RAM CDC tier is partitioned into, in cdc_durability: memory mode only (non-partitioned, key-based merge-on-read tables). Each shard is an independent serial validate->append domain keyed by the RowConverter OwnedRow bytes, so disjoint keys validate and append in parallel within one apply (intra-apply fan-out) while a key's whole version history — upserts AND delete tombstones — stays confined to its one owning shard (last-writer-wins preserved). Checkpoints are always all-shards-atomic on a single source-position axis. Default 1 (the byte-identical serial path). Raise (e.g. 4) on update/insert-heavy CDC tables to lift the per-apply serialization ceiling."),
        // Retired: these moved to the runtime (`runtime.adaptive_tuning`, `runtime.params.target_*`). They stay listed
        // only so `Parameters` drops them without a second, generic warning, and are left
        // out of the published schema.
        ParameterSpec::component("tuning").moved_to("runtime.adaptive_tuning"),
        ParameterSpec::component("goal_replication_lag").moved_to("runtime.params.target_replication_lag"),
        ParameterSpec::component("goal_freshness").moved_to("runtime.params.target_freshness"),
        ParameterSpec::component("goal_query_latency").moved_to("runtime.params.target_query_latency"),
        ParameterSpec::component("goal_convergence_window").moved_to("runtime.params.target_convergence_window"),
        ParameterSpec::component("goal_qph").moved_to("runtime.params.target_qph"),
        ParameterSpec::runtime("cdc_prefetch_buffer")
            .description("Per-dataset override for the CDC source-reader prefetch channel depth (envelopes)."),
        ParameterSpec::runtime("cdc_max_coalesced_envelopes")
            .description("Per-dataset override for the maximum number of CDC envelopes coalesced into a single accelerator write."),
        ParameterSpec::runtime("cdc_max_coalesced_bytes")
            .description("Per-dataset override for the byte budget (in bytes) of a coalesced CDC burst."),
        ParameterSpec::runtime("cdc_max_coalesce_age_ms")
            .description("Per-dataset override for the linger window (ms) the CDC apply loop waits for additional envelopes before flushing."),
        ParameterSpec::runtime("cdc_commit_timeout_ms")
            .description("Per-dataset override for the CDC source-side commit timeout (ms)."),
    ],
);

impl CayenneAccelerator {
    // Whether this dataset can share a catalog. Metastore selection decides
    // whether a file acceleration actually uses that catalog or stays local.
    fn can_share_catalog(source: &dyn AccelerationSource) -> bool {
        source.is_file_accelerated() && !metastore::caches_locally(source)
    }

    /// Missing metadata on a copy can arrive with a later replication pass.
    fn table_not_arrived(error: &(dyn std::error::Error + 'static)) -> bool {
        std::iter::successors(Some(error), |error| error.source()).any(|error| {
            matches!(
                error.downcast_ref::<cayenne::CatalogError>(),
                Some(
                    cayenne::CatalogError::CatalogNotArrived { .. }
                        | cayenne::CatalogError::DatasetNotArrived { .. }
                )
            )
        })
    }

    /// The object-native catalog `source`'s acceleration is shared through,
    /// opened if it is not yet: `None` when this instance alone writes the
    /// acceleration (not a file mode, a caching population, or another
    /// metastore).
    async fn shared_native_catalog(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<
        Option<Arc<cayenne::metastore::object_native::ObjectNativeCatalog>>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        // Only a file-mode acceleration placed in the object-native metastore is
        // shared through the state location. A caching population is this
        // instance's own.
        if !Self::can_share_catalog(source) {
            return Ok(None);
        }
        let metadata_dir = Self::resolve_metadata_dir(source.acceleration());
        if self.metastore_type_for(source, &metadata_dir).await?
            != metastore::Metastore::ObjectNative
        {
            return Ok(None);
        }
        let opened = self
            .get_or_create_catalog(&metadata_dir, metastore::Metastore::ObjectNative, source)
            .await?;
        let Some(native) = opened.native() else {
            return Err(format!(
                "Cayenne object-native catalog for dataset '{}' did not open",
                source.name()
            )
            .into());
        };
        Ok(Some(Arc::clone(native)))
    }
}

impl CayenneAccelerator {
    /// Whether this instance waits to write `source`'s acceleration in the
    /// object-native location under its own instance ID: the lease names this
    /// ID, but another process holds it (a previous run's, until it lapses).
    fn waits_to_write(&self, source: &dyn AccelerationSource) -> bool {
        if metastore::caches_locally(source) {
            return false;
        }
        let Some(catalog) = self.opened_native_catalog(source) else {
            return false;
        };
        let name = source.name().to_string();
        if catalog.copy_of().is_some() {
            return true;
        }
        let (Some(writing), Some(holder)) =
            (catalog.writer_watch(&name), catalog.writer_identity(&name))
        else {
            return false;
        };
        !*writing.borrow() && holder.borrow().as_deref() == Some(util::instance_id::instance_id())
    }
}

#[async_trait]
impl DataAccelerator for CayenneAccelerator {
    async fn stored_replica_table(
        &self,
        source: &dyn AccelerationSource,
        declared_from: &str,
    ) -> Result<
        data_accelerator_api::StoredReplicaTable,
        data_accelerator_api::StoredReplicaTableError,
    > {
        use data_accelerator_api::{StoredReplicaTable, StoredReplicaTableError};
        use runtime_state_location::{CheckAttempt, StateLocationRole};

        // Waiting here keeps a copied dataset off the writer load path even
        // when its state-location check has not finished yet.
        if !Self::can_share_catalog(source)
            || matches!(
                self.cluster_role,
                Some(runtime_component::ClusterRole::Scheduler)
            )
            || self.clustered_on_local_location(source)
            || !matches!(Self::vnext_enabled(source), Ok(true))
        {
            return Ok(StoredReplicaTable::NotReplicated);
        }
        let Some(check) = source.state_location_check() else {
            return Ok(StoredReplicaTable::NotReplicated);
        };
        let recorded_address = match check.wait_for_attempt().await {
            CheckAttempt::Passed(StateLocationRole::Writer) => {
                return Ok(StoredReplicaTable::NotReplicated);
            }
            CheckAttempt::Passed(StateLocationRole::ReadReplica { recorded_address }) => {
                recorded_address
            }
            CheckAttempt::Retrying(error) => {
                return Err(StoredReplicaTableError::StateLocationCheck {
                    source: metastore::check_failure(check.location(), &error).into(),
                });
            }
            CheckAttempt::Refused(reason) => {
                return Err(StoredReplicaTableError::Storage {
                    source: reason.to_string().into(),
                });
            }
        };
        let storage = |error: CheckpointError| StoredReplicaTableError::Storage {
            source: Box::new(error),
        };
        let not_arrived = || StoredReplicaTable::NotArrived {
            recorded_address: Arc::clone(&recorded_address),
            configured_address: check.location().to_owned(),
        };

        let catalog = match self.shared_native_catalog(source).await {
            Ok(Some(catalog))
                if catalog.copy_of().is_some_and(|copy| {
                    copy.recorded_address == recorded_address
                        && copy.configured_address.as_ref() == check.location()
                }) =>
            {
                catalog
            }
            Ok(Some(_)) => {
                let location = metastore::object_native_location(source).map_err(|error| {
                    StoredReplicaTableError::Storage {
                        source: error.into(),
                    }
                })?;
                return Err(StoredReplicaTableError::Storage {
                    source: metastore::unfinished_startup_check_message(
                        &source.name().to_string(),
                        &location.location,
                    )
                    .into(),
                });
            }
            Ok(None) => return Ok(StoredReplicaTable::NotReplicated),
            Err(error) if Self::table_not_arrived(error.as_ref()) => {
                return Ok(not_arrived());
            }
            Err(error) => return Err(StoredReplicaTableError::Storage { source: error }),
        };

        let partition_by = source
            .acceleration()
            .into_iter()
            .flat_map(|acceleration| {
                acceleration
                    .partition_by
                    .iter()
                    .map(|partition| format!("{}\u{0}{}", partition.name, partition.expression))
            })
            .collect::<Vec<_>>();
        let mut definition = cayenne::DatasetDefinition::new(&source.app().name)
            .with_setting("from", declared_from)
            .with_list_setting("partition_by", &partition_by);
        if let Some(key) = source
            .acceleration()
            .and_then(|settings| settings.primary_key.as_ref())
        {
            let columns = key.iter().map(ToString::to_string).collect::<Vec<_>>();
            definition = definition.with_list_setting("primary_key", &columns);
        }
        let name = source.name().to_string();
        let mut stored = catalog.stored_replica_table(&name, &definition).await;
        if stored.is_ok() {
            let initial_load =
                native_sidecar::NativeSidecar::new(Arc::clone(&catalog), name.clone())
                    .blob_checkpoint_store(runtime_checkpoint_api::INITIAL_LOAD_TABLE)
                    .map_err(storage)?
                    .get()
                    .await
                    .map_err(storage)?;
            if initial_load.is_none() {
                return Ok(StoredReplicaTable::AwaitingInitialLoad {
                    recorded_address,
                    configured_address: check.location().to_owned(),
                });
            }
            // The version with the record can be newer than the one read above, and have
            // another schema. The table opens after this, so it holds what the load committed.
            stored = catalog.stored_replica_table(&name, &definition).await;
        }
        match stored {
            Ok(table) => Ok(StoredReplicaTable::Present {
                schema: table.schema,
                primary_key: table.primary_key,
                recorded_address,
            }),
            Err(error)
                if matches!(&error, cayenne::CatalogError::TableNotFound { .. })
                    || Self::table_not_arrived(&error) =>
            {
                Ok(not_arrived())
            }
            Err(error) => Err(StoredReplicaTableError::Storage {
                source: Box::new(error),
            }),
        }
    }

    fn supports_scan_replanning(&self, provider: &dyn datafusion::catalog::TableProvider) -> bool {
        provider
            .downcast_ref::<cayenne::CayenneTableProvider>()
            .is_some()
    }

    fn ddl_handler(&self) -> Arc<dyn datafusion_ddl::CatalogDdlHandler> {
        Arc::new(cayenne::CayenneDdlHandler {})
    }
    fn dml_handler(
        &self,
        catalog: &'static str,
        schema: &'static str,
    ) -> Arc<dyn datafusion_dml::CatalogDmlHandler> {
        Arc::new(cayenne::ddl::CayenneDmlHandler::new(catalog, schema))
    }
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
    ) -> datafusion::error::Result<LocalMergePlanInput> {
        let input = cayenne::ddl::build_local_merge_plan_input(
            session,
            default_catalog,
            default_schema,
            target_table,
            source_table,
            target_qualifier,
            source_qualifier,
            on_keys,
            assignment_sql,
        )
        .await?;
        Ok(LocalMergePlanInput {
            params: input.params,
            projected_input: input.projected_input,
        })
    }
    fn install_logical_rules(
        &self,
        rules: &mut Vec<Arc<dyn OptimizerRule + Send + Sync>>,
        flags: CayenneOptimizerRules,
        cte: spicepod::component::runtime::CteMaterialization,
        is_engine_table: data_accelerator_api::TableProviderPredicate,
        acceleration_read: data_accelerator_api::AccelerationReadLookup,
    ) {
        let is_engine_table = seeing_through_json_key_scans(is_engine_table);
        if cte.is_auto() {
            insert_cayenne_cte_materialization(rules, Arc::clone(&is_engine_table));
        }
        if flags.filter_propagation() {
            insert_cayenne_filter_propagation_rule(rules, Arc::clone(&is_engine_table));
        }
        if flags.cross_join_reassociation() {
            insert_cayenne_cross_join_reassociation_rule(rules, Arc::clone(&is_engine_table));
        }
        if flags.inlist_to_range() {
            insert_cayenne_inlist_to_range_rewrite(rules, Arc::clone(&is_engine_table));
        }
        if flags.semi_join_pushdown() {
            insert_cayenne_push_down_semi_join(rules, Arc::clone(&is_engine_table));
        }
        // Not one of the selectable rules: a key column answers what the JSON
        // read it replaces does.
        insert_cayenne_json_key_rewrite(rules, acceleration_read);
    }
    fn install_physical_rules(
        &self,
        mut state: SessionStateBuilder,
        flags: CayenneOptimizerRules,
        exact_join_filter_memory_limit: usize,
    ) -> SessionStateBuilder {
        state = cayenne::proven_conjuncts::with_proven_conjunct_removal(state);
        if flags.dynamic_filter_sharing() {
            state = state
                .with_physical_optimizer_rule(Arc::new(CayenneDynamicFilterSharing::new()))
                .with_physical_optimizer_rule(Arc::new(CayenneTopKFileOrder::new()));
        }
        if flags.maintained_aggregate() {
            state = state
                .with_physical_optimizer_rule(Arc::new(CayenneMaintainedAggregateRewriter::new()));
        }
        if flags.stats_aggregate() {
            state =
                state.with_physical_optimizer_rule(Arc::new(CayenneStatsAggregateRewriter::new()));
            // A partial aggregate the statistics could not answer may still take
            // the states of files it aggregated before from the per-file cache.
            state = state
                .with_physical_optimizer_rule(Arc::new(CayenneFileAggregateCacheRewriter::new()));
        }
        if flags.anti_join_sort_merge() {
            state = state
                .with_physical_optimizer_rule(Arc::new(CayenneAntiJoinSortMergeRewriter::new()));
        }
        // Opt-in: restores the forked exact in-list join accumulator seam
        // (`ExactLeftAccumulator`). Off by default — the default path uses
        // DataFusion 53's native hash-join dynamic-filter pushdown sized by
        // `configure_hash_join_memory_limits` above. When enabled, clamp the
        // process-wide shared in-list reservation and register the rewriter
        // after the sort-merge rewrite so it only touches remaining
        // `HashJoinExec` nodes.
        if flags.exact_join_filter() {
            clamp_maximum_shared_inlist_memory_bytes(exact_join_filter_memory_limit);
            state = state.with_physical_optimizer_rule(Arc::new(CayenneJoinRewriter::new()));
        } else {
            let _ = exact_join_filter_memory_limit;
        }
        state
    }
    fn extension_planners(
        &self,
    ) -> Vec<Arc<dyn datafusion::physical_planner::ExtensionPlanner + Send + Sync>> {
        vec![Arc::new(CayenneCteMaterializationPlanner)]
    }
    fn physical_codec(&self) -> Arc<dyn data_accelerator_api::EnginePhysicalCodec> {
        Arc::new(CayennePhysicalCodec)
    }

    fn prepare_append(&self, batches: &[arrow::array::RecordBatch]) {
        // A prepared payload is a compressed write-buffer entry, which only a
        // table on the object-native metastore stores: until one opens there,
        // preparing it would be work no write takes.
        if self
            .native_catalogs
            .read()
            .values()
            .any(|cell| cell.get().is_some())
        {
            cayenne::provider::prepared_append::prepare_on_compute_pool(batches);
        }
    }

    fn begin_transaction(&self) -> Arc<dyn data_accelerator_api::EngineTransaction> {
        Arc::new(store::CayenneEngineTransaction(
            cayenne::CayenneTransaction::new(),
        ))
    }

    async fn table_partition_expr(
        &self,
        catalog: &dyn datafusion::catalog::CatalogProvider,
        schema_name: &str,
        table_name: &str,
    ) -> Option<Result<Option<String>, data_accelerator_api::catalog::PartitionMetadataReadError>>
    {
        let provider = cayenne::ddl::get_cayenne_provider(catalog)?;
        let metadata_table_name = format!("{schema_name}/{table_name}");
        Some(
            provider
                .metadata_catalog()
                .get_table(&metadata_table_name)
                .await
                .map(|metadata| metadata.partition_column)
                .map_err(
                    |source| data_accelerator_api::catalog::PartitionMetadataReadError {
                        schema_name: schema_name.to_string(),
                        table_name: table_name.to_string(),
                        source: Box::new(source),
                    },
                ),
        )
    }

    fn with_optimizer_config(
        &self,
        config: datafusion::prelude::SessionConfig,
        settings: data_accelerator_api::OptimizerConfigSettings,
    ) -> datafusion::prelude::SessionConfig {
        let mut optimizer = cayenne::optimizer_rules::CayenneOptimizerConfig::default();
        if let Some(sort_merge_min_rows) = settings.sort_merge_min_rows {
            optimizer.sort_merge_min_rows = sort_merge_min_rows;
        }
        if let Some(fraction) = settings.sort_merge_memory_pool_fraction {
            optimizer.sort_merge_memory_pool_fraction = fraction;
        }
        optimizer.sort_merge_memory_pool_bytes =
            Some(usize::try_from(settings.effective_memory_limit).unwrap_or(usize::MAX));
        optimizer.exact_join_filter_max_bytes = settings.exact_join_filter_memory_limit;
        config.with_option_extension(optimizer)
    }

    async fn catalog_provider(
        &self,
        request: data_accelerator_api::catalog::CatalogProviderRequest,
    ) -> Result<
        Arc<dyn data_components::RefreshableCatalogProvider>,
        data_accelerator_api::store::BoxError,
    > {
        catalog::catalog_provider(self, request).await
    }

    fn distributed_ddl_handler(
        &self,
        executor_registry: Arc<runtime_cluster::ExecutorRegistry>,
    ) -> Arc<dyn datafusion_ddl::CatalogDdlHandler> {
        Arc::new(cayenne_ddl::DistributedCayenneDdlHandler::new(
            executor_registry,
        ))
    }

    fn distributed_dml_handler(
        &self,
        executor_registry: Arc<runtime_cluster::ExecutorRegistry>,
        io_runtime: Option<tokio::runtime::Handle>,
        partition_exprs: Arc<dyn data_accelerator_api::catalog::PartitionExprResolver>,
    ) -> Arc<dyn datafusion_dml::CatalogDmlHandler> {
        Arc::new(cayenne_ddl::DistributedCayenneDmlHandler::new(
            executor_registry,
            io_runtime,
            partition_exprs,
        ))
    }

    fn install_budgets(&self, budgets: &data_accelerator_api::EngineBudgets) {
        // These process-global limits must be ready for a Cayenne table added
        // through DDL. Only announce them at startup when the initial Spicepod
        // actually configures a Cayenne workload.
        let cayenne_configured = budgets.cayenne_configured;

        // Cap the aggregate number of concurrent Vortex encode shards across ALL
        // Cayenne tables. Per-table `cayenne_write_concurrency` is sized in
        // isolation — its unset default is conservative, but it can be raised per
        // table — so without this a fleet of tables writing at once would sum their
        // per-table shard counts and oversubscribe the machine. CPU-bound encode
        // past the core count buys no throughput, only contention.
        //
        // The ceiling is the core count MINUS a query reserve (a quarter of the
        // cores, at least 2, never reducing the budget below 1): encode shards
        // run on the same runtime as OLAP query threads, and an HTAP burst that
        // takes every core measurably starves concurrent scans (the validated
        // #11170 mechanism — lowering write fan-out yielded 3-11x OLAP latency
        // wins from CPU-contention relief alone). Compaction is unaffected: it
        // has its own dedicated runtime and memory carve-out.
        let encode_budget = budgets.encode_budget;
        cayenne::set_global_encode_concurrency(encode_budget);
        if cayenne_configured {
            tracing::info!(target: "runtime::datafusion",
                encode_budget,
                "Cayenne global encode-concurrency budget active (caps aggregate write-encode shards across all tables)"
            );
        }

        // Install the process-global query-admission governor so the per-table
        // adaptive CDC controller can SHED concurrent analytical queries when a
        // memory-mode table is behind its freshness/lag SLO AND CPU is the
        // contended resource — handing cores back to the CDC apply — then restore
        // them when it catches up. Reuses the SAME count-based admission semaphore
        // the query path acquires from (deadlock-safe: it admits whole queries, not
        // partitions). A no-op when admission is unbounded
        // (`runtime.query.max_concurrent_queries` unset → no semaphore).
        if let Some((semaphore, max)) = &budgets.query_admission {
            // No queries run at install time, so `available_permits()` is the pool's
            // full capacity (`max_concurrent_queries`).
            let max = *max;
            cayenne::set_query_admission_governor(Arc::clone(semaphore), max);
            if cayenne_configured {
                tracing::info!(target: "runtime::datafusion",
                    max_concurrent_queries = max,
                    "Cayenne adaptive query-admission throttle active (controller sheds concurrent queries when CDC is behind its freshness/lag SLO under CPU contention)"
                );
            }
        }

        // Install the cgroup-aware memory budget the dynamic auto-tuner uses to
        // compute memory pressure (so the control loop closes on memory, not just
        // ingest/query behavior). Mirrors the encode budget: injected here so the
        // cayenne crate needs no runtime-specific resource detection of its own.
        // Read from the value captured at build time rather than re-probing:
        // `get_total_memory` rebuilds a sysinfo System on every call.
        let memory_budget = budgets.memory_budget;
        cayenne::set_global_memory_budget(memory_budget);
        if cayenne_configured {
            tracing::info!(target: "runtime::datafusion",
                memory_budget,
                "Cayenne dynamic-tuning memory budget active (cgroup-aware)"
            );
        }

        // Install the process-global in-memory CDC tier byte budget: the hard
        // aggregate RAM ceiling for `cdc_durability: memory` across ALL Cayenne
        // tables. Per-table `cayenne_cdc_mem_tier_max_bytes` is sized in
        // isolation; without this global cap a fleet of memory-mode tables would
        // sum their per-table caps and blow the box (the no-global-cap lesson,
        // applied to memory). An over-budget append spills to durable Vortex (and,
        // under sustained overload, falls back to the durable path) rather than
        // growing the tier. File-mode tables never touch this budget.
        //
        // CRITICAL: this budget is COORDINATED with the query + compaction memory
        // pools (sized in `DataFusionBuilder::build`). The tier lives off-pool, so
        // sizing it from total RAM in isolation summed with the off-pool tier and
        // the in-pool query/compaction budgets to >100% of host — the SF1000
        // process OOM (RSS 242 GiB on a 256 GiB box). `mem_tier_budget_bytes` is
        // instead the host RAM left after the query pool, the compaction pool, and
        // a headroom reserve, so the off-pool tier and the on-pool
        // query/compaction budgets are coordinated against host RAM (see
        // `coordinated_mem_tier_budget` for the exact bound and its precondition).
        // The per-table caps and the spill/durable fallbacks stay the OOM
        // backstops; the dynamic re-partition sampler below may later resize this
        // budget within the same envelope.
        //
        // It belongs with the other process-global budgets rather than with the
        // compaction runtime because the tier is independent of compaction: a
        // `mode: memory` table holds its whole dataset in the tier and never
        // produces a file to compact, so pairing the two would leave exactly that
        // pod's tier uncapped — with the query pool already shrunk to make room
        // for it. `mem_tier_budget_bytes` is `None` when no configured table can
        // reach the tier (and for a non-Cayenne deployment): nothing to bound, so
        // nothing is installed and no tuning warning is emitted.
        // Aggregate ceiling on the PK keyset caches. Each table derives its own
        // from `pk_keyset_cache_mb` — ~1/32 of memory, clamped 256 MiB–8 GiB —
        // with no view of its siblings, so a seven-table CDC pod on a 96 GiB host
        // grants 21 GiB in total that no single table can ever exceed. Measured
        // at SF-1000: ~14.5 GiB resident in keysets and not one over-budget
        // event, because every table was correctly inside its own limit.
        //
        // 1/16 of the coordinated total, the same order as one table's own
        // ceiling: generous enough that a single-table pod is unaffected (it
        // clamps to its own figure anyway) while a fleet shares one bound
        // instead of multiplying it. Over the ceiling a table degrades to its
        // bloom, which is the fallback an over-budget table already takes.
        let pk_keyset_budget_bytes = budgets.pk_keyset_budget_bytes;
        cayenne::set_global_pk_keyset_bytes(pk_keyset_budget_bytes);
        if cayenne_configured {
            tracing::info!(target: "runtime::datafusion",
                pk_keyset_budget_bytes,
                total_memory = budgets.memory_budget,
                "Cayenne global PK keyset byte budget active (bounds the SUM of per-table keyset caches, which are sized independently)"
            );
        }

        if let Some(mem_tier_budget_bytes) = budgets.mem_tier_budget_bytes {
            cayenne::set_global_mem_tier_bytes(mem_tier_budget_bytes);
            // Mirror mem-tier `used` into the query MemoryPool so operators and
            // the planner see CDC RAM as reserved (visibility). Hard bound stays
            // the byte budget + spill path; the account is infallible resize.
            // Install AFTER the budget so the seed reads used=0.
            cayenne::set_global_mem_tier_pool_account(&budgets.query_memory_pool);
            tracing::info!(target: "runtime::datafusion",
                mem_tier_budget_bytes,
                query_memory_pool_bytes = budgets.query_memory_pool_bytes,
                compaction_memory_bytes = budgets.compaction_memory_bytes.unwrap_or(0),
                total_memory = budgets.memory_budget,
                "Cayenne global in-memory CDC tier byte budget active (coordinated with the query + compaction pools so their sum stays within host RAM)"
            );
        }
    }

    // Connections opened after configuration pick up these process-global SQLite
    // pragmas; unset parameters retain SqliteMetastoreConfig's defaults.
    fn configure(&self, config: &data_accelerator_api::EngineConfig<'_>) {
        let runtime_params = config.runtime_params;
        disk_cache::install(runtime_params, config.state, config.cluster_role);
        cayenne::set_scan_cache_budget(config.scan_cache_budget_bytes);
        let mut metastore_cfg = cayenne::SqliteMetastoreConfig::default();
        if let Some(v) = parse_usize_runtime_param(runtime_params, CAYENNE_METASTORE_CACHE_MB_PARAM)
        {
            metastore_cfg.cache_size_mb = v;
        }
        if let Some(v) = parse_usize_runtime_param(runtime_params, CAYENNE_METASTORE_MMAP_MB_PARAM)
        {
            metastore_cfg.mmap_size_bytes = i64::try_from(v.saturating_mul(1024 * 1024))
                .unwrap_or(metastore_cfg.mmap_size_bytes);
        }
        if let Some(v) =
            parse_usize_runtime_param(runtime_params, CAYENNE_METASTORE_BUSY_TIMEOUT_MS_PARAM)
        {
            metastore_cfg.busy_timeout_ms =
                u64::try_from(v).unwrap_or(metastore_cfg.busy_timeout_ms);
        }
        if let Some(v) = parse_usize_runtime_param(
            runtime_params,
            CAYENNE_METASTORE_WAL_AUTOCHECKPOINT_PAGES_PARAM,
        ) {
            metastore_cfg.wal_autocheckpoint_pages =
                u32::try_from(v).unwrap_or(metastore_cfg.wal_autocheckpoint_pages);
        }
        if let Some(v) = parse_usize_runtime_param(
            runtime_params,
            CAYENNE_METASTORE_WAL_TRUNCATE_THRESHOLD_MB_PARAM,
        ) {
            metastore_cfg.wal_truncate_threshold_bytes =
                u64::try_from(v.saturating_mul(1024 * 1024))
                    .unwrap_or(metastore_cfg.wal_truncate_threshold_bytes);
        }
        if let Some(av) = runtime_params.get(CAYENNE_METASTORE_AUTO_VACUUM_PARAM) {
            let mode = match av.to_lowercase().as_str() {
                "none" => Some(cayenne::SqliteAutoVacuum::None),
                "incremental" => Some(cayenne::SqliteAutoVacuum::Incremental),
                "full" => Some(cayenne::SqliteAutoVacuum::Full),
                other => {
                    tracing::warn!(target: "runtime::builder",
                        "Invalid `cayenne_metastore_auto_vacuum` value '{other}'; expected none|incremental|full. Keeping the default, so metastore page reclamation is unchanged. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
                    );
                    None
                }
            };
            // Like every sibling tunable in this block, an unusable value
            // leaves `metastore_cfg` on the value it already holds — one
            // source for the default, which cannot drift when it moves.
            if let Some(mode) = mode {
                metastore_cfg.auto_vacuum = mode;
            }
            log_applied_cayenne_param(
                CAYENNE_METASTORE_AUTO_VACUUM_PARAM,
                mode.map(|_| av.to_lowercase()),
            );
        }
        if let Some(v) = parse_usize_runtime_param(
            runtime_params,
            CAYENNE_METASTORE_INCREMENTAL_VACUUM_PAGES_PARAM,
        ) {
            metastore_cfg.incremental_vacuum_pages =
                u32::try_from(v).unwrap_or(metastore_cfg.incremental_vacuum_pages);
        }
        cayenne::set_sqlite_metastore_config(metastore_cfg);
    }

    fn set_compaction_runtime(&self, handle: tokio::runtime::Handle, env: Option<Arc<RuntimeEnv>>) {
        cayenne::set_compaction_runtime_handle(handle);
        if let Some(env) = env {
            cayenne::set_compaction_runtime_env(env);
        }
    }

    fn mem_tier_pool_account_bytes(&self) -> Option<usize> {
        cayenne::global_mem_tier_pool_account_bytes()
    }

    fn update_mem_tier_total(&self, bytes: u64) {
        cayenne::update_global_mem_tier_total(bytes);
    }

    fn begin_shutdown(&self) {
        cayenne::begin_compaction_shutdown();
    }

    async fn drain(&self, timeout: Duration) -> data_accelerator_api::DrainOutcome {
        let drained = cayenne::drain_compaction_tasks(timeout).await;
        data_accelerator_api::DrainOutcome {
            drained,
            remaining: if drained {
                0
            } else {
                cayenne::in_flight_compaction_tasks()
            },
        }
    }

    fn in_flight_tasks(&self) -> usize {
        cayenne::in_flight_compaction_tasks()
    }

    fn reset_shutdown(&self) {
        cayenne::reset_compaction_shutdown();
    }

    fn record_query(
        &self,
        tables: &mut dyn Iterator<Item = &datafusion::common::TableReference>,
        latency_ms: f64,
    ) {
        let mut touched_cayenne = false;
        for table in tables {
            touched_cayenne |= cayenne::record_query_latency(table.table(), latency_ms);
        }
        // A query touching several Cayenne tables contributes one unit of throughput.
        if touched_cayenne {
            cayenne::record_global_query(latency_ms);
        }
    }

    async fn stored_data_is_shared(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        // A caching population is in this instance's own catalog, which no other
        // instance reads.
        if !source.is_file_accelerated() || metastore::caches_locally(source) {
            return Ok(false);
        }
        let catalog = self.catalog_for_source(source).await?;
        match catalog.get_table(&source.name().to_string()).await {
            Ok(stored) => Ok(data_in_state_location(catalog.as_ref(), &stored.path)),
            Err(cayenne::CatalogError::TableNotFound { .. }) => Ok(false),
            Err(error) => Err(Box::new(error)),
        }
    }

    async fn writer_role(
        &self,
        source: &dyn AccelerationSource,
    ) -> Option<data_accelerator_api::WriterRole> {
        // Only an acceleration in the object-native location is shared with
        // other instances; any other, including a caching population, is written
        // by this instance alone.
        if metastore::caches_locally(source) {
            return None;
        }
        let catalog = self.opened_native_catalog(source)?;
        let name = source.name().to_string();
        Some(data_accelerator_api::WriterRole {
            read_replica_of: catalog
                .copy_of()
                .map(|copy| Arc::clone(&copy.recorded_address)),
            writes: catalog.writer_watch(&name)?,
            writer: catalog.writer_identity(&name)?,
            reopens: catalog.reopen_watch(&name)?,
        })
    }

    fn recreate_awaits_writer(&self, source: &dyn AccelerationSource) -> bool {
        self.deferred_recreates
            .lock()
            .contains(&source.name().to_string())
    }

    fn executors_share(&self, source: &dyn AccelerationSource) -> bool {
        self.cluster_role.is_some()
            && !self.clustered_on_local_location(source)
            && metastore::executors_share(source)
    }

    async fn location_state(
        &self,
        source: &dyn AccelerationSource,
    ) -> Vec<runtime_state_location::StateFeature> {
        match self.keeps_state_in_location(source).await {
            Ok(true) => vec![
                runtime_state_location::StateFeature::CayenneMetastore,
                runtime_state_location::StateFeature::CayenneData,
            ],
            Ok(false) | Err(_) => Vec::new(),
        }
    }

    async fn release_writer_leases(&self) {
        let catalogs: Vec<_> = self
            .native_catalogs
            .read()
            .values()
            .filter_map(|cell| cell.get().cloned())
            .collect();
        for catalog in catalogs {
            catalog.release_writer_leases().await;
        }
    }

    fn dataset_will_not_open(&self, dataset: &TableReference) {
        let dataset = dataset.to_string();
        let mut refused = self.refused_datasets.lock();
        refused.insert(dataset.clone());
        for cell in self
            .native_catalogs
            .read()
            .values()
            .chain(std::iter::once(&self.instance_catalog))
        {
            if let Some(catalog) = cell.get() {
                catalog.refuse_dataset(&dataset);
            }
        }
        drop(refused);
    }

    async fn shared_location_id(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        match self.shared_native_catalog(source).await? {
            Some(native) => Ok(Some(native.location_id().await?)),
            None => Ok(None),
        }
    }

    async fn declare_change_consumer(
        &self,
        source: &dyn AccelerationSource,
        consumer: &str,
        datasets: &[String],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if let Some(native) = self.shared_native_catalog(source).await? {
            native.declare_consumer(consumer, datasets);
        }
        Ok(())
    }

    async fn change_sink(
        &self,
        context: runtime_acceleration::change_sink::ChangeSinkContext,
        runtime: &tokio::runtime::Handle,
        capacity: usize,
    ) -> datafusion::error::Result<Option<runtime_acceleration::change_sink::ChangeSink>> {
        let backend = change_sink::CayenneChangeSinkBackend::try_new(context.clone())
            .unwrap_or_else(|| {
                let schema_evolution = change_sink::provider_schema_evolution(&context.table);
                Arc::new(
                    runtime_acceleration::change_sink::provider::ProviderChangeSinkBackend::new(
                        context,
                    )
                    .with_ordered_replacement()
                    .with_schema_evolution(schema_evolution),
                )
            });
        Ok(Some(runtime_acceleration::change_sink::ChangeSink::new(
            backend,
            util::session_state::session_context(),
            runtime,
            capacity,
        )))
    }

    async fn adaptive_tuning_seeds(
        &self,
        adaptive_tuning: spicepod::component::runtime::AdaptiveTuning,
        runtime_params: &std::collections::HashMap<String, String>,
        data_path: &str,
        metastore_path: &str,
    ) -> data_accelerator_api::AdaptiveTuningOutcome {
        let targets = parse_tuning_targets(runtime_params);
        if !adaptive_tuning.is_enabled() {
            return data_accelerator_api::AdaptiveTuningOutcome {
                seeds: None,
                targets,
            };
        }

        // No `StorageProfile` override is plumbed on the catalog path, and a catalog has
        // no schema inference, so the seed comes from the detected hardware alone.
        let hardware = autotune::HardwareProfile::detect(
            runtime_acceleration::acceleration::StorageProfile::Auto,
            data_path,
            metastore_path,
        )
        .await;
        let caps = hardware.inline_flush_caps(&autotune::WorkloadProfile::default());

        data_accelerator_api::AdaptiveTuningOutcome {
            targets,
            seeds: Some(data_accelerator_api::AdaptiveTuningSeeds {
                // A small-write cadence, so the controller has a tick to ride.
                compaction_background_interval_ms: 10_000,
                compaction_trigger_files: 4,
                inline_flush_max_rows: caps.max_rows,
                inline_flush_max_segments: caps.max_segments,
                inline_flush_max_bytes: caps.max_bytes,
                // The CPU entitlement, so the controller's [1, cores] window matches it.
                write_concurrency: hardware.cores,
            }),
        }
    }

    fn spicepod_write_profile(
        &self,
        acceleration: &spicepod::acceleration::Acceleration,
        unset_refresh_mode: runtime_acceleration::acceleration::RefreshMode,
        connector: Option<&str>,
    ) -> Option<data_accelerator_api::SpicepodWriteProfile> {
        // The contract is `None` unless the acceleration uses this engine. The runtime
        // enumerates Cayenne accelerations before asking, so this is the implementation
        // holding up its own end: another consumer would otherwise get a confident
        // Cayenne classification for a DuckDB or Arrow acceleration.
        if !acceleration.engine_name().eq_ignore_ascii_case("cayenne") {
            return None;
        }

        let profile =
            RefreshWriteProfile::from_spicepod(acceleration, unset_refresh_mode, connector);
        let (_, inline_max_bytes, inline_max_buffer_bytes) = profile.inline_admission_caps();
        Some(data_accelerator_api::SpicepodWriteProfile {
            uses_cdc_tier: profile.uses_cdc_tier(),
            needs_compaction: profile.needs_compaction(),
            inlines_small_writes: profile.inlines_small_writes(),
            inline_max_bytes,
            inline_max_buffer_bytes,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &'static str {
        "cayenne"
    }

    fn type_rewrite_rules(&self) -> arrow_tools::type_rewrite::TypeRewriteRules {
        cayenne::CAYENNE_TYPE_REWRITE_RULES
    }

    fn valid_file_extensions(&self) -> Vec<&'static str> {
        vec!["cayenne"]
    }

    fn file_path(&self, source: &dyn AccelerationSource) -> Result<String, FilePathError> {
        self.cayenne_data_dir(source)
            .map_err(|err| FilePathError::External {
                engine: Engine::Cayenne,
                source: err.into(),
            })
    }

    fn acceleration_layout(&self, source: &dyn AccelerationSource) -> AccelerationLayout {
        let Ok(data_dir) = self.cayenne_data_dir(source) else {
            return AccelerationLayout::default();
        };

        let metadata_dir = self.metadata_dir_for(source.acceleration());

        AccelerationLayout::cayenne(PathBuf::from(metadata_dir), PathBuf::from(data_dir))
    }

    fn is_initialized(&self, source: &dyn AccelerationSource) -> bool {
        if !source.is_file_accelerated() {
            return true; // memory mode Vortex is always initialized
        }

        // S3 Express One Zone paths are always considered initialized
        // (the bucket/prefix is assumed to exist or will be created by the object store)
        if s3::is_s3_express_data_path(source) {
            // For S3 Express, we need to check if the metadata database exists locally
            return self.metadata_db_exists(source);
        }

        // For local storage, check if both the data directory and metadata database exist
        let Ok(dir_path) = self.file_path(source) else {
            return false;
        };

        // Check if the data directory exists
        if !PathBuf::from(&dir_path).exists() {
            return false;
        }

        // Also check if the metadata database exists (indicates proper initialization)
        self.metadata_db_exists(source)
    }

    /// Initializes a `Cayenne` database for the dataset
    /// If the dataset is not file-accelerated, this is a no-op
    /// Creates the data directory if it doesn't exist
    /// Cayenne keeps its sidecar tables in the metastore database beside the dataset's
    /// Cayenne directory, not in the dataset's own store.
    async fn sidecar(
        &self,
        source: &dyn AccelerationSource,
        open_option: OpenOption,
    ) -> Result<Arc<dyn AcceleratorSidecar>, CheckpointError> {
        self.open_checkpoint_sidecar(source, open_option).await
    }

    async fn validate_init(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // First, and in every mode: `init` follows this with a snapshot bootstrap and,
        // for `mode: file_create`, a delete of the data directory, neither of which may
        // run over a Turso metastore.
        self.ensure_supported_metastore(source).await?;

        if !source.is_file_accelerated() {
            return Ok(());
        }

        Self::ensure_data_path_supported(source)?;
        // Under `runtime.params.cayenne_vnext`, a setting the object-native metastore
        // does not support refuses the dataset here, before `init` acts on it (an S3
        // Express bucket, a snapshot). A cluster scheduler opens no acceleration, and
        // a cluster on a `file://` state location stays on SQLite.
        if Self::vnext_enabled(source)?
            && !matches!(
                self.cluster_role,
                Some(runtime_component::ClusterRole::Scheduler)
            )
            && !self.clustered_on_local_location(source)
        {
            ensure_setting_supported(
                &source.name().to_string(),
                object_native_data_unsupported(source),
            )?;
        }
        if let Some(acceleration) = source.acceleration() {
            // Validate S3 Express One Zone configuration - only one method allowed
            let has_s3_zone_ids = acceleration.params.contains_key("cayenne_s3_zone_ids");
            let has_s3_express_file_path = acceleration
                .params
                .get("cayenne_file_path")
                .is_some_and(|path| s3::is_s3_express_path(path));

            if has_s3_zone_ids && has_s3_express_file_path {
                return Err(Box::new(Error::InvalidConfiguration {
                    detail: Arc::from(
                        "Cannot specify both 'cayenne_s3_zone_ids' and 'cayenne_file_path' with an S3 Express path. Use either 'cayenne_s3_zone_ids' for auto-generated bucket names, or 'cayenne_file_path' for explicit bucket paths.",
                    ),
                }));
            }
        }

        let dir_path = self.file_path(source)?;

        // Fail here rather than at teardown, when the operator is already committed and
        // the delete has nothing left to protect — and before the recreate drops this
        // dataset's catalog rows, so a refusal never leaves them gone with the files
        // still on disk. This one reasons about the configured paths, so it costs a
        // `canonicalize` and runs for every dataset.
        Self::ensure_metastore_outside_data_dir(source, &dir_path).await?;
        // The on-disk walk is the expensive half — linear in the entries under the data
        // directory — so it runs only where this call is about to delete that directory.
        // `mode: file_update` reaches its teardown through `drop_table`, which runs both
        // proofs unconditionally, so gating here costs it the *early* notice and none of
        // the protection; walking every file-backed dataset's tree at every startup to
        // deliver that notice is not a trade worth making. `Mode::FileCreate` is checked
        // here rather than deeper because the deletion below is under the same condition.
        if source
            .acceleration()
            .is_some_and(|acceleration| acceleration.mode == Mode::FileCreate)
        {
            Self::ensure_no_catalog_under_data_dir(source, &dir_path).await?;
        }
        Ok(())
    }

    async fn init(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<BootstrapStatus, Box<dyn std::error::Error + Send + Sync>> {
        // A recreate deferred by an earlier start of this dataset is owed only
        // while the configuration still asks for one. Decided from the
        // configuration alone, before anything here can fail, so a failed
        // start never forgets a recreate that is still owed.
        if !source
            .acceleration()
            .is_some_and(|acceleration| acceleration.mode == Mode::FileCreate)
        {
            self.deferred_recreates
                .lock()
                .remove(&source.name().to_string());
        }
        self.validate_init(source).await?;
        if !source.is_file_accelerated() {
            self.deferred_recreates
                .lock()
                .remove(&source.name().to_string());
            return Ok(BootstrapStatus::none());
        }
        let dir_path = self.file_path(source)?;
        let is_s3_express = s3::is_s3_express_data_path(source);

        // Handle S3 Express One Zone configuration
        if is_s3_express {
            if s3::is_multi_zone_s3_express(source) {
                let zone_ids = s3::get_s3_zone_ids(source).map_err(|source| {
                    Box::new(Error::S3Error { source }) as Box<dyn std::error::Error + Send + Sync>
                })?;
                let dataset_name = source.name().to_string().replace(['.', '/'], "_");
                let app_name = source.app().name.clone();

                let acceleration = source.acceleration().ok_or_else(|| {
                    Box::new(Error::InvalidConfiguration {
                        detail: Arc::from(
                            "Acceleration settings are required for multi-zone S3 Express initialization",
                        ),
                    }) as Box<dyn std::error::Error + Send + Sync>
                })?;

                let s3_auth = acceleration
                    .params
                    .get("cayenne_s3_auth")
                    .map_or("iam_role", String::as_str);
                let (access_key, secret_key, session_token) = if s3_auth == "key" {
                    (
                        acceleration.params.get("cayenne_s3_key").cloned(),
                        acceleration.params.get("cayenne_s3_secret").cloned(),
                        acceleration.params.get("cayenne_s3_session_token").cloned(),
                    )
                } else {
                    (None, None, None)
                };

                for zone_id in &zone_ids {
                    let bucket_name = s3::generate_bucket_name(&app_name, &dataset_name, zone_id)
                        .map_err(|source| {
                        Box::new(Error::S3Error { source })
                            as Box<dyn std::error::Error + Send + Sync>
                    })?;

                    let region = acceleration
                        .params
                        .get("cayenne_s3_region")
                        .cloned()
                        .or_else(|| s3::derive_region_from_zone(zone_id))
                        .ok_or_else(|| Error::InvalidConfiguration {
                            detail: Arc::from(format!(
                                "Could not determine region for S3 Express zone '{zone_id}'. Specify 'cayenne_s3_region' parameter"
                            )),
                        })?;

                    let created = s3::create_s3_express_bucket_if_needed(
                        &bucket_name,
                        zone_id,
                        &region,
                        access_key.clone(),
                        secret_key.clone(),
                        session_token.clone(),
                    )
                    .await
                    .map_err(|source| {
                        Box::new(Error::S3Error { source })
                            as Box<dyn std::error::Error + Send + Sync>
                    })?;

                    if created {
                        tracing::info!(
                            "Using S3 Express One Zone storage replica: s3://{bucket_name}/{dataset_name}/ (bucket created)"
                        );
                    } else {
                        tracing::info!(
                            "Using S3 Express One Zone storage replica: s3://{bucket_name}/{dataset_name}/ (bucket exists)"
                        );
                    }
                }

                tracing::info!(
                    "Using multi-zone S3 Express One Zone storage: {} zone(s), primary path {dir_path}",
                    zone_ids.len()
                );
            } else {
                // Automatically create the bucket if it doesn't exist and we have the required info
                let (bucket_name, zone_id, region, access_key, secret_key, session_token) =
                    s3::get_s3_bucket_info(source, &dir_path).boxed()?;
                if s3::create_s3_express_bucket_if_needed(
                    &bucket_name,
                    &zone_id,
                    &region,
                    access_key,
                    secret_key,
                    session_token,
                )
                .await
                .boxed()?
                {
                    tracing::info!(
                        "Using S3 Express One Zone storage: {dir_path} (bucket created)"
                    );
                } else {
                    tracing::info!("Using S3 Express One Zone storage: {dir_path} (bucket exists)");
                }
            }
            tracing::debug!(
                "S3 Express One Zone is optimized for low-latency access within the same AWS Availability Zone. Access from outside AWS may experience higher latency."
            );

            // An S3 Express data path is never shared through the state
            // location, so no drop waits for a writer.
            self.deferred_recreates
                .lock()
                .remove(&source.name().to_string());
            return Ok(BootstrapStatus::none());
        }

        // A dataset whose data files are in the state location has no local data
        // directory: nothing is created or deleted under `dir_path` for it.
        let placement = self.location_placement(source).await?;

        // `mode: file_create` drops the acceleration, a write. While this
        // instance waits to write the dataset under its own instance ID (a
        // writer lease a previous run left has not lapsed), it serves the
        // committed state as a replica and drops once it writes the dataset:
        // the change of writer reloads it, and that load starts here again.
        let recreate = source
            .acceleration()
            .is_some_and(|acceleration| acceleration.mode == Mode::FileCreate);
        let defer = recreate && self.waits_to_write(source);
        if defer {
            tracing::debug!(
                "Dataset '{}' (cayenne): `mode: file_create` waits until this instance writes the dataset",
                source.name()
            );
            self.deferred_recreates
                .lock()
                .insert(source.name().to_string());
        }

        // If mode is FileCreate, snapshot existing data (if enabled) then delete the directory and metadata to start fresh
        if let Some(acceleration) = source.acceleration()
            && acceleration.mode == Mode::FileCreate
            && !defer
        {
            let path_buf = PathBuf::from(&dir_path);
            // Only a dataset whose data is in `dir_path` snapshots it. Under
            // `runtime.params.cayenne_vnext` the dataset's data is in the state
            // location, and `dir_path` may hold an earlier release's copy, which
            // this start neither reads nor writes.
            if placement == LocationPlacement::Elsewhere && path_exists(&path_buf).await {
                let metadata_dir_for_snapshot =
                    PathBuf::from(self.metadata_dir_for(Some(acceleration)));
                let snapshot_layout = runtime_acceleration::snapshot::AccelerationLayout::cayenne(
                    metadata_dir_for_snapshot,
                    path_buf.clone(),
                );
                data_accelerator_api::snapshots::snapshot_before_recreate(
                    acceleration,
                    &source.name().to_string(),
                    snapshot_layout,
                    AccelerationEngine::Cayenne,
                    Arc::new(arrow_schema::Schema::empty()),
                    // The outgoing snapshot becomes the store's current snapshot, so
                    // it has to be one a Cayenne bootstrap can consume:
                    // `CayenneSnapshotEngine::finalize_directory_snapshot` requires the
                    // per-dataset metastore slice, and the default engine archives a
                    // raw `cayenne.db` without one. This exports the slice while the
                    // dataset's table metadata is still in the catalog — the drop below
                    // removes it. If the catalog is unavailable this resolves to `None`
                    // and `snapshot_before_recreate` skips the snapshot rather than
                    // publish an archive nothing can restore.
                    self.snapshot_engine_for_source(source).await,
                    resolved_refresh_mode(source, acceleration),
                )
                .await;
            }

            // Metadata before files, and its failures are fatal — the same
            // ordering `drop_table` uses, and for the same reason. Deleting the
            // directory first and then continuing past a failed catalog drop
            // leaves rows describing files that are gone, and for a partitioned
            // table leaves the per-partition children whose stale schemas this
            // rebuild exists to discard. Failing first leaves an acceleration
            // the operator can retry.
            let table_name = source.name().to_string();
            let catalog = self
                .catalog_for_source(source)
                .await
                .boxed()
                .context(AccelerationInitializationFailedSnafu)?;
            let (stored, unreadable) = match catalog.get_table(&table_name).await {
                Ok(stored) => (Some(stored), None),
                Err(cayenne::CatalogError::TableNotFound { .. }) => (None, None),
                Err(error) => (None, Some(error)),
            };
            let placed = stored
                .as_ref()
                .filter(|stored| data_in_state_location(catalog.as_ref(), &stored.path))
                .map(|stored| stored.path.clone());
            let mut teardown = if placed.is_none() && placement == LocationPlacement::Elsewhere {
                let stored_here = match &stored {
                    Some(stored) if lies_inside(&stored.path, &dir_path).await.boxed()? => {
                        Some(stored)
                    }
                    _ => None,
                };
                Self::teardown(
                    source,
                    catalog.as_ref(),
                    &table_name,
                    stored_here,
                    &dir_path,
                )
                .await?
            } else {
                Teardown::default()
            };
            if teardown.shared.is_some() {
                // Which files are its own is not known, and dropping its rows would
                // leave them for good.
                if let Some(error) = unreadable {
                    return Err(Box::new(error));
                }
                Self::remove_teardown(source, &table_name, &teardown)
                    .await
                    .map_err(previous_acceleration_still_recorded)?;
            }
            let dropped = match catalog.drop_table(&table_name).await {
                Err(cayenne::CatalogError::WrittenByAnotherInstance { .. }) => {
                    Err(data_accelerator_api::RecreateAwaitsWriter {
                        dataset: table_name.clone(),
                        engine: "cayenne",
                    })
                    .boxed()
                }
                dropped => dropped.boxed(),
            }
            .context(AccelerationInitializationFailedSnafu)?;
            if dropped {
                tracing::info!(
                    "Dropped existing Cayenne table metadata for '{table_name}' (file_create mode)"
                );
            }

            // Recreated on SQLite (the flag off, or a cluster): the object-native
            // metastore may hold a copy from a start with the flag on, which missed
            // every change since. It is dropped too, so the table this start creates
            // is new, and the next start finds the dataset only on SQLite.
            if catalog
                .as_any()
                .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
                .is_none()
            {
                self.drop_older_object_native_copy(source, &table_name)
                    .await?;
            }
            if let Some(data_path) = placed.as_deref() {
                // Its data is in the state location, not in the local directory,
                // which holds nothing of it; the catalog deletes its folder.
                let message = placed_acceleration_dropped_message(
                    &table_name,
                    placed_dataset_folder(data_path),
                    true,
                );
                // The accelerator crate's own target is below the default log
                // level; this line is for the operator.
                tracing::info!(target: "spiced::acceleration::cayenne", "{message}");
            } else if placement == LocationPlacement::New {
                // Nothing of it is stored, here or in the state location.
            } else if path_exists(&path_buf).await {
                // The proofs run here rather than earlier because
                // `snapshot_before_recreate` creates both directories, so an overlap
                // only a symlink reveals is resolvable now even though the open-time
                // check above had nothing to canonicalize.
                if teardown.shared.is_none() {
                    Self::remove_acceleration_data_dir(source, &dir_path).await?;
                    teardown.dirs = vec![dir_path.clone()];
                }
                if !teardown.dirs.is_empty() {
                    tracing::warn!(
                        "Deleted the acceleration data directory '{removed}' of dataset '{dataset}' (cayenne), so everything it had accelerated is gone and the dataset reloads empty. `mode: file_create` recreates the acceleration from the source on every load; set `mode: file_update` to keep the existing data across loads. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                        removed = teardown.dirs.join("', '"),
                        dataset = source.name(),
                    );
                }
            } else if cayenne::is_object_store_path(&dir_path) {
                let deleted = Self::remove_object_store_data(source, &dir_path).await?;
                if deleted > 0 {
                    tracing::warn!(
                        "Deleted the {deleted} acceleration data object(s) under '{dir_path}' of dataset '{dataset}' (cayenne), so everything it had accelerated is gone and the dataset reloads empty. `mode: file_create` recreates the acceleration from the source on every load; set `mode: file_update` to keep the existing data across loads. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                        dataset = source.name(),
                    );
                }
            }
        }

        // The recreate ran (every failure above returned first), so none is owed.
        if recreate && !defer {
            self.deferred_recreates
                .lock()
                .remove(&source.name().to_string());
        }

        // Create the vortex data directory if it doesn't exist. An object-store
        // location has no directories: nothing local is created for it, nor for a
        // dataset whose data files are in the state location.
        let path_buf = PathBuf::from(&dir_path);
        if placement == LocationPlacement::Elsewhere
            && !cayenne::is_object_store_path(&dir_path)
            && !path_exists(&path_buf).await
        {
            tokio::fs::create_dir_all(&path_buf)
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;
        }

        if let Some(acceleration) = source.acceleration() {
            let metadata_dir = PathBuf::from(self.metadata_dir_for(Some(acceleration)));
            let snapshot_adapter = runtime_acceleration::snapshot::AccelerationLayout::cayenne(
                metadata_dir.clone(),
                path_buf.clone(),
            );
            let refresh_mode = resolved_refresh_mode(source, acceleration);

            let catalog = self.catalog_for_source(source).await?;

            if !snapshot_bootstrap_enabled(acceleration, source, refresh_mode) {
                return Ok(BootstrapStatus::none());
            }

            // The metastore is shared across datasets. Its existence does not
            // establish that this dataset has a local acceleration to reopen.
            match catalog.get_table(&source.name().to_string()).await {
                Ok(_) => return Ok(BootstrapStatus::none()),
                Err(cayenne::CatalogError::TableNotFound { .. }) => {}
                Err(err) => return Err(Box::new(err)),
            }
            if refuses_datalake_bootstrap(acceleration, source) {
                return Ok(BootstrapStatus::none());
            }
            let snapshot_engine = Arc::new(
                self.with_position_sidecar(
                    crate::snapshot_engine::CayenneSnapshotEngine::new(
                        catalog,
                        source.name().to_string(),
                        path_buf.clone(),
                    ),
                    source,
                )
                .await,
            );

            Ok(download_snapshot(
                acceleration,
                source,
                snapshot_adapter,
                AccelerationEngine::Cayenne,
                Some(snapshot_engine),
            )
            .await?)
        } else {
            Ok(BootstrapStatus::none())
        }
    }

    /// Creates a new table in the accelerator engine, returning a `TableProvider` that supports reading and writing.
    /// Cayenne supports file mode and can optionally partition data.
    async fn create_external_table(
        &self,
        cmd: CreateExternalTable,
        source: Option<&dyn AccelerationSource>,
        partition_by: Vec<PartitionedBy>,
        runtime_env: Option<Arc<RuntimeEnv>>,
    ) -> Result<Arc<dyn TableProvider>, Box<dyn std::error::Error + Send + Sync>> {
        // Cayenne requires a RuntimeEnv to share caches (list_files_cache, object stores)
        // with the main query engine. This must always be provided by the runtime.
        let runtime_env = runtime_env.context(RuntimeEnvRequiredSnafu).boxed()?;

        // Cayenne requires a source for file mode with directory-based storage
        let source = source.ok_or_else(|| {
            Box::new(Error::InvalidConfiguration {
                detail: Arc::from("Source required for Cayenne accelerator"),
            }) as Box<dyn std::error::Error + Send + Sync>
        })?;

        // Memory mode (`mode: memory`) writes no data files, so it needs no storage
        // directory: derive a (never-written) base path and skip directory creation.
        // File mode resolves and creates the data dir as before.
        let memory_mode = !source.is_file_accelerated();
        // Memory mode is non-partitioned only: `is_memory_resident_mode()` (the
        // predicate the write/scan paths consult) requires no partition column, so a
        // partitioned memory table would fall through to the durable Vortex path and
        // silently write to disk. Reject it up front rather than half-configuring an
        // on-disk partitioned table.
        if memory_mode && !partition_by.is_empty() {
            return Err(Box::new(Error::InvalidConfiguration {
                detail: Arc::from(
                    "Cayenne mode: memory is not supported with partitioning. Remove partition_by, or use mode: file for a partitioned accelerator.",
                ),
            }));
        }
        let dir_path = if memory_mode {
            Self::resolve_default_data_path(&source.name().to_string().replace(['.', '/'], "_"))
        } else {
            let dir_path = self.resolve_storage_config(source).boxed()?;
            // A dataset whose data files are in the state location has no local data
            // directory, so none is created for it.
            if self.location_placement(source).await? == LocationPlacement::Elsewhere {
                Self::ensure_directory(&dir_path).await.boxed()?;
            }
            dir_path
        };
        let arrow_schema = Self::transformed_arrow_schema(&cmd, source).boxed()?;

        // Get the table name from the source
        let table_name = source.name().to_string();

        // Build the time-based retention filter builder (e.g., retention_period: 30d)
        let time_retention_filter_builder =
            Self::build_time_retention_filter_builder(source, &arrow_schema)?;

        // Parse retention SQL once so it can be reused for partitioned tables.
        let retention_filters = if let Some(acceleration) = source.acceleration() {
            acceleration
                .retention_sql
                .as_deref()
                .map(str::trim)
                .filter(|sql| !sql.is_empty())
                .map_or_default(|retention_sql| {
                    match runtime_datafusion::retention_sql::parse_retention_sql(
                        source.name(),
                        retention_sql,
                        Arc::clone(&arrow_schema),
                    ) {
                        Ok(parsed) => vec![parsed.delete_expr],
                        Err(err) => {
                            tracing::warn!(
                                dataset = %source.name(),
                                "Failed to parse retention_sql: {err}. Retention SQL will be skipped."
                            );
                            Vec::new()
                        }
                    }
                })
        } else {
            Vec::new()
        };

        if declares_unique_index(source) {
            tracing::warn!("{}", unique_index_warning(&table_name));
        }

        if source.acceleration().is_some_and(|acceleration| {
            retention_period_never_reclaimed_warning_applies(
                acceleration.retention_period.is_some(),
                acceleration.retention_check_enabled,
                acceleration.retention_check_interval.is_some(),
            )
        }) {
            tracing::warn!("{}", retention_period_never_reclaimed_warning(&table_name));
        }

        // Extract primary keys and on_conflict once, used by both partitioned and non-partitioned paths.
        // Uses explicit user config if provided, otherwise falls back to federated table constraints
        // (e.g. DynamoDB partition key) and on_conflict from options populated by create_accelerator_table.
        let primary_keys = source
            .acceleration()
            .and_then(|a| a.primary_key.as_ref())
            .map(|pk| {
                pk.iter()
                    .map(std::string::ToString::to_string)
                    .collect::<Vec<_>>()
            })
            .filter(|pk| !pk.is_empty())
            .unwrap_or_else(|| get_primary_keys_from_constraints(&cmd.constraints, &arrow_schema));

        let on_conflict = cmd
            .options
            .get("on_conflict")
            .map(|s| {
                datafusion_table_providers::util::on_conflict::OnConflict::try_from(s.as_str())
            })
            .transpose()
            .map_err(|e| Error::InvalidConfiguration {
                detail: Arc::from(format!("on_conflict invalid: {e}")),
            })?;

        // Always create the base Cayenne table provider
        let CreatedCayenneTable {
            provider: cayenne_table,
            layout,
        } = self
            .create_cayenne_table_provider(
                &table_name,
                &dir_path,
                Arc::clone(&arrow_schema),
                source,
                retention_filters.clone(),
                time_retention_filter_builder.clone(),
                primary_keys.clone(),
                on_conflict.clone(),
                &partition_by,
                Arc::clone(&runtime_env),
            )
            .await
            .boxed()?;

        // A table that tags its files checked its stored key against `partition_by`
        // when it opened.
        if layout != PartitionLayout::FileTags {
            ensure_stored_partitioning_matches(&cayenne_table, source, &partition_by, &dir_path)
                .await?;
        }
        // Safety net for the secondary index: files no loaded index run covers
        // (a snapshot taken behind its index, runs that could not be loaded, a
        // key encoding an upgrade changed) are indexed before the table is
        // served, so no lookup reads them in full. A no-op when the persisted
        // runs loaded and cover every file, which is the normal case: it lists
        // the files and starts no build.
        cayenne_table.catch_up_lookup_index().await;

        // The primary key the stored table has. It is the requested one unless the table
        // kept its settings through a change it cannot adopt in place, or holds them until
        // its source can be read. Whatever identifies the table's rows uses it: its writes,
        // its partitions and vector search all key rows the same way.
        let stored_primary_keys = cayenne_table.metadata().primary_key.clone();

        // A table in child tables is wrapped with PartitionTableProvider; one that holds
        // its rows itself, partitioned by file tags or not, is served directly.
        if layout == PartitionLayout::ChildTables {
            // Get metadata catalog for partition tracking
            let metadata_dir = self.metadata_dir_for(source.acceleration());

            // Refuse a Turso metastore before the directory is created, so a dataset
            // that fails here leaves nothing behind.
            self.ensure_supported_metastore(source).await?;
            tokio::fs::create_dir_all(&metadata_dir)
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;

            // Create a new catalog - it will use WAL mode and busy timeout internally.
            // We keep both a concrete and a trait-object handle: the trait
            // object goes to the per-partition CayenneTableProviders (which use
            // the MetadataCatalog API), while the concrete handle is needed by
            // `CayennePartitionedInsertStrategy` to open a shared
            // MetastoreTransaction across all partitions (issue #10125).
            let catalog_concrete = Self::open_partition_catalog(&metadata_dir).await?;
            let catalog: Arc<dyn cayenne::MetadataCatalog> =
                Arc::clone(&catalog_concrete) as Arc<dyn cayenne::MetadataCatalog>;

            // Get or create table_id from catalog
            let table_metadata = catalog
                .get_table(&table_name)
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;

            let records_partition_by = table_metadata.vortex_config.partition_by.is_none();

            // Partitions agree with the stored table. One created from here on takes the
            // stored table's primary key, conflict action and data location. Those are the
            // requested ones unless the table kept its settings through a change it cannot
            // adopt in place, or holds them until its source can be read; creating the
            // partition with the requested ones then would leave one table keyed and placed
            // two ways. The partitioned write-ahead log is kept under the same root.
            let table_root = PathBuf::from(&table_metadata.path);
            let partition_on_conflict = table_metadata.on_conflict.clone();

            // Build S3 object store if using S3 Express One Zone storage
            let object_store_config =
                s3::build_s3_object_store(source, self.cayenne_data_dir(source)?).await?;

            // Create partition creator
            let unsupported_type_action = Self::get_unsupported_type_action(source);
            let is_s3_express = s3::is_s3_express_data_path(source);
            let workload = build_workload_profile(
                source,
                source.acceleration(),
                arrow_schema.as_ref(),
                &stored_primary_keys,
                partition_on_conflict.as_ref(),
            );
            let mut vortex_config = self.table_config(&table_name, source, &workload).await?;
            // Partitioned tables are excluded from v1 schema evolution
            // (per-partition catalog tables would evolve lazily as each
            // partition opens, leaving mixed schemas across partitions); keep
            // the legacy pin-stored-schema behavior. The config already arrives
            // Disabled for a partitioned table — see where `schema_evolution` is
            // built, which has to exclude it there so the parent open cannot
            // widen either — so this only tells an operator whose
            // `on_schema_change` asked for evolution that it will not apply.
            debug_assert!(
                vortex_config.schema_evolution.is_disabled(),
                "a partitioned Cayenne table must never carry an evolution mode"
            );
            if requests_schema_evolution(source) {
                tracing::warn!(
                    dataset = %source.name(),
                    "on_schema_change schema evolution is not supported for partitioned Cayenne tables; schema changes will not be applied in place"
                );
            }

            serialize_partition_child_writes(&mut vortex_config, &table_name);
            // Partitions take the stored table's conflict detection, with its key: a new
            // one is created with it, and an existing one follows the table turning it
            // off in place, which updates only the table's metastore row.
            vortex_config.pk_conflict_detection =
                table_metadata.vortex_config.pk_conflict_detection;
            let freshness_goal_secs = tuner_freshness_goal_secs(&vortex_config);

            // Log S3 Express configuration for partitioned tables
            if is_s3_express {
                tracing::info!(
                    "Cayenne acceleration for {} configured with S3 Express One Zone storage (target file size: {} MB)",
                    table_name,
                    vortex_config.target_vortex_file_size_mb
                );
            }

            let creator = Arc::new(
                CayennePartitionCreator::new(
                    table_name.clone(),
                    table_root.clone(),
                    partition_by.clone(),
                    Arc::clone(&arrow_schema),
                    catalog,
                    table_metadata.table_id,
                    unsupported_type_action,
                    retention_filters,
                    time_retention_filter_builder,
                    vortex_config,
                    object_store_config,
                    stored_primary_keys.clone(),
                    partition_on_conflict,
                    runtime_env,
                )
                // Per-partition background compaction draws on the accelerator's
                // one budget, and an accelerated partitioned table is a target for
                // the dual-write path.
                .with_background_compaction(Arc::clone(&self.compaction_semaphore))
                .with_direct_partition_writes()
                .with_scan_view_reuse(scan_view_reuse_for(source, freshness_goal_secs))
                .with_replica_view_lag(changes_scan_view_lag(freshness_goal_secs))
                .with_secondary_indexes(secondary_index_columns(source)),
            );

            // Wrap the base table provider with partitioning logic, installing
            // the Cayenne-specific cross-partition insert strategy so that
            // overwrite-mode writes batch every partition's catalog mutation
            // into a single MetastoreTransaction (#10125).
            let partition_provider =
                PartitionTableProvider::new(creator, partition_by, Arc::clone(&arrow_schema))
                    .await
                    .boxed()
                    .context(AccelerationCreationFailedSnafu)?;
            let insert_strategy = Arc::new(
                partitioned_insert_strategy::CayennePartitionedInsertStrategy::new(
                    Arc::clone(&catalog_concrete),
                    table_root,
                    partition_provider.write_coordinator(),
                ),
            );
            let partition_table_providers = partition_provider.partition_table_providers().await;
            insert_strategy
                .recover_partitioned_wals(&partition_table_providers)
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?;
            // The same safety net per partition, a no-op for a partition whose
            // loaded runs cover its files. A snapshot archives no partition's
            // runs, so a restored partition is indexed here.
            for partition in &partition_table_providers {
                if let Some(partition) = partition.downcast_ref::<cayenne::CayenneTableProvider>() {
                    partition.catch_up_lookup_index().await;
                }
            }
            // A table written before its `partition_by` expressions were recorded, or
            // last opened without them, records them now, once its partitions have opened
            // under them and their write-ahead logs have been recovered: a later change to
            // an expression that keeps its label is then caught at open. Recording them before an open that
            // then fails would refuse the expressions the data was written with when
            // they are restored. A change made before this cannot be detected.
            if records_partition_by {
                catalog_concrete
                    .record_partition_expressions(
                        &table_name,
                        Some(&partition_expressions(source.acceleration())),
                    )
                    .await
                    .boxed()
                    .context(AccelerationCreationFailedSnafu)?;
            }
            let partition_provider =
                Arc::new(partition_provider.with_insert_strategy(insert_strategy));

            // Each partition resolves the keys its writes repeat per `on_conflict`.
            let write_provider: Arc<dyn TableProvider> = partition_provider;

            let mut schema_metadata = HashMap::new();
            schema_metadata.insert(
                SPICE_ACCELERATOR_METADATA_KEY.to_string(),
                "cayenne".to_string(),
            );

            let table_provider = Arc::new(PolyTableProvider::new_with_schema_metadata(
                Arc::clone(&write_provider),
                write_provider,
                schema_metadata,
            ))
            .into_table() as Arc<dyn TableProvider>;

            Ok(wrap_with_native_vector_indexes(
                table_provider,
                &arrow_schema,
                &table_name,
                &stored_primary_keys,
            ))
        } else {
            // A table that opened with no partitions (`ensure_stored_partitioning_matches`)
            // holds none of the rows the expressions it recorded describe: clear them.
            if layout == PartitionLayout::Unpartitioned
                && cayenne_table
                    .metadata()
                    .vortex_config
                    .partition_by
                    .is_some()
                && let Some(catalog) = cayenne_table
                    .catalog()
                    .as_any()
                    .downcast_ref::<cayenne::CayenneCatalog>()
            {
                catalog
                    .record_partition_expressions(&table_name, None)
                    .await
                    .boxed()
                    .context(AccelerationCreationFailedSnafu)?;
            }
            // Wrap in PolyTableProvider for proper deletion/retention support.
            // Cayenne resolves the keys every write repeats per `on_conflict` itself.
            let native_text = cayenne_table.local_text_search_column().map(|column| {
                let provider = Arc::clone(&cayenne_table);
                Arc::new(search::index::native_text::NativeTextIndex::new(
                    column.to_owned(),
                    move |query, request| match request {
                        search::index::native_text::NativeTextRequest::Search {
                            limit,
                            include_score,
                        } => provider.local_text_search(query, limit, include_score),
                        search::index::native_text::NativeTextRequest::Match => {
                            provider.local_text_match(query)
                        }
                    },
                )) as Arc<dyn Index + Send + Sync>
            });
            let write_provider: Arc<dyn TableProvider> = cayenne_table;

            let mut schema_metadata = HashMap::new();
            schema_metadata.insert(
                SPICE_ACCELERATOR_METADATA_KEY.to_string(),
                "cayenne".to_string(),
            );

            let table_provider = Arc::new(PolyTableProvider::new_with_schema_metadata(
                Arc::clone(&write_provider),
                write_provider,
                schema_metadata,
            ))
            .into_table() as Arc<dyn TableProvider>;

            let table_provider = wrap_with_native_vector_indexes(
                table_provider,
                &arrow_schema,
                &table_name,
                &stored_primary_keys,
            );
            Ok(if let Some(index) = native_text {
                spice_table::SpiceTable::over(
                    Arc::new(IndexLayer::with_indexes(vec![index])),
                    table_provider,
                ) as Arc<dyn TableProvider>
            } else {
                table_provider
            })
        }
    }

    fn rejects_configuration(
        &self,
        error: &(dyn std::error::Error + Send + Sync + 'static),
    ) -> bool {
        matches!(
            error.downcast_ref::<Error>(),
            Some(
                Error::InvalidConfiguration { .. }
                    | Error::InvalidScanConcurrency { .. }
                    | Error::UnsupportedDataTypes { .. }
                    | Error::PartitionByChanged { .. }
                    | Error::PartitionByChangedInStateLocation { .. }
                    | Error::PartitionByChangeHeld { .. }
                    | Error::TursoMetastoreOnDisk { .. }
            )
        ) || rejects_stored_table(error)
            || rejects_table_options(error)
    }

    fn requires_rebuild(&self, error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
        requires_rebuild(error)
    }

    fn prefix(&self) -> &'static str {
        "cayenne"
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        PARAMETERS
    }

    fn supports_snapshot_reload(&self) -> bool {
        true
    }

    /// Build a [`CayenneSnapshotEngine`] for this source so the on-disk
    /// archive uses the per-dataset metastore-slice format (and the writer
    /// skips `cayenne.db` / `-wal` / `-shm`). Returning `None` falls back to
    /// the default `SnapshotManager` engine, which will include the raw
    /// `cayenne.db` file (and its journal sidecar) — that legacy format
    /// breaks `refresh_mode: snapshot` because the reader's local metastore
    /// already exists at extract time.
    async fn snapshot_engine_for_source(
        &self,
        source: &dyn AccelerationSource,
    ) -> Option<Arc<dyn runtime_acceleration::snapshot::engine::SnapshotEngine>> {
        source.acceleration()?;
        let catalog = match self.catalog_for_source(source).await {
            Ok(catalog) => catalog,
            Err(err) => {
                tracing::warn!(
                    "Failed to build CayenneSnapshotEngine for snapshot create/extract; \
                     falling back to default engine: {err}"
                );
                return None;
            }
        };
        let dir_path = match self.cayenne_data_dir(source) {
            Ok(p) => p,
            Err(err) => {
                tracing::warn!(
                    "Failed to resolve cayenne data dir for snapshot engine; falling back to default engine: {err}"
                );
                return None;
            }
        };
        let engine = crate::snapshot_engine::CayenneSnapshotEngine::new(
            catalog,
            source.name().to_string(),
            PathBuf::from(dir_path),
        )
        .with_serving_providers(Arc::clone(&self.serving_snapshot_providers));
        Some(Arc::new(self.with_position_sidecar(engine, source).await))
    }

    /// Reloads the Cayenne-backed table provider from the snapshot directory
    /// that was just restored to the accelerator's primary location.
    ///
    /// Cayenne uses a per-dataset directory layout; dropping the previous
    /// provider releases the cached `Vortex` segment/footer caches, and the
    /// factory then reopens the directory tree from disk.
    async fn reload_from_snapshot(
        &self,
        source: &dyn AccelerationSource,
        previous_provider: Arc<dyn TableProvider>,
        provider_factory: data_accelerator_api::ReloadProviderFactory,
    ) -> Result<Arc<dyn TableProvider>, Box<dyn std::error::Error + Send + Sync>> {
        // The factory reopens the same table on the same catalog, so the
        // previous instance's maintenance must stop before the new one starts:
        // nothing in memory serializes two instances' compaction (#11581).
        change_sink::quiesce_table_maintenance(&previous_provider).await;
        // Queries planned on the previous instance may still read its snapshot
        // directories after the swap; they pin them in that instance's maps, so
        // the replacement is opened over the same maps (spiceai/spiceai#14981).
        // No single Cayenne instance to inherit from (partitioned): no pins,
        // and `maintain_after_snapshot_restore` reclaims nothing either.
        let _entry = self.inherit_pins_on_next_create(source, &previous_provider);
        drop(previous_provider);
        provider_factory().await
    }

    fn hand_over_to_next_table(
        &self,
        source: &dyn AccelerationSource,
        previous: &Arc<dyn TableProvider>,
    ) -> Box<dyn Any + Send + Sync> {
        match self.inherit_pins_on_next_create(source, previous) {
            Some(entry) => Box::new(entry),
            // A partitioned table hands nothing over: it has no single
            // instance to take over from.
            None => Box::new(()),
        }
    }

    /// Reclaim the snapshot directories the restored snapshot no longer
    /// references. The pins handed over in `reload_from_snapshot` keep the ones
    /// the replaced instance's queries still read.
    /// Also records `provider` for the snapshot engine to quiesce on the next restore.
    async fn maintain_after_snapshot_restore(
        &self,
        source: &dyn AccelerationSource,
        provider: &Arc<dyn TableProvider>,
    ) {
        self.serving_snapshot_providers
            .record(source.name().to_string(), provider);
        let Some(table) =
            find_concrete::<cayenne::CayenneTableProvider>(provider.as_ref(), LayerWalk::Write)
        else {
            return;
        };
        match table.retire_unreferenced_snapshot_dirs().await {
            Ok(_) => {}
            Err(error) => tracing::debug!(
                dataset = %source.name(),
                %error,
                "Failed to retire the superseded snapshot directories; the next snapshot reload retries"
            ),
        }
    }

    async fn drop_table(
        &self,
        table_name: &str,
        source: &dyn AccelerationSource,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let dir_path = self.cayenne_data_dir(source).boxed()?;

        // A schema rebuild reaches this without going through `init`, so the
        // open-time check is not on this path's stack. Refuse before touching
        // the catalog: an overlapping metastore is a configuration the whole
        // rebuild must reject, not just the delete below — opening the nested
        // path as a catalog would fail confusingly (or worse, mutate it) first.
        //
        // Not gated on the data directory existing, unlike the delete below.
        // With `cayenne_metadata_dir` nested under a data directory that is
        // absent right now, `get_or_create_catalog` is itself what creates both,
        // so gating here would skip the proof on exactly the run that goes on to
        // put a catalog inside the tree it then tries to delete — rows gone, and
        // the delete-time proof refusing. Both proofs answer for an absent
        // directory already: the configured-path one resolves lexically, and the
        // on-disk one reports no catalog.
        Self::ensure_metastore_outside_data_dir(source, &dir_path).await?;
        Self::ensure_no_catalog_under_data_dir(source, &dir_path).await?;

        // Metadata first, and its failures are fatal. The caller treats a
        // successful drop as licence to clear the dataset checkpoint and
        // recreate, so a drop that removed the files and then failed to remove
        // the catalog rows would hand the next create a manifest of files that
        // no longer exist and, for a partitioned table, children still pinning
        // the old schema. Failing before anything is deleted leaves a table the
        // operator can retry; the reverse order leaves one nothing can repair.
        // A table stored somewhere other than the configured location is the
        // exception, below: its rows are what tell a retry where it is stored.
        //
        // The files removed are the ones the stored table was written to. When
        // the dataset's settings now put its data elsewhere — a rebuild for a
        // changed data location — that is the stored location, never the
        // configured one: removing the configured directory would orphan the
        // table's files and delete whatever the new location already holds. A
        // table stored in an object store keeps its files, wherever the dataset
        // now puts its data, since this teardown deletes local directories only;
        // the log names the prefixes they are under. When the configured directory
        // lies inside the stored one, removing the stored directory would remove the
        // configured one with it, so only the stored table's own directories go.
        let mut teardown = Teardown {
            dirs: vec![dir_path.clone()],
            shared: None,
        };
        let mut left_in_place = None;
        let mut stored_elsewhere = false;
        let mut placed_folder = None;
        if source.acceleration().is_some() {
            let catalog = self.catalog_for_source(source).await?;
            // A failed lookup must not fall back to the configured directory: that is
            // where the dataset now puts its data, which may already hold files. Only a
            // table that is not there leaves the configured directory to clear.
            match catalog.get_table(table_name).await {
                // In the state location: the catalog deletes the dataset's folder
                // once no query reads it.
                Ok(stored) if data_in_state_location(catalog.as_ref(), &stored.path) => {
                    teardown = Teardown::default();
                    placed_folder = Some(placed_dataset_folder(&stored.path).to_string());
                }
                Ok(stored) if stored.path.starts_with("s3://") => {
                    teardown = Teardown::default();
                    left_in_place = Some(
                        object_store_table_prefixes(catalog.as_ref(), table_name, &stored)
                            .await
                            .boxed()?,
                    );
                }
                Ok(stored)
                    if stored.path.trim_end_matches('/') != dir_path.trim_end_matches('/') =>
                {
                    Self::ensure_metastore_outside_data_dir(source, &stored.path).await?;
                    Self::ensure_no_catalog_under_data_dir(source, &stored.path).await?;
                    teardown = if lies_inside(&dir_path, &stored.path).await.boxed()? {
                        Self::own_files(catalog.as_ref(), table_name, &stored).await?
                    } else {
                        Self::teardown(
                            source,
                            catalog.as_ref(),
                            table_name,
                            Some(&stored),
                            &stored.path,
                        )
                        .await?
                    };
                    stored_elsewhere = true;
                }
                Ok(stored) => {
                    teardown = Self::teardown(
                        source,
                        catalog.as_ref(),
                        table_name,
                        Some(&stored),
                        &dir_path,
                    )
                    .await?;
                }
                Err(cayenne::CatalogError::TableNotFound { .. }) => {
                    teardown =
                        Self::teardown(source, catalog.as_ref(), table_name, None, &dir_path)
                            .await?;
                }
                Err(error) => return Err(Box::new(error)),
            }
            // A table stored somewhere other than the configured location loses its files
            // before its rows. If removing them fails, a retry still reads where the table
            // is stored from its rows; with the rows already dropped, it would find no
            // stored table and clear the configured location instead, which may already
            // hold data. Rows a failed drop leaves behind are dropped by that retry, which
            // finds their files already gone. A table that shares its directory goes the same
            // way: with its rows gone, a retry could not tell its files from the others'.
            if stored_elsewhere || teardown.shared.is_some() {
                Self::remove_teardown(source, table_name, &teardown)
                    .await
                    .map_err(previous_acceleration_still_recorded)?;
                teardown = Teardown::default();
            }
            catalog.drop_table(table_name).await.boxed()?;
        }

        Self::remove_teardown(source, table_name, &teardown).await?;
        if let Some(prefixes) = left_in_place {
            tracing::warn!(
                "{}",
                previous_acceleration_left_in_place_warning(table_name, &prefixes)
            );
        }
        if let Some(folder) = &placed_folder {
            // The accelerator crate's own target is below the default log level; this
            // line is for the operator.
            tracing::info!(
                target: "spiced::acceleration::cayenne",
                "{}",
                placed_acceleration_dropped_message(table_name, folder, false)
            );
            // Its next table goes in the state location too, or creates its
            // local directory when it opens.
            return Ok(());
        }

        // Recreate the local data directory so the next create_external_table works.
        // An object-store location has no directory to create.
        if let Some(local_dir) = absolute_data_dir(&dir_path).boxed()? {
            tokio::fs::create_dir_all(&local_dir).await.boxed()?;
        }
        Ok(())
    }

    /// Widening schema evolution for an existing Cayenne table: persist the
    /// evolved schema to the metastore so the table provider (re)opens with
    /// it. Existing Vortex data files are NOT rewritten — they are
    /// self-describing and the scan adapts old files to the evolved schema at
    /// read time (missing-column null-fill + widened-type cast).
    ///
    /// Idempotent: re-applying a plan whose evolved schema is already stored
    /// is a no-op, so a crash between this engine update and the checkpoint
    /// update self-heals via restart re-classification.
    ///
    /// Refused for a partitioned table kept in a child table per key: see
    /// [`PartitionedEvolutionUnsupported`].
    ///
    /// [`PartitionedEvolutionUnsupported`]: Error::PartitionedEvolutionUnsupported
    async fn evolve_table_schema(
        &self,
        table_name: &str,
        source: &dyn AccelerationSource,
        plan: &arrow_tools::schema_evolution::WideningPlan,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};

        let acceleration = source.acceleration().ok_or_else(|| {
            Box::new(Error::AccelerationNotEnabled {
                dataset: Arc::from(source.name().to_string()),
            }) as Box<dyn std::error::Error + Send + Sync>
        })?;

        // A partitioned table keeps one Vortex table per partition, each with its
        // own stored schema, and this method can only reach the parent catalog
        // entry. Evolving the parent alone would report success while every
        // partition still holds the old schema — so writes narrow-cast into them
        // (silently losing precision) and the caller advances the dataset
        // checkpoint past a change that was never applied, which makes every
        // later restart classify source and checkpoint as identical and leaves
        // the dataset permanently stuck. Refusing hands the change to the
        // caller's fallback, which honors `mode: file_update` and
        // `on_schema_change: drop_and_recreate` by recreating the table with the
        // new schema.
        //
        // NOTE: this check belongs here and not in
        // `engine_supports_in_place_evolution`, which `engine_supports_recreate`
        // delegates to — excluding partitioned Cayenne there would also
        // disqualify it from the recreate that makes this path work.
        //
        // A table that keeps its partitions itself, tagging each data file with
        // its key, records its partition spec and has one schema: it evolves as an
        // unpartitioned table does, with the columns its key reads kept at their
        // type. Which layout a dataset has follows from its settings, so a dataset
        // in child tables is refused before its metastore is opened.
        self.ensure_supported_metastore(source).await?;
        let metadata_dir = self.metadata_dir_for(Some(acceleration));
        let metastore_type = self.metastore_type_for(source, &metadata_dir).await?;
        let layout = partition_layout(
            !acceleration.partition_by.is_empty(),
            source.is_file_accelerated().then_some(metastore_type),
        );
        let refusal = || {
            Box::new(Error::PartitionedEvolutionUnsupported {
                dataset: Arc::from(source.name().to_string()),
            })
        };
        if layout == PartitionLayout::ChildTables {
            return Err(refusal());
        }
        let catalog = self
            .get_or_create_catalog(&metadata_dir, metastore_type, source)
            .await?
            .catalog;
        let table = catalog.get_table(table_name).await.boxed()?;
        // A file-tag table records its key in the spec it was created with; without
        // one, its files were never split by key.
        if layout == PartitionLayout::FileTags && table.vortex_config.partition_spec.is_none() {
            return Err(refusal());
        }

        // The metastore stores the Vortex-transformed schema (unsupported
        // types may have been converted), so the evolved schema must go
        // through the same transform before comparison/persistence.
        let unsupported_type_action = Self::get_unsupported_type_action(source);
        let evolved: SchemaRef = Arc::new(transform_schema_for_vortex(
            plan.evolved_schema.as_ref(),
            unsupported_type_action,
        )?);

        if table.schema.as_ref() == evolved.as_ref() {
            return Ok(());
        }

        // Re-classify against the STORED schema: re-applies the constraint
        // guard (Cayenne persists typed PK row-encodings, and file tags computed
        // at the partition columns' types, that cannot be widened in place) and
        // rejects stale/foreign plans.
        let constraint_columns = cayenne::metadata::constraint_columns(
            &table.primary_key,
            table.vortex_config.partition_spec.as_deref(),
        );
        let ctx = EvolutionContext {
            constraint_columns: &constraint_columns,
        };
        match classify(&table.schema, &evolved, &ctx) {
            SchemaEvolution::Widening(_) => {}
            // Reorder/nullability-tighten-only: the stored schema stays canonical.
            SchemaEvolution::Identical => return Ok(()),
            SchemaEvolution::Incompatible { reason } => {
                return Err(Box::new(Error::InvalidConfiguration {
                    detail: Arc::from(format!(
                        "Cannot evolve Cayenne schema for '{table_name}' in place: {reason}"
                    )),
                }));
            }
        }
        // Only a table whose data is in the object-native location stores JSON
        // key columns in its files.
        if cayenne::metastore_layout::is_object_native_data_path(&table.path)
            && let Some(column) =
                cayenne::json_shred::added_stored_column_name(&table.schema, &evolved)
        {
            return Err(Box::new(Error::InvalidConfiguration {
                detail: Arc::from(format!(
                    "Cannot evolve Cayenne schema for '{table_name}' in place: {}",
                    cayenne::json_shred::stored_column_name_refusal(column)
                )),
            }));
        }

        if plan.reinterprets_stored_bounds() {
            catalog
                .update_table_schema_dropping_statistics(&table.table_id, &evolved)
                .await
                .boxed()?;
        } else {
            catalog
                .update_table_schema(&table.table_id, &evolved)
                .await
                .boxed()?;
        }
        tracing::info!(
            dataset = %source.name(),
            "Evolved Cayenne table schema: {}",
            plan.describe()
        );
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // The runtime has stopped the writes by now (a cancelled refresh drops
        // its uploads, which abort themselves), so the parts they sent are
        // released before the process exits rather than left for the orphan
        // sweep and its age floor. Bounded: an upload still open at the bound
        // is left to the sweep.
        let open = cayenne::dataset_storage::wait_for_open_uploads(
            cayenne::dataset_storage::OPEN_UPLOADS_AT_SHUTDOWN,
        )
        .await;
        if open > 0 {
            tracing::debug!(
                open,
                "Cayenne accelerator shutdown: multipart uploads still open after {:?}; the orphan sweep aborts them once they are older than its age floor",
                cayenne::dataset_storage::OPEN_UPLOADS_AT_SHUTDOWN
            );
        }
        tracing::debug!("Cayenne accelerator shutdown: starting catalog shutdown");
        let result = self.shutdown_catalogs().await;
        // After the catalogs close, so the next instance never opens a
        // `cayenne.db` this one is still closing; and whether or not they closed
        // cleanly, so a failed close does not leave the directories claimed by an
        // engine that is going away.
        self.release_local_dirs();
        // Closed after the compaction drain and the writer handover, which read
        // through the cache; a clean close seals the slab being written, so the
        // next start reads only indexes.
        cayenne::disk_cache::close_process_disk_cache(cayenne::disk_cache::CLOSE_AT_SHUTDOWN).await;
        if result.is_ok() {
            tracing::debug!("Cayenne accelerator shutdown: complete");
        }
        result
    }
}

/// The in-place schema evolution a table that holds the dataset's rows itself
/// applies at open.
///
/// Widening is gated on the source's `on_schema_change` policy. The policy is a
/// source-level fact rather than part of `Acceleration`, so it comes from the
/// accelerator contract (`AccelerationSource::on_schema_change`); a source that
/// states none (a view, DDL) and `block`/`fail` keep the default Disabled = pin the
/// stored schema. `refresh_mode: caching` is excluded from in-place evolution in
/// v1: its hidden `__spice_cache_namespace` column is appended LAST and evolution
/// also appends at the end — the positional disagreement is unfixable via column
/// adds.
fn schema_evolution_mode(
    source: &dyn AccelerationSource,
    acceleration: &Acceleration,
) -> cayenne::metadata::SchemaEvolutionMode {
    if acceleration.refresh_mode == Some(RefreshMode::Caching) {
        return cayenne::metadata::SchemaEvolutionMode::Disabled;
    }
    source.on_schema_change().map_or(
        cayenne::metadata::SchemaEvolutionMode::Disabled,
        |on_schema_change| match on_schema_change {
            OnSchemaChange::AppendNewColumns => {
                cayenne::metadata::SchemaEvolutionMode::AddColumnsOnly
            }
            OnSchemaChange::SyncAllColumns | OnSchemaChange::DropAndRecreate => {
                cayenne::metadata::SchemaEvolutionMode::Widen
            }
            OnSchemaChange::Block | OnSchemaChange::Fail => {
                cayenne::metadata::SchemaEvolutionMode::Disabled
            }
        },
    )
}

/// Whether the source's `on_schema_change` asks for in-place schema evolution.
///
/// A source that states no policy (a view, or DDL) never asks for it.
fn requests_schema_evolution(source: &dyn AccelerationSource) -> bool {
    source.on_schema_change().is_some_and(|on_schema_change| {
        matches!(
            on_schema_change,
            OnSchemaChange::AppendNewColumns
                | OnSchemaChange::SyncAllColumns
                | OnSchemaChange::DropAndRecreate
        )
    })
}

/// The partitioning a dataset's stored acceleration data was written with, as a
/// partitioning refusal names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredPartitioning {
    /// Written without `partition_by`.
    Unpartitioned,
    /// Written with these `partition_by` entries, as a dataset writes them.
    PartitionBy(Vec<String>),
    /// Written to partitions with these labels, under expressions the table did not
    /// record (it was written before they were, or last opened without them).
    Labels(Vec<String>),
}

fn stored_partitioning(stored: &StoredPartitioning) -> String {
    match stored {
        StoredPartitioning::Unpartitioned => "without 'partition_by'".to_string(),
        StoredPartitioning::PartitionBy(entries) => {
            format!("with 'partition_by: [{}]'", entries.join(", "))
        }
        StoredPartitioning::Labels(labels) => format!("partitioned by [{}]", labels.join(", ")),
    }
}

fn configured_partition_by(configured: &[String]) -> String {
    if configured.is_empty() {
        "no 'partition_by'".to_string()
    } else {
        format!("'partition_by: [{}]'", configured.join(", "))
    }
}

/// `partition_by` entries ([`cayenne::metadata::partition_by_entry`]) as a setting
/// value in a settings-change message: `none` when there are none.
fn partitioning_setting_value(entries: &[String]) -> String {
    if entries.is_empty() {
        "none".to_string()
    } else {
        format!("[{}]", entries.join(", "))
    }
}

/// [`partitioning_setting_value`] for the stored partitioning, naming its partitions'
/// labels when its `partition_by` entries are not known.
fn stored_partitioning_setting_value(stored: &StoredPartitioning) -> String {
    match stored {
        StoredPartitioning::Unpartitioned => partitioning_setting_value(&[]),
        StoredPartitioning::PartitionBy(entries) => partitioning_setting_value(entries),
        StoredPartitioning::Labels(labels) => partitioning_setting_value(
            &labels
                .iter()
                .map(|label| cayenne::metadata::yaml_string(label))
                .collect::<Vec<_>>(),
        ),
    }
}

/// The dataset's `partition_by` expressions, in order, as configured.
fn partition_expressions(acceleration: Option<&Acceleration>) -> Vec<String> {
    acceleration.map_or_default(|acceleration| {
        acceleration
            .partition_by
            .iter()
            .map(|partition| partition.expression.clone())
            .collect()
    })
}

fn restore_partition_by(stored: &StoredPartitioning) -> String {
    match stored {
        StoredPartitioning::Unpartitioned => "remove 'partition_by'".to_string(),
        StoredPartitioning::PartitionBy(entries) => {
            format!("set 'partition_by: [{}]'", entries.join(", "))
        }
        StoredPartitioning::Labels(_) => {
            "restore the 'partition_by' it was written with".to_string()
        }
    }
}

/// How a dataset's `partition_by` keeps its rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PartitionLayout {
    /// No `partition_by`: the table holds every row.
    Unpartitioned,
    /// The SQLite metastore: a child table per key, behind the dataset's table.
    ChildTables,
    /// The object-native metastore: the dataset's one table holds every row, and
    /// each of its data files holds the rows of one key and records that key.
    FileTags,
}

/// How a dataset keeps its rows, from whether it sets `partition_by` and the
/// metastore holding its file-mode acceleration (`None` for `mode: memory`, which
/// keeps child tables).
fn partition_layout(
    partitioned: bool,
    metastore: Option<crate::metastore::Metastore>,
) -> PartitionLayout {
    if !partitioned {
        PartitionLayout::Unpartitioned
    } else if metastore == Some(crate::metastore::Metastore::ObjectNative) {
        PartitionLayout::FileTags
    } else {
        PartitionLayout::ChildTables
    }
}

/// The dataset's Cayenne table, and how it keeps the partitions of a partitioned
/// dataset.
struct CreatedCayenneTable {
    provider: Arc<cayenne::CayenneTableProvider>,
    layout: PartitionLayout,
}

/// The partition key of a dataset whose table tags its files with it: each parsed
/// `partition_by` entry with the expression text the Spicepod gives it, which the
/// table records as its key.
fn partition_key_fields(
    source: &dyn AccelerationSource,
    partition_by: &[PartitionedBy],
) -> Result<Vec<cayenne::provider::partition_key::PartitionKeyField>> {
    let written = source
        .acceleration()
        .map_or_default(|acceleration| acceleration.partition_by.as_slice());
    ensure!(
        written.len() == partition_by.len(),
        InvalidConfigurationSnafu {
            detail: Arc::from(format!(
                "Dataset '{}' is partitioned by {} expressions, but its acceleration's `partition_by` lists {}. Set `partition_by` in the dataset's acceleration.",
                source.name(),
                partition_by.len(),
                written.len()
            )),
        }
    );
    Ok(partition_by
        .iter()
        .zip(written)
        .map(|(parsed, written)| {
            cayenne::provider::partition_key::PartitionKeyField::new(
                parsed.clone(),
                written.expression.clone(),
            )
        })
        .collect())
}

/// The stored and requested keys, as `partition_by` entries, when `error` is a
/// table's refusal to open with a partition key other than the one its files are
/// tagged with.
fn partition_key_change(error: &cayenne::CatalogError) -> Option<(Vec<String>, Vec<String>)> {
    std::iter::successors(Some(error as &(dyn std::error::Error + 'static)), |error| {
        error.source()
    })
    .find_map(
        |error| match error.downcast_ref::<cayenne::provider::Error>() {
            Some(cayenne::provider::Error::PartitionKeyChanged {
                stored, configured, ..
            }) => Some((stored.clone(), configured.clone())),
            _ => None,
        },
    )
}

/// The error for a dataset in the state location whose `partition_by` changed from
/// the key its files are tagged with: rebuilt when its settings rebuild it, held when
/// the runtime holds its rebuild until its source can be read, and refused otherwise.
///
/// `stored` and `configured` are the table's key and the dataset's, as `partition_by`
/// entries ([`cayenne::metadata::partition_by_entry`]); `stored` is empty when the
/// files carry no key.
fn partition_by_change_in_state_location(
    source: &dyn AccelerationSource,
    stored: Vec<String>,
    configured: Vec<String>,
) -> Error {
    let dataset = Arc::from(source.name().to_string());
    let stored = if stored.is_empty() {
        StoredPartitioning::Unpartitioned
    } else {
        StoredPartitioning::PartitionBy(stored)
    };
    if rebuilds_on_settings_change(source) {
        return Error::PartitionByChangeRequiresRebuild {
            dataset,
            stored,
            configured,
        };
    }
    if rebuild_held(source.acceleration()) {
        return Error::PartitionByChangeHeld {
            dataset,
            stored,
            configured,
        };
    }
    Error::PartitionByChangedInStateLocation {
        dataset,
        stored,
        configured,
    }
}

/// The dataset's `partition_by` entries, in order, as it writes them
/// ([`cayenne::metadata::partition_by_entry`]).
fn configured_partition_by_entries(acceleration: Option<&Acceleration>) -> Vec<String> {
    acceleration.map_or_default(|acceleration| {
        acceleration
            .partition_by
            .iter()
            .enumerate()
            .map(|(index, partition)| {
                cayenne::metadata::partition_by_entry(index, &partition.name, &partition.expression)
            })
            .collect()
    })
}

/// Refuses acceleration data stored under a different partitioning than the
/// dataset's `partition_by`. An unpartitioned table keeps its rows in the table
/// itself and a partitioned one in per-partition tables, and each reads only its
/// own, so opening data stored the other way would serve none of its rows.
///
/// A dataset that is [rebuilt](rebuilds_on_settings_change) on such a change gets
/// [`Error::PartitionByChangeRequiresRebuild`], after `table`'s maintenance is
/// quiesced: the rebuild deletes the files that maintenance would otherwise still be
/// working on. One whose rebuild the runtime holds until its source can be read
/// ([`rebuild_held`]) gets [`Error::PartitionByChangeHeld`].
async fn ensure_stored_partitioning_matches(
    table: &cayenne::CayenneTableProvider,
    source: &dyn AccelerationSource,
    partition_by: &[PartitionedBy],
    data_dir: &str,
) -> Result<()> {
    let configured = cayenne::partition_column_labels(partition_by);
    let partitions = table
        .catalog()
        .get_partitions(&table.metadata().table_id)
        .await
        .boxed()
        .context(AccelerationCreationFailedSnafu)?;
    let stored = if partitions.is_empty() {
        if configured.is_empty()
            || !table
                .holds_rows()
                .await
                .boxed()
                .context(AccelerationCreationFailedSnafu)?
        {
            return Ok(());
        }
        StoredPartitioning::Unpartitioned
    } else {
        match partitions
            .into_iter()
            .find(|partition| partition.partition_columns != configured)
        {
            // The recorded expressions are the stored table's, in the order of its
            // partitions' labels.
            Some(partition) => match table.metadata().vortex_config.partition_by.as_deref() {
                Some(expressions) if expressions.len() == partition.partition_columns.len() => {
                    StoredPartitioning::PartitionBy(cayenne::metadata::stored_partition_by_entries(
                        expressions,
                        &partition.partition_columns,
                    ))
                }
                _ => StoredPartitioning::Labels(partition.partition_columns),
            },
            None => return Ok(()),
        }
    };
    let configured = configured_partition_by_entries(source.acceleration());
    if rebuilds_on_settings_change(source) {
        table.quiesce().await;
        return Err(Error::PartitionByChangeRequiresRebuild {
            dataset: Arc::from(source.name().to_string()),
            stored,
            configured,
        });
    }
    if rebuild_held(source.acceleration()) {
        return Err(Error::PartitionByChangeHeld {
            dataset: Arc::from(source.name().to_string()),
            stored,
            configured,
        });
    }
    Err(Error::PartitionByChanged {
        dataset: Arc::from(source.name().to_string()),
        stored,
        configured,
        data_dir: data_dir.to_string(),
        metadata_dir: CayenneAccelerator::resolve_metadata_dir(source.acceleration()),
    })
}

/// Force partition child tables to encode serially (one write shard).
///
/// Two reasons, both specific to partitioned datasets:
///
/// 1. **Parallelism already comes from the partition fan-out.** The insert
///    path runs one concurrent insert task per partition
///    (`runtime_table_partition::insert`), so intra-write encode sharding
///    would multiply the aggregate encode-shard count by the partition count.
/// 2. **Child writes bypass the global encode budget, so they must stay
///    serial.** The per-partition insert tasks are coupled through one
///    routing demux over bounded channels; a child write parked on the encode
///    budget stalls the demux, starving the permit-holding sibling writes of
///    input — a hold-and-wait cycle that left partitioned tables permanently
///    unready (spiceai/spiceai#11818). Child tables are therefore created as
///    coupled writers (`CayenneContext::new_for_partition_child`), exempt
///    from the budget (see `cayenne::provider::write_budget`) — and an
///    unmetered writer must contribute the minimum encode footprint, one
///    shard, which this clamp guarantees.
///
/// An operator-pinned `cayenne_write_concurrency > 1` is IGNORED (clamped to
/// 1, with a warning), like schema evolution above: there is no safe way to
/// honor it — child writes are budget-exempt, so a multi-shard child would
/// fan out unmetered, multiplied by a partition count that isn't statically
/// bounded (time-based partitions grow indefinitely).
fn serialize_partition_child_writes(
    config: &mut cayenne::metadata::VortexConfig,
    table_name: &str,
) {
    if config.pinned_tuning_actuators.write_concurrency && config.write_concurrency.unwrap_or(1) > 1
    {
        tracing::warn!(
            dataset = table_name,
            write_concurrency = ?config.write_concurrency,
            "cayenne_write_concurrency is not supported for partitioned Cayenne tables (partition writes bypass the global encode budget, so intra-partition sharding would fan out unmetered); writing each partition serially instead"
        );
    }
    config.write_concurrency = Some(1);
}

data_accelerator_api::register_data_accelerator!(configured: Engine::Cayenne, Cayenne, CayenneAccelerator);

/// What an operator reads when a dataset whose data is in the state location
/// drops its acceleration: for `mode: file_create` (`recreate`), or when the
/// acceleration is rebuilt or removed. The object-native catalog deletes the
/// dataset's previous folder once the data-file retention has passed and no
/// query reads it. If Spice stops first, it is deleted at a later start, so
/// nothing is left for the operator to do.
fn placed_acceleration_dropped_message(dataset: &str, folder: &str, recreate: bool) -> String {
    let what = if recreate {
        "dropped its acceleration for `mode: file_create` and reloads from its source into a new folder in the state location"
    } else {
        "dropped its acceleration"
    };
    format!(
        "Dataset '{dataset}' (cayenne) {what}. Its previous folder '{folder}' is deleted once the data-file retention has passed and no query reads it; if Spice stops first, it is deleted at a later start. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// The dataset folder of a data path in the state location
/// (`…/datasets/<folder>/data` → `…/datasets/<folder>`).
fn placed_dataset_folder(data_path: &str) -> &str {
    data_path
        .trim_end_matches('/')
        .strip_suffix("/data")
        .unwrap_or(data_path)
}

/// Whether the stored table `stored_path` keeps its data in a dataset folder of the
/// object-native catalog's location, which deletes the folder when the dataset drops.
fn data_in_state_location(catalog: &dyn cayenne::MetadataCatalog, stored_path: &str) -> bool {
    catalog
        .as_any()
        .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
        .is_some_and(|native| native.holds_data_at(stored_path))
}

/// Whether a dataset's data files are in the state location.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LocationPlacement {
    /// Its stored table is there, at this data path.
    Stored(String),
    /// It has no stored table, and a new one goes there.
    New,
    /// Its data is at its data path.
    Elsewhere,
}

/// The text of [`Error::ObjectStoreDataPathRefused`]: with `runtime.params.cayenne_vnext`
/// off, a dataset's own data cannot be in an object store. `path` is the
/// `cayenne_file_path` value, or `None` when only `cayenne_s3_zone_ids` places it there.
fn object_store_data_path_refusal(dataset: &str, path: Option<&str>) -> String {
    let what = match path {
        Some(path) => format!("`cayenne_file_path` '{path}' is an object-store path"),
        None => "`cayenne_s3_zone_ids` puts its data in an object store".to_string(),
    };
    format!(
        "Failed to load dataset '{dataset}' (cayenne): {what}, which Cayenne does not support for a dataset's own data. \
        Remove `cayenne_file_path` (and `cayenne_s3_zone_ids`) to keep the data on local disk; Cayenne data in a bucket comes with `runtime.state.location`. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// A dataset setting that data in the object-native location does not support yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnsupportedSetting {
    /// `acceleration.refresh_mode`, with the mode the dataset sets.
    RefreshMode(&'static str),
    /// An `acceleration.params` key the dataset sets.
    Param(&'static str),
}

/// Fails with [`Error::SettingUnderVnextRefused`] for `dataset` when `unsupported`
/// names a setting.
fn ensure_setting_supported(dataset: &str, unsupported: Option<UnsupportedSetting>) -> Result<()> {
    match unsupported {
        Some(setting) => SettingUnderVnextRefusedSnafu {
            dataset: Arc::from(dataset),
            setting,
        }
        .fail(),
        None => Ok(()),
    }
}

/// The keys `cayenne_cdc_durability` is accepted under, in the order they are read.
pub(crate) const CDC_DURABILITY_PARAMS: [&str; 2] = ["cayenne_cdc_durability", "cdc_durability"];

/// The text of [`Error::SettingUnderVnextRefused`]: with `runtime.params.cayenne_vnext`
/// enabled, a file-mode dataset sets `setting`, which its data in the state location
/// does not support yet.
fn setting_under_vnext_refusal(dataset: &str, setting: UnsupportedSetting) -> String {
    let (what, fix) = match setting {
        UnsupportedSetting::RefreshMode(mode) => (
            format!("`acceleration.refresh_mode: {mode}`"),
            "Set `refresh_mode` to `full`, `append`, `changes`, or `caching`".to_string(),
        ),
        UnsupportedSetting::Param(param) => (
            format!("`acceleration.params.{param}`"),
            format!("Remove `{param}` from the dataset"),
        ),
    };
    format!(
        "Failed to load dataset '{dataset}' (cayenne): {what} is not supported yet with `runtime.params.cayenne_vnext` enabled. \
        {fix}, or set `runtime.params.cayenne_vnext: disabled`. \
        See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

impl CayenneAccelerator {
    /// `engine`, carrying the dataset's source positions with its snapshots. When its
    /// sidecar does not open, the engine neither creates nor restores a snapshot.
    async fn with_position_sidecar(
        &self,
        engine: crate::snapshot_engine::CayenneSnapshotEngine,
        source: &dyn AccelerationSource,
    ) -> crate::snapshot_engine::CayenneSnapshotEngine {
        match self
            .open_checkpoint_sidecar(source, OpenOption::CreateIfNotExists)
            .await
        {
            Ok(sidecar) => engine.with_sidecar(sidecar),
            Err(err) => {
                let message = format!(
                    "Snapshots of dataset '{}' are not created or restored: Spice cannot open the dataset's source positions in '{}/{METASTORE_DB_FILE}' ({err}). Check that this file is readable and writable. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                    source.name(),
                    self.metadata_dir_for(source.acceleration()),
                );
                tracing::warn!("{message}");
                engine.with_sidecar_error(message)
            }
        }
    }

    /// Refuses a file-mode dataset whose own data would be in an object store (an
    /// `s3://` `cayenne_file_path`, S3 Express included, or `cayenne_s3_zone_ids`)
    /// unless `runtime.params.cayenne_vnext` is enabled, where that path stays
    /// available for testing. Local data paths are unaffected.
    fn ensure_data_path_supported(source: &dyn AccelerationSource) -> Result<()> {
        let Some(acceleration) = source.acceleration() else {
            return Ok(());
        };
        if !source.is_file_accelerated() || Self::vnext_enabled(source)? {
            return Ok(());
        }
        let refused = match acceleration.params.get("cayenne_file_path") {
            Some(path) if path.starts_with("s3://") => Some(Some(path.clone())),
            _ if acceleration.params.contains_key("cayenne_s3_zone_ids") => Some(None),
            _ => None,
        };
        match refused {
            Some(path) => ObjectStoreDataPathRefusedSnafu {
                dataset: Arc::from(source.name().to_string()),
                path,
            }
            .fail(),
            None => Ok(()),
        }
    }

    /// Deletes every object under the object-store data path `data_dir` through
    /// the dataset's store, for `mode: file_create`, and returns how many it deleted.
    async fn remove_object_store_data(
        source: &dyn AccelerationSource,
        data_dir: &str,
    ) -> Result<usize> {
        use futures::{StreamExt, TryStreamExt};
        let Some(config) = s3::build_s3_object_store(source, data_dir.to_string())
            .await
            .context(S3Snafu)?
        else {
            return Ok(0);
        };
        let table_name = source.name().to_string();
        let removal_failed = |error: object_store::Error| Error::AccelerationDataDirRemovalFailed {
            table_name: table_name.clone(),
            data_dir: data_dir.to_string(),
            source: std::io::Error::other(error),
        };
        let prefix = cayenne::dataset_storage::object_key_of_url(&config.url)
            .map_err(|error| removal_failed(error.into()))?;
        let locations = config
            .store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .boxed();
        let deleted: Vec<object_store::path::Path> = config
            .store
            .delete_stream(locations)
            .try_collect()
            .await
            .map_err(removal_failed)?;
        Ok(deleted.len())
    }
    /// Where `table_name`'s data files live when its metastore is the object-native
    /// one in `runtime.state.location` (an `s3://` bucket or a local directory): in
    /// its dataset folder there,
    /// `…/cayenne/v1/datasets/<name>-<id>/data`, the table path the metastore records.
    ///
    /// The recorded table path keeps its placement when the dataset reopens.
    async fn object_native_data_placement(
        source: &dyn AccelerationSource,
        catalog: &Arc<dyn cayenne::MetadataCatalog>,
        table_name: &str,
    ) -> Result<Option<ObjectNativeDataPlacement>> {
        let Some(native) = catalog
            .as_any()
            .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
        else {
            return Ok(None);
        };
        let refusal = || Error::InvalidConfiguration {
            detail: Arc::from(cayenne::metastore_layout::object_native_data_path_refusal(
                table_name,
            )),
        };
        ensure_setting_supported(table_name, object_native_data_unsupported(source))?;
        let datasets_url = url::Url::parse(&object_native_location(source)?.location)
            .ok()
            .and_then(|location| location_datasets_url(&location, native.datasets_prefix()))
            .ok_or_else(refusal)?;
        let store = cayenne::metadata::ObjectStoreConfig {
            url: url::Url::parse(&datasets_url)
                .boxed()
                .context(AccelerationCreationFailedSnafu)?,
            store: native.data_store(),
        };
        match catalog.get_table(table_name).await {
            Ok(stored) => {
                if !cayenne::metastore_layout::is_object_native_data_path(&stored.path)
                    || (native.copy_of().is_some() && !native.holds_data_at(&stored.path))
                {
                    return Err(refusal());
                }
                return Ok(Some(ObjectNativeDataPlacement {
                    base_path: stored.path,
                    store,
                    new: false,
                    disk_cache: native.disk_cache().cloned(),
                }));
            }
            Err(cayenne::CatalogError::TableNotFound { .. }) => {}
            Err(error) => return Err(error).boxed().context(AccelerationCreationFailedSnafu),
        }
        let folder = cayenne::metastore::object_native::new_dataset_folder(table_name);
        let base_path = format!("{datasets_url}/{folder}/data");
        Ok(Some(ObjectNativeDataPlacement {
            base_path,
            store,
            new: true,
            disk_cache: native.disk_cache().cloned(),
        }))
    }
    /// Where `source`'s data files are: in the state location (stored there, or a
    /// new dataset that goes there) or at its data path. Decided as
    /// [`Self::object_native_data_placement`] decides it, validating placement
    /// before the table opens.
    async fn location_placement(
        &self,
        source: &dyn AccelerationSource,
    ) -> Result<LocationPlacement> {
        if !source.is_file_accelerated() || !Self::vnext_enabled(source)? {
            return Ok(LocationPlacement::Elsewhere);
        }
        let catalog = self.catalog_for_source(source).await?;
        if catalog
            .as_any()
            .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
            .is_none()
        {
            return Ok(LocationPlacement::Elsewhere);
        }
        ensure_setting_supported(
            &source.name().to_string(),
            object_native_data_unsupported(source),
        )?;
        let in_object_store =
            url::Url::parse(&object_native_location(source)?.location).is_ok_and(|location| {
                location_datasets_url(&location, &object_store::path::Path::default()).is_some()
            });
        ensure!(
            in_object_store,
            InvalidConfigurationSnafu {
                detail: Arc::from(cayenne::metastore_layout::object_native_data_path_refusal(
                    &source.name().to_string()
                )),
            }
        );
        match catalog.get_table(&source.name().to_string()).await {
            Ok(stored) if cayenne::metastore_layout::is_object_native_data_path(&stored.path) => {
                Ok(LocationPlacement::Stored(stored.path))
            }
            Ok(_) => InvalidConfigurationSnafu {
                detail: Arc::from(cayenne::metastore_layout::object_native_data_path_refusal(
                    &source.name().to_string(),
                )),
            }
            .fail(),
            Err(cayenne::CatalogError::TableNotFound { .. }) => Ok(LocationPlacement::New),
            Err(error) => Err(error).boxed().context(AccelerationCreationFailedSnafu),
        }
    }
}

struct ObjectNativeDataPlacement {
    /// The table path: `…/cayenne/v1/datasets/<name>-<id>/data`.
    base_path: String,
    /// The location's store, routed for every dataset folder.
    store: cayenne::metadata::ObjectStoreConfig,
    /// The dataset was not stored, and `base_path` names a folder minted for it:
    /// a proposal, since the create puts the dataset in a folder of its own, or
    /// opens it in the folder of the instance that registered it first.
    new: bool,
    /// The node disk cache `store` reads through, if any.
    disk_cache: Option<cayenne::disk_cache::DiskCacheBinding>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metastore::{CAYENNE_VNEXT_PARAM, Metastore};
    use runtime_acceleration::OnSchemaChange;
    use runtime_acceleration::testing::TestAccelerationSource;
    use spicepod::component::runtime::AdaptiveTuning;

    /// A timestamp column compared against a string literal is how such a filter
    /// is normally written, and it must survive all the way to *evaluation*.
    /// Planning it is not enough: without coercion the physical expression builds
    /// fine and then fails on the first batch with "Invalid comparison operation:
    /// Timestamp(µs) > Utf8", which takes the maintained aggregate stale on its
    /// first delta and silently drops every query back to a base-table scan.
    /// The refusal to reopen a `none` table under `auto` reaches the runtime
    /// wrapped by the table-provider build, and must still classify as a
    /// configuration rejection so the dataset is not retried.
    #[test]
    fn a_wrapped_stored_table_refusal_is_a_configuration_rejection() {
        let wrapped = |catalog_error: cayenne::CatalogError| Error::AccelerationCreationFailed {
            source: Box::new(Error::AccelerationCreationFailed {
                source: Box::new(catalog_error),
            }),
        };
        assert!(rejects_stored_table(&wrapped(
            cayenne::CatalogError::PkConflictDetectionEnabledOnExistingTable {
                table_name: "checking".to_string(),
            }
        )));
        assert!(rejects_stored_table(&wrapped(
            cayenne::CatalogError::PkConflictDetectionChangeHeld {
                table_name: "checking".to_string(),
            }
        )));
        assert!(rejects_stored_table(&wrapped(
            cayenne::CatalogError::DefinitionChanged {
                table_name: "checking".to_string(),
                location: "s3://bucket/state".to_string(),
                changes: "`pg_host` changed".to_string(),
            }
        )));
        assert!(!rejects_stored_table(&wrapped(
            cayenne::CatalogError::TableNotFound {
                table_name: "checking".to_string(),
            }
        )));
    }

    /// A settings change the stored table cannot adopt reaches the runtime as a rebuild,
    /// however it is wrapped, and reads as the cause clause the runtime's rebuild message
    /// embeds — not as a failed table creation.
    /// A partitioning refusal names the stored partitioning so that setting it reopens
    /// the stored data: its `partition_by` entries where their expressions are recorded,
    /// otherwise its partitions' labels with no `partition_by` to set.
    #[test]
    fn a_partitioning_refusal_names_how_to_keep_the_stored_data() {
        let held = |stored| {
            Error::PartitionByChangeHeld {
                dataset: Arc::from("t"),
                stored,
                configured: vec![r#"{"new_key": "id % 3"}"#.to_string()],
            }
            .to_string()
        };
        let tail = "Applying it rebuilds the acceleration from the source, which cannot be read on the acceleration's schema yet.";
        assert_eq!(
            held(StoredPartitioning::PartitionBy(vec![
                r#"{"old_key": "id % 2"}"#.to_string(),
                r#""w""#.to_string()
            ])),
            format!(
                "Failed to load dataset t (cayenne): its acceleration data was written with 'partition_by: [{{\"old_key\": \"id % 2\"}}, \"w\"]', but the dataset now sets 'partition_by: [{{\"new_key\": \"id % 3\"}}]'. {tail} To keep using the existing data, set 'partition_by: [{{\"old_key\": \"id % 2\"}}, \"w\"]'. To apply the new 'partition_by', restart once the source is reachable and any change to its schema is resolved (revert it, or set 'on_schema_change' to adopt it). See: https://spiceai.org/docs/features/data-acceleration/partitioning"
            )
        );
        assert_eq!(
            held(StoredPartitioning::Labels(vec!["old_key".to_string()])),
            format!(
                "Failed to load dataset t (cayenne): its acceleration data was written partitioned by [old_key], but the dataset now sets 'partition_by: [{{\"new_key\": \"id % 3\"}}]'. {tail} To keep using the existing data, restore the 'partition_by' it was written with. To apply the new 'partition_by', restart once the source is reachable and any change to its schema is resolved (revert it, or set 'on_schema_change' to adopt it). See: https://spiceai.org/docs/features/data-acceleration/partitioning"
            )
        );
        assert_eq!(
            Error::PartitionByChangeRequiresRebuild {
                dataset: Arc::from("t"),
                stored: StoredPartitioning::PartitionBy(vec![
                    r#"{"old_key": "id % 2"}"#.to_string()
                ]),
                configured: Vec::new(),
            }
            .to_string(),
            r#"the existing acceleration of dataset 't' was built with settings it cannot adopt in place (`partition_by`: [{"old_key": "id % 2"}] -> none)"#
        );
    }

    /// The `partition_by` a refusal tells the user to set is valid Spicepod YAML that
    /// reopens the data it names: read back as a Spicepod reads it, each entry has the
    /// same expression, byte for byte (commas, quotes, `: `, `#`, braces, backslashes,
    /// line breaks and non-ASCII kept), and the same partition label as the entry it
    /// names, whether rendered from the dataset, from the labels the stored partitions
    /// record, or (labels not known) as bare expressions. A label, not the entry's
    /// name, is what a partition records: a column entry is labelled by its column
    /// under any name, so `{foo: foo}` may read back unnamed.
    #[test]
    fn a_partitioning_refusal_names_a_partition_by_that_reopens_its_data() {
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

        let spicepod = r#"partition_by:
  - left(name, 2)
  - '"My Col"'
  - {old_key: "id % 2"}
  - "concat(name, ': ', 'it''s')"
  - "date_trunc('day',\n  ts)"
  - "concat(name, '{x} #\\ é')"
  - {foo: foo}
  - {bar: foo}
  - {expr8: "id % 3"}
"#;
        let parse = |yaml: &str| {
            yaml::from_str::<spicepod::acceleration::Acceleration>(yaml)
                .unwrap_or_else(|error| panic!("{yaml}\nis not a Spicepod acceleration: {error}"))
                .partition_by
        };
        let partition_by = parse(spicepod);
        assert_eq!(
            partition_by
                .iter()
                .map(|entry| (entry.name.as_str(), entry.expression.as_str()))
                .collect::<Vec<_>>(),
            [
                ("expr0", "left(name, 2)"),
                ("expr1", "\"My Col\""),
                ("old_key", "id % 2"),
                ("expr3", "concat(name, ': ', 'it''s')"),
                ("expr4", "date_trunc('day',\n  ts)"),
                ("expr5", "concat(name, '{x} #\\ é')"),
                ("foo", "foo"),
                ("bar", "foo"),
                ("expr8", "id % 3"),
            ],
            "the Spicepod the hints are checked against"
        );
        // Each entry's expression and the label its partitions record, as the
        // accelerator parses a dataset's `partition_by`.
        let schema = datafusion::common::DFSchema::try_from(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("My Col", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("foo", DataType::Int64, true),
        ]))
        .expect("schema");
        let opened = |partition_by: &[spicepod::partitioning::PartitionedBy]| {
            let parsed = runtime_table_partition::expression::partition_by_expressions(
                partition_by,
                &datafusion::prelude::SessionContext::new(),
                &schema,
            )
            .unwrap_or_else(|error| panic!("{partition_by:?} does not open: {error}"));
            (
                partition_by
                    .iter()
                    .map(|entry| entry.expression.clone())
                    .collect::<Vec<_>>(),
                cayenne::partition_column_labels(&parsed),
            )
        };
        let (expressions, labels) = opened(&partition_by);
        assert_eq!(
            labels,
            [
                "expr0", "My Col", "old_key", "expr3", "expr4", "expr5", "foo", "foo", "expr8"
            ],
            "the labels the stored partitions record"
        );
        // The YAML inside a hint's quotes: `'partition_by: [...]'`.
        let hint_yaml = |hint: &str, prefix: &str| {
            hint.strip_prefix(prefix)
                .and_then(|hint| hint.strip_suffix('\''))
                .unwrap_or_else(|| panic!("{hint} is not {prefix}...'"))
                .to_string()
        };

        let acceleration = Acceleration {
            partition_by,
            ..Acceleration::default()
        };
        let configured =
            configured_partition_by(&configured_partition_by_entries(Some(&acceleration)));
        assert_eq!(
            opened(&parse(&hint_yaml(&configured, "'"))),
            (expressions.clone(), labels.clone()),
            "{configured}"
        );

        let restore = restore_partition_by(&StoredPartitioning::PartitionBy(
            cayenne::metadata::stored_partition_by_entries(&expressions, &labels),
        ));
        assert_eq!(
            opened(&parse(&hint_yaml(&restore, "set '"))),
            (expressions.clone(), labels),
            "{restore}"
        );

        let restore = restore_partition_by(&StoredPartitioning::PartitionBy(
            cayenne::metadata::stored_partition_by_entries(&expressions, &[]),
        ));
        assert_eq!(
            opened(&parse(&hint_yaml(&restore, "set '"))).0,
            expressions,
            "{restore}"
        );
    }

    #[test]
    fn a_settings_change_to_rebuild_reads_as_its_cause() {
        let catalog = Error::SettingsChangeRequiresRebuild {
            source: cayenne::CatalogError::SettingsChangeRequiresRebuild {
                table_name: "trips".to_string(),
                changes: "`primary_key`: none -> ['id']".to_string(),
            },
        };
        assert_eq!(
            catalog.to_string(),
            "the existing acceleration of dataset 'trips' was built with settings it cannot adopt in place (`primary_key`: none -> ['id'])"
        );
        assert!(requires_rebuild(&catalog));

        let partitioning = Error::PartitionByChangeRequiresRebuild {
            dataset: Arc::from("trips"),
            stored: StoredPartitioning::Unpartitioned,
            configured: vec![r#""bucket(2, id)""#.to_string()],
        };
        assert_eq!(
            partitioning.to_string(),
            r#"the existing acceleration of dataset 'trips' was built with settings it cannot adopt in place (`partition_by`: none -> ["bucket(2, id)"])"#
        );
        assert!(requires_rebuild(&Error::AccelerationCreationFailed {
            source: Box::new(partitioning),
        }));

        assert!(!requires_rebuild(&Error::AccelerationCreationFailed {
            source: Box::new(cayenne::CatalogError::TableNotFound {
                table_name: "trips".to_string(),
            }),
        }));
    }

    /// Data files lost from a rebuildable acceleration make the runtime drop and
    /// reload it, reported by what was lost; a damaged one that cannot be
    /// rebuilt fails to load instead.
    #[test]
    fn stored_data_files_that_do_not_match_the_metastore_rebuild_only_when_asked() {
        let lost = Error::SettingsChangeRequiresRebuild {
            source: cayenne::CatalogError::StoredDataFilesRequireRebuild {
                table_name: "trips".to_string(),
                damage: "1 of the 2 data files the metastore records in '/d' are missing: b.vortex"
                    .to_string(),
            },
        };
        assert_eq!(
            lost.to_string(),
            "the existing acceleration of dataset 'trips' does not match its Cayenne metastore (1 of the 2 data files the metastore records in '/d' are missing: b.vortex)"
        );
        assert!(requires_rebuild(&lost));

        assert!(!requires_rebuild(&Error::AccelerationCreationFailed {
            source: Box::new(cayenne::CatalogError::StoredDataFilesDamaged {
                table_name: "trips".to_string(),
                damage: "its snapshot directory '/d' is missing".to_string(),
                remedy: "Restore the files.".to_string(),
            }),
        }));
    }

    #[test]
    fn a_timestamp_filter_against_a_string_literal_evaluates() {
        use arrow::array::{Int32Array, TimestampMicrosecondArray};
        use arrow::datatypes::TimeUnit;
        use arrow::record_batch::RecordBatch;

        let schema = Schema::new(vec![
            Field::new(
                "ol_delivery_d",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("ol_quantity", DataType::Int32, true),
        ]);

        let filter = parse_maintained_aggregate_filter(
            "ol_delivery_d > '2007-01-02 00:00:00.000000'",
            &schema,
        )
        .expect("a timestamp-vs-string filter must be accepted");

        // 2007-01-01 (before the bound) and 2008-01-01 (after it).
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![
                    1_167_609_600_000_000,
                    1_199_145_600_000_000,
                ])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        )
        .expect("test batch");

        // The assertion that matters: evaluating does not error.
        let evaluated = filter
            .evaluate(&batch)
            .expect("the filter must evaluate, not just plan");
        let mask = evaluated
            .into_array(batch.num_rows())
            .expect("filter yields an array");
        let mask = mask
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .expect("a WHERE predicate evaluates to Boolean");
        assert!(!mask.value(0), "2007-01-01 is not after the bound");
        assert!(mask.value(1), "2008-01-01 is after the bound");
    }

    /// A maintained filter is folded the way the planner folds the same `WHERE`,
    /// so a query with that `WHERE` can be served from the view: the predicate
    /// the query's scan applies must have the same conjuncts as the view's. The
    /// CH-benCH q1 and q6 predicates cover a timestamp compared against a
    /// string, which folds into a `Timestamp` literal, and `BETWEEN`, which the
    /// planner splits into two comparisons.
    #[tokio::test]
    async fn a_maintained_filter_has_the_conjuncts_the_planner_gives_the_same_where() {
        use arrow::datatypes::TimeUnit;
        use cayenne::maintained_aggregate::PredicateConjuncts;
        use datafusion::datasource::MemTable;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::filter::FilterExec;

        fn filter_predicate(
            plan: &Arc<dyn ExecutionPlan>,
        ) -> Option<Arc<dyn datafusion::physical_expr::PhysicalExpr>> {
            if let Some(filter) = plan.downcast_ref::<FilterExec>() {
                return Some(Arc::clone(filter.predicate()));
            }
            plan.children().into_iter().find_map(filter_predicate)
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ol_delivery_d",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("ol_quantity", DataType::Int32, true),
            Field::new("ol_amount", DataType::Decimal128(6, 2), true),
        ]));
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table(
            "order_line",
            Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("empty test table"),
            ),
        )
        .expect("register the test table");

        for sql in [
            "ol_delivery_d > '2007-01-02 00:00:00.000000'",
            "ol_delivery_d >= '1997-01-01 00:00:00' AND ol_delivery_d < '2030-01-01 00:00:00' AND ol_quantity BETWEEN 1 AND 100000",
        ] {
            let view = parse_maintained_aggregate_filter(sql, &schema)
                .expect("the CH-benCH filter must be accepted");
            let plan = ctx
                .sql(&format!("SELECT ol_amount FROM order_line WHERE {sql}"))
                .await
                .expect("plan the query")
                .create_physical_plan()
                .await
                .expect("plan the query physically");
            let query = filter_predicate(&plan).expect("the query plan filters the table");

            assert_eq!(
                PredicateConjuncts::try_from_predicate(&view),
                PredicateConjuncts::try_from_predicate(&query),
                "the view filter '{sql}' is {view}, but the planner applies {query}"
            );
        }
    }

    /// In memory mode an unset mem-tier cap means "no cap", and `auto` asks for
    /// that same derived default — so it must not be mistaken for an operator's
    /// explicit hard limit, which memory mode (no spill path) enforces by failing
    /// the write.
    #[test]
    fn memory_mode_treats_an_auto_mem_tier_cap_as_unset() {
        let mut config = cayenne::metadata::VortexConfig {
            cdc_mem_tier_max_bytes: 512 * 1024 * 1024,
            ..Default::default()
        };
        let auto = Acceleration {
            params: [(
                "cayenne_cdc_mem_tier_max_bytes".to_string(),
                "AUTO".to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        CayenneAccelerator::apply_memory_mode_overrides(&mut config, Some(&auto));
        assert_eq!(
            config.cdc_mem_tier_max_bytes, 0,
            "`auto` resolves identically to omitting the knob (no cap)"
        );

        let mut config = cayenne::metadata::VortexConfig::default();
        let pinned = Acceleration {
            params: [(
                "cayenne_cdc_mem_tier_max_bytes".to_string(),
                "1048576".to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        CayenneAccelerator::apply_memory_mode_overrides(&mut config, Some(&pinned));
        assert_ne!(
            config.cdc_mem_tier_max_bytes, 0,
            "a number is still an explicit hard limit"
        );

        // A value the `i64` config field cannot hold reads as set (knobs parse as
        // `usize`) but never reaches the config — `auto_or_i64` has already fallen
        // back to the derived value — so it must not pin a cap either.
        let mut config = cayenne::metadata::VortexConfig {
            cdc_mem_tier_max_bytes: 512 * 1024 * 1024,
            ..Default::default()
        };
        let overflowing = Acceleration {
            params: [(
                "cayenne_cdc_mem_tier_max_bytes".to_string(),
                u64::MAX.to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        CayenneAccelerator::apply_memory_mode_overrides(&mut config, Some(&overflowing));
        assert_eq!(
            config.cdc_mem_tier_max_bytes, 0,
            "a value too large for the config field is not an explicit limit"
        );
    }
    use app::AppBuilder;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion_table_providers::UnsupportedTypeAction;
    use runtime_acceleration::acceleration::{Acceleration, Mode, RefreshMode};
    use search::index::{SearchIndex, VectorIndex};
    use std::sync::Arc;

    /// Partition child tables default to serial writes (`write_concurrency: 1`):
    /// multi-shard child writes can deadlock the partition insert demux against
    /// the global encode budget (spiceai/spiceai#11818).
    #[test]
    fn partition_child_writes_default_to_serial() {
        let mut config = cayenne::metadata::VortexConfig {
            write_concurrency: None,
            ..Default::default()
        };
        serialize_partition_child_writes(&mut config, "t");
        assert_eq!(config.write_concurrency, Some(1));

        // Auto-tuned (unpinned) values are overridden too.
        let mut config = cayenne::metadata::VortexConfig {
            write_concurrency: Some(8),
            ..Default::default()
        };
        serialize_partition_child_writes(&mut config, "t");
        assert_eq!(config.write_concurrency, Some(1));
    }

    /// An operator-pinned `cayenne_write_concurrency > 1` is clamped to serial
    /// for partition children — safety depends on the host-sized encode budget
    /// and the (unbounded) partition count, so it cannot be honored safely.
    #[test]
    fn partition_child_writes_clamp_pinned_write_concurrency() {
        let mut config = cayenne::metadata::VortexConfig {
            write_concurrency: Some(4),
            ..Default::default()
        };
        config.pinned_tuning_actuators.write_concurrency = true;
        serialize_partition_child_writes(&mut config, "t");
        assert_eq!(config.write_concurrency, Some(1));
    }

    fn http_response_headers_field() -> Field {
        Field::new(
            "response_headers",
            DataType::Map(
                Arc::new(Field::new_struct(
                    "entries",
                    vec![
                        Arc::new(Field::new("keys", DataType::Utf8, false)),
                        Arc::new(Field::new("values", DataType::Utf8, true)),
                    ],
                    false,
                )),
                false,
            ),
            true,
        )
    }

    fn maintained_aggregate_acceleration() -> Acceleration {
        Acceleration {
            maintained_aggregates: vec![spicepod_acceleration::MaintainedAggregate {
                group_by: vec!["customer_id".to_string()],
                aggregates: vec![spicepod_acceleration::MaintainedAggregateExpr {
                    function: spicepod_acceleration::MaintainedAggregateFunction::Count,
                    column: None,
                }],
                filter_sql: None,
            }]
            .into(),
            ..Default::default()
        }
    }

    fn maintained_aggregate_test_schema() -> Schema {
        Schema::new(vec![
            arrow_schema::Field::new("customer_id", DataType::Int64, false),
            arrow_schema::Field::new("amount", DataType::Int64, true),
        ])
    }

    #[test]
    fn maintained_aggregate_specs_convert_for_unpartitioned_cayenne() {
        let acceleration = maintained_aggregate_acceleration();

        let specs = maintained_aggregate_specs_for_cayenne(
            Some(&acceleration),
            &maintained_aggregate_test_schema(),
            &[],
        )
        .expect("unpartitioned maintained aggregate config should convert");

        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].group_by, vec!["customer_id".to_string()]);
        assert_eq!(specs[0].aggregates.len(), 1);
        assert_eq!(
            specs[0].aggregates[0].function,
            cayenne::maintained_aggregate::MaintainedAggregateFunction::Count
        );
        assert_eq!(specs[0].aggregates[0].column, None);
    }

    #[test]
    fn maintained_aggregate_specs_convert_min_max() {
        let acceleration = Acceleration {
            maintained_aggregates: vec![spicepod_acceleration::MaintainedAggregate {
                group_by: vec!["customer_id".to_string()],
                aggregates: vec![
                    spicepod_acceleration::MaintainedAggregateExpr {
                        function: spicepod_acceleration::MaintainedAggregateFunction::Min,
                        column: Some("amount".to_string()),
                    },
                    spicepod_acceleration::MaintainedAggregateExpr {
                        function: spicepod_acceleration::MaintainedAggregateFunction::Max,
                        column: Some("amount".to_string()),
                    },
                ],
                filter_sql: None,
            }]
            .into(),
            ..Default::default()
        };

        let specs = maintained_aggregate_specs_for_cayenne(
            Some(&acceleration),
            &maintained_aggregate_test_schema(),
            &["customer_id".to_string()],
        )
        .expect("min/max maintained aggregate config should convert");

        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].aggregates.len(), 2);
        assert_eq!(
            specs[0].aggregates[0].function,
            cayenne::maintained_aggregate::MaintainedAggregateFunction::Min
        );
        assert_eq!(
            specs[0].aggregates[1].function,
            cayenne::maintained_aggregate::MaintainedAggregateFunction::Max
        );
        assert_eq!(specs[0].aggregates[0].column.as_deref(), Some("amount"));
    }

    #[test]
    fn maintained_aggregate_specs_reject_min_max_without_primary_key() {
        let acceleration = Acceleration {
            maintained_aggregates: vec![spicepod_acceleration::MaintainedAggregate {
                group_by: Vec::new(),
                aggregates: vec![spicepod_acceleration::MaintainedAggregateExpr {
                    function: spicepod_acceleration::MaintainedAggregateFunction::Min,
                    column: Some("amount".to_string()),
                }],
                filter_sql: None,
            }]
            .into(),
            ..Default::default()
        };

        let error = maintained_aggregate_specs_for_cayenne(
            Some(&acceleration),
            &maintained_aggregate_test_schema(),
            &[],
        )
        .expect_err("min/max without a primary key must be rejected");

        let Error::InvalidConfiguration { detail } = error else {
            panic!("expected InvalidConfiguration, got {error:?}");
        };
        assert!(detail.contains("MIN/MAX"));
        assert!(detail.contains("primary key"));
    }

    #[test]
    fn maintained_aggregate_specs_empty_when_maintenance_disabled() {
        let mut acceleration = maintained_aggregate_acceleration();
        acceleration.maintained_aggregates = spicepod_acceleration::MaintainedAggregates::new(
            spicepod_acceleration::MaintainAggregates::Disabled,
            acceleration.maintained_aggregates.as_slice().to_vec(),
        );

        let specs = maintained_aggregate_specs_for_cayenne(
            Some(&acceleration),
            &maintained_aggregate_test_schema(),
            &[],
        )
        .expect("disabled maintained aggregate config should parse");

        assert_eq!(
            specs,
            [] as [cayenne::maintained_aggregate::MaintainedAggregateSpec; 0]
        );
    }

    #[test]
    fn maintained_aggregate_specs_error_for_partitioned_cayenne() {
        let mut acceleration = maintained_aggregate_acceleration();
        acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
            name: "region".to_string(),
            expression: "region".to_string(),
        }];

        let error = maintained_aggregate_specs_for_cayenne(
            Some(&acceleration),
            &maintained_aggregate_test_schema(),
            &[],
        )
        .expect_err("partitioned maintained aggregate config should be rejected");

        let Error::InvalidConfiguration { detail } = error else {
            panic!("expected InvalidConfiguration, got {error:?}");
        };
        assert!(detail.contains("maintained_aggregates"));
        assert!(detail.contains("partitioned"));
    }

    fn maintained_aggregate_acceleration_with_filter(filter: &str) -> Acceleration {
        let mut views = maintained_aggregate_acceleration()
            .maintained_aggregates
            .as_slice()
            .to_vec();
        views[0].filter_sql = Some(filter.to_string());
        Acceleration {
            maintained_aggregates: views.into(),
            ..Default::default()
        }
    }

    #[test]
    fn maintained_aggregate_specs_parse_config_filter() {
        let acceleration = maintained_aggregate_acceleration_with_filter("amount > 100");

        let specs = maintained_aggregate_specs_for_cayenne(
            Some(&acceleration),
            &maintained_aggregate_test_schema(),
            &[],
        )
        .expect("a valid maintained aggregate filter should convert");

        assert_eq!(specs.len(), 1);
        assert!(
            specs[0].filter.is_some(),
            "the config filter must be parsed onto the maintained aggregate spec"
        );
    }

    #[test]
    fn maintained_aggregate_specs_reject_unknown_filter_column() {
        let acceleration = maintained_aggregate_acceleration_with_filter("nonexistent_column > 1");

        let error = maintained_aggregate_specs_for_cayenne(
            Some(&acceleration),
            &maintained_aggregate_test_schema(),
            &[],
        )
        .expect_err("a filter referencing an unknown column must be rejected");

        let Error::InvalidConfiguration { detail } = error else {
            panic!("expected InvalidConfiguration, got {error:?}");
        };
        assert!(
            detail.contains("filter"),
            "the error must identify the maintained-aggregate filter: {detail}"
        );
    }

    #[test]
    fn maintained_aggregate_specs_reject_non_boolean_filter() {
        // `amount` alone is an Int64 column, not a `WHERE` predicate.
        let acceleration = maintained_aggregate_acceleration_with_filter("amount");

        let error = maintained_aggregate_specs_for_cayenne(
            Some(&acceleration),
            &maintained_aggregate_test_schema(),
            &[],
        )
        .expect_err("a non-Boolean filter must be rejected at config time");

        let Error::InvalidConfiguration { detail } = error else {
            panic!("expected InvalidConfiguration, got {error:?}");
        };
        assert!(
            detail.contains("Boolean"),
            "the error must say the filter must be a Boolean predicate: {detail}"
        );
    }

    /// Every ignored-setting warning owes the reader the same three things, so they are
    /// asserted once over all of them rather than per message.
    #[test]
    fn ignored_setting_warnings_name_the_dataset_and_link_the_docs() {
        for warning in [
            unique_index_warning("events"),
            retention_period_never_reclaimed_warning("events"),
        ] {
            assert!(
                warning.contains("'events'"),
                "the warning must name the dataset: {warning}"
            );
            assert!(
                warning.contains("https://spiceai.org/docs"),
                "the warning must link the docs: {warning}"
            );
            assert!(
                !warning.contains('\n'),
                "log messages stay on one line: {warning}"
            );
        }
    }

    /// The periodic check needs BOTH the flag and an interval — `Retention::build`
    /// returns `None` without either, and `retention_check_interval` has no default — so
    /// warning on the flag alone would stay silent for the config that most looks
    /// enabled: `retention_check_enabled: true` with no interval set.
    #[test]
    fn retention_period_reclaim_warning_needs_both_the_flag_and_the_interval() {
        assert!(
            retention_period_never_reclaimed_warning_applies(true, false, false),
            "neither set: nothing reclaims the rows"
        );
        assert!(
            retention_period_never_reclaimed_warning_applies(true, true, false),
            "enabled but no interval: `Retention::build` still returns None"
        );
        assert!(
            retention_period_never_reclaimed_warning_applies(true, false, true),
            "interval but not enabled: the check never runs"
        );
        assert!(
            !retention_period_never_reclaimed_warning_applies(true, true, true),
            "both set: the periodic check reclaims, so the warning would be wrong"
        );
        assert!(
            !retention_period_never_reclaimed_warning_applies(false, false, false),
            "no `retention_period`: nothing to reclaim and nothing to warn about"
        );
    }

    /// `retention_sql` must not trigger this warning: Cayenne applies it through its own
    /// engine-level maintenance, armed by every write, overwrite, and mem-tier
    /// checkpoint, so it runs regardless of the periodic check. Warning about it would
    /// tell the operator their retention is inert when it is not.
    #[test]
    fn retention_period_reclaim_warning_states_the_impact_and_both_settings() {
        let warning = retention_period_never_reclaimed_warning("events");
        assert!(
            warning.contains("retention_check_enabled")
                && warning.contains("retention_check_interval"),
            "the fix needs both settings named, or it does not work: {warning}"
        );
        assert!(
            !warning.contains("keeps growing") && !warning.contains("nothing deletes them"),
            "a compaction rebuilds through `TableProvider::scan`, which appends the same keep \
             filter, so it DOES drop expired rows — an unqualified \"nothing deletes them\" \
             overstates the impact: {warning}"
        );
        assert!(
            warning.contains("compaction") && warning.contains("not on any predictable schedule"),
            "the impact is UNSCHEDULED reclamation, not absent reclamation, and the rows are \
             hidden either way — say which it is and why: {warning}"
        );
        assert!(
            warning.contains("retention_sql"),
            "the alternative that does run on every write is the actionable escape: {warning}"
        );
    }

    #[test]
    fn unique_index_warning_states_the_impact_and_the_alternative() {
        let warning = unique_index_warning("events");

        assert!(
            warning.contains("does not constrain writes"),
            "the warning must say what a `unique` entry will not do: {warning}"
        );
        assert!(
            warning.contains("primary_key")
                && warning.contains("cayenne_pk_conflict_detection")
                && !warning.contains("on_conflict"),
            "the warning must give the actionable alternative: {warning}"
        );
    }

    #[test]
    fn native_vector_indexes_skips_non_vector_schemas() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let indexes = native_vector_indexes_for_schema(&schema, "users", &["id".to_string()]);
        assert!(indexes.is_empty());
    }

    #[test]
    fn native_vector_indexes_attached_for_fsl_f32() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 768),
                true,
            ),
        ]);
        let indexes = native_vector_indexes_for_schema(&schema, "docs", &["id".to_string()]);
        assert_eq!(indexes.len(), 1);
        let native = indexes[0]
            .as_any()
            .downcast_ref::<NativeVectorIndex>()
            .expect("NativeVectorIndex");
        assert_eq!(native.dimension(), 768);
        assert_eq!(native.search_column(), "embedding");
    }

    #[test]
    fn native_vector_indexes_ignores_wrong_element_type() {
        // Only Float32 is supported by the SIMD kernels — Float64 / Int32 must be skipped.
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "embedding_f64",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float64, true)), 384),
                true,
            ),
            Field::new(
                "nums",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, true)), 4),
                true,
            ),
        ]);
        let indexes = native_vector_indexes_for_schema(&schema, "docs", &["id".to_string()]);
        assert!(indexes.is_empty());
    }

    #[test]
    fn native_vector_indexes_attached_for_auto_generated_embedding_column() {
        // Mirrors the schema EmbeddingTable would advertise for a dataset with
        // `columns: [{ name: body, embeddings: [{ use: model }] }]`:
        // original text column + `{col}_embedding: FixedSizeList<Float32, N>`.
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
            Field::new(
                "body_embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 384),
                true,
            ),
        ]);
        let indexes = native_vector_indexes_for_schema(&schema, "docs", &["id".to_string()]);
        assert_eq!(indexes.len(), 1);
        let native = indexes[0]
            .as_any()
            .downcast_ref::<NativeVectorIndex>()
            .expect("NativeVectorIndex for auto-generated embedding column");
        assert_eq!(native.search_column(), "body_embedding");
        assert_eq!(native.dimension(), 384);
    }

    #[test]
    fn native_vector_indexes_attached_per_vector_column() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "title_embed",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 256),
                true,
            ),
            Field::new(
                "body_embed",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    1536,
                ),
                true,
            ),
        ]);
        let indexes = native_vector_indexes_for_schema(&schema, "docs", &["id".to_string()]);
        assert_eq!(indexes.len(), 2);
        let dims: Vec<i32> = indexes
            .iter()
            .filter_map(|i| {
                i.as_any()
                    .downcast_ref::<NativeVectorIndex>()
                    .map(VectorIndex::dimension)
            })
            .collect();
        assert!(dims.contains(&256));
        assert!(dims.contains(&1536));
    }

    /// The footer-cache size reaches the engine as a constructor argument, so it belongs
    /// to the `Runtime` that supplied it.
    ///
    /// `usize::MAX` is asserted because `runtime.params.cayenne_footer_cache_mb` accepts
    /// `max`: the largest cache an operator can ask for must arrive as written, and every
    /// value in the range has to be distinguishable from an absent one.
    #[test]
    fn the_footer_cache_size_comes_from_the_runtime_config() {
        use data_accelerator_api::CayenneRuntimeConfig;

        let configured = |mb| {
            CayenneAccelerator::from_runtime_config(&CayenneRuntimeConfig {
                footer_cache_mb: mb,
                ..CayenneRuntimeConfig::default()
            })
            .footer_cache_mb
        };

        assert_eq!(configured(Some(256)), Some(256));
        assert_eq!(
            configured(Some(0)),
            Some(0),
            "no footer cache at all is a real setting, distinct from an absent one"
        );
        assert_eq!(
            configured(Some(usize::MAX)),
            Some(usize::MAX),
            "`cayenne_footer_cache_mb: max` must reach the engine as the operator wrote it"
        );
        assert_eq!(configured(None), None);

        // Two `Runtime`s in one process configure independently: the value travels with
        // the engine instance, so there is nothing for a concurrent build to overwrite.
        assert_eq!(configured(Some(64)), Some(64));
        assert_eq!(CayenneAccelerator::new().footer_cache_mb, None);
    }

    /// The registration the slice carries must be the *configured* form.
    ///
    /// Calling `from_runtime_config` directly cannot show this: the simple form of
    /// `register_data_accelerator!` ignores its argument, so registering through it would
    /// build the engine with `new()` and drop the operator's setting while every direct
    /// test stayed green. This goes through the constructor the slice actually holds.
    #[tokio::test]
    async fn the_registered_constructor_forwards_the_runtime_config() {
        use data_accelerator_api::{
            AcceleratorRuntimeConfig, CayenneRuntimeConfig, DATA_ACCELERATOR_REGISTRATIONS,
        };

        let registration = DATA_ACCELERATOR_REGISTRATIONS
            .iter()
            .find(|registration| registration.engine == Engine::Cayenne)
            .expect("this crate registers the Cayenne engine");

        let built =
            (registration.constructor)(&AcceleratorRuntimeConfig::Cayenne(CayenneRuntimeConfig {
                footer_cache_mb: Some(321),
                spill_compression: datafusion::config::SpillCompression::Zstd,
                cluster_role: None,
            }))
            .expect("the Cayenne registration accepts Cayenne configuration");
        let cayenne = built
            .as_any()
            .downcast_ref::<CayenneAccelerator>()
            .expect("the Cayenne registration builds a CayenneAccelerator");

        let source = TestAccelerationSource::new("orders").with_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            ..Default::default()
        });
        let config = cayenne
            .table_config("orders", &source, &autotune::WorkloadProfile::default())
            .await
            .expect("build the table config used for both base tables and partitions");
        assert_eq!(
            config.spill_compression,
            datafusion::config::SpillCompression::Zstd
        );
        assert_eq!(
            config.footer_cache_mb,
            Some(321),
            "the registered constructor must pass the runtime config to the engine"
        );
    }

    /// The write profile is the engine's answer about its *own* acceleration, so an
    /// acceleration naming another engine must get `None` rather than a Cayenne
    /// classification. The runtime filters by engine before asking, so only this test
    /// stands between a second consumer and a silently wrong budget.
    #[test]
    fn the_write_profile_is_answered_only_for_a_cayenne_acceleration() {
        let accelerator = CayenneAccelerator::new();
        let named = |engine: Option<&str>| spicepod::acceleration::Acceleration {
            engine: engine.map(ToString::to_string),
            mode: Some(spicepod::acceleration::Mode::File),
            ..Default::default()
        };

        assert!(
            accelerator
                .spicepod_write_profile(&named(Some("cayenne")), RefreshMode::Full, None)
                .is_some(),
            "the engine must classify its own acceleration"
        );
        assert!(
            accelerator
                .spicepod_write_profile(&named(Some("CAYENNE")), RefreshMode::Full, None)
                .is_some(),
            "the engine name is matched the way the runtime matches it: case-insensitively"
        );
        assert!(
            accelerator
                .spicepod_write_profile(&named(None), RefreshMode::Full, None)
                .is_some(),
            "an acceleration that names no engine uses Cayenne, the default engine"
        );

        for other in [Some("duckdb"), Some("arrow"), Some("sqlite")] {
            assert!(
                accelerator
                    .spicepod_write_profile(&named(other), RefreshMode::Full, None)
                    .is_none(),
                "engine {other:?} is not Cayenne, so this engine must not classify it"
            );
        }
    }

    #[tokio::test]
    async fn unset_cdc_refresh_mode_keeps_background_compaction() {
        // Keyed by CONNECTOR NAME rather than a raw `from:` value: parsing one is
        // `DatasetSpec::source`'s job, and that the two agree is asserted by
        // `the_two_routes_to_an_unset_refresh_mode_agree`, which lives with the runtime
        // because it needs both sides.
        let interval_for = |connector: &str| {
            let mut dataset = TestAccelerationSource::new("ds").with_connector_name(connector);
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                // No `refresh_mode`: the connector fills it in.
                ..Default::default()
            });
            let acceleration = dataset.acceleration().expect("acceleration set");
            let mut config = cayenne::metadata::VortexConfig::default();
            apply_refresh_mode_defaults(
                &mut config,
                &dataset,
                acceleration,
                autotune::InlineFlushCaps::FLOOR,
            );
            config.compaction_background_interval_ms
        };

        assert_eq!(
            interval_for("debezium"),
            SMALL_WRITE_COMPACTION_BACKGROUND_INTERVAL_MS,
            "an unannotated debezium dataset is a CDC stream and keeps the tight compaction cadence"
        );
        assert_ne!(
            interval_for("cdc"),
            0,
            "an unannotated cdc dataset must keep a background compactor"
        );
        assert_eq!(
            interval_for("s3"),
            0,
            "a whole-table replace has nothing to consolidate, so the compactor stays off"
        );
    }

    #[tokio::test]
    async fn test_cayenne_file_path_generation() {
        let app = AppBuilder::new("test").build();

        let mut dataset =
            TestAccelerationSource::new("cayenne_data_accelerator_test").with_app(app);

        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            ..Default::default()
        });

        let accelerator = CayenneAccelerator::new();
        let data_dir = accelerator.cayenne_data_dir(&dataset);

        let dir_path = match data_dir {
            Ok(path) => path,
            Err(err) => panic!("Expected Cayenne data directory to resolve, but got {err}"),
        };
        assert!(dir_path.contains("cayenne_data_accelerator_test"));
        assert!(dir_path.ends_with('/'));
    }

    /// A file-mode dataset with `params`, under `runtime.params.cayenne_vnext: {flag}`.
    fn data_path_source(flag: &str, params: &[(&str, &str)]) -> TestAccelerationSource {
        let app = AppBuilder::new("test-app")
            .with_runtime_params(
                [(CAYENNE_VNEXT_PARAM.to_string(), flag.to_string())]
                    .into_iter()
                    .collect(),
            )
            .build();
        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::new(app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: params
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            ..Default::default()
        });
        dataset
    }

    /// The location's dataset folders are addressed by the URL its store's keys
    /// are relative to: a bucket's root, or the filesystem root for a local
    /// directory. Other schemes hold no data files yet.
    #[test]
    fn the_dataset_folders_url_follows_the_location_store_keys() {
        let prefix = object_store::path::Path::from("var/spice/state/cayenne/v1/datasets");
        for (location, expected) in [
            (
                "s3://bucket/state/",
                Some("s3://bucket/var/spice/state/cayenne/v1/datasets"),
            ),
            (
                "file:///var/spice/state/",
                Some("file:///var/spice/state/cayenne/v1/datasets"),
            ),
            (
                "file://localhost/var/spice/state/",
                Some("file:///var/spice/state/cayenne/v1/datasets"),
            ),
            ("file://otherhost/var/spice/state/", None),
            ("gs://bucket/state/", None),
            (
                "abfss://container@account.dfs.core.windows.net/state/",
                None,
            ),
        ] {
            let url = url::Url::parse(location).expect("location URL");
            assert_eq!(
                location_datasets_url(&url, &prefix).as_deref(),
                expected,
                "{location}"
            );
        }
    }

    /// The dataset folders' URL percent-encodes each key part exactly once, so
    /// decoding its path once (`Path::from_url_path`) gives the store's keys back.
    #[test]
    fn the_dataset_folders_url_encodes_each_key_once() {
        let prefix = object_store::path::Path::parse("var/state dir/100%/cayenne/v1/datasets")
            .expect("key prefix");
        for (location, expected) in [
            (
                "s3://bucket/state/",
                "s3://bucket/var/state%20dir/100%25/cayenne/v1/datasets",
            ),
            (
                "file:///var/state/",
                "file:///var/state%20dir/100%25/cayenne/v1/datasets",
            ),
        ] {
            let url = url::Url::parse(location).expect("location URL");
            let datasets = location_datasets_url(&url, &prefix).expect("dataset folders URL");
            assert_eq!(datasets, expected, "{location}");
            let parsed = url::Url::parse(&datasets).expect("dataset folders URL parses");
            assert_eq!(
                object_store::path::Path::from_url_path(parsed.path()).expect("object path"),
                prefix,
                "{location}"
            );
        }
    }

    /// With `runtime.params.cayenne_vnext` on and a local-directory
    /// `runtime.state.location`, a new file-mode dataset is placed in its dataset
    /// folder there, as in an `s3://` location: its data files are under
    /// `<location>/cayenne/v1/datasets/<name>-<id>/data`. Reopening from the
    /// location alone is `object_native_local_location_test` in `cayenne`: here
    /// the first instance's background work outlives its handles, and a second
    /// instance in the same process would be a second live writer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_local_state_location_places_a_new_dataset_in_its_folder() {
        let directory = tempfile::tempdir().expect("temp dir");
        let state = directory.path().join("state");
        let files = write_a_new_dataset(
            Some(spicepod::component::runtime::RuntimeState {
                location: format!("file://{}/", state.display()),
                params: None,
            }),
            directory.path(),
        )
        .await;
        assert_data_files_in_dataset_folder(&files, "state/");
    }

    /// With `runtime.params.cayenne_vnext` on and `runtime.state` unset, the state
    /// location is the local `.spice/data`: the catalog's head log and a new
    /// dataset's data files are in its `cayenne/v1/` folder, exactly as with
    /// `runtime.state.location` set to that directory, and nothing is written to the
    /// metadata directory's `object_native` folder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unset_state_location_places_a_new_dataset_in_spice_data() {
        // `.spice/data` is resolved against the working directory, which this test
        // changes for the whole process.
        assert!(
            std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test"),
            "this test changes the working directory, so it must run in a process of its own: run it with `cargo nextest run -p accelerator-cayenne --lib`"
        );
        let directory = tempfile::tempdir().expect("temp dir");
        std::env::set_current_dir(directory.path()).expect("change the working directory");
        let files = write_a_new_dataset(None, directory.path()).await;
        assert_data_files_in_dataset_folder(&files, ".spice/data/");
        assert!(
            directory
                .path()
                .join(".spice/data/cayenne/v1/catalog/head")
                .is_file(),
            "the catalog's head log is in `.spice/data/cayenne/v1/catalog`"
        );
        assert!(
            !directory
                .path()
                .join("metadata/object_native/catalog")
                .exists(),
            "no catalog in the metadata directory"
        );
        assert!(
            directory
                .path()
                .join("metadata/object_native/state_location")
                .is_file(),
            "the metadata directory records that it uses the catalog in the state location"
        );
    }

    /// Every `.vortex` file in `files` (relative to the test directory) is in the
    /// `orders` dataset folder of the state location at `location_dir`.
    fn assert_data_files_in_dataset_folder(files: &[String], location_dir: &str) {
        assert!(!files.is_empty(), "no data file was written");
        let folder = format!("{location_dir}cayenne/v1/datasets/orders-");
        let outside: Vec<&String> = files
            .iter()
            .filter(|file| !(file.starts_with(&folder) && file.contains("/data/")))
            .collect();
        assert!(
            outside.is_empty(),
            "data files outside the dataset folder in the location: {outside:?}"
        );
    }

    /// Opens a new file-mode `orders` dataset with `runtime.params.cayenne_vnext` on,
    /// `state` as `runtime.state` and its metadata directory under `directory`,
    /// writes 2000 rows and reads them back, and returns the `.vortex` files under
    /// `directory`, relative to it.
    async fn write_a_new_dataset(
        state: Option<spicepod::component::runtime::RuntimeState>,
        directory: &std::path::Path,
    ) -> Vec<String> {
        use data_accelerator_api::AcceleratorEngineRegistry;
        use datafusion::common::TableReference;
        use datafusion::prelude::SessionContext;

        let mut app = AppBuilder::new("test")
            .with_runtime_params(
                [(CAYENNE_VNEXT_PARAM.to_string(), "enabled".to_string())]
                    .into_iter()
                    .collect(),
            )
            .build();
        app.runtime.state = state;
        let app = Arc::new(app);
        let open = |ctx: SessionContext, label: &'static str| {
            let app = Arc::clone(&app);
            let directory = directory.to_path_buf();
            async move {
                let check = app.runtime.state.as_ref().map(|state| {
                    let check = runtime_state_location::StateLocationCheck::new(&state.location);
                    check.pass(runtime_state_location::StateLocationRole::Writer);
                    check
                });
                let mut source = TestAccelerationSource::new("orders")
                    .with_app(app)
                    .with_acceleration(Acceleration {
                        enabled: true,
                        engine: Engine::Cayenne,
                        mode: Mode::File,
                        refresh_mode: Some(RefreshMode::Append),
                        // The state location owns this dataset's data placement.
                        params: [(
                            "cayenne_metadata_dir".to_string(),
                            directory.join("metadata").to_string_lossy().into_owned(),
                        )]
                        .into_iter()
                        .collect(),
                        ..Default::default()
                    });
                if let Some(check) = check {
                    source = source.with_state_location_check(check);
                }
                let registry = AcceleratorEngineRegistry::new();
                registry
                    .register_accelerator_engine(
                        Engine::Cayenne,
                        Arc::new(CayenneAccelerator::new()),
                    )
                    .await;
                let acceleration = source.acceleration().expect("acceleration").clone();
                let table = registry
                    .create_accelerator_table(
                        TableReference::bare("orders"),
                        Arc::new(Schema::new(vec![
                            Field::new("id", DataType::Int64, false),
                            Field::new("v", DataType::Int64, false),
                        ])),
                        None,
                        &acceleration,
                        source.secrets(),
                        Some(&source),
                        Arc::new(ctx.clone()),
                    )
                    .await
                    .unwrap_or_else(|error| panic!("{label}: create the acceleration: {error}"));
                ctx.register_table("orders", Arc::clone(&table))
                    .expect("register");
                (ctx, table)
            }
        };
        // Every row, as (id, v) pairs in id order.
        let count_and_sum = |ctx: SessionContext| async move {
            let batches = ctx
                .sql("SELECT id, v FROM orders")
                .await
                .expect("plan")
                .collect()
                .await
                .expect("query");
            let mut rows: Vec<(i64, i64)> = batches
                .iter()
                .flat_map(|batch| {
                    let column = |index: usize| {
                        batch
                            .column(index)
                            .as_any()
                            .downcast_ref::<arrow::array::Int64Array>()
                            .expect("Int64 column")
                            .values()
                            .to_vec()
                    };
                    column(0).into_iter().zip(column(1))
                })
                .collect();
            rows.sort_unstable();
            rows
        };

        let (ctx, _table) = open(SessionContext::new(), "first open").await;
        for first in [1, 1001] {
            ctx.sql(&format!(
                "INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series({first}, {})",
                first + 999
            ))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("insert");
        }
        let expected: Vec<(i64, i64)> = (1..=2000).map(|id| (id, id * 10)).collect();
        assert_eq!(count_and_sum(ctx.clone()).await, expected);

        let mut files = Vec::new();
        let mut pending = vec![directory.to_path_buf()];
        while let Some(current) = pending.pop() {
            for entry in std::fs::read_dir(&current).expect("read directory") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    pending.push(path);
                } else if path
                    .extension()
                    .is_some_and(|extension| extension == "vortex")
                {
                    files.push(
                        path.strip_prefix(directory)
                            .expect("under the directory")
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
            }
        }
        files
    }

    /// The table an engine creates for a dataset once it was told to hand the
    /// registered one over ([`DataAccelerator::hand_over_to_next_table`]), as
    /// the runtime's reload on a change of writer tells it, takes the table
    /// over: the registered table refuses a write sent to it afterwards,
    /// before the write changes anything, and the new table reads every row
    /// committed through either. Created with nothing handed over, the
    /// registered table would go on committing rows the new table does not
    /// read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_table_created_after_a_hand_over_takes_the_registered_table_over() {
        use data_accelerator_api::AcceleratorEngineRegistry;
        use datafusion::common::TableReference;
        use datafusion::prelude::SessionContext;

        let directory = tempfile::tempdir().expect("temp directory");
        let mut app = AppBuilder::new("test")
            .with_runtime_params(
                [(CAYENNE_VNEXT_PARAM.to_string(), "enabled".to_string())]
                    .into_iter()
                    .collect(),
            )
            .build();
        let location = url::Url::from_directory_path(directory.path().join("state"))
            .expect("state location URL")
            .to_string();
        // A dataset opens once its state location has passed the startup check.
        let check = runtime_state_location::StateLocationCheck::new(&location);
        check.pass(runtime_state_location::StateLocationRole::Writer);
        app.runtime.state = Some(spicepod::component::runtime::RuntimeState {
            location,
            params: None,
        });
        let source = TestAccelerationSource::new("orders")
            .with_state_location_check(check)
            .with_app(Arc::new(app))
            .with_acceleration(Acceleration {
                enabled: true,
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode: Some(RefreshMode::Append),
                params: [(
                    "cayenne_metadata_dir".to_string(),
                    directory
                        .path()
                        .join("metadata")
                        .to_string_lossy()
                        .into_owned(),
                )]
                .into_iter()
                .collect(),
                ..Default::default()
            });
        // One engine creates both tables, as in one runtime.
        let accelerator = Arc::new(CayenneAccelerator::new());
        let registry = AcceleratorEngineRegistry::new();
        registry
            .register_accelerator_engine(
                Engine::Cayenne,
                Arc::clone(&accelerator) as Arc<dyn DataAccelerator>,
            )
            .await;
        let acceleration = source.acceleration().expect("acceleration").clone();
        let ctx = SessionContext::new();
        let create = |name: &'static str| {
            let (registry, acceleration, source, ctx) = (&registry, &acceleration, &source, &ctx);
            async move {
                let table = registry
                    .create_accelerator_table(
                        TableReference::bare("orders"),
                        Arc::new(Schema::new(vec![
                            Field::new("id", DataType::Int64, false),
                            Field::new("v", DataType::Int64, false),
                        ])),
                        None,
                        acceleration,
                        source.secrets(),
                        Some(source),
                        Arc::new(ctx.clone()),
                    )
                    .await
                    .unwrap_or_else(|error| panic!("create {name}: {error}"));
                ctx.register_table(name, Arc::clone(&table))
                    .expect("register");
                table
            }
        };
        let insert = |table: &'static str, ids: std::ops::RangeInclusive<i64>| {
            let ctx = &ctx;
            async move {
                ctx.sql(&format!(
                    "INSERT INTO {table} SELECT value AS id, value * 10 AS v FROM generate_series({}, {})",
                    ids.start(),
                    ids.end()
                ))
                .await
                .expect("plan the insert")
                .collect()
                .await
            }
        };
        let ids_of = |table: &'static str| {
            let ctx = &ctx;
            async move {
                let batches = ctx
                    .sql(&format!("SELECT id FROM {table}"))
                    .await
                    .expect("plan")
                    .collect()
                    .await
                    .expect("query");
                let mut ids: Vec<i64> = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<arrow::array::Int64Array>()
                            .expect("Int64 column")
                            .values()
                            .to_vec()
                    })
                    .collect();
                ids.sort_unstable();
                ids
            }
        };

        let registered = create("registered").await;
        insert("registered", 1..=3)
            .await
            .expect("insert through the registered table");
        let replaced =
            find_concrete::<cayenne::CayenneTableProvider>(registered.as_ref(), LayerWalk::Write)
                .expect("the registered table is a Cayenne table");
        // A batch staged through the registered table and not sent for its
        // commit before the hand-over.
        let registered_store = crate::store::CayenneStore::for_write(replaced);
        let staged = {
            let batch = arrow::array::RecordBatch::try_new(
                registered.schema(),
                vec![
                    Arc::new(arrow::array::Int64Array::from(vec![30, 31])),
                    Arc::new(arrow::array::Int64Array::from(vec![300, 310])),
                ],
            )
            .expect("batch");
            let rows = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                registered.schema(),
                futures::stream::iter([Ok::<_, datafusion::error::DataFusionError>(batch)]),
            );
            registered_store
                .stage_batch(
                    Box::pin(rows),
                    "slice",
                    1,
                    data_accelerator_api::store::StageBatchAs::EngineChoice,
                    usize::MAX,
                    None,
                )
                .await
                .expect("stage a batch through the registered table")
        };

        let hand_over = accelerator.hand_over_to_next_table(&source, &registered);
        assert!(
            !replaced.is_handed_over(),
            "precondition: the registered table writes until its replacement is created"
        );
        // Opened twice, as when this instance takes the dataset over while the
        // first of them opens.
        let opened_first = create("opened_first").await;
        let replacement = create("replacement").await;
        drop(hand_over);
        assert!(
            replaced.is_handed_over(),
            "the table created next took the registered table over"
        );
        let opened_first =
            find_concrete::<cayenne::CayenneTableProvider>(opened_first.as_ref(), LayerWalk::Write)
                .expect("the table opened first is a Cayenne table");
        assert!(
            opened_first.is_handed_over(),
            "a table opened again took over from the one opened before it"
        );
        let latest =
            find_concrete::<cayenne::CayenneTableProvider>(replacement.as_ref(), LayerWalk::Write)
                .expect("the replacement is a Cayenne table");
        assert!(
            latest
                .snapshot_dir_pins()
                .is_shared_with(&replaced.snapshot_dir_pins()),
            "it keeps the files queries on the registered table still read"
        );
        assert!(
            accelerator.inherited_snapshot_dir_pins.lock().is_empty(),
            "the dropped hand-over leaves no pins for a later create"
        );

        let refused = insert("registered", 10..=11)
            .await
            .expect_err("a write sent to the registered table after the hand-over");
        assert!(
            refused.to_string().contains(
                "Transaction write conflict on table 'orders': the table changed since the transaction started; retry"
            ),
            "the registered table refuses the write as a conflict to retry, got: {refused}"
        );
        assert_eq!(
            ids_of("replacement").await,
            vec![1, 2, 3],
            "the refused write added no row"
        );
        insert("replacement", 20..=21)
            .await
            .expect("insert through the replacement");

        // The staged batch, sent to the table it was staged through: told to
        // send it again, as by an instance that does not write the dataset,
        // its sender sends it to the replacement, which commits it.
        let sent_to_replaced = registered_store
            .publish_staged_batch(&staged.bytes)
            .await
            .expect("a definite answer from the replaced table");
        assert_eq!(
            sent_to_replaced,
            data_accelerator_api::store::PublishOutcome::NotPublisher,
            "the replaced table commits nothing and has the batch sent again"
        );
        assert_eq!(
            ids_of("replacement").await,
            vec![1, 2, 3, 20, 21],
            "the batch the replaced table refused added no row"
        );
        let replacement_store = crate::store::CayenneStore::for_write(
            find_concrete::<cayenne::CayenneTableProvider>(replacement.as_ref(), LayerWalk::Write)
                .expect("the replacement is a Cayenne table"),
        );
        let sent_to_replacement = replacement_store
            .publish_staged_batch(&staged.bytes)
            .await
            .expect("a definite answer from the replacement");
        assert_eq!(
            sent_to_replacement,
            data_accelerator_api::store::PublishOutcome::Committed { rows: 2 },
            "the replacement commits the batch"
        );
        assert_eq!(
            ids_of("replacement").await,
            vec![1, 2, 3, 20, 21, 30, 31],
            "the replacement reads the rows committed through either table, each once"
        );
    }

    #[tokio::test]
    async fn unplaced_object_native_data_is_refused_at_dataset_load() {
        let directory = tempfile::tempdir().expect("temp directory");
        // A dataset's own `cayenne_file_path` is ignored under the flag: its data
        // goes to a supported location all the same, and a location that takes no
        // data is refused whether or not the dataset sets one.
        let local = url::Url::from_directory_path(directory.path().join("state"))
            .expect("state location URL")
            .to_string();
        for (location, explicit_path) in [
            (Some(local.as_str()), true),
            (Some("gs://bucket/state"), false),
            (Some("gs://bucket/state"), true),
        ] {
            let mut app = AppBuilder::new("test")
                .with_runtime_params(
                    [(CAYENNE_VNEXT_PARAM.to_string(), "enabled".to_string())]
                        .into_iter()
                        .collect(),
                )
                .build();
            app.runtime.state =
                location.map(|location| spicepod::component::runtime::RuntimeState {
                    location: location.to_string(),
                    params: None,
                });
            let mut params = std::collections::HashMap::from([(
                "cayenne_metadata_dir".to_string(),
                directory.path().to_string_lossy().into_owned(),
            )]);
            if explicit_path {
                params.insert("cayenne_file_path".to_string(), "/tmp/data".to_string());
            }
            let mut source = TestAccelerationSource::new("orders")
                .with_app(Arc::new(app))
                .with_acceleration(Acceleration {
                    engine: Engine::Cayenne,
                    mode: Mode::File,
                    refresh_mode: Some(RefreshMode::Append),
                    params,
                    ..Default::default()
                });
            if let Some(location) = location {
                let check = runtime_state_location::StateLocationCheck::new(location);
                check.pass(runtime_state_location::StateLocationRole::Writer);
                source = source.with_state_location_check(check);
            }
            let placement = CayenneAccelerator::new().location_placement(&source).await;
            if location == Some(local.as_str()) {
                assert!(
                    matches!(placement, Ok(LocationPlacement::New)),
                    "a supported location places the data: {placement:?}"
                );
                continue;
            }
            let error = placement.expect_err("refuse unplaced data");
            assert_eq!(
                error.to_string(),
                format!(
                    "Invalid Cayenne acceleration configuration: {}",
                    cayenne::metastore_layout::object_native_data_path_refusal("orders")
                ),
                "location {location:?}, cayenne_file_path set: {explicit_path}"
            );
        }
    }

    /// With `runtime.params.cayenne_vnext` enabled, a file-mode dataset that sets
    /// something its data in the state location does not support yet fails to load
    /// with a message naming the dataset, the setting, and both fixes.
    #[tokio::test]
    async fn a_setting_the_location_does_not_support_is_refused_with_both_fixes() {
        let accelerator = CayenneAccelerator::new();
        for (param, expected) in [
            (
                "cayenne_s3_zone_ids",
                "Failed to load dataset 'orders' (cayenne): `acceleration.params.cayenne_s3_zone_ids` is not supported yet with `runtime.params.cayenne_vnext` enabled. Remove `cayenne_s3_zone_ids` from the dataset, or set `runtime.params.cayenne_vnext: disabled`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
            ),
            (
                "cayenne_datalake_location",
                "Failed to load dataset 'orders' (cayenne): `acceleration.params.cayenne_datalake_location` is not supported yet with `runtime.params.cayenne_vnext` enabled. Remove `cayenne_datalake_location` from the dataset, or set `runtime.params.cayenne_vnext: disabled`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
            ),
        ] {
            let source = data_path_source("enabled", &[(param, "/tmp/elsewhere")]);
            let error = accelerator
                .metastore_type_for(&source, "/nonexistent/metadata")
                .await
                .expect_err("the setting is refused under the flag");
            assert_eq!(error.to_string(), expected, "param {param}");
        }
        let mut snapshot = data_path_source("enabled", &[]);
        snapshot.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Snapshot),
            ..Default::default()
        });
        let error = accelerator
            .metastore_type_for(&snapshot, "/nonexistent/metadata")
            .await
            .expect_err("`refresh_mode: snapshot` is refused under the flag");
        assert_eq!(
            error.to_string(),
            "Failed to load dataset 'orders' (cayenne): `acceleration.refresh_mode: snapshot` is not supported yet with `runtime.params.cayenne_vnext` enabled. Set `refresh_mode` to `full`, `append`, `changes`, or `caching`, or set `runtime.params.cayenne_vnext: disabled`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// With `runtime.params.cayenne_vnext` enabled, every refresh mode but `snapshot`
    /// is supported in the object-native metastore, and only a caching population
    /// is kept in this instance's own catalog rather than the shared location.
    #[test]
    fn caching_and_disabled_are_supported_under_the_flag() {
        for (mode, supported, local) in [
            (RefreshMode::Full, true, false),
            (RefreshMode::Append, true, false),
            (RefreshMode::Changes, true, false),
            (RefreshMode::Disabled, true, false),
            (RefreshMode::Caching, true, true),
            (RefreshMode::Snapshot, false, false),
        ] {
            let mut source = data_path_source("enabled", &[]);
            source.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode: Some(mode),
                ..Default::default()
            });
            assert_eq!(
                object_native_data_unsupported(&source).is_none(),
                supported,
                "refresh mode {mode:?}"
            );
            assert_eq!(
                metastore::caches_locally(&source),
                local,
                "refresh mode {mode:?}"
            );
            let location = object_native_location(&source).expect("location");
            let shared = effective_state_location(&source.app()).expect("shared location");
            if local {
                assert!(
                    location.location.ends_with("/.spice/data/.instance/"),
                    "a caching population is in this instance's directory, not '{}'",
                    location.location
                );
                assert_ne!(location.location, shared.location);
            } else {
                assert_eq!(location.location, shared.location, "refresh mode {mode:?}");
            }
        }
    }

    /// With `runtime.params.cayenne_vnext` off, an object-store data path fails to
    /// load, S3 Express included, while a local `cayenne_file_path` keeps working.
    #[test]
    fn an_object_store_data_path_is_refused_without_the_flag() {
        let accelerator = CayenneAccelerator::new();
        for (params, path) in [
            (
                vec![("cayenne_file_path", "s3://bucket/prefix")],
                Some("s3://bucket/prefix"),
            ),
            (
                vec![("cayenne_file_path", "s3://data--usw2-az1--x-s3/cayenne")],
                Some("s3://data--usw2-az1--x-s3/cayenne"),
            ),
            (vec![("cayenne_s3_zone_ids", "usw2-az1")], None),
            (
                vec![
                    ("cayenne_file_path", "/var/spice/data"),
                    ("cayenne_s3_zone_ids", "usw2-az1"),
                ],
                None,
            ),
        ] {
            let error = accelerator
                .cayenne_data_dir(&data_path_source("disabled", &params))
                .expect_err("an object-store data path is refused with the flag off");
            assert_eq!(
                error.to_string(),
                object_store_data_path_refusal("orders", path),
                "params {params:?}"
            );
        }
        assert_eq!(
            accelerator
                .cayenne_data_dir(&data_path_source(
                    "disabled",
                    &[("cayenne_file_path", "/var/spice/data/")]
                ))
                .expect("a local data path loads with the flag off"),
            "/var/spice/data/orders/"
        );
    }

    /// A file-mode dataset that sets `partition_by`, with `runtime.params.cayenne_vnext`
    /// set to `flag` and `runtime.state.location` set to `location`.
    fn partitioned_source(flag: &str, location: Option<&str>) -> TestAccelerationSource {
        partitioned_source_in(flag, location, None)
    }

    fn partitioned_source_in(
        flag: &str,
        location: Option<&str>,
        metadata_dir: Option<&str>,
    ) -> TestAccelerationSource {
        let mut app = AppBuilder::new("test-app")
            .with_runtime_params(
                [(CAYENNE_VNEXT_PARAM.to_string(), flag.to_string())]
                    .into_iter()
                    .collect(),
            )
            .build();
        app.runtime.state = location.map(|location| spicepod::component::runtime::RuntimeState {
            location: location.to_string(),
            params: None,
        });
        TestAccelerationSource::new("orders")
            .with_app(Arc::new(app))
            .with_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                partition_by: vec![spicepod::partitioning::PartitionedBy {
                    name: "bucket".to_string(),
                    expression: "bucket(4, id)".to_string(),
                }],
                params: metadata_dir
                    .map(|dir| ("cayenne_metadata_dir".to_string(), dir.to_string()))
                    .into_iter()
                    .collect(),
                ..Default::default()
            })
    }

    fn in_cluster_role(role: runtime_component::ClusterRole) -> CayenneAccelerator {
        CayenneAccelerator::from_runtime_config(&data_accelerator_api::CayenneRuntimeConfig {
            cluster_role: Some(role),
            ..data_accelerator_api::CayenneRuntimeConfig::default()
        })
    }

    /// With `runtime.params.cayenne_vnext` enabled outside a cluster, a file-mode
    /// dataset that sets `partition_by` passes the checks `init` runs first: its
    /// table tags each data file with its key in the object-native metastore. In a
    /// cluster on an object-store state location, the executors share it there.
    #[tokio::test]
    async fn partition_by_loads_under_the_flag() {
        let source = partitioned_source("enabled", Some("s3://bucket/state/"));
        CayenneAccelerator::new()
            .validate_init(&source)
            .await
            .expect("partition_by loads under the flag");

        let executor = in_cluster_role(runtime_component::ClusterRole::Executor);
        executor
            .validate_init(&source)
            .await
            .expect("a cluster executor loads it");
        assert!(
            executor.executors_share(&source),
            "a cluster's executors share it through an object-store state location"
        );

        // The scheduler decides the same from the configuration, and opens
        // nothing in the state location (the bucket here does not exist).
        let scheduler = in_cluster_role(runtime_component::ClusterRole::Scheduler);
        assert!(scheduler.executors_share(&source));
        assert_eq!(
            scheduler
                .metastore_type_for(&source, "/nonexistent/metadata")
                .await
                .expect("a cluster scheduler opens nothing in the state location"),
            crate::metastore::Metastore::Sqlite
        );

        // Outside a cluster, and with the flag off, there are no executors.
        assert!(!CayenneAccelerator::new().executors_share(&source));
        assert!(
            !executor.executors_share(&partitioned_source("disabled", Some("s3://bucket/state/")))
        );
    }

    /// A `file://` state location, set or the default, can be a different disk on
    /// each node of a cluster, so its executors do not share a partitioned dataset
    /// there: each node keeps it on SQLite, in a child table per key, while an
    /// instance outside a cluster keeps it in the object-native metastore. A node
    /// whose metastore directory shows it opened the object-native catalog before
    /// decides the same without waiting for a state-location check it never runs.
    #[tokio::test]
    async fn a_cluster_on_a_local_state_location_keeps_partitioned_datasets_on_sqlite() {
        let metadata = tempfile::tempdir().expect("metadata directory");
        let metadata = metadata.path().to_str().expect("UTF-8 path");
        let opened = tempfile::tempdir().expect("metastore directory");
        std::fs::create_dir(opened.path().join("object_native")).expect("object-native marker");
        let opened = opened.path().to_str().expect("UTF-8 path");
        let state_dir = tempfile::tempdir().expect("state directory");
        let state = format!("file://{}/", state_dir.path().to_str().expect("UTF-8 path"));
        for (location, metadata_dir) in [
            (Some(state.as_str()), None),
            (None, None),
            (Some(state.as_str()), Some(opened)),
            (None, Some(opened)),
        ] {
            let source = partitioned_source_in("enabled", location, metadata_dir);
            for role in [
                runtime_component::ClusterRole::Executor,
                runtime_component::ClusterRole::Scheduler,
            ] {
                let node = in_cluster_role(role.clone());
                assert!(!node.executors_share(&source), "{role:?} at {location:?}");
                node.validate_init(&source)
                    .await
                    .expect("a cluster node loads it");
                assert_eq!(
                    node.metastore_type_for(&source, metadata)
                        .await
                        .expect("a cluster node keeps it on SQLite"),
                    crate::metastore::Metastore::Sqlite,
                    "{role:?} at {location:?}, metastore directory {metadata_dir:?}"
                );
            }
        }
    }

    /// Under `runtime.params.cayenne_vnext`, a standard S3 data path is accepted so
    /// the object-store path can be tested on S3-compatible stores.
    #[test]
    fn a_standard_s3_data_path_is_accepted_under_the_flag() {
        assert_eq!(
            CayenneAccelerator::new()
                .cayenne_data_dir(&data_path_source(
                    "enabled",
                    &[("cayenne_file_path", "s3://bucket/prefix/")]
                ))
                .expect("a standard S3 data path loads under the flag"),
            "s3://bucket/prefix/orders/"
        );
    }

    #[tokio::test]
    async fn test_cayenne_multi_zone_primary_path_generation() {
        let app = AppBuilder::new("test-app")
            .with_runtime_params(
                [(CAYENNE_VNEXT_PARAM.to_string(), "enabled".to_string())]
                    .into_iter()
                    .collect(),
            )
            .build();

        let mut dataset = TestAccelerationSource::new("orders.dataset").with_app(app);

        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [(
                "cayenne_s3_zone_ids".to_string(),
                "usw2-az1,usw2-az2".to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let accelerator = CayenneAccelerator::new();
        let primary_data_dir = accelerator
            .resolve_storage_config(&dataset)
            .expect("Expected primary multi-zone path");

        assert!(
            primary_data_dir.starts_with("s3://spice-test-app-orders-dataset--usw2-az1--x-s3/"),
            "Expected first zone to be primary path, got: {primary_data_dir}"
        );
        assert!(primary_data_dir.ends_with("/orders_dataset/"));
    }

    #[test]
    fn test_transform_schema_for_vortex_preserves_http_response_headers_map() {
        let schema = Schema::new(vec![
            Field::new("response_status", DataType::UInt16, false),
            http_response_headers_field(),
        ]);

        let transformed = transform_schema_for_vortex(&schema, UnsupportedTypeAction::Error)
            .expect("HTTP response headers map should be supported by Cayenne/Vortex");

        assert_eq!(transformed, schema);
    }

    #[test]
    fn test_transform_schema_for_vortex_only_flags_truly_unsupported_types() {
        let schema = Schema::new(vec![
            http_response_headers_field(),
            Field::new(
                "duration_col",
                DataType::Duration(TimeUnit::Millisecond),
                true,
            ),
        ]);

        let error = transform_schema_for_vortex(&schema, UnsupportedTypeAction::Error)
            .expect_err("duration should remain unsupported in error mode");

        match error {
            Error::UnsupportedDataTypes { details } => {
                assert!(
                    details.contains("duration_col"),
                    "expected duration column in unsupported type error, got: {details}"
                );
                assert!(
                    !details.contains("response_headers"),
                    "response_headers map should not be reported as unsupported: {details}"
                );
            }
            other => panic!("expected UnsupportedDataTypes error, got: {other}"),
        }
    }

    #[test]
    fn test_resolve_metadata_dir_with_explicit_metadata_dir() {
        let acceleration = Acceleration {
            params: [(
                "cayenne_metadata_dir".to_string(),
                "/custom/metadata".to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        assert_eq!(
            CayenneAccelerator::resolve_metadata_dir(Some(&acceleration)),
            "/custom/metadata"
        );
    }

    #[test]
    fn test_resolve_metadata_dir_with_local_file_path() {
        let acceleration = Acceleration {
            params: [(
                "cayenne_file_path".to_string(),
                "/persistent/data".to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        assert_eq!(
            CayenneAccelerator::resolve_metadata_dir(Some(&acceleration)),
            "/persistent/data/metadata"
        );
    }

    #[test]
    fn test_resolve_metadata_dir_excludes_s3_path() {
        let acceleration = Acceleration {
            params: [(
                "cayenne_file_path".to_string(),
                "s3://bucket--usw2-az1--x-s3/data".to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        // Should fall back to default, not use S3 path
        let result = CayenneAccelerator::resolve_metadata_dir(Some(&acceleration));
        assert!(result.ends_with("/metadata"));
        assert!(!result.starts_with("s3://"));
    }

    #[test]
    fn test_resolve_metadata_dir_explicit_overrides_file_path() {
        // When both are set, cayenne_metadata_dir takes priority
        let acceleration = Acceleration {
            params: [
                (
                    "cayenne_metadata_dir".to_string(),
                    "/explicit/metadata".to_string(),
                ),
                (
                    "cayenne_file_path".to_string(),
                    "/persistent/data".to_string(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        assert_eq!(
            CayenneAccelerator::resolve_metadata_dir(Some(&acceleration)),
            "/explicit/metadata"
        );
    }

    #[test]
    fn test_resolve_metadata_dir_default() {
        // No acceleration - uses default
        let result = CayenneAccelerator::resolve_metadata_dir(None);
        assert!(
            result.ends_with(".spice/data/metadata"),
            "Expected path to end with '.spice/data/metadata', got: {result}"
        );

        // Empty acceleration params - uses default
        let acceleration = Acceleration::default();
        let result = CayenneAccelerator::resolve_metadata_dir(Some(&acceleration));
        assert!(
            result.ends_with(".spice/data/metadata"),
            "Expected path to end with '.spice/data/metadata', got: {result}"
        );
    }

    /// The stock defaults collide with no operator error at all: a dataset literally
    /// named `metadata` resolves its data directory onto the shared metastore
    /// directory, so recreating it unlinks the catalog for every other Cayenne dataset
    /// in the instance. Regression test for #13055 / #13068.
    #[tokio::test]
    async fn overlap_detects_the_default_collision_for_a_dataset_named_metadata() {
        let metastore = CayenneAccelerator::resolve_metadata_dir(None);

        let colliding = CayenneAccelerator::resolve_default_data_path("metadata");
        assert!(
            overlapping_metastore_dir(&colliding, &metastore)
                .await
                .expect("the test paths resolve")
                .is_some(),
            "a dataset named `metadata` puts its data directory on top of the metastore: \
             data={colliding} metastore={metastore}"
        );

        let ordinary = CayenneAccelerator::resolve_default_data_path("orders");
        assert!(
            overlapping_metastore_dir(&ordinary, &metastore)
                .await
                .expect("the test paths resolve")
                .is_none(),
            "an ordinary dataset name is disjoint from the metastore: \
             data={ordinary} metastore={metastore}"
        );
    }

    /// The containment test compares path *components*: `…/data/meta` must not be
    /// read as containing `…/data/metadata` just because it is a string prefix.
    #[tokio::test]
    async fn overlap_ignores_a_sibling_directory_sharing_a_name_prefix() {
        let base = tempfile::tempdir().expect("temp dir");
        let data = base.path().join("meta");
        let metastore = base.path().join("metadata");

        assert!(
            overlapping_metastore_dir(&data.to_string_lossy(), &metastore.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .is_none(),
            "`meta` and `metadata` are siblings, not nested"
        );
    }

    /// An explicit `cayenne_metadata_dir` may legally point anywhere, including
    /// beneath a dataset's data directory — where the recreate deletes it.
    #[tokio::test]
    async fn overlap_detects_an_explicit_metadata_dir_nested_under_the_data_dir() {
        let base = tempfile::tempdir().expect("temp dir");
        let data = base.path().join("orders");

        let nested = data.join("catalog");
        assert!(
            overlapping_metastore_dir(&data.to_string_lossy(), &nested.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .is_some(),
            "a metadata dir beneath the data dir is deleted with it"
        );

        let outside = base.path().join("catalog");
        assert!(
            overlapping_metastore_dir(&data.to_string_lossy(), &outside.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .is_none(),
            "a metadata dir outside the data dir survives the recreate"
        );
    }

    /// Neither `..` nor a symlinked ancestor may hide an overlap — a purely lexical
    /// comparison misses both, and `remove_dir_all` follows neither before deleting.
    #[tokio::test]
    async fn overlap_resolves_dot_dot_and_symlinks_before_comparing() {
        let base = tempfile::tempdir().expect("temp dir");
        let data = base.path().join("orders");
        std::fs::create_dir_all(&data).expect("data dir");
        // The guard reports resolved paths: on macOS the temp dir sits under `/var`, a
        // symlink to `/private/var`, so compare against the canonical data directory.
        let resolved_data = std::fs::canonicalize(&data).expect("canonical data dir");

        let traversed = data.join("sibling").join("..").join("catalog");
        assert_eq!(
            overlapping_metastore_dir(&data.to_string_lossy(), &traversed.to_string_lossy())
                .await
                .expect("the test paths resolve"),
            Some((resolved_data.clone(), resolved_data.join("catalog"))),
            "`orders/sibling/../catalog` is `orders/catalog`, which the delete takes"
        );

        // A symlink to the data directory resolves onto it, so a metadata dir reached
        // through the link is inside the tree the delete walks.
        #[cfg(unix)]
        {
            let link = base.path().join("link-to-orders");
            std::os::unix::fs::symlink(&data, &link).expect("symlink");
            let through_link = link.join("catalog");
            assert_eq!(
                overlapping_metastore_dir(&data.to_string_lossy(), &through_link.to_string_lossy())
                    .await
                    .expect("the test paths resolve"),
                Some((resolved_data.clone(), resolved_data.join("catalog"))),
                "a metadata dir reached through a symlink to the data dir is still inside it"
            );
        }
    }

    /// `..` names the parent of what the preceding component *resolves to*. With
    /// `link -> {base}/data/subdir`, `link/../catalog` is `{base}/data/catalog` — inside
    /// the data directory — but collapsing `..` before resolving `link` yields
    /// `{base}/catalog` and lets the delete through. Raised by Copilot on #13101.
    #[cfg(unix)]
    #[tokio::test]
    async fn overlap_applies_dot_dot_after_the_symlink_that_precedes_it() {
        let base = tempfile::tempdir().expect("temp dir");
        let data = base.path().join("data");
        std::fs::create_dir_all(data.join("subdir")).expect("data subdir");

        let link = base.path().join("link");
        std::os::unix::fs::symlink(data.join("subdir"), &link).expect("symlink");

        let through_link = link.join("..").join("catalog");
        // `data/subdir/../catalog` and not `data/subdir/catalog`: the `..` must pop the
        // component the link resolved to. Canonical, because macOS's `/var` temp dir is
        // itself a symlink to `/private/var`.
        let resolved_data = std::fs::canonicalize(&data).expect("canonical data dir");
        assert_eq!(
            overlapping_metastore_dir(&data.to_string_lossy(), &through_link.to_string_lossy())
                .await
                .expect("the test paths resolve"),
            Some((resolved_data.clone(), resolved_data.join("catalog"))),
            "`link/../catalog` resolves inside the data dir once `link` is followed first"
        );
    }

    /// `remove_dir_all` unlinks the directory entry it walks onto rather than following
    /// it, so a metastore directory whose own last component is a symlink out of the
    /// tree still loses its link — the catalog file survives with nothing naming it.
    /// Raised by Copilot on #13101.
    #[cfg(unix)]
    #[tokio::test]
    async fn overlap_detects_a_metastore_entry_symlinked_out_of_the_data_dir() {
        let base = tempfile::tempdir().expect("temp dir");
        let data = base.path().join("orders");
        std::fs::create_dir_all(&data).expect("data dir");

        // The catalog's contents live outside the data directory, but the name that
        // reaches them is inside it.
        let real_metastore = base.path().join("real-metastore");
        std::fs::create_dir_all(&real_metastore).expect("metastore dir");
        let entry = data.join("catalog");
        std::os::unix::fs::symlink(&real_metastore, &entry).expect("symlink");

        // Compare against the *returned* data path: on macOS the temp dir sits under
        // `/var`, a symlink to `/private/var`, so the path the test built is not the one
        // the guard resolves to.
        let (resolved_data, reached) =
            overlapping_metastore_dir(&data.to_string_lossy(), &entry.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .expect("the entry inside the data dir is unlinked by the delete");
        assert!(
            reached.starts_with(&resolved_data),
            "the error must name the entry the delete removes, not its target: {reached:?}"
        );
        assert!(
            !reached.starts_with(&real_metastore),
            "the target lies outside the data dir; naming it would read as a false positive"
        );
    }

    /// Object-store data paths cannot contain the metastore — `SQLite` only runs
    /// on a local filesystem — so the guard must not reject an S3 configuration.
    #[tokio::test]
    async fn overlap_never_fires_for_an_object_store_data_path() {
        assert!(
            overlapping_metastore_dir("s3://bucket/orders/", "/var/spice/metadata")
                .await
                .expect("the test paths resolve")
                .is_none(),
            "an S3 data path is disjoint from any local metastore"
        );
    }

    /// `Ok(None)` is what waves a recursive delete through, so it must mean "object
    /// store" and nothing else — never "could not work out where this path is". Every
    /// local spelling, including a relative one and a `file://` URI, resolves to a path
    /// the overlap check can compare. Raised by Copilot on #13101.
    #[test]
    fn only_an_object_store_scheme_reaches_the_delete_exemption() {
        let cwd = std::env::current_dir().expect("a working directory");

        assert_eq!(
            absolute_data_dir("relative/orders").expect("a relative path resolves"),
            Some(cwd.join("relative/orders")),
            "a relative local path is placed against the working directory, not exempted"
        );
        assert_eq!(
            absolute_data_dir("/var/spice/orders").expect("an absolute path resolves"),
            Some(PathBuf::from("/var/spice/orders"))
        );
        assert_eq!(
            absolute_data_dir("file:///var/spice/orders").expect("a `file://` URI resolves"),
            Some(PathBuf::from("/var/spice/orders")),
            "a `file://` URI names a local directory, so it must be compared, not exempted"
        );
        assert_eq!(
            absolute_data_dir("s3://bucket/orders/").expect("an object store is not a failure"),
            None,
            "only an object-store scheme may skip the overlap check"
        );
    }

    /// `ensure_directory` is the `create_external_table` mkdir. Creating a missing
    /// local path, repeating that create, and leaving an `s3://` URL untouched are
    /// the three cases that path handles — and must not block a Tokio worker.
    #[tokio::test]
    async fn ensure_directory_creates_a_missing_local_path_and_skips_object_stores() {
        let base = tempfile::tempdir().expect("temp dir");
        let dir = base.path().join("vortex").join("nested");

        assert!(
            !path_exists(&dir).await,
            "the test directory must start absent"
        );

        let created = CayenneAccelerator::ensure_directory(&dir.to_string_lossy())
            .await
            .expect("create a missing local directory");
        assert_eq!(created, dir);
        assert!(dir.is_dir(), "ensure_directory must create the local path");

        CayenneAccelerator::ensure_directory(&dir.to_string_lossy())
            .await
            .expect("creating an existing directory is a no-op");

        let s3 = CayenneAccelerator::ensure_directory("s3://bucket/prefix")
            .await
            .expect("object-store URLs are not created on disk");
        assert_eq!(s3, PathBuf::from("s3://bucket/prefix"));
    }

    #[tokio::test]
    async fn path_exists_matches_std_path_exists() {
        let base = tempfile::tempdir().expect("temp dir");
        let present = base.path().join("present");
        std::fs::create_dir_all(&present).expect("present dir");
        let missing = base.path().join("missing");

        assert_eq!(path_exists(&present).await, present.exists());
        assert_eq!(path_exists(&missing).await, missing.exists());
    }

    #[tokio::test]
    async fn snapshot_bootstrap_checks_the_table_in_a_shared_catalog() {
        use runtime_acceleration::snapshot::SnapshotBehavior;
        use runtime_secrets::Secrets;
        use spicepod::component::snapshot::Snapshots;
        use tokio::sync::RwLock;

        let temp = tempfile::tempdir().expect("temporary directory");
        let metadata_dir = temp.path().join("metadata");
        let data_dir = temp.path().join("orders");
        let snapshots_dir = temp.path().join("snapshots");
        std::fs::create_dir_all(&snapshots_dir).expect("snapshot directory");
        let accelerator = CayenneAccelerator::new();
        let probe = TestAccelerationSource::new("orders");
        let catalog = accelerator
            .get_or_create_catalog(&metadata_dir.to_string_lossy(), Metastore::Sqlite, &probe)
            .await
            .expect("shared catalog")
            .catalog;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        catalog
            .create_table(cayenne::metadata::CreateTableOptions {
                table_name: "orders".to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: data_dir.to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("existing local orders table");
        let secrets = Arc::new(RwLock::new(Secrets::new()));
        let acceleration = Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Snapshot),
            params: HashMap::from([
                (
                    "cayenne_file_path".to_string(),
                    data_dir.to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]),
            snapshot_behavior: SnapshotBehavior::BootstrapOnly(
                Arc::new(Snapshots {
                    enabled: true,
                    location: Some(format!("file://{}/", snapshots_dir.display())),
                    ..Default::default()
                }),
                Arc::downgrade(&secrets),
                tokio::runtime::Handle::current(),
            ),
            ..Default::default()
        };
        let orders = TestAccelerationSource::new("orders").with_acceleration(acceleration.clone());
        assert_eq!(
            accelerator.init(&orders).await.expect("open local table"),
            BootstrapStatus::None
        );
        let customers = TestAccelerationSource::new("customers").with_acceleration(acceleration);
        assert!(
            matches!(
                accelerator
                    .init(&customers)
                    .await
                    .expect("prepare missing table"),
                BootstrapStatus::Pending { .. }
            ),
            "an existing shared catalog must not suppress bootstrap of a missing table"
        );
    }

    /// A copy restored from a snapshot shares its writer's datalake prefix, and each
    /// instance's cleanup deletes the other's files, so a dataset with a datalake tier
    /// loads from its source instead.
    #[tokio::test]
    async fn snapshot_bootstrap_skips_a_dataset_with_a_datalake_tier() {
        use runtime_acceleration::snapshot::SnapshotBehavior;
        use runtime_secrets::Secrets;
        use spicepod::component::snapshot::Snapshots;
        use tokio::sync::RwLock;

        let temp = tempfile::tempdir().expect("temporary directory");
        let metadata_dir = temp.path().join("metadata");
        let data_dir = temp.path().join("orders");
        let snapshots_dir = temp.path().join("snapshots");
        std::fs::create_dir_all(&snapshots_dir).expect("snapshot directory");
        let secrets = Arc::new(RwLock::new(Secrets::new()));
        let acceleration = Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Snapshot),
            params: HashMap::from([
                (
                    "cayenne_file_path".to_string(),
                    data_dir.to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_datalake_location".to_string(),
                    "s3://lake/orders".to_string(),
                ),
            ]),
            snapshot_behavior: SnapshotBehavior::BootstrapOnly(
                Arc::new(Snapshots {
                    enabled: true,
                    location: Some(format!("file://{}/", snapshots_dir.display())),
                    ..Default::default()
                }),
                Arc::downgrade(&secrets),
                tokio::runtime::Handle::current(),
            ),
            ..Default::default()
        };
        let orders = TestAccelerationSource::new("orders").with_acceleration(acceleration);
        assert_eq!(
            CayenneAccelerator::new()
                .init(&orders)
                .await
                .expect("prepare missing table"),
            BootstrapStatus::None,
            "a dataset with a datalake tier must not be restored from a snapshot"
        );
    }

    /// A Cayenne table in its own temp dir, as the provider a reload replaces.
    async fn cayenne_table(name: &str) -> (Arc<dyn TableProvider>, tempfile::TempDir) {
        use cayenne::{CayenneTableProviderBuilder, metadata::CreateTableOptions};
        let tmp = tempfile::tempdir().expect("temp dir");
        let metadata_dir = tmp.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let catalog = Arc::new(
            cayenne::CayenneCatalog::new(format!("sqlite://{}/cayenne.db", metadata_dir.display()))
                .expect("catalog"),
        ) as Arc<dyn cayenne::MetadataCatalog>;
        catalog.init().await.expect("catalog initialized");
        let provider = CayenneTableProviderBuilder::new(
            catalog,
            datafusion::prelude::SessionContext::new().runtime_env(),
        )
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            primary_key: vec![],
            on_conflict: None,
            base_path: tmp.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: cayenne::metadata::VortexConfig::default(),
        })
        .await
        .expect("table created");
        (Arc::new(provider), tmp)
    }

    /// The refresh runner drops an in-flight reload when another request
    /// arrives. A reload dropped after it parked the replaced provider's pins
    /// but before the factory took them must leave nothing for a later create
    /// to inherit.
    #[tokio::test]
    async fn a_dropped_reload_leaves_no_pins_to_inherit() {
        let accelerator = CayenneAccelerator::new();
        let source = TestAccelerationSource::new("ds");
        let (previous, _tmp) = cayenne_table("ds").await;
        let never_creates: data_accelerator_api::ReloadProviderFactory =
            Arc::new(|| Box::pin(std::future::pending()));

        let mut reload =
            Box::pin(accelerator.reload_from_snapshot(&source, previous, never_creates));
        // Poll until the pins are parked and the factory is pending.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            assert!(
                futures::poll!(reload.as_mut()).is_pending(),
                "the factory never completes"
            );
            if accelerator
                .inherited_snapshot_dir_pins
                .lock()
                .contains_key(&datafusion::common::TableReference::bare("ds"))
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the pins are never parked"
            );
            tokio::task::yield_now().await;
        }
        drop(reload);
        assert!(
            accelerator.inherited_snapshot_dir_pins.lock().is_empty(),
            "a dropped reload clears its hand-off entry"
        );
    }

    /// A completed reload hands the replaced provider's pins to the provider the
    /// factory creates, and leaves nothing behind.
    #[tokio::test]
    async fn a_completed_reload_hands_the_pins_over_and_clears_the_slot() {
        let accelerator = Arc::new(CayenneAccelerator::new());
        let source = TestAccelerationSource::new("ds");
        let (previous, _tmp) = cayenne_table("ds").await;
        let previous_pins =
            find_concrete::<cayenne::CayenneTableProvider>(previous.as_ref(), LayerWalk::Write)
                .expect("a Cayenne provider")
                .snapshot_dir_pins();

        // The factory takes the parked pins, as `create_cayenne_table_provider` does.
        let taken: Arc<parking_lot::Mutex<Option<cayenne::SnapshotDirPins>>> = Arc::default();
        let factory_accelerator = Arc::clone(&accelerator);
        let factory_taken = Arc::clone(&taken);
        let factory: data_accelerator_api::ReloadProviderFactory = Arc::new(move || {
            let accelerator = Arc::clone(&factory_accelerator);
            let taken = Arc::clone(&factory_taken);
            Box::pin(async move {
                *taken.lock() = accelerator
                    .inherited_snapshot_dir_pins
                    .lock()
                    .remove(&datafusion::common::TableReference::bare("ds"));
                let (replacement, tmp) = cayenne_table("ds").await;
                std::mem::forget(tmp);
                Ok(replacement)
            })
        });
        accelerator
            .reload_from_snapshot(&source, previous, factory)
            .await
            .expect("the reload completes");
        assert!(
            taken
                .lock()
                .as_ref()
                .is_some_and(|pins| pins.is_shared_with(&previous_pins)),
            "the factory received the replaced provider's pins"
        );
        assert!(
            accelerator.inherited_snapshot_dir_pins.lock().is_empty(),
            "a completed reload clears its hand-off entry"
        );
    }

    /// `mode: file_create` must refuse the configuration at open time, before the
    /// recreate reaches `remove_dir_all`. Regression test for #13055 / #13068.
    #[tokio::test]
    async fn init_refuses_a_file_create_recreate_that_would_delete_the_metastore() {
        let app = Arc::new(AppBuilder::new("test").build());

        // Named `metadata`, so the default data path resolves onto the default
        // metastore directory with no explicit parameter involved.
        let mut dataset = TestAccelerationSource::new("metadata").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileCreate,
            ..Default::default()
        });

        let err = CayenneAccelerator::new()
            .init(&dataset)
            .await
            .expect_err("init must refuse a data directory that contains the metastore");

        let message = err.to_string();
        assert!(
            message.contains("contains the Cayenne metastore directory"),
            "the error must name the overlap; got: {message}"
        );
        assert!(
            message.contains("metadata"),
            "the error must name the dataset and both resolved paths; got: {message}"
        );
    }

    /// The `file_update` schema rebuild reaches `remove_dir_all` without going through
    /// `init`, so it needs its own guard — and must leave the metastore on disk.
    /// Regression test for #13055 / #13068.
    #[tokio::test]
    async fn drop_table_leaves_a_metastore_nested_in_the_data_directory_intact() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        // `cayenne_file_path` puts the data directory at `{base}/orders/`; the
        // metastore is configured inside it.
        let data_dir = base.path().join("orders");
        let metadata_dir = data_dir.join("catalog");
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    base.path().to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog_file = metadata_dir.join("cayenne.db");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");

        let err = CayenneAccelerator::new()
            .drop_table("orders", &dataset)
            .await
            .expect_err("drop_table must refuse to delete a data directory holding the metastore");
        assert!(
            err.to_string()
                .contains("contains the Cayenne metastore directory"),
            "the error must name the overlap; got: {err}"
        );
        assert!(
            catalog_file.exists(),
            "the metastore must survive the refused rebuild"
        );
    }

    /// `sales.orders` and `sales_orders` keep their files in one data directory. Recreating
    /// either one's acceleration must leave the other's files, and remove its own.
    #[tokio::test]
    async fn a_teardown_keeps_the_files_of_a_dataset_sharing_the_data_directory() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        let data_dir = base.path().join("sales_orders");
        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");

        for (mode, name, neighbor) in [
            (Mode::FileUpdate, "sales_orders", "sales.orders"),
            (Mode::FileUpdate, "sales.orders", "sales_orders"),
            (Mode::FileCreate, "sales_orders", "sales.orders"),
        ] {
            let mut files = vec![];
            for table_name in [name, neighbor] {
                catalog.drop_table(table_name).await.expect("clear");
                let table_id = catalog
                    .create_table(CreateTableOptions {
                        table_name: table_name.to_string(),
                        schema: Arc::new(Schema::new(vec![Field::new(
                            "id",
                            DataType::Int64,
                            false,
                        )])),
                        primary_key: vec![],
                        on_conflict: None,
                        base_path: data_dir.to_string_lossy().into_owned(),
                        partition_column: None,
                        vortex_config: cayenne::metadata::VortexConfig::default(),
                    })
                    .await
                    .expect("create the table");
                let file = data_dir.join(&table_id).join("data.vortex");
                std::fs::create_dir_all(file.parent().expect("parent")).expect("table dir");
                std::fs::write(&file, b"rows").expect("data file");
                // As an append to its partitions that was interrupted leaves it.
                let journal = cayenne::PartitionedWal::new(
                    table_id.clone(),
                    data_dir.to_string_lossy(),
                    vec![cayenne::PartitionedWalEntry {
                        table_id,
                        target_snapshot_id: None,
                        overlay: false,
                        staging_wal_path: None,
                    }],
                )
                .write_to(&data_dir)
                .await
                .expect("journal");
                files.push([file, journal]);
            }

            let mut dataset = TestAccelerationSource::new(name)
                .with_app(Arc::new(AppBuilder::new("test").build()));
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode,
                params: [
                    (
                        "cayenne_file_path".to_string(),
                        base.path().to_string_lossy().into_owned(),
                    ),
                    (
                        "cayenne_metadata_dir".to_string(),
                        metadata_dir.to_string_lossy().into_owned(),
                    ),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            });

            let accelerator = CayenneAccelerator::new();
            if mode == Mode::FileCreate {
                accelerator.init(&dataset).await.expect("recreate");
            } else {
                accelerator
                    .drop_table(name, &dataset)
                    .await
                    .expect("drop the table");
            }

            for file in &files[0] {
                assert!(
                    !file.exists(),
                    "{mode:?}: '{name}' must lose {}",
                    file.display()
                );
            }
            for file in &files[1] {
                assert!(
                    file.exists(),
                    "{mode:?}: '{neighbor}' must keep {}",
                    file.display()
                );
            }
            assert!(
                catalog.get_table(neighbor).await.is_ok(),
                "{mode:?}: '{neighbor}' must stay in the catalog"
            );
        }
    }

    /// With its record unreadable, which files in the shared directory belong to a table is
    /// not known, so recreating it fails and drops nothing.
    #[tokio::test]
    async fn a_recreate_of_an_unreadable_table_sharing_its_directory_is_refused() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        let catalog_file = metadata_dir.join("cayenne.db");
        let data_dir = base.path().join("sales_orders");
        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog =
            CayenneCatalog::new(format!("sqlite://{}", catalog_file.display())).expect("catalog");
        catalog.init().await.expect("init catalog");
        let mut files = vec![];
        for table_name in ["sales_orders", "sales.orders"] {
            let table_id = catalog
                .create_table(CreateTableOptions {
                    table_name: table_name.to_string(),
                    schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: data_dir.to_string_lossy().into_owned(),
                    partition_column: None,
                    vortex_config: cayenne::metadata::VortexConfig::default(),
                })
                .await
                .expect("create the table");
            let file = data_dir.join(&table_id).join("data.vortex");
            std::fs::create_dir_all(file.parent().expect("parent")).expect("table dir");
            std::fs::write(&file, b"rows").expect("data file");
            files.push(file);
        }
        drop(catalog);
        let metastore = rusqlite::Connection::open(&catalog_file).expect("open the metastore");
        let garbled = metastore
            .execute(
                "UPDATE cayenne_table SET schema_json = '!' WHERE table_name = 'sales_orders'",
                [],
            )
            .expect("garble the stored schema");
        assert_eq!(garbled, 1, "the stored table's row must be garbled");

        let mut dataset = TestAccelerationSource::new("sales_orders");
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileCreate,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    base.path().to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });
        CayenneAccelerator::new()
            .init(&dataset)
            .await
            .map(|_| ())
            .expect_err("the recreate must fail");

        for file in &files {
            assert!(file.exists(), "{} must be kept", file.display());
        }
        let rows: i64 = metastore
            .query_row("SELECT count(*) FROM cayenne_table", [], |row| row.get(0))
            .expect("count the tables");
        assert_eq!(rows, 2, "both tables must stay in the metastore");
    }

    /// A second accelerator in the process keeps its files in a directory with a suffix
    /// ([`CayenneAccelerator::isolate_local_dir`]), which its tables share all the same.
    #[tokio::test]
    async fn a_table_sharing_an_isolated_directory_is_found() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let base = tempfile::tempdir().expect("temp dir");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            base.path().join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");
        let dir = |name: &str| format!("{}/{name}/", base.path().display());
        for (table_name, folder) in [
            ("sales.orders", "sales_orders-instance-7"),
            ("sales.items", "sales_items"),
        ] {
            catalog
                .create_table(CreateTableOptions {
                    table_name: table_name.to_string(),
                    schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: dir(folder),
                    partition_column: None,
                    vortex_config: cayenne::metadata::VortexConfig::default(),
                })
                .await
                .expect("create the table");
        }
        for (table_name, folder, found) in [
            ("sales_orders", "sales_orders-instance-7", true),
            ("sales_orders", "sales_orders", false),
            ("sales.orders", "sales_orders-instance-7", false),
            ("sales/items", "sales_items", true),
        ] {
            assert_eq!(
                holds_another_table(&catalog, table_name, &dir(folder))
                    .await
                    .expect("read the catalog"),
                found,
                "'{table_name}' in {folder}"
            );
        }
    }

    /// A directory is lost with the one removed when it is inside it, or when the path that
    /// names it leads through a link inside it; a longer name beside it is not inside.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_removal_reaches_what_is_inside_or_linked_from_the_directory() {
        let base = tempfile::tempdir().expect("temp dir");
        let path = |relative: &str| base.path().join(relative).to_string_lossy().into_owned();
        for dir in ["a/inner", "ab", "elsewhere"] {
            std::fs::create_dir_all(path(dir)).expect("dir");
        }
        std::os::unix::fs::symlink(path("elsewhere"), path("a/link")).expect("link");
        std::os::unix::fs::symlink(path("a"), path("alias")).expect("alias");
        let removed = directory_forms(&path("a/")).await.expect("forms");
        for (inner, reached) in [
            ("a", true),
            ("A", true),
            ("a/inner/", true),
            ("a/absent", true),
            ("a/link/orders", true),
            ("alias/inner", true),
            ("ab", false),
            ("elsewhere", false),
        ] {
            let inner_forms = directory_forms(&path(inner)).await.expect("forms");
            assert_eq!(removal_reaches(&removed, &inner_forms), reached, "{inner}");
        }
        let object_store = directory_forms("s3://bucket/a").await.expect("forms");
        assert!(!removal_reaches(&removed, &object_store));
    }

    /// A dataset configured to use the data directory keeps its files there even when the
    /// catalog being torn down does not hold it, as when its rows are in the other
    /// metastore. The same dataset with its acceleration off reserves nothing.
    #[tokio::test]
    async fn a_teardown_keeps_a_data_directory_configured_for_another_dataset() {
        let base = tempfile::tempdir().expect("temp dir");
        let params: HashMap<String, String> = [
            (
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            ),
            (
                "cayenne_metadata_dir".to_string(),
                base.path().join("metadata").to_string_lossy().into_owned(),
            ),
        ]
        .into_iter()
        .collect();
        for enabled in [true, false] {
            let mut other =
                spicepod::component::dataset::Dataset::new("file:b.csv", "sales.orders");
            other.acceleration = Some(spicepod::acceleration::Acceleration {
                enabled,
                params: Some(spicepod::param::Params::from_string_map(params.clone())),
                ..Default::default()
            });
            let mut dataset = TestAccelerationSource::new("sales_orders").with_app(Arc::new(
                AppBuilder::new("test").with_dataset(other).build(),
            ));
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::FileUpdate,
                params: params.clone().into_iter().collect(),
                ..Default::default()
            });
            let file = base.path().join("sales_orders/t/data.vortex");
            std::fs::create_dir_all(file.parent().expect("parent")).expect("table dir");
            std::fs::write(&file, b"rows").expect("data file");

            CayenneAccelerator::new()
                .drop_table("sales_orders", &dataset)
                .await
                .expect("drop the table");
            assert_eq!(file.exists(), enabled, "acceleration enabled: {enabled}");
        }
    }

    /// A rebuild for a changed data location removes the directory the stored table
    /// was written to, and leaves what the newly configured location already holds.
    #[tokio::test]
    async fn drop_table_removes_the_stored_location_not_the_configured_one() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        let old_dir = base.path().join("old").join("orders");
        let new_dir = base.path().join("new").join("orders");

        // The table as an earlier configuration stored it, at `old/orders`.
        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec![],
                on_conflict: None,
                base_path: old_dir.to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the stored table");
        let old_file = old_dir.join(&table_id).join("data.vortex");
        std::fs::create_dir_all(old_file.parent().expect("parent")).expect("old table dir");
        std::fs::write(&old_file, b"rows").expect("old file");
        drop(catalog);

        // The dataset now puts its data under `new/`, which already holds a file.
        std::fs::create_dir_all(&new_dir).expect("new dir");
        let new_file = new_dir.join("unrelated");
        std::fs::write(&new_file, b"keep").expect("new file");
        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    base.path().join("new").to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        CayenneAccelerator::new()
            .drop_table("orders", &dataset)
            .await
            .expect("drop the stored table");

        assert!(
            !old_dir.exists(),
            "the stored table's files must be removed"
        );
        assert!(
            new_file.exists(),
            "the newly configured location's contents must be left alone"
        );
    }

    /// A teardown that cannot remove the stored table's files keeps its rows, so a retry
    /// still knows where the table is stored. With the rows dropped first, the retry would
    /// find no stored table and clear the configured location instead, which may already
    /// hold data.
    #[cfg(unix)]
    #[tokio::test]
    async fn drop_table_retried_after_a_failed_removal_keeps_the_configured_location() {
        use std::os::unix::fs::PermissionsExt;

        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        let old_dir = base.path().join("old").join("orders");
        let new_dir = base.path().join("new").join("orders");

        // The table as an earlier configuration stored it, at `old/orders`, with a
        // directory whose entries cannot be deleted, so removing its files fails.
        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec![],
                on_conflict: None,
                base_path: old_dir.to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the stored table");
        drop(catalog);
        let locked = old_dir.join(&table_id).join("locked");
        std::fs::create_dir_all(&locked).expect("locked dir");
        std::fs::write(locked.join("data.vortex"), b"rows").expect("old file");
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o555)).expect("lock");
        if std::fs::write(locked.join("probe"), b"").is_ok() {
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755))
                .expect("unlock");
            eprintln!(
                "skipped: this user can write to a read-only directory, so the removal cannot be made to fail"
            );
            return;
        }

        // The dataset now puts its data under `new/`, which already holds a file.
        std::fs::create_dir_all(&new_dir).expect("new dir");
        let new_file = new_dir.join("unrelated");
        std::fs::write(&new_file, b"keep").expect("new file");
        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    base.path().join("new").to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let accelerator = CayenneAccelerator::new();
        let failed = accelerator
            .drop_table("orders", &dataset)
            .await
            .expect_err("removing the stored table's files must fail while they are locked")
            .to_string();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).expect("unlock");
        accelerator
            .drop_table("orders", &dataset)
            .await
            .expect("the retry drops the stored table");

        assert!(
            new_file.exists(),
            "the newly configured location's contents must be left alone"
        );
        assert!(
            !old_dir.exists(),
            "the retry must remove the stored table's files"
        );
        assert!(
            failed.contains("Failed to recreate dataset 'orders' (cayenne)")
                && failed.contains("The Cayenne metastore still records that acceleration")
                && failed.contains("may be partly deleted"),
            "the failure must say the acceleration is still recorded; got: {failed}"
        );
    }

    /// [`drop_table_removes_the_stored_location_not_the_configured_one`] for locations
    /// spelled as `file://` URIs, which name local directories as plain paths do.
    #[tokio::test]
    async fn drop_table_removes_a_stored_location_spelled_as_a_file_uri() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        let old_dir = base.path().join("old").join("orders");
        let new_dir = base.path().join("new").join("orders");

        // The table as an earlier configuration stored it, at `file://…/old/orders`. It is
        // created at the plain path and its stored location respelled, since creating a
        // table at a `file://` location also makes a stray relative `file:` directory.
        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec![],
                on_conflict: None,
                base_path: old_dir.to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the stored table");
        drop(catalog);
        let respelled = rusqlite::Connection::open(metadata_dir.join("cayenne.db"))
            .expect("open the metastore")
            .execute(
                "UPDATE cayenne_table SET path = ?1 WHERE table_name = 'orders'",
                [format!("file://{}", old_dir.display())],
            )
            .expect("respell the stored location");
        assert_eq!(
            respelled, 1,
            "the stored table's location must be respelled"
        );
        let old_file = old_dir.join(&table_id).join("data.vortex");
        std::fs::create_dir_all(old_file.parent().expect("parent")).expect("old table dir");
        std::fs::write(&old_file, b"rows").expect("old file");

        // The dataset now puts its data under `file://…/new`, which already holds a file.
        std::fs::create_dir_all(&new_dir).expect("new dir");
        let new_file = new_dir.join("unrelated");
        std::fs::write(&new_file, b"keep").expect("new file");
        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    format!("file://{}", base.path().join("new").display()),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        CayenneAccelerator::new()
            .drop_table("orders", &dataset)
            .await
            .expect("drop the stored table");

        assert!(
            !old_dir.exists(),
            "the stored table's files must be removed"
        );
        assert!(
            new_file.exists(),
            "the newly configured location's contents must be left alone"
        );
    }

    /// A rebuild for a data location moved inside the stored one removes the stored
    /// table's own directory, and leaves the configured location, which lies inside the
    /// stored directory, with what it already holds.
    #[tokio::test]
    async fn drop_table_keeps_a_configured_location_nested_inside_the_stored_one() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        // Stored at `data/orders`; the dataset now puts its data under
        // `data/orders/moved`, so its configured directory, `data/orders/moved/orders`,
        // lies inside the stored one.
        let stored_dir = base.path().join("data").join("orders");
        let moved = stored_dir.join("moved");
        let new_dir = moved.join("orders");

        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec![],
                on_conflict: None,
                base_path: stored_dir.to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the stored table");
        let old_file = stored_dir.join(&table_id).join("data.vortex");
        std::fs::create_dir_all(old_file.parent().expect("parent")).expect("old table dir");
        std::fs::write(&old_file, b"rows").expect("old file");
        drop(catalog);

        std::fs::create_dir_all(&new_dir).expect("new dir");
        let new_file = new_dir.join("unrelated");
        std::fs::write(&new_file, b"keep").expect("new file");
        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    moved.to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        CayenneAccelerator::new()
            .drop_table("orders", &dataset)
            .await
            .expect("drop the stored table");

        assert!(
            !stored_dir.join(&table_id).exists(),
            "the stored table's files must be removed"
        );
        assert!(
            new_file.exists(),
            "the newly configured location's contents must be left alone"
        );
    }

    /// [`drop_table_keeps_a_configured_location_nested_inside_the_stored_one`] for a
    /// configured location reached through a symlink to the stored directory: it lies
    /// inside the stored one on disk, though not as spelled.
    #[cfg(unix)]
    #[tokio::test]
    async fn drop_table_keeps_a_configured_location_reached_through_an_alias() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        // Stored at `data/orders`; `alias` is a symlink to it, and the dataset now puts its
        // data under `alias/moved`.
        let stored_dir = base.path().join("data").join("orders");
        let alias = base.path().join("alias");
        let moved = alias.join("moved");
        let new_dir = moved.join("orders");

        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec![],
                on_conflict: None,
                base_path: stored_dir.to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the stored table");
        let old_file = stored_dir.join(&table_id).join("data.vortex");
        std::fs::create_dir_all(old_file.parent().expect("parent")).expect("old table dir");
        std::fs::write(&old_file, b"rows").expect("old file");
        drop(catalog);

        std::os::unix::fs::symlink(&stored_dir, &alias).expect("alias the stored directory");
        std::fs::create_dir_all(&new_dir).expect("new dir");
        let new_file = new_dir.join("unrelated");
        std::fs::write(&new_file, b"keep").expect("new file");
        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    moved.to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        CayenneAccelerator::new()
            .drop_table("orders", &dataset)
            .await
            .expect("drop the stored table");

        assert!(
            !stored_dir.join(&table_id).exists(),
            "the stored table's files must be removed"
        );
        assert!(
            new_file.exists(),
            "the newly configured location's contents must be left alone"
        );
    }

    /// A stored table the catalog cannot read fails the teardown before anything is
    /// dropped. Treating it like an absent table would delete what the newly configured
    /// location already holds, and orphan the stored table's files.
    #[tokio::test]
    async fn drop_table_fails_when_the_stored_table_cannot_be_read() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        let catalog_file = metadata_dir.join("cayenne.db");
        let old_dir = base.path().join("old").join("orders");
        let new_dir = base.path().join("new").join("orders");

        // The table as an earlier configuration stored it, at `old/orders`.
        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog =
            CayenneCatalog::new(format!("sqlite://{}", catalog_file.display())).expect("catalog");
        catalog.init().await.expect("init catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec![],
                on_conflict: None,
                base_path: old_dir.to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the stored table");
        let old_file = old_dir.join(&table_id).join("data.vortex");
        std::fs::create_dir_all(old_file.parent().expect("parent")).expect("old table dir");
        std::fs::write(&old_file, b"rows").expect("old file");
        drop(catalog);

        // The stored schema no longer decodes, so reading the table fails with an error
        // other than `TableNotFound`.
        let metastore = rusqlite::Connection::open(&catalog_file).expect("open the metastore");
        let garbled = metastore
            .execute(
                "UPDATE cayenne_table SET schema_json = '!' WHERE table_name = 'orders'",
                [],
            )
            .expect("garble the stored schema");
        assert_eq!(garbled, 1, "the stored table's row must be garbled");

        // The dataset now puts its data under `new/`, which already holds a file.
        std::fs::create_dir_all(&new_dir).expect("new dir");
        let new_file = new_dir.join("unrelated");
        std::fs::write(&new_file, b"keep").expect("new file");
        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    base.path().join("new").to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let result = CayenneAccelerator::new()
            .drop_table("orders", &dataset)
            .await;

        assert!(
            new_file.exists(),
            "the newly configured location's contents must be left alone"
        );
        assert!(
            old_file.exists(),
            "the stored table's files must be kept for the retry"
        );
        let stored_rows: i64 = metastore
            .query_row(
                "SELECT COUNT(*) FROM cayenne_table WHERE table_name = 'orders'",
                [],
                |row| row.get(0),
            )
            .expect("count the stored table's rows");
        assert_eq!(stored_rows, 1, "the stored table must not be dropped");
        let err = result.expect_err("a stored table that cannot be read must fail the teardown");
        assert!(
            matches!(
                err.downcast_ref::<cayenne::CatalogError>(),
                Some(cayenne::CatalogError::FailedToGetTable { source })
                    if matches!(
                        source.as_ref(),
                        cayenne::CatalogError::InvalidOperation { message, .. }
                            if message == "Failed to decode schema from base64"
                    )
            ),
            "the teardown must fail with the catalog's read error; got: {err}"
        );
    }

    /// A rebuild for a changed data location whose stored table is in an object store
    /// leaves the newly configured location alone: this teardown removes local
    /// directories only, so the stored files stay where they are, and the log names them.
    #[tokio::test]
    async fn drop_table_leaves_the_configured_location_of_a_table_stored_in_an_object_store() {
        use cayenne::{CayenneCatalog, MetadataCatalog, metadata::CreateTableOptions};

        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");
        let metadata_dir = base.path().join("metadata");
        let new_dir = base.path().join("new").join("orders");

        // The table as an earlier configuration stored it, in an object store.
        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");
        catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec![],
                on_conflict: None,
                base_path: "s3://old-bucket--usw2-az1--x-s3/orders/".to_string(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the stored table");
        // With one partition, a child table of its own under the partition's directory.
        let parent_id = catalog
            .get_table("orders")
            .await
            .expect("the stored table")
            .table_id;
        let partition = cayenne::metadata::PartitionMetadata::new_single(
            parent_id,
            "expr0".to_string(),
            "v1".to_string(),
            "s3://old-bucket--usw2-az1--x-s3/orders/expr0=v1/".to_string(),
            false,
        );
        catalog
            .create_table(CreateTableOptions {
                table_name: cayenne::partition_naming::partition_child_table_name(
                    "orders",
                    &partition.composite_key(),
                ),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: vec![],
                on_conflict: None,
                base_path: partition.path.clone(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the partition's child table");
        catalog
            .add_partition(partition)
            .await
            .expect("record the partition");
        drop(catalog);

        // The dataset now puts its data under `new/`, which already holds a file.
        std::fs::create_dir_all(&new_dir).expect("new dir");
        let new_file = new_dir.join("unrelated");
        std::fs::write(&new_file, b"keep").expect("new file");
        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    base.path().join("new").to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let stored_catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        stored_catalog.init().await.expect("init catalog");
        let stored = stored_catalog
            .get_table("orders")
            .await
            .expect("the stored table");
        let child = stored_catalog
            .get_table(&cayenne::partition_naming::partition_child_table_name(
                "orders", "v1:2:v1",
            ))
            .await
            .expect("the partition's child table");
        assert_eq!(
            object_store_table_prefixes(&stored_catalog, "orders", &stored)
                .await
                .expect("read the stored table's prefixes"),
            vec![
                format!(
                    "s3://old-bucket--usw2-az1--x-s3/orders/{}/",
                    stored.table_id
                ),
                format!(
                    "s3://old-bucket--usw2-az1--x-s3/orders/expr0=v1/{}/",
                    child.table_id
                ),
            ],
            "the warning names the stored table's prefix and its partition's"
        );
        drop(stored_catalog);

        CayenneAccelerator::new()
            .drop_table("orders", &dataset)
            .await
            .expect("drop the stored table");

        assert!(
            new_file.exists(),
            "the newly configured location's contents must be left alone"
        );
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            metadata_dir.join("cayenne.db").display()
        ))
        .expect("catalog");
        catalog.init().await.expect("init catalog");
        assert!(
            matches!(
                catalog.get_table("orders").await,
                Err(cayenne::CatalogError::TableNotFound { .. })
            ),
            "the stored table's catalog rows must be dropped"
        );
    }

    #[test]
    fn previous_acceleration_warning_names_the_dataset_every_prefix_and_the_fix() {
        assert_eq!(
            previous_acceleration_left_in_place_warning(
                "orders",
                &[
                    "s3://old-bucket--usw2-az1--x-s3/orders/0190a1/".to_string(),
                    "s3://old-bucket--usw2-az1--x-s3/orders/expr0=v1.i64.v1/0190a2/".to_string(),
                ]
            ),
            "Dataset 'orders' recreated its acceleration, and the files of the previous one were not removed from the object store, so they keep using storage. Delete the objects under 's3://old-bucket--usw2-az1--x-s3/orders/0190a1/', 's3://old-bucket--usw2-az1--x-s3/orders/expr0=v1.i64.v1/0190a2/', and under the same paths in any other S3 Express One Zone bucket the dataset replicates to, to reclaim it."
        );
    }

    /// The invariant the whole guard is built on, asserted rather than assumed:
    /// `remove_dir_all` on a path whose final component is a symlink **unlinks the link**
    /// and leaves its target untouched. So a teardown costs an aliased catalog its name,
    /// never its bytes — which is why the refusals below are worded around names, and why
    /// a link is examined rather than descended.
    #[cfg(unix)]
    #[tokio::test]
    async fn remove_dir_all_unlinks_a_symlink_rather_than_descending_it() {
        let base = tempfile::tempdir().expect("temp dir");
        let real = base.path().join("real");
        std::fs::create_dir_all(&real).expect("real dir");
        std::fs::write(real.join("cayenne.db"), b"catalog").expect("catalog");
        let link = base.path().join("link");
        std::os::unix::fs::symlink(&real, &link).expect("symlink");

        tokio::fs::remove_dir_all(&link)
            .await
            .expect("removing a symlinked directory succeeds");

        assert!(
            link.symlink_metadata().is_err(),
            "the link itself is what is removed"
        );
        assert!(
            real.join("cayenne.db").exists(),
            "the catalog behind the link keeps its bytes — only the name is gone"
        );
    }

    /// The `cayenne.db` name and the sidecars `SQLite` keeps beside it are what mark a
    /// directory as holding a catalog. A name that merely starts with it is not one:
    /// `cayenne.db.backup` is an operator's copy, and a dataset may legitimately be
    /// called `cayenne.dbx`.
    #[test]
    fn the_metastore_file_names_are_the_database_and_its_sidecars() {
        for name in [
            "cayenne.db",
            "cayenne.db-wal",
            "cayenne.db-shm",
            "cayenne.db-journal",
        ] {
            assert!(
                is_metastore_file(std::ffi::OsStr::new(name), true),
                "'{name}' is part of a metastore"
            );
        }
        for name in [
            "cayenne.dbx",
            "cayenne.db.backup",
            "cayenne",
            "orders.db",
            "db",
        ] {
            assert!(
                !is_metastore_file(std::ffi::OsStr::new(name), true),
                "'{name}' is not part of a metastore"
            );
        }
    }

    /// The object-native metastore's log lock marks a metastore only with
    /// `runtime.params.cayenne_vnext` enabled; with the flag off, the `SQLite` names do.
    #[test]
    fn the_object_store_lock_marks_a_metastore_only_with_the_flag() {
        let lock = std::ffi::OsStr::new(".spice-object-store-occ.lock");
        assert!(is_metastore_file(lock, true));
        assert!(!is_metastore_file(lock, false));
        assert!(is_metastore_file(std::ffi::OsStr::new("cayenne.db"), false));
    }

    /// With `runtime.params.cayenne_vnext` off, an object-store data path is refused
    /// with this text, naming the dataset, the path and the fix.
    #[test]
    fn an_object_store_data_path_is_refused_with_the_flag_off() {
        assert_eq!(
            object_store_data_path_refusal("orders", Some("s3://bucket/prefix")),
            "Failed to load dataset 'orders' (cayenne): `cayenne_file_path` 's3://bucket/prefix' is an object-store path, which Cayenne does not support for a dataset's own data. Remove `cayenne_file_path` (and `cayenne_s3_zone_ids`) to keep the data on local disk; Cayenne data in a bucket comes with `runtime.state.location`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            object_store_data_path_refusal("orders", None),
            "Failed to load dataset 'orders' (cayenne): `cayenne_s3_zone_ids` puts its data in an object store, which Cayenne does not support for a dataset's own data. Remove `cayenne_file_path` (and `cayenne_s3_zone_ids`) to keep the data on local disk; Cayenne data in a bucket comes with `runtime.state.location`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// The shape #13436 describes: dataset `q`'s data directory holds a metastore that
    /// `q`'s own parameters never name — it belongs to another dataset, or to a
    /// configuration nothing names any more. The params-based guard compares `q`'s data
    /// directory against `q`'s own metastore, finds no overlap, and the recreate would
    /// unlink a catalog holding every Cayenne dataset in the instance.
    #[tokio::test]
    async fn a_teardown_refuses_a_metastore_no_parameter_of_this_dataset_names() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        // `cayenne_file_path` puts `q`'s data directory at `{base}/q/` and `q`'s own
        // metastore at the sibling `{base}/metadata`, so `q`'s configuration is safe by
        // the params-only test — which is the point.
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let data_dir = base.path().join("q");
        // Nested, not directly in the data directory, so the walk is what finds it.
        let foreign_metastore = data_dir.join("nested").join("catalog");
        std::fs::create_dir_all(&foreign_metastore).expect("foreign metastore dir");
        let catalog_file = foreign_metastore.join("cayenne.db");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");

        let err =
            CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
                .await
                .expect_err("a data directory holding any metastore must not be deleted");

        assert!(
            catalog_file.exists(),
            "the metastore must survive the refused teardown"
        );
        let message = err.to_string();
        assert!(
            message.contains(&catalog_file.to_string_lossy().into_owned()),
            "the error must name the metastore it found; got: {message}"
        );
        assert!(
            message.contains("holds a Cayenne metastore"),
            "the error must say why the teardown was refused; got: {message}"
        );
    }

    /// The guard must not refuse an ordinary teardown: a data directory with no metastore
    /// under it is deleted, sidecar-shaped names and all.
    #[tokio::test]
    async fn a_data_directory_holding_no_metastore_is_still_deleted() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let data_dir = base.path().join("orders");
        std::fs::create_dir_all(data_dir.join("shard=0")).expect("data dir");
        std::fs::write(
            data_dir.join("shard=0").join("cayenne.dbx"),
            b"not a metastore",
        )
        .expect("decoy file");

        CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
            .await
            .expect("a data directory with no metastore under it is deleted");

        assert!(
            !data_dir.exists(),
            "the teardown must actually remove the data directory"
        );
    }

    /// A directory symlink under the data directory that aliases a metadata directory
    /// must refuse the teardown. The catalog file itself survives — `remove_dir_all`
    /// unlinks the link rather than descending it — but the *name* does not, and the
    /// dataset configured with that name gets a fresh empty directory there and opens an
    /// empty catalog inside it. Nothing on this path can tell a configured alias from an
    /// incidental one, so it refuses: the false refusal is loud and clearable, the
    /// orphaning is silent and permanent.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_aliasing_a_catalog_directory_refuses_the_teardown() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let outside = base.path().join("elsewhere");
        std::fs::create_dir_all(&outside).expect("outside dir");
        let catalog_file = outside.join("cayenne.db");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");

        let data_dir = base.path().join("orders");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let alias = data_dir.join("catalog");
        std::os::unix::fs::symlink(&outside, &alias).expect("symlink");

        let err =
            CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
                .await
                .expect_err("a link aliasing a metadata directory must refuse the teardown");

        assert!(
            alias.exists(),
            "the alias must survive the refused teardown"
        );
        assert!(
            catalog_file.exists(),
            "the catalog must survive the refused teardown"
        );
        // Named through the link, not at its resolved target: that is the path under the
        // data directory the operator has to move, and the one they can find.
        assert!(
            err.to_string()
                .contains(&alias.join("cayenne.db").to_string_lossy().into_owned()),
            "the error must name the catalog the link reaches; got: {err}"
        );
    }

    /// A data directory that is *itself* a link is dereferenced once and walked. The
    /// teardown unlinks the alias and the caller recreates a real, empty directory in its
    /// place, so a catalog reachable only by a name under the alias is orphaned exactly as
    /// it would be by a link one level down.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_data_directory_that_is_itself_a_link_is_still_read_through() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let elsewhere = base.path().join("elsewhere");
        let foreign_metastore = elsewhere.join("catalog");
        std::fs::create_dir_all(&foreign_metastore).expect("foreign metastore dir");
        let catalog_file = foreign_metastore.join("cayenne.db");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");

        let data_dir = base.path().join("q");
        std::os::unix::fs::symlink(&elsewhere, &data_dir).expect("symlink the data dir");

        CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
            .await
            .expect_err("a link whose target holds a catalog must refuse the teardown");

        assert!(
            data_dir.symlink_metadata().is_ok(),
            "the alias must survive the refused teardown"
        );
        assert!(
            catalog_file.exists(),
            "the catalog must survive the refused teardown"
        );
    }

    /// The link rule must stay narrow: a symlink to an ordinary directory aliases no
    /// catalog, and refusing on every link would block teardowns no operator could clear.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_to_a_directory_holding_no_catalog_does_not_block_the_teardown() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let outside = base.path().join("elsewhere");
        std::fs::create_dir_all(&outside).expect("outside dir");
        std::fs::write(outside.join("part-0.vortex"), b"data").expect("ordinary file");

        let data_dir = base.path().join("orders");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        std::os::unix::fs::symlink(&outside, data_dir.join("link")).expect("symlink");
        std::os::unix::fs::symlink(base.path().join("nothing"), data_dir.join("dangling"))
            .expect("dangling symlink");

        CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
            .await
            .expect("a link that aliases no catalog does not block the teardown");

        assert!(
            !data_dir.exists(),
            "the teardown must remove the data directory"
        );
        assert!(
            outside.join("part-0.vortex").exists(),
            "unlinking the symlink must leave what it pointed at"
        );
    }

    /// `is_local_path` is a substring test for `://`, so a perfectly ordinary local
    /// directory whose name contains one is classified as remote. The configured-metastore
    /// half exempts such a data path deliberately, but the disk read must not: the path is
    /// still what `remove_dir_all` walks.
    #[tokio::test]
    async fn a_local_data_directory_whose_name_contains_a_scheme_separator_is_still_read() {
        use util::spice_paths::is_local_path;

        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        // `{base}/q:` then `sub`: the empty component between the two slashes collapses,
        // so this names a real directory and still contains `://`.
        let data_dir = base.path().join("q:").join("sub");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let catalog_file = data_dir.join("cayenne.db");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");
        let spelled = format!("{}/q://sub", base.path().to_string_lossy());
        assert!(
            !is_local_path(&spelled),
            "the premise: this local path is classified as remote"
        );

        CayenneAccelerator::remove_acceleration_data_dir(&dataset, &spelled)
            .await
            .expect_err("a scheme separator in the name must not wave the delete through");
        assert!(
            catalog_file.exists(),
            "the catalog must survive the refused teardown"
        );
    }

    /// The deletion may only ever reach the tree the caller authorized. Each teardown
    /// gates on `PathBuf::from(&dir_path).exists()` and hands `remove_dir_all` that same
    /// string, so normalizing the path anywhere in between would delete a directory
    /// nothing checked — here, the real `{base}/q` rather than the relative `file:/…` the
    /// caller tested. The catalog beneath it is the sentinel that proves it was not.
    #[tokio::test]
    async fn the_teardown_deletes_only_the_tree_its_caller_checked() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let resolved = base.path().join("q");
        let catalog_file = resolved.join("catalog").join("cayenne.db");
        std::fs::create_dir_all(resolved.join("catalog")).expect("catalog dir");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");

        // The `file:` spelling the metastore comparison strips. Nothing exists at the
        // relative path it denotes, so the teardown must fail to remove it and must not
        // reach for the real directory instead.
        let spelled = format!("file://{}", resolved.to_string_lossy());
        CayenneAccelerator::remove_acceleration_data_dir(&dataset, &spelled)
            .await
            .expect_err("nothing exists at the path the caller would have checked");

        assert!(
            catalog_file.exists(),
            "the teardown must not normalize its way into a tree its caller never checked"
        );
    }

    /// Both teardowns drop this dataset's rows from the metastore before they reach the
    /// directory, so a refusal raised only at the delete would leave the rows gone and the
    /// files still there. The proof therefore runs as a preflight too — and this pins it
    /// by its observable consequence: refusing before the catalog is ever opened leaves no
    /// metastore at the dataset's own metadata directory.
    #[tokio::test]
    async fn a_refused_rebuild_does_not_touch_the_catalog_first() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let data_dir = base.path().join("q");
        let foreign_metastore = data_dir.join("catalog");
        std::fs::create_dir_all(&foreign_metastore).expect("foreign metastore dir");
        std::fs::write(foreign_metastore.join("cayenne.db"), b"catalog").expect("catalog file");

        CayenneAccelerator::new()
            .drop_table("q", &dataset)
            .await
            .expect_err("the rebuild must refuse");

        assert!(
            !base.path().join("metadata").join("cayenne.db").exists(),
            "the refusal must come before the rebuild opens this dataset's own metastore, \
             or its rows are already gone by the time the teardown is refused"
        );
    }

    /// The `file_update` schema rebuild and the `file_create` recreate both reach the
    /// deletion, so both must carry the on-disk proof. This pins the rebuild end to end
    /// — through `drop_table`, not through the helper it calls.
    #[tokio::test]
    async fn drop_table_refuses_a_metastore_no_parameter_of_this_dataset_names() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let data_dir = base.path().join("q");
        let foreign_metastore = data_dir.join("catalog");
        std::fs::create_dir_all(&foreign_metastore).expect("foreign metastore dir");
        let catalog_file = foreign_metastore.join("cayenne.db");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");

        let err = CayenneAccelerator::new()
            .drop_table("q", &dataset)
            .await
            .expect_err("the rebuild must refuse to delete a directory holding a metastore");

        assert!(
            catalog_file.exists(),
            "the metastore must survive the refused rebuild"
        );
        assert!(
            err.to_string().contains("holds a Cayenne metastore"),
            "the error must say why the rebuild was refused; got: {err}"
        );
    }

    /// A link *occupying* the metastore name is not an alias for a metadata directory,
    /// and the two fail differently: `catalog_directly_inside` answers `None` for a link
    /// whose target is a file, so classifying every link that way hides this one. Yet
    /// `SQLite` opens the database straight through it, and the teardown unlinks the name
    /// — after which the next open finds nothing at the configured path and creates a
    /// fresh empty catalog, orphaning every manifest the real database still describes.
    /// The name is what the configuration points at, so the name is what classifies it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_occupying_the_metastore_name_refuses_the_teardown() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let outside = base.path().join("elsewhere");
        std::fs::create_dir_all(&outside).expect("outside dir");
        let real_catalog = outside.join("cayenne.db");
        std::fs::write(&real_catalog, b"catalog").expect("catalog file");

        let data_dir = base.path().join("orders");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let link = data_dir.join("cayenne.db");
        std::os::unix::fs::symlink(&real_catalog, &link).expect("symlink");

        let err =
            CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
                .await
                .expect_err("a link occupying the metastore name must refuse the teardown");

        assert!(
            std::fs::symlink_metadata(&link).is_ok(),
            "the link must survive the refused teardown"
        );
        assert!(
            real_catalog.exists(),
            "the database the link reaches must survive the refused teardown"
        );
        // Named through the link: that is the path under the data directory the operator
        // has to move, and the one the configuration points at.
        assert!(
            err.to_string()
                .contains(&link.to_string_lossy().into_owned()),
            "the error must name the link occupying the metastore name; got: {err}"
        );
    }

    /// The companion to the test above, holding the classification to the name it is
    /// about. A link to a database file under some *other* name costs nothing: no
    /// `cayenne_metadata_dir` can reach a metastore through it — the database file name
    /// inside that directory is fixed — so unlinking it orphans no catalog, and refusing
    /// the teardown over it would be a false refusal on a directory Spice is asked to
    /// recreate.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_to_a_database_under_another_name_does_not_block_the_teardown() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let outside = base.path().join("elsewhere");
        std::fs::create_dir_all(&outside).expect("outside dir");
        let real_catalog = outside.join("cayenne.db");
        std::fs::write(&real_catalog, b"catalog").expect("catalog file");

        let data_dir = base.path().join("orders");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        std::os::unix::fs::symlink(&real_catalog, data_dir.join("catalog.bak")).expect("symlink");

        CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
            .await
            .expect("a link named nothing the metastore is configured as must not refuse");

        assert!(
            !data_dir.exists(),
            "the data directory must be deleted, links and all"
        );
        assert!(
            real_catalog.exists(),
            "unlinking the link must leave the database it pointed at alone"
        );
    }

    /// The preflight cannot be gated on the data directory existing. With
    /// `cayenne_metadata_dir` nested under a data directory that is absent at the moment
    /// the rebuild starts, `get_or_create_catalog` is itself what creates both — so a
    /// gated preflight is skipped on exactly the run that then puts a catalog inside the
    /// tree it is about to delete, and the delete-time proof refuses with this dataset's
    /// rows already gone. Pinned by its observable consequence: nothing under the data
    /// directory is created at all.
    #[tokio::test]
    async fn a_rebuild_refuses_a_nested_metastore_before_the_data_directory_exists() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let data_dir = base.path().join("q");
        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    base.path().to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    data_dir.join("meta").to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        assert!(
            !data_dir.exists(),
            "the case under test is a data directory that does not exist yet"
        );

        let err = CayenneAccelerator::new()
            .drop_table("q", &dataset)
            .await
            .expect_err("a metastore configured inside the data directory must refuse");

        assert!(
            !data_dir.exists(),
            "the refusal must come before anything creates the data directory, or the \
             rebuild has already put a catalog inside the tree it means to delete"
        );
        assert!(
            err.to_string()
                .contains("contains the Cayenne metastore directory"),
            "the error must say why the rebuild was refused; got: {err}"
        );
    }

    /// The removal failure is the one message an operator reads after the recreate has
    /// already dropped this dataset's rows and `remove_dir_all` has possibly deleted part
    /// of the tree, so it must not claim the dataset is untouched: acting on that reading,
    /// an operator would leave a table that resolves to nothing in place believing it
    /// still serves its old data.
    #[test]
    fn the_removal_failure_does_not_claim_the_dataset_is_untouched() {
        let rendered = Error::AccelerationDataDirRemovalFailed {
            table_name: "orders".to_string(),
            data_dir: "/data/orders".to_string(),
            source: std::io::Error::from(std::io::ErrorKind::PermissionDenied),
        }
        .to_string();

        assert!(
            !rendered.contains("left as it was"),
            "the recreate has already dropped this dataset's rows; got: {rendered}"
        );
        assert!(
            rendered.contains("already out of the Cayenne metastore")
                && rendered.contains("may be partly deleted"),
            "the message must state what the failed recreate already did; got: {rendered}"
        );
        assert!(
            rendered.contains("/data/orders") && rendered.contains("orders"),
            "the message must name the dataset and its data directory; got: {rendered}"
        );
        assert!(
            rendered.contains("https://spiceai.org/docs/components/data-accelerators/cayenne"),
            "the message must keep its docs link; got: {rendered}"
        );
    }

    /// The mirror of [`a_symlink_occupying_the_metastore_name_refuses_the_teardown`], one
    /// level down. Behind an aliased metadata directory the name is not sufficient either:
    /// a *directory* called `cayenne.db` is not a database `SQLite` can open, so reporting
    /// it would refuse a teardown over a catalog that cannot exist — a false refusal on a
    /// directory Spice was asked to recreate, and one an operator cannot act on because
    /// there is nothing to move.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_directory_named_like_the_metastore_behind_a_link_does_not_block_the_teardown() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let outside = base.path().join("elsewhere");
        // A directory of that name, not a file: the shape the name check alone accepts.
        std::fs::create_dir_all(outside.join("cayenne.db")).expect("directory of that name");

        let data_dir = base.path().join("orders");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        std::os::unix::fs::symlink(&outside, data_dir.join("catalog")).expect("symlink");

        CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
            .await
            .expect("a directory of that name holds no catalog, so it must not refuse");

        assert!(
            !data_dir.exists(),
            "the data directory must be deleted, links and all"
        );
        assert!(
            outside.join("cayenne.db").exists(),
            "unlinking the alias must leave what it pointed at alone"
        );
    }

    /// The other half of the type test one level down: a *link* occupying the metastore
    /// name inside an aliased metadata directory is still a database `SQLite` opens, so it
    /// still refuses. Without this the type test could be tightened to regular files only
    /// and nothing would notice — and that tightening reopens the orphaning this guard
    /// exists for, since the alias dies with the data directory either way.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_occupying_the_metastore_name_inside_an_aliased_directory_refuses() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("orders").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let real = base.path().join("real");
        std::fs::create_dir_all(&real).expect("real dir");
        let real_catalog = real.join("cayenne.db");
        std::fs::write(&real_catalog, b"catalog").expect("catalog file");

        // The metadata directory the alias points at holds the database only by a link.
        let aliased = base.path().join("meta");
        std::fs::create_dir_all(&aliased).expect("aliased dir");
        std::os::unix::fs::symlink(&real_catalog, aliased.join("cayenne.db")).expect("inner link");

        let data_dir = base.path().join("orders");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let alias = data_dir.join("catalog");
        std::os::unix::fs::symlink(&aliased, &alias).expect("outer link");

        let err =
            CayenneAccelerator::remove_acceleration_data_dir(&dataset, &data_dir.to_string_lossy())
                .await
                .expect_err("a link occupying the metastore name behind an alias must refuse");

        assert!(
            real_catalog.exists() && data_dir.exists(),
            "nothing may be deleted by a refused teardown"
        );
        assert!(
            err.to_string()
                .contains(&alias.join("cayenne.db").to_string_lossy().into_owned()),
            "the error must name the catalog reached through the alias; got: {err}"
        );
    }

    /// The on-disk walk is linear in the entries under the data directory, and `init` runs
    /// for every file-backed dataset at every load — so it is gated to the mode whose
    /// bootstrap actually deletes that directory. `mode: file_update` reaches its teardown
    /// through `drop_table`, which runs both proofs unconditionally
    /// ([`a_rebuild_refuses_a_nested_metastore_before_the_data_directory_exists`] and
    /// [`drop_table_refuses_a_metastore_no_parameter_of_this_dataset_names`] pin that), so
    /// the gate costs it the early notice and none of the protection.
    ///
    /// The contrast is the assertion: this is the same on-disk layout that
    /// [`init_refuses_a_metastore_no_parameter_of_this_dataset_names`] refuses under
    /// `file_create`. Written as the absence of *that* refusal rather than as success,
    /// because a unit-test `init` has other reasons to fail and none of them are the
    /// subject here.
    #[tokio::test]
    async fn a_file_update_bootstrap_does_not_walk_the_data_directory() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileUpdate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let foreign_metastore = base.path().join("q").join("catalog");
        std::fs::create_dir_all(&foreign_metastore).expect("foreign metastore dir");
        let catalog_file = foreign_metastore.join("cayenne.db");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");

        let outcome = CayenneAccelerator::new().init(&dataset).await;
        if let Err(error) = outcome {
            let rendered = error.to_string();
            assert!(
                !rendered.contains("holds a Cayenne metastore"),
                "a file_update bootstrap deletes nothing, so it must not walk the tree and \
                 refuse over what it finds; got: {rendered}"
            );
        }

        assert!(
            catalog_file.exists(),
            "nothing on this path deletes, so the metastore must be untouched either way"
        );
    }

    /// The `file_create` bootstrap reaches the deletion by a different route from the
    /// schema rebuild, so it needs the on-disk proof attached to its own call. The
    /// dataset's parameters are safe by the configured-metastore test — its own
    /// metastore is the sibling `{base}/metadata` — so only the disk read can refuse it.
    #[tokio::test]
    async fn init_refuses_a_metastore_no_parameter_of_this_dataset_names() {
        let app = Arc::new(AppBuilder::new("test").build());
        let base = tempfile::tempdir().expect("temp dir");

        let mut dataset = TestAccelerationSource::new("q").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::FileCreate,
            params: [(
                "cayenne_file_path".to_string(),
                base.path().to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let data_dir = base.path().join("q");
        let foreign_metastore = data_dir.join("catalog");
        std::fs::create_dir_all(&foreign_metastore).expect("foreign metastore dir");
        let catalog_file = foreign_metastore.join("cayenne.db");
        std::fs::write(&catalog_file, b"catalog").expect("catalog file");

        let err = CayenneAccelerator::new()
            .init(&dataset)
            .await
            .expect_err("the bootstrap must refuse to delete a directory holding a metastore");

        assert!(
            catalog_file.exists(),
            "the metastore must survive the refused bootstrap"
        );
        assert!(
            err.to_string().contains("holds a Cayenne metastore"),
            "the error must say why the bootstrap was refused; got: {err}"
        );
    }

    #[tokio::test]
    async fn test_write_concurrency_is_resolved_per_dataset() {
        let app = Arc::new(AppBuilder::new("test").build());

        let mut hot_dataset = TestAccelerationSource::new("hot").with_app(Arc::clone(&app));
        hot_dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [("cayenne_write_concurrency".to_string(), "16".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        });

        let mut quiet_dataset = TestAccelerationSource::new("quiet");
        quiet_dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [("cayenne_write_concurrency".to_string(), "2".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        });

        let hot = CayenneAccelerator::get_vortex_config("hot", &hot_dataset)
            .await
            .expect("hot config should be valid");
        let quiet = CayenneAccelerator::get_vortex_config("quiet", &quiet_dataset)
            .await
            .expect("quiet config should be valid");

        assert_eq!(hot.write_concurrency, Some(16));
        assert_eq!(quiet.write_concurrency, Some(2));
    }

    /// A `MakeWriter` that accumulates formatted log output so a test can assert on
    /// what an operator would actually see in `spice.log`.
    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl CapturedLogs {
        fn occurrences_of(&self, needle: &str) -> usize {
            let buffer = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            String::from_utf8_lossy(&buffer).matches(needle).count()
        }
    }

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    thread_local! {
        static CAPTURE_SINK: std::cell::RefCell<Option<CapturedLogs>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Writer that routes each event to the buffer registered for the emitting thread,
    /// and discards events from threads that registered none.
    #[derive(Clone, Default)]
    struct ThreadCapture;

    impl std::io::Write for ThreadCapture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            CAPTURE_SINK.with(|sink| {
                if let Some(logs) = sink.borrow().as_ref() {
                    logs.0
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .extend_from_slice(buf);
                }
            });
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl tracing_subscriber::fmt::MakeWriter<'_> for ThreadCapture {
        type Writer = Self;

        fn make_writer(&self) -> Self::Writer {
            Self
        }
    }

    /// Captures this thread's log lines until the guard drops.
    ///
    /// The subscriber is installed **globally**, once per test binary, rather than
    /// scoped to the calling thread with `tracing::subscriber::set_default`. A scoped
    /// subscriber cannot observe a callsite that other threads also reach: `tracing`
    /// caches each callsite's interest process-wide, so whichever thread evaluates it
    /// first decides for every thread — and a sibling test reaching it without a
    /// subscriber caches it as "never", after which the event is dropped before any
    /// subscriber sees it. That is invisible under `nextest` (one process per test) and
    /// when the test runs alone, and shows up as a zero count under a parallel
    /// `cargo test`. Installing globally keeps every callsite enabled; the thread-local
    /// sink is what keeps concurrent tests from reading each other's lines.
    pub(crate) fn capture_logs() -> CaptureGuard {
        static INSTALLED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
        INSTALLED.get_or_init(|| {
            tracing::subscriber::set_global_default(
                tracing_subscriber::fmt()
                    .with_writer(ThreadCapture)
                    .with_ansi(false)
                    .with_max_level(tracing::Level::INFO)
                    .finish(),
            )
            .expect("no other global subscriber is installed in this test binary");
        });

        let logs = CapturedLogs::default();
        CAPTURE_SINK.with(|sink| *sink.borrow_mut() = Some(logs.clone()));
        CaptureGuard(logs)
    }

    pub(crate) struct CaptureGuard(CapturedLogs);

    impl CaptureGuard {
        pub(crate) fn occurrences_of(&self, needle: &str) -> usize {
            self.0.occurrences_of(needle)
        }
    }

    impl Drop for CaptureGuard {
        fn drop(&mut self) {
            CAPTURE_SINK.with(|sink| *sink.borrow_mut() = None);
        }
    }

    /// A table whose metastore path moves is reading a different catalog — an empty one
    /// creates a second table and leaves the first one's files behind under its old id.
    /// Keying the report on the path is what makes the move visible in the log instead of
    /// being deduplicated away as an unchanged resolution.
    #[test]
    fn a_moved_metastore_path_re_reports_the_auto_tuned_config() {
        use data_accelerator_api::storage::ResolvedAccelerationStorage;

        let hw = autotune::HardwareProfile::new(
            8,
            16 * 1024 * 1024 * 1024,
            ResolvedAccelerationStorage::Ebs,
            ResolvedAccelerationStorage::Ebs,
        );
        let workload = autotune::WorkloadProfile::default();
        let config = cayenne::metadata::VortexConfig::default();

        let on_the_volume = auto_tuned_config_fingerprint(
            "metrics",
            "/data/metadata/metrics",
            &hw,
            &workload,
            &config,
        );
        let same_again = auto_tuned_config_fingerprint(
            "metrics",
            "/data/metadata/metrics",
            &hw,
            &workload,
            &config,
        );
        let somewhere_ephemeral = auto_tuned_config_fingerprint(
            "metrics",
            "/app/.spice/data/metadata",
            &hw,
            &workload,
            &config,
        );

        assert_eq!(
            on_the_volume, same_again,
            "an unchanged resolution must stay deduplicated"
        );
        assert_ne!(
            on_the_volume, somewhere_ephemeral,
            "the same table reading a different metastore must report again"
        );
    }

    #[test]
    fn auto_tuned_config_is_reported_once_per_resolution() {
        // Table names are process-global keys; keep them unique to this test.
        const TABLE: &str = "dedupe_decision_table";
        const OTHER: &str = "dedupe_decision_other_table";

        // First resolution reports; the identical re-resolutions an unbounded init
        // retry produces do not.
        assert!(auto_tuned_config_is_newly_resolved(TABLE, 1));
        assert!(!auto_tuned_config_is_newly_resolved(TABLE, 1));
        assert!(!auto_tuned_config_is_newly_resolved(TABLE, 1));

        // A genuine re-tune reports again, then settles at the new resolution.
        assert!(auto_tuned_config_is_newly_resolved(TABLE, 2));
        assert!(!auto_tuned_config_is_newly_resolved(TABLE, 2));

        // Reverting to an earlier resolution is still a change worth reporting —
        // the key is the last value seen, not the set of values ever seen.
        assert!(auto_tuned_config_is_newly_resolved(TABLE, 1));

        // Tables are independent: one table's line never suppresses another's.
        assert!(auto_tuned_config_is_newly_resolved(OTHER, 1));
    }

    #[test]
    fn retired_param_warnings_are_reported_once_per_table_and_key() {
        // Table names are process-global keys; keep them unique to this test.
        const TABLE: &str = "retired_dedupe_table";
        let params = |keys: &[&str]| -> HashMap<String, String> {
            keys.iter()
                .map(|k| ((*k).to_string(), "x".to_string()))
                .collect()
        };

        // First sighting warns, naming the key as written.
        let first = unreported_retired_param_warnings(TABLE, &params(&["cayenne_tuning"]));
        assert_eq!(first.len(), 1);
        assert!(first[0].contains("sets `cayenne_tuning`"), "{first:?}");
        // A repeat (an init retry, or a reload that changed nothing) does not.
        assert_eq!(
            unreported_retired_param_warnings(TABLE, &params(&["cayenne_tuning"])),
            [] as [String; 0]
        );
        // A retired key newly added to the existing table warns; the old one stays quiet.
        let added =
            unreported_retired_param_warnings(TABLE, &params(&["cayenne_tuning", "goal_qph"]));
        assert_eq!(added.len(), 1);
        assert!(added[0].contains("sets `goal_qph`"), "{added:?}");
        // Another table with the same key is independent.
        assert_eq!(
            unreported_retired_param_warnings("retired_dedupe_other", &params(&["cayenne_tuning"]))
                .len(),
            1
        );
        // No retired key, nothing to report.
        assert_eq!(
            unreported_retired_param_warnings(TABLE, &params(&["cayenne_file_path"])),
            [] as [String; 0]
        );
    }

    #[test]
    fn auto_tuned_config_fingerprint_covers_the_logged_values_only() {
        use data_accelerator_api::storage::ResolvedAccelerationStorage;

        // Held fixed here; a moved metastore path has its own test below.
        const DIR: &str = "/data/metadata/t";

        let hw = autotune::HardwareProfile::new(
            8,
            32 * 1024 * 1024 * 1024,
            ResolvedAccelerationStorage::LocalSsd,
            ResolvedAccelerationStorage::LocalSsd,
        );
        let workload = autotune::WorkloadProfile::default();
        let config = cayenne::metadata::VortexConfig::default();
        let baseline = auto_tuned_config_fingerprint("t", DIR, &hw, &workload, &config);

        // Deterministic: the same resolution fingerprints the same way, which is
        // what collapses the retry storm.
        assert_eq!(
            baseline,
            auto_tuned_config_fingerprint("t", DIR, &hw, &workload, &config)
        );

        // Every printed input participates.
        let mut retuned = config.clone();
        retuned.target_vortex_file_size_mb += 1;
        assert_ne!(
            baseline,
            auto_tuned_config_fingerprint("t", DIR, &hw, &workload, &retuned),
            "a knob that appears in the line must change the fingerprint"
        );
        let mut bigger_host = hw;
        bigger_host.cores += 1;
        assert_ne!(
            baseline,
            auto_tuned_config_fingerprint("t", DIR, &bigger_host, &workload, &config),
            "the host basis appears in the line and must change the fingerprint"
        );
        let inferred = autotune::WorkloadProfile {
            row_count: Some(1_000),
            ..workload
        };
        assert_ne!(
            baseline,
            auto_tuned_config_fingerprint("t", DIR, &hw, &inferred, &config),
            "the inferred workload signals appear in the line"
        );
        assert_ne!(
            baseline,
            auto_tuned_config_fingerprint("other", DIR, &hw, &workload, &config),
            "the fingerprint is per table"
        );

        // A knob the line does not print still participates, through `{config:?}`:
        // over-reporting is the safe direction, and it keeps the key from silently
        // narrowing as knobs are added to the line.
        let mut unprinted = config.clone();
        unprinted.stream_publish_interval_ms += 1;
        assert_ne!(
            baseline,
            auto_tuned_config_fingerprint("t", DIR, &hw, &workload, &unprinted)
        );

        // The calibration measurements are deliberately excluded: they are not
        // printed, and they reach the fingerprint through the knobs they resolved.
        let mut probed = hw;
        probed.data_perf.write_mbps = Some(125.0);
        probed.metastore_perf.write_mbps = Some(4_000.0);
        assert_eq!(
            baseline,
            auto_tuned_config_fingerprint("t", DIR, &probed, &workload, &config),
            "a measured storage rate is not part of the line and must not re-report it"
        );
    }

    /// Regression test for #12330: dataset initialization retries with unbounded
    /// backoff and rebuilds the table provider on every attempt, so a dataset that
    /// never loads used to repeat its ~1 KB config line forever.
    #[tokio::test]
    async fn auto_tuned_config_line_survives_a_provider_rebuild_storm() {
        const TABLE: &str = "dedupe_rebuild_storm";
        const LINE: &str = "Cayenne auto-tuned config:";
        // A configuration warning derived from the same resolution, so it shares the
        // gate: a misconfigured dataset is exactly the one that retries forever.
        const WARNING: &str = "cayenne_compaction_trigger_files is 1";
        let misconfigured = || {
            vec![(
                "cayenne_compaction_trigger_files".to_string(),
                "1".to_string(),
            )]
        };

        // The resolution includes the write rate measured in the table's data and
        // metastore directories, or in the parent of one that does not exist. The default
        // directories are under the working directory, which every test process of this
        // crate shares, so another test creating or removing one of them between the calls
        // below would change what is measured and report the line again. The test's own
        // directories, created up front, keep the resolution unchanged.
        let dirs = tempfile::tempdir().expect("temp dir");
        let data_dir = dirs.path().join("data");
        let metadata_dir = dirs.path().join("metadata");
        std::fs::create_dir_all(data_dir.join(TABLE)).expect("table data dir");
        std::fs::create_dir_all(&metadata_dir).expect("metastore dir");

        let app = Arc::new(AppBuilder::new("test").build());
        let build = |params: Vec<(String, String)>| {
            let mut params: HashMap<String, String> = params.into_iter().collect();
            params.insert(
                "cayenne_file_path".to_string(),
                data_dir.to_string_lossy().into_owned(),
            );
            params.insert(
                "cayenne_metadata_dir".to_string(),
                metadata_dir.to_string_lossy().into_owned(),
            );
            let mut dataset = TestAccelerationSource::new(TABLE).with_app(Arc::clone(&app));
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                params,
                ..Default::default()
            });
            dataset
        };

        // Capture only the emits below: `#[tokio::test]` runs the whole test body on one
        // thread, and the sink is registered for that thread alone, so concurrent tests
        // cannot contribute to the count.
        let captured = capture_logs();

        let dataset = build(misconfigured());
        for _ in 0..3 {
            let _ = CayenneAccelerator::get_vortex_config(TABLE, &dataset)
                .await
                .expect("config should be valid");
        }
        assert_eq!(
            captured.occurrences_of(LINE),
            1,
            "rebuilding the provider must not re-report an unchanged resolution"
        );
        assert_eq!(
            captured.occurrences_of(WARNING),
            1,
            "a configuration warning derived from that resolution must not repeat either"
        );

        // A genuine re-tune is still reported — the line's whole purpose is to
        // record what `auto` resolved to, including when that answer changes.
        let mut retuned_params = misconfigured();
        retuned_params.push(("cayenne_target_file_size_mb".to_string(), "512".to_string()));
        let retuned = build(retuned_params);
        let _ = CayenneAccelerator::get_vortex_config(TABLE, &retuned)
            .await
            .expect("config should be valid");
        assert_eq!(
            captured.occurrences_of(LINE),
            2,
            "a changed resolution must still be reported"
        );
        assert_eq!(
            captured.occurrences_of(WARNING),
            2,
            "the warning is re-reported alongside the resolution it describes"
        );
    }

    #[tokio::test]
    async fn test_vortex_config_defaults_use_small_write_refresh_profile() {
        let app = Arc::new(AppBuilder::new("test").build());

        for (table_name, refresh_mode) in [
            ("cached_hot", RefreshMode::Caching),
            ("cdc_hot", RefreshMode::Changes),
        ] {
            let mut dataset = TestAccelerationSource::new(table_name).with_app(Arc::clone(&app));
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode: Some(refresh_mode),
                ..Default::default()
            });

            let config = CayenneAccelerator::get_vortex_config(table_name, &dataset)
                .await
                .expect("config should be valid");

            assert_eq!(
                config.compaction_trigger_files,
                SMALL_WRITE_COMPACTION_TRIGGER_FILES
            );
            assert_eq!(
                config.compaction_trigger_protected_snapshots,
                SMALL_WRITE_COMPACTION_TRIGGER_PROTECTED_SNAPSHOTS
            );
            assert_eq!(
                config.compaction_trigger_snapshot_age_ms,
                SMALL_WRITE_COMPACTION_TRIGGER_SNAPSHOT_AGE_MS
            );
            assert_eq!(
                config.compaction_background_interval_ms,
                SMALL_WRITE_COMPACTION_BACKGROUND_INTERVAL_MS
            );
            assert_eq!(config.inline_max_rows, SMALL_WRITE_INLINE_MAX_ROWS);
            assert_eq!(config.inline_max_bytes, SMALL_WRITE_INLINE_MAX_BYTES);
            assert_eq!(
                config.inline_max_buffer_bytes,
                SMALL_WRITE_INLINE_MAX_BUFFER_BYTES
            );
            // Flush caps are memory/storage-derived; exact scaling is pinned in
            // `test_inline_flush_caps_scale_with_memory_and_storage`. Here assert the
            // deterministic [floor, ceiling] bounds they hold on any host/medium.
            assert!((2 * 1_048_576..=256 * 1_048_576).contains(&config.inline_flush_max_bytes));
            assert!((2_048..=262_144).contains(&config.inline_flush_max_rows));
            assert!((16..=256).contains(&config.inline_flush_max_segments));
        }

        let mut dataset = TestAccelerationSource::new("append_hot");
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Append),
            refresh_check_interval: Some(APPEND_SMALL_WRITE_REFRESH_INTERVAL_THRESHOLD),
            ..Default::default()
        });

        let config = CayenneAccelerator::get_vortex_config("append_hot", &dataset)
            .await
            .expect("config should be valid");

        assert_eq!(
            config.compaction_trigger_files,
            SMALL_WRITE_COMPACTION_TRIGGER_FILES
        );
        assert_eq!(
            config.compaction_trigger_protected_snapshots,
            SMALL_WRITE_COMPACTION_TRIGGER_PROTECTED_SNAPSHOTS
        );
        assert!((2 * 1_048_576..=256 * 1_048_576).contains(&config.inline_flush_max_bytes));
        assert!((2_048..=262_144).contains(&config.inline_flush_max_rows));
        assert!((16..=256).contains(&config.inline_flush_max_segments));
    }

    /// A sink's rows arrive only as appends, so each whole group of appends is
    /// inlined and flushed in large files, and every acknowledged write stays durable:
    /// there is no source to replay it from, so the in-memory CDC tier never applies,
    /// not even with a refresh interval that would make another append stream
    /// small-write. An `otlp:<signal>` dataset is a sink of OpenTelemetry exports.
    #[tokio::test]
    async fn test_vortex_config_defaults_inline_a_sinks_appends_durably() {
        for (connector, table_name, refresh_mode, interval) in [
            ("sink", "sink_append", Some(RefreshMode::Append), None),
            ("sink", "sink_disabled", Some(RefreshMode::Disabled), None),
            (
                "sink",
                "sink_append_fast",
                Some(RefreshMode::Append),
                Some(APPEND_SMALL_WRITE_REFRESH_INTERVAL_THRESHOLD),
            ),
            ("otlp", "otlp_append", Some(RefreshMode::Append), None),
            ("otlp", "otlp_unset", None, None),
        ] {
            let mut dataset =
                TestAccelerationSource::new(table_name).with_connector_name(connector);
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode,
                refresh_check_interval: interval,
                ..Default::default()
            });

            let config = CayenneAccelerator::get_vortex_config(table_name, &dataset)
                .await
                .expect("config should be valid");

            assert_eq!(
                config.inline_max_rows, STREAM_APPEND_INLINE_MAX_ROWS,
                "{table_name}"
            );
            assert_eq!(
                config.inline_max_bytes, STREAM_APPEND_INLINE_MAX_BYTES,
                "{table_name}"
            );
            assert_eq!(
                config.inline_max_buffer_bytes, STREAM_APPEND_INLINE_MAX_BYTES,
                "{table_name}"
            );
            assert_eq!(
                config.cdc_durability,
                cayenne::metadata::CdcDurability::File,
                "{table_name}"
            );
            assert_eq!(
                config.compaction_trigger_files, SMALL_WRITE_COMPACTION_TRIGGER_FILES,
                "{table_name}"
            );
            // The inline tier holds many appends between flushes, so its flush caps
            // are sized from the host exactly as a small-write table's, not the floor.
            let mut small_write = TestAccelerationSource::new("cdc_reference");
            small_write.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode: Some(RefreshMode::Changes),
                ..Default::default()
            });
            let reference = CayenneAccelerator::get_vortex_config("cdc_reference", &small_write)
                .await
                .expect("config should be valid");
            assert_eq!(
                (
                    config.inline_flush_max_bytes,
                    config.inline_flush_max_rows,
                    config.inline_flush_max_segments
                ),
                (
                    reference.inline_flush_max_bytes,
                    reference.inline_flush_max_rows,
                    reference.inline_flush_max_segments
                ),
                "{table_name}"
            );
        }

        // The same append from a source with a refresh keeps the bulk-append profile.
        let mut dataset = TestAccelerationSource::new("s3_append").with_connector_name("s3");
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Append),
            ..Default::default()
        });
        let config = CayenneAccelerator::get_vortex_config("s3_append", &dataset)
            .await
            .expect("config should be valid");
        assert_eq!(config.inline_max_rows, 0);
        assert_eq!(config.inline_max_bytes, 0);
    }

    #[tokio::test]
    async fn test_vortex_config_defaults_use_large_write_refresh_profile() {
        let app = Arc::new(AppBuilder::new("test").build());

        // The bulk-APPEND profile only. `full` (and an unset mode, which the
        // connector default resolves to `full`) is the bulk-OVERWRITE profile and
        // does inline — see `test_full_refresh_disables_background_compaction`.
        for (table_name, refresh_mode) in [
            ("append_manual_load", Some(RefreshMode::Append)),
            ("snapshot_load", Some(RefreshMode::Snapshot)),
            ("disabled_load", Some(RefreshMode::Disabled)),
        ] {
            let mut dataset = TestAccelerationSource::new(table_name).with_app(Arc::clone(&app));
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode,
                ..Default::default()
            });

            let config = CayenneAccelerator::get_vortex_config(table_name, &dataset)
                .await
                .expect("config should be valid");

            assert_eq!(config.inline_max_rows, 0);
            assert_eq!(config.inline_max_bytes, 0);
            assert_eq!(config.inline_max_buffer_bytes, 0);
            assert_eq!(
                config.inline_flush_max_rows,
                cayenne::metadata::DEFAULT_INLINE_FLUSH_MAX_ROWS
            );
            assert_eq!(
                config.compaction_trigger_files,
                cayenne::metadata::VortexConfig::default().compaction_trigger_files
            );
            assert_eq!(
                config.compaction_trigger_protected_snapshots,
                cayenne::metadata::VortexConfig::default().compaction_trigger_protected_snapshots
            );
        }

        let mut dataset = TestAccelerationSource::new("append_batch_load");
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Append),
            refresh_check_interval: Some(
                APPEND_SMALL_WRITE_REFRESH_INTERVAL_THRESHOLD + Duration::from_secs(1),
            ),
            ..Default::default()
        });

        let config = CayenneAccelerator::get_vortex_config("append_batch_load", &dataset)
            .await
            .expect("config should be valid");

        assert_eq!(config.inline_max_rows, 0);
        assert_eq!(config.inline_max_bytes, 0);
        assert_eq!(config.inline_max_buffer_bytes, 0);
        assert_eq!(
            config.inline_flush_max_rows,
            cayenne::metadata::DEFAULT_INLINE_FLUSH_MAX_ROWS
        );
        assert_eq!(
            config.compaction_trigger_files,
            cayenne::metadata::VortexConfig::default().compaction_trigger_files
        );
        assert_eq!(
            config.compaction_trigger_protected_snapshots,
            cayenne::metadata::VortexConfig::default().compaction_trigger_protected_snapshots
        );
    }

    #[tokio::test]
    async fn test_inline_thresholds_are_resolved_from_acceleration_params() {
        let app = Arc::new(AppBuilder::new("test").build());

        let mut dataset = TestAccelerationSource::new("cdc_hot").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Changes),
            params: [
                ("cayenne_inline_max_rows".to_string(), "123".to_string()),
                ("cayenne_inline_max_bytes".to_string(), "262144".to_string()),
                (
                    "cayenne_inline_max_buffer_bytes".to_string(),
                    "524288".to_string(),
                ),
                (
                    "cayenne_inline_flush_max_rows".to_string(),
                    "4096".to_string(),
                ),
                (
                    "cayenne_inline_flush_max_segments".to_string(),
                    "32".to_string(),
                ),
                (
                    "cayenne_inline_flush_max_bytes".to_string(),
                    "3145728".to_string(),
                ),
                (
                    "cayenne_pk_conflict_detection".to_string(),
                    "none".to_string(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let config = CayenneAccelerator::get_vortex_config("cdc_hot", &dataset)
            .await
            .expect("config should be valid");

        assert_eq!(config.inline_max_rows, 123);
        assert_eq!(config.inline_max_bytes, 262_144);
        assert_eq!(config.inline_max_buffer_bytes, 524_288);
        assert_eq!(config.inline_flush_max_rows, 4_096);
        assert_eq!(config.inline_flush_max_segments, 32);
        assert_eq!(config.inline_flush_max_bytes, 3_145_728);
        assert_eq!(
            config.pk_conflict_detection,
            cayenne::metadata::PkConflictDetection::None
        );
    }

    /// A CDC dataset whose resolved config is read under the given `runtime.params`
    /// and acceleration params.
    async fn tuning_config(
        name: &str,
        adaptive_tuning: AdaptiveTuning,
        runtime_params: &[(&str, &str)],
        dataset_params: &[(&str, &str)],
    ) -> Result<cayenne::metadata::VortexConfig> {
        let mut app = AppBuilder::new("test")
            .with_runtime_params(
                runtime_params
                    .iter()
                    .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                    .collect(),
            )
            .build();
        app.runtime.adaptive_tuning = adaptive_tuning;
        let mut dataset = TestAccelerationSource::new(name).with_app(Arc::new(app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Changes),
            params: dataset_params
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            ..Default::default()
        });
        CayenneAccelerator::get_vortex_config(name, &dataset).await
    }

    #[test]
    fn test_every_runtime_target_param_is_parsed() {
        for key in spicepod::component::runtime::TUNING_TARGET_PARAMS {
            let params = std::collections::HashMap::from([((*key).to_string(), "5".to_string())]);
            assert!(
                parse_tuning_targets(&params).any_set(),
                "`{key}` is a runtime target but the accelerator does not read it"
            );
        }
    }

    #[test]
    fn test_compaction_fallback_warning_mentions_targets_only_when_set() {
        let without = compaction_fallback_warning("orders", false);
        assert_eq!(
            without,
            "Dataset 'orders' cannot use adaptive tuning because `cayenne_compaction_background_interval_ms` is 0 and the tuner runs on the background compaction tick, so it uses static tuning even though `runtime.adaptive_tuning` is `enabled`. Set `cayenne_compaction_background_interval_ms` to a non-zero value to enable adaptive tuning for it."
        );
        let with = compaction_fallback_warning("orders", true);
        assert!(
            with.contains(
                "is `enabled`. The `runtime.params.target_*` targets are ignored too. Set"
            ),
            "{with}"
        );
        assert!(!with.contains("is `disabled`"));
    }

    /// Adaptive tuning stays `disabled` unless `runtime.adaptive_tuning` is `enabled`. A `target_*`
    /// SLO expresses a target, not a choice of controller, so it must leave the closed
    /// loop off.
    #[tokio::test]
    async fn test_targets_do_not_enable_adaptive_tuning() {
        let config = tuning_config(
            "global_target",
            AdaptiveTuning::Disabled,
            &[("target_replication_lag", "5s")],
            &[],
        )
        .await
        .expect("config should be valid");
        assert!(
            !config.dynamic_tuning,
            "a runtime.params target_* must not turn on the closed loop"
        );
        assert!(
            config.goal_replication_lag_secs.is_some(),
            "the target is still parsed so an operator who enables adaptive gets it"
        );

        let config = tuning_config(
            "adaptive",
            AdaptiveTuning::Enabled,
            &[("target_freshness", "30s")],
            &[],
        )
        .await
        .expect("config should be valid");
        assert!(
            config.dynamic_tuning,
            "`runtime.adaptive_tuning: enabled` enables the closed loop"
        );
        assert_eq!(config.goal_freshness_secs, Some(30.0));
    }

    /// The old per-dataset names are no longer read.
    #[tokio::test]
    async fn test_retired_dataset_tuning_params_are_not_applied() {
        let config = tuning_config(
            "retired",
            AdaptiveTuning::Disabled,
            &[],
            &[
                ("cayenne_tuning", "adaptive"),
                ("cayenne_goal_freshness", "30s"),
                ("cayenne_goal_convergence_window", "5s"),
            ],
        )
        .await
        .expect("config should be valid");
        assert!(!config.dynamic_tuning, "`cayenne_tuning` must not be read");
        assert_eq!(config.goal_freshness_secs, None);
        assert_eq!(config.goal_convergence_window_secs, None);
    }

    /// The old global names are no longer read either.
    #[tokio::test]
    async fn test_renamed_runtime_target_params_are_not_applied() {
        let config = tuning_config(
            "renamed",
            AdaptiveTuning::Disabled,
            &[
                ("cayenne_goal_freshness", "30s"),
                ("cayenne_goal_qph", "100"),
            ],
            &[],
        )
        .await
        .expect("config should be valid");
        assert_eq!(config.goal_freshness_secs, None);
        assert_eq!(config.goal_qph, None);
    }

    #[tokio::test]
    async fn test_target_params_resolve_from_runtime_params() {
        let config = tuning_config(
            "targets",
            AdaptiveTuning::Enabled,
            &[
                ("target_replication_lag", "10s"),
                ("target_freshness", "5s"),
                ("target_query_latency", "250ms"),
                ("target_convergence_window", "2m"),
                ("target_qph", "5000"),
            ],
            &[],
        )
        .await
        .expect("config should be valid");
        assert_eq!(config.goal_replication_lag_secs, Some(10.0));
        assert_eq!(config.goal_freshness_secs, Some(5.0));
        assert_eq!(config.goal_query_latency_ms, Some(250.0));
        assert_eq!(config.goal_convergence_window_secs, Some(120.0));
        assert_eq!(config.goal_qph, Some(5000.0));
    }

    #[tokio::test]
    async fn test_runtime_params_adaptive_tuning_does_not_enable_the_closed_loop() {
        let config = tuning_config(
            "params_switch",
            AdaptiveTuning::Disabled,
            &[("adaptive_tuning", "enabled")],
            &[],
        )
        .await
        .expect("config should be valid");
        assert!(
            !config.dynamic_tuning,
            "only `runtime.adaptive_tuning` enables the closed loop"
        );
    }

    #[tokio::test]
    async fn integrity_checksums_is_a_dataset_parameter() {
        use secrecy::{ExposeSecret, SecretString};

        let params = runtime_parameters::Parameters::try_new(
            "orders",
            vec![(
                "cayenne_integrity_checksums".to_string(),
                SecretString::from("false"),
            )],
            "cayenne",
            Arc::new(tokio::sync::RwLock::new(runtime_secrets::Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("resolve dataset parameters");
        let resolved = params.get_component_params();
        assert_eq!(
            resolved
                .get("integrity_checksums")
                .map(ExposeSecret::expose_secret),
            Some("false")
        );
    }

    #[test]
    fn test_retired_tuning_specs_are_hidden_from_the_schema_and_dropped() {
        for name in [
            "tuning",
            "goal_replication_lag",
            "goal_freshness",
            "goal_query_latency",
            "goal_convergence_window",
            "goal_qph",
        ] {
            let spec = PARAMETERS
                .iter()
                .find(|p| p.name == name)
                .expect("retired spec should stay listed so it is dropped silently");
            assert!(spec.is_retired(), "`{name}` must be retired");
        }
    }

    #[tokio::test]
    async fn test_documented_cdc_mem_tier_params_are_resolved() {
        let app = Arc::new(AppBuilder::new("test").build());

        let mut dataset = TestAccelerationSource::new("cdc_hot").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Changes),
            params: [
                ("cdc_mem_tier_max_bytes".to_string(), "123456".to_string()),
                ("cdc_mem_tier_max_age_ms".to_string(), "7890".to_string()),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let config = CayenneAccelerator::get_vortex_config("cdc_hot", &dataset)
            .await
            .expect("config should be valid");

        assert_eq!(config.cdc_mem_tier_max_bytes, 123_456);
        assert_eq!(config.cdc_mem_tier_max_age_ms, 7_890);
    }

    /// Unset mem-tier caps are auto-derived from host memory for the CDC
    /// profile (range-asserted, since the test host's RAM varies), while a
    /// non-small-write profile keeps the static serde defaults untouched.
    #[tokio::test]
    async fn test_cdc_mem_tier_caps_auto_derived_for_small_write() {
        const MIB: i64 = 1024 * 1024;
        let app = Arc::new(AppBuilder::new("test").build());

        let mut cdc = TestAccelerationSource::new("cdc_auto_tier").with_app(Arc::clone(&app));
        cdc.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Changes),
            ..Default::default()
        });
        let config = CayenneAccelerator::get_vortex_config("cdc_auto_tier", &cdc)
            .await
            .expect("config should be valid");
        assert!(
            (256 * MIB..=1024 * MIB).contains(&config.cdc_mem_tier_max_bytes),
            "derived cap {} outside [256 MiB, 1 GiB]",
            config.cdc_mem_tier_max_bytes
        );
        assert!(
            (32 * MIB..=128 * MIB).contains(&config.cdc_mem_tier_min_flush_bytes),
            "derived flush gate {} outside [32 MiB, 128 MiB]",
            config.cdc_mem_tier_min_flush_bytes
        );
        assert!(
            config.cdc_mem_tier_min_flush_bytes <= config.cdc_mem_tier_max_bytes,
            "flush gate must not exceed the cap"
        );
        // Time-domain knobs are NOT hardware-derived.
        assert_eq!(config.cdc_mem_tier_max_age_ms, 10_000);
        assert_eq!(config.cdc_mem_tier_checkpoint_interval_ms, 1_000);

        let mut full = TestAccelerationSource::new("full_tier");
        full.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Full),
            ..Default::default()
        });
        let config = CayenneAccelerator::get_vortex_config("full_tier", &full)
            .await
            .expect("config should be valid");
        assert_eq!(
            config.cdc_mem_tier_max_bytes,
            256 * MIB,
            "non-small-write profiles keep the static default (knob is inert there)"
        );
        assert_eq!(config.cdc_mem_tier_min_flush_bytes, 32 * MIB);
    }

    /// A full refresh replaces the whole table, so there is nothing for compaction
    /// to consolidate and the background compactor must be off by default.
    #[tokio::test]
    async fn test_full_refresh_disables_background_compaction() {
        let app = Arc::new(AppBuilder::new("test").build());

        let build = |name: &str, refresh_mode: RefreshMode, params: Vec<(String, String)>| {
            let mut ds = TestAccelerationSource::new(name).with_app(Arc::clone(&app));
            ds.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode: Some(refresh_mode),
                params: params.into_iter().collect(),
                ..Default::default()
            });
            ds
        };

        let full = build("full_tbl", RefreshMode::Full, vec![]);
        let config = CayenneAccelerator::get_vortex_config("full_tbl", &full)
            .await
            .expect("config should be valid");
        assert_eq!(
            config.compaction_background_interval_ms, 0,
            "full refresh must not spawn a background compactor"
        );
        assert_eq!(
            config.inline_max_rows, SMALL_WRITE_INLINE_MAX_ROWS,
            "a whole-table replace small enough to be admitted must inline: with the background \
             compactor off, the tiny Vortex files it would otherwise write are never merged"
        );
        assert_eq!(config.inline_max_bytes, SMALL_WRITE_INLINE_MAX_BYTES);
        assert_eq!(
            config.inline_max_buffer_bytes,
            SMALL_WRITE_INLINE_MAX_BUFFER_BYTES
        );
        assert_eq!(
            config.inline_flush_max_rows,
            cayenne::metadata::DEFAULT_INLINE_FLUSH_MAX_ROWS,
            "the cumulative flush caps stay at their defaults — a replace leaves one entry, so \
             the flush gate never binds"
        );

        // An explicit interval still wins: a pod that mixes in-place writes with
        // full refreshes can turn the compactor back on.
        let pinned = build(
            "full_pinned",
            RefreshMode::Full,
            vec![(
                "cayenne_compaction_background_interval_ms".to_string(),
                "15000".to_string(),
            )],
        );
        let config = CayenneAccelerator::get_vortex_config("full_pinned", &pinned)
            .await
            .expect("config should be valid");
        assert_eq!(config.compaction_background_interval_ms, 15_000);

        // CDC is untouched: tight cadence, inlining on.
        let cdc = build("cdc_tbl", RefreshMode::Changes, vec![]);
        let config = CayenneAccelerator::get_vortex_config("cdc_tbl", &cdc)
            .await
            .expect("config should be valid");
        assert_eq!(
            config.compaction_background_interval_ms,
            SMALL_WRITE_COMPACTION_BACKGROUND_INTERVAL_MS
        );
        assert_eq!(config.inline_max_rows, SMALL_WRITE_INLINE_MAX_ROWS);

        // Snapshot mode accumulates files, so it keeps the conservative cadence and
        // stays OUT of the inline tier (its entries would never be drained promptly).
        let snapshot = build("snap_tbl", RefreshMode::Snapshot, vec![]);
        let config = CayenneAccelerator::get_vortex_config("snap_tbl", &snapshot)
            .await
            .expect("config should be valid");
        assert_ne!(
            config.compaction_background_interval_ms, 0,
            "snapshot mode still accumulates files to consolidate"
        );
        assert_eq!(config.inline_max_rows, 0);
    }

    /// `deletion_mode: auto` is pre-resolved to `key` in runtime config for
    /// `refresh_mode: changes` datasets whose workload has a primary key;
    /// explicit configs and every other profile keep their value untouched.
    #[tokio::test]
    async fn test_deletion_mode_auto_resolves_to_key_for_cdc_pk_tables() {
        let build = |name: &str, refresh_mode: RefreshMode, params: Vec<(String, String)>| {
            let mut ds = TestAccelerationSource::new(name);
            ds.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode: Some(refresh_mode),
                params: params.into_iter().collect(),
                ..Default::default()
            });
            ds
        };
        let pk_workload = autotune::WorkloadProfile {
            small_write: true,
            has_primary_key: true,
            is_upsert: true,
            pk_arity: 1,
            ..Default::default()
        };

        // CDC (changes) + PK + unset mode → auto-resolves to Key.
        let ds = build("cdc_pk", RefreshMode::Changes, vec![]);
        let config = CayenneAccelerator::get_vortex_config_with_footer_cache(
            "cdc_pk",
            &ds,
            None,
            &pk_workload,
        )
        .await
        .expect("config should be valid");
        assert_eq!(config.deletion_mode, cayenne::metadata::DeletionMode::Key);

        // Explicit `position` on the same shape is respected.
        let ds = build(
            "cdc_pk_pos",
            RefreshMode::Changes,
            vec![("cayenne_deletion_mode".to_string(), "position".to_string())],
        );
        let config = CayenneAccelerator::get_vortex_config_with_footer_cache(
            "cdc_pk_pos",
            &ds,
            None,
            &pk_workload,
        )
        .await
        .expect("config should be valid");
        assert_eq!(
            config.deletion_mode,
            cayenne::metadata::DeletionMode::Position
        );

        // CDC without a PK stays Auto (downstream resolution: position — the
        // only mechanism a PK-less table has).
        let ds = build("cdc_nopk", RefreshMode::Changes, vec![]);
        let nopk_workload = autotune::WorkloadProfile {
            small_write: true,
            ..Default::default()
        };
        let config = CayenneAccelerator::get_vortex_config_with_footer_cache(
            "cdc_nopk",
            &ds,
            None,
            &nopk_workload,
        )
        .await
        .expect("config should be valid");
        assert_eq!(config.deletion_mode, cayenne::metadata::DeletionMode::Auto);

        // A non-CDC profile with a PK stays Auto at config time, and Cayenne
        // chooses position or key deletes for the table as it grows. On a runtime
        // without the cores to keep a small table compacted whole, or not on
        // Linux, it starts on key deletes (pinned by the next two tests).
        let ds = build("full_pk", RefreshMode::Full, vec![]);
        let config = CayenneAccelerator::get_vortex_config_with_footer_cache(
            "full_pk",
            &ds,
            None,
            &pk_workload,
        )
        .await
        .expect("config should be valid");
        let keeps_small_tables_compacted = cfg!(target_os = "linux")
            && cpu_budget::cpu_budget().cayenne_keeps_small_tables_compacted();
        assert_eq!(
            (config.deletion_mode, config.auto_keeps_key_deletes),
            (
                cayenne::metadata::DeletionMode::Auto,
                !keeps_small_tables_compacted
            )
        );
    }

    /// The auto-tuned config line names how `cayenne_deletion_mode` resolves for
    /// each table, and why, in the Spicepod's spelling: the CDC pin, an in-memory
    /// dataset, a datalake tier, an explicit mode, a table without a primary key,
    /// and a file dataset on this host.
    #[tokio::test]
    async fn auto_tuned_config_line_names_the_deletion_mode_and_its_reason() {
        let app = Arc::new(AppBuilder::new("test").build());
        let pk = autotune::WorkloadProfile {
            has_primary_key: true,
            is_upsert: true,
            pk_arity: 1,
            ..Default::default()
        };
        let no_pk = autotune::WorkloadProfile::default();
        let captured = capture_logs();
        let resolve = |name: &'static str,
                       mode: Mode,
                       refresh_mode: RefreshMode,
                       params: Vec<(&'static str, &'static str)>,
                       workload: autotune::WorkloadProfile| {
            let app = Arc::clone(&app);
            async move {
                let mut dataset = TestAccelerationSource::new(name).with_app(app);
                dataset.set_acceleration(Acceleration {
                    engine: Engine::Cayenne,
                    mode,
                    refresh_mode: Some(refresh_mode),
                    params: params
                        .into_iter()
                        .map(|(key, value)| (key.to_string(), value.to_string()))
                        .collect(),
                    ..Default::default()
                });
                CayenneAccelerator::get_vortex_config_with_footer_cache(
                    name, &dataset, None, &workload,
                )
                .await
                .expect("config should be valid")
            }
        };

        for (name, mode, refresh_mode, params, workload, expected) in [
            (
                "deletion_mode_line_cdc",
                Mode::File,
                RefreshMode::Changes,
                vec![],
                pk.clone(),
                "deletion_mode=key (auto: CDC dataset),",
            ),
            (
                "deletion_mode_line_memory",
                Mode::Memory,
                RefreshMode::Full,
                vec![],
                pk.clone(),
                "deletion_mode=key (auto: in-memory dataset),",
            ),
            (
                "deletion_mode_line_datalake",
                Mode::File,
                RefreshMode::Append,
                vec![("cayenne_datalake_location", "s3://bucket/prefix")],
                pk.clone(),
                "deletion_mode=key (auto: datalake tier),",
            ),
            (
                "deletion_mode_line_position",
                Mode::File,
                RefreshMode::Full,
                vec![("cayenne_deletion_mode", "position")],
                pk.clone(),
                "deletion_mode=position,",
            ),
            (
                "deletion_mode_line_no_pk",
                Mode::File,
                RefreshMode::Full,
                vec![],
                no_pk.clone(),
                "deletion_mode=position (no primary key),",
            ),
        ] {
            resolve(name, mode, refresh_mode, params, workload).await;
            assert_eq!(captured.occurrences_of(expected), 1, "{name}: {expected}");
        }

        // A file dataset with a primary key: the choice depends on this host.
        let config = resolve(
            "deletion_mode_line_file",
            Mode::File,
            RefreshMode::Full,
            vec![],
            pk.clone(),
        )
        .await;
        let expected = if cfg!(target_os = "linux") {
            format!(
                "deletion_mode={},",
                cayenne::DeletionModeChoice::resolve(
                    cayenne::metadata::DeletionMode::Auto,
                    true,
                    None,
                    cayenne::auto_key_deletes_reason(),
                    config.target_vortex_file_size_mb * 1024 * 1024,
                )
            )
        } else {
            "deletion_mode=auto (key deletes: position deletes need Linux),".to_string()
        };
        assert_eq!(captured.occurrences_of(&expected), 1, "{expected}");
    }

    /// Off Linux, `spiced`'s compaction cannot run below the priority of queries
    /// and writes, so a primary-key table with `deletion_mode: auto` keeps key
    /// deletes from the start whatever the core count. It stays `auto`.
    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn test_deletion_mode_auto_keeps_key_deletes_off_linux() {
        let mut ds = TestAccelerationSource::new("off_linux_pk");
        ds.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Full),
            ..Default::default()
        });
        let workload = autotune::WorkloadProfile {
            has_primary_key: true,
            is_upsert: true,
            pk_arity: 1,
            ..Default::default()
        };
        let config = CayenneAccelerator::get_vortex_config_with_footer_cache(
            "off_linux_pk",
            &ds,
            None,
            &workload,
        )
        .await
        .expect("config should be valid");
        assert_eq!(
            (config.deletion_mode, config.auto_keeps_key_deletes),
            (cayenne::metadata::DeletionMode::Auto, true),
            "{} CPU cores",
            cpu_budget::cpu_budget().cores()
        );
    }

    /// On a runtime with too few cores to keep a small table compacted whole
    /// alongside its writes, a primary-key table with `deletion_mode: auto` stays
    /// `auto` but keeps key deletes from the start. Explicit modes and tables
    /// without a primary key are unaffected. Runs under an installed budget of two
    /// or three cores.
    #[tokio::test]
    async fn test_deletion_mode_auto_keeps_key_deletes_on_a_small_host() {
        let cpu_budget::testing::Isolation::Child { cores } = cpu_budget::testing::isolated_budget(
            "tests::test_deletion_mode_auto_keeps_key_deletes_on_a_small_host",
        )
        .expect("an isolated run with an installed CPU budget") else {
            return;
        };
        assert!(
            !cpu_budget::cpu_budget().cayenne_keeps_small_tables_compacted(),
            "premise: a {cores}-core budget is a small host"
        );
        let resolve = |name: &'static str, params: Vec<(String, String)>, has_primary_key: bool| async move {
            let mut ds = TestAccelerationSource::new(name);
            ds.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                refresh_mode: Some(RefreshMode::Full),
                params: params.into_iter().collect(),
                ..Default::default()
            });
            let workload = autotune::WorkloadProfile {
                has_primary_key,
                is_upsert: has_primary_key,
                pk_arity: usize::from(has_primary_key),
                ..Default::default()
            };
            let config =
                CayenneAccelerator::get_vortex_config_with_footer_cache(name, &ds, None, &workload)
                    .await
                    .expect("config should be valid");
            (config.deletion_mode, config.auto_keeps_key_deletes)
        };
        assert_eq!(
            resolve("small_host_pk", vec![], true).await,
            (cayenne::metadata::DeletionMode::Auto, true)
        );
        assert_eq!(
            resolve(
                "small_host_pk_position",
                vec![("cayenne_deletion_mode".to_string(), "position".to_string())],
                true
            )
            .await,
            (cayenne::metadata::DeletionMode::Position, false)
        );
        assert_eq!(
            resolve("small_host_no_pk", vec![], false).await,
            (cayenne::metadata::DeletionMode::Auto, false)
        );
    }

    fn datalake_test_options(
        primary_key: Vec<String>,
        vortex_config: cayenne::metadata::VortexConfig,
    ) -> cayenne::metadata::CreateTableOptions {
        cayenne::metadata::CreateTableOptions {
            table_name: "dl_t".to_string(),
            schema: Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
                arrow_schema::Field::new("value", arrow_schema::DataType::Int64, false),
            ])),
            primary_key,
            on_conflict: None,
            base_path: "/tmp/dl_t".to_string(),
            partition_column: None,
            vortex_config,
        }
    }

    fn datalake_enabled_config() -> cayenne::metadata::VortexConfig {
        cayenne::metadata::VortexConfig {
            cold_tier_location: Some("s3://bucket/prefix".to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn test_validate_datalake_disabled_tier_is_silent() {
        let options = datalake_test_options(vec![], cayenne::metadata::VortexConfig::default());
        let warnings = validate_datalake_table_options("dl_t", &options)
            .expect("disabled tier validates cleanly");
        assert!(warnings.is_empty(), "disabled tier emits no warnings");
    }

    #[test]
    fn test_validate_datalake_valid_config_is_silent() {
        let options = datalake_test_options(vec!["id".to_string()], datalake_enabled_config());
        let warnings = validate_datalake_table_options("dl_t", &options)
            .expect("well-formed datalake config validates cleanly");
        assert!(warnings.is_empty(), "well-formed config emits no warnings");
    }

    #[test]
    fn test_validate_datalake_warns_pk_less_table_tier_inactive() {
        let options = datalake_test_options(vec![], datalake_enabled_config());
        let warnings = validate_datalake_table_options("dl_t", &options)
            .expect("a PK-less datalake table registers (tier inactive), it must not fail");
        assert_eq!(warnings.len(), 1, "exactly the inactive-tier warning");
        assert!(
            warnings[0].contains("INACTIVE"),
            "unexpected warning: {}",
            warnings[0]
        );
    }

    #[test]
    fn test_validate_datalake_rejects_explicit_position_deletes() {
        let config = cayenne::metadata::VortexConfig {
            deletion_mode: cayenne::metadata::DeletionMode::Position,
            ..datalake_enabled_config()
        };
        let options = datalake_test_options(vec!["id".to_string()], config);
        let error = validate_datalake_table_options("dl_t", &options)
            .expect_err("explicit position deletes must fail registration");
        assert!(
            error.contains("cayenne_deletion_mode: position"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_validate_datalake_rejects_zero_tiering_check_interval() {
        let config = cayenne::metadata::VortexConfig {
            cold_tier_background_interval_ms: 0,
            ..datalake_enabled_config()
        };
        let options = datalake_test_options(vec!["id".to_string()], config);
        let error = validate_datalake_table_options("dl_t", &options)
            .expect_err("tiering-check interval 0 must fail registration");
        assert!(
            error.contains("cayenne_datalake_tiering_check_interval_ms"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_validate_datalake_rejects_zero_gc_interval() {
        let config = cayenne::metadata::VortexConfig {
            cold_tier_gc_interval_ms: 0,
            ..datalake_enabled_config()
        };
        let options = datalake_test_options(vec!["id".to_string()], config);
        let error = validate_datalake_table_options("dl_t", &options)
            .expect_err("GC interval 0 must fail registration");
        assert!(
            error.contains("cayenne_datalake_gc_interval_ms"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_validate_cluster_by_rejects_unknown_column() {
        let config = cayenne::metadata::VortexConfig {
            cluster_by: vec!["id".to_string(), "no_such_column".to_string()],
            ..datalake_enabled_config()
        };
        let options = datalake_test_options(vec!["id".to_string()], config);
        let error = validate_datalake_table_options("dl_t", &options)
            .expect_err("unknown clustering column must fail registration");
        assert!(
            error.contains("no_such_column") && error.contains("does not exist"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_validate_cluster_by_rejects_explicit_sort_columns() {
        let config = cayenne::metadata::VortexConfig {
            cluster_by: vec!["id".to_string()],
            sort_columns: vec!["value".to_string()],
            ..Default::default()
        };
        let options = datalake_test_options(vec!["id".to_string()], config);
        let error = validate_datalake_table_options("dl_t", &options)
            .expect_err("cluster_by and explicit sort columns must conflict");
        assert!(
            error.contains("cayenne_cluster_by") && error.contains("cayenne_sort_columns"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_validate_cluster_by_ignores_inferred_sort_columns() {
        let config = cayenne::metadata::VortexConfig {
            cluster_by: vec!["id".to_string()],
            sort_columns: vec!["value".to_string()],
            sort_columns_origin: cayenne::metadata::SortColumnsOrigin::Inferred,
            ..Default::default()
        };
        let options = datalake_test_options(vec!["id".to_string()], config);
        let warnings = validate_datalake_table_options("dl_t", &options)
            .expect("inferred sort columns must not conflict with explicit clustering");
        assert_eq!(warnings, [] as [String; 0]);
    }

    #[test]
    fn test_validate_cluster_by_rejects_unsupported_type() {
        let config = cayenne::metadata::VortexConfig {
            cluster_by: vec!["items".to_string()],
            ..Default::default()
        };
        let options = cayenne::metadata::CreateTableOptions {
            table_name: "dl_t".to_string(),
            schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "items",
                arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new(
                    "item",
                    arrow_schema::DataType::Int64,
                    true,
                ))),
                true,
            )])),
            primary_key: vec![],
            on_conflict: None,
            base_path: "/tmp/dl_t".to_string(),
            partition_column: None,
            vortex_config: config,
        };
        let error = validate_datalake_table_options("dl_t", &options)
            .expect_err("unsupported clustering type must fail registration");
        assert!(
            error.contains("items") && error.contains("unsupported type"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn test_inline_partial_override_preserves_refresh_profile_defaults() {
        let app = Arc::new(AppBuilder::new("test").build());

        let mut small_write_dataset =
            TestAccelerationSource::new("cdc_partial_override").with_app(Arc::clone(&app));
        small_write_dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Changes),
            params: [("cayenne_inline_max_rows".to_string(), "321".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        });

        let small_write_config =
            CayenneAccelerator::get_vortex_config("cdc_partial_override", &small_write_dataset)
                .await
                .expect("config should be valid");

        assert_eq!(small_write_config.inline_max_rows, 321);
        assert_eq!(
            small_write_config.inline_max_bytes,
            SMALL_WRITE_INLINE_MAX_BYTES
        );
        assert_eq!(
            small_write_config.inline_max_buffer_bytes,
            SMALL_WRITE_INLINE_MAX_BUFFER_BYTES
        );

        let mut large_write_dataset = TestAccelerationSource::new("full_partial_override");
        large_write_dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Full),
            params: [("cayenne_inline_max_rows".to_string(), "321".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        });

        let large_write_config =
            CayenneAccelerator::get_vortex_config("full_partial_override", &large_write_dataset)
                .await
                .expect("config should be valid");

        // Bulk-overwrite inlines too, on the same static caps as small-write, so
        // the un-overridden knobs keep those defaults rather than the zeros that
        // meant "this profile never inlines".
        assert_eq!(large_write_config.inline_max_rows, 321);
        assert_eq!(
            large_write_config.inline_max_bytes,
            SMALL_WRITE_INLINE_MAX_BYTES
        );
        assert_eq!(
            large_write_config.inline_max_buffer_bytes,
            SMALL_WRITE_INLINE_MAX_BUFFER_BYTES
        );
    }

    #[tokio::test]
    async fn test_compaction_thresholds_are_resolved_from_acceleration_params() {
        let app = Arc::new(AppBuilder::new("test").build());

        let mut dataset = TestAccelerationSource::new("compact").with_app(Arc::clone(&app));
        dataset.set_acceleration(Acceleration {
            engine: Engine::Cayenne,
            mode: Mode::File,
            params: [
                (
                    "cayenne_compaction_trigger_files".to_string(),
                    "12".to_string(),
                ),
                (
                    "cayenne_compaction_trigger_snapshot_age_ms".to_string(),
                    "120000".to_string(),
                ),
                (
                    "cayenne_compaction_trigger_protected_snapshots".to_string(),
                    "9".to_string(),
                ),
                ("cayenne_compaction_max_levels".to_string(), "5".to_string()),
                (
                    "cayenne_compaction_max_files_per_pick".to_string(),
                    "64".to_string(),
                ),
                (
                    "cayenne_compaction_background_interval_ms".to_string(),
                    "45000".to_string(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });

        let config = CayenneAccelerator::get_vortex_config("compact", &dataset)
            .await
            .expect("config should be valid");

        assert_eq!(config.compaction_trigger_files, 12);
        assert_eq!(config.compaction_trigger_protected_snapshots, 9);
        assert_eq!(config.compaction_trigger_snapshot_age_ms, 120_000);
        assert_eq!(config.compaction_max_levels, 5);
        assert_eq!(config.compaction_max_files_per_pick, 64);
        assert_eq!(config.compaction_background_interval_ms, 45_000);
    }

    #[test]
    fn test_resolve_metadata_dir_trims_trailing_slash() {
        let acceleration = Acceleration {
            params: [(
                "cayenne_file_path".to_string(),
                "/persistent/data/".to_string(),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        // Should not have double slashes
        assert_eq!(
            CayenneAccelerator::resolve_metadata_dir(Some(&acceleration)),
            "/persistent/data/metadata"
        );
    }

    /// A partitioned Cayenne table keeps one Vortex table per partition, each
    /// with its own stored schema, and `evolve_table_schema` can only reach the
    /// parent catalog entry. Reporting success there would advance the dataset
    /// checkpoint past a change no partition ever applied — every later restart
    /// then classifies source and checkpoint as identical, so the acceleration
    /// stays on the old schema forever while writes narrow-cast into it, and the
    /// caller's `file_update` / `drop_and_recreate` recreate never runs (#12999).
    #[tokio::test]
    async fn evolving_a_partitioned_table_in_place_is_refused() {
        use arrow_tools::schema_evolution::WideningPlan;
        use spicepod::partitioning::PartitionedBy;

        let app = Arc::new(AppBuilder::new("test").build());
        // Keep the metastore this test may open inside a temp dir rather than the
        // process-wide Spice data path.
        let metadata_dir = tempfile::TempDir::new().expect("tempdir");
        let build = |partition_by: Vec<PartitionedBy>| {
            let mut dataset = TestAccelerationSource::new("users").with_app(Arc::clone(&app));
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::FileUpdate,
                refresh_mode: Some(RefreshMode::Full),
                partition_by,
                params: [(
                    "cayenne_metadata_dir".to_string(),
                    metadata_dir.path().to_string_lossy().to_string(),
                )]
                .into_iter()
                .collect(),
                ..Default::default()
            });
            dataset
        };

        let plan = WideningPlan {
            added_columns: vec![Arc::new(Field::new("added", DataType::Utf8, true))],
            widened_columns: Vec::new(),
            relaxed_nullability: Vec::new(),
            evolved_schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("added", DataType::Utf8, true),
            ])),
        };

        let partitioned = build(vec![PartitionedBy {
            name: "bucket".to_string(),
            expression: "bucket".to_string(),
        }]);
        let error = CayenneAccelerator::new()
            .evolve_table_schema("users", &partitioned, &plan)
            .await
            .expect_err("in-place evolution of a partitioned table must be refused");
        let message = error.to_string();
        assert!(
            message.contains("not supported for a partitioned acceleration"),
            "the refusal must name partitioning as the reason, got: {message}"
        );
        assert!(
            message.contains("drop_and_recreate") && message.contains("file_update"),
            "the refusal must point at the settings that rebuild the table, got: {message}"
        );

        // The unpartitioned path is untouched: it still reaches the metastore,
        // which is what the refusal above must not pre-empt. `users` was never
        // created, so it fails on the missing table rather than on partitioning.
        let unpartitioned_error = CayenneAccelerator::new()
            .evolve_table_schema("users", &build(Vec::new()), &plan)
            .await
            .expect_err("no such table exists in a fresh metastore");
        assert!(
            !unpartitioned_error
                .to_string()
                .contains("partitioned acceleration"),
            "an unpartitioned table must not take the partitioned refusal, got: {unpartitioned_error}"
        );
    }

    /// The vortex config built for a partitioned dataset also opens the PARENT
    /// catalog entry, which is created before the partition wrapper exists. If
    /// it carried an evolution mode, the catalog would widen the parent's stored
    /// schema at open while every partition kept its own — the same silent
    /// narrowing as #12999, reached without ever calling `evolve_table_schema`.
    #[tokio::test]
    async fn a_partitioned_dataset_never_carries_a_schema_evolution_mode() {
        use spicepod::partitioning::PartitionedBy;

        let build = |partition_by: Vec<PartitionedBy>, policy| {
            let mut dataset = TestAccelerationSource::new("users");
            dataset.set_on_schema_change(policy);
            dataset.set_acceleration(Acceleration {
                engine: Engine::Cayenne,
                mode: Mode::File,
                partition_by,
                ..Default::default()
            });
            dataset
        };
        let partitioned_by_bucket = || {
            vec![PartitionedBy {
                name: "bucket".to_string(),
                expression: "bucket".to_string(),
            }]
        };
        let workload = autotune::WorkloadProfile::default();
        let evolution_mode = async |dataset: &TestAccelerationSource| {
            CayenneAccelerator::get_vortex_config_with_footer_cache(
                "users", dataset, None, &workload,
            )
            .await
            .expect("the vortex config is built")
            .schema_evolution
        };

        assert!(
            evolution_mode(&build(
                partitioned_by_bucket(),
                OnSchemaChange::SyncAllColumns
            ))
            .await
            .is_disabled(),
            "a partitioned dataset must not carry an evolution mode, whatever its policy asks for"
        );

        // The same policy on an unpartitioned dataset still evolves: the guard
        // above must key on partitioning, not disable evolution outright.
        assert!(
            !evolution_mode(&build(Vec::new(), OnSchemaChange::SyncAllColumns))
                .await
                .is_disabled(),
            "an unpartitioned dataset keeps in-place evolution"
        );
    }

    /// [`scan_view_reuse_for`]: `WithinLag` only for read-only `refresh_mode: changes`.
    /// Every other refresh mode, plus writable `changes` (write-back), invalidates
    /// on write. An unset mode uses the connector's default; no acceleration
    /// configured uses `UntilInvalidated`.
    #[test]
    fn scan_view_reuse_for_all_refresh_modes_and_writability() {
        let modes = [
            None,
            Some(RefreshMode::Disabled),
            Some(RefreshMode::Full),
            Some(RefreshMode::Append),
            Some(RefreshMode::Changes),
            Some(RefreshMode::Caching),
            Some(RefreshMode::Snapshot),
        ];
        let connectors = [
            (None, RefreshMode::Full),
            (Some("file"), RefreshMode::Full),
            (Some("cdc"), RefreshMode::Changes),
            (Some("debezium"), RefreshMode::Changes),
            (Some("sink"), RefreshMode::Disabled),
            (Some("otlp"), RefreshMode::Disabled),
        ];
        for (connector, default_mode) in connectors {
            for mode in modes {
                for allows_write in [false, true] {
                    let expect_lag =
                        mode.unwrap_or(default_mode) == RefreshMode::Changes && !allows_write;
                    let mut source = TestAccelerationSource::new("t")
                        .with_allows_write(allows_write)
                        .with_acceleration(Acceleration {
                            refresh_mode: mode,
                            ..Acceleration::default()
                        });
                    if let Some(connector) = connector {
                        source = source.with_connector_name(connector);
                    }
                    let reuse = scan_view_reuse_for(&source, None);
                    assert_eq!(
                        matches!(reuse, ScanViewReuse::WithinLag(_)),
                        expect_lag,
                        "connector={connector:?}, mode={mode:?}, write={allows_write}: {reuse:?}"
                    );
                }
            }
        }

        let no_accel = TestAccelerationSource::new("bare").with_allows_write(false);
        assert_eq!(
            scan_view_reuse_for(&no_accel, None),
            ScanViewReuse::UntilInvalidated,
            "no acceleration configured is not read-only changes"
        );
    }

    /// A read-only `changes` view may lag by an eighth of the freshness goal the
    /// tuner runs toward, never by more than the one-second default; with no
    /// usable goal — none, zero, not finite, or a tuner that is not running —
    /// the default stands.
    #[test]
    fn changes_scan_view_lag_follows_the_freshness_goal() {
        if configured_changes_scan_view_lag().is_some() {
            // An operator's CAYENNE_SCAN_VIEW_FRESHNESS_MS wins over any goal.
            return;
        }
        assert_eq!(changes_scan_view_lag(None), Duration::from_secs(1));
        assert_eq!(changes_scan_view_lag(Some(2.0)), Duration::from_millis(250));
        assert_eq!(changes_scan_view_lag(Some(4.0)), Duration::from_millis(500));
        assert_eq!(changes_scan_view_lag(Some(30.0)), Duration::from_secs(1));
        assert_eq!(changes_scan_view_lag(Some(0.0)), Duration::from_secs(1));
        assert_eq!(
            changes_scan_view_lag(Some(f64::NAN)),
            Duration::from_secs(1)
        );
        assert_eq!(
            changes_scan_view_lag(Some(f64::INFINITY)),
            Duration::from_secs(1)
        );
        assert_eq!(changes_scan_view_lag(Some(1e300)), Duration::from_secs(1));

        let mut config = cayenne::metadata::VortexConfig {
            goal_freshness_secs: Some(2.0),
            ..cayenne::metadata::VortexConfig::default()
        };
        assert_eq!(tuner_freshness_goal_secs(&config), None, "the tuner is off");
        config.dynamic_tuning = true;
        assert_eq!(tuner_freshness_goal_secs(&config), Some(2.0));

        let source = TestAccelerationSource::new("t")
            .with_allows_write(false)
            .with_connector_name("cdc")
            .with_acceleration(Acceleration {
                refresh_mode: Some(RefreshMode::Changes),
                ..Acceleration::default()
            });
        assert_eq!(
            scan_view_reuse_for(&source, Some(2.0)),
            ScanViewReuse::WithinLag(Duration::from_millis(250))
        );
    }
}
