/*
Copyright 2026, Spice AI, Inc.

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

//! [`CayennePartitionCreator`] — implements [`PartitionCreator`] for Cayenne-backed
//! partitioned tables, creating and opening per-partition [`CayenneTableProvider`]s.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::arrow::datatypes::SchemaRef;
use datafusion::common::{
    DFSchema,
    tree_node::{Transformed, TreeNode},
};
use datafusion::error::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::logical_expr::{ExprSchemable, simplify::SimplifyContext};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::prelude::Expr;
use datafusion::scalar::ScalarValue;
use datafusion_table_providers::UnsupportedTypeAction;
use runtime_table_partition::Partition;
use runtime_table_partition::creator::filename::{
    encode_composite_key, encode_key, parse_partition_value, to_hive_partition_dir,
};
use runtime_table_partition::creator::{self, PartitionCreator};
use runtime_table_partition::expression::PartitionedBy;
use snafu::ResultExt as _;

use crate::{
    CayenneContext, CayenneTableProviderBuilder, MetadataCatalog, PartitionMetadata, ScanViewReuse,
    TimeRetentionFilterBuilder, metadata,
};

mod update;

/// The partition column labels a Cayenne table records for each of its
/// partitions: the column name for a plain column expression, otherwise the
/// expression's `partition_by` name.
#[must_use]
pub fn partition_column_labels(partition_by: &[PartitionedBy]) -> Vec<String> {
    partition_by
        .iter()
        .map(|p| match &p.expression {
            Expr::Column(col) => col.name.clone(),
            _ => p.name.clone(),
        })
        .collect()
}

/// Implements [`PartitionCreator`] for Cayenne-backed partitioned tables.
///
/// Creates and opens per-partition [`CayenneTableProvider`]s rooted at
/// Hive-style subdirectories under `base_path`.
///
/// Two callers construct this: `CREATE TABLE … PARTITIONED BY` in
/// [`crate::ddl::operations`], and the Cayenne accelerator in `runtime`. Both
/// run their partitions' interval compaction through the process-wide budget
/// ([`Self::with_background_compaction`]); they differ only in that the
/// accelerator's tables are targets for the accelerated dual-write path
/// ([`Self::with_direct_partition_writes`]).
pub struct CayennePartitionCreator {
    assignment_scoped: bool,
    recreate_initial: bool,
    recreated:
        parking_lot::Mutex<std::collections::HashMap<Vec<String>, Arc<tokio::sync::OnceCell<()>>>>,
    table_name: String,
    base_path: PathBuf,
    partition_by: Vec<PartitionedBy>,
    schema: SchemaRef,
    catalog: Arc<dyn MetadataCatalog>,
    table_id: String,
    unsupported_type_action: UnsupportedTypeAction,
    retention_filters: Vec<Expr>,
    time_retention_filter_builder: Option<TimeRetentionFilterBuilder>,
    vortex_config: metadata::VortexConfig,
    object_store_config: Option<metadata::ObjectStoreConfig>,
    primary_key: Vec<String>,
    on_conflict: Option<datafusion_table_providers::util::on_conflict::OnConflict>,
    /// Shared context (footer/segment caches) created once, shared across all partitions.
    context: Arc<CayenneContext>,
    /// Compaction budget shared with the creating engine, if it runs one. Every
    /// partition provider spawns its background compaction task through this
    /// semaphore, so the whole table shares one concurrency budget. `None`
    /// leaves partitions without an interval compactor; they still compact on
    /// write through `schedule_post_write_compaction`.
    compaction_semaphore: Option<Arc<tokio::sync::Semaphore>>,
    /// See [`PartitionCreator::accepts_direct_partition_writes`].
    accepts_direct_partition_writes: bool,
    /// Scan-view reuse inherited from the parent dataset (read-only `changes` =
    /// timed lag, otherwise invalidate on write).
    scan_view_reuse: ScanViewReuse,
    secondary_indexes: Vec<Vec<String>>,
}

impl std::fmt::Debug for CayennePartitionCreator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayennePartitionCreator")
            .field("table_name", &self.table_name)
            .field("base_path", &self.base_path)
            .field("partition_by", &self.partition_by)
            .field("schema", &self.schema)
            .field("catalog", &"<dyn MetadataCatalog>")
            .field("table_id", &self.table_id)
            .field("unsupported_type_action", &self.unsupported_type_action)
            .field("retention_filters", &self.retention_filters.len())
            .field(
                "time_retention_filter_builder",
                &self.time_retention_filter_builder.is_some(),
            )
            .field("vortex_config", &"<VortexConfig>")
            .field("object_store_config", &self.object_store_config.is_some())
            .field("primary_key", &self.primary_key)
            .field("on_conflict", &self.on_conflict.is_some())
            .field("context", &"<CayenneContext>")
            .field("compaction_semaphore", &self.compaction_semaphore.is_some())
            .field(
                "accepts_direct_partition_writes",
                &self.accepts_direct_partition_writes,
            )
            .finish_non_exhaustive()
    }
}

impl CayennePartitionCreator {
    /// Whether a primary key can occur in more than one partition.
    #[must_use]
    pub fn keys_can_move_partitions(&self) -> bool {
        Self::partition_column_outside_primary_key(&self.primary_key, &self.partition_by).is_some()
    }

    /// First partition expression's non-key column, if keys can move partitions.
    /// Column names compare exactly, as they do when selecting the append sink.
    #[must_use]
    pub fn partition_column_outside_primary_key(
        primary_key: &[String],
        partition_by: &[PartitionedBy],
    ) -> Option<String> {
        if primary_key.is_empty() {
            return None;
        }
        partition_by.iter().find_map(|partition| {
            partition
                .expression
                .column_refs()
                .into_iter()
                .filter(|column| !primary_key.contains(&column.name))
                .map(|column| column.name.clone())
                .min()
        })
    }

    /// Create a partition creator that runs no interval compaction and is not a
    /// dual-write target. Both engines that open Cayenne tables opt into a
    /// compaction budget with [`Self::with_background_compaction`]; only the
    /// accelerator opts into [`Self::with_direct_partition_writes`].
    #[expect(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        table_name: String,
        base_path: PathBuf,
        partition_by: Vec<PartitionedBy>,
        schema: SchemaRef,
        catalog: Arc<dyn MetadataCatalog>,
        table_id: String,
        unsupported_type_action: UnsupportedTypeAction,
        retention_filters: Vec<Expr>,
        time_retention_filter_builder: Option<TimeRetentionFilterBuilder>,
        vortex_config: metadata::VortexConfig,
        object_store_config: Option<metadata::ObjectStoreConfig>,
        primary_key: Vec<String>,
        on_conflict: Option<datafusion_table_providers::util::on_conflict::OnConflict>,
        runtime_env: Arc<RuntimeEnv>,
    ) -> Self {
        let context =
            CayenneContext::new_for_partition_child(&vortex_config, runtime_env, &table_name);
        Self {
            assignment_scoped: false,
            recreate_initial: false,
            recreated: parking_lot::Mutex::new(std::collections::HashMap::new()),
            table_name,
            base_path,
            partition_by,
            schema,
            catalog,
            table_id,
            unsupported_type_action,
            retention_filters,
            time_retention_filter_builder,
            vortex_config,
            object_store_config,
            primary_key,
            on_conflict,
            context,
            compaction_semaphore: None,
            accepts_direct_partition_writes: false,
            scan_view_reuse: ScanViewReuse::UntilInvalidated,
            secondary_indexes: Vec::new(),
        }
    }

    /// Restrict discovery and creation to this executor's held partition logs.
    #[must_use]
    pub fn with_partition_ownership(mut self, enabled: bool) -> Self {
        self.assignment_scoped = enabled;
        self
    }

    /// Recreate only partitions assigned at the first hold, once per creator lifetime.
    #[must_use]
    pub fn with_recreate_initial_partitions(mut self, enabled: bool) -> Self {
        self.recreate_initial = enabled;
        self
    }

    async fn recreate_initial_partition(
        &self,
        values: &[String],
        provider: &crate::CayenneTableProvider,
    ) -> Result<(), creator::Error> {
        if !self.recreate_initial {
            return Ok(());
        }
        let Some(native) = self
            .catalog
            .as_any()
            .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
        else {
            return Ok(());
        };
        if !native.initially_held_partition(&self.table_name, values) {
            return Ok(());
        }
        let once = { Arc::clone(self.recreated.lock().entry(values.to_vec()).or_default()) };
        // The empty overwrite and the removal of the partition's load state are
        // one record of its log, so a failure between them cannot leave its
        // rows gone with a checkpoint that still marks them loaded.
        once.get_or_try_init(|| async {
            crate::provider::PreparedOverwrite::recreate_empty(
                &[provider],
                native,
                &provider.metadata().table_name,
            )
            .await
        })
        .await
        .boxed()
        .context(creator::CreatePartitionSnafu)?;
        Ok(())
    }

    /// Validate ownership before a write can create files or register a partition.
    /// # Errors
    /// Returns a structured catalog error for a partition this executor does not hold.
    pub fn ensure_partition_held(
        &self,
        values: &[ScalarValue],
    ) -> crate::catalog::CatalogResult<()> {
        if self.assignment_scoped
            && let Some(native) =
                self.catalog
                    .as_any()
                    .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
        {
            let values = values
                .iter()
                .map(encode_key)
                .collect::<Result<Vec<_>, _>>()
                .boxed()
                .map_err(|source| crate::CatalogError::InvalidOperation {
                    message: format!(
                        "Dataset '{}' (cayenne) cannot name the partition of a written row:",
                        self.table_name
                    ),
                    source,
                })?;
            native.ensure_partition_held(
                &self.table_name,
                &partition_column_labels(&self.partition_by),
                &values,
            )?;
        }
        Ok(())
    }

    /// The catalog every partition's child table is opened against.
    #[must_use]
    pub fn catalog(&self) -> &Arc<dyn MetadataCatalog> {
        &self.catalog
    }

    /// The partitioned (parent) table's id.
    #[must_use]
    pub fn table_id(&self) -> &str {
        &self.table_id
    }

    /// Run each partition's background compaction through `semaphore`, so every
    /// partition of this table draws on one shared concurrency budget.
    #[must_use]
    pub fn with_background_compaction(mut self, semaphore: Arc<tokio::sync::Semaphore>) -> Self {
        self.compaction_semaphore = Some(semaphore);
        self
    }

    /// Accept writes addressed to the partition table itself, making this table
    /// a target for the accelerated dual-write path. See
    /// [`PartitionCreator::accepts_direct_partition_writes`].
    #[must_use]
    pub fn with_direct_partition_writes(mut self) -> Self {
        self.accepts_direct_partition_writes = true;
        self
    }

    /// Inherit the parent dataset's [`ScanViewReuse`].
    #[must_use]
    pub fn with_scan_view_reuse(mut self, reuse: ScanViewReuse) -> Self {
        self.scan_view_reuse = reuse;
        self
    }

    /// Maintain the parent dataset's secondary indexes in every partition. See
    /// [`crate::CayenneTableProviderBuilder::with_secondary_indexes`].
    #[must_use]
    pub fn with_secondary_indexes(mut self, indexes: Vec<Vec<String>>) -> Self {
        self.secondary_indexes = indexes;
        self
    }

    /// Wire a freshly opened partition provider into the shared caches and, when
    /// the creating engine runs one, the shared compaction budget.
    fn partition_table_builder(&self) -> CayenneTableProviderBuilder {
        let mut builder = CayenneTableProviderBuilder::new(
            Arc::clone(&self.catalog),
            Arc::clone(self.context.runtime_env()),
        )
        .with_context(Arc::clone(&self.context))
        .with_retention_filters(self.retention_filters.clone())
        .with_scan_view_reuse(if self.keys_can_move_partitions() {
            // Independently aged child views could show both sides of a key move.
            ScanViewReuse::WithinLag(std::time::Duration::ZERO)
        } else {
            self.scan_view_reuse
        })
        .with_secondary_indexes(self.secondary_indexes.clone())
        .with_schema_indexes(&self.schema)
        .with_dataset_name(&self.table_name)
        .with_partitioned_table_conflict_detection(self.vortex_config.pk_conflict_detection);
        if let Some(ref rb) = self.time_retention_filter_builder {
            builder = builder.with_time_retention_filter_builder(rb.clone());
        }
        if let Some(ref os) = self.object_store_config {
            builder = builder.with_object_store(os.clone());
        }
        builder
    }

    fn init_partition_provider(&self, provider: &Arc<crate::CayenneTableProvider>) {
        if let Some(semaphore) = &self.compaction_semaphore {
            provider.spawn_background_compaction(Arc::clone(semaphore));
        }
        // Wire the demand scan-view cache (weak self-ref for spawn_blocking builds +
        // the idle evictor) so a partition provider offloads its builds and releases
        // idle cached views' pinned snapshot dirs, like the top-level provider.
        provider.init_scan_view_cache();
    }

    fn partition_table_name(&self, partition_key: &str) -> String {
        crate::partition_naming::partition_child_table_name(&self.table_name, partition_key)
    }

    /// The data path of the child table holding `partition_values`. A table in
    /// an object-native location keeps every partition's child under one path,
    /// `…/data/<parent table id>`, where each child's files are under its own
    /// table id ([`crate::metastore_layout::partition_children_data_path`]). Any
    /// other table gives each partition a Hive-style directory.
    fn partition_dir(&self, partition_values: &[ScalarValue]) -> Result<PathBuf, creator::Error> {
        if let Some(children) = crate::metastore_layout::partition_children_data_path(
            &self.base_path.to_string_lossy(),
            &self.table_id,
        ) {
            return Ok(PathBuf::from(children));
        }
        let pairings: Vec<(PartitionedBy, ScalarValue)> = self
            .partition_by
            .iter()
            .cloned()
            .zip(partition_values.iter().cloned())
            .collect();
        let partition_dir = to_hive_partition_dir(&pairings)
            .boxed()
            .context(creator::CreatePartitionSnafu)?;
        Ok(self.base_path.join(partition_dir))
    }
}

/// The refusal of an UPDATE that sets `partition`, the partition expression whose value
/// it would change: UPDATE rewrites rows within their partition.
fn partition_update_refusal(dataset: &str, partition: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) cannot run an UPDATE that changes '{partition}', because its rows would move to another partition. Delete the rows, then insert their replacements. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

#[async_trait]
impl PartitionCreator for CayennePartitionCreator {
    async fn plan_update(
        &self,
        state: &datafusion::execution::SessionState,
        assignments: &[(String, Expr)],
        filters: &[Expr],
        context: runtime_table_partition::insert::PartitionContext,
        coordinator: &Arc<tokio::sync::Mutex<()>>,
    ) -> Result<Option<Arc<dyn datafusion::physical_plan::ExecutionPlan>>, DataFusionError> {
        // An UPDATE that keeps every key runs as one UPDATE per partition.
        if !assignments
            .iter()
            .any(|(name, _)| self.primary_key.contains(name))
        {
            return Ok(None);
        }
        // A new key is checked against every partition, whatever the filters
        // select, so this executor must be able to write every partition.
        self.validate_mutation(&[], &[]).await?;
        Ok(Some(Arc::new(data_components::delete::DeletionExec::new(
            Arc::new(update::PartitionedKeyUpdate {
                dataset: self.table_name.clone(),
                primary_key: self.primary_key.clone(),
                state: state.clone(),
                assignments: assignments.to_vec(),
                filters: filters.to_vec(),
                context,
                coordinator: Arc::clone(coordinator),
            }),
        ))))
    }

    async fn validate_mutation(
        &self,
        filters: &[Expr],
        assignments: &[(String, Expr)],
    ) -> Result<(), DataFusionError> {
        let native = self
            .assignment_scoped
            .then(|| {
                self.catalog
                    .as_any()
                    .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
            })
            .flatten();
        // Without ownership to check, only an assignment to a partition column
        // can move a row, so any other mutation needs no catalog read.
        if native.is_none()
            && !self.partition_by.iter().any(|partition| {
                partition
                    .expression
                    .column_refs()
                    .iter()
                    .any(|column| assignments.iter().any(|(name, _)| name == &column.name))
            })
        {
            return Ok(());
        }
        self.catalog
            .follow_commits(&self.table_id, 0)
            .await
            .map_err(|source| DataFusionError::External(Box::new(source)))?;
        let partitions = self
            .catalog
            .get_partitions(&self.table_id)
            .await
            .map_err(|source| DataFusionError::External(Box::new(source)))?;
        let schema = DFSchema::try_from(Arc::clone(&self.schema))?;
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_schema(Arc::new(schema.clone()))
                .build(),
        );
        for partition in partitions {
            let mut excluded = false;
            for (expression, value) in self.partition_by.iter().zip(&partition.partition_values) {
                let value = parse_partition_value(&schema, expression, value)
                    .map_err(|source| DataFusionError::External(Box::new(source)))?;
                if runtime_table_partition::provider::prune_partition(
                    filters,
                    &expression.expression,
                    &value,
                    self.schema.as_ref(),
                )? {
                    excluded = true;
                    break;
                }
            }
            if excluded {
                continue;
            }
            if let Some(native) = native {
                native
                    .ensure_partition_held(
                        &self.table_name,
                        &partition.partition_columns,
                        &partition.partition_values,
                    )
                    .map_err(|source| DataFusionError::External(Box::new(source)))?;
            }
            let mut target = partition.partition_values.clone();
            for (index, partition_expr) in self.partition_by.iter().enumerate() {
                if !partition_expr
                    .expression
                    .column_refs()
                    .iter()
                    .any(|column| assignments.iter().any(|(name, _)| name == &column.name))
                {
                    continue;
                }
                let rewritten = partition_expr
                    .expression
                    .clone()
                    .transform(|expression| {
                        if let Expr::Column(column) = &expression
                            && let Some((_, replacement)) =
                                assignments.iter().find(|(name, _)| name == &column.name)
                        {
                            return Ok(Transformed::yes(replacement.clone()));
                        }
                        Ok(Transformed::no(expression))
                    })?
                    .data;
                if rewritten == partition_expr.expression {
                    continue;
                }
                let rewritten = simplifier.simplify(rewritten)?;
                let Expr::Literal(value, _) = rewritten else {
                    return Err(DataFusionError::External(Box::new(
                        crate::CatalogError::InvalidOperationNoSource {
                            message: partition_update_refusal(
                                &self.table_name,
                                &partition_expr.expression.to_string(),
                            ),
                        },
                    )));
                };
                target[index] =
                    encode_key(&value.cast_to(&partition_expr.expression.get_type(&schema)?)?)
                        .map_err(|source| DataFusionError::External(Box::new(source)))?;
            }
            if let Some(native) = native {
                native
                    .ensure_partition_held(&self.table_name, &partition.partition_columns, &target)
                    .map_err(|source| DataFusionError::External(Box::new(source)))?;
            }
            if let Some(changed) = self
                .partition_by
                .iter()
                .zip(target.iter().zip(&partition.partition_values))
                .find_map(|(partition_expr, (target, current))| {
                    (target != current).then_some(partition_expr)
                })
            {
                return Err(DataFusionError::External(Box::new(
                    crate::CatalogError::InvalidOperationNoSource {
                        message: partition_update_refusal(
                            &self.table_name,
                            &changed.expression.to_string(),
                        ),
                    },
                )));
            }
        }
        Ok(())
    }

    /// Cayenne owns its partition storage, so a partitioned Cayenne table can be
    /// written to directly — but only the accelerator asks for that, via
    /// [`Self::with_direct_partition_writes`]. A table created through
    /// `CREATE TABLE … PARTITIONED BY` is not reachable from the dual-write path
    /// at all (it is a catalog table, never an accelerator), so it keeps the
    /// trait's conservative default.
    fn accepts_direct_partition_writes(&self) -> bool {
        self.accepts_direct_partition_writes
    }

    async fn create_partition(
        &self,
        partition_values: Vec<ScalarValue>,
    ) -> Result<Partition, creator::Error> {
        if partition_values.is_empty() {
            return Err(creator::Error::CreatePartition {
                source: "At least one partition value is required".into(),
            });
        }
        if partition_values.len() != self.partition_by.len() {
            return Err(creator::Error::CreatePartition {
                source: format!(
                    "Expected {} partition values but got {} (one per partition_by expression)",
                    self.partition_by.len(),
                    partition_values.len()
                )
                .into(),
            });
        }

        self.ensure_partition_held(&partition_values)
            .boxed()
            .context(creator::CreatePartitionSnafu)?;
        let partition_dir = self.partition_dir(&partition_values)?;
        let partition_path = partition_dir.to_string_lossy().to_string();

        let partition_value_strings: Vec<String> = partition_values
            .iter()
            .map(encode_key)
            .collect::<Result<Vec<_>, _>>()
            .boxed()
            .context(creator::CreatePartitionSnafu)?;

        tracing::debug!("creating Cayenne partition at {partition_path}");
        // A data path in an object store (a URL, as every object-native location
        // records it) has no directory to create: its objects are written at
        // their keys.
        let local = !crate::is_object_store_path(&partition_path);
        if local {
            tokio::fs::create_dir_all(&partition_dir)
                .await
                .boxed()
                .context(creator::CreatePartitionSnafu)?;
        }

        // For local FS, sync the parent (table base_path) after creating a new
        // partition sub-directory so its directory entry is durable before we
        // record the partition in the catalog via add_partition. This follows
        // the same uniform contract as snapshot directories, _partitioned_wal/,
        // deletions/ subdirs, and initial table creation.
        if local
            && self.object_store_config.is_none()
            && let Some(parent) = partition_dir.parent()
        {
            let parent = parent.to_path_buf();
            let parent_display = parent.display().to_string();
            match tokio::task::spawn_blocking(move || {
                std::fs::File::open(&parent).and_then(|f| f.sync_all())
            })
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(
                    "Failed to sync Cayenne partition parent directory {parent_display}: {error}"
                ),
                Err(error) => tracing::warn!(
                    "Failed to join Cayenne partition parent directory sync task for {parent_display}: {error}"
                ),
            }
        }

        let partition_column_names = partition_column_labels(&self.partition_by);
        let partition_key = encode_composite_key(&partition_values)
            .boxed()
            .context(creator::CreatePartitionSnafu)?;

        let partition_metadata = PartitionMetadata::new_composite(
            self.table_id.clone(),
            partition_column_names,
            partition_value_strings.clone(),
            partition_path.clone(),
            false,
        );
        self.catalog
            .add_partition(partition_metadata)
            .await
            .boxed()
            .context(creator::CreatePartitionSnafu)?;

        let table_options = metadata::CreateTableOptions {
            table_name: self.partition_table_name(&partition_key),
            schema: Arc::clone(&self.schema),
            primary_key: self.primary_key.clone(),
            on_conflict: self.on_conflict.clone(),
            base_path: partition_path.clone(),
            partition_column: None,
            vortex_config: self.vortex_config.clone(),
        };

        let cayenne_table = self
            .partition_table_builder()
            .create(table_options)
            .await
            .boxed()
            .context(creator::CreatePartitionSnafu)?;

        self.recreate_initial_partition(&partition_value_strings, &cayenne_table)
            .await?;
        let table_provider = Arc::new(cayenne_table);
        self.init_partition_provider(&table_provider);
        Ok(Partition {
            partition_values,
            table_provider,
        })
    }

    async fn infer_existing_partitions(&self) -> Result<Vec<Partition>, creator::Error> {
        let partitions = self
            .catalog
            .get_partitions(&self.table_id)
            .await
            .boxed()
            .context(creator::InferringPartitionsSnafu)?;

        let mut result = Vec::new();
        let df_schema = DFSchema::try_from(Arc::clone(&self.schema))
            .boxed()
            .context(creator::InferringPartitionsSnafu)?;
        let expected_partition_columns = partition_column_labels(&self.partition_by);

        if self.assignment_scoped
            && let Some(native) =
                self.catalog
                    .as_any()
                    .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
        {
            for values in native.held_partition_values(&self.table_name) {
                if partitions
                    .iter()
                    .any(|partition| partition.partition_values == values)
                {
                    continue;
                }
                let values = self
                    .partition_by
                    .iter()
                    .zip(&values)
                    .map(|(expression, value)| parse_partition_value(&df_schema, expression, value))
                    .collect::<Result<Vec<_>, _>>()
                    .boxed()
                    .context(creator::InferringPartitionsSnafu)?;
                result.push(self.create_partition(values).await?);
            }
        }

        for partition_meta in partitions {
            if self.assignment_scoped
                && let Some(native) =
                    self.catalog
                        .as_any()
                        .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
                && !native.holds_partition(&self.table_name, &partition_meta.partition_values)
            {
                continue;
            }
            if partition_meta.partition_columns != expected_partition_columns {
                return Err(creator::Error::PartitionByExpressionsChanged);
            }

            let mut partition_values = Vec::with_capacity(self.partition_by.len());
            for (partition_expr, value_str) in self
                .partition_by
                .iter()
                .zip(&partition_meta.partition_values)
            {
                let partition_value = parse_partition_value(&df_schema, partition_expr, value_str)
                    .map_err(|e| creator::Error::InferringPartitions {
                        source: Box::new(e),
                    })?;
                partition_values.push(partition_value);
            }

            let [current_name, legacy_name] =
                crate::partition_naming::partition_child_candidate_names(
                    &self.table_name,
                    &partition_meta.partition_values,
                );

            let cayenne_table = match self.partition_table_builder().open(&current_name).await {
                Ok(table) => table,
                Err(crate::provider::Error::Catalog {
                    source: crate::catalog::CatalogError::TableNotFound { .. },
                }) => self
                    .partition_table_builder()
                    .open(&legacy_name)
                    .await
                    .boxed()
                    .context(creator::InferringPartitionsSnafu)?,
                Err(error) => {
                    return Err(creator::Error::InferringPartitions {
                        source: Box::new(error),
                    });
                }
            };

            // `open` does not go through `create_table`, so the child's stored
            // data files are checked here, as a table that is not rebuilt.
            self.catalog
                .verify_existing_stored_data_files(cayenne_table.table_name())
                .await
                .map_err(|error| creator::Error::InferringPartitions {
                    source: Box::new(error),
                })?;

            self.recreate_initial_partition(&partition_meta.partition_values, &cayenne_table)
                .await?;
            let table_provider = Arc::new(cayenne_table);
            self.init_partition_provider(&table_provider);
            result.push(Partition {
                partition_values,
                table_provider,
            });
        }

        Ok(result)
    }

    /// Partitions of a dataset in an object-native location in the partition-log
    /// shape each have a log of their own, which a replica follows on its own;
    /// the catalog numbers the snapshots at which a write across them shows in
    /// all or none ([`MetadataCatalog::partition_snapshot`]).
    async fn read_snapshot(&self) -> Result<Option<u64>, creator::Error> {
        self.catalog
            .partition_snapshot(&self.table_id)
            .await
            .boxed()
            .context(creator::ReadingSnapshotSnafu)
    }

    /// Partitions another instance registers reach a replica of a dataset
    /// with one shared log as it follows the log: compared with the catalog's,
    /// on such a replica only. An executor that serves its assigned partitions
    /// lists them again when its assignment changes, and the instance that
    /// writes a shared log creates each partition it serves.
    async fn partitions_changed(
        &self,
        served: &[Vec<ScalarValue>],
    ) -> Result<bool, creator::Error> {
        if self.assignment_scoped {
            return Ok(false);
        }
        let Some(native) = self
            .catalog
            .as_any()
            .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
        else {
            return Ok(false);
        };
        if native
            .writer_watch(&self.table_name)
            .is_none_or(|writes| *writes.borrow())
        {
            return Ok(false);
        }
        // Compared as the values each partition is served under, as
        // `infer_existing_partitions` parses what the catalog records.
        let df_schema = DFSchema::try_from(Arc::clone(&self.schema))
            .boxed()
            .context(creator::InferringPartitionsSnafu)?;
        let mut registered = std::collections::HashSet::new();
        for partition in self
            .catalog
            .get_partitions(&self.table_id)
            .await
            .boxed()
            .context(creator::InferringPartitionsSnafu)?
        {
            let values = self
                .partition_by
                .iter()
                .zip(&partition.partition_values)
                .map(|(expression, value)| parse_partition_value(&df_schema, expression, value))
                .collect::<Result<Vec<_>, _>>()
                .boxed()
                .context(creator::InferringPartitionsSnafu)?;
            registered.insert(
                encode_composite_key(&values)
                    .boxed()
                    .context(creator::InferringPartitionsSnafu)?,
            );
        }
        let served = served
            .iter()
            .map(|values| encode_composite_key(values))
            .collect::<Result<std::collections::HashSet<_>, _>>()
            .boxed()
            .context(creator::InferringPartitionsSnafu)?;
        Ok(registered != served)
    }

    async fn plan_attempt(
        &self,
        attempt: futures::future::BoxFuture<'_, creator::PlanAttempt>,
    ) -> creator::PlanAttempt {
        match crate::catalog::plan_partitions_at_one_state(attempt).await {
            Ok(planned) => planned,
            Err(wait) => Ok(creator::PlannedAttempt::Wait(wait)),
        }
    }

    fn snapshot_unsettled(&self, attempts: usize) -> creator::Error {
        creator::Error::ReadingSnapshot {
            source: format!(
                "writes across the partitions of dataset '{}' changed them during each of {attempts} attempts to plan a scan, so the query was not answered rather than show such a write in only some partitions; retry the query",
                self.table_name
            )
            .into(),
        }
    }

    /// This creator reports every filter `Inexact`, so a filter it is asked about
    /// stays available to `scan()`, where the partition providers use it to prune
    /// files, prune the mem-tier, and detect primary-key point lookups.
    /// `Unsupported` would withhold the filter from `scan()` entirely and buy no
    /// extra safety.
    ///
    /// That result is this creator's alone, and it is not what the caller
    /// necessarily sees. `PartitionTableProvider` promotes a filter comparing a
    /// partition expression to a literal to `Exact`, and its `scan()` additionally
    /// withholds from the partition scans any filter over a single simple
    /// partition column — so `region IN ('us', 'eu')` under `partition_by:
    /// [region]` stays `Inexact` here yet never reaches a child scan.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn partition_update_message_names_the_dataset_and_fix() {
        assert_eq!(
            super::partition_update_refusal("orders", "bucket(4, id)"),
            "Dataset 'orders' (cayenne) cannot run an UPDATE that changes 'bucket(4, id)', because its rows would move to another partition. Delete the rows, then insert their replacements. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    use super::*;

    use datafusion::execution::context::SessionContext;
    use datafusion::prelude::col;
    use datafusion::scalar::ScalarValue;
    use tempfile::TempDir;

    use crate::metadata::{CreateTableOptions, PartitionMetadata, VortexConfig};
    use crate::{CayenneCatalog, CayenneTableProvider};
    use arrow::datatypes::{DataType, Field, Schema};

    const TABLE: &str = "partitioned_events";

    struct Fixture {
        catalog: Arc<dyn MetadataCatalog>,
        table_id: String,
        schema: SchemaRef,
        base_path: PathBuf,
        runtime_env: Arc<RuntimeEnv>,
        _tmp: TempDir,
    }

    /// A parent table registered in a sqlite metastore, partitioned by the
    /// `bucket` column, with its data rooted in a temp dir.
    async fn fixture() -> Fixture {
        let tmp = TempDir::new().expect("tempdir");
        let base_path = tmp.path().join(TABLE);
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("bucket", DataType::Utf8, false),
        ]));

        let catalog: Arc<dyn MetadataCatalog> = Arc::new(
            CayenneCatalog::new(format!("sqlite://{}", tmp.path().join("meta.db").display()))
                .expect("catalog opens"),
        );
        catalog.init().await.expect("catalog schema initializes");

        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.to_string_lossy().to_string(),
                partition_column: Some("bucket".to_string()),
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("catalog create_table");

        Fixture {
            catalog,
            table_id,
            schema,
            base_path,
            runtime_env: SessionContext::new().runtime_env(),
            _tmp: tmp,
        }
    }

    fn creator_for(fixture: &Fixture) -> CayennePartitionCreator {
        CayennePartitionCreator::new(
            TABLE.to_string(),
            fixture.base_path.clone(),
            vec![PartitionedBy {
                name: "bucket".to_string(),
                expression: col("bucket"),
            }],
            Arc::clone(&fixture.schema),
            Arc::clone(&fixture.catalog),
            fixture.table_id.clone(),
            UnsupportedTypeAction::Error,
            Vec::new(),
            None,
            crate::metadata::VortexConfig::default(),
            None,
            Vec::new(),
            None,
            Arc::clone(&fixture.runtime_env),
        )
    }

    /// A table registered in the same metastore as `fixture`'s, rooted outside
    /// its data directory — the shape an operator gets by accelerating a second
    /// dataset into one metastore.
    async fn unrelated_table(fixture: &Fixture, table_name: &str, dir: &str) {
        fixture
            .catalog
            .create_table(CreateTableOptions {
                table_name: table_name.to_string(),
                schema: Arc::clone(&fixture.schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture
                    .base_path
                    .with_file_name(dir)
                    .to_string_lossy()
                    .to_string(),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            })
            .await
            .unwrap_or_else(|error| panic!("the table {table_name} is created: {error}"));
    }

    fn bucket(value: &str) -> ScalarValue {
        ScalarValue::Utf8(Some(value.to_string()))
    }

    /// The `CREATE TABLE … PARTITIONED BY` path is not reachable from the
    /// accelerated dual-write path (it produces a catalog table, never an
    /// accelerator), so it keeps the trait's conservative default; the
    /// accelerator opts in explicitly.
    #[tokio::test]
    async fn only_the_accelerator_opts_into_direct_partition_writes() {
        let fixture = fixture().await;

        assert!(
            !creator_for(&fixture).accepts_direct_partition_writes(),
            "a DDL-created partitioned table must not be a dual-write target"
        );
        assert!(
            creator_for(&fixture)
                .with_direct_partition_writes()
                .accepts_direct_partition_writes(),
            "the accelerator opts in, so its partitions must be dual-write targets"
        );
        assert!(
            !creator_for(&fixture)
                .with_background_compaction(Arc::new(tokio::sync::Semaphore::new(1)))
                .accepts_direct_partition_writes(),
            "sharing a compaction budget must not imply accepting direct writes"
        );
    }

    fn assert_background_compaction(partitions: &[Partition], expected: bool, context: &str) {
        assert!(!partitions.is_empty(), "{context}: nothing to assert on");
        for partition in partitions {
            let provider = partition
                .table_provider
                .downcast_ref::<CayenneTableProvider>()
                .expect("a Cayenne partition is backed by a CayenneTableProvider");
            assert_eq!(
                provider.has_background_compactor(),
                expected,
                "{context}: background compaction must follow the shared budget"
            );
        }
    }

    /// Each partition provider joins the creating engine's compaction budget
    /// only when one was supplied — on the create path and on the reopen path
    /// alike. Without a budget a partition still compacts on write, but runs no
    /// interval compactor.
    #[tokio::test]
    async fn partitions_join_the_shared_compaction_budget_only_when_it_is_supplied() {
        let fixture = fixture().await;
        let plain = creator_for(&fixture);
        let shared = creator_for(&fixture)
            .with_background_compaction(Arc::new(tokio::sync::Semaphore::new(4)));

        let created_plain = plain
            .create_partition(vec![bucket("solo")])
            .await
            .expect("partition is created without a shared budget");
        assert_background_compaction(&[created_plain], false, "created without a budget");

        let created_shared = shared
            .create_partition(vec![bucket("shared")])
            .await
            .expect("partition is created with a shared budget");
        assert_background_compaction(&[created_shared], true, "created with a budget");

        // Reopening the same two partitions must make the same decision.
        let reopened_plain = plain
            .infer_existing_partitions()
            .await
            .expect("partitions are inferred without a shared budget");
        assert_background_compaction(&reopened_plain, false, "reopened without a budget");

        let reopened_shared = shared
            .infer_existing_partitions()
            .await
            .expect("partitions are inferred with a shared budget");
        assert_background_compaction(&reopened_shared, true, "reopened with a budget");
    }

    /// A created partition must be recoverable: the Hive-style directory exists
    /// on disk and re-opening the table reads back every partition value.
    #[tokio::test]
    async fn created_partitions_round_trip_through_inference() {
        let fixture = fixture().await;
        let creator = creator_for(&fixture);

        for value in ["alpha", "beta"] {
            creator
                .create_partition(vec![bucket(value)])
                .await
                .expect("partition is created");
        }

        // Partition values are encoded into the directory name, so assert the
        // shape and the count rather than a spelling the codec owns.
        let partition_dirs: Vec<String> = std::fs::read_dir(&fixture.base_path)
            .expect("the table directory is readable")
            .map(|entry| {
                entry
                    .expect("the directory entry is readable")
                    .file_name()
                    .to_string_lossy()
                    .to_string()
            })
            .filter(|name| name.starts_with("bucket="))
            .collect();
        assert_eq!(
            partition_dirs.len(),
            2,
            "one Hive-style directory per created partition, got {partition_dirs:?}"
        );

        let inferred = creator
            .infer_existing_partitions()
            .await
            .expect("partitions are inferred");
        let mut values: Vec<String> = inferred
            .iter()
            .map(|partition| match partition.partition_values.as_slice() {
                [ScalarValue::Utf8(Some(value))] => value.clone(),
                other => panic!("expected one Utf8 partition value, got {other:?}"),
            })
            .collect();
        values.sort();
        assert_eq!(values, vec!["alpha".to_string(), "beta".to_string()]);
    }

    /// The slice a real partitioned table exports must restore into a fresh
    /// metastore that the runtime can then *open*: `infer_existing_partitions`
    /// resolves each `cayenne_partition` row to its own child `cayenne_table`
    /// row, and a restore that dropped those children leaves a table whose
    /// every partition fails to open with `TableNotFound`.
    ///
    /// This drives the production surface end to end — the catalog's real
    /// `create_partition`, `export_dataset_slice`, and `import_dataset_slice`,
    /// the same three the snapshot engine calls — rather than hand-built
    /// metastore rows, so the child's name, path, and `table_id` are whatever
    /// the runtime actually writes.
    #[tokio::test]
    async fn a_restored_partitioned_table_opens_every_partition() {
        let source = fixture().await;
        let creator = creator_for(&source);
        for value in ["alpha", "beta"] {
            creator
                .create_partition(vec![bucket(value)])
                .await
                .expect("partition is created");
        }

        let restored = restore_on_a_fresh_node(&source).await;

        let mut values: Vec<String> = creator_for(&restored)
            .infer_existing_partitions()
            .await
            .expect("every restored partition opens")
            .iter()
            .map(|partition| match partition.partition_values.as_slice() {
                [ScalarValue::Utf8(Some(value))] => value.clone(),
                other => panic!("expected one Utf8 partition value, got {other:?}"),
            })
            .collect();
        values.sort();
        assert_eq!(values, vec!["alpha".to_string(), "beta".to_string()]);
    }

    /// The directory `export_dataset_slice` anchors `fixture`'s paths to.
    fn anchor_of(fixture: &Fixture) -> PathBuf {
        fixture
            .base_path
            .parent()
            .expect("the table directory has a parent")
            .to_path_buf()
    }

    /// Export `source` and import it on a fresh node: its own metastore, its
    /// own data directory. Nothing is copied across — the slice alone has to
    /// describe the dataset well enough for every partition to open.
    async fn restore_on_a_fresh_node(source: &Fixture) -> Fixture {
        let slice = source
            .catalog
            .export_dataset_slice(TABLE, &anchor_of(source))
            .await
            .expect("the partitioned dataset exports");

        let restored_tmp = TempDir::new().expect("tempdir");
        let restored_anchor = restored_tmp.path().to_path_buf();
        let restored_catalog: Arc<dyn MetadataCatalog> = Arc::new(
            CayenneCatalog::new(format!(
                "sqlite://{}",
                restored_anchor.join("meta.db").display()
            ))
            .expect("catalog opens"),
        );
        restored_catalog
            .init()
            .await
            .expect("catalog schema initializes");
        restored_catalog
            .import_dataset_slice(&slice, &restored_anchor)
            .await
            .expect("the slice imports into a fresh metastore");

        let restored_table_id = restored_catalog
            .get_table(TABLE)
            .await
            .expect("the restored parent is registered")
            .table_id;
        Fixture {
            catalog: restored_catalog,
            table_id: restored_table_id,
            schema: Arc::clone(&source.schema),
            base_path: restored_anchor.join(TABLE),
            runtime_env: Arc::clone(&source.runtime_env),
            _tmp: restored_tmp,
        }
    }

    /// The child table name this build gives the partition holding `value`.
    fn current_child(value: &str) -> String {
        let [current, _legacy] =
            crate::partition_naming::partition_child_candidate_names(TABLE, &[value.to_string()]);
        current
    }

    /// The partition value whose legacy-scheme child name is `x`'s
    /// current-scheme one: `x`'s child name with the parent's prefix removed.
    fn value_colliding_with_x() -> String {
        current_child("x")
            .strip_prefix(&format!("{TABLE}_"))
            .expect("a child name starts with its parent's")
            .to_string()
    }

    /// Register a partition the way an older runtime wrote one — its value as
    /// the raw string — rooted at `dir` under the table, with a child table
    /// under each of `children`.
    async fn legacy_partition(fixture: &Fixture, value: &str, dir: &str, children: &[&str]) {
        let path = fixture.base_path.join(dir);
        tokio::fs::create_dir_all(&path)
            .await
            .expect("the partition directory is created");
        let path = path.to_string_lossy().to_string();
        fixture
            .catalog
            .add_partition(PartitionMetadata::new_composite(
                fixture.table_id.clone(),
                vec!["bucket".to_string()],
                vec![value.to_string()],
                path.clone(),
                false,
            ))
            .await
            .unwrap_or_else(|error| panic!("the partition {value} is registered: {error}"));
        for child in children {
            creator_for(fixture)
                .partition_table_builder()
                .create(CreateTableOptions {
                    table_name: (*child).to_string(),
                    schema: Arc::clone(&fixture.schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: path.clone(),
                    partition_column: None,
                    vortex_config: VortexConfig::default(),
                })
                .await
                .unwrap_or_else(|error| panic!("the child {child} is created: {error}"));
        }
    }

    /// Each partition's value and the name of the child table it opened,
    /// sorted.
    fn opened_children(partitions: &[Partition]) -> Vec<(String, String)> {
        let mut opened: Vec<(String, String)> = partitions
            .iter()
            .map(|partition| {
                let [ScalarValue::Utf8(Some(value))] = partition.partition_values.as_slice() else {
                    panic!(
                        "expected one Utf8 partition value, got {:?}",
                        partition.partition_values
                    );
                };
                let child = partition
                    .table_provider
                    .downcast_ref::<CayenneTableProvider>()
                    .expect("a Cayenne partition")
                    .table_name()
                    .to_string();
                (value.clone(), child)
            })
            .collect();
        opened.sort();
        opened
    }

    /// One partition's current-scheme child name can equal another's
    /// legacy-scheme name. With each partition holding its own current-scheme
    /// child, a restored partition still opens its own — which holds only
    /// while the slice validator that accepts the restore and
    /// `infer_existing_partitions` try a partition's names in the same order.
    #[tokio::test]
    async fn a_restored_partition_opens_its_own_child_when_child_names_collide() {
        let source = fixture().await;
        let colliding = value_colliding_with_x();
        legacy_partition(&source, "x", "kx", &[&current_child("x")]).await;
        legacy_partition(&source, &colliding, "kc", &[&current_child(&colliding)]).await;

        let restored = restore_on_a_fresh_node(&source).await;
        let partitions = creator_for(&restored)
            .infer_existing_partitions()
            .await
            .expect("every restored partition opens");

        assert_eq!(
            opened_children(&partitions),
            vec![
                (colliding.clone(), current_child(&colliding)),
                ("x".to_string(), current_child("x")),
            ]
        );
    }

    /// The other side of the same collision: `x`'s current-scheme child, which
    /// is also the colliding partition's legacy-scheme name, and no child of
    /// the colliding partition's own. The runtime opens `x`'s child for both
    /// partitions, so the colliding one reads `x`'s rows — and the export that
    /// would carry the dataset to another node is refused rather than
    /// restoring that.
    #[tokio::test]
    async fn a_dataset_whose_partitions_open_one_child_does_not_export() {
        let source = fixture().await;
        let colliding = value_colliding_with_x();
        let x_child = current_child("x");
        legacy_partition(&source, "x", "shared", &[&x_child, &format!("{TABLE}_x")]).await;
        legacy_partition(&source, &colliding, "shared", &[]).await;

        let partitions = creator_for(&source)
            .infer_existing_partitions()
            .await
            .expect("both partitions open");
        assert_eq!(
            opened_children(&partitions),
            vec![
                (colliding, x_child.clone()),
                ("x".to_string(), x_child.clone())
            ],
            "the runtime resolves both partitions to one child"
        );

        let error = source
            .catalog
            .export_dataset_slice(TABLE, &anchor_of(&source))
            .await
            .expect_err("a dataset two of whose partitions open one child must not export");
        assert!(
            error
                .to_string()
                .contains(&format!("would both open the child table '{x_child}'")),
            "{error}"
        );
    }

    /// One value per `partition_by` expression, no more and no fewer.
    #[tokio::test]
    async fn partition_values_must_match_the_partition_by_arity() {
        let fixture = fixture().await;
        let creator = creator_for(&fixture);

        let empty = creator
            .create_partition(vec![])
            .await
            .expect_err("no partition values must be rejected");
        assert!(
            empty.to_string().contains("At least one partition value"),
            "unexpected error for zero values: {empty}"
        );

        let too_many = creator
            .create_partition(vec![bucket("alpha"), bucket("beta")])
            .await
            .expect_err("surplus partition values must be rejected");
        assert!(
            too_many
                .to_string()
                .contains("Expected 1 partition values but got 2"),
            "unexpected error for surplus values: {too_many}"
        );
    }

    /// A partition value is hex-encoded into a single path component before it
    /// reaches the filesystem, so no character a user can write — a `#`, a path
    /// separator, a parent-directory reference — can escape or split the
    /// directory name. This is what makes every value legal on a local
    /// filesystem, and it is the property to keep if the encoding ever changes.
    #[tokio::test]
    async fn a_path_hostile_partition_value_becomes_one_safe_directory_component() {
        let fixture = fixture().await;
        let creator = creator_for(&fixture);

        let hostile = ["abcdef#123", "a/b", "..", "x=y", "with space"];
        for value in hostile {
            // The path the creator computes, before the filesystem sees it: a
            // value that kept a separator would nest below the table directory
            // rather than sit directly in it, and `read_dir` below could not
            // tell the difference — it only ever reports the first component.
            let partition_dir = creator
                .partition_dir(&[bucket(value)])
                .unwrap_or_else(|e| panic!("'{value}' must map to a partition directory: {e}"));
            assert_eq!(
                partition_dir.parent(),
                Some(fixture.base_path.as_path()),
                "'{value}' must name a direct child of the table directory, got {partition_dir:?}"
            );

            creator
                .create_partition(vec![bucket(value)])
                .await
                .unwrap_or_else(|e| panic!("'{value}' must be a legal partition value: {e}"));
        }

        let partition_dirs: Vec<String> = std::fs::read_dir(&fixture.base_path)
            .expect("the table directory is readable")
            .map(|entry| {
                entry
                    .expect("the directory entry is readable")
                    .file_name()
                    .to_string_lossy()
                    .to_string()
            })
            .filter(|name| name.starts_with("bucket="))
            .collect();
        assert_eq!(
            partition_dirs.len(),
            hostile.len(),
            "one directory per created partition, got {partition_dirs:?}"
        );
        for name in &partition_dirs {
            let encoded = name
                .strip_prefix("bucket=")
                .expect("the directory name is Hive-style");
            assert!(
                encoded
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'_'),
                "'{name}' must be a single path-safe component"
            );
        }

        let mut values: Vec<String> = creator
            .infer_existing_partitions()
            .await
            .expect("partitions are inferred")
            .iter()
            .map(|partition| match partition.partition_values.as_slice() {
                [ScalarValue::Utf8(Some(value))] => value.clone(),
                other => panic!("expected one Utf8 partition value, got {other:?}"),
            })
            .collect();
        values.sort();
        let mut expected: Vec<String> = hostile.iter().map(ToString::to_string).collect();
        expected.sort();
        assert_eq!(
            values, expected,
            "every encoded value must read back exactly as written"
        );
    }

    /// Dropping a partitioned table must drop its per-partition child tables
    /// with it. A surviving child keeps its own stored schema and file manifest,
    /// so a later recreate of the parent silently reattaches to the old schema
    /// and to a manifest whose data files were deleted (#12999).
    #[tokio::test]
    async fn dropping_the_parent_drops_its_partition_child_tables() {
        let fixture = fixture().await;
        let creator = creator_for(&fixture);
        for value in ["a", "b"] {
            creator
                .create_partition(vec![bucket(value)])
                .await
                .unwrap_or_else(|error| panic!("partition {value} is created: {error}"));
        }

        let before = fixture
            .catalog
            .list_table_names()
            .await
            .expect("table names are listed before the drop");
        let children_before = before.iter().filter(|name| name.as_str() != TABLE).count();
        assert_eq!(
            children_before, 2,
            "the fixture must actually register a child table per partition, got {before:?}"
        );

        assert!(
            fixture
                .catalog
                .drop_table(TABLE)
                .await
                .expect("the parent drops"),
            "the parent table existed, so the drop reports it was dropped"
        );

        let after = fixture
            .catalog
            .list_table_names()
            .await
            .expect("table names are listed after the drop");
        assert!(
            after.is_empty(),
            "no table may outlive the parent drop, found {after:?}"
        );
    }

    /// An unpartitioned table has no `cayenne_partition` rows, so the cascade
    /// must be a no-op rather than matching a same-prefixed sibling table.
    #[tokio::test]
    async fn dropping_a_table_leaves_an_unrelated_same_prefix_table_alone() {
        let fixture = fixture().await;
        let sibling = format!("{TABLE}_p0000");
        unrelated_table(&fixture, &sibling, "sibling").await;

        assert!(
            fixture
                .catalog
                .drop_table(TABLE)
                .await
                .expect("the parent drops")
        );

        let after = fixture
            .catalog
            .list_table_names()
            .await
            .expect("table names are listed after the drop");
        assert_eq!(
            after,
            vec![sibling],
            "a table that is not a partition of the dropped table must survive"
        );
    }

    /// The legacy child-name convention (`{parent}_{values}`) can also spell a
    /// table an operator accelerated separately into the same metastore —
    /// partitioning `events` by year spells `events_2024`. Dropping the parent
    /// must not take that table with it, so a name match only counts when the row
    /// is rooted at the partition's own directory.
    #[tokio::test]
    async fn a_table_colliding_with_the_legacy_partition_name_is_not_dropped() {
        let fixture = fixture().await;
        let creator = creator_for(&fixture);
        creator
            .create_partition(vec![bucket("a")])
            .await
            .expect("partition a is created");

        // Exactly the legacy name this partition would carry, rooted elsewhere.
        // Derived from the catalog's own partition row rather than spelled by
        // hand: the recorded values are encoded, so a hand-written name would
        // collide with nothing and the test would pass without exercising the
        // guard at all.
        let partitions = fixture
            .catalog
            .get_partitions(&fixture.table_id)
            .await
            .expect("the partition is recorded");
        let [partition] = partitions.as_slice() else {
            panic!("expected exactly one partition, got {partitions:?}");
        };
        let impostor = crate::partition_naming::legacy_partition_child_table_name(
            TABLE,
            &partition.partition_values,
        );
        unrelated_table(&fixture, &impostor, "unrelated").await;

        assert!(
            fixture
                .catalog
                .drop_table(TABLE)
                .await
                .expect("the parent drops")
        );

        let after = fixture
            .catalog
            .list_table_names()
            .await
            .expect("table names are listed after the drop");
        assert_eq!(
            after,
            vec![impostor],
            "the real partition child must go and the name-alike must stay"
        );
    }

    /// Regression test for #12959: a filter on a non-partition column must reach
    /// every partition's `scan()`. Withheld, it is only re-applied above the
    /// union, and each partition loses file pruning, mem-tier pruning, primary
    /// key point-lookup detection, and its secondary indexes.
    #[tokio::test]
    async fn a_non_partition_filter_reaches_every_partition_scan() {
        use datafusion::arrow::util::pretty::pretty_format_batches;
        use datafusion::catalog::TableProvider as _;
        use datafusion::prelude::lit;
        use runtime_table_partition::provider::PartitionTableProvider;

        let fixture = fixture().await;
        let partition_by = vec![PartitionedBy {
            name: "bucket".to_string(),
            expression: col("bucket"),
        }];
        let provider = Arc::new(
            PartitionTableProvider::new(
                Arc::new(creator_for(&fixture)),
                partition_by,
                Arc::clone(&fixture.schema),
            )
            .await
            .expect("the partitioned table opens"),
        );

        let data_filter = col("id").eq(lit(3_i64));
        let partition_filter = col("bucket").eq(lit("a"));
        let mixed_filter = col("bucket").eq(lit("a")).or(col("id").eq(lit(4_i64)));
        assert_eq!(
            provider
                .supports_filters_pushdown(&[&data_filter, &partition_filter, &mixed_filter])
                .expect("pushdown is classified"),
            vec![
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Exact,
                TableProviderFilterPushDown::Inexact,
            ],
            "only a filter partition pruning fully resolves may be Exact"
        );

        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::clone(&provider) as _)
            .expect("the table registers");
        ctx.sql("INSERT INTO t VALUES (1, 'a'), (2, 'a'), (3, 'b'), (4, 'b'), (5, 'c')")
            .await
            .expect("the insert plans")
            .collect()
            .await
            .expect("the insert runs");

        let plan = ctx
            .sql("SELECT id FROM t WHERE id = 3")
            .await
            .expect("the query plans")
            .into_optimized_plan()
            .expect("the plan optimizes");
        let plan = plan.display_indent().to_string();
        assert!(
            plan.contains("partial_filters=[t.id = Int64(3)]"),
            "the non-partition filter must be handed to scan():\n{plan}"
        );

        for (sql, expected) in [
            (
                "SELECT id FROM t WHERE id = 3",
                "+----+\n| id |\n+----+\n| 3  |\n+----+",
            ),
            (
                "SELECT id FROM t WHERE bucket = 'a' OR id = 4 ORDER BY id",
                "+----+\n| id |\n+----+\n| 1  |\n| 2  |\n| 4  |\n+----+",
            ),
            (
                "SELECT id FROM t WHERE bucket = 'b' AND id > 3",
                "+----+\n| id |\n+----+\n| 4  |\n+----+",
            ),
            ("SELECT id FROM t WHERE id > 99", "++\n++"),
        ] {
            let batches = ctx
                .sql(sql)
                .await
                .expect("the query plans")
                .collect()
                .await
                .expect("the query runs");
            let actual = pretty_format_batches(&batches)
                .expect("batches format")
                .to_string();
            assert_eq!(actual, expected, "wrong rows for `{sql}`");
        }
    }
}
