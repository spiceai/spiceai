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
use datafusion::common::DFSchema;
use datafusion::common::arrow::datatypes::SchemaRef;
use datafusion::error::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::TableProviderFilterPushDown;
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
    /// See [`crate::CayenneTableProviderBuilder::with_replica_view_lag`].
    replica_view_lag: std::time::Duration,
    secondary_indexes: Vec<Vec<String>>,
    /// See [`Self::with_automatic_primary_key_index`].
    automatic_primary_key_index: bool,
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
            replica_view_lag: std::time::Duration::ZERO,
            secondary_indexes: Vec::new(),
            automatic_primary_key_index: false,
        }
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

    /// Give every partition the parent dataset's replica view lag. See
    /// [`crate::CayenneTableProviderBuilder::with_replica_view_lag`].
    #[must_use]
    pub fn with_replica_view_lag(mut self, lag: std::time::Duration) -> Self {
        self.replica_view_lag = lag;
        self
    }

    /// Maintain the parent dataset's secondary indexes in every partition. See
    /// [`crate::CayenneTableProviderBuilder::with_secondary_indexes`].
    #[must_use]
    pub fn with_secondary_indexes(mut self, indexes: Vec<Vec<String>>) -> Self {
        self.secondary_indexes = indexes;
        self
    }

    /// Give every partition the automatic primary-key index the parent dataset
    /// takes, so each validates its writes' keys through it. See
    /// [`crate::CayenneTableProviderBuilder::with_automatic_primary_key_index`].
    #[must_use]
    pub fn with_automatic_primary_key_index(mut self) -> Self {
        self.automatic_primary_key_index = true;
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
        .with_scan_view_reuse(self.scan_view_reuse)
        .with_replica_view_lag(self.replica_view_lag)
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
        if self.automatic_primary_key_index {
            builder = builder.with_automatic_primary_key_index();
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

    fn partition_dir(&self, partition_values: &[ScalarValue]) -> Result<PathBuf, creator::Error> {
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

#[async_trait]
impl PartitionCreator for CayennePartitionCreator {
    fn dataset_name(&self) -> &str {
        &self.table_name
    }

    fn primary_key(&self) -> &[String] {
        &self.primary_key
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

        let partition_dir = self.partition_dir(&partition_values)?;
        let partition_path = partition_dir.to_string_lossy().to_string();

        let partition_value_strings: Vec<String> = partition_values
            .iter()
            .map(encode_key)
            .collect::<Result<Vec<_>, _>>()
            .boxed()
            .context(creator::CreatePartitionSnafu)?;

        tracing::debug!("creating Cayenne partition at {partition_path}");
        tokio::fs::create_dir_all(&partition_dir)
            .await
            .boxed()
            .context(creator::CreatePartitionSnafu)?;

        // For local FS, sync the parent (table base_path) after creating a new
        // partition sub-directory so its directory entry is durable before we
        // record the partition in the catalog via add_partition. This follows
        // the same uniform contract as snapshot directories, _partitioned_wal/,
        // deletions/ subdirs, and initial table creation.
        if self.object_store_config.is_none()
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

        for partition_meta in partitions {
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
                .verify_existing_stored_data_files(
                    cayenne_table.table_name(),
                    self.vortex_config.verifies_data_file_digests(),
                )
                .await
                .map_err(|error| creator::Error::InferringPartitions {
                    source: Box::new(error),
                })?;

            let table_provider = Arc::new(cayenne_table);
            self.init_partition_provider(&table_provider);
            result.push(Partition {
                partition_values,
                table_provider,
            });
        }

        Ok(result)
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

    /// [`creator_for`] with `id` as the partitions' primary key, which an
    /// append upserts on.
    fn keyed_creator_for(fixture: &Fixture) -> CayennePartitionCreator {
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
            vec!["id".to_string()],
            Some(
                datafusion_table_providers::util::on_conflict::OnConflict::Upsert(
                    datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
                        "id".to_string(),
                    ]),
                ),
            ),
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

    /// Every partition, created or reopened, serves another instance's writes
    /// with the parent dataset's replica view lag, and a creator given none
    /// keeps its partitions strict.
    #[tokio::test]
    async fn partitions_take_the_parent_datasets_replica_view_lag() {
        let fixture = fixture().await;
        let lag = std::time::Duration::from_millis(250);
        let cases = [
            (creator_for(&fixture), std::time::Duration::ZERO, "strict"),
            (
                creator_for(&fixture).with_replica_view_lag(lag),
                lag,
                "lagged",
            ),
        ];
        for (creator, expected, name) in cases {
            let created = creator
                .create_partition(vec![bucket(name)])
                .await
                .expect("partition is created");
            let reopened = creator
                .infer_existing_partitions()
                .await
                .expect("partitions are inferred");
            for partition in std::iter::once(&created).chain(&reopened) {
                let provider = partition
                    .table_provider
                    .downcast_ref::<CayenneTableProvider>()
                    .expect("a Cayenne partition is backed by a CayenneTableProvider");
                assert_eq!(
                    provider.replica_view_lag(),
                    expected,
                    "{name}: a partition's replica view lag"
                );
            }
        }
    }

    /// Every partition, created or reopened, of a creator given the automatic
    /// primary-key index carries a lookup index on its key, through which its
    /// writes validate their keys; a creator given none builds no index.
    #[tokio::test]
    async fn partitions_take_the_automatic_primary_key_index_when_given_it() {
        let fixture = fixture().await;
        let cases = [
            (keyed_creator_for(&fixture), false, "plain"),
            (
                keyed_creator_for(&fixture).with_automatic_primary_key_index(),
                true,
                "indexed",
            ),
        ];
        for (creator, expected, name) in cases {
            let created = creator
                .create_partition(vec![bucket(name)])
                .await
                .expect("partition is created");
            let reopened = creator
                .infer_existing_partitions()
                .await
                .expect("partitions are inferred");
            let reopened: Vec<_> = reopened
                .iter()
                .filter(|partition| partition.partition_values == [bucket(name)])
                .collect();
            assert_eq!(reopened.len(), 1, "{name}: the partition is reopened");
            for partition in std::iter::once(&created).chain(reopened) {
                let provider = partition
                    .table_provider
                    .downcast_ref::<CayenneTableProvider>()
                    .expect("a Cayenne partition is backed by a CayenneTableProvider");
                assert_eq!(
                    provider.lookup_index_counters().is_some(),
                    expected,
                    "{name}: whether a partition carries a lookup index on its key"
                );
            }
        }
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
