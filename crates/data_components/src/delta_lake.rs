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

use arrow::array::{Array, make_array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use arrow_tools::type_rewrite::relabel_array_data;
use async_trait::async_trait;
use aws_sdk_credential_bridge;
use chrono::TimeZone;
use datafusion::catalog::Session;
use datafusion::catalog::memory::DataSourceExec;
use datafusion::common::TableReference;
use datafusion::common::parquet_config::DFTimeUnit;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, exec_err};
use datafusion::config::TableParquetOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, ParquetAccessPlan, RowGroupAccess,
};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{ColumnarValue, Expr, Operator, TableProviderFilterPushDown, lit};
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use datafusion::parquet::file::metadata::RowGroupMetaData;
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion::scalar::ScalarValue;
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::engine_data::{GetData, RowIndexIterator, TypedGetData};
use delta_kernel::expressions::{
    BinaryExpressionOp, ColumnName, DecimalData, Expression, Scalar, column_name,
};
use delta_kernel::scan::ScanBuilder;
use delta_kernel::scan::state::{DvInfo, ScanFile};
use delta_kernel::schema::{DecimalType, PrimitiveType};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::{
    Engine, ExpressionRef, FilteredRowVisitor, KernelResult, Predicate, SnapshotRef,
};
use delta_kernel_default_engine::DefaultEngine;
use delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use delta_kernel_default_engine::storage::store_from_url_opts;
use indexmap::IndexMap;
use object_store::ObjectMeta;
use pruning::{can_be_evaluted_for_partition_pruning, prune_partitions};
use roaring::RoaringTreemap;
use secrecy::{ExposeSecret, SecretString};
use snafu::prelude::*;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::{LazyLock, RwLock};
use std::{collections::HashMap, sync::Arc};
use tokio::runtime::Handle;
use url::Url;
use util::format_datafusion_error;

use crate::Read;
use crate::parquet_bounds::BoundsHiddenReaderFactory;

mod pruning;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Failed to connect to the Delta Lake Table. Verify the Delta Lake Table configuration is valid, and try again. Received the following error while connecting: {source}"
    ))]
    DeltaTableError { source: delta_kernel::Error },

    #[snafu(display(
        "Delta Lake Table checkpoint files are missing or incorrect. Recreate the checkpoint for the Delta Lake Table and try again. {source}"
    ))]
    DeltaCheckpointError { source: delta_kernel::KernelError },

    #[snafu(display(
        "Failed to plan or execute a Delta Lake table due to the following error: {}",
        format_datafusion_error(source)
    ))]
    DeltaTableExecutionError { source: DataFusionError },

    #[snafu(display(
        "Invalid Delta Lake Table partition value count. The PartitionedFile has a different number of partition values than the number of partition columns."
    ))]
    InvalidPartitionValueCount,

    #[snafu(display(
        "An error has occurred trying to read or update the current snapshot: {source}"
    ))]
    SnapshotLockError {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to load Delta Lake table '{table_url}': column '{column}' has Delta type {data_type}, which Spice cannot read yet. Remove the column from the table or read it through a view that casts it. See: https://spiceai.org/docs/components/data-connectors/delta-lake"
    ))]
    UnsupportedColumnType {
        table_url: String,
        column: String,
        data_type: String,
    },

    #[snafu(display(
        "The Delta Lake table '{table_url}' changed column '{column}' after Spice loaded it: {change}. The query is refused because Spice planned it with the column as it was loaded. Restart Spice to load the new schema. See: https://spiceai.org/docs/components/data-connectors/delta-lake"
    ))]
    SchemaChanged {
        table_url: String,
        column: String,
        change: &'static str,
    },

    #[snafu(display("Failed to create object store for Delta Lake table {table_url}: {source}"))]
    ObjectStore {
        table_url: String,
        source: object_store::Error,
    },

    #[snafu(display(
        "Failed to load Delta Lake table '{table_url}' because loading it stopped unexpectedly. This is a bug in Spice; report it at https://github.com/spiceai/spiceai/issues"
    ))]
    LoadTaskFailed {
        table_url: String,
        source: tokio::task::JoinError,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

pub struct DeltaTableFactory {
    params: HashMap<String, SecretString>,
    io_runtime: Handle,
    table_parquet_options: TableParquetOptions,
}

impl std::fmt::Debug for DeltaTableFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaTableFactory")
            .field("params", &self.params.keys())
            .finish_non_exhaustive()
    }
}

impl DeltaTableFactory {
    #[must_use]
    pub fn new(params: HashMap<String, SecretString>, io_runtime: Handle) -> Self {
        Self {
            params,
            io_runtime,
            table_parquet_options: TableParquetOptions::default(),
        }
    }

    #[must_use]
    pub fn with_table_parquet_options(mut self, opts: TableParquetOptions) -> Self {
        self.table_parquet_options = opts;
        self
    }
}

#[async_trait]
impl Read for DeltaTableFactory {
    async fn table_provider(
        &self,
        table_reference: TableReference,
    ) -> Result<Arc<dyn TableProvider + 'static>, Box<dyn std::error::Error + Send + Sync>> {
        let delta_path = table_reference.table().to_string();
        let delta: DeltaTable = DeltaTable::open(delta_path, self.params.clone(), &self.io_runtime)
            .await
            .boxed()?
            .with_table_parquet_options(self.table_parquet_options.clone());
        Ok(Arc::new(delta))
    }
}

#[derive(Debug)]
pub struct DeltaTable {
    table_url: Url,
    engine: Arc<DefaultEngine<TokioBackgroundExecutor>>,
    parquet_object_store: Arc<dyn object_store::ObjectStore>,
    /// User-facing Arrow schema with logical column names. When the Delta table
    /// uses column mapping (`Name` or `Id` mode), parquet files store data under
    /// physical column names that differ from these logical names.
    arrow_schema: SchemaRef,
    delta_schema: delta_kernel::schema::SchemaRef,
    snapshot: RwLock<SnapshotRef>,
    /// Pre-computed physical schema mapping for column mapping modes (`Name`/`Id`).
    /// `None` when the table uses no column mapping (physical names == logical names).
    physical_schema_mapping: Option<PhysicalSchemaMapping>,
    table_parquet_options: TableParquetOptions,
}

impl DeltaTable {
    /// Opens the Delta table at `table_location`.
    ///
    /// Reading the Delta log blocks the calling thread until the reads finish
    /// (delta-kernel waits on its own background runtime), so the load runs on
    /// the blocking pool. On a Tokio worker it would stall every task queued
    /// behind it, including the tasks that drive the worker's I/O.
    pub async fn open(
        table_location: String,
        options: HashMap<String, SecretString>,
        io_runtime: &Handle,
    ) -> Result<Self> {
        let table_url = table_location.clone();
        let io_runtime = io_runtime.clone();
        let span = tracing::Span::current();
        tokio::task::spawn_blocking(move || {
            span.in_scope(|| Self::from(table_location, options, &io_runtime))
        })
        .await
        .context(LoadTaskFailedSnafu { table_url })?
    }

    /// Opens the Delta table at `table_location` through a pre-built object
    /// store, bypassing the credential resolution in [`DeltaTable::open`].
    ///
    /// Used by Unity Catalog credential vending, where the store
    /// authenticates with vended, refresh-aware credentials. Like
    /// [`DeltaTable::open`], the blocking Delta log read runs on the blocking pool.
    pub async fn open_with_object_store(
        table_location: String,
        object_store: Arc<dyn object_store::ObjectStore>,
    ) -> Result<Self> {
        let table_url = table_location.clone();
        let span = tracing::Span::current();
        tokio::task::spawn_blocking(move || {
            span.in_scope(|| Self::from_object_store(table_location, object_store))
        })
        .await
        .context(LoadTaskFailedSnafu { table_url })?
    }

    /// Blocks until the Delta log is read; async callers use [`DeltaTable::open`].
    fn from(
        table_location: String,
        options: HashMap<String, SecretString>,
        io_runtime: &Handle,
    ) -> Result<Self> {
        let table_url = delta_kernel::try_parse_uri(ensure_folder_location(table_location))
            .map_err(handle_delta_error)?;

        let mut storage_options: HashMap<String, String> = HashMap::new();
        for (key, value) in options {
            match key.as_ref() {
                "token" | "endpoint" | "credential_vending" => {}
                // An unset session-token secret resolves to an empty string; static keys need no token.
                "aws_session_token" if value.expose_secret().is_empty() => {}
                "client_timeout" => {
                    storage_options.insert("timeout".into(), value.expose_secret().to_string());
                }
                _ => {
                    storage_options.insert(key.clone(), value.expose_secret().to_string());
                }
            }
        }

        // For S3 tables without explicit credentials, use the AWS SDK credential bridge so that
        // IAM roles, environment-variable chains, and other SDK-managed auth sources are available
        // for both the delta-kernel engine (log reads) and the parquet reader (data reads).
        let (parquet_object_store, engine) = if table_url.scheme() == "s3" {
            let region = storage_options
                .get("delta_lake_aws_region")
                .or_else(|| storage_options.get("aws_region"))
                .map(ToString::to_string);

            if let Some(sdk_config) = aws_sdk_credential_bridge::should_use_sdk_credentials(
                &storage_options,
                "aws_access_key_id",
                "aws_secret_access_key",
            ) {
                match aws_sdk_credential_bridge::from_s3_url_and_config(
                    &table_url,
                    region,
                    sdk_config.as_ref(),
                    io_runtime.clone(),
                ) {
                    Ok(sdk_store) => {
                        tracing::trace!(
                            "Using AWS SDK credentials provider for Delta Lake table at {table_url}"
                        );
                        let sdk_store: Arc<dyn object_store::ObjectStore> = sdk_store.into();
                        let engine =
                            Arc::new(DefaultEngine::builder(Arc::clone(&sdk_store)).build());
                        (sdk_store, engine)
                    }
                    Err(err) => {
                        tracing::debug!(
                            "Unable to build AWS SDK object store for Delta Lake table at {table_url}: {err}; falling back to delta_kernel credential resolution"
                        );
                        Self::build_default_stores(&table_url, storage_options)?
                    }
                }
            } else {
                // Explicit credentials present — pass them through delta_kernel's built-in resolution.
                Self::build_default_stores(&table_url, storage_options)?
            }
        } else {
            Self::build_default_stores(&table_url, storage_options)?
        };

        Self::with_engine(table_url, engine, parquet_object_store)
    }

    /// Builds the default (non-SDK) object store and delta-kernel engine from `storage_options`.
    #[expect(clippy::type_complexity)]
    fn build_default_stores(
        table_url: &Url,
        storage_options: HashMap<String, String>,
    ) -> Result<(
        Arc<dyn object_store::ObjectStore>,
        Arc<DefaultEngine<TokioBackgroundExecutor>>,
    )> {
        let (parquet_store, _) = object_store::parse_url_opts(
            table_url,
            storage_options
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
        .context(ObjectStoreSnafu {
            table_url: table_url.to_string(),
        })?;
        let parquet_store: Arc<dyn object_store::ObjectStore> = Arc::from(parquet_store);

        let engine = Arc::new(
            DefaultEngine::builder(
                store_from_url_opts(table_url, storage_options).map_err(handle_delta_error)?,
            )
            .build(),
        );

        Ok((parquet_store, engine))
    }

    /// Blocks until the Delta log is read; async callers use
    /// [`DeltaTable::open_with_object_store`].
    fn from_object_store(
        table_location: String,
        object_store: Arc<dyn object_store::ObjectStore>,
    ) -> Result<Self> {
        let table_url = delta_kernel::try_parse_uri(ensure_folder_location(table_location))
            .map_err(handle_delta_error)?;
        // delta-kernel 0.23 removed `DefaultEngine::new`; construct via the
        // builder (mirrors the `DefaultEngine::builder(..).build()` call above).
        let engine = Arc::new(DefaultEngine::builder(Arc::clone(&object_store)).build());
        Self::with_engine(table_url, engine, object_store)
    }

    fn with_engine(
        table_url: Url,
        engine: Arc<DefaultEngine<TokioBackgroundExecutor>>,
        parquet_object_store: Arc<dyn object_store::ObjectStore>,
    ) -> Result<Self> {
        let snapshot = Snapshot::builder_for(table_url.clone())
            .build(engine.as_ref())
            .map_err(handle_delta_error)?;

        let delta_schema = snapshot.schema();
        let column_mapping_mode = snapshot.table_configuration().column_mapping_mode();

        tracing::debug!(
            version = snapshot.version(),
            column_mapping = ?column_mapping_mode,
            "Initializing Delta Lake table at '{table_url}'",
        );

        if let Some((column, data_type)) = first_unsupported_column(&delta_schema) {
            return UnsupportedColumnTypeSnafu {
                table_url: table_url.to_string(),
                column,
                data_type,
            }
            .fail();
        }

        let arrow_schema = Self::get_logical_schema(&snapshot);

        let physical_schema_mapping = if column_mapping_mode == ColumnMappingMode::None {
            None
        } else {
            Some(build_physical_schema_mapping(
                &delta_schema,
                column_mapping_mode,
            ))
        };

        Ok(Self {
            table_url,
            engine,
            parquet_object_store,
            arrow_schema: Arc::new(arrow_schema),
            delta_schema,
            snapshot: RwLock::new(snapshot),
            physical_schema_mapping,
            table_parquet_options: TableParquetOptions::default(),
        })
    }

    #[must_use]
    pub fn with_table_parquet_options(mut self, opts: TableParquetOptions) -> Self {
        self.table_parquet_options = opts;
        self
    }

    fn current_snapshot(&self) -> Result<SnapshotRef> {
        self.snapshot
            .read()
            .map(|snapshot| Arc::clone(&*snapshot))
            .map_err(|e| Error::SnapshotLockError {
                source: format!("Unable to read snapshot {e}").into(),
            })
    }

    /// Stores `latest` unless a concurrent scan already stored a newer version.
    fn store_snapshot(&self, latest: &SnapshotRef) -> Result<()> {
        let mut current = self
            .snapshot
            .write()
            .map_err(|e| Error::SnapshotLockError {
                source: format!("Unable to update snapshot {e}").into(),
            })?;
        if latest.version() > current.version() {
            *current = Arc::clone(latest);
        }
        Ok(())
    }

    /// Builds the logical (user-facing) Arrow schema from the snapshot's delta schema.
    fn get_logical_schema(snapshot: &Snapshot) -> Schema {
        let schema = snapshot.schema();

        let mut fields: Vec<Field> = vec![];
        for field in schema.fields() {
            fields.push(Field::new(
                field.name(),
                // `ColumnMappingMode::None` to always return logical names
                map_delta_data_type_to_arrow_data_type(&field.data_type, ColumnMappingMode::None),
                field.nullable,
            ));
        }

        Schema::new(fields)
    }

    #[expect(clippy::too_many_arguments)]
    fn create_parquet_exec(
        &self,
        projection: Option<&[usize]>,
        limit: Option<usize>,
        schema: &Arc<Schema>,
        partition_cols: &[Field],
        parquet_file_reader_factory: &Arc<dyn ParquetFileReaderFactory>,
        partitioned_files: &[PartitionedFile],
        physical_expr: &Arc<dyn PhysicalExpr>,
        logical_to_physical: &HashMap<String, String>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // this is needed to pass the plan_extension
        let projection = Some(projection.map_or_else(
            || (0..self.arrow_schema.fields().len()).collect::<Vec<_>>(),
            <[usize]>::to_vec,
        ));

        let new_projections = projection.map(|projection| {
            projection
                .iter()
                .map(|&x| {
                    let field = self.arrow_schema.field(x);
                    let name_in_schema = logical_to_physical
                        .get(field.name())
                        .unwrap_or(field.name());

                    if let Ok(i) = schema.index_of(name_in_schema) {
                        return i;
                    }

                    if let Some(i) = partition_cols.iter().position(|r| r == field) {
                        return schema.fields.len() + i;
                    }

                    unreachable!("all projected fields should be mapped to new projected position");
                })
                .collect::<Vec<_>>()
        });
        let table_schema = datafusion_datasource::TableSchema::builder(Arc::clone(schema))
            .with_table_partition_cols(
                partition_cols
                    .iter()
                    .map(|f| Arc::new(f.clone()))
                    .collect::<Vec<_>>(),
            )
            .build();
        // Spark and Databricks write `timestamp` columns as INT96 by default. Read them at the
        // table's microsecond UTC type: as nanoseconds, a value outside 1677-2262 wraps.
        let mut table_parquet_options = self.table_parquet_options.clone();
        table_parquet_options.global.coerce_int96 = Some(DFTimeUnit::Microsecond);
        table_parquet_options.global.coerce_int96_tz =
            Some("UTC".parse().context(DeltaTableExecutionSnafu)?);
        tracing::trace!(?table_parquet_options, "Creating Delta Lake ParquetSource");
        let parquet_source = ParquetSource::new(table_schema)
            .with_table_parquet_options(table_parquet_options)
            .with_parquet_file_reader_factory(Arc::clone(parquet_file_reader_factory))
            .with_predicate(Arc::clone(physical_expr));

        // Matches keying used by `ObjectStoreRegistry::get_url_key`
        // Use BeforeUsername to preserve userinfo (e.g., container name in abfss://container@account.dfs.core.windows.net/)
        let object_store_url = ObjectStoreUrl::parse(format!(
            "{}://{}",
            self.table_url.scheme(),
            &self.table_url[url::Position::BeforeUsername..url::Position::AfterPort]
        ))
        .context(DeltaTableExecutionSnafu)?;

        let file_scan_config_builder =
            FileScanConfigBuilder::new(object_store_url, Arc::new(parquet_source))
                .with_limit(limit)
                .with_projection_indices(new_projections)
                .context(DeltaTableExecutionSnafu)?
                .with_file_group(FileGroup::new(partitioned_files.to_vec()));

        Ok(DataSourceExec::from_data_source(
            file_scan_config_builder.build(),
        ))
    }
}

fn ensure_folder_location(table_location: String) -> String {
    if table_location.ends_with('/') {
        table_location
    } else {
        format!("{table_location}/")
    }
}

/// Builds a [`PhysicalSchemaMapping`] for the given Delta schema and column mapping mode.
///
/// The result contains the physical Arrow schema (with physical column names used in parquet
/// files) and bidirectional name mappings between physical and logical column names.
fn build_physical_schema_mapping(
    delta_schema: &delta_kernel::schema::Schema,
    column_mapping_mode: ColumnMappingMode,
) -> PhysicalSchemaMapping {
    let mut fields = vec![];
    let mut physical_to_logical = HashMap::new();
    let mut logical_to_physical = HashMap::new();

    for field in delta_schema.fields() {
        let physical_name = field.physical_name(column_mapping_mode).to_string();
        let logical_name = field.name().clone();
        physical_to_logical.insert(physical_name.clone(), logical_name.clone());
        logical_to_physical.insert(logical_name, physical_name.clone());
        fields.push(Field::new(
            physical_name,
            map_delta_data_type_to_arrow_data_type(field.data_type(), column_mapping_mode),
            field.nullable,
        ));
    }

    PhysicalSchemaMapping {
        schema: Schema::new(fields),
        column_mapping_mode,
        physical_to_logical,
        logical_to_physical,
    }
}

/// Result of [`build_physical_schema_mapping`]: contains the physical Arrow schema and
/// bidirectional name mappings between physical and logical column names.
#[derive(Debug)]
struct PhysicalSchemaMapping {
    schema: Schema,
    /// The mode the physical names were resolved in, for rewriting nested field names.
    column_mapping_mode: ColumnMappingMode,
    physical_to_logical: HashMap<String, String>,
    logical_to_physical: HashMap<String, String>,
}

/// Rewrites a pushed-down filter from logical to physical names so [`ParquetSource`] can match it
/// against the physical parquet schema.
///
/// Column mapping renames nested fields too: in `name` and `id` mode every struct child is stored
/// under its own physical name (`col-<uuid>`), whether or not it was ever renamed. So a filter on
/// `st['a']` reaches the scan as `get_field(st, 'a')`, and rewriting only the column to its
/// physical name leaves a field name the physical struct does not have. This walks the access
/// path — `get_field` over structs and maps, `array_element` over lists, nested to any depth —
/// through the Delta schema and swaps every struct field name for its physical one.
///
/// An access path the walk cannot follow is left alone below its column, which is still renamed;
/// [`physical_filter`] then drops the conjunct if it does not plan.
fn rewrite_to_physical_names(
    expr: Expr,
    delta_schema: &delta_kernel::schema::StructType,
    column_mapping_mode: ColumnMappingMode,
) -> Result<Expr, DataFusionError> {
    Ok(expr
        .transform_down(
            |e| match physical_access_path(&e, delta_schema, column_mapping_mode)? {
                Some((physical, _)) => {
                    Ok(Transformed::new(physical, true, TreeNodeRecursion::Jump))
                }
                None => Ok(Transformed::no(e)),
            },
        )?
        .data)
}

/// Resolves `expr` as an access path into the table (a column, or `get_field` / `array_element`
/// over one) and returns it rewritten to physical names along with the Delta type it yields.
/// Returns `None` when `expr` is not such a path or names something the schema does not have.
fn physical_access_path<'a>(
    expr: &Expr,
    delta_schema: &'a delta_kernel::schema::StructType,
    column_mapping_mode: ColumnMappingMode,
) -> Result<Option<(Expr, &'a delta_kernel::schema::DataType)>, DataFusionError> {
    use delta_kernel::schema::DataType as DeltaType;

    match expr {
        Expr::Column(col) => Ok(delta_schema.field(col.name()).map(|field| {
            (
                Expr::Column(datafusion::common::Column::new(
                    col.relation.clone(),
                    field.physical_name(column_mapping_mode),
                )),
                field.data_type(),
            )
        })),
        Expr::ScalarFunction(function)
            if function.name() == "get_field" && function.args.len() >= 2 =>
        {
            let Some((base, mut data_type)) =
                physical_access_path(&function.args[0], delta_schema, column_mapping_mode)?
            else {
                return Ok(None);
            };
            let mut args = Vec::with_capacity(function.args.len());
            args.push(base);
            for arg in &function.args[1..] {
                match data_type {
                    DeltaType::Struct(struct_type) => {
                        let Some((name, rename)) = string_literal(arg) else {
                            return Ok(None);
                        };
                        let Some(field) = struct_type.field(name) else {
                            return Ok(None);
                        };
                        args.push(rename(field.physical_name(column_mapping_mode)));
                        data_type = field.data_type();
                    }
                    DeltaType::Map(map_type) => {
                        // A map is indexed by key value, not by field name: keep the key as is.
                        args.push(rewrite_to_physical_names(
                            arg.clone(),
                            delta_schema,
                            column_mapping_mode,
                        )?);
                        data_type = map_type.value_type();
                    }
                    _ => return Ok(None),
                }
            }
            Ok(Some((
                Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(&function.func), args)),
                data_type,
            )))
        }
        Expr::ScalarFunction(function)
            if function.name() == "array_element" && function.args.len() == 2 =>
        {
            let Some((base, DeltaType::Array(array_type))) =
                physical_access_path(&function.args[0], delta_schema, column_mapping_mode)?
            else {
                return Ok(None);
            };
            let index = rewrite_to_physical_names(
                function.args[1].clone(),
                delta_schema,
                column_mapping_mode,
            )?;
            Ok(Some((
                Expr::ScalarFunction(ScalarFunction::new_udf(
                    Arc::clone(&function.func),
                    vec![base, index],
                )),
                array_type.element_type(),
            )))
        }
        _ => Ok(None),
    }
}

/// A field-name literal and a way to build the same kind of literal for another name, so a
/// `Utf8View` field name stays a `Utf8View` after the rewrite.
fn string_literal(expr: &Expr) -> Option<(&str, impl Fn(&str) -> Expr + '_)> {
    let Expr::Literal(value, metadata) = expr else {
        return None;
    };
    let name = match value {
        ScalarValue::Utf8(Some(name))
        | ScalarValue::Utf8View(Some(name))
        | ScalarValue::LargeUtf8(Some(name)) => name.as_str(),
        _ => return None,
    };
    let rename = move |physical: &str| {
        let physical = Some(physical.to_string());
        let value = match value {
            ScalarValue::Utf8View(_) => ScalarValue::Utf8View(physical),
            ScalarValue::LargeUtf8(_) => ScalarValue::LargeUtf8(physical),
            _ => ScalarValue::Utf8(physical),
        };
        Expr::Literal(value, metadata.clone())
    };
    Some((name, rename))
}

/// Plans the pushed-down filters against `schema`, one conjunct at a time.
///
/// Every filter is pushed down [`TableProviderFilterPushDown::Inexact`], so `DataFusion` applies
/// it again above the scan and the scan's copy only prunes. A conjunct that does not plan against
/// the scan's schema is therefore dropped from the pushdown rather than failing the query.
fn physical_filter(
    state: &dyn Session,
    filters: Vec<Expr>,
    schema: &DFSchema,
    to_physical: impl Fn(Expr) -> Result<Expr, DataFusionError>,
) -> Result<Arc<dyn PhysicalExpr>, DataFusionError> {
    let mut planned = Vec::with_capacity(filters.len());
    for filter in filters.into_iter().flat_map(split_conjunction_owned) {
        let rewritten = to_physical(filter.clone())?;
        match state.create_physical_expr(rewritten.clone(), schema) {
            Ok(_) => planned.push(rewritten),
            Err(e) => tracing::debug!(
                "Not pushing filter `{filter}` into the Delta Lake parquet scan; it re-applies above the scan: {e}"
            ),
        }
    }
    state.create_physical_expr(conjunction(planned).unwrap_or_else(|| lit(true)), schema)
}

/// How much of one refusal's rendered text is kept before it is truncated. Long enough to carry
/// any real column name and the clause around it; short enough that a malformed schema naming a
/// column with a megabyte of text cannot turn a refusal into a megabyte of message.
const MAX_RENDERED_CHARS: usize = 512;

/// Renders text the table chose so it stays on one line and still names exactly one column.
///
/// Column and nested field names come out of the Delta schema, so a name holding a newline would
/// split a refusal that [`unmatched_nested_field`] documents — and `refusals_stay_on_one_line`
/// asserts — as a single line, and each fragment would read like an independent failure.
///
/// Control characters are *escaped* rather than replaced, because the operator reads this message
/// to find the column in their own schema: collapsing them to spaces would render the distinct
/// columns `a\tb` and `a b` identically, and name the wrong one half the time. Everything else is
/// passed through, so the quotes and punctuation the refusals put around these names survive.
fn as_one_line(text: &str) -> String {
    // Capped, not `text.len()`: the whole point of `MAX_RENDERED_CHARS` is that a megabyte-scale
    // name never costs a megabyte, and preallocating for the input would spend it anyway. The
    // escapes below can outgrow this, and `String` grows on its own when they do.
    let mut rendered = String::with_capacity(text.len().min(MAX_RENDERED_CHARS));
    for character in text.chars().take(MAX_RENDERED_CHARS) {
        if character.is_control() {
            rendered.extend(character.escape_debug());
        } else {
            rendered.push(character);
        }
    }
    // `nth` rather than `count`: asking how long the whole text is would walk all of it, which is
    // the work the cap exists to avoid.
    if text.chars().nth(MAX_RENDERED_CHARS).is_some() {
        rendered.push('\u{2026}');
    }
    rendered
}

/// The refusal for a scan whose loaded `column` reads differently in the latest snapshot. The
/// name comes out of the table, so it is rendered through [`as_one_line`].
fn schema_changed(table_url: String, column: &str, change: &'static str) -> DataFusionError {
    DataFusionError::External(Box::new(Error::SchemaChanged {
        table_url,
        column: as_one_line(column),
        change,
    }))
}

/// The refusal [`logical_target_in_source_order`] returns, in the shape this connector's other
/// messages take: the table and column that cannot be read, the disagreement, what it costs, and
/// the one action that re-reads the schema. `disagreement` completes "column '<name>' ...".
///
/// Kept on one line in the rendered value — the `\` continuations below strip the newline and the
/// indentation that follows it, which `refusals_stay_on_one_line` holds to. The names the table
/// supplies are rendered through [`as_one_line`] for the same reason.
fn unmatched_nested_field(table_url: &Url, column: &str, disagreement: &str) -> DataFusionError {
    let column = as_one_line(column);
    let disagreement = as_one_line(disagreement);
    DataFusionError::Plan(format!(
        "Failed to read Delta Lake table '{table_url}': column '{column}' {disagreement}, so its \
         fields cannot be matched to their names and the column would be read with its values \
         under the wrong ones. Re-register the dataset so its schema is read from the current \
         table version. See: https://spiceai.org/docs/components/data-connectors/delta-lake"
    ))
}

/// Rebuilds `logical` in `source`'s field order, so it describes the layout `source` already has.
///
/// [`relabel_array_data`] pairs children positionally while permitting renames, so a target whose
/// same-typed sibling fields are ordered differently from the array's is accepted and every child
/// keeps the values it already held, published under another field's name. The Delta column
/// mapping cannot give the rename up — its physical field names are opaque column-mapping ids that
/// never match the logical ones — so the ordering is re-established here instead, which is what
/// lets the positional pairing downstream be sound.
///
/// `physical` supplies the column identity the rename destroys. It and `logical` are two
/// renderings of one walk over the same Delta schema (see
/// [`map_delta_data_type_to_arrow_data_type`], which varies only the name it takes from each
/// field), so the field at a given index in each is the same column. A source field is matched to
/// the physical field of the same name, and the logical field at that index supplies the name,
/// nullability and metadata it is relabelled to. When the two orders already agree — which is
/// every table whose files were written in the order its schema declares — this reproduces
/// `logical` exactly.
///
/// Only `Struct`, `List` and `Map` are walked, because those are the only child-bearing types
/// [`map_delta_data_type_to_arrow_data_type`] builds. Anything else is taken from `logical` whole,
/// but only once `source` and `physical` agree — an unwalked node whose names already differ is
/// refused rather than paired positionally.
///
/// # Errors
///
/// Returns a `DataFusionError` when a source field has no physical field of that name, when two
/// source fields claim the same physical field, when a struct's source and physical field counts
/// disagree, or when an unwalked node's source and physical types differ. Each of those would
/// otherwise be resolved by a positional pairing that nothing checked.
fn logical_target_in_source_order(
    source: &DataType,
    physical: &DataType,
    logical: &DataType,
    table_url: &Url,
    column: &str,
) -> std::result::Result<DataType, DataFusionError> {
    match (source, physical, logical) {
        (
            DataType::Struct(source_fields),
            DataType::Struct(physical_fields),
            DataType::Struct(logical_fields),
        ) => {
            if source_fields.len() != physical_fields.len()
                || physical_fields.len() != logical_fields.len()
            {
                return Err(unmatched_nested_field(
                    table_url,
                    column,
                    &format!(
                        "holds a nested value with {} field(s) where the table's column mapping names {}",
                        source_fields.len(),
                        physical_fields.len(),
                    ),
                ));
            }

            let mut claimed = vec![false; physical_fields.len()];
            let mut fields = Vec::with_capacity(source_fields.len());
            for source_field in source_fields {
                let Some(index) = physical_fields
                    .iter()
                    .position(|physical_field| physical_field.name() == source_field.name())
                else {
                    return Err(unmatched_nested_field(
                        table_url,
                        column,
                        &format!(
                            "holds a nested field '{}' that the table's column mapping does not name",
                            source_field.name(),
                        ),
                    ));
                };

                // `position` yields the first match, so two source fields sharing a name would
                // both take the same logical name and one column's values would be published
                // twice while the other's were dropped.
                if std::mem::replace(&mut claimed[index], true) {
                    return Err(unmatched_nested_field(
                        table_url,
                        column,
                        &format!("holds two nested fields named '{}'", source_field.name()),
                    ));
                }

                fields.push(logical_field_in_source_order(
                    source_field,
                    &physical_fields[index],
                    &logical_fields[index],
                    table_url,
                    column,
                )?);
            }

            Ok(DataType::Struct(fields.into()))
        }
        (
            DataType::List(source_item),
            DataType::List(physical_item),
            DataType::List(logical_item),
        ) => Ok(DataType::List(Arc::new(logical_field_in_source_order(
            source_item,
            physical_item,
            logical_item,
            table_url,
            column,
        )?))),
        (
            DataType::Map(source_entries, _),
            DataType::Map(physical_entries, _),
            DataType::Map(logical_entries, logical_sorted),
        ) => Ok(DataType::Map(
            Arc::new(logical_field_in_source_order(
                source_entries,
                physical_entries,
                logical_entries,
                table_url,
                column,
            )?),
            // The `sorted` flag is not a field name, so it is carried as `logical` declares it
            // exactly as before; a disagreement over it is `relabel_array_data`'s to refuse.
            *logical_sorted,
        )),
        // A node this does not walk carries no nested field names to reorder, so `logical` can
        // only be taken whole once `source` is known to spell its own names the way `physical`
        // does. That equality is what makes the pairing sound, and it holds for every type the
        // Delta mapper builds: it renders leaves identically in both modes, and the three
        // child-bearing types it can produce are walked above.
        _ if source == physical => Ok(logical.clone()),
        // Refused rather than relabelled on a pairing nothing checked: a nested name that
        // reaches here is one this walk cannot match to a logical name, and guessing it
        // positionally is how values end up under the wrong column.
        _ => Err(unmatched_nested_field(
            table_url,
            column,
            &format!("holds a {source} the table's column mapping describes as a {physical}"),
        )),
    }
}

/// One field of [`logical_target_in_source_order`]'s result: everything but the child type is
/// taken from `logical`, so a source and logical field that already agree rebuild identically.
fn logical_field_in_source_order(
    source: &Field,
    physical: &Field,
    logical: &Field,
    table_url: &Url,
    column: &str,
) -> std::result::Result<Field, DataFusionError> {
    Ok(Field::new(
        logical.name(),
        logical_target_in_source_order(
            source.data_type(),
            physical.data_type(),
            logical.data_type(),
            table_url,
            column,
        )?,
        logical.is_nullable(),
    )
    .with_metadata(logical.metadata().clone()))
}

/// Builds a [`ProjectionExec`] that renames columns from physical names back to logical names.
///
/// For columns with nested types (Struct, List, Map) where the physical and logical data types
/// differ (because nested field names are also physical), wraps the column in a
/// [`RelabelFieldsExpr`] to recursively rename nested struct/list/map field names. A
/// `CastExpr` can no longer be used for this: `DataFusion` 53 rejects a struct-to-struct
/// cast whose source and target fields share no names (the physical names are opaque
/// column-mapping ids), so the rename must be done as a metadata-only relabel instead.
fn build_column_mapping_projection(
    exec: Arc<dyn ExecutionPlan>,
    mapping: &PhysicalSchemaMapping,
    logical_schema: &SchemaRef,
    table_url: &Url,
) -> std::result::Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let exec_schema = exec.schema();
    let projection_expr: Vec<(Arc<dyn PhysicalExpr>, String)> = exec_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let logical_name = mapping
                .physical_to_logical
                .get(field.name())
                .cloned()
                .unwrap_or_else(|| field.name().clone());

            // If the logical field has a different data type (nested field names differ),
            // relabel the nested struct/list/map field names from physical to logical.
            let expr: Arc<dyn PhysicalExpr> = match logical_schema.field_with_name(&logical_name) {
                Ok(logical_field) if field.data_type() != logical_field.data_type() => {
                    // Only a column the mapping named can get here: a partition column is absent
                    // from `physical_to_logical`, so it keeps its own name and compares equal to
                    // the logical field of that name.
                    let physical_field =
                        mapping.schema.field_with_name(field.name()).map_err(|_| {
                            unmatched_nested_field(
                                table_url,
                                &logical_name,
                                &format!(
                                    "is read from a file field '{}' the table's column mapping does not name",
                                    field.name(),
                                ),
                            )
                        })?;

                    // The relabel pairs children positionally, so the target has to be in the
                    // order the scan produces rather than the order the schema declares.
                    let target = logical_target_in_source_order(
                        field.data_type(),
                        physical_field.data_type(),
                        logical_field.data_type(),
                        table_url,
                        &logical_name,
                    )?;

                    Arc::new(RelabelFieldsExpr::new(
                        Arc::new(Column::new(field.name(), i)),
                        target,
                    ))
                }
                _ => Arc::new(Column::new(field.name(), i)),
            };

            Ok((expr, logical_name))
        })
        .collect::<std::result::Result<Vec<_>, DataFusionError>>()?;

    Ok(Arc::new(ProjectionExec::try_new(projection_expr, exec)?))
}

/// Physical expression that renames the (possibly nested) field names of its
/// input array to `target_type` without changing any values. Used by Delta
/// column mapping to map physical field names back to logical names; replaces a
/// `CastExpr`, which `DataFusion` 53 rejects for structs whose physical and
/// logical field names don't overlap.
#[derive(Debug, Clone, Eq)]
struct RelabelFieldsExpr {
    arg: Arc<dyn PhysicalExpr>,
    target_type: DataType,
}

impl RelabelFieldsExpr {
    fn new(arg: Arc<dyn PhysicalExpr>, target_type: DataType) -> Self {
        Self { arg, target_type }
    }
}

impl PartialEq for RelabelFieldsExpr {
    fn eq(&self, other: &Self) -> bool {
        self.arg.eq(&other.arg) && self.target_type.eq(&other.target_type)
    }
}

impl std::hash::Hash for RelabelFieldsExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.arg.hash(state);
        self.target_type.hash(state);
    }
}

impl std::fmt::Display for RelabelFieldsExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RELABEL({} AS {})", self.arg, self.target_type)
    }
}

impl PhysicalExpr for RelabelFieldsExpr {
    fn data_type(&self, _input_schema: &Schema) -> std::result::Result<DataType, DataFusionError> {
        Ok(self.target_type.clone())
    }

    fn nullable(&self, input_schema: &Schema) -> std::result::Result<bool, DataFusionError> {
        self.arg.nullable(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> std::result::Result<ColumnarValue, DataFusionError> {
        let array = self.arg.evaluate(batch)?.into_array(batch.num_rows())?;
        let relabeled = make_array(
            relabel_array_data(array.to_data(), &self.target_type)
                .map_err(DataFusionError::from)?,
        );
        Ok(ColumnarValue::Array(relabeled))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.arg]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> std::result::Result<Arc<dyn PhysicalExpr>, DataFusionError> {
        Ok(Arc::new(RelabelFieldsExpr::new(
            Arc::clone(&children[0]),
            self.target_type.clone(),
        )))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

/// The first loaded column that the `latest` schema no longer reads the same way, and how it
/// changed. A scan reads the latest snapshot but plans with the loaded schema, so a column that
/// was dropped, renamed, dropped and added again (a new physical name) or given another type
/// would read the wrong values. Columns and nested fields added after loading, and metadata other
/// than physical names, change nothing for the loaded ones. A dropped top-level NOT NULL is
/// checked by [`first_dropped_not_null`].
fn first_changed_column(
    loaded: &delta_kernel::schema::StructType,
    loaded_mode: ColumnMappingMode,
    latest: &delta_kernel::schema::StructType,
    latest_mode: ColumnMappingMode,
) -> Option<(String, &'static str)> {
    loaded.fields().find_map(|field| {
        let change = match latest.field(field.name()) {
            None => "it was dropped or renamed",
            Some(now) if now.physical_name(latest_mode) != field.physical_name(loaded_mode) => {
                if loaded_mode == latest_mode {
                    "it was dropped and added again"
                } else {
                    "the table's column mapping changed"
                }
            }
            Some(now)
                if !type_reads_the_same(
                    field.data_type(),
                    loaded_mode,
                    now.data_type(),
                    latest_mode,
                ) =>
            {
                "its type or a field inside it changed"
            }
            Some(_) => return None,
        };
        Some((field.name().clone(), change))
    })
}

/// The first loaded column, or field reached through NOT NULL structs, that was NOT NULL and is
/// nullable in the `latest` schema, as a dotted path. The planner turns a NULL test on a
/// non-nullable value into a constant and drops the column from the scan, so this is checked on
/// every loaded column, not only the ones a scan reads. A field under a nullable struct reads as
/// nullable already, so it is not checked.
fn first_dropped_not_null(
    loaded: &delta_kernel::schema::StructType,
    latest: &delta_kernel::schema::StructType,
) -> Option<String> {
    loaded.fields().find_map(|field| {
        latest
            .field(field.name())
            .and_then(|now| dropped_not_null_path(field, now))
    })
}

fn dropped_not_null_path(
    loaded: &delta_kernel::schema::StructField,
    latest: &delta_kernel::schema::StructField,
) -> Option<String> {
    use delta_kernel::schema::DataType as D;
    if loaded.nullable {
        return None;
    }
    if latest.nullable {
        return Some(loaded.name().clone());
    }
    match (loaded.data_type(), latest.data_type()) {
        (D::Struct(loaded_fields), D::Struct(latest_fields)) => {
            first_dropped_not_null(loaded_fields, latest_fields)
                .map(|path| format!("{}.{path}", loaded.name()))
        }
        _ => None,
    }
}

/// Whether values of the `latest` type read into the `loaded` one: every loaded struct field is
/// still there under the same physical name, with a type that reads the same and no NOT NULL
/// dropped, and an array or map that had no NULL elements still has none.
fn type_reads_the_same(
    loaded: &delta_kernel::schema::DataType,
    loaded_mode: ColumnMappingMode,
    latest: &delta_kernel::schema::DataType,
    latest_mode: ColumnMappingMode,
) -> bool {
    use delta_kernel::schema::DataType as D;
    match (loaded, latest) {
        (D::Struct(loaded), D::Struct(latest)) => loaded.fields().all(|field| {
            latest.field(field.name()).is_some_and(|now| {
                now.physical_name(latest_mode) == field.physical_name(loaded_mode)
                    && (field.nullable || !now.nullable)
                    && type_reads_the_same(
                        field.data_type(),
                        loaded_mode,
                        now.data_type(),
                        latest_mode,
                    )
            })
        }),
        (D::Array(loaded), D::Array(latest)) => {
            (loaded.contains_null() || !latest.contains_null())
                && type_reads_the_same(
                    loaded.element_type(),
                    loaded_mode,
                    latest.element_type(),
                    latest_mode,
                )
        }
        (D::Map(loaded), D::Map(latest)) => {
            (loaded.value_contains_null() || !latest.value_contains_null())
                && type_reads_the_same(
                    loaded.key_type(),
                    loaded_mode,
                    latest.key_type(),
                    latest_mode,
                )
                && type_reads_the_same(
                    loaded.value_type(),
                    loaded_mode,
                    latest.value_type(),
                    latest_mode,
                )
        }
        (loaded, latest) => loaded == latest,
    }
}

/// Finds the first column (by dotted path) whose Delta type Spice does not map to an
/// Arrow type yet: `void`, `file`, and the year-month and day-time interval types.
///
/// The Delta kernel represents intervals as `Int32` months and `Int64` microseconds.
/// Exposing an interval column as a plain integer would be a silent change of meaning,
/// so a table carrying one is refused with a named error instead, as it was before the
/// kernel understood these types.
fn first_unsupported_column(schema: &delta_kernel::schema::StructType) -> Option<(String, String)> {
    fn walk(path: &str, data_type: &delta_kernel::schema::DataType) -> Option<(String, String)> {
        use delta_kernel::schema::{DataType as D, PrimitiveType as P};
        match data_type {
            D::File(_)
            | D::Primitive(P::Void | P::IntervalYearMonth(_) | P::IntervalDayTime(_)) => {
                Some((path.to_string(), data_type.to_string()))
            }
            D::Primitive(_) | D::Variant(_) => None,
            D::Array(array) => walk(&format!("{path}.element"), array.element_type()),
            D::Struct(fields) => fields
                .fields()
                .find_map(|f| walk(&format!("{path}.{}", f.name()), f.data_type())),
            D::Map(map) => walk(&format!("{path}.key"), map.key_type())
                .or_else(|| walk(&format!("{path}.value"), map.value_type())),
        }
    }
    schema.fields().find_map(|f| walk(f.name(), f.data_type()))
}

#[expect(clippy::cast_possible_wrap)]
fn map_delta_data_type_to_arrow_data_type(
    delta_data_type: &delta_kernel::schema::DataType,
    column_mapping_mode: ColumnMappingMode,
) -> DataType {
    match delta_data_type {
        delta_kernel::schema::DataType::Primitive(primitive_type) => match primitive_type {
            delta_kernel::schema::PrimitiveType::String => DataType::Utf8,
            // The interval types are refused up front by `first_unsupported_column`;
            // they appear here, as the Arrow types the Delta kernel reads them into,
            // only so this match stays exhaustive.
            delta_kernel::schema::PrimitiveType::Long
            | delta_kernel::schema::PrimitiveType::IntervalDayTime(_) => DataType::Int64,
            delta_kernel::schema::PrimitiveType::Integer
            | delta_kernel::schema::PrimitiveType::IntervalYearMonth(_) => DataType::Int32,
            delta_kernel::schema::PrimitiveType::Short => DataType::Int16,
            delta_kernel::schema::PrimitiveType::Byte => DataType::Int8,
            delta_kernel::schema::PrimitiveType::Float => DataType::Float32,
            delta_kernel::schema::PrimitiveType::Double => DataType::Float64,
            delta_kernel::schema::PrimitiveType::Boolean => DataType::Boolean,
            delta_kernel::schema::PrimitiveType::Binary => DataType::Binary,
            delta_kernel::schema::PrimitiveType::Date => DataType::Date32,
            delta_kernel::schema::PrimitiveType::Timestamp => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            delta_kernel::schema::PrimitiveType::TimestampNtz => {
                DataType::Timestamp(TimeUnit::Microsecond, None)
            }
            delta_kernel::schema::PrimitiveType::Decimal(d) => {
                DataType::Decimal128(d.precision(), d.scale() as i8)
            }
            // Refused up front by `first_unsupported_column` (see above).
            delta_kernel::schema::PrimitiveType::Void => DataType::Null,
        },
        // Refused up front by `first_unsupported_column`, as `void` is.
        delta_kernel::schema::DataType::File(_) => DataType::Null,
        delta_kernel::schema::DataType::Array(array_type) => DataType::List(Arc::new(Field::new(
            "item",
            map_delta_data_type_to_arrow_data_type(array_type.element_type(), column_mapping_mode),
            array_type.contains_null(),
        ))),
        delta_kernel::schema::DataType::Struct(struct_type)
        | delta_kernel::schema::DataType::Variant(struct_type) => {
            let mut fields: Vec<Field> = vec![];
            for field in struct_type.fields() {
                fields.push(Field::new(
                    field.physical_name(column_mapping_mode),
                    map_delta_data_type_to_arrow_data_type(field.data_type(), column_mapping_mode),
                    field.nullable,
                ));
            }
            DataType::Struct(fields.into())
        }
        delta_kernel::schema::DataType::Map(map_type) => {
            let key_type =
                map_delta_data_type_to_arrow_data_type(map_type.key_type(), column_mapping_mode);
            let value_type =
                map_delta_data_type_to_arrow_data_type(map_type.value_type(), column_mapping_mode);
            DataType::Map(
                Arc::new(Field::new_struct(
                    map_type.type_name.clone(),
                    vec![
                        Arc::new(Field::new("key", key_type, false)),
                        Arc::new(Field::new(
                            "value",
                            value_type,
                            map_type.value_contains_null(),
                        )),
                    ],
                    false,
                )),
                false,
            )
        }
    }
}

#[async_trait]
impl TableProvider for DeltaTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.arrow_schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>, datafusion::error::DataFusionError> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>, datafusion::error::DataFusionError> {
        let Ok(current_snapshot) = self.current_snapshot() else {
            return exec_err!("Unable to get latest Delta table snapshot");
        };

        let df_schema = DFSchema::try_from(Arc::clone(&self.arrow_schema))?;

        let parquet_file_reader_factory =
            DefaultParquetFileReaderFactory::new(Arc::clone(&self.parquet_object_store));
        // Of every column: a filter that comes while the query runs, like that of an `ORDER BY`
        // with a `LIMIT`, can name others than `filters`.
        let parquet_file_reader_factory = Arc::new(BoundsHiddenReaderFactory::new(
            Arc::new(parquet_file_reader_factory),
            None,
        )) as Arc<dyn ParquetFileReaderFactory>;
        let loaded_schema = project_delta_schema(
            &self.arrow_schema,
            Arc::clone(&self.delta_schema),
            projection,
        )?;
        let engine = Arc::clone(&self.engine);
        let loaded_table_schema = Arc::clone(&self.delta_schema);
        let loaded_mode = self
            .physical_schema_mapping
            .as_ref()
            .map_or(ColumnMappingMode::None, |mapping| {
                mapping.column_mapping_mode
            });
        let table_url = self.table_url.to_string();

        // Clone the filters since we need to move them into the spawn_blocking closure
        let filters_clone = filters.to_vec();

        // Refreshing the snapshot and planning the scan read the Delta log and block, so run them
        // on the blocking pool to keep the Tokio worker free.
        let (snapshot, scan_context, parquet_file_reader_factory, df_schema) =
            tokio::task::spawn_blocking(move || {
                // Uses the version of the current snapshot to read only newer log entries.
                let Ok(snapshot) = Snapshot::builder_from(current_snapshot).build(engine.as_ref())
                else {
                    return exec_err!("Unable to get latest Delta table snapshot");
                };
                let latest_schema = snapshot.schema();
                if let Some((column, change)) = first_changed_column(
                    &loaded_schema,
                    loaded_mode,
                    &latest_schema,
                    snapshot.table_configuration().column_mapping_mode(),
                )
                .or_else(|| {
                    first_dropped_not_null(&loaded_table_schema, &latest_schema)
                        .map(|column| (column, "its NOT NULL was dropped"))
                }) {
                    return Err(schema_changed(table_url, &column, change));
                }

                // We'll convert all filters for delta_kernel predicates since
                // partition pruning is already handled separately later in the code

                // The loaded columns read the same in the latest schema, whose fields carry the
                // annotations its column mapping needs (a table upgraded to column mapping
                // annotates every field).
                let scan_schema = delta_kernel::schema::StructType::try_new(
                    loaded_schema
                        .fields()
                        .filter_map(|field| latest_schema.field(field.name()).cloned()),
                )
                .map_err(map_delta_error_to_datafusion_err)?;
                let mut scan_builder =
                    ScanBuilder::new(Arc::clone(&snapshot)).with_schema(Arc::new(scan_schema));

                // Convert and apply predicate if possible
                let partition_columns = snapshot.table_configuration().logical_partition_columns();
                let filters: Vec<_> = filters_clone
                    .into_iter()
                    .filter_map(|filter| {
                        without_float_comparisons(filter, &latest_schema, partition_columns)
                    })
                    .collect();
                if let Some(predicate) = filters_to_delta_kernel_predicate(&filters) {
                    tracing::debug!(
                        "Using delta_kernel predicate for filter pushdown: {predicate:?}"
                    );
                    scan_builder = scan_builder.with_predicate(Some(Arc::new(predicate)));
                }

                let scan = scan_builder
                    .build()
                    .map_err(map_delta_error_to_datafusion_err)?;

                let table_root = scan.table_root();
                let mut scan_context = ScanContext::new(Arc::clone(&engine), table_root.clone());

                let scan_iter = scan
                    .scan_metadata(engine.as_ref())
                    .map_err(map_delta_error_to_datafusion_err)?;

                for scan_result in scan_iter {
                    let scan = scan_result.map_err(map_delta_error_to_datafusion_err)?;
                    let mut deletion_vectors = DeletionVectorVisitor::default();
                    deletion_vectors
                        .visit_rows_of(&scan.scan_files)
                        .map_err(map_delta_error_to_datafusion_err)?;
                    scan_context.deletion_vectors = deletion_vectors.descriptors;
                    scan_context = scan
                        .visit_scan_files(scan_context, handle_scan_file)
                        .map_err(map_delta_error_to_datafusion_err)?;
                }

                Ok::<_, datafusion::error::DataFusionError>((
                    snapshot,
                    scan_context,
                    parquet_file_reader_factory,
                    df_schema,
                ))
            })
            .await
            .map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!("Delta Scan panicked: {e}"))
            })??;

        if self.store_snapshot(&snapshot).is_err() {
            return exec_err!("Unable to get latest Delta table snapshot");
        }

        if let Some(err) = scan_context.errs.into_iter().next() {
            return Err(err);
        }

        // In Delta Lake, all files must have the same partition columns,
        // but Delta allows NULL values for the partition columns, represented in the filesystem as `__HIVE_DEFAULT_PARTITION__`.
        //
        // user_id=__HIVE_DEFAULT_PARTITION__/
        //   day=2024-01-01/
        //     part-00000.parquet
        // user_id=123/
        //   day=2024-01-01/
        //     part-00001.parquet
        //
        // In the above example, the partition columns are `user_id` and `day`.
        // The `user_id` column has a NULL value for the first file and a value of `123` for the second file.
        //
        // The `delta_kernel` library skips returning the partition columns for files that have a NULL value for the partition columns.
        // Which means that the partition columns will not be returned in the `partition_values` field of the `PartitionedFile` object.
        // We handle this by keeping track of all the partition columns we find in the `all_partition_columns` variable and if one
        // doesn't have a value, we add a NULL value for that field to the `partition_values` field of the `PartitionedFile` object.
        let mut partitioned_files: Vec<PartitionedFile> = vec![];
        let physical_to_logical = self
            .physical_schema_mapping
            .as_ref()
            .map(|m| &m.physical_to_logical);
        let all_partition_columns = scan_context
            .files
            .iter()
            .flat_map(|file| {
                file.partition_values.keys().filter_map(|k| {
                    let schema = self.schema();
                    // With column mapping, partition value keys use physical names.
                    // Translate to logical name for schema lookup.
                    let logical_key = physical_to_logical
                        .and_then(|m| m.get(k))
                        .map_or(k.as_str(), String::as_str);
                    schema.field_with_name(logical_key).ok().cloned()
                })
            })
            // Use an IndexMap to preserve insertion order
            .fold(IndexMap::new(), |mut acc, field| {
                acc.insert(field, ());
                acc
            });
        for file in scan_context.files {
            let mut partitioned_file = file.partitioned_file;
            partitioned_file.partition_values = all_partition_columns
                .iter()
                .map(|(field, ())| {
                    if let Some((_, value)) = file.partition_values.iter().find(|(k, _)| {
                        // With column mapping, k is a physical name; translate before comparing.
                        let logical_key = physical_to_logical
                            .and_then(|m| m.get(k.as_str()))
                            .map_or(k.as_str(), String::as_str);
                        logical_key == field.name()
                    }) {
                        ScalarValue::try_from_string(value.clone(), field.data_type())
                    } else {
                        // This will create a null value typed for the field
                        Ok(ScalarValue::try_from(field.data_type())?)
                    }
                })
                .collect::<Result<Vec<_>, DataFusionError>>()?;

            // If the file has a deletion vector, create a ParquetAccessPlan that skips the deleted rows
            if let Some(deleted_rows) = &file.deleted_rows {
                let access_plan = get_parquet_access_plan(
                    &parquet_file_reader_factory,
                    &partitioned_file,
                    deleted_rows,
                )
                .await?;
                partitioned_file = partitioned_file.with_extension(access_plan);
            }

            partitioned_files.push(partitioned_file);
        }

        let partition_cols = all_partition_columns
            .into_iter()
            .map(|(field, ())| field)
            .collect::<Vec<_>>();

        let table_partition_col_names = partition_cols
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();

        // Split the filters into partition filters and the rest
        let (partition_filters, filters): (Vec<_>, Vec<_>) =
            filters.iter().cloned().partition(|filter| {
                can_be_evaluted_for_partition_pruning(&table_partition_col_names, filter)
            });
        tracing::trace!("partition_filters: {partition_filters:?}");
        tracing::trace!("filters: {filters:?}");

        let num_partition_files = partitioned_files.len();
        let filtered_partitioned_files =
            prune_partitions(partitioned_files, &partition_filters, &partition_cols)?;

        tracing::debug!(
            "Partition pruning yielded {} files (out of {num_partition_files})",
            filtered_partitioned_files.len(),
        );

        let non_partition_indices = self
            .arrow_schema
            .fields
            .iter()
            .enumerate()
            .filter_map(|(i, f)| (!partition_cols.contains(f)).then_some(i))
            .collect::<Vec<_>>();

        if let Some(mapping) = &self.physical_schema_mapping {
            // Rewrite filter references, nested field names included, from logical to physical
            // names so ParquetSource can match them against the physical parquet schema.
            // Partition columns keep their logical names: the scan registers them under those.
            let is_partition_col = |name: &str| table_partition_col_names.contains(&name);
            let data_delta_schema = delta_kernel::schema::StructType::try_new(
                self.delta_schema
                    .fields()
                    .filter(|field| !is_partition_col(field.name()))
                    .cloned(),
            )
            .map_err(map_delta_error_to_datafusion_err)?;
            let filter_fields = mapping
                .schema
                .fields()
                .iter()
                .map(
                    |field| match mapping.physical_to_logical.get(field.name()) {
                        Some(logical) if is_partition_col(logical) => Ok(Arc::new(
                            self.arrow_schema.field_with_name(logical)?.clone(),
                        )),
                        _ => Ok(Arc::clone(field)),
                    },
                )
                .collect::<Result<Vec<_>, arrow::error::ArrowError>>()?;
            let physical_df_schema = DFSchema::try_from(Arc::new(Schema::new(filter_fields)))?;
            let physical_expr = physical_filter(state, filters, &physical_df_schema, |filter| {
                rewrite_to_physical_names(filter, &data_delta_schema, mapping.column_mapping_mode)
            })?;

            let physical_non_partition_schema =
                Arc::new(mapping.schema.project(&non_partition_indices)?);

            let exec = self
                .create_parquet_exec(
                    projection,
                    limit,
                    &physical_non_partition_schema,
                    &partition_cols,
                    &parquet_file_reader_factory,
                    &filtered_partitioned_files,
                    &physical_expr,
                    &mapping.logical_to_physical,
                )
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

            build_column_mapping_projection(exec, mapping, &self.arrow_schema, &self.table_url)
        } else {
            let physical_expr = physical_filter(state, filters, &df_schema, Ok)?;
            let schema = self.arrow_schema.project(&non_partition_indices)?;

            Ok(self
                .create_parquet_exec(
                    projection,
                    limit,
                    &Arc::new(schema),
                    &partition_cols,
                    &parquet_file_reader_factory,
                    &filtered_partitioned_files,
                    &physical_expr,
                    &HashMap::new(),
                )
                .map_err(|e| DataFusionError::External(Box::new(e)))?)
        }
    }
}

struct ScanContext {
    pub errs: Vec<datafusion::error::DataFusionError>,
    engine: Arc<DefaultEngine<TokioBackgroundExecutor>>,
    pub files: Vec<PartitionFileContext>,
    table_root: Url,
    /// The deletion vectors of the scan metadata batch being visited, in the order in which
    /// `handle_scan_file` receives their files.
    deletion_vectors: VecDeque<DeletionVectorDescriptor>,
}

impl ScanContext {
    fn new(engine: Arc<DefaultEngine<TokioBackgroundExecutor>>, table_root: Url) -> Self {
        Self {
            engine,
            errs: Vec::new(),
            files: Vec::new(),
            table_root,
            deletion_vectors: VecDeque::new(),
        }
    }
}

/// Reads the deletion vector descriptors of a batch of scan metadata, in the order in which
/// `ScanMetadata::visit_scan_files` visits their files: the selected rows that have a path.
#[derive(Default)]
struct DeletionVectorVisitor {
    descriptors: VecDeque<DeletionVectorDescriptor>,
}

impl FilteredRowVisitor for DeletionVectorVisitor {
    fn selected_column_names_and_types(
        &self,
    ) -> (
        &'static [ColumnName],
        &'static [delta_kernel::schema::DataType],
    ) {
        static NAMES_AND_TYPES: LazyLock<(Vec<ColumnName>, Vec<delta_kernel::schema::DataType>)> =
            LazyLock::new(|| {
                use delta_kernel::schema::DataType;
                [
                    (column_name!("path"), DataType::STRING),
                    (column_name!("deletionVector.storageType"), DataType::STRING),
                    (
                        column_name!("deletionVector.pathOrInlineDv"),
                        DataType::STRING,
                    ),
                    (column_name!("deletionVector.offset"), DataType::INTEGER),
                    (
                        column_name!("deletionVector.sizeInBytes"),
                        DataType::INTEGER,
                    ),
                    (column_name!("deletionVector.cardinality"), DataType::LONG),
                ]
                .into_iter()
                .unzip()
            });
        (&NAMES_AND_TYPES.0, &NAMES_AND_TYPES.1)
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> KernelResult<()> {
        for row in rows {
            let Some(path): Option<&str> = getters[0].get_opt(row, "scanFile.path")? else {
                continue;
            };
            let Some(storage_type): Option<&str> =
                getters[1].get_opt(row, "deletionVector.storageType")?
            else {
                continue;
            };
            let path_or_inline_dv: String = getters[2].get(row, "deletionVector.pathOrInlineDv")?;
            let offset: Option<i32> = getters[3].get_opt(row, "deletionVector.offset")?;
            let size_in_bytes: i32 = getters[4].get(row, "deletionVector.sizeInBytes")?;
            let cardinality: i64 = getters[5].get(row, "deletionVector.cardinality")?;
            let descriptor = storage_type
                .parse()
                .and_then(|storage_type| {
                    DeletionVectorDescriptor::try_new(
                        storage_type,
                        path_or_inline_dv,
                        offset,
                        size_in_bytes,
                        cardinality,
                    )
                })
                .map_err(|e| {
                    delta_kernel::KernelError::generic(format!(
                        "Delta Lake table is corrupt: the deletion vector of data file '{path}' is \
                         not valid: {e}"
                    ))
                })?;
            self.descriptors.push_back(descriptor);
        }
        Ok(())
    }
}

fn project_delta_schema(
    arrow_logical_schema: &SchemaRef,
    schema: delta_kernel::schema::SchemaRef,
    projections: Option<&[usize]>,
) -> Result<delta_kernel::schema::SchemaRef, DataFusionError> {
    if let Some(projections) = projections {
        let projected_fields = projections
            .iter()
            .filter_map(|i| schema.field(arrow_logical_schema.field(*i).name()))
            .cloned()
            .collect::<Vec<_>>();
        Ok(Arc::new(
            delta_kernel::schema::Schema::try_new(projected_fields)
                .map_err(map_delta_error_to_datafusion_err)?,
        ))
    } else {
        Ok(schema)
    }
}

struct PartitionFileContext {
    partitioned_file: PartitionedFile,
    /// Row indexes that the file's deletion vector deletes.
    deleted_rows: Option<RoaringTreemap>,
    partition_values: HashMap<String, String>,

    /// These are transforms that Delta wants to apply to the physical data read from the Parquet files.
    /// Currently this is only used for adding partition columns and mapping the columns read from the Parquet files
    /// into the correct place in the output schema.
    ///
    /// Both of these functions are already handled for us by the `DataFusion` `ParquetExec`. However, we may need to
    /// revisit this if more complex transformations are required.
    ///
    /// See: <https://github.com/delta-io/delta-kernel-rs/blob/7e62d12def00f248eccef23e7672fd4db553274f/kernel/src/scan/mod.rs#L444>
    _transform: Option<ExpressionRef>,
}

#[expect(clippy::cast_sign_loss)]
fn handle_scan_file(scan_context: &mut ScanContext, scan_file: ScanFile) {
    let ScanFile {
        path,
        size,
        dv_info,
        transform,
        partition_values,
        ..
    } = scan_file;

    let deletion_vector = dv_info
        .has_vector()
        .then(|| scan_context.deletion_vectors.pop_front());

    let root_url = &scan_context.table_root;

    let partitioned_file_path = match data_file_location(root_url, &path) {
        Ok(path) => path,
        Err(e) => {
            scan_context.errs.push(e);
            return;
        }
    };

    tracing::trace!("partitioned_file_path: {partitioned_file_path:?}");

    let partitioned_file_object_meta = ObjectMeta {
        location: partitioned_file_path,
        last_modified: chrono::Utc.timestamp_nanos(0),
        size: size as u64,
        e_tag: None,
        version: None,
    };

    let partitioned_file = PartitionedFile::from(partitioned_file_object_meta);

    let deleted_rows = deletion_vector
        .map(|descriptor| {
            descriptor
                .filter(|descriptor| DvInfo::from(descriptor.clone()) == dv_info)
                .ok_or_else(|| {
                    delta_kernel::KernelError::internal_error(
                        "the deletion vector read from the scan metadata is not the file's",
                    )
                })?
                .read(scan_context.engine.storage_handler(), root_url)
                .map_err(delta_read_error)
        })
        .transpose();
    let deleted_rows = match deleted_rows {
        Ok(deleted_rows) => deleted_rows,
        Err(e) => {
            scan_context
                .errs
                .push(datafusion::error::DataFusionError::Execution(format!(
                    "Error reading the deletion vector of Delta Lake data file '{path}': {e}",
                )));
            return;
        }
    };

    scan_context.files.push(PartitionFileContext {
        partitioned_file,
        deleted_rows,
        partition_values,
        _transform: transform,
    });
}

/// Resolves a data file's `path` from the Delta log to its location in the table's object store.
///
/// The path is a URL relative to the table root or, in a shallow clone, an absolute URL. It is
/// resolved the way the Delta kernel resolves it. A relative path must stay inside the table root.
/// The scan reads every file through the table's own object store, so a file in another store is
/// refused. Hadoop's other scheme names for a store (`s3a`, `s3n`, `abfs`) name the same store.
fn data_file_location(
    table_root: &Url,
    path: &str,
) -> Result<object_store::path::Path, DataFusionError> {
    fn object_store_of(url: &Url) -> (&str, &str) {
        let scheme = match url.scheme() {
            "s3a" | "s3n" => "s3",
            "abfs" => "abfss",
            scheme => scheme,
        };
        (
            scheme,
            &url[url::Position::BeforeUsername..url::Position::AfterPort],
        )
    }
    fn shown(url: &Url) -> String {
        format!(
            "{}://{}{}",
            url.scheme(),
            url.host_str().unwrap_or_default(),
            url.path()
        )
    }

    let file_url = table_root
        .join(path)
        .map_err(|e| DataFusionError::Execution(format!("Error parsing file path: {e}")))?;

    let is_absolute = Url::parse(path).is_ok();
    if object_store_of(&file_url) != object_store_of(table_root)
        || (!is_absolute && !file_url.path().starts_with(table_root.path()))
    {
        return Err(DataFusionError::Execution(format!(
            "Delta Lake data file '{}' is outside the table's storage location '{}'.",
            shown(&file_url),
            shown(table_root),
        )));
    }

    object_store::path::Path::from_url_path(file_url.path())
        .map_err(|e| DataFusionError::Execution(format!("Error parsing file path: {e}")))
}

fn map_delta_error_to_datafusion_err(
    e: impl Into<delta_kernel::Error>,
) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::External(Box::new(delta_read_error(e.into())))
}

/// Plans how to read each row group of a data file, given the row indexes its deletion vector
/// deletes and the row count of each row group from the file's footer.
///
/// A row group with no deleted rows is scanned and one with every row deleted is skipped. Any
/// other row group selects the runs of rows between deleted ones, so the work and memory follow
/// the deleted rows and the number of runs, not the file's row count.
fn row_group_accesses(
    deleted_rows: &RoaringTreemap,
    row_group_num_rows: &[i64],
    file: &str,
) -> Result<Vec<RowGroupAccess>, DataFusionError> {
    let mut row_groups = Vec::with_capacity(row_group_num_rows.len());
    let mut total_rows = 0_u64;
    for &num_rows in row_group_num_rows {
        let end = u64::try_from(num_rows)
            .ok()
            .and_then(|num_rows| total_rows.checked_add(num_rows))
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "Delta Lake data file '{file}' is corrupt: its row group row counts are not \
                     valid."
                ))
            })?;
        row_groups.push(total_rows..end);
        total_rows = end;
    }

    if let Some(last_deleted) = deleted_rows.max()
        && last_deleted >= total_rows
    {
        return Err(DataFusionError::Execution(format!(
            "Delta Lake table is corrupt: the deletion vector of data file '{file}' deletes row \
             {last_deleted}, but the file has {total_rows} rows."
        )));
    }

    Ok(row_groups
        .into_iter()
        .map(|rows| {
            let deleted = deleted_rows.range_cardinality(rows.clone());
            if deleted == rows.end - rows.start {
                RowGroupAccess::Skip
            } else if deleted == 0 {
                RowGroupAccess::Scan
            } else {
                RowGroupAccess::Selection(row_selection(deleted_rows, &rows))
            }
        })
        .collect())
}

/// Selects the rows of a row group, which spans `rows` of its file, that `deleted_rows` keeps.
#[expect(
    clippy::cast_possible_truncation,
    reason = "row counts fit in usize on the 64-bit runtime"
)]
fn row_selection(deleted_rows: &RoaringTreemap, rows: &Range<u64>) -> RowSelection {
    let mut selectors: Vec<RowSelector> = Vec::new();
    let mut next = rows.start;
    let mut deleted = deleted_rows.iter();
    deleted.advance_to(rows.start);
    for row in deleted.take_while(|&row| row < rows.end) {
        if row > next {
            selectors.push(RowSelector::select((row - next) as usize));
        }
        match selectors.last_mut() {
            Some(selector) if selector.skip => selector.row_count += 1,
            _ => selectors.push(RowSelector::skip(1)),
        }
        next = row + 1;
    }
    if next < rows.end {
        selectors.push(RowSelector::select((rows.end - next) as usize));
    }
    RowSelection::from(selectors)
}

async fn get_parquet_access_plan(
    parquet_file_reader_factory: &Arc<dyn ParquetFileReaderFactory>,
    partitioned_file: &PartitionedFile,
    deleted_rows: &RoaringTreemap,
) -> Result<ParquetAccessPlan, datafusion::error::DataFusionError> {
    let mut parquet_file_reader = parquet_file_reader_factory.create_reader(
        0,
        partitioned_file.object_meta.clone().into(),
        None,
        &ExecutionPlanMetricsSet::new(),
    )?;

    let parquet_metadata = parquet_file_reader.get_metadata(None).await.map_err(|e| {
        datafusion::error::DataFusionError::Execution(format!(
            "Error getting parquet metadata: {e}"
        ))
    })?;

    let row_group_num_rows = parquet_metadata
        .row_groups()
        .iter()
        .map(RowGroupMetaData::num_rows)
        .collect::<Vec<_>>();
    let row_groups = row_group_accesses(
        deleted_rows,
        &row_group_num_rows,
        partitioned_file.object_meta.location.as_ref(),
    )?;

    tracing::debug!("Created ParquetAccessPlan with {row_groups:?}");
    Ok(ParquetAccessPlan::new(row_groups))
}

/// Convert a `DataFusion` filter expression to a `delta_kernel` expression
#[expect(
    deprecated,
    reason = "Needed to exhaustively match on all expression types"
)]
fn to_delta_kernel_expr(expr: &Expr) -> Option<Expression> {
    match expr {
        Expr::HigherOrderFunction(_) | Expr::Lambda(_) | Expr::LambdaVariable(_) => None,
        Expr::BinaryExpr(binary) => {
            let left = to_delta_kernel_expr(&binary.left)?;
            let right = to_delta_kernel_expr(&binary.right)?;

            Some(to_delta_kernel_binary_expression(binary.op, left, right)?)
        }
        Expr::Column(col) => {
            let field_names = vec![col.name.as_str()];
            Some(Expression::column(field_names))
        }
        Expr::Literal(value, _) => {
            Some(Expression::literal(to_delta_kernel_scalar(value.clone())?))
        }
        Expr::IsNull(expr) => {
            let expr = to_delta_kernel_expr(expr)?;
            Some(Expression::is_null(expr).into())
        }
        Expr::IsNotNull(expr) => {
            let expr = to_delta_kernel_expr(expr)?;
            Some(Expression::is_not_null(expr).into())
        }
        Expr::Not(expr) => {
            let expr = into_predicate(to_delta_kernel_expr(expr)?)?;
            Some(Predicate::not(expr).into())
        }
        Expr::Case(_)
        | Expr::Cast(_)
        | Expr::TryCast(_)
        | Expr::Between(_)
        | Expr::Like(_)
        | Expr::SimilarTo(_)
        | Expr::InList(_)
        | Expr::ScalarFunction(_)
        | Expr::Alias(_)
        | Expr::ScalarVariable(_, _)
        | Expr::ScalarSubquery(_)
        | Expr::InSubquery(_)
        | Expr::Exists(_)
        | Expr::Wildcard { .. }
        | Expr::Unnest { .. }
        | Expr::SetComparison(_)
        | Expr::OuterReferenceColumn(_, _)
        | Expr::AggregateFunction { .. }
        | Expr::WindowFunction { .. }
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_)
        | Expr::Negative(_)
        | Expr::GroupingSet(_)
        | Expr::Placeholder(_) => {
            // Other expression types are not supported for Delta kernel predicates
            None
        }
    }
}

fn into_predicate(expr: Expression) -> Option<Predicate> {
    match expr {
        Expression::Predicate(predicate) => Some(*predicate),
        _ => None,
    }
}

fn to_delta_kernel_binary_expression(
    op: Operator,
    left: Expression,
    right: Expression,
) -> Option<Expression> {
    match op {
        Operator::Plus => Some(Expression::binary(BinaryExpressionOp::Plus, left, right)),
        Operator::Minus => Some(Expression::binary(BinaryExpressionOp::Minus, left, right)),
        Operator::Multiply => Some(Expression::binary(
            BinaryExpressionOp::Multiply,
            left,
            right,
        )),
        Operator::Divide => Some(Expression::binary(BinaryExpressionOp::Divide, left, right)),
        Operator::Lt => Some(Predicate::lt(left, right).into()),
        Operator::LtEq => Some(Predicate::le(left, right).into()),
        Operator::Gt => Some(Predicate::gt(left, right).into()),
        Operator::GtEq => Some(Predicate::ge(left, right).into()),
        Operator::Eq => Some(Predicate::eq(left, right).into()),
        Operator::NotEq => Some(Predicate::ne(left, right).into()),
        Operator::And => Some(Predicate::and(into_predicate(left)?, into_predicate(right)?).into()),
        Operator::Or => Some(Predicate::or(into_predicate(left)?, into_predicate(right)?).into()),
        Operator::IsDistinctFrom
        | Operator::IsNotDistinctFrom
        | Operator::RegexMatch
        | Operator::RegexIMatch
        | Operator::RegexNotMatch
        | Operator::RegexNotIMatch
        | Operator::LikeMatch
        | Operator::ILikeMatch
        | Operator::NotLikeMatch
        | Operator::NotILikeMatch
        | Operator::BitwiseAnd
        | Operator::BitwiseOr
        | Operator::BitwiseXor
        | Operator::BitwiseShiftRight
        | Operator::BitwiseShiftLeft
        | Operator::StringConcat
        | Operator::AtArrow
        | Operator::ArrowAt
        | Operator::Arrow
        | Operator::LongArrow
        | Operator::HashArrow
        | Operator::Modulo
        | Operator::HashLongArrow
        | Operator::AtAt
        | Operator::IntegerDivide
        | Operator::Colon
        | Operator::HashMinus
        | Operator::AtQuestion
        | Operator::Question
        | Operator::QuestionAnd
        | Operator::QuestionPipe => None,
    }
}

#[expect(clippy::cast_sign_loss)]
fn to_delta_kernel_scalar(scalar: ScalarValue) -> Option<Scalar> {
    match scalar {
        ScalarValue::Int8(Some(v)) => Some(Scalar::Byte(v)),
        ScalarValue::Int8(None) => Some(Scalar::Null(delta_kernel::schema::DataType::Primitive(
            PrimitiveType::Byte,
        ))),
        ScalarValue::UInt8(Some(v)) => Some(Scalar::Short(i16::from(v))),
        ScalarValue::Int16(Some(v)) => Some(Scalar::Short(v)),
        ScalarValue::UInt8(None) | ScalarValue::Int16(None) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::Short),
        )),
        ScalarValue::Int32(Some(v)) => Some(Scalar::Integer(v)),
        ScalarValue::UInt16(Some(v)) => Some(Scalar::Integer(i32::from(v))),
        ScalarValue::UInt16(None) | ScalarValue::Int32(None) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::Integer),
        )),
        ScalarValue::Int64(Some(v)) => Some(Scalar::Long(v)),
        ScalarValue::UInt32(Some(v)) => Some(Scalar::Long(i64::from(v))),
        ScalarValue::UInt64(Some(v)) => {
            if let Ok(v) = i64::try_from(v) {
                Some(Scalar::Long(v))
            } else {
                None // Cannot represent u64 > i64::MAX in delta_kernel
            }
        }
        ScalarValue::UInt64(None) | ScalarValue::UInt32(None) | ScalarValue::Int64(None) => {
            Some(Scalar::Null(delta_kernel::schema::DataType::Primitive(
                PrimitiveType::Long,
            )))
        }
        ScalarValue::Boolean(Some(v)) => Some(Scalar::Boolean(v)),
        ScalarValue::Boolean(None) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::Boolean),
        )),
        ScalarValue::Float16(Some(v)) => Some(Scalar::Float(f32::from(v))),
        ScalarValue::Float32(Some(v)) => Some(Scalar::Float(v)),
        ScalarValue::Float16(None) | ScalarValue::Float32(None) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::Float),
        )),
        ScalarValue::Float64(Some(v)) => Some(Scalar::Double(v)),
        ScalarValue::Float64(None) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::Double),
        )),
        ScalarValue::Decimal128(Some(v), p, s) => Some(Scalar::Decimal(
            DecimalData::try_new(v, DecimalType::try_new(p, s as u8).ok()?).ok()?,
        )),
        ScalarValue::Decimal128(None, p, s) => {
            Some(Scalar::Null(delta_kernel::schema::DataType::Primitive(
                PrimitiveType::Decimal(DecimalType::try_new(p, s as u8).ok()?),
            )))
        }
        ScalarValue::Utf8(Some(v))
        | ScalarValue::Utf8View(Some(v))
        | ScalarValue::LargeUtf8(Some(v)) => Some(Scalar::String(v)),
        ScalarValue::Utf8(None) | ScalarValue::Utf8View(None) | ScalarValue::LargeUtf8(None) => {
            Some(Scalar::Null(delta_kernel::schema::DataType::Primitive(
                PrimitiveType::String,
            )))
        }
        ScalarValue::Binary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v))
        | ScalarValue::LargeBinary(Some(v)) => Some(Scalar::Binary(v)),
        ScalarValue::Binary(None)
        | ScalarValue::BinaryView(None)
        | ScalarValue::FixedSizeBinary(_, None)
        | ScalarValue::LargeBinary(None) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::Binary),
        )),
        ScalarValue::Date32(Some(v)) => Some(Scalar::Date(v)),
        ScalarValue::Date32(None) | ScalarValue::Date64(None) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::Date),
        )),
        ScalarValue::Date64(Some(v)) => {
            // Convert milliseconds to days since epoch
            let days = v / (24 * 60 * 60 * 1000);
            if let Ok(days) = i32::try_from(days) {
                Some(Scalar::Date(days))
            } else {
                None
            }
        }
        ScalarValue::TimestampSecond(Some(v), Some(_)) => {
            v.checked_mul(1_000_000).map(Scalar::Timestamp)
        }
        ScalarValue::TimestampSecond(Some(v), None) => {
            v.checked_mul(1_000_000).map(Scalar::TimestampNtz)
        }
        ScalarValue::TimestampMillisecond(Some(v), Some(_)) => {
            v.checked_mul(1000).map(Scalar::Timestamp)
        }
        ScalarValue::TimestampMillisecond(Some(v), None) => {
            v.checked_mul(1000).map(Scalar::TimestampNtz)
        }
        ScalarValue::TimestampMicrosecond(Some(v), Some(_)) => Some(Scalar::Timestamp(v)),
        ScalarValue::TimestampMicrosecond(Some(v), None) => Some(Scalar::TimestampNtz(v)),
        ScalarValue::TimestampNanosecond(Some(v), Some(_)) => Some(Scalar::Timestamp(v / 1000)), // Convert to microseconds
        ScalarValue::TimestampNanosecond(Some(v), None) => Some(Scalar::TimestampNtz(v / 1000)), // Convert to microseconds
        ScalarValue::TimestampSecond(None, Some(_))
        | ScalarValue::TimestampMillisecond(None, Some(_))
        | ScalarValue::TimestampMicrosecond(None, Some(_))
        | ScalarValue::TimestampNanosecond(None, Some(_)) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::Timestamp),
        )),
        ScalarValue::TimestampSecond(None, None)
        | ScalarValue::TimestampMillisecond(None, None)
        | ScalarValue::TimestampMicrosecond(None, None)
        | ScalarValue::TimestampNanosecond(None, None) => Some(Scalar::Null(
            delta_kernel::schema::DataType::Primitive(PrimitiveType::TimestampNtz),
        )),
        ScalarValue::Null
        | ScalarValue::Decimal256(_, _, _)
        | ScalarValue::FixedSizeList(_)
        | ScalarValue::List(_)
        | ScalarValue::LargeList(_)
        | ScalarValue::ListView(_)
        | ScalarValue::LargeListView(_)
        | ScalarValue::Struct(_)
        | ScalarValue::Map(_)
        | ScalarValue::Time32Second(_)
        | ScalarValue::Time32Millisecond(_)
        | ScalarValue::Time64Microsecond(_)
        | ScalarValue::Time64Nanosecond(_)
        | ScalarValue::IntervalYearMonth(_)
        | ScalarValue::IntervalDayTime(_)
        | ScalarValue::IntervalMonthDayNano(_)
        | ScalarValue::DurationSecond(_)
        | ScalarValue::DurationMillisecond(_)
        | ScalarValue::DurationMicrosecond(_)
        | ScalarValue::DurationNanosecond(_)
        | ScalarValue::Union(_, _, _)
        | ScalarValue::Dictionary(_, _)
        | ScalarValue::RunEndEncoded(_, _, _)
        | ScalarValue::Decimal32(_, _, _)
        | ScalarValue::Decimal64(_, _, _) => None,
    }
}

/// `filter` without its comparisons of float data columns: it holds for every row for which `filter`
/// holds. `None` if nothing is left that could skip a file.
fn without_float_comparisons(
    filter: Expr,
    schema: &delta_kernel::schema::StructType,
    partition_columns: &[String],
) -> Option<Expr> {
    let without = |side: Expr| without_float_comparisons(side, schema, partition_columns);
    match filter {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            match (without(*binary.left), without(*binary.right)) {
                (Some(left), Some(right)) => Some(left.and(right)),
                (left, right) => left.or(right),
            }
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
            Some(without(*binary.left)?.or(without(*binary.right)?))
        }
        filter => (!compares_float_data(&filter, schema, partition_columns)).then_some(filter),
    }
}

/// Whether `filter` compares a float column of the data files, whose bounds in the Delta log can
/// leave `NaN` out like those of the Parquet footers they are taken from. The null counts of such a
/// column are exact, and so are the values of a partition column.
fn compares_float_data(
    filter: &Expr,
    schema: &delta_kernel::schema::StructType,
    partition_columns: &[String],
) -> bool {
    let is_float_data = |column: &str| {
        let data_type = schema
            .field(column)
            .map(delta_kernel::schema::StructField::data_type);
        let is_float = matches!(
            data_type,
            Some(delta_kernel::schema::DataType::Primitive(
                PrimitiveType::Float | PrimitiveType::Double
            ))
        );
        is_float
            && !partition_columns
                .iter()
                .any(|partition| partition == column)
    };
    let mut found = false;
    let walk = filter.apply(|expr| {
        if let Expr::BinaryExpr(binary) = expr
            && !matches!(binary.op, Operator::And | Operator::Or)
            && expr
                .column_refs()
                .iter()
                .any(|column| is_float_data(&column.name))
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found || walk.is_err()
}

/// Convert a list of `DataFusion` filter expressions to a single `delta_kernel` expression
///
/// This function processes multiple `DataFusion` expressions and returns a predicate for `delta_kernel`.
fn filters_to_delta_kernel_predicate(filters: &[Expr]) -> Option<Predicate> {
    if filters.is_empty() {
        return None;
    }

    let mut predicates = Vec::new();
    for filter in filters {
        if let Some(expr) = to_delta_kernel_expr(filter) {
            predicates.push(expr);
        }
    }

    if predicates.is_empty() {
        None
    } else if predicates.len() == 1 {
        let expr = predicates.pop()?;
        Some(into_predicate(expr)?)
    } else {
        // Multiple predicates are present, so we need to combine them using an AND operation
        let predicates = predicates
            .into_iter()
            .filter_map(into_predicate)
            .collect::<Vec<_>>();
        Some(Predicate::and_from(predicates))
    }
}

// Keep the kernel diagnostic (including file names and sizes) when a Delta condition
// wraps it. Conditions without a kernel cause retain their own message and source.
fn delta_read_error(error: delta_kernel::Error) -> delta_kernel::Error {
    if let delta_kernel::Error::Delta(condition) = error {
        condition
            .try_into_kernel_error()
            .map_or_else(delta_kernel::Error::Delta, delta_kernel::Error::Kernel)
    } else {
        error
    }
}

fn handle_delta_error(error: impl Into<delta_kernel::Error>) -> Error {
    match delta_read_error(error.into()) {
        delta_kernel::Error::Kernel(source @ delta_kernel::KernelError::InvalidCheckpoint(_)) => {
            Error::DeltaCheckpointError { source }
        }
        source => Error::DeltaTableError { source },
    }
}

#[cfg(test)]
mod tests {
    mod unsupported_column_types {
        use super::super::first_unsupported_column;
        use delta_kernel::schema::{
            ArrayType, DataType as DeltaType, PrimitiveType, StructField, StructType,
        };

        fn schema(fields: Vec<StructField>) -> StructType {
            StructType::try_new(fields).expect("a valid test schema")
        }

        #[test]
        fn a_schema_of_supported_types_passes() {
            let s = schema(vec![
                StructField::new("id", DeltaType::INTEGER, false),
                StructField::new("name", DeltaType::STRING, true),
            ]);
            assert_eq!(first_unsupported_column(&s), None);
        }

        #[test]
        fn an_interval_column_is_named_with_its_type() {
            let s = schema(vec![
                StructField::new("id", DeltaType::INTEGER, false),
                StructField::new("span", DeltaType::INTERVAL_YEAR_MONTH, true),
            ]);
            assert_eq!(
                first_unsupported_column(&s),
                Some(("span".to_string(), "interval year to month".to_string()))
            );
        }

        #[test]
        fn a_nested_file_or_qualified_interval_is_refused_by_path() {
            for (ty, name) in [
                (DeltaType::file_type(), "file"),
                (DeltaType::INTERVAL_DAY_HOUR, "interval day to hour"),
                (DeltaType::INTERVAL_MONTH, "interval month"),
            ] {
                let s = schema(vec![StructField::new(
                    "Events",
                    ArrayType::new(ty, true),
                    true,
                )]);
                assert_eq!(
                    first_unsupported_column(&s),
                    Some(("Events.element".to_string(), name.to_string()))
                );
            }
        }

        #[test]
        fn a_nested_void_column_is_named_by_its_path() {
            let s = schema(vec![StructField::new(
                "events",
                ArrayType::new(DeltaType::Primitive(PrimitiveType::Void), true),
                true,
            )]);
            let (column, _) = first_unsupported_column(&s).expect("the void element is found");
            assert_eq!(column, "events.element");
        }
    }

    use arrow::array::{ArrayRef, Int32Array, StructArray};
    use arrow::datatypes::Fields;
    use datafusion::logical_expr::{Operator, col, lit, not};
    use datafusion::parquet::arrow::arrow_reader::RowSelector;

    use super::*;

    /// The Delta column mapping's physical/logical pair for a struct column, as
    /// [`map_delta_data_type_to_arrow_data_type`] would render one Delta schema in both modes:
    /// same field order, physical ids in one and logical names in the other.
    fn struct_column_mapping() -> (DataType, DataType) {
        let physical = DataType::Struct(Fields::from(vec![
            Field::new("col-1", DataType::Int32, true),
            Field::new("col-2", DataType::Int32, true),
        ]));
        let logical = DataType::Struct(Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        (physical, logical)
    }

    fn test_table_url() -> Url {
        Url::parse("s3://bucket/table/").expect("test table url should parse")
    }

    /// A struct whose children are `col-2` then `col-1`, holding `b`'s values then `a`'s — the
    /// scan output whose order disagrees with the order the Delta schema declares.
    fn reordered_source() -> (DataType, StructArray) {
        let fields = Fields::from(vec![
            Field::new("col-2", DataType::Int32, true),
            Field::new("col-1", DataType::Int32, true),
        ]);
        let array = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(Int32Array::from(vec![20, 21])) as ArrayRef,
                Arc::new(Int32Array::from(vec![10, 11])) as ArrayRef,
            ],
            None,
        );
        (DataType::Struct(fields), array)
    }

    fn int32_column(array: &StructArray, name: &str) -> Vec<i32> {
        array
            .column_by_name(name)
            .unwrap_or_else(|| panic!("relabelled struct should expose a field named '{name}'"))
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("field should still be Int32")
            .values()
            .to_vec()
    }

    #[test]
    fn column_mapping_target_reproduces_the_logical_type_when_the_orders_agree() {
        let (physical, logical) = struct_column_mapping();

        let target =
            logical_target_in_source_order(&physical, &physical, &logical, &test_table_url(), "s")
                .expect("a scan in the declared order should need no reordering");

        assert_eq!(
            target, logical,
            "a source already in the declared order must rebuild the logical type exactly, so \
             every table whose files match its schema is unaffected"
        );
    }

    #[test]
    fn column_mapping_target_follows_the_scan_order_for_a_reordered_struct() {
        let (physical, logical) = struct_column_mapping();
        let (source, _) = reordered_source();

        let target =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect("a same-typed reorder should be resolved, not refused");

        let expected = DataType::Struct(Fields::from(vec![
            Field::new("b", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]));
        assert_eq!(
            target, expected,
            "the target must name the scan's first child 'b' — the logical name of the physical \
             field 'col-2' it actually holds — rather than the schema's first name 'a'"
        );
    }

    /// The regression this fix exists for, exercised through the production relabel: the target
    /// built the old way (the logical type verbatim) publishes each child under its sibling's
    /// name, and the target built the new way does not.
    #[test]
    fn column_mapping_relabel_keeps_values_with_their_own_names_across_a_reorder() {
        let (physical, logical) = struct_column_mapping();
        let (source, array) = reordered_source();

        // The old target: the logical type as declared. `relabel_array_data` pairs children
        // positionally, so it accepts this and transposes the two columns.
        let transposed = make_array(
            relabel_array_data(array.to_data(), &logical)
                .expect("a same-typed reorder is accepted, which is the defect"),
        );
        let transposed = transposed
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("relabelled value should still be a struct");
        assert_eq!(
            int32_column(transposed, "a"),
            vec![20, 21],
            "guards the premise: relabelling to the declared type publishes b's values as 'a'"
        );

        // The new target, built in the scan's own order.
        let target =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect("a same-typed reorder should be resolved, not refused");
        let relabelled = make_array(
            relabel_array_data(array.to_data(), &target).expect("the reordered target should hold"),
        );
        let relabelled = relabelled
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("relabelled value should still be a struct");

        assert_eq!(
            int32_column(relabelled, "a"),
            vec![10, 11],
            "column 'a' must carry the values written for 'a'"
        );
        assert_eq!(
            int32_column(relabelled, "b"),
            vec![20, 21],
            "column 'b' must carry the values written for 'b'"
        );
    }

    #[test]
    fn column_mapping_target_refuses_a_nested_field_the_mapping_does_not_name() {
        let (physical, logical) = struct_column_mapping();
        let source = DataType::Struct(Fields::from(vec![
            Field::new("col-1", DataType::Int32, true),
            Field::new("col-9", DataType::Int32, true),
        ]));

        let err =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect_err("an unmapped nested field must not be paired positionally");

        let message = err.to_string();
        assert!(
            message.contains("'col-9'") && message.contains("column 's'"),
            "the refusal must name the unmapped field and its column: {message}"
        );
        assert!(
            message.contains("s3://bucket/table/"),
            "the refusal must name the table: {message}"
        );
    }

    #[test]
    fn column_mapping_target_refuses_two_nested_fields_of_the_same_name() {
        let (physical, logical) = struct_column_mapping();
        let source = DataType::Struct(Fields::from(vec![
            Field::new("col-1", DataType::Int32, true),
            Field::new("col-1", DataType::Int32, true),
        ]));

        let err =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect_err("two fields claiming one logical name must be refused");

        assert!(
            err.to_string().contains("two nested fields named 'col-1'"),
            "the refusal must say which name is duplicated: {err}"
        );
    }

    #[test]
    fn column_mapping_target_refuses_a_struct_whose_field_count_disagrees() {
        let (physical, logical) = struct_column_mapping();
        let source = DataType::Struct(Fields::from(vec![Field::new(
            "col-1",
            DataType::Int32,
            true,
        )]));

        let err =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect_err("a struct the mapping does not describe must be refused");

        assert!(
            err.to_string().contains("1 field(s)") && err.to_string().contains("names 2"),
            "the refusal must give both counts: {err}"
        );
    }

    #[test]
    fn column_mapping_target_reorders_inside_a_list() {
        let (physical_item, logical_item) = struct_column_mapping();
        let (source_item, _) = reordered_source();

        let source = DataType::List(Arc::new(Field::new("item", source_item, true)));
        let physical = DataType::List(Arc::new(Field::new("item", physical_item, true)));
        let logical = DataType::List(Arc::new(Field::new("item", logical_item, true)));

        let target =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect("a reorder under a list should be resolved");

        let expected = DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(Fields::from(vec![
                Field::new("b", DataType::Int32, true),
                Field::new("a", DataType::Int32, true),
            ])),
            true,
        )));
        assert_eq!(
            target, expected,
            "a struct nested under a list must be reordered too — the relabel pairs positionally \
             at every level, not just the top"
        );
    }

    #[test]
    fn column_mapping_target_reorders_inside_a_map_value() {
        let (physical_value, logical_value) = struct_column_mapping();
        let (source_value, _) = reordered_source();

        let entries = |value: DataType| {
            Arc::new(Field::new_struct(
                "key_value",
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", value, true)),
                ],
                false,
            ))
        };
        let source = DataType::Map(entries(source_value), false);
        let physical = DataType::Map(entries(physical_value), false);
        let logical = DataType::Map(entries(logical_value), false);

        let target =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect("a reorder under a map value should be resolved");

        let expected = DataType::Map(
            entries(DataType::Struct(Fields::from(vec![
                Field::new("b", DataType::Int32, true),
                Field::new("a", DataType::Int32, true),
            ]))),
            false,
        );
        assert_eq!(
            target, expected,
            "a struct nested under a map value must be reordered too"
        );
    }

    /// A `LargeList` stands in for any child-bearing type the Delta mapper cannot build, so this
    /// walk does not descend into it. Taking `logical` whole is only sound when `source` already
    /// spells its names the way `physical` does.
    #[test]
    fn column_mapping_target_takes_an_unwalked_type_whole_when_its_names_already_agree() {
        let physical = DataType::LargeList(Arc::new(Field::new("col-1", DataType::Int32, true)));
        let logical = DataType::LargeList(Arc::new(Field::new("a", DataType::Int32, true)));

        let target =
            logical_target_in_source_order(&physical, &physical, &logical, &test_table_url(), "s")
                .expect("an unwalked node whose names agree carries no reordering question");

        assert_eq!(
            target, logical,
            "a node this walk does not descend into must still be relabelled as it was before"
        );
    }

    #[test]
    fn column_mapping_target_refuses_an_unwalked_type_whose_names_differ() {
        let source = DataType::LargeList(Arc::new(Field::new("col-2", DataType::Int32, true)));
        let physical = DataType::LargeList(Arc::new(Field::new("col-1", DataType::Int32, true)));
        let logical = DataType::LargeList(Arc::new(Field::new("a", DataType::Int32, true)));

        let err =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect_err("an unwalked node holding an unmatched name must not be relabelled");

        assert!(
            err.to_string().contains("column 's'"),
            "the refusal must name the column: {err}"
        );
    }

    /// The `sorted` flag is a different question from field order, so a disagreement over it must
    /// not cost the reordering of the value beneath it.
    #[test]
    fn column_mapping_target_reorders_a_map_value_whose_sorted_flag_disagrees() {
        let (physical_value, logical_value) = struct_column_mapping();
        let (source_value, _) = reordered_source();

        let entries = |value: DataType| {
            Arc::new(Field::new_struct(
                "key_value",
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", value, true)),
                ],
                false,
            ))
        };
        let source = DataType::Map(entries(source_value), true);
        let physical = DataType::Map(entries(physical_value), false);
        let logical = DataType::Map(entries(logical_value), false);

        let target =
            logical_target_in_source_order(&source, &physical, &logical, &test_table_url(), "s")
                .expect("a sorted-flag disagreement is not this function's to refuse");

        let expected = DataType::Map(
            entries(DataType::Struct(Fields::from(vec![
                Field::new("b", DataType::Int32, true),
                Field::new("a", DataType::Int32, true),
            ]))),
            false,
        );
        assert_eq!(
            target, expected,
            "the value must still be reordered, and the flag left as the table declares it for \
             `relabel_array_data` to rule on"
        );
    }

    /// Every refusal is a user-facing message, so it stays on one line and the `\` continuations
    /// that keep the source readable must join with single spaces rather than swallow one.
    #[test]
    fn refusals_stay_on_one_line() {
        let message = unmatched_nested_field(&test_table_url(), "s", "holds something unmappable")
            .to_string();

        assert!(
            !message.contains('\n'),
            "a user-facing message must not embed a newline: {message:?}"
        );
        assert!(
            message.contains(
                "column 's' holds something unmappable, so its fields cannot be matched to their \
                 names and the column would be read with its values under the wrong ones."
            ),
            "the continuations must join with single spaces: {message}"
        );
        assert!(
            message.contains("https://spiceai.org/docs/components/data-connectors/delta-lake"),
            "the refusal must carry the docs link: {message}"
        );
    }

    #[test]
    fn a_changed_column_name_cannot_split_the_refusal() {
        let message = schema_changed(
            "file:///t/".to_string(),
            "two\nlines",
            "it was dropped or renamed",
        )
        .to_string();
        assert!(!message.contains('\n'), "{message:?}");
        assert!(message.contains("changed column 'two"), "{message}");
    }

    /// The names in a refusal come out of the table, so the one-line guarantee above has to hold
    /// for a schema that names a column with a newline in it rather than only for the names a
    /// test picks.
    #[test]
    fn a_name_the_table_chose_cannot_split_a_refusal() {
        let message = unmatched_nested_field(
            &test_table_url(),
            "two\nlines",
            "holds a nested field 'also\rsplit' that the table's column mapping does not name",
        )
        .to_string();

        assert!(
            !message.contains('\n') && !message.contains('\r'),
            "a name the table chose must not split the refusal: {message:?}"
        );
        assert!(
            message.contains(r"column 'two\nlines'"),
            "the column must still be named, with the break escaped in place: {message}"
        );
        assert!(
            message.contains(r"nested field 'also\rsplit'"),
            "the nested name must still be named, with the break escaped in place: {message}"
        );
    }

    /// Escaping rather than replacing is what makes the rendered name identify one column: an
    /// operator reads this message to find the column in their own schema, so two columns that
    /// differ only in a control character must not render the same way.
    #[test]
    fn two_names_differing_only_in_a_control_character_render_differently() {
        let tabbed =
            unmatched_nested_field(&test_table_url(), "a\tb", "holds something unmappable")
                .to_string();
        let spaced = unmatched_nested_field(&test_table_url(), "a b", "holds something unmappable")
            .to_string();

        assert_ne!(
            tabbed, spaced,
            "`a\\tb` and `a b` are different columns and must not produce the same refusal"
        );
        assert!(
            tabbed.contains(r"column 'a\tb'"),
            "the tab must survive as an escape rather than becoming a space: {tabbed}"
        );
    }

    /// A schema is free to name a column with a megabyte of text. One refusal must stay a message
    /// someone can read, not a copy of that name.
    #[test]
    fn a_name_longer_than_the_cap_is_truncated() {
        let message = unmatched_nested_field(
            &test_table_url(),
            &"x".repeat(MAX_RENDERED_CHARS * 4),
            "holds something unmappable",
        )
        .to_string();

        assert!(
            message.chars().count() < MAX_RENDERED_CHARS * 3,
            "an oversized name must not be copied into the refusal whole: {} chars",
            message.chars().count()
        );
        assert!(
            message.contains('\u{2026}'),
            "a truncated name must say it was truncated: {message}"
        );
    }

    /// The cap has to bound what the refusal *allocates*, not only what it renders — a capacity
    /// hint taken from the oversized input would spend the megabyte the cap exists to avoid.
    #[test]
    fn an_oversized_name_does_not_reserve_its_own_length() {
        let rendered = as_one_line(&"x".repeat(MAX_RENDERED_CHARS * 2000));

        assert!(
            rendered.capacity() < MAX_RENDERED_CHARS * 8,
            "the rendering reserved {} bytes for a name it truncates to {MAX_RENDERED_CHARS} chars",
            rendered.capacity()
        );
    }

    #[test]
    #[expect(clippy::similar_names)]
    fn test_to_delta_kernel_expr() {
        // Test basic column reference
        let col_expr = col("name");
        let dk_expr = to_delta_kernel_expr(&col_expr);
        assert!(dk_expr.is_some(), "Column expression should be supported");

        // Test basic literal
        let lit_expr = lit("value");
        let dk_expr = to_delta_kernel_expr(&lit_expr);
        assert!(dk_expr.is_some(), "Literal expression should be supported");

        // Test comparison operators
        // Equality
        let eq_expr = col("age").eq(lit(30));
        let dk_expr = to_delta_kernel_expr(&eq_expr);
        assert!(dk_expr.is_some(), "Equality expression should be supported");

        // Less than
        let lt_expr = col("age").lt(lit(30));
        let dk_expr = to_delta_kernel_expr(&lt_expr);
        assert!(
            dk_expr.is_some(),
            "Less than expression should be supported"
        );

        // Greater than
        let gt_expr = col("age").gt(lit(30));
        let dk_expr = to_delta_kernel_expr(&gt_expr);
        assert!(
            dk_expr.is_some(),
            "Greater than expression should be supported"
        );

        // Less than or equal
        let lte_expr = col("age").lt_eq(lit(30));
        let dk_expr = to_delta_kernel_expr(&lte_expr);
        assert!(
            dk_expr.is_some(),
            "Less than or equal expression should be supported"
        );

        // Greater than or equal
        let gte_expr = col("age").gt_eq(lit(30));
        let dk_expr = to_delta_kernel_expr(&gte_expr);
        assert!(
            dk_expr.is_some(),
            "Greater than or equal expression should be supported"
        );

        // Not equal
        let neq_expr = col("age").not_eq(lit(30));
        let dk_expr = to_delta_kernel_expr(&neq_expr);
        assert!(
            dk_expr.is_some(),
            "Not equal expression should be supported"
        );

        // Test arithmetic operators using binary expressions directly
        // Addition
        let add_expr = datafusion::logical_expr::BinaryExpr::new(
            Box::new(col("age")),
            Operator::Plus,
            Box::new(lit(5)),
        );
        let dk_expr = to_delta_kernel_expr(&Expr::BinaryExpr(add_expr));
        assert!(dk_expr.is_some(), "Addition expression should be supported");

        // Subtraction
        let sub_expr = datafusion::logical_expr::BinaryExpr::new(
            Box::new(col("age")),
            Operator::Minus,
            Box::new(lit(5)),
        );
        let dk_expr = to_delta_kernel_expr(&Expr::BinaryExpr(sub_expr));
        assert!(
            dk_expr.is_some(),
            "Subtraction expression should be supported"
        );

        // Multiplication
        let mul_expr = datafusion::logical_expr::BinaryExpr::new(
            Box::new(col("age")),
            Operator::Multiply,
            Box::new(lit(2)),
        );
        let dk_expr = to_delta_kernel_expr(&Expr::BinaryExpr(mul_expr));
        assert!(
            dk_expr.is_some(),
            "Multiplication expression should be supported"
        );

        // Division
        let div_expr = datafusion::logical_expr::BinaryExpr::new(
            Box::new(col("age")),
            Operator::Divide,
            Box::new(lit(2)),
        );
        let dk_expr = to_delta_kernel_expr(&Expr::BinaryExpr(div_expr));
        assert!(dk_expr.is_some(), "Division expression should be supported");

        // Test null check
        let is_null_expr = col("optional_field").is_null();
        let dk_expr = to_delta_kernel_expr(&is_null_expr);
        assert!(dk_expr.is_some(), "IsNull expression should be supported");

        // Test is_not_null
        let is_not_null_expr = col("required_field").is_not_null();
        let dk_expr = to_delta_kernel_expr(&is_not_null_expr);
        assert!(
            dk_expr.is_some(),
            "IsNotNull expression should be supported"
        );

        // Test NOT expression
        let not_expr = not(col("active").eq(lit(false)));
        let dk_expr = to_delta_kernel_expr(&not_expr);
        assert!(dk_expr.is_some(), "Not expression should be supported");

        // Test unsupported expressions
        let case_expr = datafusion::logical_expr::case(col("status"))
            .when(lit("active"), lit(1))
            .otherwise(lit(0))
            .expect("Failed to create case expression");
        let dk_expr = to_delta_kernel_expr(&case_expr);
        assert!(
            dk_expr.is_none(),
            "CASE expressions should not be supported"
        );

        let in_list_expr = datafusion::logical_expr::in_list(
            col("status"),
            vec![lit("active"), lit("pending")],
            false,
        );
        let dk_expr = to_delta_kernel_expr(&in_list_expr);
        assert!(
            dk_expr.is_none(),
            "IN LIST expressions should not be supported"
        );

        let alias_expr = col("age").alias("years");
        let dk_expr = to_delta_kernel_expr(&alias_expr);
        assert!(
            dk_expr.is_none(),
            "ALIAS expressions should not be supported"
        );
    }

    #[test]
    fn test_to_delta_kernel_scalar() {
        // Test string scalar
        let scalar = ScalarValue::Utf8(Some("test".to_string()));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert string scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::String(s) if s == "test"));

        // Test other string types
        let scalar = ScalarValue::Utf8View(Some("test_view".to_string()));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Utf8View scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::String(s) if s == "test_view"));

        let scalar = ScalarValue::LargeUtf8(Some("large_test".to_string()));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert LargeUtf8 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::String(s) if s == "large_test"));

        // Test integer scalars
        let scalar = ScalarValue::Int8(Some(8));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Int8 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Byte(v) if v == 8));

        let scalar = ScalarValue::Int16(Some(16));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Int16 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Short(v) if v == 16));

        let scalar = ScalarValue::Int32(Some(32));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Int32 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Integer(v) if v == 32));

        let scalar = ScalarValue::Int64(Some(64));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Int64 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Long(v) if v == 64));

        // Test unsigned integer conversion
        let scalar = ScalarValue::UInt8(Some(8));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert UInt8 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Short(v) if v == 8));

        let scalar = ScalarValue::UInt16(Some(16));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert UInt16 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Integer(v) if v == 16));

        let scalar = ScalarValue::UInt32(Some(32));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert UInt32 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Long(v) if v == 32));

        let scalar = ScalarValue::UInt64(Some(64));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert UInt64 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Long(v) if v == 64));

        // Test large UInt64 conversion (edge case)
        let max_i64 = i64::MAX as u64;
        let scalar = ScalarValue::UInt64(Some(max_i64));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert max UInt64 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Long(v) if v == i64::MAX));

        // Test UInt64 that's too large to fit in i64 (should return None)
        let too_large = (i64::MAX as u64) + 1;
        let scalar = ScalarValue::UInt64(Some(too_large));
        let dk_scalar = to_delta_kernel_scalar(scalar);
        assert!(dk_scalar.is_none());

        // Test float scalars without Float16 (not available in this crate)
        let scalar = ScalarValue::Float32(Some(32.5));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Float32 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Float(v) if (v - 32.5).abs() < f32::EPSILON));

        let scalar = ScalarValue::Float64(Some(64.5));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Float64 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Double(v) if (v - 64.5).abs() < f64::EPSILON));

        // Test boolean scalar
        let scalar = ScalarValue::Boolean(Some(true));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Boolean scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Boolean(v) if v));

        // Test null scalars
        let scalar = ScalarValue::Int32(None);
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Int32 null scalar to delta kernel scalar");
        assert!(
            matches!(dk_scalar, Scalar::Null(dt) if matches!(dt, delta_kernel::schema::DataType::Primitive(PrimitiveType::Integer)))
        );

        let scalar = ScalarValue::Utf8(None);
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Utf8 null scalar to delta kernel scalar");
        assert!(
            matches!(dk_scalar, Scalar::Null(dt) if matches!(dt, delta_kernel::schema::DataType::Primitive(PrimitiveType::String)))
        );

        // Test timestamp scalar with different time units
        let scalar = ScalarValue::TimestampSecond(Some(10), None);
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert TimestampSecond scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::TimestampNtz(v) if v == 10_000_000)); // Converted to microseconds

        let scalar = ScalarValue::TimestampMillisecond(Some(10_000), None);
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert TimestampMillisecond scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::TimestampNtz(v) if v == 10_000_000)); // Converted to microseconds

        let scalar = ScalarValue::TimestampMicrosecond(Some(1_000_000), None);
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert TimestampMicrosecond scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::TimestampNtz(v) if v == 1_000_000));

        let scalar = ScalarValue::TimestampNanosecond(Some(1_000_000_000), None);
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert TimestampNanosecond scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::TimestampNtz(v) if v == 1_000_000)); // Converted to microseconds

        // Test timestamp with timezone
        let scalar = ScalarValue::TimestampMicrosecond(Some(1_000_000), Some("UTC".into()));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Timestamp with timezone scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Timestamp(v) if v == 1_000_000));

        // Test decimal scalar
        let scalar = ScalarValue::Decimal128(Some(1234), 10, 2);
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Decimal128 scalar to delta kernel scalar");
        assert!(
            matches!(dk_scalar, Scalar::Decimal(v) if v == DecimalData::try_new(1234, DecimalType::try_new(10, 2).expect("valid decimal")).expect("valid decimal"))
        );

        // Test binary data
        let binary_data = vec![1, 2, 3, 4];
        let scalar = ScalarValue::Binary(Some(binary_data.clone()));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Binary scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Binary(v) if v == binary_data));

        // Test Date32
        let scalar = ScalarValue::Date32(Some(18000)); // Some number of days since epoch
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Date32 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Date(v) if v == 18000));

        // Test Date64
        let days = 100;
        let millis = i64::from(days) * 24 * 60 * 60 * 1000;
        let scalar = ScalarValue::Date64(Some(millis));
        let dk_scalar = to_delta_kernel_scalar(scalar)
            .expect("Failed to convert Date64 scalar to delta kernel scalar");
        assert!(matches!(dk_scalar, Scalar::Date(v) if v == days));

        // Test unsupported types (we don't need to test the exact construction since we only care about the return value)
        let dk_scalar = to_delta_kernel_scalar(ScalarValue::Null);
        assert!(dk_scalar.is_none());
    }

    #[test]
    fn test_filters_to_delta_kernel_expr() {
        // Test empty filters
        let filters: Vec<Expr> = vec![];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(dk_expr.is_none(), "Empty filters should return None");

        // Test single filter (equality)
        let filters = vec![col("age").eq(lit(30))];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(dk_expr.is_some(), "Single filter should be converted");

        // Test multiple filters
        let filters = vec![col("age").gt(lit(20)), col("name").eq(lit("John"))];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(
            dk_expr.is_some(),
            "Multiple filters should be converted to a single expression"
        );

        // Test filters with unsupported expressions
        let case_expr = datafusion::logical_expr::case(col("status"))
            .when(lit("active"), lit(1))
            .otherwise(lit(0))
            .expect("Failed to create case expression for unsupported expressions test");

        let filters = vec![col("age").gt(lit(20)), case_expr.clone()];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(
            dk_expr.is_some(),
            "Mix of supported and unsupported filters should return the supported ones"
        );

        // Test filters with only unsupported expressions
        let filters = vec![case_expr.clone()];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(
            dk_expr.is_none(),
            "Only unsupported filters should return None"
        );

        // Test with multiple unsupported expressions
        let filters = vec![
            case_expr,
            datafusion::logical_expr::in_list(
                col("status"),
                vec![lit("active"), lit("pending")],
                false,
            ),
        ];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(
            dk_expr.is_none(),
            "Multiple unsupported filters should return None"
        );

        // Test AND variadic operator
        let filters = vec![
            col("age").gt(lit(20)).and(col("name").eq(lit("John"))),
            col("active").eq(lit(true)),
        ];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(
            dk_expr.is_some(),
            "AND variadic operator should be supported"
        );

        // Test OR variadic operator
        let filters = vec![
            col("age").gt(lit(20)).or(col("name").eq(lit("John"))),
            col("active").eq(lit(true)),
        ];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(
            dk_expr.is_some(),
            "OR variadic operator should be supported"
        );

        // Test nested variadic operators
        let filters = vec![
            col("age")
                .gt(lit(20))
                .and(col("name").eq(lit("John")))
                .or(col("active").eq(lit(true))),
        ];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(
            dk_expr.is_some(),
            "Nested variadic operators should be supported"
        );
    }

    #[test]
    fn test_complex_filters_to_delta_kernel_expr() {
        // Test simple comparison expressions
        let filter = col("category").eq(lit("electronics"));
        let filters = vec![filter];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(
            dk_expr.is_some(),
            "Simple equality expression should be supported"
        );

        // Test NOT expressions
        let filter = not(col("deleted").eq(lit(true)));
        let filters = vec![filter];
        let dk_expr = filters_to_delta_kernel_predicate(&filters);
        assert!(dk_expr.is_some(), "NOT expression should be supported");
    }

    fn deleted(rows: &[u64]) -> RoaringTreemap {
        rows.iter().copied().collect()
    }

    /// Plans the row groups of a data file named `part-0.parquet`.
    fn accesses(
        deleted_rows: &[u64],
        row_group_num_rows: &[i64],
    ) -> Result<Vec<RowGroupAccess>, DataFusionError> {
        row_group_accesses(&deleted(deleted_rows), row_group_num_rows, "part-0.parquet")
    }

    fn selection(selectors: Vec<RowSelector>) -> RowGroupAccess {
        RowGroupAccess::Selection(selectors.into())
    }

    /// The plan built from a boolean per row of the file, with `false` for a deleted row.
    fn dense_mask_plan(deleted_rows: &[u64], row_group_num_rows: &[usize]) -> Vec<RowGroupAccess> {
        let mut keep = vec![true; row_group_num_rows.iter().sum()];
        for &row in deleted_rows {
            keep[usize::try_from(row).expect("row index")] = false;
        }
        let mut start = 0;
        row_group_num_rows
            .iter()
            .map(|&num_rows| {
                let mask = &keep[start..start + num_rows];
                start += num_rows;
                if mask.iter().all(|&kept| !kept) {
                    RowGroupAccess::Skip
                } else if mask.iter().all(|&kept| kept) {
                    RowGroupAccess::Scan
                } else {
                    RowGroupAccess::Selection(RowSelection::from_filters(&[mask.to_vec().into()]))
                }
            })
            .collect()
    }

    #[test]
    fn a_row_group_is_scanned_skipped_or_read_around_its_deleted_rows() {
        assert_eq!(accesses(&[], &[5]).expect("plan"), [RowGroupAccess::Scan]);
        assert_eq!(
            accesses(&[0, 1, 2, 3, 4], &[5]).expect("plan"),
            [RowGroupAccess::Skip]
        );
        assert_eq!(
            accesses(&[3], &[5]).expect("plan"),
            [selection(vec![
                RowSelector::select(3),
                RowSelector::skip(1),
                RowSelector::select(1),
            ])]
        );
    }

    #[test]
    fn deleted_rows_are_placed_by_their_row_group_offset() {
        assert_eq!(
            accesses(&[5, 6, 7], &[5, 5]).expect("plan"),
            [
                RowGroupAccess::Scan,
                selection(vec![RowSelector::skip(3), RowSelector::select(2)]),
            ]
        );
    }

    #[test]
    fn rows_after_the_last_deleted_row_are_kept() {
        assert_eq!(
            accesses(&[1], &[5]).expect("plan"),
            [selection(vec![
                RowSelector::select(1),
                RowSelector::skip(1),
                RowSelector::select(3),
            ])]
        );
        assert_eq!(
            accesses(&[], &[3, 2]).expect("plan"),
            [RowGroupAccess::Scan, RowGroupAccess::Scan]
        );
        assert_eq!(
            accesses(&[1], &[0, 5]).expect("plan"),
            [
                RowGroupAccess::Skip,
                selection(vec![
                    RowSelector::select(1),
                    RowSelector::skip(1),
                    RowSelector::select(3),
                ]),
            ]
        );
    }

    #[test]
    fn every_deletion_of_a_small_file_plans_what_a_dense_mask_plans() {
        // Ten rows in three row groups, with every subset of them deleted.
        for subset in 0_u32..1 << 10 {
            let deleted_rows = (0..10_u64)
                .filter(|row| subset & (1 << row) != 0)
                .collect::<Vec<_>>();
            assert_eq!(
                accesses(&deleted_rows, &[3, 4, 3]).expect("plan"),
                dense_mask_plan(&deleted_rows, &[3, 4, 3]),
                "deleted rows {deleted_rows:?}"
            );
        }
    }

    #[test]
    fn a_huge_file_with_a_few_deleted_rows_plans_a_few_selectors() {
        const ROWS: u64 = 1 << 40;
        let row_group = i64::try_from(ROWS).expect("row count");
        assert_eq!(
            accesses(&[7, ROWS / 2, ROWS + 3], &[row_group; 3]).expect("plan"),
            [
                selection(vec![
                    RowSelector::select(7),
                    RowSelector::skip(1),
                    RowSelector::select(usize::try_from(ROWS / 2 - 8).expect("rows")),
                    RowSelector::skip(1),
                    RowSelector::select(usize::try_from(ROWS / 2 - 1).expect("rows")),
                ]),
                selection(vec![
                    RowSelector::select(3),
                    RowSelector::skip(1),
                    RowSelector::select(usize::try_from(ROWS - 4).expect("rows")),
                ]),
                RowGroupAccess::Scan,
            ]
        );
    }

    #[test]
    fn a_row_group_that_starts_in_a_block_of_2_pow_32_rows_with_no_deleted_row_keeps_its_deletions()
    {
        // The deleted row is in the second block of 2^32 rows, at a lower offset in its block than
        // where its row group starts in the first block.
        const BLOCK: u64 = 1 << 32;
        let first_row_group = i64::try_from(BLOCK - 10).expect("row count");
        assert_eq!(
            accesses(&[BLOCK + 3], &[first_row_group, 30]).expect("plan"),
            [
                RowGroupAccess::Scan,
                selection(vec![
                    RowSelector::select(13),
                    RowSelector::skip(1),
                    RowSelector::select(16),
                ]),
            ]
        );
    }

    #[test]
    fn a_deleted_row_past_the_end_of_its_file_is_refused() {
        // Ten rows: row 9 is the last one, and row 10 does not exist.
        assert_eq!(
            accesses(&[9], &[5, 5]).expect("row 9 exists"),
            [
                RowGroupAccess::Scan,
                selection(vec![RowSelector::select(4), RowSelector::skip(1)]),
            ]
        );
        assert_eq!(
            accesses(&[9, 10], &[5, 5])
                .expect_err("row 10 does not exist")
                .to_string(),
            "Execution error: Delta Lake table is corrupt: the deletion vector of data file \
             'part-0.parquet' deletes row 10, but the file has 10 rows."
        );
    }

    #[test]
    fn a_row_group_with_a_negative_or_overflowing_row_count_is_refused() {
        let refusal = "Execution error: Delta Lake data file 'part-0.parquet' is corrupt: its row \
                       group row counts are not valid.";
        assert_eq!(
            accesses(&[1], &[i64::MAX, i64::MAX, i64::MAX])
                .expect_err("the row counts add up to more than u64::MAX")
                .to_string(),
            refusal
        );
        assert_eq!(
            accesses(&[1], &[5, -1])
                .expect_err("a row group cannot have -1 rows")
                .to_string(),
            refusal
        );
    }

    #[test]
    fn test_get_table_location() {
        // Test path with trailing slash (should remain unchanged)
        assert_eq!(
            ensure_folder_location("s3://my_bucket/".to_string()),
            "s3://my_bucket/"
        );

        // Test path without trailing slash (should add slash)
        assert_eq!(
            ensure_folder_location("s3://my_bucket".to_string()),
            "s3://my_bucket/"
        );

        // Test path with nested folders
        assert_eq!(
            ensure_folder_location("s3://my_bucket/data/table".to_string()),
            "s3://my_bucket/data/table/"
        );
    }
}

#[cfg(test)]
mod column_mapping_filter_tests {
    //! Pushed-down filters on column-mapped tables must name nested fields by their physical
    //! names, which every struct child has in `name` and `id` mode whether or not it was renamed.
    use super::*;
    use datafusion::execution::context::SessionContext;
    use datafusion::functions::core::get_field as get_field_udf;
    use datafusion::functions_nested::extract::array_element_udf;
    use datafusion::logical_expr::col;
    use delta_kernel::schema::{
        ArrayType, ColumnMetadataKey, DataType as DeltaType, MapType, MetadataValue, StructField,
        StructType,
    };

    fn mapped(name: &str, physical: &str, id: i64, data_type: impl Into<DeltaType>) -> StructField {
        StructField::new(name, data_type, true).with_metadata([
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String(physical.to_string()),
            ),
            (
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(id),
            ),
        ])
    }

    fn struct_of(fields: Vec<StructField>) -> StructType {
        StructType::try_new(fields).expect("a valid test struct")
    }

    #[test]
    fn a_loaded_column_the_latest_snapshot_reads_differently_refuses_the_scan() {
        let id = || mapped("id", "col-id", 1, DeltaType::INTEGER);
        let amount = || mapped("amount", "col-amount", 2, DeltaType::INTEGER);
        let status = || mapped("status", "col-status", 3, DeltaType::STRING);
        let a = || mapped("a", "col-st-a", 5, DeltaType::INTEGER);
        let st = |fields: Vec<StructField>| mapped("st", "col-st", 4, struct_of(fields));
        let loaded = struct_of(vec![id(), amount(), status(), st(vec![a()])]);
        let mode = ColumnMappingMode::Name;
        let changed = |latest: Vec<StructField>| {
            first_changed_column(&loaded, mode, &struct_of(latest), mode)
        };
        let changed_column =
            |column: &str, change: &'static str| Some((column.to_string(), change));

        let note = mapped("note", "col-note", 6, DeltaType::STRING);
        let nested_note = mapped("note", "col-st-note", 7, DeltaType::STRING);
        assert_eq!(
            changed(vec![
                id(),
                amount(),
                status(),
                st(vec![a(), nested_note]),
                note
            ]),
            None
        );
        let commented = a().add_metadata([("comment", MetadataValue::String("x".to_string()))]);
        assert_eq!(
            changed(vec![id(), amount(), status(), st(vec![commented])]),
            None
        );

        let renamed = mapped("total", "col-amount", 2, DeltaType::INTEGER);
        assert_eq!(
            changed(vec![id(), renamed, status(), st(vec![a()])]),
            changed_column("amount", "it was dropped or renamed")
        );
        let added_again = mapped("status", "col-status-2", 8, DeltaType::STRING);
        assert_eq!(
            changed(vec![id(), amount(), added_again, st(vec![a()])]),
            changed_column("status", "it was dropped and added again")
        );
        let widened = mapped("amount", "col-amount", 2, DeltaType::LONG);
        assert_eq!(
            changed(vec![id(), widened, status(), st(vec![a()])]),
            changed_column("amount", "its type or a field inside it changed")
        );
        let nested_renamed = mapped("b", "col-st-a", 5, DeltaType::INTEGER);
        let nested_added_again = mapped("a", "col-st-a-2", 9, DeltaType::INTEGER);
        let not_null = |field: StructField| StructField {
            nullable: false,
            ..field
        };
        let loaded_not_null = struct_of(vec![mapped(
            "st",
            "col-st",
            4,
            struct_of(vec![not_null(a())]),
        )]);
        for latest in [vec![nested_renamed], vec![nested_added_again]] {
            assert_eq!(
                changed(vec![id(), amount(), status(), st(latest)]),
                changed_column("st", "its type or a field inside it changed")
            );
        }
        assert_eq!(
            first_changed_column(
                &loaded_not_null,
                mode,
                &struct_of(vec![st(vec![a()])]),
                mode
            ),
            changed_column("st", "its type or a field inside it changed")
        );
        let loaded_required = struct_of(vec![id(), not_null(amount())]);
        let relaxed = struct_of(vec![id(), amount()]);
        assert_eq!(
            first_dropped_not_null(&loaded_required, &relaxed),
            Some("amount".to_string())
        );
        assert_eq!(first_dropped_not_null(&relaxed, &loaded_required), None);
        assert_eq!(
            first_dropped_not_null(&loaded_required, &struct_of(vec![id()])),
            None
        );
        let required_st = |a: StructField| not_null(st(vec![a]));
        assert_eq!(
            first_dropped_not_null(
                &struct_of(vec![id(), required_st(not_null(a()))]),
                &struct_of(vec![id(), required_st(a())])
            ),
            Some("st.a".to_string())
        );
        assert_eq!(
            first_dropped_not_null(
                &struct_of(vec![id(), st(vec![not_null(a())])]),
                &struct_of(vec![id(), st(vec![a()])])
            ),
            None
        );

        let element = |fields: Vec<StructField>, contains_null: bool| {
            mapped(
                "l",
                "col-l",
                10,
                ArrayType::new(struct_of(fields), contains_null),
            )
        };
        let value = |fields: Vec<StructField>, value_contains_null: bool| {
            let map = MapType::new(DeltaType::STRING, struct_of(fields), value_contains_null);
            mapped("m", "col-m", 11, map)
        };
        let loaded_nested = struct_of(vec![element(vec![a()], false), value(vec![a()], false)]);
        let changed_nested = |latest: Vec<StructField>| {
            first_changed_column(&loaded_nested, mode, &struct_of(latest), mode)
        };
        let b = || mapped("b", "col-b", 12, DeltaType::INTEGER);
        assert_eq!(
            changed_nested(vec![
                element(vec![a(), b()], false),
                value(vec![a(), b()], false)
            ]),
            None
        );
        let in_element = changed_column("l", "its type or a field inside it changed");
        let in_value = changed_column("m", "its type or a field inside it changed");
        let renamed_a = || mapped("b", "col-st-a", 5, DeltaType::INTEGER);
        assert_eq!(
            changed_nested(vec![
                element(vec![renamed_a()], false),
                value(vec![a()], false)
            ]),
            in_element
        );
        assert_eq!(
            changed_nested(vec![
                element(vec![a()], false),
                value(vec![renamed_a()], false)
            ]),
            in_value
        );
        assert_eq!(
            changed_nested(vec![element(vec![a()], true), value(vec![a()], false)]),
            in_element
        );
        assert_eq!(
            changed_nested(vec![element(vec![a()], false), value(vec![a()], true)]),
            in_value
        );
        // A nested field that became NOT NULL still reads into the loaded, nullable one.
        assert_eq!(
            changed(vec![id(), amount(), status(), st(vec![not_null(a())])]),
            None
        );

        // Upgrading a table to column mapping keeps each name, nested ones too, as its physical name.
        let plain = struct_of(vec![
            StructField::new("id", DeltaType::INTEGER, true),
            StructField::new(
                "st",
                struct_of(vec![StructField::new("a", DeltaType::INTEGER, true)]),
                true,
            ),
        ]);
        let upgraded = struct_of(vec![
            mapped("id", "id", 1, DeltaType::INTEGER),
            mapped(
                "st",
                "st",
                2,
                struct_of(vec![mapped("a", "a", 3, DeltaType::INTEGER)]),
            ),
        ]);
        assert_eq!(
            first_changed_column(&plain, ColumnMappingMode::None, &upgraded, mode),
            None
        );
        assert_eq!(
            first_changed_column(&loaded, mode, &plain, ColumnMappingMode::None),
            changed_column("id", "the table's column mapping changed")
        );
        // Upgraded, then dropped and added again: a new physical name under the new mode.
        let added_after_upgrade = struct_of(vec![mapped("id", "col-id-2", 1, DeltaType::INTEGER)]);
        assert_eq!(
            first_changed_column(&plain, ColumnMappingMode::None, &added_after_upgrade, mode),
            changed_column("id", "the table's column mapping changed")
        );
        let nested_added_after_upgrade = struct_of(vec![
            mapped("id", "id", 1, DeltaType::INTEGER),
            mapped(
                "st",
                "st",
                2,
                struct_of(vec![mapped("a", "col-st-a-2", 3, DeltaType::INTEGER)]),
            ),
        ]);
        assert_eq!(
            first_changed_column(
                &plain,
                ColumnMappingMode::None,
                &nested_added_after_upgrade,
                mode
            ),
            changed_column("st", "its type or a field inside it changed")
        );
        let keyed = |key: DeltaType| {
            struct_of(vec![mapped(
                "k",
                "col-k",
                13,
                MapType::new(key, DeltaType::STRING, true),
            )])
        };
        assert_eq!(
            first_changed_column(
                &keyed(DeltaType::INTEGER),
                mode,
                &keyed(DeltaType::LONG),
                mode
            ),
            changed_column("k", "its type or a field inside it changed")
        );
    }

    /// `id INT`, `st STRUCT<a INT, label STRING>` where `label` was renamed from `b`,
    /// `outer STRUCT<inner STRUCT<x INT>>`, `l ARRAY<STRUCT<a INT>>`, and
    /// `m MAP<STRING, STRUCT<a INT>>`. Every field carries a physical name, as Spark writes them.
    fn table_schema() -> StructType {
        let st = struct_of(vec![
            mapped("a", "col-st-a", 3, DeltaType::INTEGER),
            mapped("label", "col-st-b", 4, DeltaType::STRING),
        ]);
        let inner = struct_of(vec![mapped("x", "col-x", 7, DeltaType::INTEGER)]);
        let outer = struct_of(vec![mapped("inner", "col-inner", 6, inner)]);
        let element = struct_of(vec![mapped("a", "col-l-a", 9, DeltaType::INTEGER)]);
        let value = struct_of(vec![mapped("a", "col-m-a", 11, DeltaType::INTEGER)]);
        struct_of(vec![
            mapped("id", "col-id", 1, DeltaType::INTEGER),
            mapped("st", "col-st", 2, st),
            mapped("outer", "col-outer", 5, outer),
            mapped("l", "col-l", 8, ArrayType::new(element, true)),
            mapped(
                "m",
                "col-m",
                10,
                MapType::new(DeltaType::STRING, value, true),
            ),
        ])
    }

    fn get_field(args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(get_field_udf(), args))
    }

    fn array_element(list: Expr, index: Expr) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            array_element_udf(),
            vec![list, index],
        ))
    }

    const MODES: [ColumnMappingMode; 2] = [ColumnMappingMode::Name, ColumnMappingMode::Id];

    fn rewrite(expr: Expr, mode: ColumnMappingMode) -> Expr {
        rewrite_to_physical_names(expr, &table_schema(), mode).expect("rewrite should succeed")
    }

    /// Plans `expr` against the physical parquet schema, as the scan does.
    fn plans_physically(expr: Expr, mode: ColumnMappingMode) -> Result<(), DataFusionError> {
        let mapping = build_physical_schema_mapping(&table_schema(), mode);
        let schema = DFSchema::try_from(Arc::new(mapping.schema))?;
        SessionContext::new()
            .state()
            .create_physical_expr(expr, &schema)
            .map(|_| ())
    }

    #[test]
    fn an_unrenamed_struct_field_is_rewritten_to_its_physical_name() {
        for mode in MODES {
            let filter = get_field(vec![col("st"), lit("a")]).eq(lit(1));
            let physical = rewrite(filter, mode);
            assert_eq!(
                physical,
                get_field(vec![col("col-st"), lit("col-st-a")]).eq(lit(1)),
                "{mode:?}"
            );
            plans_physically(physical, mode).expect("the rewritten filter should plan");
        }
    }

    #[test]
    fn a_renamed_struct_field_is_rewritten_to_its_physical_name() {
        for mode in MODES {
            let filter = get_field(vec![col("st"), lit("label")]).eq(lit("y"));
            let physical = rewrite(filter, mode);
            assert_eq!(
                physical,
                get_field(vec![col("col-st"), lit("col-st-b")]).eq(lit("y")),
                "{mode:?}"
            );
            plans_physically(physical, mode).expect("the rewritten filter should plan");
        }
    }

    #[test]
    fn the_logical_filter_does_not_plan_against_the_physical_schema() {
        // The bug: renaming only the column leaves `'a'`, which the physical struct lacks.
        for mode in MODES {
            let half_rewritten = get_field(vec![col("col-st"), lit("a")]).eq(lit(1));
            let err = plans_physically(half_rewritten, mode).expect_err("should not plan");
            assert!(
                err.to_string().contains("Field a not found in struct"),
                "{err}"
            );
        }
    }

    #[test]
    fn nested_struct_fields_are_rewritten_at_every_level() {
        for mode in MODES {
            // `outer['inner']['x']` as nested calls and as one multi-step path.
            let nested = get_field(vec![get_field(vec![col("outer"), lit("inner")]), lit("x")]);
            let path = get_field(vec![col("outer"), lit("inner"), lit("x")]);
            assert_eq!(
                rewrite(nested.clone().gt(lit(1)), mode),
                get_field(vec![
                    get_field(vec![col("col-outer"), lit("col-inner")]),
                    lit("col-x")
                ])
                .gt(lit(1)),
            );
            assert_eq!(
                rewrite(path.clone(), mode),
                get_field(vec![col("col-outer"), lit("col-inner"), lit("col-x")]),
            );
            plans_physically(rewrite(nested.gt(lit(1)), mode), mode).expect("nested should plan");
            plans_physically(rewrite(path.gt(lit(1)), mode), mode).expect("path should plan");
        }
    }

    #[test]
    fn a_struct_inside_a_list_is_rewritten_and_the_index_is_kept() {
        for mode in MODES {
            let filter = get_field(vec![array_element(col("l"), lit(1_i64)), lit("a")]).eq(lit(1));
            let physical = rewrite(filter, mode);
            assert_eq!(
                physical,
                get_field(vec![
                    array_element(col("col-l"), lit(1_i64)),
                    lit("col-l-a")
                ])
                .eq(lit(1)),
            );
            plans_physically(physical, mode).expect("the list filter should plan");
        }
    }

    #[test]
    fn a_struct_inside_a_map_value_is_rewritten_and_the_key_is_kept() {
        for mode in MODES {
            let filter = get_field(vec![col("m"), lit("a"), lit("a")]).eq(lit(1));
            let physical = rewrite(filter, mode);
            assert_eq!(
                physical,
                get_field(vec![col("col-m"), lit("a"), lit("col-m-a")]).eq(lit(1)),
                "the map key `a` is a value, not a field name"
            );
            plans_physically(physical, mode).expect("the map filter should plan");
        }
    }

    #[test]
    fn a_utf8_view_field_name_stays_a_utf8_view() {
        let name = Expr::Literal(ScalarValue::Utf8View(Some("a".to_string())), None);
        let physical = rewrite(get_field(vec![col("st"), name]), ColumnMappingMode::Name);
        assert_eq!(
            physical,
            get_field(vec![
                col("col-st"),
                Expr::Literal(ScalarValue::Utf8View(Some("col-st-a".to_string())), None)
            ]),
        );
    }

    #[test]
    fn an_unknown_field_keeps_its_name_and_only_the_column_is_rewritten() {
        let filter = get_field(vec![col("st"), lit("missing")]).eq(lit(1));
        assert_eq!(
            rewrite(filter, ColumnMappingMode::Name),
            get_field(vec![col("col-st"), lit("missing")]).eq(lit(1)),
        );
    }

    #[test]
    fn a_conjunct_that_does_not_plan_is_dropped_and_the_rest_is_kept() {
        let mode = ColumnMappingMode::Name;
        let mapping = build_physical_schema_mapping(&table_schema(), mode);
        let schema = DFSchema::try_from(Arc::new(mapping.schema)).expect("schema");
        let state = SessionContext::new().state();
        let filters = vec![
            get_field(vec![col("st"), lit("missing")])
                .eq(lit(1))
                .and(col("id").eq(lit(2))),
        ];

        let planned = physical_filter(&state, filters, &schema, |filter| {
            rewrite_to_physical_names(filter, &table_schema(), mode)
        })
        .expect("an unplannable conjunct must not fail the scan");

        let rendered = planned.to_string();
        assert!(rendered.contains("col-id"), "{rendered}");
        assert!(!rendered.contains("missing"), "{rendered}");
    }

    #[test]
    fn no_plannable_conjunct_leaves_a_true_predicate() {
        let mode = ColumnMappingMode::Id;
        let mapping = build_physical_schema_mapping(&table_schema(), mode);
        let schema = DFSchema::try_from(Arc::new(mapping.schema)).expect("schema");
        let state = SessionContext::new().state();
        let filters = vec![get_field(vec![col("st"), lit("missing")]).eq(lit(1))];

        let planned = physical_filter(&state, filters, &schema, |filter| {
            rewrite_to_physical_names(filter, &table_schema(), mode)
        })
        .expect("an unplannable filter must not fail the scan");
        assert_eq!(planned.to_string(), "true");
    }
}

#[cfg(test)]
mod table_read_tests {
    //! Reads small Delta tables written to a temporary directory in the shapes Spark writes.
    use super::*;
    use chrono::NaiveDate;
    use datafusion::assert_batches_eq;
    use datafusion::execution::context::SessionContext;
    use parquet::data_type::{Int32Type, Int96, Int96Type};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::path::Path;

    const ID_TS_SCHEMA: &str = r#"{"type":"struct","fields":[{"name":"id","type":"integer","nullable":true,"metadata":{}},{"name":"ts","type":"timestamp","nullable":true,"metadata":{}}]}"#;

    /// Writes `rows` to `file` with `ts` stored as INT96, Spark's default for `timestamp` columns.
    fn write_int96_file(file: &Path, rows: &[(i32, &str)]) -> u64 {
        let schema =
            parse_message_type("message spark_schema { optional int32 id; optional int96 ts; }")
                .expect("schema");
        let out = std::fs::File::create(file).expect("create parquet file");
        let mut writer = SerializedFileWriter::new(
            out,
            Arc::new(schema),
            Arc::new(WriterProperties::builder().build()),
        )
        .expect("parquet writer");
        let ids: Vec<i32> = rows.iter().map(|(id, _)| *id).collect();
        let timestamps: Vec<Int96> = rows
            .iter()
            .map(|(_, ts)| {
                let ts = chrono::NaiveDateTime::parse_from_str(ts, "%Y-%m-%d %H:%M:%S")
                    .expect("timestamp");
                let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch");
                let julian_day = (ts.date() - epoch).num_days() + 2_440_588;
                let nanos_of_day = (ts.time() - chrono::NaiveTime::MIN)
                    .num_nanoseconds()
                    .expect("nanoseconds of the day");
                let mut value = Int96::new();
                value.set_data(
                    u32::try_from(nanos_of_day & 0xFFFF_FFFF).expect("low bits"),
                    u32::try_from(nanos_of_day >> 32).expect("high bits"),
                    u32::try_from(julian_day).expect("julian day"),
                );
                value
            })
            .collect();
        let definition_levels = vec![1; rows.len()];
        let mut row_group = writer.next_row_group().expect("row group");
        let mut column = row_group.next_column().expect("id").expect("id column");
        column
            .typed::<Int32Type>()
            .write_batch(&ids, Some(&definition_levels), None)
            .expect("write id");
        column.close().expect("close id");
        let mut column = row_group.next_column().expect("ts").expect("ts column");
        column
            .typed::<Int96Type>()
            .write_batch(&timestamps, Some(&definition_levels), None)
            .expect("write ts");
        column.close().expect("close ts");
        row_group.close().expect("close row group");
        writer.close().expect("close parquet file");
        std::fs::metadata(file).expect("parquet file").len()
    }

    /// Writes version 0 of a Delta log that adds `files` (`add.path`, size).
    fn write_delta_log(table: &Path, schema: &str, files: &[(String, u64)]) {
        let log = table.join("_delta_log");
        std::fs::create_dir_all(&log).expect("create _delta_log");
        let mut actions = vec![
            serde_json::json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            serde_json::json!({"metaData": {
                "id": "00000000-0000-0000-0000-000000000000",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": schema,
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 0
            }}),
        ];
        for (path, size) in files {
            actions.push(serde_json::json!({"add": {
                "path": path,
                "partitionValues": {},
                "size": size,
                "modificationTime": 0,
                "dataChange": true
            }}));
        }
        let commit = actions
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(log.join("00000000000000000000.json"), commit).expect("write commit");
    }

    /// An object store whose reads run on the runtime that opened the table, the way a
    /// store served from inside the same process does.
    #[derive(Debug)]
    struct CallerRuntimeStore {
        inner: Arc<dyn object_store::ObjectStore>,
        caller: Handle,
    }

    impl std::fmt::Display for CallerRuntimeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CallerRuntimeStore({})", self.inner)
        }
    }

    #[async_trait]
    impl object_store::ObjectStore for CallerRuntimeStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let inner = Arc::clone(&self.inner);
            let location = location.clone();
            self.caller
                .spawn(async move { inner.get_opts(&location, options).await })
                .await
                .map_err(|e| object_store::Error::Generic {
                    store: "CallerRuntimeStore",
                    source: Box::new(e),
                })?
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Opening a table through a pre-built object store must not read the Delta log on the
    /// calling Tokio worker. With a single worker, a worker blocked on the log read leaves the
    /// store's reads, which run on that same runtime, unable to make progress.
    #[test]
    fn open_with_object_store_does_not_block_the_calling_worker() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_delta_log(dir.path(), ID_TS_SCHEMA, &[]);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(CallerRuntimeStore {
            inner: Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir.path())
                    .expect("local store"),
            ),
            caller: runtime.handle().clone(),
        });

        let (sender, receiver) = std::sync::mpsc::channel();
        runtime.spawn(async move {
            let opened =
                DeltaTable::open_with_object_store("s3://bucket/".to_string(), store).await;
            sender
                .send(opened.map(|table| {
                    table
                        .schema()
                        .fields()
                        .iter()
                        .map(|field| field.name().clone())
                        .collect::<Vec<_>>()
                }))
                .expect("the test is waiting for the result");
        });
        let opened = receiver.recv_timeout(std::time::Duration::from_secs(30));
        // A worker blocked on the log read never finishes, so don't wait for it on drop.
        runtime.shutdown_background();

        let columns = opened
            .expect("the table must open without blocking the only Tokio worker")
            .expect("the table opens");
        assert_eq!(columns, vec!["id".to_string(), "ts".to_string()]);
    }

    /// Writes an `INT32` Parquet file whose columns carry the given (physical) names.
    fn write_i32_file(file: &Path, columns: &[(&str, Vec<Option<i32>>)]) -> u64 {
        use datafusion::arrow::array::{ArrayRef, Int32Array};
        use parquet::arrow::ArrowWriter;
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, _)| Field::new(*name, DataType::Int32, true))
                .collect::<Vec<_>>(),
        ));
        let arrays = columns
            .iter()
            .map(|(_, values)| Arc::new(Int32Array::from(values.clone())) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).expect("batch");
        let out = std::fs::File::create(file).expect("create parquet file");
        let mut writer = ArrowWriter::try_new(out, schema, None).expect("parquet writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close parquet file");
        std::fs::metadata(file).expect("parquet file").len()
    }

    /// An `integer` column, with a physical name and id when the table uses column mapping.
    fn int_column(name: &str, mapping: Option<(&str, i64)>, nullable: bool) -> serde_json::Value {
        let metadata = mapping.map_or_else(
            || serde_json::json!({}),
            |(physical, id)| {
                serde_json::json!({
                    "delta.columnMapping.id": id,
                    "delta.columnMapping.physicalName": physical
                })
            },
        );
        serde_json::json!({"name": name, "type": "integer", "nullable": nullable, "metadata": metadata})
    }

    fn table_metadata(columns: &[serde_json::Value], column_mapping: bool) -> serde_json::Value {
        let schema = serde_json::json!({"type": "struct", "fields": columns}).to_string();
        let configuration = if column_mapping {
            serde_json::json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "9"})
        } else {
            serde_json::json!({})
        };
        serde_json::json!({"metaData": {
            "id": "00000000-0000-0000-0000-000000000000",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema,
            "partitionColumns": [],
            "configuration": configuration,
            "createdTime": 0
        }})
    }

    fn protocol(reader: u32, writer: u32) -> serde_json::Value {
        serde_json::json!({"protocol": {"minReaderVersion": reader, "minWriterVersion": writer}})
    }

    fn add_file(path: &str, size: u64) -> serde_json::Value {
        serde_json::json!({"add": {
            "path": path,
            "partitionValues": {},
            "size": size,
            "modificationTime": 0,
            "dataChange": true
        }})
    }

    /// Writes commit `version` of the table's Delta log.
    fn write_commit(table: &Path, version: u64, actions: &[serde_json::Value]) {
        let log = table.join("_delta_log");
        std::fs::create_dir_all(&log).expect("create _delta_log");
        let commit = actions
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(log.join(format!("{version:020}.json")), commit).expect("write commit");
    }

    /// Registers the table once, the way a dataset keeps its provider while the table changes.
    fn registered(table: &Path) -> SessionContext {
        let provider = DeltaTable::from(
            table.to_str().expect("utf-8 path").to_string(),
            HashMap::new(),
            &Handle::current(),
        )
        .expect("open Delta table");
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider))
            .expect("register table");
        ctx
    }

    async fn rows(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
        ctx.sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute")
    }

    async fn refusal(ctx: &SessionContext, sql: &str) -> String {
        ctx.sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect_err("the scan is refused")
            .to_string()
    }

    async fn query(table: &Path, sql: &str) -> Vec<RecordBatch> {
        let provider = DeltaTable::from(
            table.to_str().expect("utf-8 path").to_string(),
            HashMap::new(),
            &Handle::current(),
        )
        .expect("open Delta table");
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider))
            .expect("register table");
        ctx.sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn missing_log_versions_keep_the_table_open_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = dir.path();
        let location = table.to_str().expect("utf-8 path");
        let runtime = Handle::current();
        let open = || DeltaTable::open(location.to_owned(), HashMap::new(), &runtime);
        let prefix = "Failed to connect to the Delta Lake Table. Verify the Delta Lake Table configuration is valid, and try again. Received the following error while connecting: ";
        let error = open().await.expect_err("empty directory");
        assert_eq!(
            error.to_string(),
            format!("{prefix}No table version found.")
        );

        let metadata = table_metadata(&[int_column("OrderId", None, true)], false);
        write_commit(table, 0, &[protocol(1, 2), metadata.clone()]);
        write_commit(table, 2, &[metadata]);
        let error = open().await.expect_err("missing commit 1");
        assert_eq!(
            error.to_string(),
            format!("{prefix}Table version 1 is missing or unavailable for this log operation.")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_checkpoint_without_history_keeps_the_checkpoint_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let log = dir.path().join("_delta_log");
        std::fs::create_dir(&log).expect("log directory");
        std::fs::write(log.join("_last_checkpoint"), r#"{"version":1,"size":1}"#)
            .expect("checkpoint hint");
        let error = DeltaTable::open(
            dir.path().to_str().expect("utf-8 path").to_owned(),
            HashMap::new(),
            &Handle::current(),
        )
        .await
        .expect_err("no checkpoint or commits");
        assert_eq!(
            error.to_string(),
            "Delta Lake Table checkpoint files are missing or incorrect. Recreate the checkpoint for the Delta Lake Table and try again. Invalid Checkpoint: Had a _last_checkpoint hint but didn't find any checkpoints"
        );
    }

    /// A `_last_checkpoint` hint whose checkpoint file is gone does not stop a table from
    /// loading while its log still holds every commit from version 0.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_hinted_checkpoint_is_read_from_a_complete_commit_log() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = dir.path();
        let mut commits = [
            vec![
                protocol(1, 2),
                table_metadata(&[int_column("OrderId", None, true)], false),
            ],
            vec![],
        ];
        for (commit, id) in commits.iter_mut().zip([1, 2]) {
            let name = format!("part-{id}.parquet");
            let size = write_i32_file(&table.join(&name), &[("OrderId", vec![Some(id)])]);
            commit.push(add_file(&name, size));
        }
        write_commit(table, 0, &commits[0]);
        write_commit(table, 1, &commits[1]);
        std::fs::write(
            table.join("_delta_log/_last_checkpoint"),
            r#"{"version":1,"size":1}"#,
        )
        .expect("checkpoint hint");
        assert_batches_eq!(
            ["+---+", "| k |", "+---+", "| 1 |", "| 2 |", "+---+"],
            &query(table, r#"SELECT "OrderId" AS k FROM t ORDER BY k"#).await
        );
    }

    /// When the hinted checkpoint is gone and the log no longer starts at version 0, the
    /// table cannot be read, and the error names the first version that is missing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_hinted_checkpoint_over_a_truncated_log_names_the_missing_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = dir.path();
        for (version, id) in [(1, 2), (2, 3)] {
            let name = format!("part-{id}.parquet");
            let size = write_i32_file(&table.join(&name), &[("OrderId", vec![Some(id)])]);
            write_commit(table, version, &[add_file(&name, size)]);
        }
        std::fs::write(
            table.join("_delta_log/_last_checkpoint"),
            r#"{"version":1,"size":1}"#,
        )
        .expect("checkpoint hint");
        let error = DeltaTable::open(
            table.to_str().expect("utf-8 path").to_owned(),
            HashMap::new(),
            &Handle::current(),
        )
        .await
        .expect_err("no checkpoint and no commit 0");
        assert_eq!(
            error.to_string(),
            "Failed to connect to the Delta Lake Table. Verify the Delta Lake Table configuration is valid, and try again. Received the following error while connecting: Table version 0 is missing or unavailable for this log operation."
        );
    }

    /// A column with collation metadata is refused when the table does not declare the
    /// table feature for it.
    #[tokio::test(flavor = "multi_thread")]
    async fn collation_metadata_without_its_table_feature_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let city = serde_json::json!({
            "name": "City", "type": "string", "nullable": true,
            "metadata": {"__COLLATIONS": {"City": "SPARK.UTF8_LCASE"}}
        });
        write_commit(
            dir.path(),
            0,
            &[protocol(1, 2), table_metadata(&[city], false)],
        );
        let error = DeltaTable::open(
            dir.path().to_str().expect("utf-8 path").to_owned(),
            HashMap::new(),
            &Handle::current(),
        )
        .await
        .expect_err("collation metadata without the table feature");
        assert_eq!(
            error.to_string(),
            "Failed to connect to the Delta Lake Table. Verify the Delta Lake Table configuration is valid, and try again. Received the following error while connecting: Schema error: Table containing collation metadata requires the 'collations' or 'collations-preview' table feature"
        );
    }

    /// Spice compares strings byte by byte whatever collation a column declares, and a
    /// table that declares the collation feature still loads.
    #[tokio::test(flavor = "multi_thread")]
    async fn collated_strings_keep_binary_sql_comparisons() {
        use arrow::array::StringArray;
        use parquet::arrow::ArrowWriter;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("part.parquet");
        let batch = RecordBatch::try_from_iter([(
            "City",
            Arc::new(StringArray::from(vec!["Oslo", "oslo"])) as arrow::array::ArrayRef,
        )])
        .expect("batch");
        let out = std::fs::File::create(&path).expect("create parquet file");
        let mut writer = ArrowWriter::try_new(out, batch.schema(), None).expect("writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close parquet file");
        let mut protocol = protocol(1, 7);
        protocol["protocol"]["writerFeatures"] = serde_json::json!(["collations"]);
        let city = serde_json::json!({
            "name": "City", "type": "string", "nullable": true,
            "metadata": {"__COLLATIONS": {"City": "SPARK.UTF8_LCASE"}}
        });
        let add = add_file(
            "part.parquet",
            std::fs::metadata(path).expect("parquet file").len(),
        );
        write_commit(
            dir.path(),
            0,
            &[protocol, table_metadata(&[city], false), add],
        );
        let sql = r#"SELECT "City" AS city FROM t WHERE "City" = 'Oslo'"#;
        assert_batches_eq!(
            ["+------+", "| city |", "+------+", "| Oslo |", "+------+"],
            &query(dir.path(), sql).await
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn missing_statistics_keep_a_matching_file_during_pruning() {
        let dir = tempfile::tempdir().expect("tempdir");
        let metadata = table_metadata(&[int_column("OrderId", None, true)], false);
        let mut actions = vec![protocol(1, 2), metadata];
        for id in [1, 2] {
            let name = format!("part-{id}.parquet");
            let size = write_i32_file(&dir.path().join(&name), &[("OrderId", vec![Some(id)])]);
            let mut add = add_file(&name, size);
            if id == 1 {
                add["add"]["stats"] = serde_json::json!({
                    "numRecords": 1, "minValues": {"OrderId": 1},
                    "maxValues": {"OrderId": 1}, "nullCount": {"OrderId": 0}
                })
                .to_string()
                .into();
            }
            actions.push(add);
        }
        write_commit(dir.path(), 0, &actions);
        let ctx = registered(dir.path());
        let sql = r#"SELECT "OrderId" AS k FROM t WHERE "OrderId" > 1"#;
        assert_eq!(files_read(&ctx, sql).await, ["part-2.parquet"]);
        assert_batches_eq!(
            ["+---+", "| k |", "+---+", "| 2 |", "+---+"],
            &rows(&ctx, sql).await
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn mapped_partitions_keep_nulls_and_prune_by_logical_name() {
        use arrow::array::Int32Array;
        use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};

        for mode in ["name", "id"] {
            let dir = tempfile::tempdir().expect("tempdir");
            let columns = [
                int_column("OrderId", Some(("col-id", 1)), true),
                int_column("Region", Some(("col-region", 2)), true),
            ];
            let mut metadata = table_metadata(&columns, true);
            metadata["metaData"]["configuration"]["delta.columnMapping.mode"] = mode.into();
            metadata["metaData"]["partitionColumns"] = serde_json::json!(["Region"]);
            let mut actions = vec![protocol(2, 5), metadata];
            for (id, region) in [(1, None), (2, Some("7"))] {
                let name = format!("part-{id}.parquet");
                let path = dir.path().join(&name);
                let field = Field::new("col-id", DataType::Int32, true).with_metadata(
                    HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]),
                );
                let batch = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![field])),
                    vec![Arc::new(Int32Array::from(vec![id]))],
                )
                .expect("batch");
                let out = std::fs::File::create(&path).expect("create parquet file");
                let mut writer = ArrowWriter::try_new(out, batch.schema(), None).expect("writer");
                writer.write(&batch).expect("write batch");
                writer.close().expect("close parquet file");
                let mut add = add_file(&name, std::fs::metadata(path).expect("parquet file").len());
                add["add"]["partitionValues"] = serde_json::json!({"col-region": region});
                actions.push(add);
            }
            write_commit(dir.path(), 0, &actions);
            let ctx = registered(dir.path());
            assert_batches_eq!(
                [
                    "+---+---+",
                    "| k | p |",
                    "+---+---+",
                    "| 1 |   |",
                    "| 2 | 7 |",
                    "+---+---+"
                ],
                &rows(
                    &ctx,
                    r#"SELECT "OrderId" AS k, "Region" AS p FROM t ORDER BY k"#
                )
                .await
            );
            let sql = r#"SELECT "OrderId" AS k FROM t WHERE "Region" = 7"#;
            assert_eq!(files_read(&ctx, sql).await, ["part-2.parquet"], "{mode}");
            assert_batches_eq!(
                ["+---+", "| k |", "+---+", "| 2 |", "+---+"],
                &rows(&ctx, sql).await
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_corrupt_deletion_vector_reports_the_file_and_both_sizes() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_table_with_deletion_vector(dir.path(), &[1]);
        let file = dir.path().join("deletion_vector-0.bin");
        let mut bytes = std::fs::read(&file).expect("deletion vector");
        // Delta stores the first vector's big-endian size just after the version byte.
        let size = u32::from_be_bytes(bytes[1..5].try_into().expect("size prefix"));
        bytes[1..5].fill(0);
        std::fs::write(&file, bytes).expect("overwrite size prefix");
        let url = Url::from_file_path(file).expect("file URL");
        let error = refusal(&registered(dir.path()), "SELECT id FROM t").await;
        assert!(
            error.contains(&format!(
                "Error reading the deletion vector of Delta Lake data file 'part-0.parquet': Deletion Vector error: DV size mismatch for {url}. Log indicates {size}, file says: 0"
            )),
            "{error}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn int96_timestamps_keep_their_value_outside_the_nanosecond_range() {
        let dir = tempfile::tempdir().expect("tempdir");
        let size = write_int96_file(
            &dir.path().join("part-0.parquet"),
            &[
                (1, "9999-12-31 00:00:00"),
                (2, "2024-01-01 12:00:00"),
                (3, "0001-01-01 00:00:00"),
            ],
        );
        write_delta_log(
            dir.path(),
            ID_TS_SCHEMA,
            &[("part-0.parquet".to_string(), size)],
        );

        let rows = query(dir.path(), "SELECT id, ts FROM t ORDER BY id").await;
        assert_batches_eq!(
            [
                "+----+----------------------+",
                "| id | ts                   |",
                "+----+----------------------+",
                "| 1  | 9999-12-31T00:00:00Z |",
                "| 2  | 2024-01-01T12:00:00Z |",
                "| 3  | 0001-01-01T00:00:00Z |",
                "+----+----------------------+",
            ],
            &rows
        );

        let rows = query(
            dir.path(),
            "SELECT id FROM t WHERE ts > TIMESTAMP '2100-01-01T00:00:00Z' ORDER BY id",
        )
        .await;
        assert_batches_eq!(["+----+", "| id |", "+----+", "| 1  |", "+----+"], &rows);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_shallow_clone_reads_files_by_their_absolute_path() {
        let dir = tempfile::tempdir().expect("tempdir");
        let source = dir.path().join("source");
        let clone = dir.path().join("clone");
        std::fs::create_dir_all(&source).expect("source dir");
        std::fs::create_dir_all(&clone).expect("clone dir");
        let file = source.join("part-0.parquet");
        let size = write_int96_file(
            &file,
            &[(1, "2024-01-01 00:00:00"), (2, "2024-01-02 00:00:00")],
        );
        let absolute = Url::from_file_path(&file).expect("file URL").to_string();
        write_delta_log(&clone, ID_TS_SCHEMA, &[(absolute, size)]);

        let rows = query(&clone, "SELECT id FROM t ORDER BY id").await;
        assert_batches_eq!(
            ["+----+", "| id |", "+----+", "| 1  |", "| 2  |", "+----+"],
            &rows
        );
    }

    #[test]
    fn data_file_paths_resolve_against_the_table_root() {
        let root = Url::parse("s3://bucket/tables/t/").expect("root");
        let location = |path: &str| data_file_location(&root, path).map(|p| p.to_string());

        assert_eq!(
            location("part-0.parquet").expect("relative"),
            "tables/t/part-0.parquet"
        );
        assert_eq!(
            location("day=2024-01-01%2012%3A00%3A00/part-0.parquet").expect("encoded"),
            "tables/t/day=2024-01-01 12:00:00/part-0.parquet"
        );
        assert_eq!(
            location("s3://bucket/tables/source/part-0.parquet").expect("absolute"),
            "tables/source/part-0.parquet"
        );
        assert_eq!(
            location("s3a://bucket/tables/source/part-0.parquet").expect("Hadoop scheme name"),
            "tables/source/part-0.parquet"
        );
        location("../source/part-0.parquet").expect_err("relative path above the root");
        location("/tables/source/part-0.parquet").expect_err("path from the bucket root");
        location("s3://other-bucket/tables/source/part-0.parquet").expect_err("other bucket");
        location("gs://bucket/tables/source/part-0.parquet").expect_err("other store");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_after_a_schema_change_refuses_the_changed_columns_and_reads_the_rest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = dir.path();
        let size = write_i32_file(
            &table.join("part-0.parquet"),
            &[
                ("col-id", vec![Some(1), Some(2)]),
                ("col-status", vec![Some(10), Some(20)]),
                ("col-c", vec![Some(5), Some(6)]),
            ],
        );
        let loaded = [
            int_column("id", Some(("col-id", 1)), true),
            int_column("status", Some(("col-status", 2)), true),
            int_column("c", Some(("col-c", 3)), false),
        ];
        write_commit(
            table,
            0,
            &[
                protocol(2, 5),
                table_metadata(&loaded, true),
                add_file("part-0.parquet", size),
            ],
        );
        let ctx = registered(table);
        assert_batches_eq!(
            [
                "+----+--------+---+",
                "| id | status | c |",
                "+----+--------+---+",
                "| 1  | 10     | 5 |",
                "| 2  | 20     | 6 |",
                "+----+--------+---+",
            ],
            &rows(&ctx, "SELECT id, status, c FROM t ORDER BY id").await
        );

        // `status` is dropped and added again, and a row is written under the new schema while the
        // table stays registered.
        let size = write_i32_file(
            &table.join("part-1.parquet"),
            &[
                ("col-id", vec![Some(3)]),
                ("col-c", vec![Some(7)]),
                ("col-status-2", vec![Some(30)]),
            ],
        );
        let latest = [
            int_column("id", Some(("col-id", 1)), true),
            int_column("c", Some(("col-c", 3)), false),
            int_column("status", Some(("col-status-2", 4)), true),
        ];
        write_commit(
            table,
            1,
            &[
                table_metadata(&latest, true),
                add_file("part-1.parquet", size),
            ],
        );

        let error = refusal(&ctx, "SELECT id, status FROM t").await;
        assert!(
            error.contains(
                "changed column 'status' after Spice loaded it: it was dropped and added again"
            ),
            "{error}"
        );
        assert_batches_eq!(
            [
                "+----+", "| id |", "+----+", "| 1  |", "| 2  |", "| 3  |", "+----+"
            ],
            &rows(&ctx, "SELECT id FROM t ORDER BY id").await
        );

        // `c` loses its NOT NULL. The planner reads `c IS NOT NULL` as `true` and leaves `c` out of
        // the scan, so even a query that does not read `c` is refused.
        let size = write_i32_file(
            &table.join("part-2.parquet"),
            &[
                ("col-id", vec![Some(4)]),
                ("col-c", vec![None]),
                ("col-status-2", vec![Some(40)]),
            ],
        );
        let relaxed = [
            int_column("id", Some(("col-id", 1)), true),
            int_column("c", Some(("col-c", 3)), true),
            int_column("status", Some(("col-status-2", 4)), true),
        ];
        write_commit(
            table,
            2,
            &[
                table_metadata(&relaxed, true),
                add_file("part-2.parquet", size),
            ],
        );
        for sql in [
            "SELECT id FROM t",
            "SELECT count(*) FROM t WHERE c IS NOT NULL",
        ] {
            let error = refusal(&ctx, sql).await;
            assert!(
                error
                    .contains("changed column 'c' after Spice loaded it: its NOT NULL was dropped"),
                "{sql}: {error}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_upgraded_to_column_mapping_keeps_reading() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = dir.path();
        let size = write_i32_file(
            &table.join("part-0.parquet"),
            &[("id", vec![Some(1)]), ("v", vec![Some(10)])],
        );
        let plain = [int_column("id", None, true), int_column("v", None, true)];
        write_commit(
            table,
            0,
            &[
                protocol(1, 2),
                table_metadata(&plain, false),
                add_file("part-0.parquet", size),
            ],
        );
        let ctx = registered(table);

        // The upgrade keeps each name as its physical name, so the old files still read.
        let size = write_i32_file(
            &table.join("part-1.parquet"),
            &[("id", vec![Some(2)]), ("v", vec![Some(20)])],
        );
        let upgraded = [
            int_column("id", Some(("id", 1)), true),
            int_column("v", Some(("v", 2)), true),
        ];
        write_commit(
            table,
            1,
            &[
                protocol(2, 5),
                table_metadata(&upgraded, true),
                add_file("part-1.parquet", size),
            ],
        );
        assert_batches_eq!(
            [
                "+----+----+",
                "| id | v  |",
                "+----+----+",
                "| 1  | 10 |",
                "| 2  | 20 |",
                "+----+----+",
            ],
            &rows(&ctx, "SELECT id, v FROM t ORDER BY id").await
        );

        // `v` is then dropped and added again under the new mode, with a new physical name.
        let size = write_i32_file(
            &table.join("part-2.parquet"),
            &[("id", vec![Some(3)]), ("col-v-2", vec![Some(30)])],
        );
        let added_again = [
            int_column("id", Some(("id", 1)), true),
            int_column("v", Some(("col-v-2", 3)), true),
        ];
        write_commit(
            table,
            2,
            &[
                table_metadata(&added_again, true),
                add_file("part-2.parquet", size),
            ],
        );
        let error = refusal(&ctx, "SELECT id, v FROM t").await;
        assert!(
            error.contains(
                "changed column 'v' after Spice loaded it: the table's column mapping changed"
            ),
            "{error}"
        );
    }

    /// Writes a table with one data file holding the `id`s 0 to 9 in two row groups of five rows,
    /// and a deletion vector that deletes `deleted_rows` of that file.
    fn write_table_with_deletion_vector(table: &Path, deleted_rows: &[u64]) {
        write_table_with_deletion_vectors(table, &[Some(deleted_rows)]);
    }

    /// Writes a table with one data file `part-<i>.parquet` per entry of `files`, holding the
    /// `id`s `10 * i` to `10 * i + 9` in two row groups of five rows. A file whose entry is `Some`
    /// has a deletion vector that deletes those rows of the file.
    fn write_table_with_deletion_vectors(table: &Path, files: &[Option<&[u64]>]) {
        use datafusion::arrow::array::Int64Array;
        use delta_kernel::actions::deletion_vector_writer::{
            KernelDeletionVector, StreamingDeletionVectorWriter,
        };
        use parquet::arrow::ArrowWriter;

        let schema = serde_json::json!({"type": "struct", "fields": [
            {"name": "id", "type": "long", "nullable": true, "metadata": {}}
        ]})
        .to_string();
        let mut actions = vec![
            serde_json::json!({"protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["deletionVectors"],
                "writerFeatures": ["deletionVectors"]
            }}),
            serde_json::json!({"metaData": {
                "id": "00000000-0000-0000-0000-000000000000",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": schema,
                "partitionColumns": [],
                "configuration": {"delta.enableDeletionVectors": "true"},
                "createdTime": 0
            }}),
        ];
        for (i, deleted_rows) in (0_i64..).zip(files) {
            let path = format!("part-{i}.parquet");
            let file = table.join(&path);
            let arrow_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
            let batch = RecordBatch::try_new(
                Arc::clone(&arrow_schema),
                vec![Arc::new(Int64Array::from_iter_values(10 * i..10 * i + 10))],
            )
            .expect("batch");
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(5))
                .build();
            let out = std::fs::File::create(&file).expect("create parquet file");
            let mut writer =
                ArrowWriter::try_new(out, arrow_schema, Some(properties)).expect("parquet writer");
            writer.write(&batch).expect("write batch");
            let metadata = writer.close().expect("close parquet file");
            assert_eq!(metadata.num_row_groups(), 2, "the file has two row groups");
            let size = std::fs::metadata(&file).expect("parquet file").len();

            let stats = serde_json::json!({
                "numRecords": 10,
                "minValues": {"id": 10 * i},
                "maxValues": {"id": 10 * i + 9},
                "nullCount": {"id": 0}
            });
            let mut add = serde_json::json!({
                "path": path,
                "partitionValues": {},
                "size": size,
                "modificationTime": 0,
                "dataChange": true,
                "stats": stats.to_string()
            });
            if let Some(deleted_rows) = deleted_rows {
                let dv_file = table.join(format!("deletion_vector-{i}.bin"));
                let mut out = std::fs::File::create(&dv_file).expect("create deletion vector file");
                let mut dv_writer = StreamingDeletionVectorWriter::new(&mut out);
                let mut dv = KernelDeletionVector::new();
                dv.add_deleted_row_indexes(deleted_rows.iter().copied());
                let written = dv_writer
                    .write_deletion_vector(dv)
                    .expect("write deletion vector");
                dv_writer.finalize().expect("finish deletion vector file");
                add["deletionVector"] = serde_json::json!({
                    "storageType": "p",
                    "pathOrInlineDv": Url::from_file_path(&dv_file).expect("file URL").to_string(),
                    "offset": written.offset,
                    "sizeInBytes": written.size_in_bytes,
                    "cardinality": written.cardinality
                });
            }
            actions.push(serde_json::json!({ "add": add }));
        }
        write_commit(table, 0, &actions);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_deletion_vector_across_two_row_groups_returns_the_surviving_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_table_with_deletion_vector(dir.path(), &[1, 3, 7]);
        assert_batches_eq!(
            [
                "+----+", "| id |", "+----+", "| 0  |", "| 2  |", "| 4  |", "| 5  |", "| 6  |",
                "| 8  |", "| 9  |", "+----+",
            ],
            &query(dir.path(), "SELECT id FROM t ORDER BY id").await
        );
        assert_batches_eq!(
            ["+---+", "| n |", "+---+", "| 7 |", "+---+"],
            &query(dir.path(), "SELECT count(*) AS n FROM t").await
        );

        // Every row of the first row group is deleted.
        let dir = tempfile::tempdir().expect("tempdir");
        write_table_with_deletion_vector(dir.path(), &[0, 1, 2, 3, 4, 8]);
        assert_batches_eq!(
            [
                "+----+", "| id |", "+----+", "| 5  |", "| 6  |", "| 7  |", "| 9  |", "+----+",
            ],
            &query(dir.path(), "SELECT id FROM t ORDER BY id").await
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_deletion_vector_deletes_rows_of_its_own_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_table_with_deletion_vectors(dir.path(), &[None, Some(&[1, 3, 7]), None, Some(&[0])]);
        // The ids are 0 to 39 (sum 780), less 11, 13, 17 and 30.
        assert_batches_eq!(
            [
                "+----+-----+",
                "| n  | s   |",
                "+----+-----+",
                "| 36 | 709 |",
                "+----+-----+",
            ],
            &query(dir.path(), "SELECT count(*) AS n, sum(id) AS s FROM t").await
        );
        // The file statistics skip files 0 and 1, so the scan metadata deselects their rows,
        // including the row of the file 1 deletion vector.
        assert_batches_eq!(
            [
                "+----+-----+",
                "| n  | s   |",
                "+----+-----+",
                "| 19 | 560 |",
                "+----+-----+",
            ],
            &query(
                dir.path(),
                "SELECT count(*) AS n, sum(id) AS s FROM t WHERE id >= 20"
            )
            .await
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_deletion_vector_that_deletes_a_row_past_the_end_of_its_file_refuses_the_scan() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_table_with_deletion_vector(dir.path(), &[9]);
        assert_batches_eq!(
            ["+---+", "| n |", "+---+", "| 9 |", "+---+"],
            &query(dir.path(), "SELECT count(*) AS n FROM t").await
        );

        let dir = tempfile::tempdir().expect("tempdir");
        write_table_with_deletion_vector(dir.path(), &[9, 10]);
        let error = refusal(&registered(dir.path()), "SELECT id FROM t").await;
        assert!(
            error.contains("Delta Lake table is corrupt: the deletion vector of data file '")
                && error.contains("/part-0.parquet' deletes row 10, but the file has 10 rows."),
            "{error}"
        );
    }

    /// Rows of a table whose float columns hold `NaN` of both signs, in batches. The float columns
    /// all store these values.
    const BATCHES_WITH_NAN: [[f64; 2]; 3] = [[4.0, 4.5], [f64::NAN, 3.0], [-f64::NAN, 5.0]];

    /// A table with one file for each batch.
    const ONE_BATCH_PER_FILE: [&[usize]; 3] = [&[0], &[1], &[2]];

    fn float_batch(batch: usize) -> RecordBatch {
        use datafusion::arrow::array::{
            ArrayRef, Decimal128Array, Float32Array, Float64Array, Int32Array, StructArray,
        };
        let values = BATCHES_WITH_NAN[batch];
        let first_id = i32::try_from(batch * 2).expect("small id");
        let double = || Arc::new(Float64Array::from(values.to_vec())) as ArrayRef;
        #[expect(clippy::cast_possible_truncation, reason = "f32 holds every value")]
        let float = Float32Array::from(values.map(|value| value as f32).to_vec());
        let field = Arc::new(Field::new("d", DataType::Float64, true));
        let decimals = [first_id, first_id + 1].map(|id| i128::from(id) * 100);
        let decimals = Decimal128Array::from(decimals.to_vec())
            .with_precision_and_scale(10, 2)
            .expect("decimal");
        RecordBatch::try_from_iter_with_nullable([
            (
                "id",
                Arc::new(Int32Array::from(vec![first_id, first_id + 1])) as ArrayRef,
                true,
            ),
            ("price", Arc::new(decimals) as ArrayRef, true),
            ("f", Arc::new(float) as ArrayRef, true),
            ("d", double(), true),
            (
                "s",
                Arc::new(StructArray::from(vec![(field, double())])) as ArrayRef,
                true,
            ),
        ])
        .expect("batch")
    }

    /// Writes the rows of [`BATCHES_WITH_NAN`] as a table. `files` lists the batches of each file,
    /// which become its row groups. With `log_statistics` the log has the bounds that writers take
    /// from the Parquet footer, which leave `NaN` out.
    fn write_table_with_nan(table: &Path, files: &[&[usize]], log_statistics: bool) {
        use parquet::arrow::ArrowWriter;
        let column = |name: &str, data_type: serde_json::Value| serde_json::json!({"name": name, "type": data_type, "nullable": true, "metadata": {}});
        let nested =
            serde_json::json!({"type": "struct", "fields": [column("d", "double".into())]});
        let columns = [
            column("id", "integer".into()),
            column("price", "decimal(10,2)".into()),
            column("f", "float".into()),
            column("d", "double".into()),
            column("s", nested),
        ];
        let mut actions = vec![protocol(1, 2), table_metadata(&columns, false)];
        for (file, batches) in files.iter().enumerate() {
            let name = format!("part-{file}.parquet");
            let out = std::fs::File::create(table.join(&name)).expect("create parquet file");
            let mut writer =
                ArrowWriter::try_new(out, float_batch(0).schema(), None).expect("parquet writer");
            for &batch in *batches {
                writer.write(&float_batch(batch)).expect("write batch");
                writer.flush().expect("end the row group");
            }
            writer.close().expect("close parquet file");
            let size = std::fs::metadata(table.join(&name))
                .expect("parquet file")
                .len();
            let mut add = add_file(&name, size);
            if log_statistics {
                let values = || batches.iter().flat_map(|&batch| BATCHES_WITH_NAN[batch]);
                let numbers = || values().filter(|value| !value.is_nan());
                let (first, last) = (batches[0], batches[batches.len() - 1]);
                let bounds = |id: usize, value: f64| serde_json::json!({"id": id, "price": id, "f": value, "d": value, "s": {"d": value}});
                add["add"]["stats"] = serde_json::json!({
                    "numRecords": values().count(),
                    "minValues": bounds(first * 2, numbers().fold(f64::INFINITY, f64::min)),
                    "maxValues": bounds(last * 2 + 1, numbers().fold(f64::NEG_INFINITY, f64::max)),
                    "nullCount": {"id": 0, "price": 0, "f": 0, "d": 0, "s": {"d": 0}},
                })
                .to_string()
                .into();
            }
            actions.push(add);
        }
        write_commit(table, 0, &actions);
    }

    /// A context that reads its files one after another, so that a `LIMIT` query has rows to
    /// compare the bounds of the later files with.
    fn one_partition(provider: Arc<dyn TableProvider>) -> SessionContext {
        let config = datafusion::prelude::SessionConfig::new().with_target_partitions(1);
        let ctx = SessionContext::new_with_config(config);
        ctx.register_table("t", provider).expect("register table");
        ctx
    }

    fn opened(table: &Path) -> Arc<dyn TableProvider> {
        let path = table.to_str().expect("utf-8 path").to_string();
        Arc::new(
            DeltaTable::from(path, HashMap::new(), &Handle::current()).expect("open Delta table"),
        )
    }

    fn formatted(batches: &[RecordBatch]) -> String {
        arrow::util::pretty::pretty_format_batches(batches)
            .expect("format rows")
            .to_string()
    }

    /// A float column's bounds leave `NaN` out, in the Parquet footer and in the Delta log. No
    /// query may lose a row to them: each returns what it returns over the same rows in memory.
    #[tokio::test(flavor = "multi_thread")]
    async fn rows_with_nan_are_not_lost_to_bounds_that_leave_nan_out() {
        let batches: Vec<_> = (0..BATCHES_WITH_NAN.len()).map(float_batch).collect();
        let memory = datafusion::datasource::MemTable::try_new(batches[0].schema(), vec![batches])
            .expect("memory table");
        let memory = one_partition(Arc::new(memory));
        let mut wrong = vec![];
        let tables: [(&[&[usize]], bool); 3] = [
            (&ONE_BATCH_PER_FILE, false),
            (&ONE_BATCH_PER_FILE, true),
            (&[&[0, 1, 2]], false),
        ];
        for (files, log_statistics) in tables {
            let dir = tempfile::tempdir().expect("tempdir");
            write_table_with_nan(dir.path(), files, log_statistics);
            let delta = one_partition(opened(dir.path()));
            for column in ["f", "d", "s['d']"] {
                let filters = [
                    "> 4.75",
                    ">= 5.5",
                    "< 2.0",
                    "<= 2.5",
                    "= 4.0",
                    "= CAST('NaN' AS DOUBLE)",
                    "<> 3.0",
                    "BETWEEN 4.75 AND CAST('NaN' AS DOUBLE)",
                    "IS NOT NULL",
                ];
                let queries = filters
                    .iter()
                    .flat_map(|filter| {
                        [
                            format!("SELECT id FROM t WHERE {column} {filter} ORDER BY id"),
                            format!("SELECT count(*) FROM t WHERE {column} {filter}"),
                        ]
                    })
                    .chain(["ASC", "DESC"].map(|direction| {
                        format!("SELECT id FROM t ORDER BY {column} {direction} LIMIT 1")
                    }))
                    .chain([format!("SELECT max({column}), min({column}) FROM t")]);
                for sql in queries {
                    let expected = formatted(&rows(&memory, &sql).await);
                    let actual = formatted(&rows(&delta, &sql).await);
                    if actual != expected {
                        wrong.push(format!(
                            "files {files:?}, log statistics {log_statistics}: {sql}\nexpected\n{expected}\ngot\n{actual}"
                        ));
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} wrong:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    /// The data files that the scan of `sql` reads.
    async fn files_read(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let plan = ctx.sql(sql).await.expect("plan");
        let plan = plan.create_physical_plan().await.expect("physical plan");
        let mut files = vec![];
        plan.apply(|node| {
            if let Some(exec) = node.as_ref().downcast_ref::<DataSourceExec>()
                && let Some(scan) =
                    exec.data_source()
                        .downcast_ref::<datafusion::datasource::physical_plan::FileScanConfig>()
            {
                let groups = scan.file_groups.iter().flat_map(FileGroup::iter);
                files.extend(groups.filter_map(|file| {
                    let name = file.object_meta.location.filename();
                    name.map(ToString::to_string)
                }));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walk plan");
        files
    }

    /// Only a comparison with a float data column gives up skipping files by the log.
    #[tokio::test(flavor = "multi_thread")]
    async fn exact_columns_still_skip_files_by_the_log() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_table_with_nan(dir.path(), &ONE_BATCH_PER_FILE, true);
        let delta = one_partition(opened(dir.path()));
        let all = ["part-0.parquet", "part-1.parquet", "part-2.parquet"];
        for (filter, expected) in [
            ("id > 3", &all[2..]),
            ("price < CAST(2 AS DECIMAL(10,2))", &all[..1]),
            ("id > 3 AND d > 4.75", &all[2..]),
            ("d IS NULL", &[]),
            ("d > 4.75", &all),
            ("id > 3 OR d > 4.75", &all),
            (
                "(id < 4 AND d > 4.75) OR id = 0",
                &["part-0.parquet", "part-1.parquet"],
            ),
        ] {
            let mut files = files_read(&delta, &format!("SELECT id FROM t WHERE {filter}")).await;
            files.sort();
            assert_eq!(files, expected, "{filter}");
        }
    }

    /// The values of a partition column are exact, those of a float column too.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_float_partition_column_still_skips_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let double =
            serde_json::json!({"name": "p", "type": "double", "nullable": true, "metadata": {}});
        let mut metadata = table_metadata(&[int_column("id", None, true), double], false);
        metadata["metaData"]["partitionColumns"] = serde_json::json!(["p"]);
        let mut actions = vec![protocol(1, 2), metadata];
        for (id, value) in [(0, "1.5"), (1, "NaN"), (2, "7.0")] {
            let name = format!("part-{id}.parquet");
            let size = write_i32_file(&dir.path().join(&name), &[("id", vec![Some(id)])]);
            let mut add = add_file(&name, size);
            add["add"]["partitionValues"] = serde_json::json!({"p": value});
            actions.push(add);
        }
        write_commit(dir.path(), 0, &actions);
        let delta = one_partition(opened(dir.path()));
        for (filter, expected) in [
            ("p > 5", vec!["part-1.parquet", "part-2.parquet"]),
            ("p < 5", vec!["part-0.parquet"]),
            ("p = 7", vec!["part-2.parquet"]),
            ("p = CAST('NaN' AS DOUBLE)", vec!["part-1.parquet"]),
        ] {
            let mut files = files_read(&delta, &format!("SELECT id FROM t WHERE {filter}")).await;
            files.sort();
            assert_eq!(files, expected, "{filter}");
        }
    }
}
