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

use super::{
    DescribeTableSnafu, Error, FailedToBootstrapTableSnafu, FailedToInitializeCheckpointSnafu,
    FailedToInitializeStreamSnafu, Result, ScanSnafu, TableDoesNotExistSnafu,
    TableStatusIsNotActiveSnafu,
};
use crate::arrow::dynamodb_items_to_arrow;
use crate::dml::delete::DynamoDBDeletionSink;
use crate::dml::insert::DynamoDBInsertSink;
use crate::dml::update::{DynamoDBUpdateExec, UpdateConfig};
use crate::json_nest::project_dynamodb_row;
use crate::request_builder::DynamoDBRequestPlanBuilder;
use crate::request_plan::{DynamoDBRequestPlan, QueryParams, ScanParams};
use crate::schema::infer_arrow_schema_from_rows;
use crate::stream::{
    StreamError, fuse_after_error, process_batch, record_batch_to_change_batch,
    truncate_change_batch,
};
use crate::table_schema::DynamoDBTableSchema;
use crate::unnest::unnest_dynamodb_rows;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use aws_config::SdkConfig;
use aws_sdk_dynamodb::{
    Client as DbClient,
    error::SdkError,
    types::{AttributeValue, KeyType, ScalarAttributeType, TableDescription, TableStatus},
};
use aws_smithy_async::future::pagination_stream::TryFlatMap;
use data_components::cdc::ChangeBatch;
use data_components::delete::DeletionExec;
use data_components::schema_discovery::merge_inferred_and_declared_schemas;
use data_components::schema_projection::SchemaProjection;
use datafusion::common::{Constraint, Constraints, DFSchema};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::DefaultTableSource;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{
    LogicalPlanBuilder, TableProviderFilterPushDown, dml::InsertOp, ident,
};
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::{
    catalog::{Session, TableProvider},
    common::project_schema,
    datasource::TableType,
    error::{DataFusionError, Result as DataFusionResult},
    execution::{SendableRecordBatchStream, TaskContext},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchReceiverStream,
    },
    prelude::Expr,
};
use dynamodb_streams::{Checkpoint, Client as StreamsClient, Metrics, MetricsCollector};
use futures::Stream;
use futures::pin_mut;
use futures::stream::{self, BoxStream, StreamExt};
use snafu::prelude::*;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::{Duration, SystemTime};
use std::{collections::HashMap, fmt, sync::Arc};

#[derive(Debug, Clone)]
pub struct DynamoDBTableProvider {
    db_client: Arc<DbClient>,
    streams_client: Arc<StreamsClient>,
    table_schema: DynamoDBTableSchema,
    constraints: Option<Constraints>,
    request_plan_builder: Arc<DynamoDBRequestPlanBuilder>,
    unnest_depth: Option<usize>,
    config_partitions: Option<usize>,
    table_total_item_count: Option<i64>,
    pub ready_lag: Duration,
    projection: Option<SchemaProjection>,
    write_parallelism: usize,
    streams_enabled: bool,
}

type DynamoDBItemStream =
    dyn Stream<Item = DataFusionResult<HashMap<String, AttributeValue>>> + Send + 'static;

const DEFAULT_PARTITIONS: usize = 8;

struct TableMetadata {
    schema: SchemaRef,
    keys: TableKeys,
    flattened_fields: HashSet<String>,
    item_count: Option<i64>,
    streams_enabled: bool,
}

/// A table's primary key attributes and their types.
struct TableKeys {
    partition_key: String,
    partition_key_type: Option<ScalarAttributeType>,
    sort_key: Option<String>,
    sort_key_type: Option<ScalarAttributeType>,
}

impl TableKeys {
    fn of(table: &TableDescription) -> Result<Self> {
        let mut partition_key = None;
        let mut sort_key = None;
        for key in table.key_schema() {
            match key.key_type() {
                KeyType::Hash => partition_key = Some(key.attribute_name().to_string()),
                KeyType::Range => sort_key = Some(key.attribute_name().to_string()),
                _ => {}
            }
        }
        let Some(partition_key) = partition_key else {
            return Err(Error::MissingPartitionKey);
        };
        let type_of = |name: &str| {
            table
                .attribute_definitions()
                .iter()
                .find(|definition| definition.attribute_name() == name)
                .map(|definition| definition.attribute_type().clone())
        };
        Ok(Self {
            partition_key_type: type_of(&partition_key),
            sort_key_type: sort_key.as_deref().and_then(type_of),
            partition_key,
            sort_key,
        })
    }
}

impl DynamoDBTableProvider {
    /// Creates a new `DynamoDB` table provider.
    ///
    /// # Errors
    ///
    /// Returns an error if the table cannot be accessed or metadata cannot be fetched.
    #[expect(clippy::too_many_arguments)]
    pub async fn try_new(
        sdk_config: SdkConfig,
        table_name: Arc<str>,
        unnest_depth: Option<usize>,
        schema_infer_max_records: i32,
        config_partitions: Option<usize>,
        scan_interval: Duration,
        time_format: String,
        ready_lag: Duration,
        metrics_collector: Arc<MetricsCollector>,
        projection: Option<&SchemaProjection>,
        write_parallelism: usize,
        declared_schema: Option<SchemaRef>,
    ) -> Result<Self, Error> {
        let db_client = Arc::new(DbClient::new(&sdk_config));
        let buffer_size = NonZeroUsize::new(1).unwrap_or_else(|| unreachable!("1 is safe"));
        let streams_client = Arc::new(
            StreamsClient::builder(sdk_config, table_name.to_string())
                .interval(Some(scan_interval))
                .buffer(buffer_size)
                .metrics_collector(metrics_collector)
                .build(),
        );

        let TableMetadata {
            schema: table_schema,
            keys,
            flattened_fields,
            item_count: table_total_item_count,
            streams_enabled,
        } = Self::fetch_table_metadata(
            Arc::clone(&db_client),
            &table_name,
            unnest_depth,
            schema_infer_max_records,
            &time_format,
            projection,
            declared_schema,
        )
        .await?;

        // When JSON nesting is configured, every declared (static) column must
        // be present in the table schema. (Pure type-pinning projections, with
        // no catch-all, may legitimately declare columns absent from the source.)
        if let Some(projection) = projection.filter(|p| p.has_catch_all()) {
            let missing_fields: Vec<String> = projection
                .static_fields()
                .iter()
                .filter(|field_name| table_schema.index_of(field_name).is_err())
                .cloned()
                .collect();

            if !missing_fields.is_empty() {
                return Err(Error::ColumnsNotFound {
                    field_names: missing_fields.join(", "),
                });
            }
        }

        let table_schema = DynamoDBTableSchema::new(
            table_name,
            table_schema,
            keys.partition_key,
            keys.sort_key,
            flattened_fields,
            &time_format,
        )
        .with_key_types(keys.partition_key_type, keys.sort_key_type)
        .with_catch_all(
            projection
                .and_then(SchemaProjection::catch_all_name)
                .map(str::to_string),
        )
        .with_unnest_depth(unnest_depth);

        // Create constraints with the primary key indices
        let Ok(df_schema) = DFSchema::try_from(Arc::clone(table_schema.schema())) else {
            unreachable!("DFSchema::try_from is infallible as of DataFusion 38")
        };

        let pk_indices: Vec<usize> = table_schema
            .primary_keys()
            .iter()
            .filter_map(|pk| df_schema.index_of_column_by_name(None, pk))
            .collect();

        let constraints = if pk_indices.is_empty() {
            None
        } else {
            Some(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                pk_indices,
            )]))
        };

        Ok(Self {
            db_client,
            streams_client,
            table_schema: table_schema.clone(),
            constraints,
            request_plan_builder: Arc::new(DynamoDBRequestPlanBuilder::new(table_schema)),
            unnest_depth,
            config_partitions,
            table_total_item_count,
            ready_lag,
            projection: projection.cloned(),
            write_parallelism,
            streams_enabled,
        })
    }

    /// Creates a new `DynamoDB` table provider with an explicit schema.
    ///
    /// Use this when the table schema is known upfront (e.g., from DDL) and
    /// scan-based inference is not needed or possible (empty table).
    /// Partition and sort keys are fetched from the `DynamoDB` table metadata.
    ///
    /// # Errors
    ///
    /// Returns an error if the `DynamoDB` table metadata can't be fetched or the
    /// declared schema is incompatible with the table's key definitions.
    #[expect(clippy::too_many_arguments)]
    pub async fn try_new_with_schema(
        sdk_config: SdkConfig,
        table_name: Arc<str>,
        schema: SchemaRef,
        config_partitions: Option<usize>,
        scan_interval: Duration,
        time_format: String,
        ready_lag: Duration,
        metrics_collector: Arc<MetricsCollector>,
        write_parallelism: usize,
    ) -> Result<Self, Error> {
        let db_client = Arc::new(DbClient::new(&sdk_config));

        let keys = Self::fetch_table_keys(Arc::clone(&db_client), &table_name).await?;

        let buffer_size = NonZeroUsize::new(1).unwrap_or_else(|| unreachable!("1 is safe"));
        let streams_client = Arc::new(
            StreamsClient::builder(sdk_config, table_name.to_string())
                .interval(Some(scan_interval))
                .buffer(buffer_size)
                .metrics_collector(metrics_collector)
                .build(),
        );

        let table_schema = DynamoDBTableSchema::new(
            table_name,
            schema,
            keys.partition_key,
            keys.sort_key,
            HashSet::new(),
            &time_format,
        )
        .with_key_types(keys.partition_key_type, keys.sort_key_type);

        let Ok(df_schema) = DFSchema::try_from(Arc::clone(table_schema.schema())) else {
            unreachable!("DFSchema::try_from is infallible as of DataFusion 38")
        };

        let pk_indices: Vec<usize> = table_schema
            .primary_keys()
            .iter()
            .filter_map(|pk| df_schema.index_of_column_by_name(None, pk))
            .collect();

        let constraints = if pk_indices.is_empty() {
            None
        } else {
            Some(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                pk_indices,
            )]))
        };

        Ok(Self {
            db_client,
            streams_client,
            table_schema: table_schema.clone(),
            constraints,
            request_plan_builder: Arc::new(DynamoDBRequestPlanBuilder::new(table_schema)),
            unnest_depth: None,
            config_partitions,
            table_total_item_count: None,
            ready_lag,
            projection: None,
            write_parallelism,
            streams_enabled: false,
        })
    }

    /// Returns `true` if `DynamoDB` Streams is enabled on the underlying table.
    #[must_use]
    pub fn streams_enabled(&self) -> bool {
        self.streams_enabled
    }

    /// Fetch the partition and sort key, and their types, from the table description.
    async fn fetch_table_keys(db_client: Arc<DbClient>, table_name: &str) -> Result<TableKeys> {
        let response = db_client
            .describe_table()
            .table_name(table_name)
            .send()
            .await
            .map_err(map_sdk_error)
            .context(DescribeTableSnafu)?;

        let Some(table) = response.table() else {
            return TableDoesNotExistSnafu { table_name }.fail();
        };

        TableKeys::of(table)
    }

    async fn fetch_table_metadata(
        db_client: Arc<DbClient>,
        table_name: &str,
        unnest_depth: Option<usize>,
        schema_infer_max_records: i32,
        time_format: &str,
        projection: Option<&SchemaProjection>,
        declared_schema: Option<SchemaRef>,
    ) -> Result<TableMetadata> {
        let response = db_client
            .describe_table()
            .table_name(table_name)
            .send()
            .await
            .map_err(map_sdk_error)
            .context(DescribeTableSnafu)?;

        let Some(table) = response.table() else {
            return TableDoesNotExistSnafu { table_name }.fail();
        };

        let Some(table_status) = table.table_status() else {
            return TableDoesNotExistSnafu { table_name }.fail();
        };
        if *table_status != TableStatus::Active {
            return TableStatusIsNotActiveSnafu.fail();
        }

        let streams_enabled = table.latest_stream_arn.is_some();

        let keys = TableKeys::of(table)?;

        let mut request = db_client.scan().table_name(table_name);

        request = request.limit(schema_infer_max_records);

        let rows: Vec<_> = request
            .send()
            .await
            .map_err(map_sdk_error)
            .context(ScanSnafu)?
            .items()
            .to_vec();

        if rows.is_empty() {
            return match declared_schema {
                Some(schema) => {
                    tracing::debug!(
                        "DynamoDB table {table_name:?} is empty; using declared schema. \
                         Only columns declared in `columns:` will be tracked until the \
                         table contains data that can be used for schema inference."
                    );
                    Ok(TableMetadata {
                        schema,
                        keys,
                        flattened_fields: HashSet::new(),
                        item_count: table.item_count,
                        streams_enabled,
                    })
                }
                None => Err(Error::EmptyTable {
                    table_name: table_name.to_string(),
                }),
            };
        }

        let (unnested_rows, flattened_fields) = match unnest_depth {
            None => (rows, HashSet::new()),
            Some(depth) => unnest_dynamodb_rows(rows, depth)?,
        };

        // Apply JSON nesting (only when a catch-all is configured); type-only
        // projections leave rows untouched.
        let final_rows = match projection.filter(|p| p.has_catch_all()) {
            None => unnested_rows,
            Some(projection) => unnested_rows
                .into_iter()
                .map(|row| project_dynamodb_row(row, projection))
                .collect(),
        };

        tracing::debug!(
            "DynamoDB items for schema inference: table_name={:?}, items={:?}",
            table_name,
            &final_rows[..final_rows.len().min(2)]
        );

        let inferred_schema = infer_arrow_schema_from_rows(&final_rows, time_format)?;
        let schema = merge_inferred_and_declared_schemas(inferred_schema, declared_schema.as_ref());

        tracing::debug!(
            "DynamoDB inferred schema: table_name={:?}, schema={:?}",
            table_name,
            schema
        );

        Ok(TableMetadata {
            schema,
            keys,
            flattened_fields,
            item_count: table.item_count,
            streams_enabled,
        })
    }

    fn get_partitions_from_table_size(&self) -> usize {
        match self.table_total_item_count {
            None => DEFAULT_PARTITIONS,
            Some(row_count) => match row_count {
                0..1_000 => 1,
                1_000..10_000 => 2,
                10_000..100_000 => 4,
                100_000..1_000_000 => 8,
                1_000_000..10_000_000 => 16,
                _ => 32,
            },
        }
    }

    /// The `DynamoDB` table this provider reads.
    pub(crate) fn table_name(&self) -> &str {
        self.table_schema.table_name()
    }

    /// Fetches the latest global checkpoint (current shard positions) for the stream.
    ///
    /// # Errors
    ///
    /// Returns an error if the `DynamoDB` stream can't be initialized.
    pub async fn latest_global_checkpoint(&self) -> Result<Checkpoint> {
        self.streams_client
            .latest_global_checkpoint()
            .await
            .context(FailedToInitializeStreamSnafu)
    }

    /// Opens a change stream from `checkpoint`, mapping records to CDC change batches.
    ///
    /// # Errors
    ///
    /// Returns an error if the stream can't be initialized from the checkpoint.
    pub async fn stream_from_checkpoint(
        &self,
        checkpoint: Checkpoint,
    ) -> Result<
        BoxStream<
            'static,
            Result<
                (ChangeBatch, Checkpoint, Option<SystemTime>),
                data_components::cdc::StreamError,
            >,
        >,
    > {
        let table_schema = Arc::clone(self.table_schema.schema());
        let primary_keys = self.table_schema.primary_keys().clone();
        let unnest_depth = self.unnest_depth;
        let time_format = Arc::clone(&self.table_schema.time_format());
        let projection = self.projection.clone();

        let stream = fuse_after_error(
            self.streams_client
                .stream_from_checkpoint(checkpoint)
                .await
                .context(FailedToInitializeCheckpointSnafu)?
                .map(move |batch| {
                    process_batch(
                        batch,
                        &table_schema,
                        &primary_keys,
                        unnest_depth,
                        &time_format,
                        projection.as_ref(),
                    )
                    .map_err(data_components::cdc::StreamError::from)
                }),
        );

        Ok(Box::pin(stream))
    }

    /// Creates a bootstrap stream for the `DynamoDB` table.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Logical plan construction fails
    /// - Stream execution fails
    pub async fn bootstrap_stream(
        self: Arc<Self>,
    ) -> Result<BoxStream<'static, Result<ChangeBatch, data_components::cdc::StreamError>>> {
        let schema = Arc::clone(self.table_schema.schema());
        let table_name = self.table_schema.table_name();
        let primary_keys = self.table_schema.primary_keys();

        let table_source = Arc::new(DefaultTableSource::new(
            Arc::clone(&self) as Arc<dyn TableProvider>
        ));

        let columns: Vec<Expr> = schema.fields().iter().map(|f| ident(f.name())).collect();

        let logical_plan = LogicalPlanBuilder::scan(table_name, table_source, None)
            .and_then(|b| b.project(columns))
            .and_then(datafusion::logical_expr::LogicalPlanBuilder::build)
            .context(FailedToBootstrapTableSnafu)?;

        let ctx = util::session_state::session_context();
        let df = DataFrame::new(ctx.state(), logical_plan);

        let record_batch_stream = df
            .execute_stream()
            .await
            .context(FailedToBootstrapTableSnafu)?;

        let stream =
            record_batch_stream.map(move |record_batch_result| match record_batch_result {
                Ok(record_batch) => {
                    tracing::debug!(
                        "DynamoDB bootstrapping records: table_name={}, records={}",
                        self.table_schema.table_name(),
                        record_batch.num_rows()
                    );
                    record_batch_to_change_batch(record_batch, &schema, &primary_keys)
                        .map_err(data_components::cdc::StreamError::from)
                }
                Err(e) => Err(StreamError::FailedToReadRecordBatch { source: e }.into()),
            });

        Ok(stream.boxed())
    }

    /// Full-overwrite bootstrap as a CDC change stream: a leading `op="t"`
    /// truncate barrier followed by the table scan as `op="c"` inserts.
    ///
    /// Chained ahead of the live changes stream, this replaces the accelerator's
    /// contents — dropping rows deleted at the source since the last checkpoint —
    /// using only the CDC change contract, so the connector needs no direct
    /// accelerator write path (`TableSink`/`InsertOp::Overwrite`). The truncate is
    /// a no-op on an empty accelerator.
    ///
    /// # Errors
    ///
    /// Returns an error only if the underlying [`Self::bootstrap_stream`] scan
    /// fails to start. A truncate-batch build failure is *not* returned here — it
    /// is surfaced as the stream's first element (like the per-batch scan errors),
    /// so the accelerator fails the changes stream visibly rather than skipping the
    /// truncate.
    pub async fn overwrite_bootstrap_stream(
        self: Arc<Self>,
    ) -> Result<BoxStream<'static, Result<ChangeBatch, data_components::cdc::StreamError>>> {
        // A truncate-build failure flows as the stream's first element (like the
        // per-batch scan errors below), not as a setup error — the accelerator
        // then surfaces it on the changes stream rather than silently skipping.
        let truncate = truncate_change_batch(
            self.table_schema.schema(),
            &self.table_schema.primary_keys(),
        )
        .map_err(data_components::cdc::StreamError::from);

        let snapshot = Arc::clone(&self).bootstrap_stream().await?;

        Ok(stream::once(async move { truncate })
            .chain(snapshot)
            .boxed())
    }

    #[must_use]
    pub fn stream_metrics(&self) -> Metrics {
        self.streams_client.metrics()
    }

    #[must_use]
    pub fn time_format(&self) -> Arc<String> {
        self.table_schema.time_format()
    }
}

#[async_trait]
impl TableProvider for DynamoDBTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.table_schema.schema())
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.constraints.as_ref()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let mut projected_schema = project_schema(self.table_schema.schema(), projection)?;

        tracing::debug!(
            "Table {:?}, projection: {:?}, filters: {:?}, limit: {:?}",
            self.table_schema.table_name(),
            projection,
            filters,
            limit
        );

        // If no columns are specified, use partition_key - otherwise DynamoDB returns an error
        if projected_schema.fields.is_empty() {
            let idx = self
                .table_schema
                .schema()
                .index_of(self.table_schema.partition_key())?;
            projected_schema = SchemaRef::from(self.table_schema.schema().project(&[idx])?);
        }

        // Pushing a projection expression down to DynamoDB is incompatible with
        // JSON nesting: the catch-all needs every non-declared attribute, so we
        // must fetch the whole item. Signal "nesting on" with the static set
        // (its presence, not contents, gates pushdown in build_request_plan).
        let json_nesting_static_fields = self
            .projection
            .as_ref()
            .filter(|p| p.has_catch_all())
            .map(|p| p.static_fields().clone());

        // What does not fit in one request is checked against the rows read,
        // which then have to carry every column those filters reference and
        // cannot stop at the limit.
        let (remote, local) = self.request_plan_builder.split_within_limits(
            filters,
            &projected_schema,
            json_nesting_static_fields.as_ref(),
        )?;
        let scan_schema = if local.is_empty() {
            Arc::clone(&projected_schema)
        } else {
            Arc::clone(self.table_schema.schema())
        };
        let scan_limit = limit.filter(|_| local.is_empty());
        let request_plan = self.request_plan_builder.build_request_plan(
            &remote,
            &scan_schema,
            scan_limit,
            json_nesting_static_fields.as_ref(),
        )?;

        tracing::debug!(
            "Table {:?}, request_plan: {:?}",
            self.table_schema.table_name(),
            request_plan
        );

        let total_partitions = match &request_plan {
            // One partition per partition-key value queried.
            DynamoDBRequestPlan::Query(queries) => queries.len().max(1),
            DynamoDBRequestPlan::Scan(_) => {
                self.config_partitions
                    // If `config_partitions` is empty (i.e. it was set to 'auto' in the config), use table size as a heuristic.
                    .unwrap_or_else(|| self.get_partitions_from_table_size())
            }
            DynamoDBRequestPlan::Empty => 1,
        };

        tracing::debug!(
            "Table {:?}, total_partitions: {:?}",
            self.table_schema.table_name(),
            total_partitions
        );

        // A sort-key order the Query can read in: a string key orders by its
        // bytes, which is how Arrow orders the `Utf8` column, and is never NULL.
        let orderable_sort_key = self
            .table_schema
            .sort_key()
            .filter(|_| {
                matches!(
                    self.table_schema.sort_key_type(),
                    Some(aws_sdk_dynamodb::types::ScalarAttributeType::S)
                )
            })
            .filter(|sk| {
                self.table_schema
                    .schema()
                    .field_with_name(sk)
                    .is_ok_and(|f| f.data_type() == &arrow::datatypes::DataType::Utf8)
            })
            .map(ToString::to_string);

        let exec: Arc<dyn ExecutionPlan> = Arc::new(
            DynamoDBTableProviderExec::new(
                Arc::clone(&self.db_client),
                request_plan,
                self.unnest_depth,
                Arc::clone(&scan_schema),
                total_partitions,
                self.table_schema.time_format(),
                self.projection.clone(),
            )
            .with_limit(scan_limit)
            .with_orderable_sort_key(orderable_sort_key),
        );
        let Some(predicate) = conjunction(local) else {
            return Ok(exec);
        };
        let df_schema = DFSchema::try_from(scan_schema.as_ref().clone())?;
        let predicate = state.create_physical_expr(predicate, &df_schema)?;
        // The limit is left to the plan above: a fetch on the filter would
        // apply to each partition of the scan, not to the rows in all.
        let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, exec)?);
        let columns = projected_schema
            .fields()
            .iter()
            .map(|field| {
                let index = scan_schema.index_of(field.name())?;
                Ok(ProjectionExpr {
                    expr: Arc::new(PhysicalColumn::new(field.name(), index)),
                    alias: field.name().clone(),
                })
            })
            .collect::<DataFusionResult<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(columns, filtered)?))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        let result = Ok(self.table_schema.supports_filters_pushdown(filters));

        tracing::debug!(
            "DynamoDBTableProvider supports_filters_pushdown: table={}, filters={:?}, result={:?}",
            self.table_schema.table_name(),
            filters,
            result
        );

        result
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        _overwrite: InsertOp,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let sink = Arc::new(DynamoDBInsertSink {
            db_client: Arc::clone(&self.db_client),
            table_name: self.table_schema.table_name().to_string(),
            schema: Arc::clone(self.table_schema.schema()),
            time_format: self.table_schema.time_format(),
            parallelism: self.write_parallelism,
        });
        Ok(Arc::new(DataSinkExec::new(input, sink, None)))
    }

    async fn delete_from(
        &self,
        _state: &dyn Session,
        filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(DeletionExec::new(Arc::new(
            DynamoDBDeletionSink {
                db_client: Arc::clone(&self.db_client),
                table_name: self.table_schema.table_name().to_string(),
                partition_key: self.table_schema.partition_key().to_string(),
                sort_key: self.table_schema.sort_key().map(ToString::to_string),
                time_format: self.table_schema.time_format(),
                filters,
                parallelism: self.write_parallelism,
            },
        ))))
    }

    async fn update(
        &self,
        _state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(DynamoDBUpdateExec::new(
            Arc::clone(&self.db_client),
            self.table_schema.table_name().to_string(),
            UpdateConfig {
                partition_key: self.table_schema.partition_key().to_string(),
                sort_key: self.table_schema.sort_key().map(ToString::to_string),
                time_format: self.table_schema.time_format(),
                assignments,
                filters,
                parallelism: self.write_parallelism,
            },
        )))
    }
}

#[derive(Clone)]
pub struct DynamoDBTableProviderExec {
    client: Arc<DbClient>,
    request_plan: DynamoDBRequestPlan,
    projected_schema: SchemaRef,
    unnest_depth: Option<usize>,
    time_format: Arc<String>,
    properties: Arc<PlanProperties>,
    projection: Option<SchemaProjection>,
    /// The most rows to read, per partition.
    fetch: Option<usize>,
    /// The sort key, when a Query can be read in its order.
    orderable_sort_key: Option<String>,
}

impl DynamoDBTableProviderExec {
    #[must_use]
    pub fn new(
        client: Arc<DbClient>,
        request_plan: DynamoDBRequestPlan,
        unnest_depth: Option<usize>,
        projected_schema: SchemaRef,
        partitions: usize,
        time_format: Arc<String>,
        projection: Option<SchemaProjection>,
    ) -> Self {
        Self {
            client,
            request_plan,
            projected_schema: Arc::clone(&projected_schema),
            unnest_depth,
            time_format,
            projection,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            fetch: None,
            orderable_sort_key: None,
        }
    }

    /// Stops reading once `limit` rows are read, and asks `DynamoDB` for no
    /// more than that per request where no filter expression thins them.
    #[must_use]
    fn with_limit(mut self, limit: Option<usize>) -> Self {
        self.fetch = limit;
        let page = limit.and_then(|l| i32::try_from(l).ok());
        match &mut self.request_plan {
            DynamoDBRequestPlan::Query(queries) => {
                // A filter expression or a residual thins what `Limit` counts.
                for query in queries
                    .iter_mut()
                    .filter(|q| q.filter_expression.is_none() && q.residual.is_empty())
                {
                    query.limit = page;
                }
            }
            DynamoDBRequestPlan::Scan(scan) if scan.filter_expression.is_none() => {
                scan.limit = page;
            }
            DynamoDBRequestPlan::Scan(_) | DynamoDBRequestPlan::Empty => {}
        }
        self
    }

    #[must_use]
    fn with_orderable_sort_key(mut self, sort_key: Option<String>) -> Self {
        self.orderable_sort_key = sort_key;
        self
    }
}

impl std::fmt::Debug for DynamoDBTableProviderExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("DynamoDBTableProviderExec")
            .field("request_plan", &self.request_plan)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for DynamoDBTableProviderExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("DynamoDBTableProviderExec")
            .field("request_plan", &self.request_plan)
            .finish_non_exhaustive()
    }
}

impl ExecutionPlan for DynamoDBTableProviderExec {
    fn name(&self) -> &'static str {
        "DynamoDBTableProviderExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn fetch(&self) -> Option<usize> {
        // `fetch` limits each partition. Reported for several, it would read as
        // a limit on their total, and the limit above them would be dropped.
        self.fetch
            .filter(|_| self.properties.partitioning.partition_count() == 1)
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        // The limit applies to the rows across partitions, and each partition
        // stops at it on its own, so this holds only with one partition.
        if self.properties.partitioning.partition_count() != 1 {
            return None;
        }
        Some(Arc::new(self.clone().with_limit(limit)))
    }

    /// A Query of one partition reads in sort-key order, ascending or, with
    /// `ScanIndexForward` false, descending. A string sort key orders by its
    /// bytes, as Arrow orders a `Utf8` column, and is never NULL, so the order
    /// is exact.
    fn try_pushdown_sort(
        &self,
        order: &[datafusion::physical_expr::PhysicalSortExpr],
    ) -> DataFusionResult<
        datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult<Arc<dyn ExecutionPlan>>,
    > {
        use datafusion::physical_expr::expressions::Column as PhysicalColumn;
        use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;

        let (Some(sort_key), DynamoDBRequestPlan::Query(queries)) =
            (&self.orderable_sort_key, &self.request_plan)
        else {
            return Ok(SortOrderPushdownResult::Unsupported);
        };
        let ([query], [sort]) = (queries.as_slice(), order) else {
            return Ok(SortOrderPushdownResult::Unsupported);
        };
        let on_sort_key = sort
            .expr
            .downcast_ref::<PhysicalColumn>()
            .is_some_and(|column| column.name() == sort_key);
        if !on_sort_key {
            return Ok(SortOrderPushdownResult::Unsupported);
        }

        let mut exec = self.clone();
        let mut query = query.clone();
        query.scan_index_forward = Some(!sort.options.descending);
        exec.request_plan = DynamoDBRequestPlan::Query(vec![query]);
        let eq_properties = EquivalenceProperties::new_with_orderings(
            Arc::clone(&self.projected_schema),
            vec![order.to_vec()],
        );
        exec.properties =
            Arc::new(PlanProperties::clone(&self.properties).with_eq_properties(eq_properties));
        Ok(SortOrderPushdownResult::Exact {
            inner: Arc::new(exec),
        })
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&self.projected_schema), 2);
        let tx = builder.tx();

        let schema = Arc::clone(&self.projected_schema);
        let client = Arc::clone(&self.client);
        let unnest_depth = self.unnest_depth;
        let time_format = Arc::clone(&self.time_format);
        let projection = self.projection.clone();
        let fetch = self.fetch;

        let total_partitions = match self.properties.partitioning {
            Partitioning::RoundRobinBatch(_)
            | Partitioning::Hash(_, _)
            | Partitioning::Range(_) => 1,
            Partitioning::UnknownPartitioning(partitions) => partitions,
        };

        let segment: i32 = i32::try_from(partition).map_err(|_| {
            DataFusionError::Execution(format!(
                "Partition number too large for DynamoDB segment: {partition}"
            ))
        })?;

        let total_segments: i32 = i32::try_from(total_partitions).map_err(|_| {
            DataFusionError::Execution(format!(
                "Total partitions number too large for DynamoDB total_segments: {total_partitions}"
            ))
        })?;

        let request = match &self.request_plan {
            DynamoDBRequestPlan::Query(queries) => match queries.get(partition) {
                Some(query) => Request::Query(query.clone()),
                None => Request::Nothing,
            },
            DynamoDBRequestPlan::Scan(scan) => Request::Scan(scan.clone()),
            DynamoDBRequestPlan::Empty => Request::Nothing,
        };

        builder.spawn(async move {
            const CHUNK_SIZE: usize = 4_000;

            let item_stream = build_stream_from_plan(&client, request, segment, total_segments);
            // Stop reading at the limit; batch no more than it, so its rows are
            // not held back waiting for a full chunk the limit never reaches.
            let item_stream = item_stream.take(fetch.unwrap_or(usize::MAX));
            let chunk_size = fetch.map_or(CHUNK_SIZE, |fetch| fetch.clamp(1, CHUNK_SIZE));
            let chunked_stream = item_stream.chunks(chunk_size);
            pin_mut!(chunked_stream);

            while let Some(chunk) = chunked_stream.next().await {
                let rows: Result<Vec<_>, _> = chunk.into_iter().collect();
                let rows = rows?;

                let (unnested_rows, _) = match unnest_depth {
                    None => (rows, HashSet::new()),
                    Some(depth) => unnest_dynamodb_rows(rows, depth).map_err(to_execution_error)?,
                };

                let final_rows = match projection.as_ref().filter(|p| p.has_catch_all()) {
                    None => unnested_rows,
                    Some(projection) => unnested_rows
                        .into_iter()
                        .map(|row| project_dynamodb_row(row, projection))
                        .collect(),
                };

                let batch = dynamodb_items_to_arrow(&final_rows, Arc::clone(&schema), &time_format)
                    .map_err(to_execution_error)?;

                tx.send(Ok(batch)).await.map_err(to_execution_error)?;
            }

            Ok(())
        });

        Ok(builder.build())
    }
}

/// The request one partition of a scan issues.
enum Request {
    Query(QueryParams),
    Scan(ScanParams),
    Nothing,
}

#[deny(unused_variables)]
fn build_stream_from_plan(
    client: &Arc<DbClient>,
    request: Request,
    segment: i32,
    total_segments: i32,
) -> Pin<Box<DynamoDBItemStream>> {
    match request {
        Request::Nothing => Box::pin(stream::empty()),
        Request::Query(QueryParams {
            table_name,
            key_condition_expression,
            filter_expression,
            expression_attribute_values,
            expression_attribute_names,
            projection_expression,
            limit,
            scan_index_forward,
            residual,
            sort_key,
        }) => {
            let request = client
                .query()
                .table_name(table_name)
                .set_key_condition_expression(key_condition_expression)
                .set_filter_expression(filter_expression)
                .set_expression_attribute_values(expression_attribute_values)
                .set_expression_attribute_names(expression_attribute_names)
                .set_projection_expression(projection_expression)
                .set_limit(limit)
                .set_scan_index_forward(scan_index_forward);

            let pagination_stream = TryFlatMap::new(request.into_paginator().send())
                .flat_map(|output| output.items().to_vec());

            let stream = stream::unfold(pagination_stream, |mut s| async move {
                s.next().await.map(|item| {
                    let result = item.map_err(|e| to_execution_error(map_sdk_error(e)));
                    (result, s)
                })
            });

            // The sort-key predicates the key condition could not state.
            let stream = stream.filter(move |item| {
                let keep = match item {
                    Ok(item) if !residual.is_empty() => sort_key
                        .as_ref()
                        .and_then(|sk| item.get(sk))
                        .is_some_and(|v| {
                            residual
                                .iter()
                                .all(|p| crate::filter::satisfies(v, p) == Some(true))
                        }),
                    _ => true,
                };
                futures::future::ready(keep)
            });

            Box::pin(stream)
        }
        Request::Scan(ScanParams {
            table_name,
            filter_expression,
            expression_attribute_values,
            expression_attribute_names,
            projection_expression,
            limit,
        }) => {
            let mut request = client
                .scan()
                .table_name(table_name)
                .set_filter_expression(filter_expression)
                .set_expression_attribute_values(expression_attribute_values)
                .set_expression_attribute_names(expression_attribute_names)
                .set_projection_expression(projection_expression)
                .set_limit(limit);

            if total_segments > 1 {
                request = request.segment(segment).total_segments(total_segments);
            }

            let pagination_stream = TryFlatMap::new(request.into_paginator().send())
                .flat_map(|output| output.items().to_vec());

            let stream = stream::unfold(pagination_stream, |mut s| async move {
                s.next().await.map(|item| {
                    let result = item.map_err(|e| to_execution_error(map_sdk_error(e)));
                    (result, s)
                })
            });

            Box::pin(stream)
        }
    }
}

pub fn to_execution_error(
    e: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> DataFusionError {
    DataFusionError::Execution(format!("{}", e.into()))
}

fn map_sdk_error<E>(err: SdkError<E>) -> Box<dyn std::error::Error + Send + Sync>
where
    E: std::error::Error + Send + Sync + 'static,
{
    let source = match err.into_source() {
        Ok(source) => source,
        Err(err) => {
            // If there is no error source, then original instance of SdkError is returned
            return err.into();
        }
    };

    if let Some(err) = source.downcast_ref::<aws_sdk_dynamodb::operation::scan::ScanError>() {
        // Error metadata message (if present) contains a specific error message
        if let Some(err_msg) = err.meta().message() {
            return err_msg.into();
        }
    }

    if let Some(err) = source.downcast_ref::<aws_sdk_dynamodb::operation::query::QueryError>() {
        // Error metadata message (if present) contains a specific error message
        if let Some(err_msg) = err.meta().message() {
            return err_msg.into();
        }
    }

    if let Some(err) =
        source.downcast_ref::<aws_sdk_dynamodb::operation::describe_table::DescribeTableError>()
    {
        // Error metadata message (if present) contains a specific error message
        if let Some(err_msg) = err.meta().message() {
            return err_msg.into();
        }
    }

    // If a connection error occurs, provide detailed information available via Debug format.
    // This happens when the request failed during dispatch. An HTTP response was not received, thus no error code or message is available.
    if let Some(conn_error) = source.downcast_ref::<aws_sdk_dynamodb::error::ConnectorError>() {
        return format!(
            "Connection error. This may indicate an invalid region setting, connectivity, or access issue. Details: {conn_error:?}"
        ).into();
    }

    source
}
