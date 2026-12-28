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

//! Parquet float column statistics omit `NaN`, so they are not a bound on every
//! non-null value `DataFusion` would compare.
//!
//! Same rule as [`vortex_datafusion::bounds_account_for_nan`] (Cayenne,
//! spiceai/spiceai#14719 / #14792): a float min, max or sum that left `NaN` out
//! must not answer `MIN`/`MAX`/`SUM` or prune a `NaN` probe / `x > c`. Parquet
//! `ColumnIndex` carries `nan_counts` only in newer specs, so this path treats
//! every `Float16`/`Float32`/`Float64` bound as untrusted.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Formatter};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, make_comparator};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    ColumnStatistics, Result, ScalarValue, Statistics, internal_datafusion_err, stats::Precision,
};
use datafusion::config::{ConfigOptions, TableParquetOptions};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::{FileFormat, FileMeta};
use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::metadata::{
    DFParquetMetadata, ordering_from_parquet_metadata,
};
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileSinkConfig, FileSource, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::basic::{LogicalType, SortOrder, Type as ParquetType};
use datafusion::parquet::errors::Result as ParquetResult;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::statistics::Statistics as ParquetStatistics;
use datafusion::parquet::schema::types::{ColumnDescPtr, ColumnDescriptor};
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, LexRequirement, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use datafusion::physical_plan::ColumnarValue;
use datafusion::physical_plan::filter_pushdown::{FilterPushdownPropagation, PushedDown};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayFormatType, ExecutionPlan, SortOrderPushdownResult};
use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
use datafusion_datasource::file_stream::FileOpener;
use datafusion_datasource::metadata::MetadataColumn;
use datafusion_datasource::morsel::Morselizer;
use datafusion_datasource::{PartitionedFile, TableSchema};
use datafusion_proto::physical_plan::{
    AsExecutionPlan, PhysicalExtensionCodec, PhysicalPlanNodeExt, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::PhysicalPlanNode;
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::{ObjectMeta, ObjectStore};

/// Prefix of the payload that a v2.5.0-rc.1 scheduler sends for a listing
/// parquet scan: an extension node with a `ParquetScan` in it.
pub(crate) const NAN_SAFE_LISTING_PARQUET_MAGIC: &[u8] = b"spice.nan_safe_listing_parquet.v1\0";

/// Whether `buf` is a tagged NaN-safe listing parquet payload.
#[must_use]
pub fn is_nan_safe_listing_parquet_payload(buf: &[u8]) -> bool {
    buf.starts_with(NAN_SAFE_LISTING_PARQUET_MAGIC)
}

/// Decode the payload with [`NAN_SAFE_LISTING_PARQUET_MAGIC`].
///
/// The inner `ParquetScan` is rebuilt with `codec` so a pushed Spice UDF
/// resolves through [`PhysicalExtensionCodec::try_decode_udf`]. Cluster
/// executors do not preload those UDFs on the `TaskContext`.
///
/// # Errors
///
/// Returns an error when `buf` is not a NaN-safe listing parquet payload, or
/// when the inner `ParquetScan` cannot be rebuilt.
pub fn decode_nan_safe_listing_parquet_scan(
    buf: &[u8],
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
) -> Result<Arc<dyn ExecutionPlan>> {
    let rest = buf
        .strip_prefix(NAN_SAFE_LISTING_PARQUET_MAGIC)
        .ok_or_else(|| internal_datafusion_err!("not a NaN-safe listing parquet scan payload"))?;
    let proto = PhysicalPlanNode::try_decode(rest)?;
    let plan = proto.try_into_physical_plan_with_converter(ctx, codec, proto_converter)?;
    wrap_listing_parquet_scans_to_refuse_untrusted_float_filters(plan)
}

/// Listing-table `Parquet` reader that will not trust float min/max.
#[derive(Debug)]
pub(crate) struct NanSafeParquetFormat {
    inner: ParquetFormat,
    /// The options as configured, for the scan: its reader hides float bounds.
    scan_options: TableParquetOptions,
}

impl NanSafeParquetFormat {
    #[must_use]
    pub(crate) fn from_options(mut options: TableParquetOptions) -> Self {
        // Static row-group, page and bloom pruning read Parquet min/max
        // directly, and float bounds omit `NaN`. `inner` never prunes;
        // `create_physical_plan` restores the configured options on the
        // source that reads footers through `FloatBoundsHiddenReader`.
        // Integer and decimal `MAX` still use sanitized listing statistics.
        //
        // `pruning=false` does not stop `DataFusion`'s runtime dynamic-filter
        // `RowGroupPruner` (it never consults that flag). Float-column
        // filters are refused after plan creation so that pruner never
        // sees them.
        let scan_options = options.clone();
        options.global.pruning = false;
        options.global.enable_page_index = false;
        options.global.bloom_filter_on_read = false;
        Self {
            inner: ParquetFormat::default().with_options(options),
            scan_options,
        }
    }
}

/// The `FileFormat` every listing connector and URL tables must use for `Parquet`.
#[must_use]
pub fn listing_parquet_format(options: TableParquetOptions) -> Arc<dyn FileFormat> {
    Arc::new(NanSafeParquetFormat::from_options(options))
}

/// Whether this Arrow type's Parquet (or Vortex) min/max leave `NaN` out.
///
/// Dictionary-encoded floats use the value type. Same float set as
/// [`vortex_datafusion::bounds_account_for_nan`].
#[must_use]
pub(crate) fn float_bounds_omit_nan(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::Dictionary(_, value) => float_bounds_omit_nan(value),
        _ => false,
    }
}

/// Drop min/max/sum on float columns. Null counts and integer/decimal bounds stay.
#[must_use]
pub(crate) fn drop_untrusted_float_bounds(stats: Statistics, schema: &Schema) -> Statistics {
    let column_statistics = stats
        .column_statistics
        .into_iter()
        .enumerate()
        .map(|(idx, column)| match schema.fields().get(idx) {
            Some(field) if float_bounds_omit_nan(field.data_type()) => ColumnStatistics {
                min_value: Precision::Absent,
                max_value: Precision::Absent,
                sum_value: Precision::Absent,
                ..column
            },
            _ => column,
        })
        .collect();
    Statistics {
        column_statistics,
        ..stats
    }
}

/// Whether `expr` names a `Float16`/`Float32`/`Float64` (or dict-of-float)
/// column. Those columns' Parquet min/max omit `NaN`, so a predicate on them
/// must not reach the runtime row-group pruner.
fn expr_references_untrusted_float(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let mut found = false;
    let walk = expr.apply(|node| {
        if let Some(column) = node.downcast_ref::<Column>()
            && column_bounds_omit_nan(column, schema)
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found || walk.is_err()
}

fn column_bounds_omit_nan(column: &Column, schema: &Schema) -> bool {
    let data_type = schema
        .field_with_name(column.name())
        .ok()
        .map(arrow_schema::Field::data_type)
        .or_else(|| {
            schema
                .fields()
                .get(column.index())
                .map(|field| field.data_type())
        });
    match data_type {
        Some(data_type) => float_bounds_omit_nan(data_type),
        // Unknown column: do not attach. The pruner would have nothing sound
        // to evaluate, and refusing is the conservative answer.
        None => true,
    }
}

/// `ParquetFormat::create_physical_plan` always returns a `DataSourceExec`
/// over a `FileScanConfig`. Replace its `ParquetSource` with a wrapper that
/// will not attach float-column filters.
///
/// `scan_options` replaces the options of the source. Only the wrapper may run
/// a source that prunes, because its reader hides the float bounds.
fn wrap_parquet_scan(
    plan: Arc<dyn ExecutionPlan>,
    scan_options: Option<&TableParquetOptions>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let exec = plan.as_ref().downcast_ref::<DataSourceExec>().ok_or_else(|| {
        internal_datafusion_err!(
            "listing parquet scan must be a DataSourceExec so float filters are not attached for stats pruning"
        )
    })?;
    let config = exec.data_source().downcast_ref::<FileScanConfig>().ok_or_else(|| {
        internal_datafusion_err!(
            "listing parquet scan must be a FileScanConfig so float filters are not attached for stats pruning"
        )
    })?;
    if config.file_source().is::<NanSafeParquetSource>() {
        return Ok(plan);
    }
    let source = match config.file_source().downcast_ref::<ParquetSource>() {
        Some(source) => {
            let mut source = source.clone();
            if let Some(options) = scan_options {
                source = source.with_table_parquet_options(options.clone());
            }
            // A decoded source has the hint only in its options. Ballista moves
            // it for a bare `ParquetSource`, but does not see it in the wrapper.
            if let Some(hint) = source.table_parquet_options().global.metadata_size_hint {
                source = source.with_metadata_size_hint(hint);
            }
            Arc::new(source)
        }
        None => Arc::clone(config.file_source()),
    };
    let wrapped = Arc::new(NanSafeParquetSource::new(source));
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(wrapped)
        .build();
    Ok(DataSourceExec::from_data_source(config))
}

/// Re-install [`NanSafeParquetSource`] on every parquet `DataSourceExec` in
/// `plan`. Decode of a `ParquetScan` rebuilds a bare `ParquetSource`; calling
/// this after decode keeps float-column filters from reaching the runtime
/// pruner if a later optimizer re-runs pushdown.
///
/// # Errors
///
/// Returns an error when a parquet `DataSourceExec` cannot be rebuilt with
/// [`NanSafeParquetSource`].
pub fn wrap_listing_parquet_scans_to_refuse_untrusted_float_filters(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform(|node| {
        Ok(match try_wrap_parquet_file_scan(Arc::clone(&node))? {
            Some(wrapped) => Transformed::yes(wrapped),
            None => Transformed::no(node),
        })
    })
    .map(|transformed| transformed.data)
}

/// Whether every parquet file scan under `plan` is the NaN-safe wrapper.
#[must_use]
pub fn is_nan_safe_listing_parquet_scan(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut found = false;
    let mut all_safe = true;
    let walk = plan.apply(|node| {
        if let Some(exec) = node.as_ref().downcast_ref::<DataSourceExec>()
            && let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>()
            && config.file_source().file_type() == "parquet"
        {
            found = true;
            if !config.file_source().is::<NanSafeParquetSource>() {
                all_safe = false;
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found && all_safe && walk.is_ok()
}

fn try_wrap_parquet_file_scan(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(exec) = plan.as_ref().downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    if config.file_source().file_type() != "parquet" {
        return Ok(None);
    }
    if config.file_source().is::<NanSafeParquetSource>() {
        return Ok(None);
    }
    Ok(Some(wrap_parquet_scan(plan, None)?))
}

/// Whether a Parquet leaf column stores floats. Decided by the file, not by
/// the table: a file can store as `DOUBLE` a column that the table reads as
/// another type.
fn is_float_leaf(column: &ColumnDescriptor) -> bool {
    matches!(
        column.physical_type(),
        ParquetType::FLOAT | ParquetType::DOUBLE
    ) || column.logical_type_ref() == Some(&LogicalType::Float16)
}

/// Whether a leaf column has bounds in another order than its type. The
/// deprecated `min` and `max`, all that a file of an old writer has, compare as
/// signed: "é" is less than "a", and 4294967295 is -1. For booleans both orders
/// are the same.
fn has_bounds_in_another_order(metadata: &ParquetMetaData, index: usize) -> bool {
    let column = metadata.file_metadata().schema_descr().column(index);
    column.sort_order() != SortOrder::SIGNED
        && column.physical_type() != ParquetType::BOOLEAN
        && metadata.row_groups().iter().any(|row_group| {
            let bounds = row_group.column(index).statistics();
            bounds.is_some_and(|bounds| {
                bounds.is_min_max_deprecated()
                    && (bounds.min_bytes_opt().is_some() || bounds.max_bytes_opt().is_some())
            })
        })
}

/// The part of the order that a file declares which this reader relies on.
///
/// A Parquet file declares the order of the rows in each row group, not that of
/// its row groups, and not whether `NaN` comes first or last. So the order ends
/// before the first column whose bounds are not used: a float, or a column with
/// [`has_bounds_in_another_order`].
///
/// It also ends before a column that is not the only one of its name in the file,
/// or that the table does not have. `DataFusion` takes the first of several
/// columns, finds a nested field by its own name, and leaves out what it does not
/// find, but the columns after it are only in order within its values.
fn trusted_ordering(ordering: LexOrdering, footer: &ParquetMetaData) -> Option<LexOrdering> {
    fn name(sort: &PhysicalSortExpr) -> Option<&str> {
        sort.expr.downcast_ref::<Column>().map(Column::name)
    }
    let leaves = footer.file_metadata().schema_descr().columns();
    let declared = footer.row_groups().first()?.sorting_columns()?;
    let trusted: Vec<&str> = declared
        .iter()
        .map_while(|sorting| {
            let index = usize::try_from(sorting.column_idx).ok()?;
            let leaf = leaves.get(index)?;
            let [column] = leaf.path().parts() else {
                return None;
            };
            let same_name = |leaf: &&ColumnDescPtr| leaf.path().parts().first() == Some(column);
            (leaves.iter().filter(same_name).count() == 1
                && ordering.iter().any(|sort| name(sort) == Some(column))
                && !is_float_leaf(leaf)
                && !has_bounds_in_another_order(footer, index))
            .then_some(column.as_str())
        })
        .collect();
    LexOrdering::new(
        ordering
            .into_iter()
            .take_while(|sort| name(sort).is_some_and(|name| trusted.contains(&name))),
    )
}

/// Drop min/max on columns with [`has_bounds_in_another_order`].
fn drop_bounds_in_another_order(
    mut statistics: Statistics,
    table_schema: &Schema,
    footer: &ParquetMetaData,
) -> Statistics {
    let leaves = footer.file_metadata().schema_descr().columns();
    for (index, leaf) in leaves.iter().enumerate() {
        if has_bounds_in_another_order(footer, index)
            && let Some(name) = leaf.path().parts().first()
            && let Some((field, _)) = table_schema.column_with_name(name)
            && let Some(column) = statistics.column_statistics.get_mut(field)
        {
            column.min_value = Precision::Absent;
            column.max_value = Precision::Absent;
        }
    }
    statistics
}

/// Whether a time without a zone shifts when it is cast to `data_type`.
fn is_time_of_other_zone(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, Some(zone))
        if !matches!(zone.as_ref(), "UTC" | "+00:00" | "Z"))
}

/// Drop min/max on columns with a row group that does not have them.
///
/// Writers leave out the bounds of long values, and can cut those of bytes within
/// a character, which gives no bound of a text. `DataFusion` then takes those of
/// the other row groups for the whole file.
fn drop_incomplete_bounds(
    mut statistics: Statistics,
    table_schema: &Schema,
    footer: &ParquetMetaData,
) -> Statistics {
    let leaves = footer.file_metadata().schema_descr().columns();
    for (index, leaf) in leaves.iter().enumerate() {
        let is_incomplete = |is_text: bool| {
            let is_bound = |bound: Option<&[u8]>| {
                bound.is_some_and(|bound| !is_text || std::str::from_utf8(bound).is_ok())
            };
            footer.row_groups().iter().any(|row_group| {
                let column = row_group.column(index);
                let bounds = column.statistics();
                let has_bounds = bounds.is_some_and(|bounds| {
                    is_bound(bounds.min_bytes_opt()) && is_bound(bounds.max_bytes_opt())
                });
                let nulls = bounds.and_then(ParquetStatistics::null_count_opt);
                !has_bounds && nulls != u64::try_from(column.num_values()).ok()
            })
        };
        let is_bytes = leaf.physical_type() == ParquetType::BYTE_ARRAY;
        // The search for the name comes last, as a file can have many columns.
        if is_incomplete(is_bytes)
            && let Some(name) = leaf.path().parts().first()
            && let Some((field, table_field)) = table_schema.column_with_name(name)
            && (table_field.data_type().is_string() || is_incomplete(false))
            && let Some(column) = statistics.column_statistics.get_mut(field)
        {
            column.min_value = Precision::Absent;
            column.max_value = Precision::Absent;
        }
    }
    statistics
}

/// Drop min/max on columns that the scan shifts into the time zone of the table.
///
/// A time without a zone is a local time in a table column with one: 10:00 is
/// 09:00Z in `+01:00`. `DataFusion` gives its bounds the zone of the table and
/// does not shift them.
fn drop_shifted_bounds(
    mut statistics: Statistics,
    table_schema: &Schema,
    footer: &ParquetMetaData,
) -> Statistics {
    let file = footer.file_metadata();
    let file_schema = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata()).ok();
    let has_zone = |field: &Field| matches!(field.data_type(), DataType::Timestamp(_, Some(_)));
    for (field, column) in table_schema
        .fields()
        .iter()
        .zip(&mut statistics.column_statistics)
    {
        let file_has_zone = || {
            let file_schema = file_schema.as_ref()?;
            file_schema.field_with_name(field.name()).ok().map(has_zone)
        };
        if is_time_of_other_zone(field.data_type()) && file_has_zone() != Some(true) {
            column.min_value = Precision::Absent;
            column.max_value = Precision::Absent;
        }
    }
    statistics
}

/// Whether decimals of the type `file` are rounded when they are cast to `table`.
fn is_rounded(file: &DataType, table: &DataType) -> bool {
    use DataType::{Decimal32, Decimal64, Decimal128, Decimal256};
    let scale = |data_type: &DataType| match data_type {
        Decimal32(_, scale) | Decimal64(_, scale) | Decimal128(_, scale) | Decimal256(_, scale) => {
            Some(*scale)
        }
        integer if integer.is_integer() => Some(0),
        _ => None,
    };
    scale(file)
        .zip(scale(table))
        .is_some_and(|(file, table)| file > table)
}

/// A cast to the type of the table that stays on the column in a comparison.
///
/// `DataFusion` moves a [`CastExpr`] from the column to the literal of a
/// comparison, for rows and for bounds. That loses the shift of a time without a
/// zone into the time zone of the table, and the rounding of a decimal with more
/// digits than those of the table. It leaves this expression alone, and prunes
/// nothing by it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct KeptCast(CastExpr);

impl fmt::Display for KeptCast {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl PhysicalExpr for KeptCast {
    fn return_field(&self, input_schema: &Schema) -> Result<FieldRef> {
        self.0.return_field(input_schema)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        self.0.nullable(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.0.evaluate(batch)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.0.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let cast = Arc::new(self.0.clone()).with_new_children(children)?;
        let cast = cast.downcast_ref::<CastExpr>();
        let cast = cast.ok_or_else(|| internal_datafusion_err!("a cast stays a cast"))?;
        Ok(Arc::new(Self(cast.clone())))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.fmt_sql(f)
    }
}

/// Adapts expressions to a file as `inner` does, with [`KeptCast`] for the
/// casts of the table's columns that shift or round.
#[derive(Debug)]
struct KeptCastAdapterFactory {
    inner: Arc<dyn PhysicalExprAdapterFactory>,
}

impl PhysicalExprAdapterFactory for KeptCastAdapterFactory {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> Result<Arc<dyn PhysicalExprAdapter>> {
        // In reverse, so that the first of several columns of a name is the one.
        let file_types: HashMap<&str, &DataType> = physical_file_schema
            .fields()
            .iter()
            .rev()
            .map(|field| (field.name().as_str(), field.data_type()))
            .collect();
        let kept: HashSet<String> = logical_file_schema
            .fields()
            .iter()
            .filter(|field| {
                let table = field.data_type();
                file_types.get(field.name().as_str()).is_some_and(|file| {
                    is_rounded(file, table)
                        || (is_time_of_other_zone(table)
                            && matches!(file, DataType::Timestamp(_, None)))
                })
            })
            .map(|field| field.name().clone())
            .collect();
        let inner = self
            .inner
            .create(logical_file_schema, physical_file_schema)?;
        if kept.is_empty() {
            return Ok(inner);
        }
        Ok(Arc::new(KeptCastAdapter { inner, kept }))
    }
}

#[derive(Debug)]
struct KeptCastAdapter {
    inner: Arc<dyn PhysicalExprAdapter>,
    kept: HashSet<String>,
}

impl PhysicalExprAdapter for KeptCastAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        let expr = self.inner.rewrite(expr)?;
        let expr = expr.transform_up(|node| {
            // `inner` casts each of these columns to its type in the table.
            let kept = node.downcast_ref::<CastExpr>().filter(|cast| {
                let column = cast.expr().downcast_ref::<Column>();
                column.is_some_and(|column| self.kept.contains(column.name()))
            });
            Ok(match kept {
                Some(cast) => Transformed::yes(Arc::new(KeptCast(cast.clone())) as _),
                None => Transformed::no(node),
            })
        })?;
        Ok(expr.data)
    }
}

/// Drop every min/max that is `NULL`, as it says nothing about the values.
///
/// `DataFusion` keeps the declared order of several files in one partition if
/// their bounds do not overlap, and two `NULL` bounds pass that check.
fn drop_null_bounds(mut statistics: Statistics) -> Statistics {
    for column in &mut statistics.column_statistics {
        for bound in [&mut column.min_value, &mut column.max_value] {
            if bound.get_value().is_some_and(ScalarValue::is_null) {
                *bound = Precision::Absent;
            }
        }
    }
    statistics
}

/// `ordering` up to the first column without bounds.
///
/// `DataFusion` drops the whole order of several files in one partition if the
/// bounds of one of its columns are unknown. An order by a time and a string is
/// kept as one by the time. An order that begins with such a column still holds
/// for a file that is alone in its partition, unless the scan casts the column:
/// `DataFusion` has no bounds of a column whose cast changes the order.
fn known_ordering(
    ordering: LexOrdering,
    statistics: &Statistics,
    table_schema: &Schema,
    footer: &ParquetMetaData,
) -> Option<LexOrdering> {
    let has_bounds = |column: &Column| {
        let statistics = statistics.column_statistics.get(column.index());
        statistics.is_some_and(|column| {
            column.min_value.get_value().is_some() && column.max_value.get_value().is_some()
        })
    };
    let is_cast = |column: &Column| {
        let file = footer.file_metadata();
        let file_schema = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata());
        let table_type = table_schema.field(column.index()).data_type();
        !file_schema.is_ok_and(|schema| {
            schema
                .field_with_name(column.name())
                .is_ok_and(|field| is_same_order(field.data_type(), table_type))
        })
    };
    let columns = ordering.into_iter().enumerate();
    LexOrdering::new(
        columns
            .take_while(|(index, sort)| {
                sort.expr
                    .downcast_ref::<Column>()
                    .is_some_and(|column| has_bounds(column) || (*index == 0 && !is_cast(column)))
            })
            .map(|(_, sort)| sort),
    )
}

/// `ordering` as far as `footer` proves it for the whole file.
///
/// A file declares the order of the rows in each row group. The row groups are in
/// that order too if none begins before the previous one ends. The order ends
/// before a column that can hold a `NULL`, which the bounds do not show. A missing
/// null count is unknown, unless the writer leaves out zeros.
fn proven_ordering(ordering: &LexOrdering, footer: &ParquetMetaData) -> Option<LexOrdering> {
    let row_groups = footer.row_groups();
    let declared = row_groups.first()?.sorting_columns();
    if row_groups
        .iter()
        .any(|row_group| row_group.sorting_columns() != declared)
    {
        return None;
    }
    let file = footer.file_metadata();
    let file_schema = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata());
    let file_schema = file_schema.ok()?;
    let columns = ordering.iter().filter_map(|sort| {
        let column = sort.expr.downcast_ref::<Column>()?;
        file_schema.index_of(column.name()).ok()
    });
    let sorted = Arc::new(file_schema.project(&columns.collect::<Vec<_>>()).ok()?);
    // In the types of the file: statistics in another type have no null count.
    let statistics = DFParquetMetadata::statistics_from_parquet_metadata(footer, &sorted).ok()?;
    let mut comparators = Vec::new();
    let mut follows = |sort: &PhysicalSortExpr| {
        let column = sort.expr.downcast_ref::<Column>()?;
        let index = sorted.index_of(column.name()).ok()?;
        if statistics.column_statistics[index].null_count != Precision::Exact(0) {
            return None;
        }
        if row_groups.len() == 1 {
            return Some(());
        }
        let converter =
            StatisticsConverter::try_new(column.name(), &file_schema, file.schema_descr()).ok()?;
        let min = converter.row_group_mins(row_groups).ok()?;
        let max = converter.row_group_maxes(row_groups).ok()?;
        if min.null_count() > 0 || max.null_count() > 0 {
            return None;
        }
        let (first, last) = if sort.options.descending {
            (max, min)
        } else {
            (min, max)
        };
        comparators.push(make_comparator(&last, &first, sort.options).ok()?);
        (1..row_groups.len())
            .all(|next| {
                let compared = comparators.iter().map(|compare| compare(next - 1, next));
                compared.fold(Ordering::Equal, Ordering::then) != Ordering::Greater
            })
            .then_some(())
    };
    LexOrdering::new(
        ordering
            .iter()
            .take_while(|sort| follows(sort).is_some())
            .cloned(),
    )
}

/// Whether two types hold the same values in the same order: equal ones, and the
/// different layouts of strings and of bytes.
fn is_same_order(left: &DataType, right: &DataType) -> bool {
    use DataType::{Binary, BinaryView, Dictionary, LargeBinary, LargeUtf8, Utf8, Utf8View};
    match (left, right) {
        (Dictionary(_, value), other) | (other, Dictionary(_, value)) => {
            is_same_order(value, other)
        }
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View)
        | (Binary | LargeBinary | BinaryView, Binary | LargeBinary | BinaryView) => true,
        _ => left == right,
    }
}

/// `metadata` without the statistics, column index and bloom filter of every
/// leaf in `filter_columns` that stores floats or has bounds in another order
/// than its type, nested ones included. Row-group, page, bloom and runtime
/// pruning all take their bounds from here, only those of the filter's columns,
/// and keep what has none.
fn hide_untrusted_bounds(
    metadata: Arc<ParquetMetaData>,
    filter_columns: &HashSet<String>,
) -> ParquetResult<Arc<ParquetMetaData>> {
    let schema = metadata.file_metadata().schema_descr_ptr();
    let hidden: Vec<bool> = schema
        .columns()
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let name = column.path().parts().first();
            name.is_some_and(|name| filter_columns.contains(name))
                && (is_float_leaf(column) || has_bounds_in_another_order(&metadata, index))
        })
        .collect();
    if !hidden.contains(&true) {
        return Ok(metadata);
    }
    let mut builder = Arc::unwrap_or_clone(metadata).into_builder();
    let row_groups = builder
        .take_row_groups()
        .into_iter()
        .map(|row_group| {
            let mut row_group = row_group.into_builder();
            let columns = row_group
                .take_columns()
                .into_iter()
                .zip(&hidden)
                .map(|(column, hidden)| {
                    if !hidden {
                        return Ok(column);
                    }
                    column
                        .into_builder()
                        .clear_statistics()
                        .set_column_index_offset(None)
                        .set_column_index_length(None)
                        .set_bloom_filter_offset(None)
                        .set_bloom_filter_length(None)
                        .build()
                })
                .collect::<ParquetResult<Vec<_>>>()?;
            row_group.set_column_metadata(columns).build()
        })
        .collect::<ParquetResult<Vec<_>>>()?;
    // A loaded column index still holds the hidden bounds. Without it the
    // reader loads the index again, from the offsets that are left.
    Ok(Arc::new(
        builder
            .set_row_groups(row_groups)
            .set_column_index(None)
            .build(),
    ))
}

/// Readers that apply [`hide_untrusted_bounds`] to every footer.
#[derive(Debug)]
struct FloatBoundsHiddenReaderFactory {
    inner: Arc<dyn ParquetFileReaderFactory>,
    filter_columns: Arc<HashSet<String>>,
}

impl ParquetFileReaderFactory for FloatBoundsHiddenReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(FloatBoundsHiddenReader {
            inner,
            filter_columns: Arc::clone(&self.filter_columns),
        }))
    }
}

struct FloatBoundsHiddenReader {
    inner: Box<dyn AsyncFileReader + Send>,
    filter_columns: Arc<HashSet<String>>,
}

impl AsyncFileReader for FloatBoundsHiddenReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let metadata = self.inner.get_metadata(options).await?;
            hide_untrusted_bounds(metadata, &self.filter_columns)
        }
        .boxed()
    }
}

/// [`FileSource`] decorator that forwards everything except float-column
/// filter pushdown, and opens files through [`FloatBoundsHiddenReader`].
/// `DataFusion`'s runtime `RowGroupPruner` ignores `pruning=false` and
/// evaluates the attached predicate against footer min/max, which omit `NaN`.
///
/// [`FileSource`] methods with a default body must be forwarded:
/// inheriting a default compiles and then drops `inner`'s behavior.
struct NanSafeParquetSource {
    inner: Arc<dyn FileSource>,
}

impl NanSafeParquetSource {
    fn new(inner: Arc<dyn FileSource>) -> Self {
        Self { inner }
    }
}

impl FileSource for NanSafeParquetSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        self.inner
            .create_file_opener(object_store, base_config, partition)
    }

    fn create_morselizer(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> Result<Box<dyn Morselizer>> {
        // Parquet errors out of `create_file_opener`. The trait default
        // would call back into this source's opener, so forward.
        let source = self.inner.downcast_ref::<ParquetSource>();
        // Nothing prunes without a filter.
        let Some((source, filter)) = source.and_then(|source| Some((source, source.filter()?)))
        else {
            return self
                .inner
                .create_morselizer(object_store, base_config, partition);
        };
        let filter_columns = collect_columns(&filter)
            .iter()
            .map(|column| column.name().to_string())
            .collect();
        // Here and not in the plan: a decoded scan has no reader factory.
        let inner = source.parquet_file_reader_factory().map_or_else(
            || {
                Arc::new(DefaultParquetFileReaderFactory::new(Arc::clone(
                    &object_store,
                ))) as _
            },
            Arc::clone,
        );
        let adapter = base_config.expr_adapter_factory.as_ref();
        let adapter = KeptCastAdapterFactory {
            inner: adapter.map_or_else(
                || Arc::new(DefaultPhysicalExprAdapterFactory) as _,
                Arc::clone,
            ),
        };
        // All that the morselizer reads. A copy of the whole configuration has the
        // list of files, for every partition.
        let config = FileScanConfigBuilder::new(
            base_config.object_store_url.clone(),
            Arc::clone(&base_config.file_source),
        )
        .with_limit(base_config.limit)
        .with_preserve_order(base_config.preserves_file_order())
        .with_expr_adapter(Some(Arc::new(adapter)))
        .build();
        source
            .clone()
            .with_parquet_file_reader_factory(Arc::new(FloatBoundsHiddenReaderFactory {
                inner,
                filter_columns: Arc::new(filter_columns),
            }))
            .create_morselizer(object_store, &config, partition)
    }

    fn table_schema(&self) -> &TableSchema {
        self.inner.table_schema()
    }

    fn with_metadata_cols(
        &self,
        metadata_cols: Vec<MetadataColumn>,
    ) -> Option<Arc<dyn FileSource>> {
        let inner = self.inner.with_metadata_cols(metadata_cols)?;
        Some(Arc::new(Self::new(inner)))
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(Self::new(self.inner.with_batch_size(batch_size)))
    }

    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.inner.filter()
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        self.inner.projection()
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        self.inner.metrics()
    }

    fn file_type(&self) -> &str {
        self.inner.file_type()
    }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        self.inner.fmt_extra(t, f)
    }

    fn supports_repartitioning(&self) -> bool {
        self.inner.supports_repartitioning()
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        repartition_file_min_size: usize,
        output_ordering: Option<LexOrdering>,
        config: &FileScanConfig,
    ) -> Result<Option<FileScanConfig>> {
        self.inner.repartitioned(
            target_partitions,
            repartition_file_min_size,
            output_ordering,
            config,
        )
    }

    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        let schema = self.inner.table_schema().table_schema();
        let mut parent = vec![PushedDown::No; filters.len()];
        let mut trusted = Vec::new();
        let mut trusted_at = Vec::new();
        for (idx, filter) in filters.iter().enumerate() {
            if !expr_references_untrusted_float(filter, schema.as_ref()) {
                trusted.push(Arc::clone(filter));
                trusted_at.push(idx);
            }
        }
        if trusted.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                parent,
            ));
        }
        let result = self.inner.try_pushdown_filters(trusted, config)?;
        for (offset, idx) in trusted_at.into_iter().enumerate() {
            parent[idx] = result.filters[offset];
        }
        let updated_node = result
            .updated_node
            .map(|inner| Arc::new(Self::new(inner)) as Arc<dyn FileSource>);
        Ok(FilterPushdownPropagation {
            filters: parent,
            updated_node,
        })
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
        eq_properties: &EquivalenceProperties,
    ) -> Result<SortOrderPushdownResult<Arc<dyn FileSource>>> {
        Ok(match self.inner.try_pushdown_sort(order, eq_properties)? {
            SortOrderPushdownResult::Exact { inner } => SortOrderPushdownResult::Exact {
                inner: Arc::new(Self::new(inner)),
            },
            SortOrderPushdownResult::Inexact { inner } => SortOrderPushdownResult::Inexact {
                inner: Arc::new(Self::new(inner)),
            },
            SortOrderPushdownResult::Unsupported => SortOrderPushdownResult::Unsupported,
        })
    }

    fn try_reverse_output(
        &self,
        order: &[PhysicalSortExpr],
        eq_properties: &EquivalenceProperties,
    ) -> Result<SortOrderPushdownResult<Arc<dyn FileSource>>> {
        // Keep in lockstep with `try_pushdown_sort`: the trait default
        // would otherwise delegate here and drop `inner`'s sort pushdown.
        #[expect(
            deprecated,
            reason = "FileSource::try_reverse_output is deprecated; forward until it is removed"
        )]
        let result = self.inner.try_reverse_output(order, eq_properties)?;
        Ok(match result {
            SortOrderPushdownResult::Exact { inner } => SortOrderPushdownResult::Exact {
                inner: Arc::new(Self::new(inner)),
            },
            SortOrderPushdownResult::Inexact { inner } => SortOrderPushdownResult::Inexact {
                inner: Arc::new(Self::new(inner)),
            },
            SortOrderPushdownResult::Unsupported => SortOrderPushdownResult::Unsupported,
        })
    }

    fn reorder_files(&self, files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        self.inner.reorder_files(files)
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let Some(inner) = self.inner.try_pushdown_projection(projection)? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self::new(inner))))
    }

    #[expect(
        deprecated,
        reason = "SchemaAdapterFactory is deprecated upstream; forward to `inner` until it is removed"
    )]
    fn with_schema_adapter_factory(
        &self,
        factory: Arc<dyn datafusion_datasource::schema_adapter::SchemaAdapterFactory>,
    ) -> Result<Arc<dyn FileSource>> {
        let inner = self.inner.with_schema_adapter_factory(factory)?;
        Ok(Arc::new(Self::new(inner)))
    }

    #[expect(
        deprecated,
        reason = "SchemaAdapterFactory is deprecated upstream; forward to `inner` until it is removed"
    )]
    fn schema_adapter_factory(
        &self,
    ) -> Option<Arc<dyn datafusion_datasource::schema_adapter::SchemaAdapterFactory>> {
        self.inner.schema_adapter_factory()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }

    /// Encode as `DataFusion`'s own `ParquetScan`, the only form that executors
    /// of every version read. Decoding it gives a bare `ParquetSource`, so the
    /// Spice cluster codec wraps it again with
    /// [`wrap_listing_parquet_scans_to_refuse_untrusted_float_filters`].
    fn try_to_proto(
        &self,
        base: &FileScanConfig,
        ctx: &datafusion::physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<PhysicalPlanNode>> {
        self.inner.try_to_proto(base, ctx)
    }
}

#[async_trait]
impl FileFormat for NanSafeParquetFormat {
    fn get_ext(&self) -> String {
        self.inner.get_ext()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> Result<String> {
        self.inner.get_ext_with_compression(file_compression_type)
    }

    fn compression_type(&self) -> Option<FileCompressionType> {
        self.inner.compression_type()
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> Result<SchemaRef> {
        self.inner.infer_schema(state, store, objects).await
    }

    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Statistics> {
        let meta = self.infer_stats_and_ordering(state, store, table_schema, object);
        Ok(meta.await?.statistics)
    }

    async fn infer_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Option<LexOrdering>> {
        let meta = self.infer_stats_and_ordering(state, store, table_schema, object);
        Ok(meta.await?.ordering)
    }

    async fn infer_stats_and_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<FileMeta> {
        // One read for all: a second one can see another version of the file.
        let cache = state.runtime_env().cache_manager.get_file_metadata_cache();
        let footer = DFParquetMetadata::new(store, object)
            .with_metadata_size_hint(self.inner.metadata_size_hint())
            .with_file_metadata_cache(Some(cache))
            .fetch_metadata()
            .await?;
        let ordering = ordering_from_parquet_metadata(&footer, &table_schema)?
            .and_then(|ordering| trusted_ordering(ordering, &footer));
        let statistics = drop_untrusted_float_bounds(
            DFParquetMetadata::statistics_from_parquet_metadata(&footer, &table_schema)?,
            &table_schema,
        );
        let statistics = drop_bounds_in_another_order(statistics, &table_schema, &footer);
        let statistics = drop_incomplete_bounds(statistics, &table_schema, &footer);
        let statistics = drop_shifted_bounds(statistics, &table_schema, &footer);
        let statistics = drop_null_bounds(statistics);
        let ordering = ordering
            .and_then(|ordering| known_ordering(ordering, &statistics, &table_schema, &footer))
            .and_then(|ordering| proven_ordering(&ordering, &footer));
        Ok(FileMeta::new(statistics).with_ordering(ordering))
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // `ParquetFormat::create_physical_plan` downcasts `file_source` to
        // `ParquetSource` and replaces any wrapper, so the source that
        // refuses float filters must be installed on the finished plan.
        let plan = self.inner.create_physical_plan(state, conf).await?;
        wrap_parquet_scan(plan, Some(&self.scan_options))
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner
            .create_writer_physical_plan(input, state, conf, order_requirements)
            .await
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        self.inner.file_source(table_schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exact_i64(value: i64) -> Precision<ScalarValue> {
        Precision::Exact(ScalarValue::Int64(Some(value)))
    }

    fn exact_f64(value: f64) -> Precision<ScalarValue> {
        Precision::Exact(ScalarValue::Float64(Some(value)))
    }

    fn exact_decimal(value: i128) -> Precision<ScalarValue> {
        Precision::Exact(ScalarValue::Decimal128(Some(value), 10, 2))
    }

    fn column(min: Precision<ScalarValue>, max: Precision<ScalarValue>) -> ColumnStatistics {
        ColumnStatistics {
            min_value: min,
            max_value: max,
            null_count: Precision::Exact(1),
            ..ColumnStatistics::new_unknown()
        }
    }

    #[test]
    fn float_bounds_omit_nan_covers_float16_32_64_and_dictionaries() {
        assert!(float_bounds_omit_nan(&DataType::Float16));
        assert!(float_bounds_omit_nan(&DataType::Float32));
        assert!(float_bounds_omit_nan(&DataType::Float64));
        assert!(float_bounds_omit_nan(&DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Float64),
        )));
        assert!(!float_bounds_omit_nan(&DataType::Int64));
        assert!(!float_bounds_omit_nan(&DataType::Decimal128(10, 2)));
        assert!(!float_bounds_omit_nan(&DataType::Utf8));
        assert!(!float_bounds_omit_nan(&DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Int64),
        )));
    }

    #[test]
    fn drop_untrusted_float_bounds_keeps_int_and_decimal_and_null_counts() {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("g", DataType::Float32, true),
            Field::new("amt", DataType::Decimal128(10, 2), true),
        ]);
        let stats = Statistics {
            num_rows: Precision::Exact(8),
            total_byte_size: Precision::Exact(64),
            column_statistics: vec![
                column(exact_i64(0), exact_i64(9)),
                column(exact_f64(f64::NEG_INFINITY), exact_f64(f64::INFINITY)),
                column(
                    Precision::Exact(ScalarValue::Float32(Some(-1.0))),
                    Precision::Exact(ScalarValue::Float32(Some(1.0))),
                ),
                column(exact_decimal(100), exact_decimal(999)),
            ],
        };

        let sanitized = drop_untrusted_float_bounds(stats, &schema);

        assert_eq!(sanitized.column_statistics[0].min_value, exact_i64(0));
        assert_eq!(sanitized.column_statistics[0].max_value, exact_i64(9));
        assert_eq!(
            sanitized.column_statistics[0].null_count,
            Precision::Exact(1)
        );
        assert_eq!(sanitized.column_statistics[1].min_value, Precision::Absent);
        assert_eq!(sanitized.column_statistics[1].max_value, Precision::Absent);
        assert_eq!(sanitized.column_statistics[1].sum_value, Precision::Absent);
        assert_eq!(
            sanitized.column_statistics[1].null_count,
            Precision::Exact(1)
        );
        assert_eq!(sanitized.column_statistics[2].min_value, Precision::Absent);
        assert_eq!(sanitized.column_statistics[2].max_value, Precision::Absent);
        assert_eq!(sanitized.column_statistics[3].min_value, exact_decimal(100));
        assert_eq!(sanitized.column_statistics[3].max_value, exact_decimal(999));
        assert_eq!(sanitized.num_rows, Precision::Exact(8));
    }

    fn column_expr(name: &str, index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(name, index))
    }

    #[test]
    fn expr_references_untrusted_float_detects_float_and_unknown_columns() {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new(
                "g",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Float32)),
                true,
            ),
            Field::new("amt", DataType::Decimal128(10, 2), true),
        ]);
        assert!(!expr_references_untrusted_float(
            &column_expr("k", 0),
            &schema
        ));
        assert!(!expr_references_untrusted_float(
            &column_expr("amt", 3),
            &schema
        ));
        assert!(expr_references_untrusted_float(
            &column_expr("f", 1),
            &schema
        ));
        assert!(expr_references_untrusted_float(
            &column_expr("g", 2),
            &schema
        ));
        assert!(
            expr_references_untrusted_float(&column_expr("missing", 9), &schema),
            "unknown columns must not be attached for stats pruning"
        );
    }

    /// Only leaves that store floats lose their bounds, at any depth.
    #[test]
    fn hide_untrusted_bounds_covers_nested_and_half_precision_leaves() {
        use arrow::array::{
            ArrayRef, DictionaryArray, Float16Array, Float32Array, Float64Array, Int32Array,
            Int64Array, ListArray, RecordBatch, StructArray,
        };
        use arrow::datatypes::{Float32Type, Int32Type};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::arrow::arrow_reader::ArrowReaderMetadata;
        use datafusion::parquet::file::metadata::PageIndexPolicy;
        use datafusion::parquet::file::properties::WriterProperties;

        let int = || Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        let double = || Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef;
        let half = Float32Array::from(vec![1.0, 2.0]);
        let half = arrow::compute::cast(&half, &DataType::Float16).expect("cast to Float16");
        assert!(half.as_any().is::<Float16Array>());
        let batch = RecordBatch::try_from_iter([
            ("int", int()),
            ("double", double()),
            ("half", half),
            (
                "list",
                Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>([
                    Some([Some(1.0)]),
                    Some([Some(2.0)]),
                ])) as ArrayRef,
            ),
            (
                "dict",
                Arc::new(
                    DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1]), double())
                        .expect("dictionary"),
                ) as ArrayRef,
            ),
            (
                "s",
                Arc::new(StructArray::from(vec![
                    (
                        Arc::new(Field::new("f", DataType::Float64, false)),
                        double(),
                    ),
                    (Arc::new(Field::new("i", DataType::Int64, false)), int()),
                ])) as ArrayRef,
            ),
        ])
        .expect("valid batch");
        let properties = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .build();
        let mut file = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut file, batch.schema(), Some(properties)).expect("writer");
        writer.write(&batch).expect("write parquet");
        writer.close().expect("close parquet");
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let footer = ArrowReaderMetadata::load(&Bytes::from(file), options).expect("read footer");
        assert!(footer.metadata().column_index().is_some());

        let bounded = |metadata: &ParquetMetaData| -> Vec<String> {
            metadata
                .row_group(0)
                .columns()
                .iter()
                .filter(|column| {
                    let bounds = [
                        column.statistics().is_some(),
                        column.column_index_offset().is_some(),
                        column.bloom_filter_offset().is_some(),
                    ];
                    assert!(
                        bounds.iter().all(|bound| *bound == bounds[0]),
                        "{} has some of its bounds: {bounds:?}",
                        column.column_path()
                    );
                    bounds[0]
                })
                .map(|column| column.column_path().string())
                .collect()
        };
        assert_eq!(bounded(footer.metadata()).len(), 7);
        let hide = |filter_columns: &[&str]| {
            let filter_columns = filter_columns.iter().map(|name| (*name).to_string());
            hide_untrusted_bounds(Arc::clone(footer.metadata()), &filter_columns.collect())
                .expect("hide bounds")
        };
        let all = hide(&["int", "double", "half", "list", "dict", "s"]);
        assert_eq!(bounded(&all), ["int", "s.i"]);
        assert!(
            all.column_index().is_none(),
            "a loaded index has the bounds of every page"
        );
        assert_eq!(bounded(&hide(&["s"])).len(), 6);
        // A filter on no float column costs no copy of the footer.
        assert!(Arc::ptr_eq(&hide(&["int"]), footer.metadata()));
    }

    /// Records the footer size hint of every reader.
    #[derive(Debug)]
    struct HintRecorder {
        inner: DefaultParquetFileReaderFactory,
        hints: std::sync::mpsc::Sender<Option<usize>>,
    }

    impl ParquetFileReaderFactory for HintRecorder {
        fn create_reader(
            &self,
            partition_index: usize,
            partitioned_file: PartitionedFile,
            metadata_size_hint: Option<usize>,
            metrics: &ExecutionPlanMetricsSet,
        ) -> Result<Box<dyn AsyncFileReader + Send>> {
            self.hints
                .send(metadata_size_hint)
                .map_err(|e| internal_datafusion_err!("{e}"))?;
            self.inner.create_reader(
                partition_index,
                partitioned_file,
                metadata_size_hint,
                metrics,
            )
        }
    }

    /// A decoded source has the hint only in its options. Without it the reader
    /// needs a second request for each footer.
    #[tokio::test]
    async fn wrapped_listing_parquet_scan_reads_footers_with_the_size_hint_of_its_options() {
        use arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion_datasource::source::DataSource;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("ids.parquet");
        let ids = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", ids)]).expect("valid batch");
        let file = std::fs::File::create(&path).expect("create parquet");
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("writer");
        writer.write(&batch).expect("write parquet");
        writer.close().expect("close parquet");
        let size = std::fs::metadata(&path).expect("file size").len();

        let (hints, recorded) = std::sync::mpsc::channel();
        let store = Arc::new(object_store::local::LocalFileSystem::new());
        let mut options = TableParquetOptions::new();
        options.global.metadata_size_hint = Some(4096);
        let source = ParquetSource::new(batch.schema())
            .with_table_parquet_options(options)
            .with_parquet_file_reader_factory(Arc::new(HintRecorder {
                inner: DefaultParquetFileReaderFactory::new(store),
                hints,
            }));
        let url = datafusion::execution::object_store::ObjectStoreUrl::local_filesystem();
        let config = FileScanConfigBuilder::new(url, Arc::new(source))
            .with_file(PartitionedFile::new(path.to_string_lossy(), size))
            .build();
        let decoded: Arc<dyn DataSource> = Arc::new(config);
        let scan = wrap_listing_parquet_scans_to_refuse_untrusted_float_filters(Arc::new(
            DataSourceExec::new(decoded),
        ))
        .expect("wrap the scan");
        assert!(is_nan_safe_listing_parquet_scan(&scan));

        let batches = datafusion::physical_plan::collect(scan, Arc::new(TaskContext::default()))
            .await
            .expect("read the file");
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert_eq!(recorded.try_iter().collect::<Vec<_>>(), [Some(4096)]);
    }

    #[test]
    fn listing_parquet_format_disables_untrusted_float_pruning() {
        let mut options = TableParquetOptions::new();
        options.global.pruning = true;
        options.global.enable_page_index = true;
        options.global.bloom_filter_on_read = true;
        options.global.pushdown_filters = true;

        let format = NanSafeParquetFormat::from_options(options);
        let inner = format.inner.options();
        assert!(!inner.global.pruning);
        assert!(!inner.global.enable_page_index);
        assert!(!inner.global.bloom_filter_on_read);
        assert!(
            inner.global.pushdown_filters,
            "row filters must still apply after stats pruning is disabled"
        );
    }
}
