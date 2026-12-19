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

//! Bounded sorts over one immutable file scan. Keep `DataFusion`'s heap and
//! merge, but carry physical row addresses through them instead of payloads.
//! No file is listed again. Both reads use the scan's guard and deadline.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt64Array};
use arrow::compute::interleave;
use arrow_schema::{DataType, SchemaRef, SortOptions};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execute_stream;
use datafusion::physical_plan::execution_plan::EmissionType;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, ReplaceChildrenOptions, StatisticsArgs,
    StatisticsContext,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result, Statistics, exec_datafusion_err, exec_err};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use runtime_datafusion::extension::bytes_processed::BytesProcessedExec;
use vortex_datafusion::{VortexAccessPlan, VortexSource};
use vortex_scan::selection::Selection;

use super::{CayenneAccelerationExec, ReadDeadline, SnapshotScanRef};

/// Bound both the extra address storage and the number of rows interleaved
/// at once. A large LIMIT retains the ordinary streaming scan.
const MAX_FETCH: usize = 10_000;

type Plan = Arc<dyn ExecutionPlan>;

/// The scan's projected columns, expressed as physical file indices.
/// Only direct columns are composable: moving a computation past the heap
/// could change which rows report an error or evaluate a volatile function.
struct Scan<'a> {
    layers: Vec<&'a Plan>,
    cayenne: &'a CayenneAccelerationExec,
    config: &'a FileScanConfig,
    source: &'a VortexSource,
    columns: Vec<usize>,
}

fn column_indices(projection: &ProjectionExprs) -> Option<Vec<usize>> {
    projection
        .iter()
        .map(|p| Some(p.expr.downcast_ref::<Column>()?.index()))
        .collect()
}

fn project(columns: &[usize], projection: &ProjectionExec) -> Option<Vec<usize>> {
    projection
        .projection_expr()
        .iter()
        .map(|item| {
            columns
                .get(item.expr.downcast_ref::<Column>()?.index())
                .copied()
        })
        .collect()
}

impl<'a> Scan<'a> {
    fn find(mut plan: &'a Plan) -> Option<Self> {
        let mut layers: Vec<&Plan> = Vec::new();
        let mut cayenne = None;
        loop {
            if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
                let (config, source) = scan.downcast_to_file_source::<VortexSource>()?;
                if config.limit.is_some() || config.output_partitioning.is_some() {
                    return None;
                }
                let mut columns = column_indices(source.projection()?)?;
                for layer in layers.iter().rev() {
                    if let Some(projection) = layer.downcast_ref::<ProjectionExec>() {
                        columns = project(&columns, projection)?;
                    } else if let Some(cast) = layer.downcast_ref::<SchemaCastScanExec>() {
                        // Check every output, including deferred payloads. input_column
                        // requires a unique name and identical type, the cast never
                        // narrows nullability, and try_cast_to ignores dropped inputs.
                        // Skipping it cannot hide a cast error on a losing row.
                        columns = (0..cast.schema().fields().len())
                            .map(|i| columns.get(cast.input_column(i)?).copied())
                            .collect::<Option<Vec<_>>>()?;
                    }
                }
                return Some(Self {
                    layers,
                    cayenne: cayenne?,
                    config,
                    source,
                    columns,
                });
            }
            if let Some(scan) = plan.downcast_ref::<CayenneAccelerationExec>() {
                if cayenne.replace(scan).is_some() {
                    return None;
                }
                scan.scan_guard.as_ref()?;
            } else if let Some(exchange) = plan.downcast_ref::<RepartitionExec>() {
                if !matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
                    || exchange.preserve_order()
                {
                    return None;
                }
            } else if !plan.is::<ProjectionExec>()
                && !plan.is::<SchemaCastScanExec>()
                && !plan.is::<CooperativeExec>()
            {
                // In particular, no inline or memory union, residual filter,
                // key-deletion rewrite, or other file source.
                return None;
            }
            layers.push(plan);
            plan = match plan.children().as_slice() {
                [child] => *child,
                _ => return None,
            };
        }
    }

    /// Rebuild the permitted unary chain, folding projections into the
    /// output map and removing the schema-specific overlay on a narrow scan.
    fn rebuild(&self, config: FileScanConfig, narrow: bool) -> Result<Plan> {
        let mut child: Plan = DataSourceExec::from_data_source(config);
        for layer in self.layers.iter().rev() {
            // Stitch restores the original plan schema, including field
            // names, metadata and widened nullability, after the heap.
            if narrow && (layer.is::<ProjectionExec>() || layer.is::<SchemaCastScanExec>()) {
                continue;
            }
            if narrow && let Some(scan) = layer.downcast_ref::<CayenneAccelerationExec>() {
                child = Arc::new(
                    scan.wrap_rewritten_child(child)
                        .with_optimizer_column_overlay(None),
                );
            } else {
                child = Arc::clone(layer).replace_children(
                    vec![child],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?;
            }
        }
        Ok(child)
    }
}

#[derive(Clone, Copy, Debug)]
enum Output {
    Key(usize),
    Payload(usize),
}

struct Projection {
    keys: Vec<usize>,
    payload: Vec<usize>,
    output: Vec<Output>,
    ordering: LexOrdering,
}

impl Projection {
    fn new(scan: &Scan<'_>, sort_columns: &[(usize, SortOptions)]) -> Option<Self> {
        let schema = scan.config.file_schema();
        let mut required: HashSet<usize> = scan
            .source
            .filter()
            .iter()
            .flat_map(|filter| collect_columns(filter).into_iter().map(|col| col.index()))
            .collect();
        required.extend(sort_columns.iter().map(|&(column, _)| column));
        let mut keys = Vec::new();
        let mut payload = Vec::new();
        let mut slots = vec![None; schema.fields().len()];
        let mut output = Vec::with_capacity(scan.columns.len());
        let mut wide = false;
        for &column in &scan.columns {
            let field = schema.fields().get(column)?;
            let key = required.contains(&column);
            if !key {
                if matches!(
                    field.data_type(),
                    DataType::Utf8
                        | DataType::Utf8View
                        | DataType::LargeUtf8
                        | DataType::Binary
                        | DataType::BinaryView
                        | DataType::LargeBinary
                ) {
                    wide = true;
                } else {
                    // A nested or dictionary payload can copy a variable
                    // amount per occurrence. Keep the ordinary scan when
                    // the output allocation cannot be budgeted in advance.
                    fixed_width(field.data_type())?;
                }
            }
            let slot = slots[column].get_or_insert_with(|| {
                if key {
                    keys.push(column);
                    Output::Key(keys.len() - 1)
                } else {
                    payload.push(column);
                    Output::Payload(payload.len() - 1)
                }
            });
            output.push(*slot);
        }
        if !wide {
            return None;
        }
        let mut keys_order = Vec::with_capacity(sort_columns.len());
        for &(column, options) in sort_columns {
            let Output::Key(index) = slots[column]? else {
                return None;
            };
            let key = Column::new(schema.field(column).name(), index);
            keys_order.push(PhysicalSortExpr::new(Arc::new(key), options));
        }
        let ordering = LexOrdering::new(keys_order)?;
        if ordering.len() != sort_columns.len() {
            return None;
        }
        Some(Self {
            keys,
            payload,
            output,
            ordering,
        })
    }
}

fn physical_order(scan: &Scan<'_>, order: &LexOrdering) -> Option<Vec<(usize, SortOptions)>> {
    // A live predicate must use the same ordering as the heap, for
    // every key. In particular, floating point comparisons may equate
    // signed zeros whereas an Arrow sort uses a total order.
    order
        .iter()
        .map(|key| {
            let index = key.expr.downcast_ref::<Column>()?.index();
            let column = *scan.columns.get(index)?;
            let ty = scan.config.file_schema().fields().get(column)?.data_type();
            (ty.is_integer()
                || matches!(
                    ty,
                    DataType::Boolean
                        | DataType::Timestamp(..)
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Time32(_)
                        | DataType::Time64(_)
                        | DataType::Utf8
                        | DataType::Utf8View
                        | DataType::LargeUtf8
                        | DataType::Binary
                        | DataType::BinaryView
                        | DataType::LargeBinary
                ))
            .then_some((column, key.options))
        })
        .collect()
}

/// A global Top-K, possibly the merge of local Top-K heaps. Never gather
/// below a merge: that would read up to K payloads per partition.
pub(crate) fn optimize(plan: &Plan) -> Result<Option<Plan>> {
    let merge = plan.downcast_ref::<SortPreservingMergeExec>();
    let mut local = merge.map_or(plan, SortPreservingMergeExec::input);
    let mut projections = Vec::new();
    if merge.is_some() {
        while let Some(projection) = local.downcast_ref::<ProjectionExec>() {
            projections.push((local, projection));
            local = projection.input();
        }
    }
    let Some(sort) = local.downcast_ref::<SortExec>() else {
        return Ok(None);
    };
    let Some(fetch) = sort.fetch().filter(|&k| k != 0) else {
        return Ok(None);
    };
    if plan.output_partitioning().partition_count() != 1
        || merge.is_some_and(|m| m.fetch() != Some(fetch))
    {
        return Ok(None);
    }
    let Some(mut scan) = Scan::find(sort.input()) else {
        return Ok(None);
    };
    let Some(sort_columns) = physical_order(&scan, sort.expr()) else {
        return Ok(None);
    };
    // A projection can sit on either side of the local sort. Resolve
    // both orderings to original file columns before comparing them,
    // then restore the merge's column order and aliases in the gather.
    for (_, projection) in projections.iter().rev() {
        let Some(columns) = project(&scan.columns, projection) else {
            return Ok(None);
        };
        scan.columns = columns;
    }
    if let Some(merge) = merge
        && physical_order(&scan, merge.expr()).as_ref() != Some(&sort_columns)
    {
        return Ok(None);
    }
    let (key, options) = sort_columns[0];
    let id = sort
        .dynamic_expressions_produced()
        .first()
        .and_then(|expr| expr.expression_id());
    let source = scan.source.clone().with_topk_order(key, options, id);
    let mut config = scan.config.clone();
    if !config.preserves_file_order() {
        // Shared queues call FileSource::reorder_files across all groups.
        // Fixed queues use the order in each group instead.
        for group in &mut config.file_groups {
            if group.len() > 1 {
                let old = std::mem::take(group);
                let stats = old.file_statistics(None).cloned();
                *group = FileGroup::new(source.reorder_files(old.into_inner()));
                if let Some(stats) = stats {
                    *group = std::mem::take(group).with_statistics(Arc::new(stats));
                }
            }
        }
    }
    if fetch <= MAX_FETCH
        && let Some(projection) = Projection::new(&scan, &sort_columns)
        && let Some(gather) =
            late_materialize(plan, &scan, sort, fetch, projection, &config, &source)?
    {
        return Ok(Some(gather));
    }

    // File scheduling and live thresholds also help a narrow Top-K.
    config.file_source = Arc::new(source);
    let input = scan.rebuild(config, false)?;
    let replace = |node: &Plan, child: Plan| {
        Arc::clone(node).replace_children(
            vec![child],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    };
    let mut sorted = replace(local, input)?;
    for (projection, _) in projections.into_iter().rev() {
        sorted = replace(projection, sorted)?;
    }
    Ok(Some(if merge.is_some() {
        replace(plan, sorted)?
    } else {
        sorted
    }))
}

fn file_addresses(config: &FileScanConfig) -> Option<(Vec<PartitionedFile>, HashMap<Path, u64>)> {
    let mut addresses = HashMap::new();
    let mut files: Vec<PartitionedFile> = Vec::new();
    for file in config.file_groups.iter().flat_map(FileGroup::iter) {
        if let Some(&ordinal) = addresses.get(file.path()) {
            if files.get(usize::try_from(ordinal).ok()?)?.object_meta != file.object_meta {
                return None;
            }
        } else {
            addresses.insert(file.path().clone(), u64::try_from(files.len()).ok()?);
            files.push(file.clone());
        }
    }
    Some((files, addresses))
}

fn late_materialize(
    plan: &Plan,
    scan: &Scan<'_>,
    sort: &SortExec,
    fetch: usize,
    projection: Projection,
    config: &FileScanConfig,
    source: &VortexSource,
) -> Result<Option<Plan>> {
    let Some((files, addresses)) = file_addresses(config) else {
        return Ok(None);
    };
    let Some(source) = source
        .clone()
        .with_row_addresses(&projection.keys, addresses)
    else {
        return Ok(None);
    };
    let filter = Arc::new(DynamicFilterPhysicalExpr::new(
        projection
            .ordering
            .iter()
            .map(|key| Arc::clone(&key.expr))
            .collect(),
        lit(true),
    ));
    let source = source.rebind_topk_filter(&filter)?;
    let mut narrow = config.clone();
    narrow.file_source = Arc::new(source);
    // The payload template retains the reader and cache handles, but
    // none of the first pass's byte ranges or advertised ordering.
    let groups = std::mem::take(&mut narrow.file_groups);
    let partitions = groups.len();
    let mut config = narrow.clone();
    config.output_ordering.clear();
    narrow.file_groups = groups;
    let input = scan.rebuild(narrow, true)?;
    let sort = SortExec::new(projection.ordering.clone(), input)
        .with_preserve_partitioning(sort.preserve_partitioning())
        .with_fetch(Some(fetch))
        .with_dynamic_filter_expr(filter)?;
    let mut input: Plan = Arc::new(sort);
    if plan.is::<SortPreservingMergeExec>() {
        input = Arc::new(
            SortPreservingMergeExec::new(projection.ordering, input).with_fetch(Some(fetch)),
        );
    }

    let Some(guard) = scan.cayenne.scan_guard.clone() else {
        return Ok(None);
    };
    let payload = Payload {
        config,
        files,
        partitions,
        guard,
        deadline: scan.cayenne.read_deadline.clone(),
        name: scan.cayenne.table_name.clone(),
        columns: projection.payload,
        output: projection.output,
        fetch,
    };
    Ok(Some(Arc::new(CayenneTopKLateMaterializeExec {
        input,
        payload: Arc::new(payload),
        // A merge may stream its output, but the gather needs the complete
        // set of winners before it can issue one selection per file.
        properties: Arc::new(
            plan.properties()
                .as_ref()
                .clone()
                .with_emission_type(EmissionType::Final),
        ),
        metrics: ExecutionPlanMetricsSet::new(),
    })))
}

/// No state here is discovered from the catalog at execution time.
struct Payload {
    config: FileScanConfig,
    files: Vec<PartitionedFile>,
    partitions: usize,
    guard: Arc<SnapshotScanRef>,
    deadline: Option<ReadDeadline>,
    name: Option<Arc<str>>,
    columns: Vec<usize>,
    output: Vec<Output>,
    fetch: usize,
}

#[derive(Clone)]
pub(crate) struct CayenneTopKLateMaterializeExec {
    input: Plan,
    payload: Arc<Payload>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for CayenneTopKLateMaterializeExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(self.name()).finish_non_exhaustive()
    }
}

impl DisplayAs for CayenneTopKLateMaterializeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: fetch={}, payload=[",
            self.name(),
            self.payload.fetch
        )?;
        for (i, &column) in self.payload.columns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(
                f,
                "{}",
                self.payload.config.file_schema().field(column).name()
            )?;
        }
        write!(f, "]")
    }
}

impl ExecutionPlan for CayenneTopKLateMaterializeExec {
    fn name(&self) -> &'static str {
        "CayenneTopKLateMaterializeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Plan> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn input_distribution_requirements(
        &self,
    ) -> datafusion::physical_plan::InputDistributionRequirements {
        datafusion::physical_plan::InputDistributionRequirements::new(vec![
            datafusion_physical_expr::Distribution::SinglePartition,
        ])
    }

    fn required_input_ordering(
        &self,
    ) -> Vec<Option<datafusion_physical_expr::OrderingRequirements>> {
        vec![self.input.output_ordering().cloned().map(Into::into)]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Plan>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Plan> {
        let [input]: [Plan; 1] = children
            .try_into()
            .map_err(|_| exec_datafusion_err!("Cayenne Top-K requires exactly one sorted input"))?;
        if input.schema() != self.input.schema()
            || input.output_partitioning().partition_count() != 1
            || input.output_ordering() != self.input.output_ordering()
        {
            return exec_err!("Cayenne Top-K input no longer matches its snapshot and ordering");
        }
        Ok(Arc::new(Self {
            input,
            payload: Arc::clone(&self.payload),
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        StatisticsContext::new().compute(self, &StatisticsArgs::new().with_partition(partition))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let [input] = inputs else {
            return exec_err!("Cayenne Top-K requires one input's statistics");
        };
        let mut stats = Statistics::new_unknown(&self.schema());
        stats.num_rows = input.num_rows;
        for (stat, column) in stats.column_statistics.iter_mut().zip(&self.payload.output) {
            if let Output::Key(i) = column
                && let Some(source) = input.column_statistics.get(*i)
            {
                stat.clone_from(source);
            }
        }
        Ok(Arc::new(stats))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!("Cayenne Top-K requires a single output partition");
        }
        let byte_counter = self.payload.byte_counter(&self.input)?;
        let stream = self.input.execute(partition, Arc::clone(&context))?;
        let payload = Arc::clone(&self.payload);
        let schema = self.schema();
        let rows = MetricBuilder::new(&self.metrics).output_rows(partition);
        let decoded = MetricBuilder::new(&self.metrics).counter("payload_rows", partition);
        let files = MetricBuilder::new(&self.metrics).counter("payload_files", partition);
        let output = stream::once(async move {
            let reservation = MemoryConsumer::new("CayenneTopKLateMaterializeExec")
                .register(context.memory_pool());
            let winners = read_bounded(stream, payload.fetch, &reservation).await?;
            if winners.is_empty() {
                return Ok::<_, datafusion_common::DataFusionError>(stream::empty().boxed());
            }
            let lookup = Arc::clone(&payload);
            let (winners, scan, requested, reservation) = on_cpu(move || {
                let mut positions = BTreeMap::<u64, roaring::RoaringTreemap>::new();
                let mut requested = Locations::new();
                for batch in &winners {
                    // Physical addresses and the interleave map are held
                    // across the payload read and output construction.
                    reservation.try_grow(
                        batch.num_rows() * (size_of::<Address>() + 4 * size_of::<usize>()),
                    )?;
                    for (file, row) in addresses(batch)? {
                        positions.entry(file).or_default().insert(row);
                        requested.insert((file, row), None);
                    }
                }
                files.add(positions.len());
                let scan = lookup.scan_plan(positions, decoded, byte_counter)?;
                Ok((winners, scan, requested, reservation))
            })
            .await?;
            let batch_size = context.session_config().batch_size().max(1);
            let scan = execute_stream(scan, context)?;
            let batches = read_bounded(scan, requested.len(), &reservation).await?;
            let gathered = on_cpu(move || Gathered::new(batches, requested, reservation)).await?;
            let gathered = Arc::new(gathered);
            // Keep the merge's batch boundaries. Concatenating a whole
            // LIMIT can overflow 32-bit string offsets even when every
            // individual output batch fits.
            let winners = winners.into_iter().flat_map(move |batch| {
                (0..batch.num_rows())
                    .step_by(batch_size)
                    .map(move |start| batch.slice(start, batch_size.min(batch.num_rows() - start)))
            });
            Ok(stream::iter(winners)
                .then(move |batch| {
                    let payload = Arc::clone(&payload);
                    let schema = Arc::clone(&schema);
                    let gathered = Arc::clone(&gathered);
                    let rows = rows.clone();
                    on_cpu(move || {
                        let result = gathered.stitch(&payload, schema, &batch)?;
                        rows.add(result.num_rows());
                        Ok(result)
                    })
                })
                .boxed())
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            output,
        )))
    }
}

/// A bounded number of rows can still contain a large amount of string data.
/// Keep the Arrow copy and address indexing off the async query worker.
async fn on_cpu<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    let (send, receive) = tokio::sync::oneshot::channel();
    rayon::spawn(move || {
        if !send.is_closed() {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work))
                .unwrap_or_else(|_| exec_err!("Cayenne Top-K worker panicked"));
            let _ = send.send(result);
        }
    });
    receive
        .await
        .map_err(|e| exec_datafusion_err!("Cayenne Top-K worker stopped: {e}"))?
}

/// Only buffer the globally bounded result and its selected payload. Refuse
/// unexpected rows before retaining them, including a failed selection.
async fn read_bounded(
    mut input: SendableRecordBatchStream,
    mut remaining: usize,
    reservation: &MemoryReservation,
) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(batch) = input.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        remaining = remaining
            .checked_sub(batch.num_rows())
            .ok_or_else(|| exec_datafusion_err!("Cayenne Top-K read more rows than requested"))?;
        reservation.try_grow(batch.get_array_memory_size())?;
        batches.push(batch);
    }
    Ok(batches)
}

type Address = (u64, u64);

fn addresses(batch: &RecordBatch) -> Result<impl Iterator<Item = Address> + '_> {
    fn values(array: &ArrayRef) -> Result<&[u64]> {
        let Some(ids) = array.as_any().downcast_ref::<UInt64Array>() else {
            return exec_err!("Invalid Cayenne Top-K row address type");
        };
        if ids.null_count() != 0 {
            return exec_err!("Unexpected null Cayenne Top-K row address");
        }
        Ok(ids.values())
    }
    let [.., files, rows] = batch.columns() else {
        return exec_err!("Missing Cayenne Top-K row addresses");
    };
    Ok(values(files)?
        .iter()
        .copied()
        .zip(values(rows)?.iter().copied()))
}

impl Payload {
    /// A later optimizer may wrap the leaf (e.g. for byte accounting). A
    /// different scan, even one with an identical schema, cannot supply ids.
    fn byte_counter(&self, mut input: &Plan) -> Result<Option<Plan>> {
        let source = self
            .config
            .file_source
            .downcast_ref::<VortexSource>()
            .ok_or_else(|| exec_datafusion_err!("Missing Cayenne Top-K file source"))?;
        let mut counter = None;
        loop {
            if let Some(scan) = input.downcast_ref::<DataSourceExec>() {
                if scan
                    .downcast_to_file_source::<VortexSource>()
                    .is_some_and(|(_, s)| s.shares_row_addresses(source))
                {
                    return Ok(counter);
                }
                break;
            }
            if input.is::<BytesProcessedExec>() {
                counter = Some(Arc::clone(input));
            }
            let children = input.children();
            let [child] = children.as_slice() else {
                break;
            };
            input = child;
        }
        exec_err!("Cayenne Top-K input no longer matches its snapshot")
    }

    fn scan_plan(
        &self,
        positions: BTreeMap<u64, roaring::RoaringTreemap>,
        decoded: datafusion::physical_plan::metrics::Count,
        byte_counter: Option<Plan>,
    ) -> Result<Plan> {
        let mut files = Vec::with_capacity(positions.len());
        for (id, rows) in positions {
            let mut file = usize::try_from(id)
                .ok()
                .and_then(|index| self.files.get(index))
                .cloned()
                .ok_or_else(|| exec_datafusion_err!("Unknown Cayenne Top-K file ordinal {id}"))?;
            // The first pass may have read many byte ranges of this file.
            // These physical indices, including the effects of all deletes,
            // cover the entire file in a single selection.
            file.range = None;
            file.extensions.insert(
                VortexAccessPlan::default().with_selection(Selection::IncludeRoaring(rows)),
            );
            files.push(file);
        }
        let mut config = self.config.clone();
        let source = config
            .file_source
            .downcast_ref::<VortexSource>()
            .and_then(|source| source.row_address_gather(&self.columns, decoded))
            .ok_or_else(|| exec_datafusion_err!("Missing Cayenne Top-K payload projection"))?;
        config.file_source = Arc::new(source);
        // Reuse the planned scan parallelism for winners spread across
        // many files. Each immutable file still has just one selection.
        let partitions = self.partitions.min(files.len()).max(1);
        config.file_groups = FileGroup::new(files).split_files(partitions);
        let mut leaf: Plan = DataSourceExec::from_data_source(config);
        if let Some(counter) = byte_counter {
            leaf = counter.replace_children(
                vec![leaf],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
        }
        let mut scan = CayenneAccelerationExec::with_guard(leaf, Arc::clone(&self.guard))
            .with_read_deadline(self.deadline.clone());
        scan.table_name.clone_from(&self.name);
        Ok(Arc::new(scan))
    }
}

/// Each address starts out unfilled and is assigned a (batch, row) exactly
/// once before any result is emitted, even if a parent only reads one batch.
type Locations = HashMap<Address, Option<(usize, usize)>>;

struct Gathered {
    batches: Vec<RecordBatch>,
    locations: Locations,
    reservation: MemoryReservation,
}

impl Gathered {
    /// Vortex may deliver splits out of order. Index the physical rows once
    /// and require one result per distinct requested address.
    fn new(
        batches: Vec<RecordBatch>,
        mut locations: Locations,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        let mut received = 0;
        for (batch_index, batch) in batches.iter().enumerate() {
            for (row, address) in addresses(batch)?.enumerate() {
                let Some(slot) = locations.get_mut(&address) else {
                    return exec_err!("Unexpected Cayenne Top-K payload address {address:?}");
                };
                if slot.replace((batch_index, row)).is_some() {
                    return exec_err!("Duplicate Cayenne Top-K payload address {address:?}");
                }
                received += 1;
            }
        }
        if locations.len() != received {
            return exec_err!(
                "Cayenne Top-K expected {} payload rows, got {received}",
                locations.len()
            );
        }
        Ok(Self {
            batches,
            locations,
            reservation,
        })
    }

    /// Replay the merge's order, including repeated addresses. The output
    /// reservation lasts through construction of just this batch.
    fn stitch(
        &self,
        projection: &Payload,
        schema: SchemaRef,
        winners: &RecordBatch,
    ) -> Result<RecordBatch> {
        let indices = addresses(winners)?
            .map(|address| {
                self.locations
                    .get(&address)
                    .copied()
                    .flatten()
                    .ok_or_else(|| {
                        exec_datafusion_err!("Missing Cayenne Top-K payload address {address:?}")
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let reservation = self.reservation.new_empty();
        let mut payload = Vec::with_capacity(projection.columns.len());
        for index in 0..projection.columns.len() {
            let arrays = self
                .batches
                .iter()
                .map(|batch| batch.column(index).as_ref())
                .collect::<Vec<_>>();
            let before = reservation.size();
            reservation.try_grow(interleave_bytes(&arrays, &indices)?)?;
            let values = interleave(&arrays, &indices)?;
            // Arrow retains the original data buffers of byte views. They
            // are already charged to the payload batches in read_bounded.
            let shared = match values.data_type() {
                DataType::Utf8View => values.as_string_view().data_buffers(),
                DataType::BinaryView => values.as_binary_view().data_buffers(),
                _ => &[],
            };
            let copied = shared
                .iter()
                .fold(values.get_array_memory_size(), |n, buffer| {
                    n.saturating_sub(buffer.capacity())
                });
            reservation.try_resize(before.saturating_add(copied))?;
            payload.push(values);
        }
        let columns = projection
            .output
            .iter()
            .map(|column| match *column {
                Output::Key(index) => Arc::clone(winners.column(index)),
                Output::Payload(index) => Arc::clone(&payload[index]),
            })
            .collect();
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

fn fixed_width(ty: &DataType) -> Option<usize> {
    match ty {
        DataType::Null => Some(0),
        DataType::Boolean => Some(1),
        DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
        _ => ty.primitive_width(),
    }
}

/// Reserve the bytes copied for each occurrence of a payload.
/// View arrays keep their input buffers and only copy descriptors.
fn interleave_bytes(arrays: &[&dyn Array], indices: &[(usize, usize)]) -> Result<usize> {
    let mut bytes = indices.len().div_ceil(8);
    for &(batch, row) in indices {
        let array = arrays[batch];
        let width = match array.data_type() {
            DataType::Utf8 => 4 + array.as_string::<i32>().value(row).len(),
            DataType::Binary => 4 + array.as_binary::<i32>().value(row).len(),
            DataType::LargeUtf8 => 8 + array.as_string::<i64>().value(row).len(),
            DataType::LargeBinary => 8 + array.as_binary::<i64>().value(row).len(),
            DataType::Utf8View | DataType::BinaryView => 16,
            ty => fixed_width(ty).ok_or_else(|| {
                exec_datafusion_err!("Unsupported Cayenne Top-K payload type {ty}")
            })?,
        };
        bytes = bytes.saturating_add(width);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::array::{Int64Array, StringArray};
    use arrow_schema::{Field, Schema};
    use datafusion::physical_plan::metrics::Count;
    use datafusion_common::DataFusionError;
    use datafusion_datasource::TableSchema;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use parking_lot::Mutex;
    use vortex::{VortexSessionDefault, session::VortexSession};

    use super::*;
    use crate::dataset_storage::QueryReadError;
    use crate::provider::scan::SnapshotScanRefs;

    fn payload() -> Payload {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
        ]));
        let files = vec![
            PartitionedFile::new_with_range("a.vortex".into(), 128, 0, 64),
            PartitionedFile::new("b.vortex", 128),
        ];
        let source = VortexSource::new(TableSchema::from(schema), VortexSession::default())
            .with_row_addresses(
                &[0],
                HashMap::from([(files[0].path().clone(), 0), (files[1].path().clone(), 1)]),
            )
            .expect("addressable scan");
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .build();
        let guard = SnapshotScanRef::new(
            Arc::new(Mutex::new(SnapshotScanRefs::default())),
            vec!["snap".into()],
        );
        Payload {
            config,
            files,
            partitions: 2,
            guard,
            deadline: None,
            name: None,
            columns: vec![1],
            output: vec![Output::Key(0), Output::Payload(0)],
            fetch: 3,
        }
    }

    #[test]
    fn topk_only_combines_ranges_of_the_same_immutable_object() {
        let payload = payload();
        let addresses = |version| {
            let mut tail = PartitionedFile::new_with_range("a.vortex".into(), 128, 64, 128);
            tail.object_meta.version = version;
            let mut config = payload.config.clone();
            config.file_groups = vec![
                FileGroup::new(payload.files.clone()),
                FileGroup::new(vec![tail]),
            ];
            file_addresses(&config)
        };
        let (files, ordinals) = addresses(None).expect("two ranges from the same object");
        assert_eq!(files.len(), 2);
        assert_eq!(ordinals.get(payload.files[0].path()), Some(&0));
        assert_eq!(ordinals.get(payload.files[1].path()), Some(&1));
        assert!(addresses(Some("another-version".into())).is_none());
    }

    #[test]
    fn topk_payload_keeps_one_selection_per_file_within_scan_parallelism() -> Result<()> {
        let mut payload = payload();
        for partitions in [1, 2, 4] {
            payload.partitions = partitions;
            let scan = payload.scan_plan(
                BTreeMap::from([
                    (0, [5u64, 7].into_iter().collect()),
                    (1, [19u64].into_iter().collect()),
                ]),
                Count::default(),
                None,
            )?;
            assert_eq!(
                scan.output_partitioning().partition_count(),
                partitions.min(2)
            );
            let (config, _) = scan.children()[0]
                .downcast_ref::<DataSourceExec>()
                .and_then(DataSourceExec::downcast_to_file_source::<VortexSource>)
                .expect("payload file scan");
            let files = config
                .file_groups
                .iter()
                .flat_map(FileGroup::iter)
                .map(|file| {
                    assert!(file.range.is_none());
                    let Some(Selection::IncludeRoaring(rows)) = file
                        .extensions
                        .get::<VortexAccessPlan>()
                        .and_then(VortexAccessPlan::selection)
                    else {
                        panic!("missing physical selection");
                    };
                    (file.path().as_ref(), rows.iter().collect::<Vec<_>>())
                })
                .collect::<Vec<_>>();
            assert_eq!(files, [("a.vortex", vec![5, 7]), ("b.vortex", vec![19])]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn topk_payload_pin_and_replica_deadline() -> Result<()> {
        let mut payload = payload();
        let refs = Arc::clone(&payload.guard.refs);
        payload.deadline = Some(ReadDeadline::new(Duration::ZERO, "logs".into()));
        let scan = payload.scan_plan(
            BTreeMap::from([(0, [1u64].into_iter().collect())]),
            Count::default(),
            None,
        )?;
        let mut stream = execute_stream(scan, Arc::new(TaskContext::default()))?;
        drop(payload);
        assert_eq!(refs.lock().pins().count(), 1);
        let error = stream
            .try_next()
            .await
            .expect_err("expired read must stop before opening a file");
        let DataFusionError::External(source) = error else {
            panic!("unexpected error: {error}")
        };
        assert!(
            matches!(source.downcast_ref::<QueryReadError>(), Some(QueryReadError::OutlivedFiles { dataset, .. }) if dataset == "logs")
        );
        drop(stream);
        assert_eq!(refs.lock().pins().count(), 0);
        Ok(())
    }

    /// A view is a new descriptor pointing into an already reserved buffer.
    #[test]
    fn topk_gather_reserves_shared_view_buffers_once() -> Result<()> {
        use arrow::array::StringViewArray;
        use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryPool};

        let body = Arc::new(StringViewArray::from_iter_values(["x".repeat(1024 * 1024)]));
        let value = RecordBatch::try_from_iter([
            ("body", Arc::clone(&body) as ArrayRef),
            ("file", Arc::new(UInt64Array::from(vec![0])) as ArrayRef),
            ("row", Arc::new(UInt64Array::from(vec![0])) as ArrayRef),
        ])?;
        let retained = value.get_array_memory_size();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(retained + 4096));
        let reservation = MemoryConsumer::new("test").register(&pool);
        reservation.try_grow(retained)?;
        let gathered = Gathered::new(vec![value], Locations::from([((0, 0), None)]), reservation)?;
        let winners = RecordBatch::try_from_iter([
            ("ts", Arc::new(Int64Array::from(vec![9])) as ArrayRef),
            ("file", Arc::new(UInt64Array::from(vec![0])) as ArrayRef),
            ("row", Arc::new(UInt64Array::from(vec![0])) as ArrayRef),
        ])?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("body", DataType::Utf8View, false),
        ]));
        let output = gathered.stitch(&payload(), schema, &winners)?;
        let view = output.column(1).as_string_view();
        assert_eq!(view.value(0), body.value(0));
        assert_eq!(
            view.data_buffers()[0].as_ptr(),
            body.data_buffers()[0].as_ptr()
        );
        drop(gathered);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Ten thousand references to one 216 kB value would require over
    /// 2 GiB of offsets and data. Reject that copy before Arrow constructs
    /// it, even though the original value fits in the query pool.
    #[test]
    fn topk_repeated_payload_charged_before_interleave() -> Result<()> {
        use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryPool};

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 * 1024 * 1024));
        let reservation = MemoryConsumer::new("test").register(&pool);
        let value = RecordBatch::try_from_iter([
            (
                "body",
                Arc::new(StringArray::from(vec!["x".repeat(216_000)])) as ArrayRef,
            ),
            ("file", Arc::new(UInt64Array::from(vec![0])) as ArrayRef),
            ("row", Arc::new(UInt64Array::from(vec![0])) as ArrayRef),
        ])?;
        reservation.try_grow(value.get_array_memory_size())?;
        let gathered = Gathered::new(vec![value], Locations::from([((0, 0), None)]), reservation)?;
        let winners = RecordBatch::try_from_iter([
            (
                "ts",
                Arc::new(Int64Array::from(vec![1; 10_000])) as ArrayRef,
            ),
            (
                "file",
                Arc::new(UInt64Array::from(vec![0; 10_000])) as ArrayRef,
            ),
            (
                "row",
                Arc::new(UInt64Array::from(vec![0; 10_000])) as ArrayRef,
            ),
        ])?;
        let payload = payload();
        let result = gathered.stitch(&payload, Arc::clone(payload.config.file_schema()), &winners);
        assert!(matches!(
            result,
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        drop(gathered);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// A repeated address is distinct from equal values at separate offsets.
    /// A payload scan may return the two files in either order, once each.
    #[test]
    fn topk_gather_replays_duplicate_addresses_and_rejects_mismatches() -> Result<()> {
        let payload = payload();
        let reservation =
            MemoryConsumer::new("test").register(TaskContext::default().memory_pool());
        let large = u64::from(u32::MAX) + 15;
        let winners = RecordBatch::try_from_iter([
            ("ts", Arc::new(Int64Array::from(vec![8, 7, 7])) as ArrayRef),
            (
                "file",
                Arc::new(UInt64Array::from(vec![1, 0, 0])) as ArrayRef,
            ),
            (
                "row",
                Arc::new(UInt64Array::from(vec![1, large, large])) as ArrayRef,
            ),
        ])?;
        let batch = |file: u64, row: u64, body: Option<&str>| {
            RecordBatch::try_from_iter([
                ("body", Arc::new(StringArray::from(vec![body])) as ArrayRef),
                ("file", Arc::new(UInt64Array::from(vec![file])) as ArrayRef),
                ("row", Arc::new(UInt64Array::from(vec![row])) as ArrayRef),
            ])
        };
        let first = batch(0, large, Some("A"))?;
        let second = batch(1, 1, None)?;
        // A consumer may stop after the first batch. The first address
        // matches, but the next batch contains an unrequested position.
        let wrong = vec![second.clone(), batch(0, large + 1, Some("B"))?];
        let requested = addresses(&winners)?
            .map(|address| (address, None))
            .collect::<Locations>();
        let invalid = Gathered::new(wrong, requested.clone(), reservation.new_empty());
        assert!(
            matches!(invalid, Err(DataFusionError::Execution(reason)) if reason.contains("Unexpected Cayenne Top-K payload address"))
        );
        let stitch = |batches: &[RecordBatch]| {
            Gathered::new(batches.to_vec(), requested.clone(), reservation.new_empty())?.stitch(
                &payload,
                Arc::clone(payload.config.file_schema()),
                &winners,
            )
        };
        let result = stitch(&[first.clone(), second])?;
        assert_eq!(result.column(0), winners.column(0));
        assert_eq!(
            result.column(1).as_ref(),
            &StringArray::from(vec![None, Some("A"), Some("A")]) as &dyn Array
        );
        for (input, expected) in [
            (vec![first.clone()], "expected 2 payload rows, got 1"),
            (
                vec![first.clone(), first.clone()],
                "Duplicate Cayenne Top-K payload address",
            ),
            (
                vec![first, batch(1, 2, None)?],
                "Unexpected Cayenne Top-K payload address",
            ),
        ] {
            assert!(
                matches!(stitch(&input), Err(DataFusionError::Execution(reason)) if reason.contains(expected))
            );
        }
        Ok(())
    }
}
