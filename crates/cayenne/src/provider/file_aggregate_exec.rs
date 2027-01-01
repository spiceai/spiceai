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

//! A partial aggregate that answers whole data files from the per-file
//! aggregate cache (see [`super::file_aggregate_cache`]).
//!
//! [`CayenneFileAggregateExec`] wraps a partial `AggregateExec` over a Cayenne
//! scan. The first partition to start decides, from the table's admission
//! state alone, whether the run consults the cache at all: only from the
//! second run of the plan's shape, or its first for small states or an
//! admitted window count, and only until one of the shape's files held a state too
//! large to keep (see [`super::file_aggregate_cache`]). A run
//! that does not consult it executes the wrapped aggregate directly, as if it
//! were not wrapped, so a one-off query of any other shape pays
//! neither the file split below nor a wait for it.
//!
//! A run that consults the cache has the first partition read the plan
//! beneath the aggregate once more and split the scan's data files three
//! ways:
//!
//! * Files with a cached state for this plan shape: their states are emitted
//!   as they are.
//! * Files without one: each is aggregated by a copy of the plan that scans
//!   only that file (one partition per byte range the scan had split it
//!   into), and its state is kept once every range has finished.
//! * Every other file, and the table's in-memory rows: read by a copy of the
//!   plan whose scan lists only those files.
//!
//! Each output partition runs its share of the ordinary scan, then takes
//! cached states and per-file work from one queue shared by every partition,
//! so the work spreads over the partitions however it is split. The final
//! aggregate above merges the states as it merges any partial states. A plan
//! the run does not recognize, and a run that finds nothing to take from or
//! put into the cache, execute the wrapped aggregate unchanged.

use std::cell::LazyCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::logical_expr::{Operator, Volatility};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, GroupClusteringMode};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream, StatisticsArgs,
    StatisticsContext,
};
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result, Statistics};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal};
use datafusion_physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion_physical_expr::utils::{collect_columns, split_conjunction};
use datafusion_physical_expr::{PhysicalExpr, PhysicalExprRef, ScalarFunctionExpr};
use futures::future::BoxFuture;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use object_store::path::Path;
use parking_lot::Mutex;
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use runtime_datafusion::extension::bytes_processed::BytesProcessedExec;
use tokio::sync::OnceCell;
use vortex::layout::scan::split_by::DEFAULT_MAX_SPLIT_ROWS;
use vortex_datafusion::{ScanConcurrency, VortexAccessPlan, VortexSource};
use vortex_scan::selection::Selection;

use super::delta_encoding::text_data_block_bytes;
use super::file_aggregate_cache::{
    FileAggregateCache, Fill, Lookup, Part, Reducer, RowCount, ShapeKey, Tracked, Unprovable,
    file_name,
};
use super::predicate_cache::is_deterministic;
use super::runtime_restricted_scan::RuntimeRestrictedScanExec;
use super::scan::{CayenneAccelerationExec, INITIAL_BATCH_ESTIMATE_BYTES};
use crate::json_shred::reads_memory;

/// Aggregate functions whose partial states the final aggregate merges the
/// same way however the input rows were split, by name. Only an immutable
/// implementation is accepted under these names (see [`aggregate_parts`]'s check
/// of the function's volatility), so a user-defined aggregate registered under
/// one of them is not cached unless it declares itself immutable. Floating-point
/// sums (`sum`, `avg`, `stddev`, `var` over floats) round differently with the
/// order their states are merged in; that order already varies with how the
/// scan is partitioned and which partition finishes first, and the cache's
/// order is one more such order, so it adds no new class of difference.
const MERGEABLE_AGGREGATES: &[&str] = &[
    "count",
    "sum",
    "min",
    "max",
    "avg",
    "approx_distinct",
    "approx_median",
    "approx_percentile_cont",
    "approx_percentile_cont_with_weight",
    "stddev",
    "stddev_pop",
    "var",
    "var_pop",
    "bool_and",
    "bool_or",
];

/// Aggregate functions whose `WITHIN GROUP (ORDER BY …)` only names the value
/// they summarize, which their state does not need in order.
const WITHIN_GROUP_AGGREGATES: &[&str] = &[
    "approx_percentile_cont",
    "approx_percentile_cont_with_weight",
];

/// Aggregate functions among [`MERGEABLE_AGGREGATES`] whose state is a digest or
/// a sketch of its input rather than a few values.
const SKETCH_AGGREGATES: &[&str] = &[
    "approx_distinct",
    "approx_median",
    "approx_percentile_cont",
    "approx_percentile_cont_with_weight",
];

/// Functions that group rows by time bucket: a data file spans few buckets,
/// unless they are short.
const TIME_BUCKET_FUNCTIONS: &[&str] = &["date_trunc", "date_bin"];

/// Files whose footers a run reads at once to prove its filter on them, when
/// the statistics they were listed with do not decide it.
const PROOF_CONCURRENCY: usize = 16;

/// Splits of one file range that a filtered aggregate has in flight at once when it
/// reads what the cache does not hold from a remote store. It waits for the store,
/// not for cores: with 8, body searches over new files at S3 Standard latency still
/// queue behind each other's reads, and each split more is charged to query memory.
const SPLITS_IN_FLIGHT: usize = 16;

/// The part of the free query memory up to which a run raises its splits in flight.
/// Runs that start together see the same free memory, so eight of them raise theirs
/// up to a quarter of it.
const SPLITS_IN_FLIGHT_POOL_SHARE: usize = 32;

/// `plan` wrapped so it may answer data files from the per-file aggregate
/// cache, when `plan` is a partial aggregate over a Cayenne scan whose shape
/// the cache can key. `None` otherwise.
pub(crate) fn wrap_partial_aggregate(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<Arc<dyn ExecutionPlan>> {
    let admission = Admission::of(&match_plan(plan)?)?;
    Some(Arc::new(CayenneFileAggregateExec::new(
        Arc::clone(plan),
        Some(admission),
    )))
}

/// See the module documentation.
pub(crate) struct CayenneFileAggregateExec {
    /// The partial `AggregateExec`.
    input: Arc<dyn ExecutionPlan>,
    /// The table's cache and the shape this plan is admitted and cached
    /// under; `None` when the plan can no longer be keyed (a rewrite replaced
    /// its child), so every run executes the aggregate directly.
    admission: Option<Admission>,
    /// The shape, as its table tracks it, this execution's files are cached
    /// under when it consults the cache, decided once by the first partition
    /// to start, without waiting on anything.
    consult: Arc<OnceLock<Option<Tracked>>>,
    /// How a consulting execution runs, decided by the first partition to
    /// start.
    run: Arc<OnceCell<Run>>,
}

/// What decides whether a run consults the cache, known when the plan is
/// built.
struct Admission {
    cache: Arc<FileAggregateCache>,
    /// The plan's shape: its canonical form and the conjuncts of its scan's
    /// filter that are not ranges. A file is cached only when its statistics
    /// prove every range conjunct TRUE for all its rows, so its state is the
    /// aggregate of the rows the other conjuncts keep, whatever the range's
    /// bounds: a window whose bound moves on every run keeps one shape.
    shape: Arc<ShapeKey>,
    /// The range conjuncts of the scan's filter.
    ranges: Vec<PhysicalExprRef>,
    /// The Vortex scan of the table's data files.
    scan: Arc<dyn ExecutionPlan>,
}

impl Admission {
    /// `None` when a filter conjunct is not deterministic.
    fn of(matched: &Matched) -> Option<Self> {
        let conjuncts = filter_conjuncts(&matched.source);
        if !conjuncts.iter().all(is_deterministic) {
            return None;
        }
        let (ranges, fixed): (Vec<_>, Vec<_>) = conjuncts.into_iter().partition(is_range_conjunct);
        let row_count =
            matched
                .state
                .row_count
                .zip(matched.rows.as_ref())
                .map(|((column, total), rows)| RowCount {
                    rows: Arc::new(ShapeKey::new(Arc::clone(rows), fixed.clone())),
                    column,
                    total,
                });
        let window = matched
            .window_group
            .as_ref()
            .filter(|_| !ranges.is_empty())
            .and_then(|group| {
                super::file_aggregate_cache::window::Window::new(
                    matched.config.file_schema(),
                    match group {
                        WindowGroup::Total => None,
                        WindowGroup::By(name) => Some(name.as_str()),
                    },
                    &fixed,
                )
            });
        let mut shape = ShapeKey::new(Arc::clone(&matched.plan), fixed)
            .with_state(matched.state.small, row_count);
        shape.window = window;
        Some(Self {
            cache: Arc::clone(&matched.cache),
            shape: Arc::new(shape),
            ranges,
            scan: Arc::clone(&matched.scan),
        })
    }

    /// The shape this run's files are cached under when it consults the
    /// cache, for the partial aggregate `aggregate` (see
    /// [`FileAggregateCache::consult`]).
    fn consult(&self, aggregate: &Arc<dyn ExecutionPlan>) -> Option<Tracked> {
        self.cache.consult(
            &self.shape,
            &aggregate.schema(),
            || Reducer::of(aggregate),
            &self.ranges,
            |unprovable| {
                vortex_scan(&self.scan).is_some_and(|(config, _)| {
                    config
                        .file_groups
                        .iter()
                        .flat_map(FileGroup::iter)
                        .all(|split| {
                            unprovable.contains(
                                file_name(&split.object_meta.location),
                                split.object_meta.size,
                            )
                        })
                })
            },
        )
    }
}

impl CayenneFileAggregateExec {
    /// The wrapped partial aggregate.
    pub(super) fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    fn new(input: Arc<dyn ExecutionPlan>, admission: Option<Admission>) -> Self {
        Self {
            input,
            admission,
            consult: Arc::default(),
            run: Arc::default(),
        }
    }

    fn with_child(children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|_| {
            DataFusionError::Internal("CayenneFileAggregateExec needs one child".to_string())
        })?;
        let admission = match_plan(&input).and_then(|matched| Admission::of(&matched));
        Ok(Arc::new(Self::new(input, admission)))
    }
}

impl fmt::Debug for CayenneFileAggregateExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CayenneFileAggregateExec")
            .finish_non_exhaustive()
    }
}

impl DisplayAs for CayenneFileAggregateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CayenneFileAggregateExec")
    }
}

impl ExecutionPlan for CayenneFileAggregateExec {
    fn name(&self) -> &'static str {
        "CayenneFileAggregateExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        // The aggregate's expressions belong to the child, visited separately.
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Properties are read directly from the child in both replacement modes.
        Self::with_child(children)
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::with_child(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::with_child(children)
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let children = self.children().into_iter().cloned().collect();
        Self::with_child(children)
    }

    fn repartitioned(
        &self,
        _target_partitions: usize,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(tracked) = self
            .consult
            .get_or_init(|| {
                self.admission
                    .as_ref()
                    .and_then(|admission| admission.consult(&self.input))
            })
            .clone()
        else {
            return self.input.execute(partition, context);
        };
        let schema = self.schema();
        let input = Arc::clone(&self.input);
        let run = Arc::clone(&self.run);
        let stream = futures::stream::once(async move {
            let started = run
                .get_or_init(|| Run::start(Arc::clone(&input), Arc::clone(&context), tracked))
                .await;
            match started {
                Run::Unchanged => input.execute(partition, context),
                Run::Cached(cached) => Arc::clone(cached).execute(partition, context),
            }
        })
        .try_flatten()
        .boxed();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.input.metrics()
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        StatisticsContext::new().compute(self, &StatisticsArgs::new().with_partition(partition))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let [child_stats] = input_stats else {
            return Err(DataFusionError::Internal(
                "CayenneFileAggregateExec needs one child's statistics".to_string(),
            ));
        };
        Ok(Arc::clone(child_stats))
    }
}

/// How one execution runs.
enum Run {
    /// The wrapped aggregate, unchanged.
    Unchanged,
    /// Cached states, per-file fills and the ordinary scan of the rest.
    Cached(Arc<CachedRun>),
}

impl Run {
    async fn start(
        input: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        tracked: Tracked,
    ) -> Self {
        // Anything the cache cannot settle runs the aggregate unchanged, which
        // reports any real failure of the scan itself.
        match plan_cached_run(&input, &context, &tracked).await {
            Ok(Some(run)) => Self::Cached(Arc::new(run)),
            Ok(None) | Err(_) => Self::Unchanged,
        }
    }
}

/// One execution that uses the cache.
struct CachedRun {
    /// The wrapped aggregate over every file not taken from or put into the
    /// cache, and the in-memory rows; same partitions as the wrapped one.
    ordinary: Arc<dyn ExecutionPlan>,
    /// Cached states and per-file work, taken by whichever partition is free.
    queue: Mutex<VecDeque<Item>>,
}

enum Item {
    /// A file's cached state.
    Hit(Vec<RecordBatch>),
    /// One partition of the plan that aggregates one file to fill its entry.
    Fill {
        plan: Arc<dyn ExecutionPlan>,
        partition: usize,
        partitions: usize,
        fill: Arc<Fill>,
    },
}

impl CachedRun {
    fn execute(
        self: Arc<Self>,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.ordinary.schema();
        let ordinary = self.ordinary.execute(partition, Arc::clone(&context))?;
        let queued = QueueStream {
            run: self,
            context,
            current: Current::Idle,
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            ordinary.chain(queued),
        )))
    }
}

enum Current {
    Idle,
    Hit(VecDeque<RecordBatch>),
    Fill {
        stream: SendableRecordBatchStream,
        partitions: usize,
        fill: Arc<Fill>,
    },
}

/// Takes items from a run's queue until it is empty, emitting each one's
/// batches.
struct QueueStream {
    run: Arc<CachedRun>,
    context: Arc<TaskContext>,
    current: Current,
}

impl Stream for QueueStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match &mut this.current {
                Current::Idle => {
                    let next = this.run.queue.lock().pop_front();
                    match next {
                        None => return Poll::Ready(None),
                        Some(Item::Hit(batches)) => this.current = Current::Hit(batches.into()),
                        Some(Item::Fill {
                            plan,
                            partition,
                            partitions,
                            fill,
                        }) => match plan.execute(partition, Arc::clone(&this.context)) {
                            Ok(stream) => {
                                this.current = Current::Fill {
                                    stream,
                                    partitions,
                                    fill,
                                };
                            }
                            Err(error) => {
                                fill.abandon();
                                return Poll::Ready(Some(Err(error)));
                            }
                        },
                    }
                }
                Current::Hit(batches) => match batches.pop_front() {
                    Some(batch) => return Poll::Ready(Some(Ok(batch))),
                    None => this.current = Current::Idle,
                },
                Current::Fill {
                    stream,
                    partitions,
                    fill,
                } => match stream.poll_next_unpin(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Some(Ok(batch))) => {
                        fill.record(&batch);
                        return Poll::Ready(Some(Ok(batch)));
                    }
                    Poll::Ready(Some(Err(error))) => {
                        fill.abandon();
                        this.current = Current::Idle;
                        return Poll::Ready(Some(Err(error)));
                    }
                    Poll::Ready(None) => {
                        fill.partition_finished(*partitions);
                        this.current = Current::Idle;
                    }
                },
            }
        }
    }
}

enum WindowGroup {
    Total,
    By(String),
}

/// What a run needs from the plan beneath a partial aggregate it can cache.
struct Matched {
    /// Eligible COUNT(*) and its one group, or no group for a total.
    window_group: Option<WindowGroup>,
    cache: Arc<FileAggregateCache>,
    /// Whether the table's files are read over a network.
    remote_store: bool,
    /// The Vortex scan of the table's data files.
    scan: Arc<dyn ExecutionPlan>,
    config: FileScanConfig,
    source: VortexSource,
    /// The union inputs beside the file scan: the table's in-memory rows.
    memory: Vec<Arc<dyn ExecutionPlan>>,
    /// The canonical form of the aggregate and the plan down to the scan.
    plan: Arc<[Part]>,
    /// What the aggregate keeps of a file.
    state: StateForm,
    /// The canonical form of which of a file's rows reach the aggregate, less
    /// the scan's filter; `None` when a filter reads cast columns.
    rows: Option<Arc<[Part]>>,
}

/// What a partial aggregate's form says of one file's state.
struct StateForm {
    /// See [`ShapeKey::small`].
    small: bool,
    /// The column holding a count of rows, and whether it is a total (see
    /// [`RowCount`]).
    row_count: Option<(usize, bool)>,
}

/// The parts of `plan` a cached run rebuilds, when `plan` is a partial
/// aggregate over a Cayenne file scan whose shape the cache can key: through
/// projections, filters, casts, byte counting, round-robin repartitioning and
/// unions whose other inputs hold only in-memory rows. `None` for any other
/// node, nested Cayenne scan, expression that is not deterministic, or scan
/// with a limit or partition columns.
///
/// The shape does not depend on where the optimizer placed a projection: the
/// projections between the scan and the aggregate are composed with the scan's
/// own into one projection over the table's file columns, and each filter is
/// rewritten over those columns. Nodes that change neither rows nor columns
/// (byte counting, cooperative yielding, round-robin repartitioning, unions with
/// in-memory rows) are not part of it, since whether they are there depends on
/// the file count or on whether in-memory rows exist at the time.
fn match_plan(plan: &Arc<dyn ExecutionPlan>) -> Option<Matched> {
    let aggregate = plan.downcast_ref::<AggregateExec>()?;
    let mut parts = Vec::new();
    let state = aggregate_parts(aggregate, &mut parts)?;
    let mut cache: Option<Arc<FileAggregateCache>> = None;
    let mut remote_store = false;
    let mut memory = Vec::new();
    // The projections, filters and casts from the aggregate down, outermost
    // first.
    let mut shaping: Vec<&Arc<dyn ExecutionPlan>> = Vec::new();
    let mut node = aggregate.input();
    loop {
        if let Some((config, source)) = vortex_scan(node) {
            let cache = cache?;
            let mut rows = None;
            let columns = scan_parts(config, source, &shaping, &mut parts, &mut rows)?;
            let window_group = window_group(aggregate, &shaping, &columns, config);
            return Some(Matched {
                window_group,
                remote_store,
                cache,
                scan: Arc::clone(node),
                config: config.clone(),
                source: source.clone(),
                memory,
                plan: Arc::from(parts),
                state,
                rows,
            });
        }
        if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            shaping.push(node);
            node = projection.input();
        } else if let Some(filter) = node.downcast_ref::<FilterExec>() {
            if filter.fetch().is_some() || !is_deterministic(filter.predicate()) {
                return None;
            }
            shaping.push(node);
            node = filter.input();
        } else if node.is::<SchemaCastScanExec>() {
            shaping.push(node);
            node = single_child(node)?;
        } else if let Some(cayenne) = node.downcast_ref::<CayenneAccelerationExec>() {
            if cache.is_some() {
                return None;
            }
            cache = Some(Arc::clone(cayenne.file_aggregate_cache()?));
            remote_store = cayenne.reads_remote_store();
            node = single_child(node)?;
        } else if node.is::<BytesProcessedExec>()
            || node.is::<CooperativeExec>()
            // Narrows the files only by a completed dynamic filter, which a
            // cached run refuses (see `classify_files`).
            || node.is::<RuntimeRestrictedScanExec>()
        {
            node = single_child(node)?;
        } else if let Some(repartition) = node.downcast_ref::<RepartitionExec>() {
            // Spreads the scan's batches over more partitions when it has few
            // files. A file's own plan leaves it out (see `file_plan`).
            if !matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
                || repartition.preserve_order()
            {
                return None;
            }
            node = repartition.input();
        } else {
            // The union of the table's file scan and its in-memory rows,
            // beneath the Cayenne scan; any other node ends the match.
            let union = node.downcast_ref::<UnionExec>()?;
            cache.as_ref()?;
            let mut files = None;
            for input in union.inputs() {
                if is_memory_only(input) {
                    memory.push(Arc::clone(input));
                } else if files.is_none() {
                    files = Some(input);
                } else {
                    return None;
                }
            }
            node = files?;
        }
    }
}

/// Only an unmodified grouping column and predicates on the file source.
/// Any filter above the scan still needs the ordinary, query-specific state.
fn window_group(
    aggregate: &AggregateExec,
    shaping: &[&Arc<dyn ExecutionPlan>],
    columns: &ProjectionExprs,
    config: &FileScanConfig,
) -> Option<WindowGroup> {
    let [function] = aggregate.aggr_expr() else {
        return None;
    };
    if !counts_rows(function) || shaping.iter().any(|node| !node.is::<ProjectionExec>()) {
        return None;
    }
    // Check the composed projection, including any expression pushed into
    // Vortex. Low-cardinality string grouping keys can be dictionary encoded.
    // Only a lossless change of representation preserves the stored groups.
    let schema = config.file_schema();
    for projected in columns.iter() {
        let expr = if let Some(cast) = projected.expr.downcast_ref::<CastExpr>() {
            let DataType::Dictionary(key, value) = cast.cast_type() else {
                return None;
            };
            if **key != DataType::UInt32
                || !matches!(**value, DataType::Utf8 | DataType::Utf8View)
                || cast.expr().data_type(schema).ok()? != **value
            {
                return None;
            }
            cast.expr()
        } else {
            &projected.expr
        };
        let column = expr.downcast_ref::<Column>()?;
        if column.name() != projected.alias
            || schema.index_of(column.name()).ok()? != column.index()
        {
            return None;
        }
    }
    match aggregate.group_expr().expr() {
        [] => Some(WindowGroup::Total),
        [(expr, _)] => {
            let group = expr.downcast_ref::<Column>()?;
            let projected = columns.as_ref().get(group.index())?;
            (projected.alias == group.name()).then(|| WindowGroup::By(projected.alias.clone()))
        }
        _ => None,
    }
}

/// The canonical form of a partial aggregate, or `None` when its states
/// cannot be cached: not a plain partial, a limit, a dynamic filter, a
/// `FILTER` clause, grouping sets, an ordered input, a function outside
/// [`MERGEABLE_AGGREGATES`], `DISTINCT`, an `ORDER BY` other than an ordered-set
/// aggregate's, or an expression that is not deterministic.
fn aggregate_parts(aggregate: &AggregateExec, parts: &mut Vec<Part>) -> Option<StateForm> {
    let plan: &dyn ExecutionPlan = aggregate;
    let plain_partial = *aggregate.mode() == AggregateMode::Partial
        && aggregate.limit_options().is_none()
        && plan.dynamic_expressions_produced().is_empty()
        && aggregate.filter_expr().iter().all(Option::is_none)
        && !aggregate.group_expr().has_grouping_set()
        && matches!(aggregate.group_clustering_mode(), GroupClusteringMode::None)
        && plan.output_ordering().is_none()
        && matches!(
            plan.output_partitioning(),
            Partitioning::UnknownPartitioning(_) | Partitioning::RoundRobinBatch(_)
        );
    if !plain_partial {
        return None;
    }
    parts.push(Part::Tag("partial_aggregate"));
    parts.push(Part::Schema(aggregate.input_schema()));
    parts.push(Part::Schema(aggregate.schema()));

    let group_by = aggregate.group_expr();
    for (tag, exprs) in [
        ("group", group_by.expr()),
        ("null_group", group_by.null_expr()),
    ] {
        parts.push(Part::Tag(tag));
        parts.push(Part::Number(exprs.len() as u64));
        for (expr, name) in exprs {
            if !is_deterministic(expr) {
                return None;
            }
            parts.push(Part::Expr(Arc::clone(expr)));
            parts.push(Part::Text(Arc::from(name.as_str())));
        }
    }
    parts.push(Part::Number(group_by.groups().len() as u64));
    for group in group_by.groups() {
        parts.push(Part::Number(group.len() as u64));
        parts.extend(group.iter().map(|&null| Part::Number(u64::from(null))));
    }

    let mut small = group_by.expr().iter().all(|(expr, _)| {
        expr.downcast_ref::<ScalarFunctionExpr>()
            .is_some_and(|function| TIME_BUCKET_FUNCTIONS.contains(&function.fun().name()))
    });
    let mut row_count = None;
    let mut column = group_by.expr().len();

    parts.push(Part::Number(aggregate.aggr_expr().len() as u64));
    for function in aggregate.aggr_expr() {
        let name = function.fun().name();
        if !MERGEABLE_AGGREGATES.contains(&name)
            || function.fun().signature().volatility != Volatility::Immutable
            || function.is_distinct()
            || (!function.order_bys().is_empty() && !WITHIN_GROUP_AGGREGATES.contains(&name))
        {
            return None;
        }
        small &= !SKETCH_AGGREGATES.contains(&name);
        if row_count.is_none() && counts_rows(function) {
            let total = column == 0 && aggregate.aggr_expr().len() == 1;
            row_count = Some((column, total));
        }
        column += function.state_fields().ok()?.len();
        parts.push(Part::Aggregate(function.fun().clone()));
        parts.push(Part::Text(Arc::from(function.name())));
        parts.push(Part::Field(function.field()));
        parts.push(Part::Number(
            u64::from(function.ignore_nulls()) | (u64::from(function.is_reversed()) << 1),
        ));
        let args = function.expressions();
        parts.push(Part::Number(args.len() as u64));
        for arg in args {
            if !is_deterministic(&arg) {
                return None;
            }
            parts.push(Part::Expr(arg));
        }
        parts.push(Part::Number(function.order_bys().len() as u64));
        for sort in function.order_bys() {
            if !is_deterministic(&sort.expr) {
                return None;
            }
            parts.push(Part::Sort(sort.clone()));
        }
    }
    Some(StateForm { small, row_count })
}

/// Whether `function` is `count(*)`: a `count` of a literal that is not NULL,
/// which counts every row.
fn counts_rows(function: &AggregateFunctionExpr) -> bool {
    *function.fun() == *count_udaf()
        && matches!(
            function.expressions().as_slice(),
            [arg] if arg.downcast_ref::<Literal>().is_some_and(|literal| !literal.value().is_null())
        )
}

/// The canonical form of the file scan and the projections, filters and casts
/// above it (`shaping`, outermost first), without the scan's filter (keyed per
/// file as the conjuncts the file does not prove) and its files. Sets `rows` to
/// [`Matched::rows`].
fn scan_parts(
    config: &FileScanConfig,
    source: &VortexSource,
    shaping: &[&Arc<dyn ExecutionPlan>],
    parts: &mut Vec<Part>,
    rows: &mut Option<Arc<[Part]>>,
) -> Option<ProjectionExprs> {
    if config.limit.is_some() || !config.table_partition_cols().is_empty() {
        return None;
    }
    let file_schema = config.file_schema();
    let mut row_parts = vec![
        Part::Tag("vortex_scan"),
        Part::Schema(Arc::clone(file_schema)),
        Part::Tag(if config.expr_adapter_factory.is_some() {
            "adapted"
        } else {
            "unadapted"
        }),
    ];
    parts.extend(row_parts.iter().cloned());
    // Whether the columns are still the file's, so a filter's expression alone
    // says which rows it keeps.
    let (mut uncast, mut keyed) = (true, true);
    // The columns above, each as an expression over the file columns.
    let mut columns = FileSource::projection(source).map_or_else(
        || {
            let all: Vec<usize> = (0..file_schema.fields().len()).collect();
            ProjectionExprs::from_indices(&all, file_schema)
        },
        Clone::clone,
    );
    for node in shaping.iter().rev() {
        if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            columns = columns.try_merge(projection.projection_expr()).ok()?;
        } else if let Some(filter) = node.downcast_ref::<FilterExec>() {
            parts.push(Part::Tag("filter"));
            let predicate = columns.unproject_expr(filter.predicate()).ok()?;
            if !is_deterministic(&predicate) {
                return None;
            }
            keyed &= uncast;
            row_parts.push(Part::Expr(Arc::clone(&predicate)));
            parts.push(Part::Expr(predicate));
            if let Some(kept) = filter.projection() {
                let exprs: Vec<ProjectionExpr> = kept
                    .iter()
                    .map(|&index| columns.as_ref().get(index).cloned())
                    .collect::<Option<_>>()?;
                columns = ProjectionExprs::new(exprs);
            }
        } else {
            // A schema cast: its input columns, then the types it casts to.
            uncast = false;
            projection_parts(&columns, parts)?;
            let schema = node.schema();
            parts.push(Part::Tag("schema_cast"));
            parts.push(Part::Schema(Arc::clone(&schema)));
            let all: Vec<usize> = (0..schema.fields().len()).collect();
            columns = ProjectionExprs::from_indices(&all, &schema);
        }
    }
    projection_parts(&columns, parts)?;
    *rows = keyed.then(|| Arc::from(row_parts));
    Some(columns)
}

fn projection_parts(columns: &ProjectionExprs, parts: &mut Vec<Part>) -> Option<()> {
    parts.push(Part::Tag("columns"));
    parts.push(Part::Number(columns.as_ref().len() as u64));
    for column in columns.iter() {
        if !is_deterministic(&column.expr) {
            return None;
        }
        parts.push(Part::Expr(Arc::clone(&column.expr)));
        parts.push(Part::Text(Arc::from(column.alias.as_str())));
    }
    Some(())
}

pub(super) fn vortex_scan(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(&FileScanConfig, &VortexSource)> {
    let config = plan
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    let source = config.file_source().downcast_ref::<VortexSource>()?;
    Some((config, source))
}

fn single_child(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    match plan.children().as_slice() {
        [child] => Some(*child),
        _ => None,
    }
}

/// Whether `plan` reads only rows already in memory: no data file, join or
/// operator other than filters, projections and repartitioning.
fn is_memory_only(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let known = plan.is::<FilterExec>()
        || plan.is::<ProjectionExec>()
        || plan.is::<CooperativeExec>()
        || plan.is::<BytesProcessedExec>()
        || plan.is::<SchemaCastScanExec>()
        || plan.is::<RepartitionExec>()
        || plan.is::<UnionExec>()
        || plan.is::<EmptyExec>()
        || plan
            .downcast_ref::<DataSourceExec>()
            .is_some_and(|scan| reads_memory(scan.data_source().as_ref()));
    known && plan.children().into_iter().all(is_memory_only)
}

/// Whether `conjunct` compares with `<`, `<=`, `>` or `>=` anywhere: a range
/// whose bound a query usually moves from run to run, such as a time window.
fn is_range_conjunct(conjunct: &PhysicalExprRef) -> bool {
    let mut range = false;
    visit(conjunct, &mut |node| {
        if let Some(binary) = node.downcast_ref::<BinaryExpr>()
            && matches!(
                binary.op(),
                Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            )
        {
            range = true;
        }
    });
    range
}

fn visit(expr: &PhysicalExprRef, f: &mut impl FnMut(&PhysicalExprRef)) {
    f(expr);
    for child in expr.children() {
        visit(child, f);
    }
}

/// One data file of the scan, with every byte range the scan split it into.
struct ScanFile {
    location: Path,
    size: u64,
    splits: Vec<PartitionedFile>,
}

impl ScanFile {
    /// Whether the splits read the whole file exactly once: one split without
    /// a range, or ranges that tile `0..size`.
    fn reads_whole_file(&mut self) -> bool {
        if let [only] = self.splits.as_slice()
            && only.range.is_none()
        {
            return true;
        }
        if self.splits.iter().any(|split| split.range.is_none()) {
            return false;
        }
        self.splits
            .sort_by_key(|split| split.range.as_ref().map_or(0, |range| range.start));
        let mut next = 0_i64;
        for split in &self.splits {
            let Some(range) = split.range.as_ref() else {
                return false;
            };
            if range.start != next || range.end < range.start {
                return false;
            }
            next = range.end;
        }
        u64::try_from(next).is_ok_and(|end| end == self.size)
    }

    /// The file's deleted rows, or `None` when its access plan cannot be keyed
    /// (its splits disagree, or it decides filter conjuncts).
    fn deletions(&self) -> Option<DeletedRows> {
        let digests: Vec<DeletedRows> = self
            .splits
            .iter()
            .map(|split| deleted_rows(split.extensions.get::<VortexAccessPlan>()))
            .collect::<Option<_>>()?;
        let first = *digests.first()?;
        digests
            .iter()
            .all(|digest| *digest == first)
            .then_some(first)
    }
}

/// The rows a file's access plan leaves out of its scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DeletedRows {
    Nothing,
    /// A digest of the selection that leaves them out.
    Digest([u8; 32]),
}

impl DeletedRows {
    fn digest(self) -> Option<[u8; 32]> {
        match self {
            Self::Nothing => None,
            Self::Digest(digest) => Some(digest),
        }
    }
}

/// See [`ScanFile::deletions`].
pub(super) fn deleted_rows(plan: Option<&VortexAccessPlan>) -> Option<DeletedRows> {
    let Some(plan) = plan else {
        return Some(DeletedRows::Nothing);
    };
    if !plan.decided_conjuncts().is_empty() {
        return None;
    }
    let mut hasher = blake3::Hasher::new();
    match plan.selection() {
        None | Some(Selection::All) => return Some(DeletedRows::Nothing),
        Some(Selection::IncludeByIndex(rows)) => {
            hasher.update(b"include_by_index");
            for row in rows.iter() {
                hasher.update(&row.to_le_bytes());
            }
        }
        Some(Selection::ExcludeByIndex(rows)) => {
            hasher.update(b"exclude_by_index");
            for row in rows.iter() {
                hasher.update(&row.to_le_bytes());
            }
        }
        Some(Selection::IncludeRoaring(rows)) => {
            hasher.update(b"include_roaring");
            rows.serialize_into(&mut hasher).ok()?;
        }
        Some(Selection::ExcludeRoaring(rows)) => {
            hasher.update(b"exclude_roaring");
            rows.serialize_into(&mut hasher).ok()?;
        }
    }
    Some(DeletedRows::Digest(*hasher.finalize().as_bytes()))
}

/// The scan's data files, each with all its splits, in the order the scan
/// lists them; `None` when two files share a name.
fn scan_files(config: &FileScanConfig) -> Option<Vec<ScanFile>> {
    let mut files: Vec<ScanFile> = Vec::new();
    let mut index: HashMap<Path, usize> = HashMap::new();
    for split in config.file_groups.iter().flat_map(FileGroup::iter) {
        let location = &split.object_meta.location;
        if let Some(&position) = index.get(location) {
            files.get_mut(position)?.splits.push(split.clone());
        } else {
            index.insert(location.clone(), files.len());
            files.push(ScanFile {
                location: location.clone(),
                size: split.object_meta.size,
                splits: vec![split.clone()],
            });
        }
    }
    let mut names = HashSet::with_capacity(files.len());
    files
        .iter()
        .all(|file| names.insert(file_name(&file.location)))
        .then_some(files)
}

/// What a run does with one file.
enum Plan {
    /// Read by the ordinary scan; `unproven` when its statistics did not prove
    /// the filter's range conjuncts.
    Ordinary { unproven: bool },
    /// Cacheable under the plan's shape, with its deletion digest.
    Cacheable { deletions: DeletedRows },
}

/// The cached run for `input`, whose files are cached under `tracked`, or
/// `None` when it runs unchanged: its plan is not one the cache keys, its
/// filter is not deterministic, or no file is taken from or put into the
/// cache.
async fn plan_cached_run(
    input: &Arc<dyn ExecutionPlan>,
    context: &Arc<TaskContext>,
    tracked: &Tracked,
) -> Result<Option<CachedRun>> {
    let Some(matched) = match_plan(input) else {
        return Ok(None);
    };
    let Some(classified) = classify_files(&matched, context, tracked).await? else {
        return Ok(None);
    };
    take_from_cache(input, &matched, classified, context, tracked)
}

/// The scan's files and what a run does with each.
struct Classified {
    files: Vec<ScanFile>,
    plans: Vec<Plan>,
}

/// The top-level conjuncts of the scan's filter.
fn filter_conjuncts(source: &VortexSource) -> Vec<PhysicalExprRef> {
    source
        .filter()
        .map_or_default(|predicate| split_conjunction(&predicate).into_iter().cloned().collect())
}

/// Proves the scan's range conjuncts on every file of the scan and sorts the
/// files into those the ordinary scan reads and those the cache may serve.
/// Only range conjuncts decide which files are cached, so a filter without one
/// needs no proof (see [`prove_ranges`]). `None` when the filter is not
/// deterministic or two files share a name.
async fn classify_files(
    matched: &Matched,
    context: &Arc<TaskContext>,
    tracked: &Tracked,
) -> Result<Option<Classified>> {
    let conjuncts = filter_conjuncts(&matched.source);
    if !conjuncts.iter().all(is_deterministic) {
        return Ok(None);
    }
    let ranges: Vec<PhysicalExprRef> = conjuncts.into_iter().filter(is_range_conjunct).collect();
    let Some(mut files) = scan_files(&matched.config) else {
        return Ok(None);
    };

    let proven = if ranges.is_empty() {
        vec![Some(true); files.len()]
    } else {
        prove_ranges(matched, context, tracked, &files, &ranges).await?
    };

    let mut plans: Vec<Plan> = Vec::with_capacity(files.len());
    for (file, proven) in files.iter_mut().zip(proven) {
        if proven != Some(true) {
            plans.push(Plan::Ordinary { unproven: true });
            continue;
        }
        let (true, Some(deletions)) = (file.reads_whole_file(), file.deletions()) else {
            plans.push(Plan::Ordinary { unproven: false });
            continue;
        };
        plans.push(Plan::Cacheable { deletions });
    }
    Ok(Some(Classified { files, plans }))
}

/// Whether each of `files` has every one of `ranges` proven TRUE for all its
/// rows; `None` when its proof failed or was not tried, which the next run
/// tries again. The statistics the scan listed a file with decide it when they
/// can. Only a file they leave undecided is opened, for its footer's, and then
/// only if this is not the shape's first run and no earlier run of the shape
/// found the same `ranges` unproven on it. Remembers the files this run finds
/// them unproven on for the next run.
async fn prove_ranges(
    matched: &Matched,
    context: &Arc<TaskContext>,
    tracked: &Tracked,
    files: &[ScanFile],
    ranges: &[PhysicalExprRef],
) -> Result<Vec<Option<bool>>> {
    // Every split of a file carries the whole file's statistics.
    let splits: Vec<&PartitionedFile> = files
        .iter()
        .filter_map(|file| file.splits.first())
        .collect();
    if splits.len() != files.len() {
        return Ok(vec![None; files.len()]);
    }
    let shape = &tracked.shape;
    let known = matched.cache.unprovable(shape, ranges);
    let mut proven: Vec<Option<bool>> = matched
        .source
        .conjuncts_proven_by_listing(&splits, ranges)
        .into_iter()
        .zip(files)
        .map(|(listed, file)| {
            listed.or_else(|| {
                known
                    .as_ref()
                    .is_some_and(|known| known.contains(file_name(&file.location), file.size))
                    .then_some(false)
            })
        })
        .collect();

    if !tracked.first_run && proven.contains(&None) {
        let object_store = context
            .runtime_env()
            .object_store(&matched.config.object_store_url)?;
        // Boxed before they are streamed: a closure inside the stream would
        // make this future's `Send` bound depend on a higher-ranked lifetime
        // the compiler cannot prove.
        let mut proving: Vec<BoxFuture<'_, Result<Vec<bool>>>> = Vec::new();
        for (split, _) in splits.iter().zip(&proven).filter(|(_, p)| p.is_none()) {
            proving.push(
                matched
                    .source
                    .conjuncts_proven_true(
                        Arc::clone(&object_store),
                        &matched.config,
                        split,
                        ranges,
                    )
                    .boxed(),
            );
        }
        matched.cache.record_proofs(proving.len() as u64);
        let proofs = futures::stream::iter(proving)
            .buffered(PROOF_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        for (proven, proof) in proven.iter_mut().filter(|p| p.is_none()).zip(proofs) {
            *proven = proof
                .ok()
                .map(|proof| proof.len() == ranges.len() && proof.iter().all(|&proven| proven));
        }
    }

    let mut unprovable = Unprovable::new(ranges);
    for (file, _) in files
        .iter()
        .zip(&proven)
        .filter(|(_, p)| **p == Some(false))
    {
        unprovable.insert(file_name(&file.location), file.size);
    }
    matched.cache.remember_unprovable(shape, unprovable);
    Ok(proven)
}

/// Takes each cacheable file from the cache under `tracked`, or plans the fill
/// of its entry, and plans the ordinary scan of every other file. `None` when
/// no file is taken.
fn take_from_cache(
    input: &Arc<dyn ExecutionPlan>,
    matched: &Matched,
    classified: Classified,
    context: &TaskContext,
    tracked: &Tracked,
) -> Result<Option<CachedRun>> {
    let Classified { files, plans } = classified;
    let schema = input.schema();
    let mut misses: Vec<(&ScanFile, Arc<Fill>)> = Vec::new();
    let mut hits: Vec<Item> = Vec::new();
    let mut taken: HashSet<Path> = HashSet::new();
    let mut unproven_files = 0_u64;
    for (file, plan) in files.iter().zip(plans) {
        let deletions = match plan {
            Plan::Ordinary { unproven } => {
                unproven_files += u64::from(unproven);
                continue;
            }
            Plan::Cacheable { deletions } => deletions,
        };
        let lookup = matched.cache.lookup(
            file_name(&file.location),
            file.size,
            deletions.digest(),
            tracked,
        );
        match lookup {
            Lookup::Hit(batches) => {
                let Ok(batches) = batches
                    .iter()
                    .map(|batch| batch.clone().with_schema(Arc::clone(&schema)))
                    .collect::<Result<Vec<_>, _>>()
                else {
                    continue;
                };
                hits.push(Item::Hit(batches));
                taken.insert(file.location.clone());
            }
            Lookup::Fill(fill) => misses.push((file, fill)),
            Lookup::Scan => {}
        }
    }

    // A file answered from the cache decodes nothing, so its share of the scan's
    // fan-out goes to the files this run reads.
    let planned_reads = files
        .iter()
        .filter(|file| !taken.contains(&file.location))
        .map(|file| file.splits.len())
        .sum();
    let filled = misses
        .iter()
        .map(|(file, _)| file.splits.len())
        .sum::<usize>();
    // The ordinary scan keeps a stream for every file group, however few files it
    // reads.
    let partitions = input.output_partitioning().partition_count();
    let streams = if planned_reads > filled {
        matched.config.file_groups.len().max(partitions)
    } else {
        filled.min(partitions)
    };
    let in_flight = splits_in_flight(matched, context, streams);
    let concurrency = matched
        .source
        .resolved_scan_concurrency_reading(&matched.config, planned_reads)
        .max(in_flight);
    let mut fills: Vec<Item> = Vec::new();
    let file_config = LazyCell::new(|| file_config(matched, concurrency));
    for (file, fill) in misses {
        let Ok(plan) = file_plan(input, matched, &file_config, &file.splits) else {
            continue;
        };
        if plan.schema() != schema {
            continue;
        }
        let partitions = plan.output_partitioning().partition_count();
        fills.extend((0..partitions).map(|partition| Item::Fill {
            plan: Arc::clone(&plan),
            partition,
            partitions,
            fill: Arc::clone(&fill),
        }));
        taken.insert(file.location.clone());
    }
    let ordinary_files = (files.len() - taken.len()) as u64;
    matched.cache.record_fresh(ordinary_files, unproven_files);
    if taken.is_empty() {
        return Ok(None);
    }

    let ordinary = ordinary_plan(input, matched, &taken, in_flight)?;
    if ordinary.schema() != schema || ordinary.output_partitioning().partition_count() != partitions
    {
        return Ok(None);
    }
    // Per-file work first, so the files that need reading start while the
    // partitions without ordinary work have nothing else to do.
    let mut queue: VecDeque<Item> = fills.into();
    queue.extend(hits);
    Ok(Some(CachedRun {
        ordinary,
        queue: Mutex::new(queue),
    }))
}

/// `bytes` and what a value of `field` takes, with a byte for its validity bit;
/// `None` when it has no fixed width.
fn add_width(bytes: usize, field: &Field) -> Option<usize> {
    let width = match field.data_type() {
        DataType::Boolean => 1,
        other => other.primitive_width()?,
    };
    bytes.checked_add(width + 1)
}

/// About what one split of any of `config`'s files holds of the string or binary column
/// `column`, from the average size of a row in the file's statistics.
fn text_split_bytes(config: &FileScanConfig, column: usize) -> usize {
    let row_bytes = |file: &PartitionedFile| {
        let statistics = file.statistics.as_ref()?;
        let rows = *statistics.num_rows.get_value()?;
        let bytes = *statistics
            .column_statistics
            .get(column)?
            .byte_size
            .get_value()?;
        // A file keeps its size when deletes leave it without rows.
        (rows > 0).then(|| bytes.div_ceil(rows))
    };
    config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .map(|file| text_data_block_bytes(row_bytes(file)))
        .max()
        .unwrap_or_else(|| text_data_block_bytes(None))
}

/// The splits each of `streams` streams may have in flight while it waits for a
/// remote store, or 0 when the scan's own count stands: without a filter, on a local
/// store, or with a count the user set. A scan whose output reads columns without a
/// fixed width is also left out: the pool is charged for what splits return, and only
/// fixed widths bound that beforehand. A column that only the filter reads is never
/// charged, so what a split holds of it is estimated here.
fn splits_in_flight(matched: &Matched, context: &TaskContext, streams: usize) -> usize {
    let source = &matched.source;
    let (Some(filter), Some(projection)) = (source.filter(), source.projection()) else {
        return 0;
    };
    if source.options().scan_concurrency != ScanConcurrency::Auto || !matched.remote_store {
        return 0;
    }
    let table = source.table_schema().table_schema();
    let output = projection.column_indices();
    let read = output
        .iter()
        .try_fold(0, |bytes, column| add_width(bytes, table.field(*column)));
    let returned = matched
        .scan
        .schema()
        .fields()
        .iter()
        .try_fold(0, |bytes, field| add_width(bytes, field));
    let (Some(read), Some(returned)) = (read, returned) else {
        return 0;
    };
    let rows = usize::try_from(DEFAULT_MAX_SPLIT_ROWS).unwrap_or(usize::MAX);
    // No split of a whole file range crosses a data block of a column it reads.
    let filtered = collect_columns(&filter)
        .iter()
        .filter_map(|column| table.index_of(column.name()).ok())
        .filter(|column| !output.contains(column))
        .try_fold(0_usize, |bytes, column| {
            let field = table.field(column);
            let split = match add_width(0, field) {
                Some(width) => rows.saturating_mul(width),
                None if field.data_type().is_string() || field.data_type().is_binary() => {
                    text_split_bytes(&matched.config, column)
                }
                None => return None,
            };
            Some(bytes.saturating_add(split))
        });
    let Some(filtered) = filtered else {
        return 0;
    };
    let split_bytes = rows
        .saturating_mul(read.max(returned))
        .saturating_add(filtered)
        .max(INITIAL_BATCH_ESTIMATE_BYTES);
    let pool = &context.runtime_env().memory_pool;
    let free = match pool.memory_limit() {
        MemoryLimit::Finite(limit) => limit.saturating_sub(pool.reserved()),
        MemoryLimit::Infinite => usize::MAX,
        MemoryLimit::Unknown => 0,
    };
    let share = free / SPLITS_IN_FLIGHT_POOL_SHARE;
    (share / split_bytes / streams.max(1)).min(SPLITS_IN_FLIGHT)
}

/// The scan each file's own plan starts from (see [`file_plan`]): `matched`'s,
/// decoding `concurrency` ranges of a split at once. It lists no files, because
/// every file's plan copies it.
fn file_config(matched: &Matched, concurrency: usize) -> FileScanConfig {
    let mut config = matched.config.clone();
    config.file_groups = Vec::new();
    config.file_source = Arc::new(
        matched
            .source
            .clone()
            .with_scan_concurrency(ScanConcurrency::Explicit(concurrency)),
    );
    config
}

/// `input` with its file scan replaced by `file_config` listing only `splits`,
/// one per partition, and its in-memory rows left out: the plan that aggregates
/// one file.
fn file_plan(
    input: &Arc<dyn ExecutionPlan>,
    matched: &Matched,
    file_config: &FileScanConfig,
    splits: &[PartitionedFile],
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut config = file_config.clone();
    config.file_groups = splits
        .iter()
        .map(|split| FileGroup::new(vec![split.clone()]))
        .collect();
    let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let plan = replace_scan(input, &matched.scan, &scan, &matched.memory)?;
    // The file's own plan runs one partition per split, each taken by
    // whichever output partition is free, so it needs no round-robin
    // spreading; with the in-memory rows replaced, every round-robin
    // repartition left is one `match_plan` accepted above the file scan.
    plan.transform_up(|node| {
        let child = node
            .downcast_ref::<RepartitionExec>()
            .filter(|repartition| {
                matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
            })
            .map(|repartition| Arc::clone(repartition.input()));
        Ok(match child {
            Some(child) => Transformed::yes(child),
            None => Transformed::no(node),
        })
    })
    .data()
}

/// `input` with its file scan listing every file but those in `taken`, in the
/// same partitions.
fn ordinary_plan(
    input: &Arc<dyn ExecutionPlan>,
    matched: &Matched,
    taken: &HashSet<Path>,
    in_flight: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut config = matched.config.clone();
    config.file_groups = config
        .file_groups
        .iter()
        .map(|group| {
            FileGroup::new(
                group
                    .iter()
                    .filter(|split| !taken.contains(&split.object_meta.location))
                    .cloned()
                    .collect(),
            )
        })
        .collect();
    if in_flight > matched.source.resolved_scan_concurrency(&config) {
        config.file_source = Arc::new(
            matched
                .source
                .clone()
                .with_scan_concurrency(ScanConcurrency::Explicit(in_flight)),
        );
    }
    let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    replace_scan(input, &matched.scan, &scan, &[])
}

/// `input` with `old` replaced by `new` and each of `empty` by an input of its
/// schema without partitions, every node above rebuilt. A scan charges the ranges
/// it decodes to its partitions in equal shares, so a partition without rows
/// would take a share and release it unused.
fn replace_scan(
    input: &Arc<dyn ExecutionPlan>,
    old: &Arc<dyn ExecutionPlan>,
    new: &Arc<dyn ExecutionPlan>,
    empty: &[Arc<dyn ExecutionPlan>],
) -> Result<Arc<dyn ExecutionPlan>> {
    Arc::clone(input)
        .transform_up(|node| {
            if Arc::ptr_eq(&node, old) {
                return Ok(Transformed::yes(Arc::clone(new)));
            }
            if empty.iter().any(|branch| Arc::ptr_eq(&node, branch)) {
                let replacement = EmptyExec::new(node.schema()).with_partitions(0);
                return Ok(Transformed::yes(Arc::new(replacement)));
            }
            Ok(Transformed::no(node))
        })
        .data()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, MemoryReservation};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::scalar::ScalarValue;
    use datafusion_common::stats::Precision;
    use datafusion_datasource::TableSchema;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use datafusion_physical_expr::expressions::{CastExpr, Column, Literal};

    fn lit(value: i64) -> PhysicalExprRef {
        Arc::new(Literal::new(ScalarValue::Int64(Some(value))))
    }

    fn col(name: &str) -> PhysicalExprRef {
        Arc::new(Column::new(name, 0))
    }

    /// Only comparisons that bound a range mark a conjunct whose files must be
    /// proven inside it; equality and inequality do not.
    #[test]
    fn range_conjuncts_are_ordering_comparisons() {
        for (op, range) in [
            (Operator::Gt, true),
            (Operator::GtEq, true),
            (Operator::Lt, true),
            (Operator::LtEq, true),
            (Operator::Eq, false),
            (Operator::NotEq, false),
        ] {
            let conjunct: PhysicalExprRef = Arc::new(BinaryExpr::new(col("t"), op, lit(1)));
            assert_eq!(is_range_conjunct(&conjunct), range, "{op}");
        }
        let nested: PhysicalExprRef = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(col("t"), Operator::Gt, lit(1))),
            Operator::Or,
            Arc::new(BinaryExpr::new(col("s"), Operator::Eq, lit(2))),
        ));
        assert!(is_range_conjunct(&nested));
    }

    fn split(start: i64, end: i64) -> PartitionedFile {
        let mut file = PartitionedFile::new("f.vortex", 100);
        file.range = Some(datafusion_datasource::FileRange { start, end });
        file
    }

    /// A file counts as read whole only when its ranges tile it exactly once.
    #[test]
    fn splits_must_tile_the_file() {
        let whole = |splits: Vec<PartitionedFile>| {
            ScanFile {
                location: Path::from("f.vortex"),
                size: 100,
                splits,
            }
            .reads_whole_file()
        };
        assert!(whole(vec![PartitionedFile::new("f.vortex", 100)]));
        assert!(whole(vec![split(40, 100), split(0, 40)]));
        assert!(!whole(vec![split(0, 40), split(50, 100)]));
        assert!(!whole(vec![split(0, 40), split(30, 100)]));
        assert!(!whole(vec![split(0, 40)]));
        assert!(!whole(vec![
            split(0, 40),
            PartitionedFile::new("f.vortex", 100)
        ]));
    }

    /// Different deleted rows digest differently; no selection digests as none.
    #[test]
    fn deletion_digest_distinguishes_selections() {
        let excluded = |rows: &[u64]| {
            let plan = VortexAccessPlan::default()
                .with_selection(Selection::ExcludeRoaring(rows.iter().copied().collect()));
            deleted_rows(Some(&plan)).expect("keyable")
        };
        assert_eq!(deleted_rows(None), Some(DeletedRows::Nothing));
        assert_eq!(
            deleted_rows(Some(&VortexAccessPlan::default())),
            Some(DeletedRows::Nothing)
        );
        assert!(excluded(&[1, 2]).digest().is_some());
        assert_ne!(excluded(&[1, 2]), excluded(&[1, 3]));
        assert_eq!(excluded(&[1, 2]), excluded(&[1, 2]));
        let decided = VortexAccessPlan::default().with_decided_conjuncts(vec![lit(1)]);
        assert_eq!(deleted_rows(Some(&decided)), None);
    }

    fn matched(
        scan: Arc<dyn ExecutionPlan>,
        config: FileScanConfig,
        memory: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Matched {
        let source = config
            .file_source()
            .downcast_ref::<VortexSource>()
            .expect("a Vortex source")
            .clone();
        Matched {
            window_group: None,
            cache: Arc::default(),
            remote_store: false,
            scan,
            config,
            source,
            memory,
            plan: Arc::from(Vec::new()),
            state: StateForm {
                small: true,
                row_count: None,
            },
            rows: None,
        }
    }

    /// The plan of one file of a table that also has in-memory rows: its only
    /// partition decodes the file, and charges every range decoded at once.
    #[test]
    fn a_files_own_plan_charges_every_range_it_decodes() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let file = PartitionedFile::new("f.vortex", 100);
        let source = VortexSource::new(
            TableSchema::from(Arc::clone(&schema)),
            crate::provider::delta_encoding::write_session(),
        );
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_group(FileGroup::new(vec![file.clone()]))
                .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config.clone());
        let memory: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![], vec![]], schema, None).expect("memory");
        let union =
            UnionExec::try_new(vec![Arc::clone(&memory), Arc::clone(&scan)]).expect("union");
        let input: Arc<dyn ExecutionPlan> = Arc::new(CayenneAccelerationExec::new(union));
        let matched = matched(scan, config, vec![memory]);

        let plan = file_plan(&input, &matched, &file_config(&matched, 8), &[file])
            .expect("the file's plan");

        let scan = plan
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("the Cayenne scan");
        assert_eq!(scan.decode_fan_out(0), Some(8));
        assert_eq!(plan.output_partitioning().partition_count(), 1);
    }

    /// Counts, per thread, the bytes requested from the allocator, freed ones
    /// included. A reallocation adds only its growth.
    mod heap {
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::cell::Cell;

        thread_local! {
            static ALLOCATED: Cell<usize> = const { Cell::new(0) };
        }

        fn add(bytes: usize) {
            // `try_with`: the allocator runs while thread-locals are torn down.
            let _ = ALLOCATED.try_with(|allocated| allocated.set(allocated.get() + bytes));
        }

        pub(super) fn allocated() -> usize {
            ALLOCATED.with(Cell::get)
        }

        struct Counting;

        // SAFETY: delegates every call to `System` and only adds bookkeeping.
        unsafe impl GlobalAlloc for Counting {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                add(layout.size());
                // SAFETY: forwarded unchanged.
                unsafe { System.alloc(layout) }
            }

            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                // SAFETY: forwarded unchanged.
                unsafe { System.dealloc(ptr, layout) }
            }

            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                add(layout.size());
                // SAFETY: forwarded unchanged.
                unsafe { System.alloc_zeroed(layout) }
            }

            unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
                add(new_size.saturating_sub(layout.size()));
                // SAFETY: forwarded unchanged.
                unsafe { System.realloc(ptr, layout, new_size) }
            }
        }

        #[global_allocator]
        static GLOBAL: Counting = Counting;
    }

    /// Planning the fill of a file costs the same however many files the scan
    /// lists: copying the list for each fill would cost files times files.
    #[test]
    fn planning_a_fill_does_not_copy_the_list_of_files() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let allocated = |files: usize, fills: usize| {
            let source = VortexSource::new(
                TableSchema::from(Arc::clone(&schema)),
                crate::provider::delta_encoding::write_session(),
            );
            let group = (0..files)
                .map(|file| PartitionedFile::new(format!("{file}.vortex"), 100))
                .collect();
            let config =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                    .with_file_group(FileGroup::new(group))
                    .build();
            let input: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config.clone());
            let matched = matched(Arc::clone(&input), config, vec![]);
            let shape = Admission::of(&matched).expect("a shape").shape;
            let tracked = matched
                .cache
                .consult(&shape, &schema, || None, &[], |_| false)
                .expect("a small state is kept from the first run on");
            let classified = Classified {
                files: scan_files(&matched.config).expect("the files"),
                plans: (0..files)
                    .map(|file| {
                        if file < fills {
                            Plan::Cacheable {
                                deletions: DeletedRows::Nothing,
                            }
                        } else {
                            Plan::Ordinary { unproven: false }
                        }
                    })
                    .collect(),
            };
            let context = TaskContext::default();

            let before = heap::allocated();
            let run = take_from_cache(&input, &matched, classified, &context, &tracked)
                .expect("the run's plans")
                .expect("files to fill");
            let bytes = heap::allocated() - before;
            assert_eq!(run.queue.lock().len(), fills);
            bytes
        };
        let bytes_per_fill = |files| (allocated(files, 9) - allocated(files, 1)) / 8;

        let (few, many) = (bytes_per_fill(30), bytes_per_fill(2_400));

        assert!(
            many < 2 * few,
            "planning one fill allocates {few} bytes in a scan of 30 files and {many} in one of \
             2,400"
        );
    }

    /// A pool that does not say how much it can hold.
    #[derive(Debug)]
    struct NoLimitKnown;

    impl fmt::Display for NoLimitKnown {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("no limit known")
        }
    }

    impl MemoryPool for NoLimitKnown {
        fn name(&self) -> &'static str {
            "no limit known"
        }
        fn grow(&self, _: &MemoryReservation, _: usize) {}
        fn shrink(&self, _: &MemoryReservation, _: usize) {}
        fn try_grow(&self, _: &MemoryReservation, _: usize) -> Result<()> {
            Ok(())
        }
        fn reserved(&self) -> usize {
            0
        }
    }

    /// A filtered read of a remote store has more splits in flight than it
    /// decodes, within its part of the free query memory; a scan that decodes what
    /// it reads, or whose batches have no fixed width, has none beyond its share.
    #[test]
    fn a_filtered_read_of_a_remote_store_reads_ahead_within_the_pool() {
        const MIB: usize = 1024 * 1024;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("time", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
        ]));
        let in_flight = |remote: bool,
                         setting,
                         filter: Option<&PhysicalExprRef>,
                         output: &[&PhysicalExprRef],
                         bodies: &[(usize, Option<usize>)],
                         pool| {
            let mut source = VortexSource::new(
                TableSchema::from(Arc::clone(&schema)),
                crate::provider::delta_encoding::write_session(),
            )
            .with_scan_concurrency(setting);
            if let Some(filter) = filter {
                source = source
                    .try_pushdown_filters(vec![Arc::clone(filter)], &ConfigOptions::default())
                    .expect("push the filter")
                    .updated_node
                    .and_then(|source| source.downcast_ref::<VortexSource>().cloned())
                    .expect("the filtered source");
            }
            let output = output
                .iter()
                .enumerate()
                .map(|(column, expr)| ProjectionExpr::new(Arc::clone(expr), format!("c{column}")));
            let source = source
                .try_pushdown_projection(&ProjectionExprs::new(output))
                .expect("push the projection")
                .expect("the projected source");
            let url = ObjectStoreUrl::parse("cayenne://logs").expect("store");
            let mut config = FileScanConfigBuilder::new(url, source);
            for (file, (rows, body_bytes)) in bodies.iter().enumerate() {
                let mut statistics = Statistics::new_unknown(&schema);
                statistics.num_rows = Precision::Exact(*rows);
                if let Some(bytes) = body_bytes {
                    statistics.column_statistics[2].byte_size = Precision::Exact(*bytes);
                }
                config = config.with_file(
                    PartitionedFile::new(format!("{file}.vortex"), 100)
                        .with_statistics(Arc::new(statistics)),
                );
            }
            let config = config.build();
            let mut matched = matched(
                DataSourceExec::from_data_source(config.clone()),
                config,
                vec![],
            );
            matched.remote_store = remote;
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .build_arc()
                .expect("runtime");
            splits_in_flight(&matched, &TaskContext::default().with_runtime(runtime), 4)
        };
        let auto = ScanConcurrency::Auto;
        let pool = |mib: usize| Arc::new(GreedyMemoryPool::new(mib * MIB)) as Arc<dyn MemoryPool>;
        let column = |name, index| Arc::new(Column::new(name, index)) as PhysicalExprRef;
        let (id, time, body) = (column("id", 0), column("time", 1), column("body", 2));
        let number: PhysicalExprRef =
            Arc::new(CastExpr::new(Arc::clone(&body), DataType::Int64, None));
        let equals = |column: &PhysicalExprRef, value: PhysicalExprRef| {
            Arc::new(BinaryExpr::new(Arc::clone(column), Operator::Eq, value)) as PhysicalExprRef
        };
        let id_is = equals(&id, Arc::new(Literal::new(ScalarValue::from(1_i64))));
        let body_is = equals(&body, Arc::new(Literal::new(ScalarValue::from("x"))));
        let [large, small, tiny] = [7168, 512, 64];

        // The rows of each file and the bytes of their bodies.
        let logs: &[(usize, Option<usize>)] = &[(1000, Some(200 * 1000))];
        for (expected, filter, output, bodies, mib) in [
            (SPLITS_IN_FLIGHT, &id_is, &[][..], logs, large),
            (SPLITS_IN_FLIGHT, &id_is, &[&id], logs, large),
            (4, &id_is, &[&id], logs, small),
            // 18 bytes a row: 1.8 MB for a split of 100,000 rows.
            (2, &id_is, &[&id, &time], logs, small),
            (2, &id_is, &[&time], logs, small),
            (0, &id_is, &[&id], logs, tiny),
            // Text that only the filter reads: a block of 1 MiB and 8,192 rows more,
            // of at most 4 MiB, or of one row.
            (SPLITS_IN_FLIGHT, &body_is, &[], logs, large),
            (1, &body_is, &[], logs, small),
            (14, &body_is, &[], &[(1000, Some(3000 * 1000))], large),
            (3, &body_is, &[], &[(8, Some(8 * 16 * MIB))], large),
            // Files without the size, and without a row left.
            (14, &body_is, &[], &[], large),
            (14, &body_is, &[], &[(1000, None)], large),
            (14, &body_is, &[], &[(0, Some(200 * 1000))], large),
            (
                3,
                &body_is,
                &[],
                &[(1000, None), (8, Some(8 * 16 * MIB))],
                large,
            ),
            // Text that is returned, and text a number is read from.
            (0, &id_is, &[&body], logs, large),
            (0, &id_is, &[&number], logs, large),
        ] {
            assert_eq!(
                in_flight(true, auto, Some(filter), output, bodies, pool(mib)),
                expected
            );
        }
        let read_id =
            |remote, setting, filter| in_flight(remote, setting, filter, &[&id], logs, pool(large));
        assert_eq!(read_id(true, auto, None), 0);
        assert_eq!(read_id(false, auto, Some(&id_is)), 0);
        for set in [ScanConcurrency::Off, ScanConcurrency::Explicit(2)] {
            assert_eq!(read_id(true, set, Some(&id_is)), 0);
        }
        assert_eq!(
            in_flight(
                true,
                auto,
                Some(&id_is),
                &[&id],
                logs,
                Arc::new(NoLimitKnown)
            ),
            0
        );
    }
}
