// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::collections::HashMap;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Weak;

use arrow_schema::Field;
use arrow_schema::Schema;
use datafusion_common::DataFusionError;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::arrow::array::AsArray;
use datafusion_common::arrow::array::RecordBatch;
use datafusion_common::exec_datafusion_err;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::TableSchema;
use datafusion_datasource::file_stream::FileOpenFuture;
use datafusion_datasource::file_stream::FileOpener;
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use datafusion_expr::Operator;
use datafusion_physical_expr::DynamicFilterTracking;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::conjunction;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion_physical_expr::split_conjunction;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::utils::reassign_expr_columns;
use datafusion_physical_expr::utils::split_disjunction;
use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion_physical_expr_adapter::replace_columns_with_literals;
use datafusion_physical_plan::expressions as df_expr;
use datafusion_physical_plan::metrics::Count;
use datafusion_pruning::FilePruner;
use futures::FutureExt;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use futures::stream::BoxStream;
use object_store::path::Path;
use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::metrics::Counter;
use parking_lot::RwLock;
use tracing::Instrument;
use vortex::array::MaskFuture;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::arrow::ExecuteArrowExt;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::error::VortexError;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::expr::BoundExpression;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::expr::col;
use vortex::expr::pack;
use vortex::expr::root;
use vortex::expr::stats::StatsSessionExt;
use vortex::expr::stats::rewrite::BoundExpressionPruneExt;
use vortex::file::OpenOptionsSessionExt;
use vortex::file::VortexFile;
use vortex::functions::between::Between;
use vortex::functions::between::find_between;
use vortex::io::InstrumentedReadAt;
use vortex::io::VortexReadAt;
use vortex::layout::LayoutReader;
use vortex::layout::layouts::FilterArrayPin;
use vortex::layout::layouts::indexed::IndexSession;
use vortex::layout::scan::metrics::ScanMetrics;
use vortex::layout::scan::scan_builder::ScanBuilder;
use vortex::mask::Mask;
use vortex::metrics::Label;
use vortex::metrics::MetricsRegistry;
use vortex::scalar_fn::ScalarFnVTable;
use vortex::scalar_fn::builtin::boolean::Boolean;
use vortex::scalar_fn::builtin::compare::Compare;
use vortex::scalar_fn::builtin::compare::CompareOptions;
use vortex::scalar_fn::builtin::operators::BooleanOperator;
use vortex::scalar_fn::builtin::operators::CompareOperator;
use vortex::session::SessionExt;
use vortex::session::VortexSession;
use vortex_utils::aliases::dash_map::DashMap;
use vortex_utils::aliases::dash_map::Entry;

use crate::VortexAccessPlan;
use crate::VortexConjunctEvaluator;
use crate::VortexRuntimeAccessPlanProvider;
use crate::convert::exprs::ExpressionConvertor;
use crate::convert::exprs::ProcessedProjection;
use crate::convert::exprs::make_vortex_predicate;
use crate::convert::schema::calculate_physical_schema;
use crate::metrics::PARTITION_LABEL;
use crate::metrics::PATH_LABEL;
use crate::persistent::cache::CachedVortexMetadata;
use crate::persistent::cache::cache_footer;
use crate::persistent::cache::can_cache_footer_after_open;
use crate::persistent::conjunct_evaluator::ConjunctCaches;
use crate::persistent::conjunct_evaluator::FileConjunctEvaluator;
use crate::persistent::deferred_projection::DeferredProjectionReader;
use crate::persistent::format::file_with_footer_bounds_for_pruning;
use crate::persistent::key_blocks;
use crate::persistent::live_filter;
use crate::persistent::proven_true::FileFacts;
use crate::persistent::proven_true::ProvenTrue;
use crate::persistent::reader::VortexReaderFactory;
use crate::persistent::segment_cache::SharedSegmentCache;
use crate::persistent::stream::PrunableStream;

/// The bound filter trees of one filtered source, shared by its clones: one per
/// distinct predicate and file type.
///
/// Vortex keys its statistics rewrites and layout caches by the identity of the
/// bound tree, so they hit only when the opens of a scan hand it the same tree.
#[derive(Default)]
pub(super) struct BoundFilters {
    entries: RwLock<FilterEntries>,
    live_sources: live_filter::Sources,
}

#[derive(Default)]
struct FilterEntries {
    bindings: HashMap<(Expression, DType), BoundExpression>,
    oldest_first: VecDeque<(Expression, DType)>,
}

impl BoundFilters {
    /// A dynamic filter can change between opens and each snapshot is its own
    /// entry, so the oldest entry goes once this many are held. An open that
    /// still wants a dropped entry binds a new tree.
    const CAPACITY: usize = 64;

    fn bind(
        &self,
        predicate: Expression,
        dtype: &DType,
        session: &VortexSession,
    ) -> VortexResult<BoundExpression> {
        let key = (predicate, dtype.clone());
        if let Some(bound) = self.entries.read().bindings.get(&key) {
            return Ok(bound.clone());
        }

        // Bound outside the lock. When opens race, all of them take the tree
        // that reached the map first.
        let mut bound = key.0.bind(dtype)?;
        // The scan merges range pairs into `between` and makes a new tree when it
        // finds one. Merged here, it finds none and keeps this tree.
        if session.stats().has_rewrite_for(Between.id()) {
            bound = find_between(bound)?;
        }

        let mut entries = self.entries.write();
        if let Some(first) = entries.bindings.get(&key) {
            return Ok(first.clone());
        }
        if entries.oldest_first.len() == Self::CAPACITY
            && let Some(oldest) = entries.oldest_first.pop_front()
        {
            entries.bindings.remove(&oldest);
        }
        entries.oldest_first.push_back(key.clone());
        entries.bindings.insert(key, bound.clone());
        Ok(bound)
    }
}

#[derive(Clone)]
pub(crate) struct VortexOpener {
    /// The partition this opener is assigned to. Only used for labeling metrics.
    pub partition: usize,
    pub session: VortexSession,
    pub vortex_reader_factory: Arc<dyn VortexReaderFactory>,
    /// Optional table schema projection. The indices are w.r.t. the `table_schema`, which is
    /// all fields in the final scan result not including the partition columns.
    pub projection: ProjectionExprs,
    /// Filter expression optimized for pushdown into Vortex scan operations.
    /// This may be a subset of `file_pruning_predicate` containing only expressions
    /// that Vortex can efficiently evaluate.
    pub filter: Option<PhysicalExprRef>,
    /// Filter expression used by `DataFusion`'s `FilePruner` to eliminate files based on
    /// statistics and partition values without opening them.
    pub file_pruning_predicate: Option<PhysicalExprRef>,
    pub expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    /// This is the table's schema without partition columns. It may contain fields which do
    /// not exist in the file. Missing columns are null-filled during batch remapping.
    pub table_schema: TableSchema,
    /// A hint for the desired row count of record batches returned from the scan.
    pub batch_size: usize,
    /// If provided, the scan will not return more than this many rows.
    pub limit: Option<u64>,
    /// A metrics object for tracking performance of the scan.
    pub metrics_registry: Arc<dyn MetricsRegistry>,
    pub scan_metrics: ScanMetrics,
    /// A shared cache of file readers.
    ///
    /// To save on the overhead of reparsing `FlatBuffers` and rebuilding the layout tree, we cache
    /// a file reader the first time we read a file.
    pub layout_readers: Arc<DashMap<Path, Weak<dyn LayoutReader>>>,
    /// Shared bound filter trees, so every partition hands a file the same tree.
    pub(super) bound_filters: Arc<BoundFilters>,
    /// Shared full-file natural split ranges keyed by file path.
    pub natural_split_ranges: Arc<DashMap<Path, Arc<NaturalSplits>>>,
    /// Whether the query has output ordering specified
    pub has_output_ordering: bool,

    pub expression_convertor: Arc<dyn ExpressionConvertor>,
    pub file_metadata_cache: Option<Arc<FileMetadataCache>>,
    pub segment_cache: Option<Arc<SharedSegmentCache>>,
    /// URL of the object store this scan reads from. Part of every segment-cache
    /// key: `ObjectMeta::location` is store-relative, and the cache is shared by
    /// every table, so two stores could otherwise collide on the same path.
    pub object_store_url: Arc<str>,
    /// Whether to enable expression pushdown into the underlying Vortex scan.
    pub projection_pushdown: bool,
    pub scan_concurrency: Option<usize>,
    /// Provider consulted after runtime dynamic filters have been populated.
    pub runtime_access_plan_provider: Option<Arc<dyn VortexRuntimeAccessPlanProvider>>,
    /// Column whose equality predicates a whole-file scan answers from the file's
    /// key blocks (see [`key_blocks`]).
    pub key_column: Option<Arc<str>>,
    /// The filter conjuncts each file's footer statistics prove TRUE for every
    /// row of the file, which that file's scan leaves out.
    pub proven_true: ProvenTrue,
}

/// Most candidate ranges a point read serves; more fall back to a scan.
const POINT_READ_MAX_RANGES: usize = 4;

/// Most candidate rows a point read serves. A point read evaluates each range in
/// one piece rather than streaming it in splits, so this bounds what it decodes.
const POINT_READ_MAX_ROWS: u64 = 16 * key_blocks::BLOCK_ROWS;

fn open_surviving_range() -> bool {
    static ENABLED: LazyLock<bool> =
        LazyLock::new(|| std::env::var("SPICED_TEST_OPEN_SURVIVING_RANGE").as_deref() != Ok("0"));
    #[cfg(test)]
    if let Some(enabled) = tests::SURVIVING_RANGE.get() {
        return enabled;
    }
    *ENABLED
}

fn open_prune_per_condition() -> bool {
    static ENABLED: LazyLock<bool> = LazyLock::new(|| {
        std::env::var("SPICED_TEST_OPEN_PRUNE_PER_CONDITION").as_deref() != Ok("0")
    });
    #[cfg(test)]
    if let Some(enabled) = tests::PER_CONDITION.get() {
        return enabled;
    }
    *ENABLED
}

static OPEN_PRUNE_CONDITIONS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    let counter = global::meter("cayenne")
        .u64_counter("cayenne_open_prune_conditions_total")
        .with_description(
            "Filter conditions evaluated or skipped during per-condition pruning at open.",
        )
        .build();
    for outcome in ["evaluated", "skipped"] {
        counter.add(0, &[KeyValue::new("outcome", outcome)]);
    }
    counter
});

/// Keep the whole predicate when an index can prune independently of zone statistics
/// or when splitting could short-circuit a rewrite error the reader would report.
fn open_pruning_conditions(
    session: &VortexSession,
    predicate: &BoundExpression,
) -> Option<Vec<BoundExpression>> {
    if !open_prune_per_condition()
        || session
            .get_opt::<IndexSession>()
            .is_some_and(|indexes| indexes.registry().read(|registered| !registered.is_empty()))
    {
        return None;
    }

    let mut conditions = Vec::new();
    let mut skipped = 0;
    // An OR must be falsifiable as a whole, even if one of its branches has statistics.
    for expr in bound_conjuncts(predicate) {
        match expr.falsify(session) {
            Ok(Some(_)) => conditions.push(expr),
            Ok(None) => skipped += 1,
            Err(_) => return None,
        }
    }
    if skipped > 0 {
        OPEN_PRUNE_CONDITIONS.add(skipped, &[KeyValue::new("outcome", "skipped")]);
    }
    // A sort-key equality can avoid building block readers for most of the other columns.
    conditions.sort_by_key(|expr| {
        expr.as_opt::<Compare>().map(CompareOptions::operator) != Some(CompareOperator::Eq)
    });
    Some(conditions)
}

/// Only the scan range can shrink here. The scan still applies the full filter.
async fn prune_at_open(
    reader: &dyn LayoutReader,
    session: &VortexSession,
    predicate: &BoundExpression,
    mut range: Range<u64>,
) -> DFResult<Option<Range<u64>>> {
    let len = usize::try_from(range.end - range.start)
        .map_err(|_| exec_datafusion_err!("Vortex split row range exceeds usize"))?;
    let mut mask = Mask::new_true(len);
    let Some(conditions) = open_pruning_conditions(session, predicate) else {
        let pruned = evaluate_open_pruning(reader, &range, predicate, mask).await?;
        return Ok(pruned
            .first()
            .zip(pruned.last())
            .map(|(first, last)| range.start + first as u64..range.start + last as u64 + 1));
    };

    for condition in conditions {
        OPEN_PRUNE_CONDITIONS.add(1, &[KeyValue::new("outcome", "evaluated")]);
        let pruned = evaluate_open_pruning(reader, &range, &condition, mask.clone()).await?;
        mask = mask & &pruned;
        let (Some(first), Some(last)) = (mask.first(), mask.last()) else {
            return Ok(None);
        };
        range = range.start + first as u64..range.start + last as u64 + 1;
        mask = mask.slice(first..=last);
    }
    Ok((!range.is_empty()).then_some(range))
}

async fn evaluate_open_pruning(
    reader: &dyn LayoutReader,
    range: &Range<u64>,
    predicate: &BoundExpression,
    mask: Mask,
) -> DFResult<Mask> {
    #[cfg(test)]
    tests::record_open_pruning(predicate, range);
    reader
        .pruning_evaluation(range, predicate, mask)
        .map_err(|e| exec_datafusion_err!("Failed to build Vortex zone pruning: {e}"))?
        .await
        .map_err(|e| exec_datafusion_err!("Failed to evaluate Vortex zone pruning: {e}"))
}

fn record_open_range(before: u64, kept: u64) {
    static ROWS: LazyLock<Counter<u64>> = LazyLock::new(|| {
        global::meter("cayenne")
            .u64_counter("cayenne_open_row_range_rows_total")
            .with_description("Rows kept in or skipped outside filtered scan ranges at open.")
            .build()
    });
    static OPENS: LazyLock<Counter<u64>> = LazyLock::new(|| {
        let counter = global::meter("cayenne")
            .u64_counter("cayenne_open_row_range_opens_total")
            .with_description("Filtered scans with surviving rows by range narrowing outcome.")
            .build();
        counter.add(0, &[KeyValue::new("outcome", "narrowed")]);
        counter.add(0, &[KeyValue::new("outcome", "unchanged")]);
        counter
    });
    ROWS.add(kept, &[KeyValue::new("outcome", "kept")]);
    ROWS.add(before - kept, &[KeyValue::new("outcome", "skipped")]);
    let outcome = if kept < before {
        "narrowed"
    } else {
        "unchanged"
    };
    OPENS.add(1, &[KeyValue::new("outcome", outcome)]);
}

impl FileOpener for VortexOpener {
    fn open(&self, mut file: PartitionedFile) -> DFResult<FileOpenFuture> {
        let session = self.session.clone();
        let metrics_registry = Arc::clone(&self.metrics_registry);
        let scan_metrics = self.scan_metrics.clone();
        let labels = vec![
            Label::new(PATH_LABEL, file.path().to_string()),
            Label::new(PARTITION_LABEL, self.partition.to_string()),
        ];

        let mut projection = self.projection.clone();

        let reader = self
            .vortex_reader_factory
            .create_reader(&file.object_meta, &session)?;

        let reader =
            InstrumentedReadAt::new_with_labels(reader, metrics_registry.as_ref(), labels.clone());

        let mut file_pruning_predicate = self.file_pruning_predicate.as_ref().map(Arc::clone);
        let expr_adapter_factory = Arc::clone(&self.expr_adapter_factory);
        let file_metadata_cache = self.file_metadata_cache.as_ref().map(Arc::clone);
        let segment_cache = self.segment_cache.as_ref().map(Arc::clone);
        let object_store_url = Arc::clone(&self.object_store_url);

        let unified_file_schema = Arc::clone(self.table_schema.file_schema());
        let batch_size = self.batch_size;
        let limit = self.limit;
        let layout_reader = Arc::clone(&self.layout_readers);
        let bound_filters = Arc::clone(&self.bound_filters);
        let natural_split_ranges = Arc::clone(&self.natural_split_ranges);
        let has_output_ordering = self.has_output_ordering;
        let scan_concurrency = self.scan_concurrency;

        let expr_convertor = Arc::clone(&self.expression_convertor);
        let projection_pushdown = self.projection_pushdown;
        let runtime_access_plan_provider =
            self.runtime_access_plan_provider.as_ref().map(Arc::clone);
        let runtime_predicate = self.filter.as_ref().map(Arc::clone);
        let key_column = self.key_column.as_ref().map(Arc::clone);
        let proven_true = self.proven_true.clone();

        // Replace column access for partition columns with literals
        let literal_value_cols: std::collections::HashMap<String, ScalarValue> = self
            .table_schema
            .table_partition_cols()
            .iter()
            .map(|f| f.name())
            .cloned()
            .zip(file.partition_values.clone())
            .collect();

        if !literal_value_cols.is_empty() {
            projection = projection.try_map_exprs(|expr| {
                replace_columns_with_literals(Arc::clone(&expr), &literal_value_cols)
            })?;
            // `FilePruner` evaluates its predicate against the file schema, which
            // has no partition columns, so it expects them already folded to this
            // file's values.
            file_pruning_predicate = file_pruning_predicate
                .map(|p| replace_columns_with_literals(p, &literal_value_cols))
                .transpose()?;
        }

        // Only a scan with a runtime provider can be asked to evaluate a conjunct
        // over the whole file; building the evaluator reads nothing.
        let conjunct_evaluator: Option<Arc<dyn VortexConjunctEvaluator>> =
            runtime_access_plan_provider.as_ref().map(|_| {
                Arc::new(FileConjunctEvaluator {
                    session: session.clone(),
                    reader_factory: Arc::clone(&self.vortex_reader_factory),
                    file: file.clone(),
                    metrics_registry: Arc::clone(&metrics_registry),
                    labels: labels.clone(),
                    file_metadata_cache: file_metadata_cache.as_ref().map(Arc::clone),
                    segment_cache: segment_cache.as_ref().map(Arc::clone),
                    object_store_url: Arc::clone(&object_store_url),
                    layout_readers: Arc::clone(&layout_reader),
                    natural_split_ranges: Arc::clone(&natural_split_ranges),
                    expr_adapter_factory: Arc::clone(&expr_adapter_factory),
                    unified_file_schema: Arc::clone(&unified_file_schema),
                    expr_convertor: Arc::clone(&expr_convertor),
                    literal_value_cols: literal_value_cols.clone(),
                    concurrency: whole_file_concurrency(&file, scan_concurrency),
                }) as Arc<dyn VortexConjunctEvaluator>
            });

        // The provider sees the original predicate. Fold the same partition
        // values into the scan filter and any conjuncts it registers.
        let replace_partition_columns = move |expr| {
            if literal_value_cols.is_empty() {
                Ok(expr)
            } else {
                replace_columns_with_literals(expr, &literal_value_cols)
            }
        };
        let filter = runtime_predicate
            .clone()
            .map(&replace_partition_columns)
            .transpose()?;

        Ok(async move {
            // A key lookup on a file whose key blocks are already cached is decided
            // here, before the file is opened. A file with no block that can hold the
            // key is skipped. Otherwise the file pruner is not built: its statistics
            // cannot rule out a key the blocks hold, and a predicate that is not
            // dynamic gives it nothing to re-check while the file is read.
            let early_key_ranges = match (key_column.as_ref(), filter.as_ref(), &file.range) {
                (Some(column), Some(predicate), None) if !contains_dynamic_filter(predicate) => {
                    match key_equality(predicate, column, &unified_file_schema) {
                        Some(key) => key_blocks::cached_key_blocks(
                            &object_store_url,
                            &file.object_meta,
                            column,
                        )
                        .await
                        .map(|blocks| blocks.candidate_ranges(key)),
                        None => None,
                    }
                }
                _ => None,
            };
            if early_key_ranges.as_ref().is_some_and(Vec::is_empty) {
                return Ok(stream::empty().boxed());
            }

            // Create FilePruner when we have a predicate and either dynamic expressions
            // or file statistics available. The pruner can eliminate files without
            // opening them based on:
            // - Partition column values (e.g., date=2024-01-01)
            // - File-level statistics (min/max values per column)
            let mut file_pruner = file_pruning_predicate
                .filter(|_| early_key_ranges.is_none())
                .filter(|p| {
                    // Only create pruner if we have dynamic expressions or file statistics
                    // to work with. Static predicates without stats won't benefit from pruning.
                    contains_dynamic_filter(p) || file.has_statistics()
                })
                .and_then(|predicate| {
                    FilePruner::try_new(
                        Arc::clone(&predicate),
                        &unified_file_schema,
                        &file_with_footer_bounds_for_pruning(&file),
                        Count::default(),
                    )
                });

            // Check if this file should be pruned based on statistics/partition values.
            // Returns empty stream if file can be skipped entirely.
            if let Some(file_pruner) = file_pruner.as_mut()
                && file_pruner.should_prune()?
            {
                return Ok(stream::empty().boxed());
            }

            let runtime_access_plan =
                match (runtime_access_plan_provider.as_ref(), conjunct_evaluator.as_ref()) {
                    (Some(provider), Some(evaluator)) => {
                        // Per open, never shared through the layout reader cache.
                        file.extensions.insert(ConjunctCaches::default());
                        provider
                            .runtime_access_plan_for_file(
                                &file,
                                runtime_predicate.as_ref(),
                                evaluator,
                            )
                            .await
                    }
                    _ => None,
                };

            // A runtime index may prove that this file has no candidate rows. Return
            // before opening the Vortex footer or constructing its layout reader.
            // Consulted only once the cheaper checks above kept the file: a
            // provider may evaluate a conjunct over the whole file to answer.
            if runtime_access_plan
                .as_deref()
                .is_some_and(VortexAccessPlan::is_empty)
            {
                return Ok(stream::empty().boxed());
            }

            // Conjuncts the runtime plan decides are left out of this file's filter:
            // every row its selection reads already satisfies them, so their columns
            // are not read to evaluate them again.
            let decided = runtime_access_plan
                .as_deref()
                .map_or_default(VortexAccessPlan::decided_conjuncts);
            let dropped_decided_conjuncts = !decided.is_empty()
                && runtime_predicate
                    .as_ref()
                    .is_some_and(|predicate| holds_any_conjunct(predicate, decided));
            let filter = match runtime_predicate.as_ref() {
                Some(predicate) if dropped_decided_conjuncts => {
                    without_conjuncts(predicate, decided)
                        .map(&replace_partition_columns)
                        .transpose()?
                }
                _ => filter,
            };

            let vxf = open_vortex_file(
                &session,
                reader,
                &file,
                &metrics_registry,
                labels,
                segment_cache.as_ref(),
                &object_store_url,
                file_metadata_cache.as_ref(),
            )
            .await?;

            // This is the expected arrow types of the actual columns in the file, which might have different types
            // from the unified logical schema or miss
            let this_file_schema = Arc::new(calculate_physical_schema(
                vxf.dtype(),
                &unified_file_schema,
                &session.arrow(),
            )?);

            let projected_physical_schema = projection.project_schema(&unified_file_schema)?;

            let expr_adapter = expr_adapter_factory.create(
                Arc::clone(&unified_file_schema),
                Arc::clone(&this_file_schema),
            )?;

            let simplifier = PhysicalExprSimplifier::new(&this_file_schema);

            // Adapting to the file's schema can introduce casts and literals
            // for missing columns. Simplify after adaptation in every path.
            let rewrite_for_file = |expr| simplifier.simplify(expr_adapter.rewrite(expr)?);
            let filter = filter.map(rewrite_for_file).transpose()?;
            let projection = projection.try_map_exprs(rewrite_for_file)?;

            let ProcessedProjection {
                scan_projection,
                leftover_projection,
                pushed_down: projection_pushdown,
            } = if projection_pushdown {
                expr_convertor.split_projection(
                    projection.clone(),
                    &this_file_schema,
                    &projected_physical_schema,
                )?
            } else {
                // When projection pushdown is disabled, read only the required columns
                // and apply the full projection after the scan.
                expr_convertor.no_pushdown_projection(projection.clone(), &this_file_schema)?
            };

            // The schema of the stream returned from the vortex scan.
            // We use a reference schema for types that don't roundtrip (Dictionary, Utf8, etc.).
            // The scan takes the projection bound to the file's type; a point read
            // optimizes the unbound projection against that type before binding it.
            let bound_scan_projection = scan_projection.bind(vxf.dtype()).map_err(|e| {
                exec_datafusion_err!("Couldn't get the dtype for the underlying Vortex scan: {e}")
            })?;
            let scan_dtype = bound_scan_projection.dtype().clone();

            // When projection pushdown is enabled, the scan outputs the projected columns.
            // When disabled, the scan outputs raw columns and the projection is applied after.
            let scan_reference_schema = if projection_pushdown {
                projected_physical_schema
            } else {
                // Build schema from the raw columns being read
                let column_indices = projection.column_indices();
                let fields: Vec<_> = column_indices
                    .into_iter()
                    .map(|idx| this_file_schema.field(idx).clone())
                    .collect();
                Schema::new_with_metadata(fields, this_file_schema.metadata().clone())
            };
            let stream_schema =
                calculate_physical_schema(&scan_dtype, &scan_reference_schema, &session.arrow())?;

            let leftover_projection = leftover_projection
                .try_map_exprs(|expr| reassign_expr_columns(expr, &stream_schema))?;
            let projector = leftover_projection.make_projector(&stream_schema)?;

            // We share our layout readers with others partitions in the scan, so we can only need to read each layout in each file once.
            let mut layout_reader =
                shared_layout_reader(&layout_reader, &file.object_meta.location, &vxf)?;

            let byte_range = match &file.range {
                Some(range) => {
                    let start = u64::try_from(range.start)
                        .map_err(|_| exec_datafusion_err!("Vortex file range start is negative"))?;
                    let end = u64::try_from(range.end)
                        .map_err(|_| exec_datafusion_err!("Vortex file range end is negative"))?;
                    if start >= end || vxf.row_count() == 0 {
                        return Ok(stream::empty().boxed());
                    }
                    (start != 0 || end < file.object_meta.size).then_some(start..end)
                }
                None => None,
            };
            // Once another partition has chosen the splits, a range that owns none returns
            // before the filter is prepared, rather than reporting a pushdown failure it will
            // never act on.
            if let Some(byte_range) = &byte_range
                && let Some(splits) = natural_split_ranges.get(&file.object_meta.location)
                && split_aligned_row_range(byte_range.clone(), &splits).is_none()
            {
                return Ok(stream::empty().boxed());
            }

            // An equality on the key column of a whole-file scan can only match inside
            // the file's key blocks that hold the key: none means the file has no match,
            // and a few are read directly below instead of scanned. A dynamic filter
            // changes after the file opens, so it keeps the scan.
            let planned_access_plan = file.extensions.get::<VortexAccessPlan>();
            let key_ranges = match (key_column.as_ref(), filter.as_ref(), &file.range) {
                _ if early_key_ranges.is_some() => early_key_ranges,
                // An index already chose the rows, so finding blocks would read the
                // whole key column for nothing. A runtime plan does not count: it can
                // come from another column and select most of the file.
                _ if planned_access_plan.is_some_and(VortexAccessPlan::names_rows) => None,
                (Some(column), Some(predicate), None) if !contains_dynamic_filter(predicate) => {
                    match key_equality(predicate, column, &this_file_schema) {
                        Some(key) => key_blocks::key_blocks(
                            &layout_reader,
                            &session,
                            &object_store_url,
                            &file.object_meta,
                            column,
                        )
                        .await
                        .map(|blocks| blocks.candidate_ranges(key)),
                        None => None,
                    }
                }
                _ => None,
            };
            if key_ranges.as_ref().is_some_and(Vec::is_empty) {
                return Ok(stream::empty().boxed());
            }

            // Stats-layout pruning chain (Vortex 0.74 `FileStatsLayoutReader` / zoned
            // `StatFn`). The conjuncts collected here are translated to a Vortex
            // `Expression` and handed to `ScanBuilder::with_some_filter` below. Inside
            // Vortex the zoned layout reader rewrites that expression into a stats
            // predicate (`Expression::falsify`) and prunes whole zones whose min/max
            // can't satisfy it (`ZoneMap::prune`). Dynamic hash-join filters (the
            // InList fragments produced by the native dynamic-filter pass) flow through
            // the same path: `collect_vortex_pushdown_conjunct` unwraps
            // `DynamicFilterPhysicalExpr` via `.current()` at file-open time (not plan
            // build time), and Vortex's `PruningResult::mask()` re-derives the zone mask
            // whenever the dynamic expression's version advances — so a build side that
            // populates after the scan starts still prunes zones. `VortexAccessPlan` only
            // adds a row `Selection`; it does not bypass this filter, so stats pruning
            // still engages under position-delete scans. Filters Vortex can't translate
            // (`skipped_dynamic`) are dropped here but still feed the coarser per-file
            // `FilePruner`/`PrunableStream` above.
            let mut followed = Vec::new();
            let filter = filter
                .and_then(|f| {
                    // Verify that all filters we've accepted from DataFusion get pushed down.
                    // This will only fail if the user has not configured a suitable
                    // PhysicalExprAdapterFactory on the file source to handle rewriting the
                    // expression to handle missing/reordered columns in the Vortex file.

                    let PushdownConjuncts {
                        pushed,
                        pushed_from_dynamic,
                        unpushed,
                        skipped_dynamic,
                        dynamic_filters,
                    } = match split_vortex_pushdown_conjuncts(
                        expr_convertor.as_ref(),
                        &f,
                        &this_file_schema,
                    ) {
                        Ok(conjuncts) => conjuncts,
                        Err(err) => return Some(Err(err)),
                    };

                    if !unpushed.is_empty() {
                        tracing::debug!(filters = ?unpushed, "VortexSource accepted filters that could not be pushed down");
                        return Some(Err(exec_datafusion_err!("VortexSource accepted but failed to push {} filters; configure a PhysicalExprAdapterFactory that can rewrite missing or reordered columns before pushdown", unpushed.len())));
                    }

                    if !skipped_dynamic.is_empty() {
                        tracing::debug!(filters = ?skipped_dynamic, "Skipping dynamic filter fragments that Vortex can't push down");
                    }

                    // A conjunct the file's own statistics prove TRUE for every row
                    // removes nothing from this file, so its scan leaves it out and
                    // reads none of the columns only it references. When every
                    // conjunct is left out, the file is read unfiltered.
                    let pushed = match vxf.file_stats() {
                        Some(stats) => proven_true.retain_unproven(
                            &file.object_meta.location,
                            pushed,
                            &pushed_from_dynamic,
                            &FileFacts {
                                schema: &this_file_schema,
                                stats,
                                row_count: vxf.row_count(),
                                session: &session,
                            },
                        ),
                        None => pushed,
                    };

                    if let Some(caches) = file.extensions.get::<ConjunctCaches>() {
                        layout_reader = match caches.bind(
                            Arc::clone(&layout_reader),
                            &pushed,
                            expr_convertor.as_ref(),
                            &this_file_schema,
                            |conjunct| rewrite_for_file(replace_partition_columns(conjunct)?),
                        ) {
                            Ok(reader) => reader,
                            Err(err) => return Some(Err(err)),
                        };
                    }
                    followed = dynamic_filters
                        .iter()
                        .filter_map(|dynamic_filter| {
                            bound_filters.live_sources.first_key_bound(&expr_convertor, dynamic_filter, &this_file_schema)
                        })
                        .collect();
                    match make_vortex_predicate(expr_convertor.as_ref(), &pushed, &this_file_schema) {
                        Ok(predicate) => predicate.map(Ok),
                        Err(err) => Some(Err(err)),
                    }
                })
                .transpose()?;
            // The scan takes the filter bound to the file's type, and with it each dynamic
            // filter to follow; a point read splits and optimizes the unbound filter before
            // binding each conjunct, and takes what a dynamic filter said at the open.
            let bound_filter = and_collect(filter.iter().cloned().chain(followed))
                .map(|predicate| bound_filters.bind(predicate, vxf.dtype(), &session))
                .transpose()
                .map_err(|e| exec_datafusion_err!("Failed to bind the Vortex filter to the file's type: {e}"))?;
            let filter = bound_filter;

            // A point read needs the whole filter in Vortex form and no row selection: a
            // planning-time or runtime access plan (deleted rows, say) is applied by the
            // scan builder, which a point read does not use.
            let point_read = key_ranges.filter(|ranges| {
                filter.is_some()
                    && ranges.len() <= POINT_READ_MAX_RANGES
                    && ranges.iter().map(|range| range.end - range.start).sum::<u64>()
                        <= POINT_READ_MAX_ROWS
                    && planned_access_plan.is_none()
                    && runtime_access_plan.is_none()
            });

            let stream_target_field = Field::new_struct("", stream_schema.fields().clone(), false);
            let batches = if let Some(ranges) = point_read
                && let Some(predicate) = filter.as_ref()
            {
                #[cfg(test)]
                tests::record_point_read();
                point_read_stream(
                    layout_reader,
                    session,
                    ranges,
                    predicate,
                    &scan_projection,
                    stream_target_field,
                )
                .map_err(|e| exec_datafusion_err!("Failed to create Vortex point read: {e}"))?
            } else {
                let (mut row_range, splits) = if let Some(byte_range) = byte_range {
                    let splits = natural_split_ranges_for_file(&natural_split_ranges, &file, || {
                        ScanBuilder::new(session.clone(), Arc::clone(&layout_reader))
                            .with_projection(bound_scan_projection.clone())
                            .with_some_filter(filter.clone())
                            .full_file_splits()
                    })?;
                    let Some(rows) = split_aligned_row_range(byte_range, &splits) else {
                        return Ok(stream::empty().boxed());
                    };
                    (Some(rows), Some(splits))
                } else {
                    // A whole file needs no alignment, but its evaluator may already have walked the layout.
                    let splits = conjunct_evaluator.as_ref().and_then(|_| {
                        natural_split_ranges
                            .get(&file.object_meta.location)
                            .map(|entry| Arc::clone(entry.value()))
                    });
                    (None, splits)
                };

                // Drop a split whose zones cannot satisfy the filter before the scan is
                // built. Vortex prunes these same zones inside the scan, but only after
                // `ScanBuilder::build` has optimized the projection and the filter
                // against the file's dtype — work a split that will read nothing should
                // not pay for, and which is repeated for every split the file is divided
                // into. A file is split by byte range for parallelism and each split
                // inherits the whole file's statistics, so `FilePruner` above cannot
                // separate them; only the zone map can.
                //
                // The pruning mask's false lanes are *proven* false for the expression,
                // so a file with no surviving row is a sound skip. The zone map it
                // reads is memoized on the layout reader, which `layout_readers` shares
                // with every other split of this file, so the read happens once per
                // file rather than once per split.
                //
                // The same proof trims the range to its first and last surviving row:
                // in a file sorted by the filtered column the matches are one slice,
                // and the scan would otherwise start a task for every split outside it.
                if let Some(predicate) = filter.as_ref() {
                    let prune_range = row_range
                        .clone()
                        .unwrap_or_else(|| 0..layout_reader.row_count());
                    let Some(range) = prune_at_open(
                        layout_reader.as_ref(),
                        &session,
                        predicate,
                        prune_range.clone(),
                    )
                    .await? else {
                        return Ok(stream::empty().boxed());
                    };

                    let before = prune_range.end - prune_range.start;
                    let mut kept = before;
                    if open_surviving_range() && range != prune_range {
                        kept = range.end - range.start;
                        row_range = Some(range);
                    }
                    record_open_range(before, kept);
                }

                // Built after the filter so we know whether there is one: a filtered scan
                // discards splits whose mask comes back empty, and deferring projection setup
                // keeps those splits from registering reads for the output columns. An
                // unfiltered scan has nothing to wait on, and its eager registration is what
                // lets the read driver coalesce adjacent splits, so it keeps the plain reader.
                let layout_reader: Arc<dyn LayoutReader> = if filter.is_some() {
                    Arc::new(DeferredProjectionReader::new(layout_reader))
                } else {
                    layout_reader
                };
                #[cfg(test)]
                tests::record_scan_built(filter.as_ref(), row_range.clone());

                let mut scan_builder = ScanBuilder::new(session.clone(), layout_reader);

                // A runtime plan narrows the planning-time plan rather than replacing
                // it, so rows the planning-time plan excludes (deleted rows, say) stay
                // excluded whatever the runtime provider returns.
                match (planned_access_plan, runtime_access_plan.as_deref()) {
                    (Some(planned), Some(runtime)) => {
                        scan_builder = planned.intersect(runtime).apply_to_builder(scan_builder);
                    }
                    (Some(plan), None) | (None, Some(plan)) => {
                        scan_builder = plan.apply_to_builder(scan_builder);
                    }
                    (None, None) => {}
                }

                if let Some(row_range) = row_range {
                    scan_builder = scan_builder.with_row_range(row_range);
                }
                if let Some(splits) = splits {
                    scan_builder = scan_builder
                        .with_natural_splits(Arc::clone(&splits.row_boundaries));
                }

                // `DataFusion` pushes a limit into this scan only when no filter is left above
                // it, so the limit counts the rows the scan returns. With a filter, the scan
                // counts the rows its predicate keeps and stops starting splits once the limit
                // is met, rather than decoding every split for the file stream to drop. Every
                // static conjunct is in the predicate (one that is not fails the open above),
                // except one the file's statistics or the runtime plan prove holds for every
                // row the scan reads, which drops none of them; a dynamic fragment left out
                // only prunes, so the rows it would drop are rows the scan may return.
                if let Some(limit) = limit {
                    scan_builder = scan_builder.with_limit(limit);
                }

                if let Some(concurrency) = scan_concurrency {
                    // Absolute, not per-worker: this count is charged to the query
                    // memory pool one decoded batch at a time, and it is capped
                    // against the process's CPU entitlement. The per-worker form
                    // multiplies by `available_parallelism`, which reports the
                    // machine's cores rather than the share a cgroup granted, so
                    // neither the charge nor the cap would mean what it says.
                    //
                    // A caller can set `Some(0)` without going through `resolve_scan_concurrency`.
                    scan_builder = scan_builder.with_absolute_concurrency(concurrency.max(1));
                }

                scan_builder
                    .with_scan_metrics(scan_metrics)
                    .with_projection(bound_scan_projection)
                    .with_some_filter(filter)
                    .with_ordered(has_output_ordering)
                    .map(move |chunk| {
                        let mut ctx = session.create_execution_ctx();
                        let arrow = chunk.execute_arrow(Some(&stream_target_field), &mut ctx)?;
                        Ok(RecordBatch::from(arrow.as_struct().clone()))
                    })
                    .into_stream()
                    .map_err(|e| exec_datafusion_err!("Failed to create Vortex stream: {e}"))?
                    .boxed()
            };
            let stream = batches
                .map_ok(move |rb| {
                    // We try and slice the stream into respecting datafusion's configured batch size.
                    stream::iter(
                        (0..rb.num_rows().div_ceil(batch_size * 2))
                            .flat_map(move |block_idx| {
                                let offset = block_idx * batch_size * 2;

                                // If we have less than two batches worth of rows left, we keep them together as a single batch.
                                if rb.num_rows() - offset < 2 * batch_size {
                                    let length = rb.num_rows() - offset;
                                    [Some(rb.slice(offset, length)), None].into_iter()
                                } else {
                                    let first = rb.slice(offset, batch_size);
                                    let second = rb.slice(offset + batch_size, batch_size);
                                    [Some(first), Some(second)].into_iter()
                                }
                            })
                            .flatten()
                            .map(Ok),
                    )
                })
                .map_err(move |e: VortexError| {
                    DataFusionError::External(Box::new(e.with_context(format!(
                        "Failed to read Vortex file: {}",
                        file.object_meta.location
                    ))))
                })
                .try_flatten()
                .map(move |batch| {
                    if projector.projection().as_ref().is_empty() {
                        batch
                    } else {
                        batch.and_then(|b| projector.project_batch(&b))
                    }
                })
                .boxed();

            if let Some(file_pruner) = file_pruner {
                Ok(PrunableStream::new(file_pruner, stream).boxed())
            } else {
                Ok(stream)
            }
        }
        .in_current_span()
        .boxed())
    }
}

/// The integer `column` must equal for `predicate` to hold: the literal of the first
/// conjunct comparing `column` for equality with an integer literal, on a column
/// whose type in `schema` has key blocks. `None` for any other predicate.
fn key_equality(predicate: &PhysicalExprRef, column: &str, schema: &Schema) -> Option<i64> {
    let data_type = schema.field_with_name(column).ok()?.data_type();
    if !key_blocks::is_indexable(data_type) {
        return None;
    }
    split_conjunction(predicate)
        .into_iter()
        .find_map(|conjunct| {
            let binary = conjunct.downcast_ref::<df_expr::BinaryExpr>()?;
            if *binary.op() != Operator::Eq {
                return None;
            }
            let (left, right) = (binary.left(), binary.right());
            let (key, literal) = match (
                left.downcast_ref::<df_expr::Column>(),
                right.downcast_ref::<df_expr::Literal>(),
            ) {
                (Some(key), Some(literal)) => (key, literal),
                _ => (
                    right.downcast_ref::<df_expr::Column>()?,
                    left.downcast_ref::<df_expr::Literal>()?,
                ),
            };
            if key.name() != column {
                return None;
            }
            key_blocks::integer_literal(literal.value())
        })
}

/// How many natural splits an evaluation over all of `file` runs at once: the
/// concurrency the scan gives one of its splits, times the number of splits a
/// byte range of this size divides the file into, so the evaluation runs as wide
/// as the scan of the whole file would have, and no wider than the scan's cap.
fn whole_file_concurrency(file: &PartitionedFile, scan_concurrency: Option<usize>) -> usize {
    let splits = file.range.as_ref().map_or(1, |range| {
        let len = u64::try_from(range.end.saturating_sub(range.start))
            .unwrap_or(1)
            .max(1);
        usize::try_from(file.object_meta.size.div_ceil(len)).unwrap_or(usize::MAX)
    });
    scan_concurrency
        .unwrap_or(1)
        .saturating_mul(splits)
        .clamp(1, cpu_budget::cpu_budget().scan_split_concurrency().max(1))
}

/// Whether any top-level conjunct of `predicate` is one of `conjuncts`.
fn holds_any_conjunct(predicate: &PhysicalExprRef, conjuncts: &[PhysicalExprRef]) -> bool {
    split_conjunction(predicate)
        .into_iter()
        .any(|conjunct| conjuncts.iter().any(|other| other == conjunct))
}

/// `predicate` without the top-level conjuncts in `conjuncts`, or `None` when it
/// has no other conjunct.
fn without_conjuncts(
    predicate: &PhysicalExprRef,
    conjuncts: &[PhysicalExprRef],
) -> Option<PhysicalExprRef> {
    let remaining: Vec<PhysicalExprRef> = split_conjunction(predicate)
        .into_iter()
        .filter(|conjunct| !conjuncts.iter().any(|other| other == *conjunct))
        .map(Arc::clone)
        .collect();
    (!remaining.is_empty()).then(|| conjunction(remaining))
}

/// Opens `file`, starting from its cached footer when the file metadata cache
/// holds a valid one, and caches the footer this open read otherwise.
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one of the scan's shared caches or the file's identity"
)]
pub(super) async fn open_vortex_file<R: VortexReadAt + Clone>(
    session: &VortexSession,
    reader: R,
    file: &PartitionedFile,
    metrics_registry: &Arc<dyn MetricsRegistry>,
    labels: Vec<Label>,
    segment_cache: Option<&Arc<SharedSegmentCache>>,
    object_store_url: &Arc<str>,
    file_metadata_cache: Option<&Arc<FileMetadataCache>>,
) -> DFResult<VortexFile> {
    let mut open_opts = session
        .open_options()
        .with_file_size(file.object_meta.size)
        .with_metrics_registry(Arc::clone(metrics_registry))
        .with_labels(labels);

    let mut path_cache = segment_cache.map(|cache| {
        cache.for_path(
            Arc::clone(object_store_url),
            file.object_meta.location.clone(),
        )
    });

    let mut footer_cached = false;
    if let Some(file_metadata_cache) = file_metadata_cache
        && let Some(entry) = file_metadata_cache.get(file.path())
        && entry.is_valid_for(&file.object_meta)
        && let Some(vortex_metadata) = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedVortexMetadata>()
    {
        path_cache = vortex_metadata.retain_session(path_cache);
        open_opts = open_opts.with_footer(vortex_metadata.footer().clone());
        footer_cached = true;
    }

    if let Some(cache) = path_cache {
        open_opts = open_opts.with_segment_cache(cache);
    }
    let vxf = open_opts
        .open_read(reader)
        .await
        .map_err(|e| exec_datafusion_err!("Failed to open Vortex file {e}"))?;

    // Keep the footer this open just read, under the listing's own
    // metadata, so the next open of the same file (another split of
    // this scan, or a later query) skips the footer read. A file whose
    // listing carries the recorded size and epoch mtime (see
    // `synthetic_object_meta`) is only ever rewritten under a new
    // path, so the size-and-mtime validity check cannot serve a stale
    // footer; a listing with real store mtimes invalidates on change.
    // Vortex puts complete segments covered by the initial read into a
    // supplied segment cache before returning from `open_read`, so a
    // cached footer can reuse those bytes. Without a segment cache,
    // preserve the uncached open when its initial read also supplies
    // row data that a footer-only cache entry would leave out.
    if !footer_cached
        && let Some(file_metadata_cache) = file_metadata_cache
        && (segment_cache.is_some()
            || can_cache_footer_after_open(vxf.footer(), file.object_meta.size))
    {
        cache_footer(
            file_metadata_cache,
            file.object_meta.clone(),
            Arc::new(CachedVortexMetadata::new(&vxf)),
            "open",
        );
    }
    Ok(vxf)
}

/// The layout reader of `vxf`, shared through `layout_readers` with every other
/// open of the same file while one is alive.
pub(super) fn shared_layout_reader(
    layout_readers: &DashMap<Path, Weak<dyn LayoutReader>>,
    path: &Path,
    vxf: &VortexFile,
) -> DFResult<Arc<dyn LayoutReader>> {
    match layout_readers.entry(path.clone()) {
        Entry::Occupied(mut occupied_entry) => {
            if let Some(reader) = occupied_entry.get().upgrade() {
                tracing::trace!("reusing layout reader for {}", occupied_entry.key());
                Ok(reader)
            } else {
                tracing::trace!("creating layout reader for {}", occupied_entry.key());
                let reader = vxf.layout_reader().map_err(|e| {
                    DataFusionError::Execution(format!("Failed to create layout reader: {e}"))
                })?;
                occupied_entry.insert(Arc::downgrade(&reader));
                Ok(reader)
            }
        }
        Entry::Vacant(vacant_entry) => {
            tracing::trace!("creating layout reader for {}", vacant_entry.key());
            let reader = vxf.layout_reader().map_err(|e| {
                DataFusionError::Execution(format!("Failed to create layout reader: {e}"))
            })?;
            vacant_entry.insert(Arc::downgrade(&reader));
            Ok(reader)
        }
    }
}

/// Reads the rows of `ranges` that satisfy `filter` straight from `reader`, one
/// range at a time and in row order.
///
/// Each range is evaluated the way a scan split is — every filter conjunct over
/// the range, then the projection of the rows that pass — without the work a
/// `ScanBuilder` does first: zone-map pruning across the whole file, split
/// planning, and preparing the scan on the blocking pool. That work is sized to
/// the file, and a key lookup has only a few blocks left to read.
fn point_read_stream(
    reader: Arc<dyn LayoutReader>,
    session: VortexSession,
    ranges: Vec<Range<u64>>,
    filter: &BoundExpression,
    projection: &Expression,
    target: Field,
) -> VortexResult<BoxStream<'static, VortexResult<RecordBatch>>> {
    let dtype = reader.dtype();
    let conjuncts: Arc<[BoundExpression]> = bound_conjuncts(&filter.optimize_recursive()?).into();
    // A projection of every field in file order is the root itself. The struct
    // reader rewrites a projection against its own expansion of the root before
    // partitioning it by field; handed `root()`, it has nothing to rewrite.
    let projection = if is_identity_projection(projection, dtype) {
        root().bind(dtype)?
    } else {
        projection.bind(dtype)?.optimize_recursive()?
    };
    let reads = ranges.into_iter().map(move |range| {
        read_range(
            Arc::clone(&reader),
            session.clone(),
            range,
            Arc::clone(&conjuncts),
            projection.clone(),
            target.clone(),
        )
    });
    Ok(stream::iter(reads)
        .buffered(POINT_READ_MAX_RANGES)
        .try_filter_map(|batch| async move { Ok(batch) })
        .boxed())
}

/// Whether `projection` selects every field of the non-nullable struct `dtype`,
/// in order and under its own name — the expansion of `root()` a struct reader
/// builds for `dtype`.
fn is_identity_projection(projection: &Expression, dtype: &DType) -> bool {
    !dtype.is_nullable()
        && dtype.as_struct_fields_opt().is_some_and(|fields| {
            *projection
                == pack(
                    fields
                        .names()
                        .iter()
                        .map(|name| (name.clone(), col(name.clone()))),
                    Nullability::NonNullable,
                )
        })
}

/// The conjuncts of a bound filter, in order: the operands of a tree of `AND`s.
pub(crate) fn bound_conjuncts(expr: &BoundExpression) -> Vec<BoundExpression> {
    let mut conjuncts = Vec::new();
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        if expr.as_opt::<Boolean>() == Some(&BooleanOperator::And) {
            pending.extend(expr.children().iter().rev());
        } else {
            conjuncts.push(expr.clone());
        }
    }
    conjuncts
}

async fn read_range(
    reader: Arc<dyn LayoutReader>,
    session: VortexSession,
    range: Range<u64>,
    conjuncts: Arc<[BoundExpression]>,
    projection: BoundExpression,
    target: Field,
) -> VortexResult<Option<RecordBatch>> {
    let rows = usize::try_from(range.end - range.start)
        .map_err(|_| vortex_err!("Vortex point read range exceeds usize"))?;
    // Each evaluation returns its input mask narrowed to the rows that pass.
    // Hold filter arrays across sequential conjuncts and into projection evaluation
    // so filtered-and-projected columns are fetched and decoded once per range.
    let filter_pin = FilterArrayPin::new();
    let mut mask = Mask::new_true(rows);
    for conjunct in conjuncts.iter() {
        mask = filter_pin
            .record(reader.filter_evaluation(&range, conjunct, MaskFuture::ready(mask))?)
            .await?;
        if mask.all_false() {
            return Ok(None);
        }
    }
    let array = reader
        .projection_evaluation(&range, &projection, MaskFuture::ready(mask))?
        .await?;
    drop(filter_pin);
    let mut ctx = session.create_execution_ctx();
    let arrow = array.execute_arrow(Some(&target), &mut ctx)?;
    let batch = arrow
        .as_struct_opt()
        .ok_or_else(|| vortex_err!("Vortex point read did not produce a struct array"))?;
    Ok(Some(RecordBatch::from(batch.clone())))
}

struct PushdownConjuncts {
    pushed: Vec<PhysicalExprRef>,
    /// Whether each entry of `pushed` came from a dynamic filter.
    pushed_from_dynamic: Vec<bool>,
    unpushed: Vec<PhysicalExprRef>,
    skipped_dynamic: Vec<PhysicalExprRef>,
    /// The dynamic filters themselves, which the scan follows while it reads the file.
    dynamic_filters: Vec<PhysicalExprRef>,
}

fn split_vortex_pushdown_conjuncts(
    expr_convertor: &dyn ExpressionConvertor,
    expr: &PhysicalExprRef,
    schema: &Schema,
) -> DFResult<PushdownConjuncts> {
    let mut conjuncts = PushdownConjuncts {
        pushed: Vec::new(),
        pushed_from_dynamic: Vec::new(),
        unpushed: Vec::new(),
        skipped_dynamic: Vec::new(),
        dynamic_filters: Vec::new(),
    };

    for conjunct in split_conjunction(expr).into_iter().cloned() {
        collect_vortex_pushdown_conjunct(expr_convertor, conjunct, schema, false, &mut conjuncts)?;
    }

    Ok(conjuncts)
}

fn collect_vortex_pushdown_conjunct(
    expr_convertor: &dyn ExpressionConvertor,
    expr: PhysicalExprRef,
    schema: &Schema,
    from_dynamic_filter: bool,
    conjuncts: &mut PushdownConjuncts,
) -> DFResult<()> {
    if let Some(dynamic_filter) = expr.downcast_ref::<df_expr::DynamicFilterPhysicalExpr>() {
        conjuncts.dynamic_filters.push(Arc::clone(&expr));
        let current = match dynamic_filter.current() {
            Ok(current) => current,
            Err(err) => {
                tracing::debug!(error = %err, filter = ?expr, "Skipping dynamic filter that is not ready for Vortex pushdown");
                conjuncts.skipped_dynamic.push(expr);
                return Ok(());
            }
        };
        for conjunct in split_conjunction(&current).into_iter().cloned() {
            if let Some(bound) = implied_single_column_bound(&conjunct) {
                collect_vortex_pushdown_conjunct(expr_convertor, bound, schema, true, conjuncts)?;
            }
            collect_vortex_pushdown_conjunct(expr_convertor, conjunct, schema, true, conjuncts)?;
        }
        return Ok(());
    }

    // Decline the *membership* (`InList`) conjunct of a hash-join dynamic filter.
    // Vortex evaluates an `InList` with the O(N×M) `list_contains` kernel per row, which
    // dominates scan time for large build-side lists.
    if from_dynamic_filter && expr.is::<df_expr::InListExpr>() {
        conjuncts.skipped_dynamic.push(expr);
        return Ok(());
    }

    if expr_convertor.can_be_pushed_down(&expr, schema) {
        conjuncts
            .pushed_from_dynamic
            .push(from_dynamic_filter || contains_dynamic_filter(&expr));
        conjuncts.pushed.push(expr);
    } else if from_dynamic_filter || contains_dynamic_filter(&expr) {
        conjuncts.skipped_dynamic.push(expr);
    } else {
        conjuncts.unpushed.push(expr);
    }

    Ok(())
}

/// The bound a disjunction implies on one column, when every alternative of it restricts
/// that column: each alternative's conditions on the column alone, joined by `OR`.
///
/// A top-K over several sort keys filters with `a > x OR (a = x AND b < y) OR ...`. The scan
/// evaluates that on the rows of every key column. `a > x OR a = x` follows from it, reads one
/// column, and lets the scan skip the zones whose statistics rule it out before it reads the
/// others.
///
/// `None` when an alternative does not restrict the column, and when the disjunction is the
/// bound already.
pub(super) fn implied_single_column_bound(expr: &PhysicalExprRef) -> Option<PhysicalExprRef> {
    let alternatives = split_disjunction(expr);
    if alternatives.len() < 2 {
        return None;
    }
    // The strict comparison on the leading key can follow the tie
    // cases. A single-column alternative determines the only possible
    // common key, even if a tie compares the secondary column first.
    let column = alternatives
        .iter()
        .find_map(|part| only_column_of(part))
        .or_else(|| {
            split_conjunction(alternatives[0])
                .into_iter()
                .find_map(only_column_of)
        })?;
    let mut bound: Vec<PhysicalExprRef> = Vec::new();
    let mut narrows = false;
    for alternative in alternatives {
        let conditions = split_conjunction(alternative);
        let on_column: Vec<PhysicalExprRef> = conditions
            .iter()
            .filter(|condition| only_column_of(condition).as_ref() == Some(&column))
            .map(|condition| Arc::clone(condition))
            .collect();
        if on_column.is_empty() {
            return None;
        }
        narrows |= on_column.len() < conditions.len();
        let part = conjunction(on_column);
        if !bound.iter().any(|kept| kept.as_ref() == part.as_ref()) {
            bound.push(part);
        }
    }
    if !narrows {
        return None;
    }
    bound.into_iter().reduce(|left, right| {
        Arc::new(df_expr::BinaryExpr::new(left, Operator::Or, right)) as PhysicalExprRef
    })
}

/// The column `expr` reads, when it reads exactly one.
pub(super) fn only_column_of(expr: &PhysicalExprRef) -> Option<df_expr::Column> {
    let mut columns = collect_columns(expr).into_iter();
    match (columns.next(), columns.next()) {
        (Some(column), None) => Some(column),
        _ => None,
    }
}

#[derive(Debug)]
pub(crate) struct NaturalSplits {
    pub(super) row_boundaries: Arc<[u64]>,
    assignment_bytes: Box<[u64]>,
}

impl NaturalSplits {
    fn new(row_boundaries: Vec<u64>, total_size: u64) -> Self {
        let row_count = row_boundaries.last().copied().unwrap_or_default();
        let assignment_bytes = row_boundaries
            .array_windows()
            .map(|&[start, end]| split_midpoint_to_byte(&(start..end), row_count, total_size))
            .collect();
        Self {
            row_boundaries: row_boundaries.into(),
            assignment_bytes,
        }
    }
}

// The first opener or conjunct evaluator chooses the fields. Every partition must use its
// boundaries for the byte ranges to cover each row exactly once.
pub(super) fn natural_split_ranges_for_file(
    natural_split_ranges: &DashMap<Path, Arc<NaturalSplits>>,
    file: &PartitionedFile,
    compute: impl FnOnce() -> VortexResult<Vec<u64>>,
) -> DFResult<Arc<NaturalSplits>> {
    let path = &file.object_meta.location;
    if let Some(splits) = natural_split_ranges.get(path) {
        return Ok(Arc::clone(splits.value()));
    }

    match natural_split_ranges.entry(path.clone()) {
        Entry::Occupied(entry) => Ok(Arc::clone(entry.get())),
        Entry::Vacant(entry) => {
            let boundaries = compute().map_err(|e| {
                exec_datafusion_err!("Failed to compute Vortex natural splits: {e}")
            })?;
            let splits = Arc::new(NaturalSplits::new(boundaries, file.object_meta.size));
            entry.insert(Arc::clone(&splits));
            Ok(splits)
        }
    }
}

/// Whether `expr` holds a dynamic filter (for example a hash-join or `TopK` bound), whose
/// value can change after planning.
pub(super) fn contains_dynamic_filter(expr: &PhysicalExprRef) -> bool {
    DynamicFilterTracking::classify(expr).contains_dynamic_filter()
}

/// Midpoint bytes are nondecreasing, so equal midpoints stay in the same partition.
fn split_aligned_row_range(byte_range: Range<u64>, splits: &NaturalSplits) -> Option<Range<u64>> {
    let first = splits
        .assignment_bytes
        .partition_point(|&byte| byte < byte_range.start);
    let end = splits
        .assignment_bytes
        .partition_point(|&byte| byte < byte_range.end);
    (first < end).then(|| splits.row_boundaries[first]..splits.row_boundaries[end])
}

fn split_midpoint_to_byte(split_range: &Range<u64>, row_count: u64, total_size: u64) -> u64 {
    let midpoint_row = split_range.start + (split_range.end - split_range.start) / 2;
    let midpoint_byte = (u128::from(midpoint_row) * u128::from(total_size)) / u128::from(row_count);

    u64::try_from(midpoint_byte).vortex_expect("midpoint byte projection should fit into u64")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::LazyLock;

    use arrow_schema::Field;
    use arrow_schema::Fields;
    use arrow_schema::SchemaRef;
    use datafusion::arrow::array::DictionaryArray;
    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::array::StructArray;
    use datafusion::arrow::array::record_batch;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::arrow::datatypes::TimeUnit;
    use datafusion::arrow::datatypes::UInt32Type;
    use datafusion::arrow::util::display::FormatOptions;
    use datafusion::arrow::util::pretty::pretty_format_batches_with_options;
    use datafusion::logical_expr::cast;
    use datafusion::logical_expr::col;
    use datafusion::logical_expr::ident;
    use datafusion::logical_expr::lit;
    use datafusion::physical_expr::planner::logical2physical;
    use datafusion::physical_expr_adapter::DefaultPhysicalExprAdapterFactory;
    use datafusion::scalar::ScalarValue;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions as df_expr;
    use datafusion_physical_expr::projection::ProjectionExpr;
    use futures::future::BoxFuture;
    use insta::assert_snapshot;
    use itertools::Itertools;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use parking_lot::Mutex;
    use roaring::RoaringTreemap;
    use rstest::rstest;
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Wake;
    use std::task::Waker;
    use vortex::VortexSessionDefault;
    use vortex::array::IntoArray;
    use vortex::array::arrays::ChunkedArray;
    use vortex::array::arrays::StructArray as VortexStructArray;
    use vortex::array::arrays::VarBinArray;
    use vortex::array::validity::Validity;
    use vortex::buffer::Buffer;
    use vortex::expr::ExactBoundExpr;
    use vortex::file::WriteOptionsSessionExt;
    use vortex::io::VortexWrite;
    use vortex::io::object_store::ObjectStoreWrite;
    use vortex::io::runtime::AbortHandle;
    use vortex::io::runtime::AbortHandleRef;
    use vortex::io::runtime::Executor;
    use vortex::io::runtime::Handle;
    use vortex::io::session::RuntimeSessionExt;
    use vortex::metrics::DefaultMetricsRegistry;
    use vortex::scan::selection::Selection;
    use vortex::session::VortexSession;

    use super::*;
    use crate::CachedTerm;
    use crate::KnownRows;
    use crate::RecordRows;
    use crate::VortexAccessPlan;
    use crate::convert::exprs::DefaultExpressionConvertor;
    use crate::persistent::reader::DefaultVortexReaderFactory;

    // A synchronous test may initialize the session before a Tokio runtime is active.
    static SESSION: LazyLock<VortexSession> =
        LazyLock::new(|| VortexSession::default().with_tokio());

    #[test]
    fn bound_conjuncts_split_and_but_keep_or() -> anyhow::Result<()> {
        let schema = Schema::new(vec![Field::new("OrderId", DataType::Int32, false)]);
        let id = ident("OrderId");
        let predicate = id
            .clone()
            .gt(lit(0))
            .and(id.clone().lt(lit(10)))
            .and(id.clone().eq(lit(2)).or(id.eq(lit(7))));
        let filter = make_vortex_predicate(
            &DefaultExpressionConvertor::default(),
            &[logical2physical(&predicate, &schema)],
            &schema,
        )?
        .expect("non-empty filter")
        .bind(&SESSION.arrow().from_arrow_schema(&schema)?)?;
        let conjuncts = bound_conjuncts(&filter);
        assert_eq!(conjuncts.len(), 3);
        assert_eq!(conjuncts[2].as_opt::<Boolean>(), Some(&BooleanOperator::Or));
        Ok(())
    }

    #[rstest]
    #[case(0..3, 10, vec![0, 2, 5, 10], Some(0..2))]
    #[case(3..7, 10, vec![0, 2, 5, 10], Some(2..5))]
    #[case(1..8, 10, vec![0, 1, 9, 10], Some(1..9))]
    #[case(1..4, 16, vec![0, 1, 2, 3, 4], None)]
    fn test_split_aligned_row_range(
        #[case] byte_range: Range<u64>,
        #[case] total_size: u64,
        #[case] boundaries: Vec<u64>,
        #[case] expected: Option<Range<u64>>,
    ) {
        assert_eq!(
            split_aligned_row_range(byte_range, &NaturalSplits::new(boundaries, total_size)),
            expected
        );
    }

    #[test]
    fn test_split_aligned_ranges_cover_splits_exactly_once() {
        let splits = NaturalSplits::new(vec![0, 1, 4, 10, 13], 16);
        let byte_ranges = [0..4, 4..8, 8..12, 12..16];

        let assigned = byte_ranges
            .into_iter()
            .filter_map(|byte_range| split_aligned_row_range(byte_range, &splits))
            .collect::<Vec<_>>();

        assert_eq!(assigned, vec![0..4, 4..10, 10..13]);
        assert_eq!(
            assigned
                .iter()
                .map(|range| range.end - range.start)
                .sum::<u64>(),
            13
        );

        for range in &assigned {
            assert!(splits.row_boundaries.contains(&range.start));
            assert!(splits.row_boundaries.contains(&range.end));
        }

        for (left, right) in assigned.iter().tuple_windows() {
            assert_eq!(left.end, right.start);
        }
    }

    async fn write_arrow_to_vortex(
        object_store: Arc<dyn ObjectStore>,
        path: &str,
        rb: RecordBatch,
    ) -> anyhow::Result<u64> {
        let schema = rb.schema();
        let array = SESSION.arrow().from_arrow_record_batch(rb, &schema)?;
        let path = Path::parse(path)?;

        let mut write = ObjectStoreWrite::new(object_store, &path).await?;
        let summary = SESSION
            .write_options()
            .write(&mut write, array.to_array_stream())
            .await?;
        write.shutdown().await?;

        Ok(summary.size())
    }

    /// Writes an ascending `i32` filter column plus a payload column, chunked.
    ///
    /// Chunk boundaries of the columns a scan reads are its natural splits,
    /// and a byte range owns whole natural splits. The payload is what keeps
    /// those chunks apart: an ascending `i32` column alone compresses to a
    /// couple of KiB, and the layout writer then emits it as a single split
    /// that no byte range can tile, so a scan must read the payload to see them.
    async fn write_chunked_ascending(
        object_store: Arc<dyn ObjectStore>,
        path: &str,
        chunks: u32,
        rows_per_chunk: u32,
    ) -> anyhow::Result<u64> {
        let ascending = (0..chunks)
            .map(|chunk| {
                (0..rows_per_chunk)
                    .map(|row| i32::try_from(chunk * rows_per_chunk + row).expect("row fits i32"))
                    .collect::<Buffer<_>>()
                    .into_array()
            })
            .collect::<ChunkedArray>()
            .into_array();
        let payload = (0..chunks)
            .map(|chunk| {
                VarBinArray::from(
                    (0..rows_per_chunk)
                        .map(|row| format!("{chunk}-{row}-{}", "x".repeat(48)))
                        .collect::<Vec<_>>(),
                )
                .into_array()
            })
            .collect::<ChunkedArray>()
            .into_array();
        let table = VortexStructArray::try_new(
            ["a", "p"].into(),
            vec![ascending, payload],
            (chunks * rows_per_chunk) as usize,
            Validity::NonNullable,
        )?;

        let path = Path::parse(path)?;
        let mut write = ObjectStoreWrite::new(object_store, &path).await?;
        let summary = SESSION
            .write_options()
            .write(&mut write, table.into_array().to_array_stream())
            .await?;
        write.shutdown().await?;
        Ok(summary.size())
    }

    thread_local! {
        /// Splits that reached scan construction on this thread.
        ///
        /// A split the zone map rejects returns before `ScanBuilder::new`, so
        /// this is what separates "the split was skipped" from "the scan ran
        /// and matched nothing". Row counts cannot: the scan prunes the same
        /// zones itself and returns the same rows either way, so a test with
        /// only that oracle stays green if the skip is deleted. Thread-local
        /// rather than global because tests run in parallel, and each
        /// `#[tokio::test]` polls its opener on its own thread.
        static SCANS_BUILT: Cell<usize> = const { Cell::new(0) };
        static LAST_SCAN_FILTER: Cell<Option<ExactBoundExpr>> = const { Cell::new(None) };
        static SCAN_RANGE: Cell<Option<Range<u64>>> = const { Cell::new(None) };
        pub(super) static SURVIVING_RANGE: Cell<Option<bool>> = const { Cell::new(None) };
    }

    type PruningCalls = Vec<(BoundExpression, Range<u64>)>;

    thread_local! {
        pub(super) static PER_CONDITION: Cell<Option<bool>> = const { Cell::new(None) };
        static PRUNING_CALLS: Cell<Option<PruningCalls>> = const { Cell::new(None) };
    }

    pub(super) fn record_open_pruning(predicate: &BoundExpression, range: &Range<u64>) {
        if let Some(mut calls) = PRUNING_CALLS.take() {
            calls.push((predicate.clone(), range.clone()));
            PRUNING_CALLS.set(Some(calls));
        }
    }

    /// Called from `VortexOpener::open` immediately before a scan is built.
    pub(super) fn record_scan_built(filter: Option<&BoundExpression>, range: Option<Range<u64>>) {
        SCAN_RANGE.set(range);
        SCANS_BUILT.with(|built| built.set(built.get() + 1));
        LAST_SCAN_FILTER.set(filter.cloned().map(ExactBoundExpr));
    }

    thread_local! {
        /// Files this thread read with a point read instead of a scan.
        static POINT_READS: Cell<usize> = const { Cell::new(0) };
    }

    /// Called from `VortexOpener::open` when a file is read with a point read.
    pub(super) fn record_point_read() {
        POINT_READS.with(|reads| reads.set(reads.get() + 1));
    }

    /// Point reads since the last call, resetting the count.
    fn take_point_reads() -> usize {
        POINT_READS.with(|reads| reads.replace(0))
    }

    /// Scans built since the last call, resetting the count.
    fn take_scans_built() -> usize {
        SCANS_BUILT.with(|built| built.replace(0))
    }

    fn make_opener(
        object_store: Arc<dyn ObjectStore>,
        table_schema: TableSchema,
        filter: Option<PhysicalExprRef>,
    ) -> VortexOpener {
        let metrics_registry = Arc::new(DefaultMetricsRegistry::default());
        VortexOpener {
            partition: 1,
            session: SESSION.clone(),
            vortex_reader_factory: Arc::new(DefaultVortexReaderFactory::new(object_store, false)),
            projection: ProjectionExprs::from_indices(&[0], table_schema.file_schema()),
            filter,
            file_pruning_predicate: None,
            expr_adapter_factory: Arc::new(DefaultPhysicalExprAdapterFactory),
            table_schema,
            batch_size: 100,
            limit: None,
            scan_metrics: ScanMetrics::new(metrics_registry.as_ref()),
            metrics_registry,
            layout_readers: Default::default(),
            bound_filters: Arc::default(),
            natural_split_ranges: Default::default(),
            has_output_ordering: false,
            expression_convertor: Arc::new(DefaultExpressionConvertor::default()),
            file_metadata_cache: None,
            segment_cache: None,
            object_store_url: Arc::from("memory:///"),
            projection_pushdown: false,
            scan_concurrency: None,
            runtime_access_plan_provider: None,
            key_column: None,
            proven_true: ProvenTrue::new(Default::default(), &DefaultMetricsRegistry::default(), 0),
        }
    }

    #[tokio::test]
    async fn scan_filter_identity_across_splits_files_and_dynamic_updates() -> anyhow::Result<()> {
        use crate::VortexSource;
        use datafusion::arrow::datatypes::Int32Type;
        use datafusion_common::config::ConfigOptions;
        use datafusion_datasource::file::FileSource;
        use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
        use datafusion_execution::object_store::ObjectStoreUrl;

        const ROWS: i32 = 262_144;
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let batch = record_batch!(
            ("OrderId", Int32, (0..ROWS).collect::<Vec<_>>()),
            (
                "Payload",
                Utf8,
                (0..ROWS)
                    .map(|id| format!("payload-{id}"))
                    .collect::<Vec<_>>()
            )
        )?;
        let size = write_arrow_to_vortex(Arc::clone(&store), "first.vortex", batch.clone()).await?;
        let mut files = byte_splits("first.vortex", size, 2);
        let size =
            write_arrow_to_vortex(Arc::clone(&store), "second.vortex", batch.clone()).await?;
        files.push(PartitionedFile::new("second.vortex", size));
        let size = write_arrow_to_vortex(Arc::clone(&store), "narrow.vortex", batch.project(&[0])?)
            .await?;
        files.push(PartitionedFile::new("narrow.vortex", size));

        let predicate = |limit| {
            let id = ident("OrderId");
            // The file's statistics prove neither bound of the range pair, so both
            // reach the scan, which merges such a pair into a `between`.
            logical2physical(
                &id.clone()
                    .lt(lit(limit))
                    .or(id.clone().eq(lit(ROWS - 2)))
                    .and(id.clone().gt_eq(lit(1)))
                    .and(id.lt(lit(ROWS - 1))),
                &batch.schema(),
            )
        };
        let dynamic = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            vec![Arc::new(df_expr::Column::new("OrderId", 0))],
            predicate(3),
        ));
        let base = VortexSource::new(TableSchema::from(batch.schema()), SESSION.clone());
        let plan = |filter: PhysicalExprRef| -> DFResult<_> {
            let source = base
                .try_pushdown_filters(vec![filter], &ConfigOptions::default())?
                .updated_node
                .expect("pushing the filter should update the source")
                .with_batch_size(8192);
            let mut config =
                FileScanConfigBuilder::new(ObjectStoreUrl::parse("memory:///")?, source);
            for file in &files {
                config = config.with_file(file.clone());
            }
            Ok(config.build())
        };
        let scan = plan(Arc::clone(&dynamic) as PhysicalExprRef)?;
        let other_scan = plan(predicate(3))?;
        let sibling = plan(Arc::clone(&dynamic) as PhysicalExprRef)?;
        let mut filters = Vec::new();
        for (config, partition, update, expected) in [
            (&scan, 0, None, &[1, 2][..]),
            (&scan, 1, None, &[ROWS - 2]),
            (&scan, 2, None, &[1, 2, ROWS - 2]),
            (&scan, 3, None, &[1, 2, ROWS - 2]),
            (&scan, 2, Some(2), &[1, ROWS - 2]),
            (&other_scan, 2, None, &[1, 2, ROWS - 2]),
            (&sibling, 2, None, &[1, ROWS - 2]),
        ] {
            if let Some(limit) = update {
                dynamic.update(predicate(limit))?;
            }
            let mut stream = config
                .file_source
                .create_file_opener(Arc::clone(&store), config, partition)?
                .open(files[partition].clone())?
                .await?;
            filters.push(LAST_SCAN_FILTER.take().expect("a filtered scan was built"));
            let mut ids = Vec::new();
            while let Some(batch) = stream.try_next().await? {
                ids.extend_from_slice(batch.column(0).as_primitive::<Int32Type>().values());
            }
            ids.sort_unstable();
            assert_eq!(ids, expected);
        }
        for filter in &filters {
            assert!(filter.0.contains::<Between>()?, "the range pair is merged");
            assert_eq!(
                ExactBoundExpr(find_between(filter.0.clone())?),
                *filter,
                "the scan's range merge must keep the tree"
            );
        }
        assert_eq!(filters[0], filters[1], "byte ranges must share a tree");
        assert_eq!(filters[0], filters[2], "equal file types must share a tree");
        assert_ne!(
            filters[2], filters[3],
            "a file of another type needs its own tree"
        );
        for (path, own, other) in [
            ("second.vortex", &filters[2], &filters[3]),
            ("narrow.vortex", &filters[3], &filters[2]),
        ] {
            let file = SESSION
                .open_options()
                .open_object_store(&store, Path::parse(path)?)
                .await?;
            assert!(
                own.0.is_root_bound_to(file.dtype()),
                "{path} is scanned with a tree bound to its own type"
            );
            assert!(
                !other.0.is_root_bound_to(file.dtype()),
                "{path} has a type of its own"
            );
        }
        assert_ne!(
            filters[2], filters[4],
            "a changed snapshot needs a new tree"
        );
        assert_ne!(filters[2], filters[5], "separate scans own their bindings");
        assert_ne!(
            filters[4], filters[6],
            "separate scans of the same dynamic filter own their bindings"
        );
        Ok(())
    }

    fn counting_session() -> (VortexSession, impl Fn() -> usize) {
        use std::sync::atomic::AtomicUsize;
        use vortex::expr::stats::rewrite::StatsRewriteRule;
        use vortex::scalar_fn::ScalarFnId;

        // Vortex runs all registered rules on a cache miss. Contribute no proof so
        // that only the built-in rules decide which rows the scan can skip.
        #[derive(Debug, Default)]
        struct RewriteMisses(AtomicUsize);

        impl StatsRewriteRule for RewriteMisses {
            fn scalar_fn_id(&self) -> ScalarFnId {
                Compare.id()
            }

            fn falsify(
                &self,
                _expr: &BoundExpression,
                _session: &VortexSession,
            ) -> VortexResult<Option<BoundExpression>> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            }

            fn satisfy(
                &self,
                _expr: &BoundExpression,
                _session: &VortexSession,
            ) -> VortexResult<Option<BoundExpression>> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            }
        }

        let session = VortexSession::default();
        let counter = Arc::new(RewriteMisses::default());
        session.stats().register_rewrite_ref(counter.clone());
        (session, move || counter.0.load(Ordering::Relaxed))
    }

    #[tokio::test]
    async fn scan_reuses_stats_rewrites_across_files() -> anyhow::Result<()> {
        use crate::VortexSource;
        use datafusion_common::config::ConfigOptions;
        use datafusion_datasource::file::FileSource;
        use datafusion_datasource::file_scan_config::FileScanConfig;
        use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
        use datafusion_execution::object_store::ObjectStoreUrl;

        let (session, misses) = counting_session();
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let mut files = Vec::new();
        for id in 1..=4 {
            let path = format!("orders-{id}.vortex");
            let batch = record_batch!(
                ("OrderId", Int32, vec![-1, 0, id]),
                ("Threshold", Int32, vec![1, 0, 0])
            )?;
            let expected = batch.slice(2, 1);
            let size = write_arrow_to_vortex(Arc::clone(&store), &path, batch).await?;
            files.push((PartitionedFile::new(path, size), expected));
        }

        // Both outcomes occur in every file. Comparing two columns keeps pruning
        // at file scope, avoiding a separate rewrite in each column reader.
        let schema = files[0].1.schema();
        let filter = logical2physical(&ident("OrderId").gt(ident("Threshold")), &schema);
        let base = VortexSource::new(TableSchema::from(schema), session);
        let plan = || -> DFResult<_> {
            let source = base
                .try_pushdown_filters(vec![Arc::clone(&filter)], &ConfigOptions::default())?
                .updated_node
                .expect("pushing the filter should update the source")
                .with_batch_size(8192);
            let mut config =
                FileScanConfigBuilder::new(ObjectStoreUrl::parse("memory:///")?, source);
            for (file, _) in &files {
                config = config.with_file(file.clone());
            }
            Ok(config.build())
        };
        let check_file = async |scan: &FileScanConfig, partition: usize| -> anyhow::Result<()> {
            let (file, expected) = &files[partition];
            let batches = scan
                .file_source
                .create_file_opener(Arc::clone(&store), scan, partition)?
                .open(file.clone())?
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(
                batches,
                std::slice::from_ref(expected),
                "partition {partition}"
            );
            Ok(())
        };

        let scan = plan()?;
        assert_eq!(misses(), 0);
        check_file(&scan, 0).await?;
        let first = misses();
        assert!(first > 0, "the first file must trigger a stats rewrite");
        for partition in 1..files.len() {
            check_file(&scan, partition).await?;
            assert_eq!(
                misses(),
                first,
                "partition {partition} must reuse the rewrites"
            );
        }

        let other_scan = plan()?;
        assert_eq!(misses(), first);
        check_file(&other_scan, 0).await?;
        assert!(
            misses() > first,
            "a separate scan must rewrite its own tree"
        );
        Ok(())
    }

    #[tokio::test]
    async fn scan_rewrites_a_column_filter_once_per_file() -> anyhow::Result<()> {
        use datafusion::arrow::datatypes::Int32Type;

        const ROWS: usize = 262_144;
        // Vortex's per-file column reader rewrites its own derived predicate once.
        const COLUMN_REWRITES_PER_FILE: usize = 1;

        let (session, misses) = counting_session();
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        // The payload keeps the file splittable. Only its first and last rows match.
        let mut ids = vec![0; ROWS];
        ids[0] = 1;
        ids[ROWS - 1] = 2;
        let batch = record_batch!(
            ("OrderId", Int32, ids),
            (
                "Payload",
                Utf8,
                (0..ROWS)
                    .map(|id| format!("payload-{id}"))
                    .collect::<Vec<_>>()
            )
        )?;
        let schema = batch.schema();
        let size = write_arrow_to_vortex(Arc::clone(&store), "first.vortex", batch).await?;
        let mut files = byte_splits("first.vortex", size, 2);
        for (path, id) in [("second.vortex", 3), ("third.vortex", 4)] {
            let batch = record_batch!(
                ("OrderId", Int32, vec![-1, 0, id]),
                ("Payload", Utf8, vec!["a", "b", "c"])
            )?;
            let size = write_arrow_to_vortex(Arc::clone(&store), path, batch).await?;
            files.push(PartitionedFile::new(path, size));
        }

        let filter = logical2physical(&ident("OrderId").gt(lit(0)), &schema);
        let mut opener = make_opener(store, TableSchema::from(Arc::clone(&schema)), Some(filter));
        opener.session = session;
        opener.projection = ProjectionExprs::from_indices(&[0, 1], &schema);
        opener.file_pruning_predicate = opener.filter.clone();

        // As in VortexSource, partition openers share the scan's bindings and weak reader map.
        let check_file = async |partition: usize, expected: i32| -> anyhow::Result<_> {
            let file = &files[partition];
            let mut split = opener.clone();
            split.partition = partition;
            let mut stream = split.open(file.clone())?.await?;
            let reader = split
                .layout_readers
                .get(&file.object_meta.location)
                .and_then(|entry| entry.upgrade())
                .expect("an open scan holds its layout reader");
            let mut ids = Vec::new();
            while let Some(batch) = stream.try_next().await? {
                ids.extend(batch.column(0).as_primitive::<Int32Type>().iter());
            }
            assert_eq!(ids, [Some(expected)], "partition {partition}");
            Ok(reader)
        };

        // Hold the reader across sequential drains as overlapping splits do in a scan.
        let first_reader = check_file(0, 1).await?;
        let first = misses();
        assert!(first > 0, "the first split must trigger a stats rewrite");
        let second_reader = check_file(1, 2).await?;
        assert!(Arc::ptr_eq(&first_reader, &second_reader));
        assert_eq!(misses(), first, "the second split must reuse the rewrites");

        for (partition, expected) in [(2, 3), (3, 4)] {
            let before = misses();
            check_file(partition, expected).await?;
            let after = misses();
            assert!(
                (before..=before + COLUMN_REWRITES_PER_FILE).contains(&after),
                "partition {partition}: only the column reader may add a rewrite ({before} -> {after})"
            );
        }
        Ok(())
    }

    #[test]
    fn bound_filters_share_a_tree_between_racing_opens_and_drop_the_oldest() -> anyhow::Result<()> {
        use std::sync::Barrier;
        use vortex::dtype::PType;
        use vortex::dtype::StructFields;

        const RACING_OPENS: usize = 8;
        const RACE_ROUNDS: usize = 200;
        let dtype = DType::Struct(
            StructFields::new(
                ["a"].into(),
                vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let bind = |filters: &BoundFilters, bound: usize| -> anyhow::Result<ExactBoundExpr> {
            let predicate = vortex::expr::gt(
                vortex::expr::col("a"),
                vortex::expr::lit(i32::try_from(bound)?),
            );
            Ok(ExactBoundExpr(filters.bind(predicate, &dtype, &SESSION)?))
        };

        // A fresh store per round, so every round starts with all opens missing.
        let race = || -> anyhow::Result<(BoundFilters, ExactBoundExpr)> {
            let filters = BoundFilters::default();
            let barrier = Barrier::new(RACING_OPENS);
            let mut raced = std::thread::scope(|scope| {
                let opens: Vec<_> = (0..RACING_OPENS)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            bind(&filters, 0)
                        })
                    })
                    .collect();
                opens
                    .into_iter()
                    .map(|open| open.join().expect("the binding thread should not panic"))
                    .collect::<anyhow::Result<Vec<_>>>()
            })?;
            let first = raced.pop().expect("every open returns a tree");
            for tree in &raced {
                assert_eq!(*tree, first, "racing opens must end with one tree");
            }
            Ok((filters, first))
        };
        for _ in 1..RACE_ROUNDS {
            race()?;
        }
        let (filters, first) = race()?;
        let bind = |bound: usize| bind(&filters, bound);

        for bound in 1..BoundFilters::CAPACITY {
            bind(bound)?;
        }
        assert_eq!(bind(0)?, first, "a full store still holds its oldest entry");
        bind(BoundFilters::CAPACITY)?;
        assert_eq!(
            filters.entries.read().bindings.len(),
            BoundFilters::CAPACITY
        );
        assert_ne!(bind(0)?, first, "one entry past capacity drops the oldest");
        assert_eq!(
            filters.entries.read().bindings.len(),
            BoundFilters::CAPACITY
        );
        Ok(())
    }

    #[tokio::test]
    async fn scan_metrics_are_shared_across_file_opens() -> anyhow::Result<()> {
        use crate::VortexSource;
        use datafusion_datasource::file::FileSource;
        use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
        use datafusion_execution::object_store::ObjectStoreUrl;
        use vortex::metrics::MetricValue;

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let batch = record_batch!(("OrderId", Int32, vec![Some(1), None, Some(3)]))?;
        let source = VortexSource::new(TableSchema::from(batch.schema()), SESSION.clone());
        let scan = source.with_batch_size(100);
        for (path, attempted) in [("first.vortex", 1), ("second.vortex", 2)] {
            let size = write_arrow_to_vortex(Arc::clone(&store), path, batch.clone()).await?;
            let file = PartitionedFile::new(path, size);
            let config =
                FileScanConfigBuilder::new(ObjectStoreUrl::parse("memory:///")?, Arc::clone(&scan))
                    .with_file(file.clone())
                    .build();
            let batches = scan
                .create_file_opener(Arc::clone(&store), &config, 0)?
                .open(file)?
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(batches, std::slice::from_ref(&batch));
            let metrics = source
                .metrics_registry()
                .snapshot()
                .into_iter()
                .filter(|metric| metric.name().starts_with("scan."))
                .collect::<Vec<_>>();
            assert_eq!(metrics.len(), 5);
            let attempts = metrics
                .iter()
                .find(|metric| metric.name() == "scan.file_scans.attempted")
                .expect("file scan counter");
            let MetricValue::Counter(counter) = attempts.value() else {
                panic!("expected a scan counter");
            };
            assert_eq!(counter.value(), attempted);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_open() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "part=1/file.vortex";
        let batch = record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)]))
            .expect("test record batch should build");
        let data_size =
            write_arrow_to_vortex(object_store.clone(), file_path, batch.clone()).await?;

        let file_schema = batch.schema();
        let mut file = PartitionedFile::new(file_path.to_string(), data_size);
        file.partition_values = vec![ScalarValue::Int32(Some(1))];

        let table_schema = TableSchema::builder(file_schema.clone())
            .with_table_partition_cols(vec![Arc::new(Field::new("part", DataType::Int32, false))])
            .build();

        // filter matches partition value
        let filter = col("part").eq(lit(1));
        let filter = logical2physical(&filter, table_schema.table_schema());

        let opener = make_opener(object_store.clone(), table_schema.clone(), Some(filter));
        let stream = opener
            .open(file.clone())
            .expect("opener should open file with matching filter")
            .await
            .expect("opening matching-filter file should produce a stream");

        let data = stream.try_collect::<Vec<_>>().await?;
        let num_batches = data.len();
        let num_rows = data.iter().map(|rb| rb.num_rows()).sum::<usize>();

        assert_eq!((num_batches, num_rows), (1, 3));

        // filter doesn't matches partition value
        let filter = col("part").eq(lit(2));
        let filter = logical2physical(&filter, table_schema.table_schema());

        let opener = make_opener(object_store.clone(), table_schema.clone(), Some(filter));
        let stream = opener
            .open(file.clone())
            .expect("opener should open file with non-matching filter")
            .await
            .expect("opening non-matching-filter file should produce a stream");

        let data = stream.try_collect::<Vec<_>>().await?;
        let num_batches = data.len();
        let num_rows = data.iter().map(|rb| rb.num_rows()).sum::<usize>();
        assert_eq!((num_batches, num_rows), (0, 0));

        Ok(())
    }

    #[rstest]
    #[case::same_column("v")]
    #[case::different_columns("RowKey")]
    #[tokio::test]
    async fn scan_masks_rows_before_division(#[case] key: &str) -> anyhow::Result<()> {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "division.vortex";
        let values = (0..8192_i64).collect::<Vec<_>>();
        let batch = if key == "v" {
            record_batch!(("v", Int64, values))?
        } else {
            // The key keeps every 16th row starting at 5. Only 5 gives a positive quotient.
            let keys = values.iter().map(|v| v % 16).collect::<Vec<_>>();
            record_batch!(("v", Int64, values), ("RowKey", Int64, keys))?
        };
        let schema = batch.schema();
        let size = write_arrow_to_vortex(Arc::clone(&store), path, batch).await?;
        let predicate = ident(key)
            .eq(lit(5_i64))
            .and((lit(12_i64) / col("v")).gt(lit(0_i64)));
        let filter = logical2physical(&predicate, &schema);
        let opener = make_opener(store, TableSchema::from(schema), Some(filter));
        let batches = opener
            .open(PartitionedFile::new(path, size))?
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(batches, [record_batch!(("v", Int64, vec![5_i64]))?]);
        Ok(())
    }

    /// A scan concurrency of 0 reaches the scan as 1 (vortex-data/vortex#11834).
    ///
    /// `VortexOpener::scan_concurrency` is a public `Option<usize>`, so a caller
    /// can set `Some(0)` directly, bypassing `resolve_scan_concurrency`. Vortex
    /// rejects or stalls on a zero split concurrency, so the opener must clamp it
    /// to at least 1. The scan runs on its own task under a timeout, so a panic
    /// or a stalled scan fails the test rather than hanging it.
    #[tokio::test]
    async fn zero_scan_concurrency_is_clamped_to_one() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "zero_concurrency.vortex";
        let batch = record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)]))
            .expect("test record batch should build");
        let data_size =
            write_arrow_to_vortex(Arc::clone(&object_store), file_path, batch.clone()).await?;

        let table_schema = TableSchema::from(batch.schema());
        let mut opener = make_opener(object_store, table_schema, None);
        opener.scan_concurrency = Some(0);
        let file = PartitionedFile::new(file_path.to_string(), data_size);

        let scan =
            tokio::spawn(async move { opener.open(file)?.await?.try_collect::<Vec<_>>().await });
        let batches = tokio::time::timeout(std::time::Duration::from_secs(30), scan)
            .await
            .map_err(|_| anyhow::anyhow!("scan with scan_concurrency = 0 stalled"))?
            .map_err(|err| anyhow::anyhow!("scan with scan_concurrency = 0 panicked: {err}"))??;

        let num_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        assert_eq!(num_rows, 3);
        Ok(())
    }

    #[tokio::test]
    async fn projected_byte_partitions_return_every_row_once() -> anyhow::Result<()> {
        use datafusion::arrow::datatypes::Int32Type;

        const ROWS: i32 = 262_144;
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "projected.vortex";
        let batch = record_batch!(
            ("id", Int32, (0..ROWS).collect::<Vec<_>>()),
            (
                "payload",
                Utf8,
                (0..ROWS)
                    .map(|id| format!("payload-{id}"))
                    .collect::<Vec<_>>()
            )
        )?;
        let schema = TableSchema::from(batch.schema());
        let size = write_arrow_to_vortex(Arc::clone(&store), path, batch).await?;
        let mut opener = make_opener(store, schema, None);

        let whole =
            PartitionedFile::new(path.to_string(), size).with_range(0, i64::try_from(size)?);
        drop(opener.open(whole)?.await?);
        assert!(opener.natural_split_ranges.is_empty());

        let mut ids = Vec::new();
        for (partition, file) in byte_splits(path, size, 2).into_iter().enumerate() {
            opener.partition = partition;
            let before = ids.len();
            let mut stream = opener.open(file)?.await?;
            while let Some(batch) = stream.try_next().await? {
                assert_eq!(batch.num_columns(), 1);
                ids.extend_from_slice(batch.column(0).as_primitive::<Int32Type>().values());
            }
            assert!(ids.len() > before, "partition {partition} returned no rows");
        }
        ids.sort_unstable();
        assert!(ids.into_iter().eq(0..ROWS));
        Ok(())
    }

    /// Zone pruning must never drop a row the filter matches, split by split.
    ///
    /// Pruning is applied to the split's own row range, so it is sound only
    /// while that range is the one the scan would have read. A whole-file open
    /// cannot catch a mismatch between the two — both are then the whole file —
    /// so this tiles the file with byte-range splits the way `FileScanConfig`
    /// does, opens each, and aggregates.
    ///
    /// 65,536 ascending rows in 4,096-row chunks give zones disjoint ranges,
    /// which is what actually reaches the skip path. Every needle is owned by
    /// exactly one of the four byte splits and provably absent from the other
    /// three: the run asserts both halves, or a split silently returning
    /// nothing would read as success.
    #[tokio::test]
    async fn zone_pruning_keeps_every_matching_row_across_byte_splits() -> anyhow::Result<()> {
        const CHUNKS: u32 = 16;
        const ROWS_PER_CHUNK: u32 = 4_096;
        const ROWS: i32 = (CHUNKS * ROWS_PER_CHUNK) as i32;
        const SPLITS: usize = 4;

        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "zones.vortex";
        let data_size =
            write_chunked_ascending(object_store.clone(), file_path, CHUNKS, ROWS_PER_CHUNK)
                .await?;

        let file_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("p", DataType::Utf8, false),
        ]));
        let table_schema = TableSchema::from(file_schema);
        let splits = u64::try_from(SPLITS).expect("split count fits u64");
        let byte_splits: Vec<PartitionedFile> = (0..splits)
            .map(|i| {
                let start = data_size * i / splits;
                let end = data_size * (i + 1) / splits;
                PartitionedFile::new_with_range(
                    file_path.to_string(),
                    data_size,
                    i64::try_from(start).expect("split start fits i64"),
                    i64::try_from(end).expect("split end fits i64"),
                )
            })
            .collect();

        // Rows each split returns for `a = needle`, in split order.
        async fn rows_per_split(
            object_store: &Arc<dyn ObjectStore>,
            table_schema: &TableSchema,
            byte_splits: &[PartitionedFile],
            predicate: PhysicalExprRef,
        ) -> anyhow::Result<(Vec<usize>, usize)> {
            take_scans_built();
            // One opener over every split, as a scan partition does: the layout
            // reader and its zone map are shared between them.
            let mut opener = make_opener(
                Arc::clone(object_store),
                table_schema.clone(),
                Some(predicate),
            );
            // Only the payload has enough chunk boundaries to give all four partitions work.
            opener.projection = ProjectionExprs::from_indices(&[0, 1], table_schema.file_schema());
            let mut per_split = Vec::with_capacity(byte_splits.len());
            for split in byte_splits {
                let rows: usize = opener
                    .open(split.clone())
                    .expect("opener should open the split")
                    .await
                    .expect("opening should produce a stream")
                    .try_collect::<Vec<_>>()
                    .await?
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum();
                per_split.push(rows);
            }
            Ok((per_split, take_scans_built()))
        }

        // First row, both sides of a zone boundary, an interior value, last row.
        for needle in [0, 4_095, 4_096, 16_384, 32_768, ROWS - 1] {
            let filter = logical2physical(&col("a").eq(lit(needle)), table_schema.table_schema());
            let (per_split, scans_built) =
                rows_per_split(&object_store, &table_schema, &byte_splits, filter).await?;

            assert_eq!(
                per_split.iter().sum::<usize>(),
                1,
                "value {needle} is present once and must survive pruning; per split: {per_split:?}"
            );
            assert_eq!(
                per_split.iter().filter(|rows| **rows > 0).count(),
                1,
                "exactly one split owns {needle}; per split: {per_split:?}"
            );
            assert_eq!(
                scans_built,
                1,
                "only the split owning {needle} may reach scan construction; the other \
                 {} built a scan the zone map could have skipped",
                SPLITS - 1
            );
        }

        // Outside every zone's range: every split is skipped, nothing is returned.
        let filter = logical2physical(&col("a").eq(lit(ROWS + 1)), table_schema.table_schema());
        let (per_split, scans_built) =
            rows_per_split(&object_store, &table_schema, &byte_splits, filter).await?;
        assert!(
            per_split.iter().all(|rows| *rows == 0),
            "a value the file cannot hold must return no rows; per split: {per_split:?}"
        );
        assert_eq!(
            scans_built, 0,
            "no split may reach scan construction for a value the file cannot hold"
        );

        // Nothing prunable: the splits must still tile the file exactly, which is
        // what says the pruned range and the scanned range are the same range.
        let filter = logical2physical(&col("a").gt_eq(lit(0)), table_schema.table_schema());
        let (per_split, scans_built) =
            rows_per_split(&object_store, &table_schema, &byte_splits, filter).await?;
        assert_eq!(
            per_split.iter().sum::<usize>(),
            ROWS as usize,
            "byte splits must cover every row exactly once; per split: {per_split:?}"
        );
        assert_eq!(
            scans_built, SPLITS,
            "a filter that prunes nothing must leave every split to the scan"
        );

        Ok(())
    }

    const ZONE_ROWS: u64 = 8192;

    async fn write_tenant_file(
        store: &Arc<dyn ObjectStore>,
        tenants: u64,
        zones_per_tenant: u64,
    ) -> anyhow::Result<(SchemaRef, PartitionedFile, VortexFile)> {
        use datafusion::arrow::array::UInt64Array;
        use vortex::array::stream::ArrayStreamAdapter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("TenantId", DataType::UInt64, false),
            Field::new("EventTime", DataType::UInt64, false),
            Field::new("Body", DataType::Utf8, false),
        ]));
        let dtype = SESSION.arrow().from_arrow_schema(&schema)?;
        let batch_schema = Arc::clone(&schema);
        let zone_len = usize::try_from(ZONE_ROWS)?;
        let batches = stream::iter(0..tenants * zones_per_tenant).map(move |zone| {
            let start = zone % zones_per_tenant * ZONE_ROWS;
            let bodies = StringArray::from_iter_values((0..ZONE_ROWS).map(|row| {
                let id = zone * (ZONE_ROWS / 2) + row / 2;
                let marker = if id.is_multiple_of(4) { "abcx" } else { "defg" };
                format!("{marker}{}", format!("{id:016x}").repeat(16))
            }));
            let batch = RecordBatch::try_new(
                Arc::clone(&batch_schema),
                vec![
                    Arc::new(UInt64Array::from(vec![zone / zones_per_tenant; zone_len])),
                    Arc::new(UInt64Array::from_iter_values(start..start + ZONE_ROWS)),
                    Arc::new(bodies),
                ],
            )
            .map_err(|e| vortex_err!("{e}"))?;
            SESSION
                .arrow()
                .from_arrow_record_batch(batch, &batch_schema)
        });
        let path = "tenant.vortex";
        let mut write = ObjectStoreWrite::new(Arc::clone(store), &Path::from(path)).await?;
        let summary = SESSION
            .write_options()
            .write(&mut write, ArrayStreamAdapter::new(dtype, batches))
            .await?;
        write.shutdown().await?;
        let file = PartitionedFile::new(path, summary.size());
        let vxf = SESSION
            .open_options()
            .open_object_store(store, file.object_meta.location.clone())
            .await?;
        Ok((schema, file, vxf))
    }

    fn body_layout(vxf: &VortexFile) -> anyhow::Result<(usize, usize, usize)> {
        let root = vxf.footer().layout();
        let body = root
            .child_names()
            .zip(root.children()?)
            .find(|(name, _)| name.as_ref() == "Body")
            .expect("text column")
            .1;
        let data = body.children()?.into_iter().next().expect("zoned data");
        assert_eq!(data.encoding_id().as_ref(), "vortex.chunked");
        let mut nodes = 0;
        let mut dictionaries = 0;
        for node in body.depth_first_traversal() {
            nodes += 1;
            dictionaries += usize::from(node?.encoding_id().as_ref() == "vortex.dict");
        }
        Ok((data.nchildren(), nodes, dictionaries))
    }

    fn projected_ids(batches: &[RecordBatch]) -> impl Iterator<Item = u64> {
        use datafusion::arrow::datatypes::UInt64Type;

        batches.iter().flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<UInt64Type>()
                .values()
                .iter()
                .copied()
        })
    }

    #[tokio::test]
    async fn open_prunes_tenant_before_time_and_skips_undecidable_text() -> anyhow::Result<()> {
        use vortex::functions::like::Like;

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file, vxf) = write_tenant_file(&store, 4, 4).await?;
        let (chunks, _, _) = body_layout(&vxf)?;
        assert!(
            chunks > 1,
            "expected a multi-block Body, got {chunks} chunks"
        );
        let tenant = ident("TenantId").eq(lit(2_u64));
        let lower = ident("EventTime").gt_eq(lit(ZONE_ROWS));
        let upper = ident("EventTime").lt(lit(3 * ZONE_ROWS));
        let full = 0..16 * ZONE_ROWS;
        let slice = 8 * ZONE_ROWS..12 * ZONE_ROWS;
        let times = ZONE_ROWS..3 * ZONE_ROWS;
        for prefix in [false, true] {
            let text = ident("Body").like(lit(if prefix { "abc%" } else { "%x%" }));
            let predicate = if prefix {
                text.and(lower.clone())
                    .and(upper.clone())
                    .and(tenant.clone())
            } else {
                tenant
                    .clone()
                    .and(lower.clone())
                    .and(upper.clone())
                    .and(text)
            };
            let filter = logical2physical(&predicate, &schema);
            let mut opener = make_opener(
                Arc::clone(&store),
                TableSchema::from(Arc::clone(&schema)),
                Some(filter),
            );
            opener.projection = ProjectionExprs::from_indices(&[1], &schema);
            opener.has_output_ordering = true;
            // The two time bounds reach pruning as one range condition.
            let mut expected = vec![("equality", full.clone())];
            if prefix {
                expected.push(("text", slice.clone()));
            }
            expected.push(("range", slice.clone()));
            for enabled in [false, true] {
                PER_CONDITION.set(Some(enabled));
                SURVIVING_RANGE.set(Some(true));
                PRUNING_CALLS.set(Some(Vec::new()));
                let batches = opener
                    .open(file.clone())?
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?;
                let calls = PRUNING_CALLS.take().expect("pruning trace");
                let rows = projected_ids(&batches).collect_vec();
                assert_eq!(rows, times.clone().filter(|row| row % 8 < 2).collect_vec());
                assert_eq!(SCAN_RANGE.take(), Some(9 * ZONE_ROWS..11 * ZONE_ROWS));
                if enabled {
                    let trace = calls
                        .into_iter()
                        .map(|(expr, range)| {
                            let kind = if expr.is::<Between>() {
                                "range"
                            } else if expr.is::<Like>() {
                                "text"
                            } else {
                                let operator =
                                    expr.as_opt::<Compare>().map(CompareOptions::operator);
                                assert_eq!(operator, Some(CompareOperator::Eq));
                                "equality"
                            };
                            (kind, range)
                        })
                        .collect_vec();
                    assert_eq!(trace, expected, "prefix={prefix}");
                } else {
                    assert_eq!(calls.len(), 1);
                    assert_eq!(calls[0].1, full);
                    let conditions = bound_conjuncts(&calls[0].0);
                    assert_eq!(conditions.len(), 3);
                    assert!(conditions.iter().any(BoundExpression::is::<Like>));
                }
            }
        }

        PER_CONDITION.set(Some(true));
        // The text branch can match in any tenant, so the OR cannot prune on equality alone.
        let either = tenant.or(ident("Body").like(lit("%x%")));
        let filter = logical2physical(&either, &schema);
        let mut opener = make_opener(store, TableSchema::from(schema), Some(filter));
        opener.has_output_ordering = true;
        PRUNING_CALLS.set(Some(Vec::new()));
        let batches = opener.open(file)?.await?.try_collect::<Vec<_>>().await?;
        assert_eq!(PRUNING_CALLS.take(), Some(vec![]));
        assert_eq!(SCAN_RANGE.take(), None);
        let rows = projected_ids(&batches);
        let expected = full
            .filter(|id| slice.contains(id) || id % 8 < 2)
            .map(|id| id / (4 * ZONE_ROWS));
        assert!(rows.eq(expected));
        Ok(())
    }

    #[tokio::test]
    async fn open_preserves_rewrite_errors_even_when_equality_excludes_file() -> anyhow::Result<()>
    {
        use vortex::expr::stats::{StatsSessionExt, rewrite::StatsRewriteRule};
        use vortex::functions::like::Like;
        use vortex::scalar_fn::{ScalarFnId, ScalarFnVTable};

        #[derive(Debug)]
        struct FailedRewrite;
        impl StatsRewriteRule for FailedRewrite {
            fn scalar_fn_id(&self) -> ScalarFnId {
                Like.id()
            }

            fn falsify(
                &self,
                _: &BoundExpression,
                _: &VortexSession,
            ) -> VortexResult<Option<BoundExpression>> {
                Err(vortex_err!("injected LIKE rewrite failure"))
            }
        }

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "rewrite.vortex";
        let (schema, size) =
            write_keyed(Arc::clone(&store), path, "KeyId", vec![Some(1), Some(2)]).await?;
        let predicate = ident("KeyId").eq(lit(9_i64)).and(col("p").like(lit("%x%")));
        let filter = logical2physical(&predicate, &schema);
        let mut opener = make_opener(store, TableSchema::from(schema), Some(filter));
        opener.session = VortexSession::default();
        opener.session.stats().register_rewrite(FailedRewrite);
        for enabled in [false, true] {
            PER_CONDITION.set(Some(enabled));
            let result = opener.open(PartitionedFile::new(path, size))?.await;
            let Err(error) = result else {
                anyhow::bail!("missing reader rewrite error with per_condition={enabled}");
            };
            assert!(
                error.to_string().contains("injected LIKE rewrite failure"),
                "{error}"
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    fn process_cpu_us() -> u128 {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: the output buffer is writable and only read after a successful call.
        let result = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
        assert_eq!(
            result,
            0,
            "getrusage failed: {}",
            std::io::Error::last_os_error()
        );
        // SAFETY: getrusage initialized the buffer.
        let usage = unsafe { usage.assume_init() };
        [usage.ru_utime, usage.ru_stime]
            .into_iter()
            .map(|time| {
                u128::try_from(time.tv_sec).expect("nonnegative seconds") * 1_000_000
                    + u128::try_from(time.tv_usec).expect("nonnegative microseconds")
            })
            .sum()
    }

    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "release measurement of open-time zone pruning and complete scans"]
    async fn measure_open_prune_per_condition() -> anyhow::Result<()> {
        use std::time::Instant;

        const TENANTS: u64 = 64;
        const ZONES: u64 = 6;
        const TENANT: u64 = 32;
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let (schema, file, vxf) = write_tenant_file(&store, TENANTS, ZONES).await?;
        let (chunks, nodes, dictionaries) = body_layout(&vxf)?;
        println!(
            "tenants={TENANTS} rows={} bytes={} Body chunks={chunks} nodes={nodes} dictionaries={dictionaries}",
            vxf.row_count(),
            file.object_meta.size
        );
        assert!(chunks >= 300, "need several hundred text blocks");
        SURVIVING_RANGE.set(Some(true));
        for text in [true, false] {
            let mut predicate = ident("TenantId")
                .eq(lit(TENANT))
                .and(ident("EventTime").gt_eq(lit(ZONE_ROWS)))
                .and(ident("EventTime").lt(lit(3 * ZONE_ROWS)));
            if text {
                predicate = predicate.and(ident("Body").like(lit("%x%")));
            }
            let filter = logical2physical(&predicate, &schema);
            let bound = DefaultExpressionConvertor::default()
                .convert_predicate(filter.as_ref(), &schema)?
                .bind(vxf.dtype())?;
            let mut opener = make_opener(
                Arc::clone(&store),
                TableSchema::from(Arc::clone(&schema)),
                Some(filter),
            );
            opener.projection = ProjectionExprs::from_indices(&[1], &schema);
            opener.has_output_ordering = true;
            let start = (TENANT * ZONES + 1) * ZONE_ROWS;
            let expected = (ZONE_ROWS..3 * ZONE_ROWS)
                .filter(|row| !text || row % 8 < 2)
                .collect_vec();

            // Bracket the enabled arm with two independent baseline samples to expose noise.
            let mut samples: [[Vec<u128>; 4]; 3] = Default::default();
            for round in 0..=500 {
                for arm in [0, 1, 2, 2, 1, 0] {
                    PER_CONDITION.set(Some(arm == 1));
                    // Use a fresh reader for every probe so no open inherits cached block readers.
                    let reader = vxf.layout_reader()?;
                    let cpu = process_cpu_us();
                    let wall = Instant::now();
                    let range =
                        prune_at_open(reader.as_ref(), &SESSION, &bound, 0..vxf.row_count())
                            .await?;
                    let prune_wall = wall.elapsed().as_micros();
                    let prune_cpu = process_cpu_us() - cpu;
                    assert_eq!(range, Some(start..start + 2 * ZONE_ROWS));
                    drop(reader);

                    let cpu = process_cpu_us();
                    let wall = Instant::now();
                    let batches = opener
                        .open(file.clone())?
                        .await?
                        .try_collect::<Vec<_>>()
                        .await?;
                    let scan_wall = wall.elapsed().as_micros();
                    let scan_cpu = process_cpu_us() - cpu;
                    let rows = projected_ids(&batches);
                    assert!(rows.eq(expected.iter().copied()));
                    if round > 0 {
                        for (series, value) in samples[arm]
                            .iter_mut()
                            .zip([prune_wall, prune_cpu, scan_wall, scan_cpu])
                        {
                            series.push(value);
                        }
                    }
                }
            }
            println!(
                "text={text} rows_per_scan={} us_per_open as mean/p99: arm n prune_wall prune_cpu scan_wall scan_cpu",
                expected.len()
            );
            for (name, series) in ["off", "on", "off_repeat"].into_iter().zip(samples) {
                let n = series[0].len();
                let [pw, pc, sw, sc] = series.map(|mut times| {
                    times.sort_unstable();
                    let mean = times.iter().sum::<u128>() / n as u128;
                    format!("{mean}/{}", times[(n * 99).div_ceil(100) - 1])
                });
                println!("{name} {n} {pw} {pc} {sw} {sc}");
            }
        }
        Ok(())
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum RangeCase {
        Middle,
        SelectionAndLimit,
        BothEnds,
        CrossColumnOr,
        NoMatch,
    }

    #[rstest]
    #[case::middle(RangeCase::Middle)]
    #[case::selection_and_limit(RangeCase::SelectionAndLimit)]
    #[case::both_ends(RangeCase::BothEnds)]
    #[case::cross_column_or(RangeCase::CrossColumnOr)]
    #[case::no_match(RangeCase::NoMatch)]
    #[tokio::test]
    async fn surviving_range_preserves_matching_rows(
        #[case] case: RangeCase,
    ) -> anyhow::Result<()> {
        use datafusion::arrow::array::UInt64Array;

        // Each key occupies one default zone. Row IDs distinguish matches within a key.
        const ZONE: u64 = 8192;
        const ROWS: u64 = 16 * ZONE;
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "surviving-range.vortex";
        let schema = Arc::new(Schema::new(vec![
            Field::new("KeyId", DataType::UInt64, false),
            Field::new("RowId", DataType::UInt64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt64Array::from_iter_values((0..ROWS).map(|id| id / ZONE))),
                Arc::new(UInt64Array::from_iter_values(0..ROWS)),
            ],
        )?;
        let size = write_arrow_to_vortex(Arc::clone(&store), path, batch).await?;
        let first = 8 * ZONE;
        let middle = ident("KeyId").eq(lit(8_u64));
        let either = middle.clone().or(ident("RowId").lt(lit(ZONE)));
        let (predicate, narrowed, expected): (_, _, Vec<u64>) = match case {
            RangeCase::Middle | RangeCase::SelectionAndLimit => (
                middle.and(ident("RowId").lt(lit(10 * ZONE))),
                Some(first..first + ZONE),
                if case == RangeCase::SelectionAndLimit {
                    vec![first + 1, first + 3, first + 4]
                } else {
                    (first..first + ZONE).collect()
                },
            ),
            RangeCase::BothEnds => (
                ident("KeyId")
                    .eq(lit(0_u64))
                    .or(ident("KeyId").eq(lit(15_u64))),
                None,
                (0..ZONE).chain(ROWS - ZONE..ROWS).collect(),
            ),
            RangeCase::CrossColumnOr => (
                either,
                Some(0..first + ZONE),
                (0..ZONE).chain(first..first + ZONE).collect(),
            ),
            // Only the hole between the two matching zones is inside these bounds.
            RangeCase::NoMatch => (
                either
                    .and(ident("RowId").gt_eq(lit(ZONE)))
                    .and(ident("RowId").lt(lit(first))),
                None,
                vec![],
            ),
        };
        let table = TableSchema::from(Arc::clone(&schema));
        let filter = logical2physical(&predicate, table.table_schema());
        let mut opener = make_opener(store, table, Some(filter));
        opener.has_output_ordering = true;
        opener.projection = ProjectionExprs::from_indices(&[1], &schema);
        let mut file = PartitionedFile::new(path, size);
        let limited = case == RangeCase::SelectionAndLimit;
        if limited {
            // A nonzero byte split exercises file-relative selections and cached boundaries.
            file = PartitionedFile::new_with_range(
                path.to_string(),
                size,
                i64::try_from(size / 4)?,
                i64::try_from(size * 3 / 4)?,
            );
            opener.natural_split_ranges.insert(
                file.object_meta.location.clone(),
                Arc::new(NaturalSplits::new(
                    (0..=16).map(|i| i * ZONE).collect(),
                    size,
                )),
            );
            file.extensions.insert(
                VortexAccessPlan::default()
                    .with_selection(crate::exclude_by_index(&Buffer::from_iter([first]))),
            );
            opener.runtime_access_plan_provider = Some(Arc::new(LookupPlanProvider(
                Selection::ExcludeRoaring([first + 2].into_iter().collect()),
            )));
            opener.limit = Some(3);
        }

        for (enabled, per_condition) in [false, true].into_iter().cartesian_product([false, true]) {
            PER_CONDITION.set(Some(per_condition));
            SURVIVING_RANGE.set(Some(enabled));
            take_scans_built();
            let batches = opener
                .open(file.clone())?
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            SURVIVING_RANGE.set(None);
            PER_CONDITION.set(None);
            assert_eq!(take_scans_built(), usize::from(case != RangeCase::NoMatch));
            let range = if enabled {
                narrowed.clone()
            } else {
                limited.then_some(4 * ZONE..12 * ZONE)
            };
            assert_eq!(
                SCAN_RANGE.take(),
                range,
                "enabled={enabled}, per_condition={per_condition}"
            );
            let rows = projected_ids(&batches).collect_vec();
            assert_eq!(
                rows, expected,
                "enabled={enabled}, per_condition={per_condition}"
            );
        }
        Ok(())
    }

    /// Writes `keys` as a nullable `Int64` column `a`, plus a column `p` naming
    /// each row by its position, and returns the file's schema and size.
    async fn write_keyed(
        object_store: Arc<dyn ObjectStore>,
        path: &str,
        key_column: &str,
        keys: Vec<Option<i64>>,
    ) -> anyhow::Result<(SchemaRef, u64)> {
        use datafusion::arrow::array::Int64Array;

        let schema = Arc::new(Schema::new(vec![
            Field::new(key_column, DataType::Int64, true),
            Field::new("p", DataType::Utf8, false),
        ]));
        let positions: Vec<String> = (0..keys.len()).map(|row| format!("row-{row}")).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(StringArray::from(positions)),
            ],
        )?;
        let size = write_arrow_to_vortex(object_store, path, batch).await?;
        Ok((schema, size))
    }

    /// Reads `file` with `predicate`, projecting both columns, and returns the rows
    /// as sorted key and payload pairs because a scan may return splits in any order.
    async fn read_keyed(
        object_store: &Arc<dyn ObjectStore>,
        schema: &SchemaRef,
        file: &PartitionedFile,
        predicate: &datafusion::logical_expr::Expr,
        key_column: Option<&str>,
    ) -> anyhow::Result<Vec<(Option<i64>, String)>> {
        Ok(
            read_keyed_counting(object_store, schema, file, predicate, key_column, None)
                .await?
                .0,
        )
    }

    /// As [`read_keyed`], also returning how many conjuncts the file's
    /// statistics proved TRUE for every row, which its scan left out.
    async fn read_keyed_counting(
        object_store: &Arc<dyn ObjectStore>,
        schema: &SchemaRef,
        file: &PartitionedFile,
        predicate: &datafusion::logical_expr::Expr,
        key_column: Option<&str>,
        provider: Option<Arc<dyn VortexRuntimeAccessPlanProvider>>,
    ) -> anyhow::Result<(Vec<(Option<i64>, String)>, u64)> {
        use datafusion::arrow::array::Array;
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        use vortex::metrics::MetricValue;

        let table_schema = TableSchema::from(Arc::clone(schema));
        let filter = logical2physical(predicate, table_schema.table_schema());
        let mut opener = make_opener(Arc::clone(object_store), table_schema, Some(filter));
        opener.projection = ProjectionExprs::from_indices(&[0, 1], schema);
        opener.key_column = key_column.map(Arc::from);
        opener.runtime_access_plan_provider = provider;
        let registry = DefaultMetricsRegistry::default();
        opener.proven_true = ProvenTrue::new(Default::default(), &registry, 0);
        let batches = opener
            .open(file.clone())?
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let mut rows = Vec::new();
        for batch in &batches {
            let keys = batch.column(0).as_primitive::<Int64Type>();
            let positions = batch.column(1).as_string_view_opt().map_or_else(
                || {
                    batch
                        .column(1)
                        .as_string::<i32>()
                        .iter()
                        .map(|p| p.expect("p is not null").to_string())
                        .collect::<Vec<_>>()
                },
                |view| {
                    view.iter()
                        .map(|p| p.expect("p is not null").to_string())
                        .collect()
                },
            );
            for (row, position) in positions.into_iter().enumerate() {
                let key = (!keys.is_null(row)).then(|| keys.value(row));
                rows.push((key, position));
            }
        }
        rows.sort();
        let proven = registry
            .snapshot()
            .iter()
            .filter(|metric| metric.name() == crate::CONJUNCTS_PROVEN_TRUE_METRIC)
            .map(|metric| match metric.value() {
                MetricValue::Counter(counter) => counter.value(),
                _ => 0,
            })
            .sum();
        Ok((rows, proven))
    }

    /// Reads `file` with `predicate`, projecting only `p`, and returns its values.
    async fn read_positions(
        object_store: &Arc<dyn ObjectStore>,
        schema: &SchemaRef,
        file: &PartitionedFile,
        predicate: &datafusion::logical_expr::Expr,
        key_column: Option<&str>,
    ) -> anyhow::Result<Vec<String>> {
        use datafusion::arrow::util::display::ArrayFormatter;

        let table_schema = TableSchema::from(Arc::clone(schema));
        let filter = logical2physical(predicate, table_schema.table_schema());
        let mut opener = make_opener(Arc::clone(object_store), table_schema, Some(filter));
        opener.projection = ProjectionExprs::from_indices(&[1], schema);
        opener.key_column = key_column.map(Arc::from);
        let batches = opener
            .open(file.clone())?
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let mut values = Vec::new();
        for batch in &batches {
            assert_eq!(batch.num_columns(), 1, "only `p` is projected");
            let formatter = ArrayFormatter::try_new(batch.column(0), &FormatOptions::default())?;
            values.extend((0..batch.num_rows()).map(|row| formatter.value(row).to_string()));
        }
        values.sort();
        Ok(values)
    }

    /// A key lookup over a whole file reads only the blocks whose bounds hold the
    /// key, and must return exactly what the scan returns — for keys at block
    /// edges, a key stored twice, keys inside an all-null block, and keys the
    /// file cannot hold. The path counters are what show the point read ran:
    /// the rows alone would match even if every lookup fell back to the scan.
    #[tokio::test]
    async fn key_lookups_read_the_rows_the_scan_reads() -> anyhow::Result<()> {
        const BLOCK: i64 = 8_192;
        const ROWS: i64 = 5 * BLOCK + 100;

        // `a = row`, except: every 1000th key is null, block 1 is entirely null,
        // and row 30,000 (block 3) repeats key 24,000 (block 2).
        let keys: Vec<Option<i64>> = (0..ROWS)
            .map(|row| match row {
                30_000 => Some(24_000),
                _ if (BLOCK..2 * BLOCK).contains(&row) || row % 1_000 == 999 => None,
                _ => Some(row),
            })
            .collect();
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "key_lookups_read_the_rows_the_scan_reads.vortex";
        let (schema, size) = write_keyed(Arc::clone(&object_store), path, "a", keys).await?;
        let file = PartitionedFile::new(path.to_string(), size);

        // (key, rows expected, whether any block can hold it)
        let cases = [
            (0, 1, true),
            (24_000, 2, true),
            (999, 0, true),
            (BLOCK - 1, 1, true),
            // Only the all-null block spans 10,000.
            (10_000, 0, false),
            (2 * BLOCK, 1, true),
            // Row 30,000 holds 24,000, but block 3's bounds still hold 30,000.
            (30_000, 0, true),
            (ROWS - 1, 1, true),
            (ROWS, 0, false),
            (-1, 0, false),
        ];
        for (key, expected, candidate) in cases {
            let predicate = col("a").eq(lit(key));
            let scanned = read_keyed(&object_store, &schema, &file, &predicate, None).await?;
            take_scans_built();
            take_point_reads();
            let looked_up =
                read_keyed(&object_store, &schema, &file, &predicate, Some("a")).await?;
            assert_eq!(
                looked_up, scanned,
                "key {key}: point read and scan disagree"
            );
            assert_eq!(looked_up.len(), expected, "key {key}: {looked_up:?}");
            assert_eq!(
                (take_point_reads(), take_scans_built()),
                (usize::from(candidate), 0),
                "key {key}: a key some block can hold is read with a point read, and one \
                 no block can hold skips the file"
            );
        }

        // Every conjunct still applies: key 24,000 is stored twice, one row passes.
        let predicate = col("a")
            .eq(lit(24_000_i64))
            .and(col("p").eq(lit("row-30000")));
        let scanned = read_keyed(&object_store, &schema, &file, &predicate, None).await?;
        take_point_reads();
        let looked_up = read_keyed(&object_store, &schema, &file, &predicate, Some("a")).await?;
        assert_eq!(looked_up, scanned);
        assert_eq!(looked_up, vec![(Some(24_000), "row-30000".to_string())]);
        assert_eq!(take_point_reads(), 1);

        // A projection of some of the columns reads the same rows.
        for key in [0, ROWS - 1] {
            let predicate = col("a").eq(lit(key));
            let scanned = read_positions(&object_store, &schema, &file, &predicate, None).await?;
            take_point_reads();
            let looked_up =
                read_positions(&object_store, &schema, &file, &predicate, Some("a")).await?;
            assert_eq!(looked_up, scanned);
            assert_eq!(looked_up, vec![format!("row-{key}")]);
            assert_eq!(take_point_reads(), 1);
        }

        // Anything but an equality on the key keeps the scan.
        let predicate = col("a").gt_eq(lit(ROWS - 3));
        take_scans_built();
        take_point_reads();
        let looked_up = read_keyed(&object_store, &schema, &file, &predicate, Some("a")).await?;
        assert_eq!(looked_up.len(), 3, "{looked_up:?}");
        assert_eq!((take_point_reads(), take_scans_built()), (0, 1));

        Ok(())
    }

    #[derive(Debug)]
    struct LookupPlanProvider(Selection);

    #[async_trait::async_trait]
    impl VortexRuntimeAccessPlanProvider for LookupPlanProvider {
        async fn runtime_access_plan_for_file(
            &self,
            _file: &PartitionedFile,
            _predicate: Option<&PhysicalExprRef>,
            _evaluator: &Arc<dyn VortexConjunctEvaluator>,
        ) -> Option<Arc<VortexAccessPlan>> {
            Some(Arc::new(
                VortexAccessPlan::default().with_selection(self.0.clone()),
            ))
        }
    }

    // Regression test for #17710. A runtime plan may come from another column, so
    // it keeps the blocks, which later lookups use to skip whole files.
    #[rstest]
    #[case::planned_index("planned_index", crate::include_by_index(&Buffer::from_iter([2])), false, 0)]
    #[case::planned_roaring("planned_roaring", Selection::IncludeRoaring([2_u64].into_iter().collect()), false, 0)]
    #[case::runtime_index("runtime_index", crate::include_by_index(&Buffer::from_iter([2])), true, 1)]
    #[case::runtime_roaring("runtime_roaring", Selection::IncludeRoaring([2_u64].into_iter().collect()), true, 1)]
    #[tokio::test]
    async fn only_a_planned_include_skips_building_key_blocks(
        #[case] name: &str,
        #[case] selection: Selection,
        #[case] runtime: bool,
        #[case] builds: usize,
    ) -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = format!("only_a_planned_include_skips_building_key_blocks_{name}.vortex");
        let keys = vec![Some(42), None, Some(42), Some(99)];
        let (schema, size) = write_keyed(Arc::clone(&object_store), &path, "KeyId", keys).await?;
        let mut file = PartitionedFile::new(path, size);
        let provider = if runtime {
            Some(Arc::new(LookupPlanProvider(selection)) as Arc<dyn VortexRuntimeAccessPlanProvider>)
        } else {
            file.extensions
                .insert(VortexAccessPlan::default().with_selection(selection));
            None
        };
        let predicate = ident("KeyId").eq(lit(42_i64));
        let (rows, _) = read_keyed_counting(
            &object_store,
            &schema,
            &file,
            &predicate,
            Some("KeyId"),
            provider,
        )
        .await?;
        assert_eq!(rows, vec![(Some(42), "row-2".to_string())]);
        assert_eq!(key_blocks::take_builds(), builds, "key-block builds");
        assert_eq!((take_point_reads(), take_scans_built()), (0, 1));
        Ok(())
    }

    #[tokio::test]
    async fn a_key_lookup_builds_blocks_without_a_plan() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "a_key_lookup_builds_blocks_without_a_plan.vortex";
        let keys = vec![Some(11), None, Some(42)];
        let (schema, size) = write_keyed(Arc::clone(&object_store), path, "KeyId", keys).await?;
        let file = PartitionedFile::new(path.to_string(), size);
        let predicate = ident("KeyId").eq(lit(42_i64));

        let rows = read_keyed(&object_store, &schema, &file, &predicate, Some("KeyId")).await?;
        assert_eq!(rows, vec![(Some(42), "row-2".to_string())]);
        assert_eq!(key_blocks::take_builds(), 1);
        assert_eq!((take_point_reads(), take_scans_built()), (1, 0));
        Ok(())
    }

    #[rstest]
    #[case::index("index", crate::exclude_by_index(&Buffer::from_iter([2])))]
    #[case::roaring("roaring", Selection::ExcludeRoaring([2_u64].into_iter().collect()))]
    #[tokio::test]
    async fn an_exclude_plan_keeps_key_block_pruning(
        #[case] name: &str,
        #[case] selection: Selection,
    ) -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = format!("an_exclude_plan_keeps_key_block_pruning_{name}.vortex");
        let keys = vec![Some(11), None, Some(42)];
        let (schema, size) = write_keyed(Arc::clone(&object_store), &path, "KeyId", keys).await?;
        let mut file = PartitionedFile::new(path, size);
        file.extensions
            .insert(VortexAccessPlan::default().with_selection(selection));

        let deleted = ident("KeyId").eq(lit(42_i64));
        let rows = read_keyed(&object_store, &schema, &file, &deleted, Some("KeyId")).await?;
        assert!(rows.is_empty(), "{rows:?}");
        assert_eq!(key_blocks::take_builds(), 1);
        assert_eq!((take_point_reads(), take_scans_built()), (0, 1));

        let absent = ident("KeyId").eq(lit(0_i64));
        let rows = read_keyed(&object_store, &schema, &file, &absent, Some("KeyId")).await?;
        assert!(rows.is_empty(), "{rows:?}");
        assert_eq!(key_blocks::take_builds(), 0);
        assert_eq!((take_point_reads(), take_scans_built()), (0, 0));
        Ok(())
    }

    #[tokio::test]
    async fn an_include_plan_uses_cached_key_blocks_to_skip_a_file() -> anyhow::Result<()> {
        use object_store::ObjectStoreExt;

        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "an_include_plan_uses_cached_key_blocks_to_skip_a_file.vortex";
        let keys = vec![Some(11), None, Some(42)];
        let (schema, size) = write_keyed(Arc::clone(&object_store), path, "KeyId", keys).await?;
        let mut file = PartitionedFile::new(path.to_string(), size);
        let present = ident("KeyId").eq(lit(42_i64));
        let expected = vec![(Some(42), "row-2".to_string())];

        let rows = read_keyed(&object_store, &schema, &file, &present, Some("KeyId")).await?;
        assert_eq!(rows, expected);
        assert_eq!(key_blocks::take_builds(), 1);
        assert_eq!((take_point_reads(), take_scans_built()), (1, 0));

        file.extensions.insert(
            VortexAccessPlan::default()
                .with_selection(crate::include_by_index(&Buffer::from_iter([2]))),
        );
        let rows = read_keyed(&object_store, &schema, &file, &present, Some("KeyId")).await?;
        assert_eq!(rows, expected);
        assert_eq!(key_blocks::take_builds(), 0);
        assert_eq!((take_point_reads(), take_scans_built()), (0, 1));

        object_store.delete(&Path::from(path)).await?;
        let absent = ident("KeyId").eq(lit(0_i64));
        let rows = read_keyed(&object_store, &schema, &file, &absent, Some("KeyId")).await?;
        assert!(rows.is_empty(), "{rows:?}");
        assert_eq!(key_blocks::take_builds(), 0);
        assert_eq!((take_point_reads(), take_scans_built()), (0, 0));
        Ok(())
    }

    /// A conjunct the file's statistics prove TRUE for every row is left out
    /// beside a key lookup: the point read still runs on what remains, and a
    /// file read with no filter left keeps the scan. The rows match a scan of
    /// the same file without the key column, and the counts show the
    /// conjuncts left out and the path taken.
    #[tokio::test]
    async fn key_lookups_with_conjuncts_proven_true() -> anyhow::Result<()> {
        const BLOCK: i64 = 8_192;

        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "key_lookups_with_conjuncts_proven_true.vortex";
        let keys = (0..3 * BLOCK).map(Some).collect();
        let (schema, size) = write_keyed(Arc::clone(&object_store), path, "a", keys).await?;
        let file = PartitionedFile::new(path.to_string(), size);

        // (predicate, rows, conjuncts left out, point reads, scans)
        let cases = [
            // Every `p` is `row-N`, so `p >= 'row-'` holds for every row.
            (
                col("a").eq(lit(5_i64)).and(col("p").gt_eq(lit("row-"))),
                vec![(Some(5), "row-5".to_string())],
                1,
                1,
                0,
            ),
            (
                col("a").gt_eq(lit(0_i64)).and(col("a").eq(lit(BLOCK + 3))),
                vec![(Some(BLOCK + 3), format!("row-{}", BLOCK + 3))],
                1,
                1,
                0,
            ),
            // `p > 'row-1'` fails on `row-0` and `row-1`, so nothing is left out.
            (
                col("a").eq(lit(1_i64)).and(col("p").gt(lit("row-1"))),
                vec![],
                0,
                1,
                0,
            ),
        ];
        for (predicate, expected, proven, point_reads, scans) in cases {
            let scanned = read_keyed(&object_store, &schema, &file, &predicate, None).await?;
            take_scans_built();
            take_point_reads();
            let (looked_up, left_out) =
                read_keyed_counting(&object_store, &schema, &file, &predicate, Some("a"), None)
                    .await?;
            assert_eq!(
                looked_up, scanned,
                "{predicate}: point read and scan disagree"
            );
            assert_eq!(looked_up, expected, "{predicate}");
            assert_eq!(left_out, proven, "{predicate}: conjuncts left out");
            assert_eq!(
                (take_point_reads(), take_scans_built()),
                (point_reads, scans),
                "{predicate}: path taken"
            );
        }

        // A file holding one key: `a = 7` is proven, nothing is left to filter,
        // and the file is scanned whole rather than point-read.
        let path = "key_lookup_proven_for_the_whole_file.vortex";
        let (schema, size) = write_keyed(
            Arc::clone(&object_store),
            path,
            "a",
            vec![Some(7); 2 * 8_192],
        )
        .await?;
        let file = PartitionedFile::new(path.to_string(), size);
        let predicate = col("a").eq(lit(7_i64));
        take_scans_built();
        take_point_reads();
        let (rows, left_out) =
            read_keyed_counting(&object_store, &schema, &file, &predicate, Some("a"), None).await?;
        assert_eq!(rows.len(), 2 * 8_192);
        assert!(rows.iter().all(|(key, _)| *key == Some(7)), "{rows:?}");
        assert_eq!(left_out, 1);
        assert_eq!((take_point_reads(), take_scans_built()), (0, 1));
        Ok(())
    }

    /// Once a file's key blocks are cached, a key no block can hold skips the file
    /// before it is opened. The object is deleted after the blocks are built: a key
    /// outside every block is still answered, and one a block holds has to open the
    /// file and fails.
    #[tokio::test]
    async fn cached_key_blocks_skip_a_file_without_opening_it() -> anyhow::Result<()> {
        use object_store::ObjectStoreExt;

        let keys = (0..3 * 8_192).map(Some).collect();
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "cached_key_blocks_skip_a_file_without_opening_it.vortex";
        let (schema, size) = write_keyed(Arc::clone(&object_store), path, "a", keys).await?;
        let file = PartitionedFile::new(path.to_string(), size);

        let warm = col("a").eq(lit(5_i64));
        let rows = read_keyed(&object_store, &schema, &file, &warm, Some("a")).await?;
        assert_eq!(rows, vec![(Some(5), "row-5".to_string())]);

        object_store.delete(&Path::from(path)).await?;

        let absent = col("a").eq(lit(-1_i64));
        let rows = read_keyed(&object_store, &schema, &file, &absent, Some("a")).await?;
        assert!(rows.is_empty(), "{rows:?}");

        let present = col("a").eq(lit(6_i64));
        assert!(
            read_keyed(&object_store, &schema, &file, &present, Some("a"))
                .await
                .is_err(),
            "a key a block holds must open the deleted file"
        );
        Ok(())
    }

    /// A point read does not apply row selections, so a file carrying one (deleted
    /// rows, say) must keep the scan; so must a key more blocks can hold than a
    /// point read serves.
    #[tokio::test]
    async fn key_lookups_leave_selections_and_wide_keys_to_the_scan() -> anyhow::Result<()> {
        use vortex::buffer::Buffer;

        const BLOCK: i64 = 8_192;

        // Even blocks hold keys 0..BLOCK and odd blocks BLOCK..2*BLOCK, so a key
        // below BLOCK is in five separate blocks.
        let keys: Vec<Option<i64>> = (0..9 * BLOCK)
            .map(|row| Some(row % BLOCK + (row / BLOCK % 2) * BLOCK))
            .collect();
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "key_lookups_leave_selections_and_wide_keys_to_the_scan.vortex";
        let (schema, size) = write_keyed(Arc::clone(&object_store), path, "a", keys).await?;
        let file = PartitionedFile::new(path.to_string(), size);

        let predicate = col("a").eq(lit(5_i64));
        let scanned = read_keyed(&object_store, &schema, &file, &predicate, None).await?;
        take_scans_built();
        take_point_reads();
        let looked_up = read_keyed(&object_store, &schema, &file, &predicate, Some("a")).await?;
        assert_eq!(looked_up, scanned);
        assert_eq!(looked_up.len(), 5, "{looked_up:?}");
        assert_eq!(
            (take_point_reads(), take_scans_built()),
            (0, 1),
            "five candidate ranges exceed what a point read serves"
        );

        // Key BLOCK + 5 is in the four odd blocks, which a point read serves —
        // unless the file carries a selection, here dropping the first match.
        let predicate = col("a").eq(lit(BLOCK + 5));
        let mut selected = file.clone();
        let keep: Vec<u64> = (0..9 * 8_192_u64).filter(|row| *row != 8_197).collect();
        selected.extensions.insert(
            VortexAccessPlan::default()
                .with_selection(crate::include_by_index(&Buffer::from_iter(keep))),
        );
        let scanned = read_keyed(&object_store, &schema, &selected, &predicate, None).await?;
        take_scans_built();
        take_point_reads();
        let looked_up =
            read_keyed(&object_store, &schema, &selected, &predicate, Some("a")).await?;
        assert_eq!(looked_up, scanned);
        assert_eq!(
            looked_up.len(),
            3,
            "the selection drops row 8197: {looked_up:?}"
        );
        assert_eq!((take_point_reads(), take_scans_built()), (0, 1));

        take_point_reads();
        let looked_up = read_keyed(&object_store, &schema, &file, &predicate, Some("a")).await?;
        assert_eq!(looked_up.len(), 4, "{looked_up:?}");
        assert_eq!(take_point_reads(), 1);

        Ok(())
    }

    #[tokio::test]
    async fn test_open_empty_file() -> anyhow::Result<()> {
        use futures::TryStreamExt;

        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let data_batch = record_batch!(("a", Int32, Vec::<i32>::new()))
            .expect("empty record batch should build");
        let file_path = "part=1/empty.vortex";
        let file_size =
            write_arrow_to_vortex(Arc::clone(&object_store), file_path, data_batch.clone()).await?;

        let file_schema = data_batch.schema();
        // Parallel scans may attach a byte range even for empty files; the
        // opener must return early before attempting split-aligned translation.
        let file =
            PartitionedFile::new_with_range(file_path.to_string(), file_size, 0, file_size as i64);

        let table_schema = TableSchema::from(Arc::clone(&file_schema));

        let opener = make_opener(object_store, table_schema, None);
        let stream = opener.open(file)?.await?;
        let data = stream.try_collect::<Vec<_>>().await?;

        assert_eq!(data.len(), 0);

        Ok(())
    }

    #[tokio::test]
    async fn nested_date_cast_uses_arrow_after_the_scan() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Date32Array};
        use datafusion::arrow::compute::{cast, concat_batches};

        let days = Arc::new(Date32Array::from(vec![
            Some(-1),
            None,
            Some(0),
            Some(19_737),
        ])) as ArrayRef;
        let stored = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("EventDate", DataType::Date32, true)),
            days,
        )])) as ArrayRef;
        let target = DataType::Struct(
            vec![Field::new(
                "EventDate",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            )]
            .into(),
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "Payload",
            target.clone(),
            false,
        )]));
        let expected = RecordBatch::try_new(Arc::clone(&schema), vec![cast(&stored, &target)?])?;
        let batch = RecordBatch::try_from_iter([("Payload", stored)])?;
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "/nested.vortex";
        let size = write_arrow_to_vortex(Arc::clone(&store), path, batch).await?;
        let mut opener = make_opener(store, TableSchema::from(Arc::clone(&schema)), None);
        opener.projection_pushdown = true;
        let batches = opener
            .open(PartitionedFile::new(path.to_string(), size))?
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(batches[0].schema(), schema);
        assert_eq!(concat_batches(&schema, &batches)?, expected);
        Ok(())
    }

    #[rstest]
    #[case::days(DataType::Date32)]
    #[case::milliseconds(DataType::Date64)]
    #[tokio::test]
    async fn date_cast_prunes_only_files_outside_the_timestamp_range(
        #[case] date_type: DataType,
    ) -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Date32Array};
        use datafusion_common::{Statistics, stats::Precision};

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "EventDate",
            date_type.clone(),
            true,
        )]));
        let predicate = cast(
            ident("EventDate"),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        )
        .gt(lit(ScalarValue::TimestampNanosecond(Some(1), None)));
        // Isolate file pruning from row evaluation. The matching file must return all its rows.
        let mut opener = make_opener(
            Arc::clone(&store),
            TableSchema::from(Arc::clone(&schema)),
            None,
        );
        opener.file_pruning_predicate = Some(logical2physical(&predicate, &schema));
        for max in [0, 1] {
            let path = format!("/dates-{max}.vortex");
            let days = Arc::new(Date32Array::from(vec![Some(-1), None, Some(max)])) as ArrayRef;
            let dates = datafusion::arrow::compute::cast(&days, &date_type)?;
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].min_value =
                Precision::Exact(ScalarValue::try_from_array(&dates, 0)?);
            stats.column_statistics[0].max_value =
                Precision::Exact(ScalarValue::try_from_array(&dates, 2)?);
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![dates])?;
            let size = write_arrow_to_vortex(Arc::clone(&store), &path, batch.clone()).await?;
            let mut file = PartitionedFile::new(path, size);
            file.statistics = Some(Arc::new(stats));
            take_scans_built();
            let batches = opener.open(file)?.await?.try_collect::<Vec<_>>().await?;
            assert_eq!(take_scans_built(), usize::from(max == 1));
            let rows = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
            assert_eq!(
                rows,
                if max == 1 {
                    batch
                } else {
                    RecordBatch::new_empty(Arc::clone(&schema))
                }
            );
        }
        Ok(())
    }

    /// A table's column can widen after a file was written (`on_schema_change:
    /// sync_all_columns`). A filter on the table's type still has to read that file.
    #[rstest]
    #[case::date(DataType::Date32, DataType::Date64)]
    #[case::timestamp_seconds(
        DataType::Timestamp(TimeUnit::Second, None),
        DataType::Timestamp(TimeUnit::Microsecond, None)
    )]
    #[case::timestamp_with_zone(
        DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    )]
    #[case::integer(DataType::Int32, DataType::Int64)]
    #[case::unsigned(DataType::UInt32, DataType::Int64)]
    #[case::integer_to_float(DataType::Int32, DataType::Float64)]
    #[case::float(DataType::Float32, DataType::Float64)]
    #[case::decimal(DataType::Decimal128(15, 0), DataType::Decimal128(20, 2))]
    #[case::decimal256(DataType::Decimal128(15, 0), DataType::Decimal256(50, 2))]
    #[tokio::test]
    async fn a_filter_on_a_widened_column_reads_a_file_written_before(
        #[case] stored: DataType,
        #[case] widened: DataType,
        #[values(false, true)] equality: bool,
    ) -> anyhow::Result<()> {
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::compute::{cast, concat_batches};

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let numbers = Int32Array::from(vec![Some(1), None, Some(2), Some(3)]);
        let numbers = if matches!(stored, DataType::Timestamp(..) | DataType::Decimal128(..)) {
            cast(&numbers, &DataType::Int64)?
        } else {
            Arc::new(numbers)
        };
        let column = cast(&numbers, &stored)?;
        let table_column = cast(&column, &widened)?;
        let file_schema = Arc::new(Schema::new(vec![Field::new("c", stored, true)]));
        let table_schema = Arc::new(Schema::new(vec![Field::new("c", widened, true)]));
        let batch = RecordBatch::try_new(file_schema, vec![column])?;
        let size = write_arrow_to_vortex(Arc::clone(&store), "/old.vortex", batch).await?;

        let literal = lit(ScalarValue::try_from_array(&table_column, 2)?);
        let (filter, rows) = if equality {
            (col("c").eq(literal), 2..3)
        } else {
            (col("c").gt(literal), 3..4)
        };
        let opener = make_opener(
            store,
            TableSchema::from(Arc::clone(&table_schema)),
            Some(logical2physical(&filter, &table_schema)),
        );
        let batches = opener
            .open(PartitionedFile::new("/old.vortex".to_string(), size))?
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(
            concat_batches(&table_schema, &batches)?.column(0),
            &table_column.slice(rows.start, rows.len())
        );
        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_open_files_different_table_schema() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let file1 = {
            let file1_path = "/path/file1.vortex";
            let batch1 = record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)]))
                .expect("Int32 record batch should build");
            let data_size1 =
                write_arrow_to_vortex(object_store.clone(), file1_path, batch1).await?;
            PartitionedFile::new(file1_path.to_string(), data_size1)
        };

        let file2 = {
            let file2_path = "/path/file2.vortex";
            let batch2 = record_batch!(("a", Int16, vec![Some(-1), Some(-2), Some(-3)]))
                .expect("Int16 record batch should build");
            let data_size2 =
                write_arrow_to_vortex(object_store.clone(), file2_path, batch2).await?;
            PartitionedFile::new(file2_path.to_string(), data_size2)
        };

        // Table schema has can accommodate both files
        let table_schema = TableSchema::from(Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Int32,
            true,
        )])));

        let metrics_registry = Arc::new(DefaultMetricsRegistry::default());
        let scan_metrics = ScanMetrics::new(metrics_registry.as_ref());
        let make_opener = |filter| VortexOpener {
            partition: 1,
            session: SESSION.clone(),
            vortex_reader_factory: Arc::new(DefaultVortexReaderFactory::new(
                object_store.clone(),
                false,
            )),
            projection: ProjectionExprs::from_indices(&[0], table_schema.file_schema()),
            filter: Some(filter),
            file_pruning_predicate: None,
            expr_adapter_factory: Arc::new(DefaultPhysicalExprAdapterFactory),
            table_schema: table_schema.clone(),
            batch_size: 100,
            limit: None,
            scan_metrics: scan_metrics.clone(),
            metrics_registry: Arc::<DefaultMetricsRegistry>::clone(&metrics_registry),
            layout_readers: Default::default(),
            bound_filters: Arc::default(),
            natural_split_ranges: Default::default(),
            has_output_ordering: false,
            expression_convertor: Arc::new(DefaultExpressionConvertor::default()),
            file_metadata_cache: None,
            segment_cache: None,
            object_store_url: Arc::from("memory:///"),
            projection_pushdown: false,
            scan_concurrency: None,
            runtime_access_plan_provider: None,
            key_column: None,
            proven_true: ProvenTrue::new(Default::default(), &DefaultMetricsRegistry::default(), 0),
        };

        let filter = col("a").lt(lit(100_i32));
        let filter = logical2physical(&filter, table_schema.table_schema());

        let opener1 = make_opener(filter.clone());
        let stream = opener1.open(file1)?.await?;

        let format_opts = FormatOptions::new().with_types_info(true);

        let data = stream.try_collect::<Vec<_>>().await?;
        assert_snapshot!(
            "open_files_different_table_schema_int32_file",
            pretty_format_batches_with_options(&data, &format_opts)?.to_string()
        );

        let opener2 = make_opener(filter.clone());
        let stream = opener2.open(file2)?.await?;

        let data = stream.try_collect::<Vec<_>>().await?;
        assert_snapshot!(
            "open_files_different_table_schema_int16_file_widened",
            pretty_format_batches_with_options(&data, &format_opts)?.to_string()
        );

        Ok(())
    }

    #[tokio::test]
    // This test verifies that files with different column order than the
    // table schema can be opened without errors. The fix ensures that the
    // schema mapper is only used for type casting, not for reordering,
    // since the vortex projection already handles reordering.
    async fn test_schema_different_column_order() -> anyhow::Result<()> {
        use datafusion::arrow::util::pretty::pretty_format_batches_with_options;

        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/file.vortex";

        // File has columns in order: c, b, a
        let batch = record_batch!(
            ("c", Int32, vec![Some(300), Some(301), Some(302)]),
            ("b", Int32, vec![Some(200), Some(201), Some(202)]),
            ("a", Int32, vec![Some(100), Some(101), Some(102)])
        )
        .expect("column-order test record batch should build");
        let data_size = write_arrow_to_vortex(object_store.clone(), file_path, batch).await?;
        let file = PartitionedFile::new(file_path.to_string(), data_size);

        // Table schema has columns in different order: a, b, c
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
        ]));

        let metrics_registry = Arc::new(DefaultMetricsRegistry::default());
        let opener = VortexOpener {
            partition: 1,
            session: SESSION.clone(),
            vortex_reader_factory: Arc::new(DefaultVortexReaderFactory::new(object_store, false)),
            projection: ProjectionExprs::from_indices(&[0, 1, 2], &table_schema),
            filter: None,
            file_pruning_predicate: None,
            expr_adapter_factory: Arc::new(DefaultPhysicalExprAdapterFactory),
            table_schema: TableSchema::from(table_schema.clone()),
            batch_size: 100,
            limit: None,
            scan_metrics: ScanMetrics::new(metrics_registry.as_ref()),
            metrics_registry,
            layout_readers: Default::default(),
            bound_filters: Arc::default(),
            natural_split_ranges: Default::default(),
            has_output_ordering: false,
            expression_convertor: Arc::new(DefaultExpressionConvertor::default()),
            file_metadata_cache: None,
            segment_cache: None,
            object_store_url: Arc::from("memory:///"),
            projection_pushdown: false,
            scan_concurrency: None,
            runtime_access_plan_provider: None,
            key_column: None,
            proven_true: ProvenTrue::new(Default::default(), &DefaultMetricsRegistry::default(), 0),
        };

        let stream = opener.open(file)?.await?;

        let format_opts = FormatOptions::new().with_types_info(true);
        let data = stream.try_collect::<Vec<_>>().await?;

        // Verify the output has columns in table schema order (a, b, c)
        // not file order (c, b, a)
        assert_snapshot!(
            "schema_different_column_order_table_order",
            pretty_format_batches_with_options(&data, &format_opts)?.to_string()
        );

        Ok(())
    }

    #[tokio::test]
    // This test verifies that expression rewriting doesn't fail when there is
    // a nested schema mismatch between the physical file schema and logical
    // table schema.
    async fn test_adapter_logical_physical_struct_mismatch() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/file.vortex";
        let file_struct_fields = Fields::from(vec![
            Field::new("field1", DataType::Utf8, true),
            Field::new("field2", DataType::Utf8, true),
        ]);
        let struct_array = StructArray::new(
            file_struct_fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["value1", "value2", "value3"])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "my_struct",
                DataType::Struct(file_struct_fields),
                true,
            )])),
            vec![Arc::new(struct_array)],
        )?;
        let data_size = write_arrow_to_vortex(object_store.clone(), file_path, batch).await?;

        // Table schema has an extra utf8 field.
        let table_schema = TableSchema::from(Arc::new(Schema::new(vec![Field::new(
            "my_struct",
            DataType::Struct(Fields::from(vec![
                Field::new(
                    "field1",
                    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                    true,
                ),
                Field::new(
                    "field2",
                    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                    true,
                ),
                Field::new("field3", DataType::Utf8, true),
            ])),
            true,
        )])));

        let opener = make_opener(
            object_store.clone(),
            table_schema.clone(),
            // expression references my_struct column which has different fields in each
            // field.
            Some(logical2physical(
                &col("my_struct").is_not_null(),
                table_schema.table_schema(),
            )),
        );

        // The opener should be able to open the file with a filter on the
        // struct column.
        let data = opener
            .open(PartitionedFile::new(file_path.to_string(), data_size))?
            .await?
            .try_collect::<Vec<_>>()
            .await?;

        assert_eq!(data.len(), 1);
        assert_eq!(data[0].num_rows(), 3);

        Ok(())
    }

    #[tokio::test]
    // Minimal reproducing test for the schema projection bug.
    // Before the fix, this would fail with a cast error when the file schema
    // and table schema have different field orders and we project a subset of columns.
    async fn test_projection_bug_minimal_repro() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/file.vortex";

        // File has columns in order: a, b, c with simple types
        let batch = record_batch!(
            ("a", Int32, vec![Some(1)]),
            ("b", Utf8, vec![Some("test")]),
            ("c", Int32, vec![Some(2)])
        )
        .expect("projection-repro record batch should build");
        let data_size = write_arrow_to_vortex(object_store.clone(), file_path, batch).await?;

        // Table schema has columns in DIFFERENT order: c, a, b
        // and different types that require casting (Utf8 -> Dictionary)
        let table_schema = TableSchema::from(Arc::new(Schema::new(vec![
            Field::new("c", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                true,
            ),
        ])));

        // Project columns [0, 2] from table schema, which should give us: c, b
        // Before the fix, the schema adapter would get confused about which fields
        // to select from the file, causing incorrect type mappings.
        let projection = vec![0, 2];

        let metrics_registry = Arc::new(DefaultMetricsRegistry::default());
        let opener = VortexOpener {
            partition: 1,
            session: SESSION.clone(),
            vortex_reader_factory: Arc::new(DefaultVortexReaderFactory::new(
                object_store.clone(),
                false,
            )),
            projection: ProjectionExprs::from_indices(
                projection.as_ref(),
                table_schema.file_schema(),
            ),
            filter: None,
            file_pruning_predicate: None,
            expr_adapter_factory: Arc::new(DefaultPhysicalExprAdapterFactory),
            table_schema: table_schema.clone(),
            batch_size: 100,
            limit: None,
            scan_metrics: ScanMetrics::new(metrics_registry.as_ref()),
            metrics_registry,
            layout_readers: Default::default(),
            bound_filters: Arc::default(),
            natural_split_ranges: Default::default(),
            has_output_ordering: false,
            expression_convertor: Arc::new(DefaultExpressionConvertor::default()),
            file_metadata_cache: None,
            segment_cache: None,
            object_store_url: Arc::from("memory:///"),
            projection_pushdown: false,
            scan_concurrency: None,
            runtime_access_plan_provider: None,
            key_column: None,
            proven_true: ProvenTrue::new(Default::default(), &DefaultMetricsRegistry::default(), 0),
        };

        // This should succeed and return the correctly projected and cast data
        let data = opener
            .open(PartitionedFile::new(file_path.to_string(), data_size))?
            .await?
            .try_collect::<Vec<_>>()
            .await?;

        // Verify the columns are in the right order and have the right values
        use datafusion::arrow::util::pretty::pretty_format_batches_with_options;
        let format_opts = FormatOptions::new().with_types_info(true);
        assert_snapshot!(
            "projection_bug_minimal_repro_projected_and_cast",
            pretty_format_batches_with_options(&data, &format_opts)?.to_string()
        );

        Ok(())
    }

    fn make_test_batch_with_10_rows() -> RecordBatch {
        record_batch!(
            ("a", Int32, (0..=9).map(Some).collect::<Vec<_>>()),
            (
                "b",
                Utf8,
                (0..=9).map(|i| Some(format!("r{}", i))).collect::<Vec<_>>()
            )
        )
        .expect("10-row test record batch should build")
    }

    fn make_test_opener(
        object_store: Arc<dyn ObjectStore>,
        schema: SchemaRef,
        projection: ProjectionExprs,
    ) -> VortexOpener {
        let metrics_registry = Arc::new(DefaultMetricsRegistry::default());
        VortexOpener {
            partition: 1,
            session: SESSION.clone(),
            vortex_reader_factory: Arc::new(DefaultVortexReaderFactory::new(object_store, false)),
            projection,
            filter: None,
            file_pruning_predicate: None,
            expr_adapter_factory: Arc::new(DefaultPhysicalExprAdapterFactory),
            table_schema: TableSchema::from(schema),
            batch_size: 100,
            limit: None,
            scan_metrics: ScanMetrics::new(metrics_registry.as_ref()),
            metrics_registry,
            layout_readers: Default::default(),
            bound_filters: Arc::default(),
            natural_split_ranges: Default::default(),
            has_output_ordering: false,
            expression_convertor: Arc::new(DefaultExpressionConvertor::default()),
            file_metadata_cache: None,
            segment_cache: None,
            object_store_url: Arc::from("memory:///"),
            projection_pushdown: false,
            scan_concurrency: None,
            runtime_access_plan_provider: None,
            key_column: None,
            proven_true: ProvenTrue::new(Default::default(), &DefaultMetricsRegistry::default(), 0),
        }
    }

    #[derive(Debug)]
    struct EmptyRuntimeAccessPlanProvider;

    #[async_trait::async_trait]
    impl VortexRuntimeAccessPlanProvider for EmptyRuntimeAccessPlanProvider {
        async fn runtime_access_plan_for_file(
            &self,
            _file: &PartitionedFile,
            _predicate: Option<&PhysicalExprRef>,
            _evaluator: &Arc<dyn VortexConjunctEvaluator>,
        ) -> Option<Arc<VortexAccessPlan>> {
            Some(Arc::new(
                VortexAccessPlan::default()
                    .with_selection(crate::include_by_index(&Buffer::empty())),
            ))
        }
    }

    #[tokio::test]
    async fn empty_runtime_selection_skips_file_open() -> anyhow::Result<()> {
        let _ = take_scans_built();
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let schema = make_test_batch_with_10_rows().schema();
        let file = PartitionedFile::new("/path/does-not-exist.vortex".to_string(), 100);
        let mut opener = make_test_opener(
            object_store,
            Arc::clone(&schema),
            ProjectionExprs::from_indices(&[0], &schema),
        );
        opener.runtime_access_plan_provider = Some(Arc::new(EmptyRuntimeAccessPlanProvider));

        let data = opener.open(file)?.await?.try_collect::<Vec<_>>().await?;

        assert_eq!(data, [] as [RecordBatch; 0]);
        assert_eq!(take_scans_built(), 0);
        Ok(())
    }

    #[tokio::test]
    // Test that Selection::IncludeByIndex filters to specific row indices.
    async fn test_selection_include_by_index() -> anyhow::Result<()> {
        use datafusion::arrow::util::pretty::pretty_format_batches_with_options;
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/file.vortex";

        let batch = make_test_batch_with_10_rows();
        let data_size =
            write_arrow_to_vortex(object_store.clone(), file_path, batch.clone()).await?;

        let schema = batch.schema();
        let mut file = PartitionedFile::new(file_path.to_string(), data_size);
        file.extensions
            .insert(
                VortexAccessPlan::default().with_selection(crate::include_by_index(
                    &Buffer::from_iter(vec![1, 3, 5, 7]),
                )),
            );

        let opener = make_test_opener(
            object_store.clone(),
            schema.clone(),
            ProjectionExprs::from_indices(&[0, 1], &schema),
        );

        let stream = opener.open(file)?.await?;
        let data = stream.try_collect::<Vec<_>>().await?;
        let format_opts = FormatOptions::new().with_types_info(true);

        assert_snapshot!(
            "selection_include_by_index_rows",
            pretty_format_batches_with_options(&data, &format_opts)?.to_string()
        );

        Ok(())
    }

    /// A selected-row scan evaluates a fallible filter on the retained rows.
    /// The excluded first row would overflow if the filter read the whole column.
    #[tokio::test]
    async fn selected_rows_filter_two_columns_without_evaluating_excluded_rows()
    -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "/selected-filter.vortex";
        let batch = record_batch!(
            ("a", Int32, vec![i32::MAX, 1, 7]),
            ("b", Int32, vec![1, 1, 3])
        )?;
        let size = write_arrow_to_vortex(object_store.clone(), path, batch.clone()).await?;
        let vortex_file = SESSION
            .open_options()
            .open_object_store(&object_store, Path::parse(path)?)
            .await?;
        let reader = vortex_file.layout_reader()?;
        let predicate = vortex::expr::lt(
            vortex::expr::checked_add(vortex::expr::col("a"), vortex::expr::col("b")),
            vortex::expr::lit(9_i32),
        )
        .bind(reader.dtype())?;
        let selected = Mask::from_iter([false, true, true]);
        let filtered = reader
            .filter_evaluation(&(0..3), &predicate, MaskFuture::ready(selected.clone()))?
            .await?;
        assert_eq!(filtered, Mask::from_iter([false, true, false]));

        let schema = batch.schema();
        let mut file = PartitionedFile::new(path.to_string(), size);
        file.extensions.insert(
            VortexAccessPlan::default()
                .with_selection(crate::include_by_index(&Buffer::from_iter(vec![1, 2]))),
        );

        let mut opener = make_test_opener(
            object_store,
            Arc::clone(&schema),
            ProjectionExprs::from_indices(&[0, 1], &schema),
        );
        opener.filter = Some(logical2physical(&(col("a") + col("b")).lt(lit(9)), &schema));
        let actual = opener.open(file)?.await?.try_collect::<Vec<_>>().await?;
        assert_eq!(
            actual,
            [record_batch!(("a", Int32, vec![1]), ("b", Int32, vec![1]))?]
        );
        Ok(())
    }

    #[tokio::test]
    // Test that Selection::ExcludeByIndex excludes specific row indices.
    async fn test_selection_exclude_by_index() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/file.vortex";

        let batch = make_test_batch_with_10_rows();
        let data_size =
            write_arrow_to_vortex(object_store.clone(), file_path, batch.clone()).await?;

        let schema = batch.schema();
        let mut file = PartitionedFile::new(file_path.to_string(), data_size);
        file.extensions
            .insert(
                VortexAccessPlan::default().with_selection(crate::exclude_by_index(
                    &Buffer::from_iter(vec![0, 2, 4, 6, 8]),
                )),
            );

        let opener = make_test_opener(
            object_store.clone(),
            schema.clone(),
            ProjectionExprs::from_indices(&[0, 1], &schema),
        );

        let stream = opener.open(file)?.await?;
        let data = stream.try_collect::<Vec<_>>().await?;
        let format_opts = FormatOptions::new().with_types_info(true);

        assert_snapshot!(
            "selection_exclude_by_index_rows",
            pretty_format_batches_with_options(&data, &format_opts)?.to_string()
        );

        Ok(())
    }

    #[tokio::test]
    // Test that Selection::All returns all rows.
    async fn test_selection_all() -> anyhow::Result<()> {
        use vortex::scan::selection::Selection;

        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/file.vortex";

        let batch = make_test_batch_with_10_rows();
        let data_size =
            write_arrow_to_vortex(object_store.clone(), file_path, batch.clone()).await?;

        let schema = batch.schema();
        let mut file = PartitionedFile::new(file_path.to_string(), data_size);
        file.extensions
            .insert(VortexAccessPlan::default().with_selection(Selection::All));

        let opener = make_test_opener(
            object_store.clone(),
            schema.clone(),
            ProjectionExprs::from_indices(&[0], &schema),
        );

        let stream = opener.open(file)?.await?;
        let data = stream.try_collect::<Vec<_>>().await?;

        let total_rows: usize = data.iter().map(|rb| rb.num_rows()).sum();
        assert_eq!(total_rows, 10);

        Ok(())
    }

    #[tokio::test]
    // Test that when no extensions are provided, all rows are returned (backward compatibility).
    async fn test_selection_no_extensions() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/file.vortex";

        let batch = make_test_batch_with_10_rows();
        let data_size =
            write_arrow_to_vortex(object_store.clone(), file_path, batch.clone()).await?;

        let schema = batch.schema();
        let file = PartitionedFile::new(file_path.to_string(), data_size);
        // file.extensions is None by default

        let opener = make_test_opener(
            object_store.clone(),
            schema.clone(),
            ProjectionExprs::from_indices(&[0], &schema),
        );

        let stream = opener.open(file)?.await?;
        let data = stream.try_collect::<Vec<_>>().await?;

        let total_rows: usize = data.iter().map(|rb| rb.num_rows()).sum();
        assert_eq!(total_rows, 10);

        Ok(())
    }

    #[tokio::test]
    async fn test_projection_expr_pushdown() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/file.vortex";

        let batch = record_batch!(
            ("a", Int32, vec![Some(1), Some(2), Some(3)]),
            ("b", Int32, vec![Some(10), Some(20), Some(30)])
        )
        .expect("projection-pushdown record batch should build");
        let data_size =
            write_arrow_to_vortex(object_store.clone(), file_path, batch.clone()).await?;

        let file_schema = batch.schema();
        let table_schema = TableSchema::from(file_schema.clone());

        // Create a projection that includes an arithmetic expression: a + b * 2
        let col_a = df_expr::col("a", &file_schema)?;
        let col_b = df_expr::col("b", &file_schema)?;
        let two = df_expr::lit(ScalarValue::Int32(Some(2)));

        // b * 2
        let b_times_2 = df_expr::binary(col_b, Operator::Multiply, two, &file_schema)?;
        // a + (b * 2)
        let a_plus_b_times_2 = df_expr::binary(col_a, Operator::Plus, b_times_2, &file_schema)?;

        let projection = ProjectionExprs::new(vec![ProjectionExpr::new(
            a_plus_b_times_2,
            "result".to_string(),
        )]);

        let metrics_registry = Arc::new(DefaultMetricsRegistry::default());
        let opener = VortexOpener {
            partition: 1,
            session: SESSION.clone(),
            vortex_reader_factory: Arc::new(DefaultVortexReaderFactory::new(
                object_store.clone(),
                false,
            )),
            projection,
            filter: None,
            file_pruning_predicate: None,
            expr_adapter_factory: Arc::new(DefaultPhysicalExprAdapterFactory),
            table_schema,
            batch_size: 100,
            limit: None,
            scan_metrics: ScanMetrics::new(metrics_registry.as_ref()),
            metrics_registry,
            layout_readers: Default::default(),
            bound_filters: Arc::default(),
            natural_split_ranges: Default::default(),
            has_output_ordering: false,
            expression_convertor: Arc::new(DefaultExpressionConvertor::default()),
            file_metadata_cache: None,
            segment_cache: None,
            object_store_url: Arc::from("memory:///"),
            projection_pushdown: false,
            scan_concurrency: None,
            runtime_access_plan_provider: None,
            key_column: None,
            proven_true: ProvenTrue::new(Default::default(), &DefaultMetricsRegistry::default(), 0),
        };

        let file = PartitionedFile::new(file_path.to_string(), data_size);
        let stream = opener.open(file)?.await?;
        let data = stream.try_collect::<Vec<_>>().await?;

        // Expected: a + b * 2
        // row 0: 1 + 10 * 2 = 21
        // row 1: 2 + 20 * 2 = 42
        // row 2: 3 + 30 * 2 = 63
        assert_snapshot!(
            "projection_expr_pushdown_result",
            pretty_format_batches_with_options(&data, &FormatOptions::new().with_types_info(true))?
                .to_string()
        );

        Ok(())
    }

    /// When a Struct contains Dictionary fields, writing to vortex and reading back
    /// should preserve the Dictionary type.
    #[tokio::test]
    async fn test_struct_with_dictionary_roundtrip() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let struct_fields = Fields::from(vec![
            Field::new_dictionary("a", DataType::UInt32, DataType::Utf8, true),
            Field::new_dictionary("b", DataType::UInt32, DataType::Utf8, true),
        ]);
        let struct_array = StructArray::new(
            struct_fields.clone(),
            vec![
                Arc::new(DictionaryArray::<UInt32Type>::from_iter(["x", "y", "x"])),
                Arc::new(DictionaryArray::<UInt32Type>::from_iter(["p", "p", "q"])),
            ],
            None,
        );

        let schema = Arc::new(Schema::new(vec![Field::new(
            "labels",
            DataType::Struct(struct_fields.clone()),
            false,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(struct_array)])?;

        let file_path = "/test.vortex";
        let data_size = write_arrow_to_vortex(object_store.clone(), file_path, batch).await?;

        let opener = make_test_opener(
            object_store.clone(),
            schema.clone(),
            ProjectionExprs::from_indices(&[0], &schema),
        );
        let data: Vec<_> = opener
            .open(PartitionedFile::new(file_path.to_string(), data_size))?
            .await?
            .try_collect()
            .await?;

        assert_eq!(
            data[0].schema().field(0).data_type(),
            &DataType::Struct(struct_fields),
            "Struct(Dictionary) type should be preserved"
        );
        Ok(())
    }

    /// Builds a hash-join style dynamic filter `(id >= 3 AND id <= 7) AND id IN (3, 7)`
    /// — the min/max bounds conjuncts AND the `InList` membership.
    fn bounds_and_inlist_dynamic_filter() -> PhysicalExprRef {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
        let column = Arc::new(df_expr::Column::new("id", 0)) as PhysicalExprRef;

        let ge = Arc::new(df_expr::BinaryExpr::new(
            Arc::clone(&column),
            Operator::GtEq,
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(3)))),
        )) as PhysicalExprRef;
        let le = Arc::new(df_expr::BinaryExpr::new(
            Arc::clone(&column),
            Operator::LtEq,
            Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(7)))),
        )) as PhysicalExprRef;
        let bounds = Arc::new(df_expr::BinaryExpr::new(ge, Operator::And, le)) as PhysicalExprRef;

        let in_list = Arc::new(
            df_expr::InListExpr::try_new(
                Arc::clone(&column),
                vec![
                    Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(3)))) as PhysicalExprRef,
                    Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(7)))) as PhysicalExprRef,
                ],
                false,
                &schema,
            )
            .expect("IN-list expression should be valid"),
        ) as PhysicalExprRef;

        let combined =
            Arc::new(df_expr::BinaryExpr::new(bounds, Operator::And, in_list)) as PhysicalExprRef;

        let dynamic_filter = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            vec![column],
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        dynamic_filter
            .update(combined)
            .expect("dynamic filter update should succeed");
        dynamic_filter as PhysicalExprRef
    }

    #[test]
    fn dynamic_filter_inlist_membership_is_declined() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
        let convertor = DefaultExpressionConvertor::default();
        let filter = bounds_and_inlist_dynamic_filter();

        // The cheap min/max bounds conjuncts enter the scan (driving zone pruning) while
        // the expensive `InList` membership is declined and left to the join hash-probe.
        let conjuncts = split_vortex_pushdown_conjuncts(&convertor, &filter, &schema)
            .expect("split should succeed");
        assert_eq!(
            conjuncts.pushed.len(),
            2,
            "both min/max bounds conjuncts are pushed into the scan"
        );
        assert_eq!(
            conjuncts.unpushed,
            [] as [Arc<dyn datafusion_physical_expr::PhysicalExpr>; 0]
        );
        assert_eq!(
            conjuncts.skipped_dynamic.len(),
            1,
            "the InList membership conjunct is declined"
        );
        assert!(conjuncts.skipped_dynamic[0].is::<df_expr::InListExpr>());
    }

    /// A dynamic filter over `d`, `t` and `s` whose current value is `current`.
    fn dynamic_filter_of(current: &datafusion_expr::Expr, schema: &Schema) -> PhysicalExprRef {
        let columns = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                Arc::new(df_expr::Column::new(field.name(), index)) as PhysicalExprRef
            })
            .collect();
        let dynamic_filter = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            columns,
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        dynamic_filter
            .update(logical2physical(current, schema))
            .expect("dynamic filter update should succeed");
        dynamic_filter as PhysicalExprRef
    }

    fn pushed_as_text(filter: &PhysicalExprRef, schema: &Schema) -> Vec<String> {
        let convertor = DefaultExpressionConvertor::default();
        let conjuncts = split_vortex_pushdown_conjuncts(&convertor, filter, schema)
            .expect("split should succeed");
        assert_eq!(
            conjuncts.unpushed,
            [] as [Arc<dyn datafusion_physical_expr::PhysicalExpr>; 0]
        );
        assert_eq!(
            conjuncts.skipped_dynamic,
            [] as [Arc<dyn datafusion_physical_expr::PhysicalExpr>; 0]
        );
        assert!(conjuncts.pushed_from_dynamic.iter().all(|dynamic| *dynamic));
        assert_eq!(conjuncts.pushed_from_dynamic.len(), conjuncts.pushed.len());
        conjuncts.pushed.iter().map(ToString::to_string).collect()
    }

    /// The filter of a top-K over several sort keys enters the scan behind the bound it
    /// implies on its first key, which the scan can skip zones by. A top-K over one key,
    /// whose filter is that bound, enters alone, and so does a disjunction with an
    /// alternative that leaves the first key free.
    #[test]
    fn a_top_k_filter_over_several_keys_is_pushed_behind_its_first_keys_bound() {
        let schema = Schema::new(vec![
            Field::new("d", DataType::Int64, true),
            Field::new("t", DataType::Utf8, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let first_key = col("d").is_null().or(col("d").gt(lit(5_i64)));
        let tied = col("d").eq(lit(5_i64));

        let three_keys = first_key
            .clone()
            .or(tied.clone().and(col("t").lt(lit("m"))))
            .or(tied
                .clone()
                .and(col("t").eq(lit("m")))
                .and(col("s").lt(lit("k"))));
        assert_eq!(
            pushed_as_text(&dynamic_filter_of(&three_keys, &schema), &schema),
            [
                "d@0 IS NULL OR d@0 > 5 OR d@0 = 5",
                "d@0 IS NULL OR d@0 > 5 OR d@0 = 5 AND t@1 < m OR d@0 = 5 AND t@1 = m AND s@2 < k",
            ]
        );

        // A second key that sorts nulls first compares under an `OR` of its own.
        let nulls_first = first_key
            .clone()
            .or(tied.and(col("t").is_null().or(col("t").lt(lit("m")))));
        assert_eq!(
            pushed_as_text(&dynamic_filter_of(&nulls_first, &schema), &schema),
            [
                "d@0 IS NULL OR d@0 > 5 OR d@0 = 5",
                "d@0 IS NULL OR d@0 > 5 OR d@0 = 5 AND (t@1 IS NULL OR t@1 < m)",
            ]
        );

        assert_eq!(
            pushed_as_text(&dynamic_filter_of(&first_key, &schema), &schema),
            ["d@0 IS NULL OR d@0 > 5"]
        );

        let leaves_the_key_free = first_key.or(col("t").lt(lit("m")));
        assert_eq!(
            pushed_as_text(&dynamic_filter_of(&leaves_the_key_free, &schema), &schema),
            ["d@0 IS NULL OR d@0 > 5 OR t@1 < m"]
        );
    }

    /// A dynamic filter over the columns of `bounds`, each `(name, index, lo,
    /// hi)` naming a column at `index` of the scanned table. Its current value
    /// is `lo <= name AND name <= hi` for every column, as a hash join builds
    /// it for its keys.
    fn bounds_dynamic_filter(bounds: &[(&str, usize, i32, i32)]) -> PhysicalExprRef {
        let columns: Vec<PhysicalExprRef> = bounds
            .iter()
            .map(|&(name, index, _, _)| {
                Arc::new(df_expr::Column::new(name, index)) as PhysicalExprRef
            })
            .collect();
        let current = bounds
            .iter()
            .zip(&columns)
            .flat_map(|(&(_, _, lo, hi), column)| {
                [(Operator::GtEq, lo), (Operator::LtEq, hi)].map(|(op, value)| {
                    Arc::new(df_expr::BinaryExpr::new(
                        Arc::clone(column),
                        op,
                        Arc::new(df_expr::Literal::new(ScalarValue::Int32(Some(value)))),
                    )) as PhysicalExprRef
                })
            })
            .reduce(|left, right| {
                Arc::new(df_expr::BinaryExpr::new(left, Operator::And, right)) as PhysicalExprRef
            })
            .expect("a dynamic filter needs at least one bound");
        let dynamic_filter = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            columns,
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        dynamic_filter
            .update(current)
            .expect("dynamic filter update should succeed");
        dynamic_filter as PhysicalExprRef
    }

    /// A dynamic filter that says nothing when a file is opened and gets its threshold before
    /// the file is read. The scan reads the file by that threshold, where a filter read once at
    /// the open passes on every row.
    #[tokio::test]
    async fn a_threshold_set_after_a_files_open_filters_its_rows() -> anyhow::Result<()> {
        use datafusion::logical_expr::lit as df_lit;
        use datafusion_common::config::ConfigOptions;
        use datafusion_datasource::file::FileSource;
        use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
        use datafusion_execution::object_store::ObjectStoreUrl;

        use crate::VortexSource;

        // The leading sort key is the second column of the file.
        let batch = record_batch!(
            (
                "TieKey",
                Utf8,
                vec![
                    Some("a"),
                    Some("b"),
                    Some("c"),
                    Some("x"),
                    Some("d"),
                    Some("k"),
                    Some("z"),
                    None
                ]
            ),
            (
                "SortKey",
                Int64,
                vec![
                    Some(1),
                    Some(9),
                    Some(5),
                    Some(5),
                    Some(7),
                    Some(5),
                    None,
                    Some(5)
                ]
            )
        )
        .expect("top-K test batch should build");
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/top_k.vortex";
        let data_size =
            write_arrow_to_vortex(Arc::clone(&object_store), file_path, batch.clone()).await?;
        let schema = batch.schema();

        let top_k = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            vec![
                Arc::new(df_expr::Column::new("SortKey", 1)) as PhysicalExprRef,
                Arc::new(df_expr::Column::new("TieKey", 0)) as PhysicalExprRef,
            ],
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        let planned = VortexSource::new(
            TableSchema::builder(Arc::clone(&schema)).build(),
            SESSION.clone(),
        )
        .try_pushdown_filters(
            vec![Arc::clone(&top_k) as PhysicalExprRef],
            &ConfigOptions::default(),
        )?;
        let source = planned
            .updated_node
            .expect("pushing a filter should update the source")
            .with_batch_size(100);
        let file = PartitionedFile::new(file_path.to_string(), data_size);
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::parse("memory:///")?, Arc::clone(&source))
                .with_file(file.clone())
                .build();
        let opened = source
            .create_file_opener(Arc::clone(&object_store), &config, 0)?
            .open(file.clone())?
            .await?;

        // `ORDER BY "SortKey" DESC NULLS FIRST, "TieKey" NULLS LAST LIMIT k` with the threshold (5, "m").
        let tied = col(r#""SortKey""#).eq(df_lit(5_i64));
        top_k.update(logical2physical(
            &col(r#""TieKey""#)
                .lt(df_lit("m"))
                .and(tied)
                .or(col(r#""SortKey""#).is_null())
                .or(col(r#""SortKey""#).gt(df_lit(5_i64))),
            &schema,
        ))?;

        let batches = opened.try_collect::<Vec<_>>().await?;
        let read = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
        // At scan time the leading bound retains all ties, even (5, "x"). Only
        // the row below the bound is eliminated. The sort still decides the ties.
        let candidates = record_batch!(
            (
                "TieKey",
                Utf8,
                vec![
                    Some("b"),
                    Some("c"),
                    Some("x"),
                    Some("d"),
                    Some("k"),
                    Some("z"),
                    None
                ]
            ),
            (
                "SortKey",
                Int64,
                vec![Some(9), Some(5), Some(5), Some(7), Some(5), None, Some(5)]
            )
        )
        .expect("candidate rows should build");
        assert_eq!(read, candidates);

        // With the same threshold already known at open, the scan can apply
        // the entire predicate, including the comparison on the second key.
        let opened = source
            .create_file_opener(Arc::clone(&object_store), &config, 0)?
            .open(file)?
            .await?;
        let batches = opened.try_collect::<Vec<_>>().await?;
        let read = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
        let expected = record_batch!(
            (
                "TieKey",
                Utf8,
                vec![Some("b"), Some("c"), Some("d"), Some("k"), Some("z")]
            ),
            (
                "SortKey",
                Int64,
                vec![Some(9), Some(5), Some(7), Some(5), None]
            )
        )
        .expect("expected rows should build");
        assert_eq!(read, expected);
        Ok(())
    }

    /// A threshold set between batches may leave a contiguous prefix of
    /// already scheduled rows. Later splits must keep the exact matching tail.
    #[tokio::test]
    async fn a_late_threshold_filters_later_splits_and_counts_only_matches_toward_a_limit()
    -> anyhow::Result<()> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int32Type;

        const ROWS: i32 = 16 * 8192;
        const MID: i32 = ROWS / 2;
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "/path/multiple_splits.vortex";
        let size = write_chunked_ascending(Arc::clone(&store), path, 16, 8192).await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("p", DataType::Utf8, false),
        ]));
        for (limit, ordered, concurrency) in
            [(None, true, 1), (Some(5), true, 1), (Some(5), false, 4)]
        {
            let filter = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
                vec![
                    Arc::new(df_expr::Column::new("a", 0)) as PhysicalExprRef,
                    Arc::new(df_expr::Column::new("p", 1)) as PhysicalExprRef,
                ],
                Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
            ));
            // At open the two-key threshold excludes row 0 because its
            // payload starts with "0". All later payloads sort after "!".
            if limit.is_none() {
                filter.update(logical2physical(
                    &col("a")
                        .gt(lit(0_i32))
                        .or(col("a").eq(lit(0_i32)).and(col("p").lt(lit("!")))),
                    &schema,
                ))?;
            }
            let mut opener = make_opener(
                Arc::clone(&store),
                TableSchema::from(Arc::clone(&schema)),
                Some(Arc::clone(&filter) as PhysicalExprRef),
            );
            opener.projection = ProjectionExprs::from_indices(&[0, 1], &schema);
            opener.has_output_ordering = ordered;
            opener.scan_concurrency = Some(concurrency);
            opener.limit = limit;
            let mut stream = opener
                .open(PartitionedFile::new(path.to_string(), size))?
                .await?;
            let mut rows = Vec::new();
            if limit.is_none() {
                let batch = stream.try_next().await?.expect("first split");
                rows.extend_from_slice(batch.column(0).as_primitive::<Int32Type>().values());
                assert_eq!(rows.first(), Some(&1));
                filter.update(logical2physical(&col("a").gt_eq(lit(MID)), &schema))?;
                while rows.last().is_some_and(|&row| row < MID) {
                    let batch = stream.try_next().await?.expect("middle split");
                    rows.extend_from_slice(batch.column(0).as_primitive::<Int32Type>().values());
                }
            }
            filter.update(logical2physical(&col("a").gt(lit(ROWS - 6)), &schema))?;
            while let Some(batch) = stream.try_next().await? {
                rows.extend_from_slice(batch.column(0).as_primitive::<Int32Type>().values());
            }
            if !ordered {
                rows.sort_unstable();
            }
            let tail = rows.partition_point(|&row| row < ROWS - 5);
            if limit.is_some() {
                assert_eq!(tail, 0);
            } else {
                // Readahead may finish a contiguous prefix at each old
                // threshold. Each update must skip a gap before the next.
                let mid = rows.partition_point(|&row| row < MID);
                let first_end = 1 + i32::try_from(mid)?;
                let middle_end = MID + i32::try_from(tail - mid)?;
                assert!(first_end < MID, "no split followed the first update");
                assert!(middle_end < ROWS - 5, "no split followed the second update");
                assert!(rows[..mid].iter().copied().eq(1..first_end));
                assert_eq!(rows[mid], MID);
                assert!(rows[mid..tail].iter().copied().eq(MID..middle_end));
            }
            assert_eq!(
                &rows[tail..],
                &[ROWS - 5, ROWS - 4, ROWS - 3, ROWS - 2, ROWS - 1]
            );
        }
        Ok(())
    }

    /// A hash-join dynamic filter on a partition column, scanned through the
    /// source `try_pushdown_filters` plans for it. `FilePruner` evaluates its
    /// predicate against the file schema, which has no partition columns, so
    /// the opener folds each file's partition value into it first. With file
    /// statistics the pruner runs: it skips a file whose partition value the
    /// bound excludes, and keeps a NULL partition, whose bound is unknown.
    #[tokio::test]
    async fn dynamic_filter_on_a_partition_column_prunes_by_partition_value() -> anyhow::Result<()>
    {
        use datafusion_common::config::ConfigOptions;
        use datafusion_datasource::file::FileSource;
        use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
        use datafusion_execution::object_store::ObjectStoreUrl;

        use crate::VortexSource;

        let batch = record_batch!(("a", Int32, vec![Some(1), Some(2), Some(3)]))
            .expect("partition test batch should build");
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/partitioned.vortex";
        let data_size =
            write_arrow_to_vortex(Arc::clone(&object_store), file_path, batch.clone()).await?;
        let table_schema = TableSchema::builder(batch.schema())
            .with_table_partition_cols(vec![Arc::new(Field::new("part", DataType::Int32, true))])
            .build();

        // `part` follows the file's `a` in the table schema.
        let planned = VortexSource::new(table_schema, SESSION.clone()).try_pushdown_filters(
            vec![bounds_dynamic_filter(&[("part", 1, 3, 7)])],
            &ConfigOptions::default(),
        )?;
        let source = planned
            .updated_node
            .expect("pushing a filter should update the source")
            .with_batch_size(100);

        let mut scanned = Vec::new();
        for partition_value in [None, Some(5), Some(100)] {
            for with_statistics in [false, true] {
                let mut file = PartitionedFile::new(file_path.to_string(), data_size);
                file.partition_values = vec![ScalarValue::Int32(partition_value)];
                file.statistics = with_statistics
                    .then(|| Arc::new(datafusion_common::Statistics::new_unknown(&batch.schema())));
                let config = FileScanConfigBuilder::new(
                    ObjectStoreUrl::parse("memory:///")?,
                    Arc::clone(&source),
                )
                .with_file(file.clone())
                .build();
                let rows: usize = source
                    .create_file_opener(Arc::clone(&object_store), &config, 0)?
                    .open(file)?
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum();
                scanned.push((partition_value, with_statistics, rows));
            }
        }

        // Without statistics no pruner runs and the row filter leaves the file
        // whole; with them only the partition outside `3..=7` is skipped.
        assert_eq!(
            scanned,
            vec![
                (None, false, 3),
                (None, true, 3),
                (Some(5), false, 3),
                (Some(5), true, 3),
                (Some(100), false, 3),
                (Some(100), true, 0),
            ]
        );
        Ok(())
    }

    /// A dynamic filter that casts a timestamp to another unit or timezone stays above
    /// the scan, where `DataFusion` evaluates it, and the scan returns every row. The
    /// identity cast and the cast to the stored integer are controls: the scan filters.
    #[rstest]
    #[case::unit_change(
        "kept_above",
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        ScalarValue::TimestampNanosecond(Some(2_000_000_000), None)
    )]
    #[case::unit_change_keeping_timezone(
        "kept_above",
        DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
        ScalarValue::TimestampNanosecond(Some(2_000_000_000), Some(Arc::from("UTC")))
    )]
    #[case::coarser_unit(
        "kept_above",
        DataType::Timestamp(TimeUnit::Second, Some(Arc::from("UTC"))),
        ScalarValue::TimestampSecond(Some(2), Some(Arc::from("UTC")))
    )]
    #[case::timezone_change(
        "kept_above",
        DataType::Timestamp(TimeUnit::Millisecond, None),
        ScalarValue::TimestampMillisecond(Some(2_000), None)
    )]
    #[case::identity(
        "pushed_down",
        DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
        ScalarValue::TimestampMillisecond(Some(2_000), Some(Arc::from("UTC")))
    )]
    #[case::stored_integer("pushed_down", DataType::Int64, ScalarValue::Int64(Some(2_000)))]
    #[tokio::test]
    async fn dynamic_filter_casting_a_timestamp(
        #[case] expected: &str,
        #[case] target: DataType,
        #[case] threshold: ScalarValue,
    ) -> anyhow::Result<()> {
        use datafusion::arrow::array::Array as _;
        use datafusion::arrow::array::TimestampMillisecondArray;

        let column = TimestampMillisecondArray::from(vec![Some(1_000), None, Some(3_000)])
            .with_timezone("UTC");
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "ts",
                column.data_type().clone(),
                true,
            )])),
            vec![Arc::new(column)],
        )?;
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "/path/timestamps.vortex";
        let data_size =
            write_arrow_to_vortex(Arc::clone(&object_store), file_path, batch.clone()).await?;
        let table_schema = TableSchema::builder(batch.schema()).build();

        let ts = Arc::new(df_expr::Column::new("ts", 0)) as PhysicalExprRef;
        let current = Arc::new(df_expr::BinaryExpr::new(
            Arc::new(df_expr::CastExpr::new(Arc::clone(&ts), target, None)),
            Operator::GtEq,
            Arc::new(df_expr::Literal::new(threshold)),
        )) as PhysicalExprRef;
        let dynamic_filter = Arc::new(df_expr::DynamicFilterPhysicalExpr::new(
            vec![ts],
            Arc::new(df_expr::Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        dynamic_filter.update(current)?;

        let opener = make_opener(
            object_store,
            table_schema,
            Some(dynamic_filter as PhysicalExprRef),
        );
        let batches = opener
            .open(PartitionedFile::new(file_path.to_string(), data_size))?
            .await?
            .try_collect::<Vec<_>>()
            .await?;

        let format_options = FormatOptions::default().with_null("NULL");
        assert_snapshot!(
            format!("dynamic_filter_casting_a_timestamp_{expected}"),
            pretty_format_batches_with_options(&batches, &format_options)?.to_string()
        );
        Ok(())
    }

    /// A `VortexReaderFactory` whose readers count the bytes they are asked for.
    #[derive(Debug)]
    struct CountingReaderFactory {
        object_store: Arc<dyn ObjectStore>,
        bytes: Arc<std::sync::atomic::AtomicU64>,
    }

    #[derive(Clone)]
    struct CountingReadAt {
        inner: crate::persistent::reader::VortexReader,
        bytes: Arc<std::sync::atomic::AtomicU64>,
    }

    impl vortex::io::VortexReadAt for CountingReadAt {
        fn uri(&self) -> Option<&Arc<str>> {
            self.inner.uri()
        }
        fn coalesce_config(&self) -> Option<vortex::io::CoalesceConfig> {
            self.inner.coalesce_config()
        }
        fn concurrency(&self) -> usize {
            self.inner.concurrency()
        }
        fn size(&self) -> futures::future::BoxFuture<'static, vortex::error::VortexResult<u64>> {
            self.inner.size()
        }
        fn read_at(
            &self,
            offset: u64,
            length: usize,
            alignment: vortex::buffer::Alignment,
        ) -> futures::future::BoxFuture<
            'static,
            vortex::error::VortexResult<vortex::array::buffer::BufferHandle>,
        > {
            self.bytes
                .fetch_add(length as u64, std::sync::atomic::Ordering::Relaxed);
            self.inner.read_at(offset, length, alignment)
        }
    }

    impl VortexReaderFactory for CountingReaderFactory {
        fn create_reader(
            &self,
            object: &object_store::ObjectMeta,
            session: &VortexSession,
        ) -> DFResult<crate::persistent::reader::VortexReader> {
            let inner = DefaultVortexReaderFactory::new(Arc::clone(&self.object_store), false)
                .create_reader(object, session)?;
            Ok(Arc::new(CountingReadAt {
                inner,
                bytes: Arc::clone(&self.bytes),
            }))
        }
    }

    /// The bytes a key-block point read of `key` asks for, from a file of 16,384 rows with
    /// a ~600-byte string column written with `strategy`, and the payload it returns.
    /// That is wide enough for a 512 KiB cap to split an 8,192-row range into several
    /// blocks, which the caller checks through the bytes each read asks for.
    async fn point_read_bytes(
        strategy: Option<vortex::file::WriteStrategyBuilder>,
        key: i64,
    ) -> anyhow::Result<(u64, Vec<String>)> {
        use datafusion::arrow::array::{AsArray, Int64Array};

        let rows = 16_384_usize;
        let payload = |row: usize| {
            use std::fmt::Write as _;

            let mut p = format!("{{\"id\":{row},\"items\":[");
            let mut x = u64::try_from(row).expect("row fits in u64") ^ 0x9e37_79b9_7f4a_7c15;
            while p.len() < 600 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                write!(p, "{{\"sku\":\"SKU-{:08x}\",\"qty\":{}}},", x >> 32, x % 50)
                    .expect("writing to a String cannot fail");
            }
            p
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("p", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    0..i64::try_from(rows).expect("row count fits in i64"),
                )),
                Arc::new(StringArray::from_iter_values((0..rows).map(payload))),
            ],
        )?;
        let session = VortexSession::default();
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "wide_point_read.vortex";
        let array = session
            .arrow()
            .from_arrow_record_batch(batch.clone(), &schema)?;
        let mut write =
            ObjectStoreWrite::new(Arc::clone(&object_store), &Path::parse(path)?).await?;
        let mut options = session.write_options();
        if let Some(strategy) = strategy {
            options = options.with_strategy(strategy.build());
        }
        let summary = options.write(&mut write, array.to_array_stream()).await?;
        write.shutdown().await?;

        let bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let table_schema = TableSchema::from(Arc::clone(&schema));
        let filter = logical2physical(&col("a").eq(lit(key)), table_schema.table_schema());
        let mut opener = make_opener(Arc::clone(&object_store), table_schema, Some(filter));
        opener.projection = ProjectionExprs::from_indices(&[1], &schema);
        opener.key_column = Some(Arc::from("a"));
        opener.vortex_reader_factory = Arc::new(CountingReaderFactory {
            object_store,
            bytes: Arc::clone(&bytes),
        });
        take_point_reads();
        let batches = opener
            .open(PartitionedFile::new(path.to_string(), summary.size()))?
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(
            take_point_reads(),
            1,
            "the lookup must take the key-block point read"
        );
        let mut values = Vec::new();
        for batch in &batches {
            let column = batch.column(0);
            match column.as_string_view_opt() {
                Some(view) => values.extend(view.iter().map(|v| v.expect("not null").to_string())),
                None => values.extend(
                    column
                        .as_string::<i32>()
                        .iter()
                        .map(|v| v.expect("not null").to_string()),
                ),
            }
        }
        assert_eq!(
            values,
            vec![payload(usize::try_from(key).expect("key is a row index"))],
            "the lookup must return its row"
        );
        Ok((bytes.load(std::sync::atomic::Ordering::Relaxed), values))
    }

    /// Reads `limit` rows of a filtered scan of a 65,536-row file, in file order when
    /// `ordered`, and returns the bytes read and the values of `a` returned. The first
    /// `heavy_rows` rows carry an 8,000-byte payload, and the rest an 8-byte one, so the
    /// splits that hold them take longest to decode.
    async fn filtered_limit_read(
        limit: Option<u64>,
        ordered: bool,
        heavy_rows: i64,
    ) -> anyhow::Result<(u64, Vec<i64>)> {
        use datafusion::arrow::array::{AsArray, Int64Array};
        use datafusion::arrow::datatypes::Int64Type;

        let rows = 65_536_i64;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("p", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(StringArray::from_iter_values((0..rows).map(|row| {
                    if heavy_rows == 0 {
                        format!("payload-{row:08}-{}", "x".repeat(200))
                    } else if row < heavy_rows {
                        "x".repeat(8_000)
                    } else {
                        format!("{row:08}")
                    }
                }))),
            ],
        )?;
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "filtered_limit.vortex";
        let size = write_arrow_to_vortex(Arc::clone(&object_store), path, batch).await?;

        let bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let table_schema = TableSchema::from(Arc::clone(&schema));
        // Every row past the first hundred matches.
        let filter = logical2physical(&col("a").gt(lit(100_i64)), table_schema.table_schema());
        let mut opener = make_opener(Arc::clone(&object_store), table_schema, Some(filter));
        opener.projection = ProjectionExprs::from_indices(&[0, 1], &schema);
        opener.limit = limit;
        opener.has_output_ordering = ordered;
        // Fewer splits in flight than the file has, as for any file larger than the scan's
        // concurrency: the limit stops splits from starting, not ones already running.
        opener.scan_concurrency = Some(2);
        opener.vortex_reader_factory = Arc::new(CountingReaderFactory {
            object_store,
            bytes: Arc::clone(&bytes),
        });
        let batches = opener
            .open(PartitionedFile::new(path.to_string(), size))?
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        Ok((bytes.load(std::sync::atomic::Ordering::Relaxed), values))
    }

    /// A limit pushed with a filter stops the scan once enough rows match, rather than
    /// decoding every split of the file for the file stream to drop.
    #[tokio::test]
    async fn a_limit_with_a_filter_stops_the_scan_once_it_is_met() -> anyhow::Result<()> {
        let (unlimited_bytes, all) = filtered_limit_read(None, false, 0).await?;
        assert_eq!(
            all.len(),
            65_536 - 101,
            "every row past the first hundred matches"
        );

        let (limited_bytes, limited) = filtered_limit_read(Some(10), false, 0).await?;
        assert!(
            limited.len() >= 10,
            "the scan returns at least the limit: {}",
            limited.len()
        );
        assert!(
            limited.iter().all(|value| *value > 100),
            "every returned row matches the filter: {limited:?}"
        );
        assert!(
            limited_bytes * 2 < unlimited_bytes,
            "a limited scan read {limited_bytes} bytes, an unlimited one {unlimited_bytes}"
        );
        Ok(())
    }

    /// An ordered scan with a filter and a limit returns the first matching rows in file
    /// order, so a sort the plan removed because the file is ordered loses no row: the limit
    /// stops splits from starting, and the rows it keeps are the earliest ones even when later
    /// splits finish first. The first 16,384 rows carry the heavy payload, so an unordered
    /// scan returns rows of a later split first.
    #[tokio::test]
    async fn an_ordered_limit_with_a_filter_returns_the_first_matching_rows() -> anyhow::Result<()>
    {
        let heavy_rows = 16_384;
        let (_, all) = filtered_limit_read(None, true, heavy_rows).await?;
        assert_eq!(
            all,
            (101..65_536).collect::<Vec<i64>>(),
            "an ordered unlimited scan returns every match in file order"
        );

        let (_, limited) = filtered_limit_read(Some(10), true, heavy_rows).await?;
        assert!(
            limited.len() >= 10,
            "the scan returns at least the limit: {}",
            limited.len()
        );
        assert_eq!(
            limited,
            (101..101 + i64::try_from(limited.len())?).collect::<Vec<i64>>(),
            "an ordered limited scan returns the first matches, in order"
        );
        Ok(())
    }

    /// A point read of one row of a wide string column reads only the data block that holds
    /// it once blocks are capped by bytes (spiceai/spiceai#15323). This needs both halves of
    /// the fork's change: blocks over the cap are split, and a read of a row range skips the
    /// split blocks the row selection excludes. Without either, the read asks for every
    /// block of the 8,192-row range that holds the key.
    #[tokio::test]
    async fn a_point_read_of_a_wide_column_reads_one_capped_block() -> anyhow::Result<()> {
        let key = 12_345;
        let (default_bytes, _) = point_read_bytes(None, key).await?;
        // The writer's default strategy with the cap: the session's compressor, restricted to
        // the encodings its editions permit, as the writer builds it.
        let capped = vortex::file::WriteStrategyBuilder::from_session(&SESSION)
            .with_data_block_max_bytes(Some(512 << 10));
        let (capped_bytes, _) = point_read_bytes(Some(capped), key).await?;
        eprintln!("point read bytes: uncapped {default_bytes}, capped {capped_bytes}");
        assert!(
            capped_bytes * 4 < default_bytes,
            "a capped point read asked for {capped_bytes} bytes, an uncapped one {default_bytes}"
        );
        Ok(())
    }

    /// A runtime provider that decides `conjunct` for every file it is asked
    /// about: with the evaluator's whole-file answer, or with `fixed` rows.
    #[derive(Debug)]
    struct DecidingProvider {
        conjunct: PhysicalExprRef,
        fixed: Option<roaring::RoaringTreemap>,
        decide: bool,
    }

    #[async_trait::async_trait]
    impl VortexRuntimeAccessPlanProvider for DecidingProvider {
        async fn runtime_access_plan_for_file(
            &self,
            _file: &PartitionedFile,
            _predicate: Option<&PhysicalExprRef>,
            evaluator: &Arc<dyn VortexConjunctEvaluator>,
        ) -> Option<Arc<VortexAccessPlan>> {
            let rows = match &self.fixed {
                Some(rows) => rows.clone(),
                None => evaluator
                    .true_positions(&self.conjunct)
                    .await
                    .expect("the conjunct evaluates")
                    .expect("the conjunct has a Vortex form"),
            };
            let plan = VortexAccessPlan::default()
                .with_selection(vortex::scan::selection::Selection::IncludeRoaring(rows));
            Some(Arc::new(if self.decide {
                plan.with_decided_conjuncts(vec![Arc::clone(&self.conjunct)])
            } else {
                plan
            }))
        }
    }

    /// Column `a` of every row each byte split of `file` returns, split by split.
    async fn a_per_split(
        object_store: &Arc<dyn ObjectStore>,
        table_schema: &TableSchema,
        byte_splits: &[PartitionedFile],
        predicate: &PhysicalExprRef,
        provider: Option<Arc<dyn VortexRuntimeAccessPlanProvider>>,
    ) -> anyhow::Result<Vec<Vec<i32>>> {
        let mut opener = make_opener(
            Arc::clone(object_store),
            table_schema.clone(),
            Some(Arc::clone(predicate)),
        );
        opener.runtime_access_plan_provider = provider;
        let mut per_split = Vec::with_capacity(byte_splits.len());
        for split in byte_splits {
            let mut values: Vec<i32> = opener
                .open(split.clone())
                .expect("opener should open the split")
                .await
                .expect("opening should produce a stream")
                .try_collect::<Vec<_>>()
                .await?
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            values.sort_unstable();
            per_split.push(values);
        }
        Ok(per_split)
    }

    fn byte_splits(file_path: &str, data_size: u64, splits: u64) -> Vec<PartitionedFile> {
        (0..splits)
            .map(|i| {
                PartitionedFile::new_with_range(
                    file_path.to_string(),
                    data_size,
                    i64::try_from(data_size * i / splits).expect("split start fits i64"),
                    i64::try_from(data_size * (i + 1) / splits).expect("split end fits i64"),
                )
            })
            .collect()
    }

    #[derive(Debug, Default)]
    struct Observed {
        reused: u64,
        evaluated: RoaringTreemap,
        matches: RoaringTreemap,
    }

    /// One term of the conjunct, the rows known of it, and where to record the
    /// rows a scan evaluates, unless the provider keeps none.
    #[derive(Debug)]
    struct Term {
        expr: PhysicalExprRef,
        known: Option<KnownRows>,
        observed: Option<Arc<Mutex<Observed>>>,
    }

    #[derive(Debug)]
    struct PartialProvider {
        conjunct: PhysicalExprRef,
        rows: u64,
        terms: Vec<Term>,
    }

    #[async_trait::async_trait]
    impl VortexRuntimeAccessPlanProvider for PartialProvider {
        async fn runtime_access_plan_for_file(
            &self,
            file: &PartitionedFile,
            _predicate: Option<&PhysicalExprRef>,
            _evaluator: &Arc<dyn VortexConjunctEvaluator>,
        ) -> Option<Arc<VortexAccessPlan>> {
            let expected_rows = self.rows;
            let terms = self
                .terms
                .iter()
                .map(|term| CachedTerm {
                    term: Arc::clone(&term.expr),
                    known: term.known.clone(),
                    record: term.observed.clone().map(|observed| -> RecordRows {
                        Arc::new(move |rows, reused, covered, matches| {
                            assert_eq!(rows, expected_rows);
                            let mut observed = observed.lock();
                            observed.reused += reused;
                            observed.evaluated |= covered;
                            observed.matches |= matches;
                        })
                    }),
                })
                .collect();
            VortexAccessPlan::cache_conjunct(file, &self.conjunct, terms);
            None
        }
    }

    async fn scan_with_partial_cache(
        store: &Arc<dyn ObjectStore>,
        schema: &TableSchema,
        splits: &[PartitionedFile],
        predicate: &PhysicalExprRef,
        rows: u64,
        known: Option<(RoaringTreemap, RoaringTreemap)>,
    ) -> anyhow::Result<(Vec<i32>, Observed)> {
        let observed = Arc::new(Mutex::new(Observed::default()));
        let provider = Arc::new(PartialProvider {
            conjunct: Arc::clone(predicate),
            rows,
            terms: vec![Term {
                expr: Arc::clone(predicate),
                known: known.map(|(covered, matches)| KnownRows {
                    covered: Some(Arc::new(covered)),
                    matches: Arc::new(matches),
                }),
                observed: Some(Arc::clone(&observed)),
            }],
        });
        let kept = a_per_split(store, schema, splits, predicate, Some(provider)).await?;
        Ok((kept.concat(), std::mem::take(&mut *observed.lock())))
    }

    /// Vortex reduces an identity string cast when optimizing a point read.
    /// Its bound predicate must still find the cached row.
    #[tokio::test]
    async fn partial_conjunct_cache_serves_an_optimized_point_read() -> anyhow::Result<()> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::expr_fn::cast;

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "partial-point.vortex";
        let keys = (0..24_576).map(Some).collect();
        let (schema, size) = write_keyed(Arc::clone(&store), path, "a", keys).await?;
        let file = PartitionedFile::new(path.to_string(), size);
        let pattern = lit(ScalarValue::LargeUtf8(Some("%-42%".to_string())));
        let like = cast(col("p"), DataType::LargeUtf8).like(pattern);
        let predicate = col("a").eq(lit(42_i64)).and(like.clone());
        let expected = read_keyed(&store, &schema, &file, &predicate, None).await?;
        assert_eq!(expected, [(Some(42), "row-42".to_string())]);
        let filter = logical2physical(&predicate, &schema);
        let mut opener = make_opener(store, TableSchema::from(Arc::clone(&schema)), Some(filter));
        opener.projection = ProjectionExprs::from_indices(&[0, 1], &schema);
        opener.key_column = Some(Arc::from("a"));
        let observed = Arc::new(Mutex::new(Observed::default()));
        let known: Arc<RoaringTreemap> = Arc::new([42].into_iter().collect());
        opener.runtime_access_plan_provider = Some(Arc::new(PartialProvider {
            conjunct: logical2physical(&like, &schema),
            rows: 24_576,
            terms: vec![Term {
                expr: logical2physical(&like, &schema),
                known: Some(KnownRows {
                    covered: Some(Arc::clone(&known)),
                    matches: known,
                }),
                observed: Some(Arc::clone(&observed)),
            }],
        }));
        take_point_reads();
        let batches = opener.open(file)?.await?.try_collect::<Vec<_>>().await?;
        assert_eq!(take_point_reads(), 1);
        let keys: Vec<_> = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().iter())
            .collect();
        assert_eq!(keys, [expected[0].0]);
        assert_eq!(observed.lock().reused, 1);
        Ok(())
    }

    /// The selection omits a known match at row 7. One split has both a
    /// cached match and an unknown row, another has an unknown match and a
    /// cached non-match. Only the unknown inputs may extend coverage.
    #[tokio::test]
    async fn partial_conjunct_masks_respect_split_offsets_and_row_selection() -> anyhow::Result<()>
    {
        use vortex::scan::selection::Selection;

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "partial.vortex";
        let size = write_chunked_ascending(Arc::clone(&store), path, 4, 4_096).await?;
        let schema = TableSchema::from(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("p", DataType::Utf8, false),
        ])));
        let mut splits = byte_splits(path, size, 4);
        for split in &mut splits {
            let selected = [8, 4_103, 4_104, 8_199, 8_201, 12_295]
                .into_iter()
                .collect();
            split.extensions.insert(
                VortexAccessPlan::default().with_selection(Selection::IncludeRoaring(selected)),
            );
        }
        let like = logical2physical(&col("p").like(lit("%-7-%")), schema.table_schema());
        let covered = [7, 4_103, 8_201, 12_295].into_iter().collect();
        // 4_104 is not covered. Even a malformed provider must not let
        // that row pass the filter without evaluation.
        let matches = [7, 4_103, 4_104, 12_295].into_iter().collect();
        let (kept, observed) = scan_with_partial_cache(
            &store,
            &schema,
            &splits,
            &like,
            16_384,
            Some((covered, matches)),
        )
        .await?;
        assert_eq!(kept, [4_103, 8_199, 12_295]);
        assert_eq!(observed.reused, 3);
        assert_eq!(observed.evaluated, [8, 4_104, 8_199].into_iter().collect());
        assert_eq!(observed.matches, [8_199].into_iter().collect());
        Ok(())
    }

    /// Each branch of a disjunction is evaluated only over the selected rows it
    /// is missing, a branch over a column the file lacks included, and a row is
    /// kept when any branch is TRUE for it, whichever of the others are NULL.
    #[tokio::test]
    async fn partial_disjunction_evaluates_each_branch_where_it_is_missing() -> anyhow::Result<()> {
        use vortex::scan::selection::Selection;

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "branches.vortex";
        let batch = record_batch!(
            ("a", Int32, vec![0, 1, 2, 3, 4, 5, 6]),
            (
                "p",
                Utf8,
                vec![
                    Some("x-a"),
                    Some("x-a"),
                    None,
                    Some("x-c"),
                    None,
                    Some("x-a"),
                    Some("x")
                ]
            ),
            (
                "q",
                Utf8,
                vec![
                    None,
                    None,
                    Some("y-d"),
                    Some("y"),
                    None,
                    Some("y-d"),
                    Some("y-d")
                ]
            )
        )?;
        let mut fields = batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("absent", DataType::Utf8, true)));
        let schema = TableSchema::from(Arc::new(Schema::new(fields)));
        let size = write_arrow_to_vortex(Arc::clone(&store), path, batch).await?;
        let mut file = PartitionedFile::new(path.to_string(), size);
        let selected = [0, 2, 3, 4, 5, 6].into_iter().collect();
        file.extensions.insert(
            VortexAccessPlan::default().with_selection(Selection::IncludeRoaring(selected)),
        );

        let branches = [
            col("p").like(lit("%-a%")),
            col("q").like(lit("%-d%")),
            col("absent").like(lit("%-z%")),
            col("p").like(lit("%-c%")),
        ];
        let conjunct = branches
            .iter()
            .cloned()
            .reduce(datafusion::logical_expr::Expr::or)
            .expect("branches");
        let conjunct = logical2physical(&conjunct, schema.table_schema());
        let bitmap = |rows: &[u64]| Arc::new(rows.iter().copied().collect::<RoaringTreemap>());
        let every_row = KnownRows {
            covered: None,
            matches: bitmap(&[0, 1, 5]),
        };
        let some_rows = KnownRows {
            covered: Some(bitmap(&[0, 1, 2, 3])),
            matches: bitmap(&[2]),
        };
        let observed: [_; 3] = std::array::from_fn(|_| Arc::new(Mutex::new(Observed::default())));
        let terms = branches
            .iter()
            .zip([Some(every_row), Some(some_rows), None, None])
            .enumerate()
            .map(|(i, (branch, known))| Term {
                expr: logical2physical(branch, schema.table_schema()),
                known,
                observed: observed.get(i).cloned(),
            })
            .collect();
        let provider = Arc::new(PartialProvider {
            conjunct: Arc::clone(&conjunct),
            rows: 7,
            terms,
        });
        let uncached = a_per_split(&store, &schema, &[file.clone()], &conjunct, None).await?;
        let kept = a_per_split(&store, &schema, &[file], &conjunct, Some(provider)).await?;
        assert_eq!(uncached, [[0, 2, 3, 5, 6]]);
        assert_eq!(kept, uncached);

        let seen = observed.map(|observed| std::mem::take(&mut *observed.lock()));
        let rows = |rows: &RoaringTreemap| rows.iter().collect::<Vec<_>>();
        assert_eq!(seen.each_ref().map(|seen| seen.reused), [6, 3, 0]);
        assert_eq!(rows(&seen[0].evaluated), [0_u64; 0]);
        assert_eq!(rows(&seen[1].evaluated), [4, 5, 6]);
        assert_eq!(rows(&seen[1].matches), [5, 6]);
        assert_eq!(rows(&seen[2].evaluated), [0, 2, 3, 4, 5, 6]);
        assert_eq!(rows(&seen[2].matches), [0_u64; 0]);
        Ok(())
    }

    /// The file stores `Payload` at index 0, but the provider sees it at index 1.
    /// A second scan must reuse the first selection, including a miss and a NULL.
    #[rstest]
    #[case::literal(false)]
    #[case::partition_pattern(true)]
    #[tokio::test]
    async fn partial_conjunct_cache_reuses_rows_with_reordered_columns(
        #[case] partition_pattern: bool,
    ) -> anyhow::Result<()> {
        use vortex::scan::selection::Selection;

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "reordered.vortex";
        let batch = record_batch!(
            (
                "Payload",
                Utf8,
                vec![
                    Some("hit"),
                    Some("miss"),
                    None,
                    Some("new hit"),
                    Some("last hit")
                ]
            ),
            ("RowId", Int32, vec![10, 20, 30, 40, 50])
        )?;
        let mut schema = TableSchema::builder(batch.project(&[1, 0])?.schema());
        let size = write_arrow_to_vortex(Arc::clone(&store), path, batch).await?;
        let mut file = PartitionedFile::new(path.to_string(), size);
        let pattern = if partition_pattern {
            // Replacing the partition column makes the cast a constant to fold.
            let field = Field::new("Pattern", DataType::LargeUtf8, false);
            schema = schema.with_table_partition_cols(vec![Arc::new(field)]);
            file.partition_values = vec![ScalarValue::LargeUtf8(Some("%hit%".to_string()))];
            cast(ident("Pattern"), DataType::Utf8)
        } else {
            lit("%hit%")
        };
        let schema = schema.build();
        let like = logical2physical(&ident("Payload").like(pattern), schema.table_schema());
        let selected = |positions: &[u64]| {
            let mut split = file.clone();
            let rows = positions.iter().copied().collect();
            split.extensions.insert(
                VortexAccessPlan::default().with_selection(Selection::IncludeRoaring(rows)),
            );
            [split]
        };

        let (first, cold) =
            scan_with_partial_cache(&store, &schema, &selected(&[0, 1, 2]), &like, 5, None).await?;
        let known = Some((cold.evaluated.clone(), cold.matches.clone()));
        let (second, warm) =
            scan_with_partial_cache(&store, &schema, &selected(&[0, 1, 2, 3]), &like, 5, known)
                .await?;
        assert_eq!(first, [10]);
        assert_eq!(second, [10, 40]);
        assert_eq!((cold.evaluated.len(), warm.reused), (3, 3));
        assert_eq!(cold.reused, 0);
        assert_eq!(cold.evaluated, [0, 1, 2].into_iter().collect());
        assert_eq!(cold.matches, [0].into_iter().collect());
        assert_eq!(warm.evaluated, [3].into_iter().collect());
        assert_eq!(warm.matches, [3].into_iter().collect());
        Ok(())
    }

    /// A decided conjunct's whole-file positions count from the file's first row,
    /// so every byte split reads exactly the rows of its own range that the
    /// filter would have kept.
    #[tokio::test]
    async fn every_byte_split_reads_its_rows_of_a_whole_file_selection() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "decided.vortex";
        let data_size = write_chunked_ascending(object_store.clone(), file_path, 16, 4_096).await?;
        let table_schema = TableSchema::from(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("p", DataType::Utf8, false),
        ])));
        let splits = byte_splits(file_path, data_size, 4);
        // Row 7 of every 4,096-row chunk, plus the rows `a >= 60000` keeps.
        let like = logical2physical(&col("p").like(lit("%-7-%")), table_schema.table_schema());
        let predicate = logical2physical(
            &col("p").like(lit("%-7-%")).and(col("a").gt_eq(lit(30_000))),
            table_schema.table_schema(),
        );

        let scanned = a_per_split(&object_store, &table_schema, &splits, &predicate, None).await?;
        let expected: Vec<i32> = (0..16)
            .map(|chunk| chunk * 4_096 + 7)
            .filter(|a| *a >= 30_000)
            .collect();
        assert_eq!(
            scanned.concat(),
            expected,
            "precondition: the scan's own answer"
        );
        assert!(
            scanned.iter().filter(|rows| !rows.is_empty()).count() > 1,
            "precondition: the matches span several splits: {scanned:?}"
        );

        let provider = Arc::new(DecidingProvider {
            conjunct: Arc::clone(&like),
            fixed: None,
            decide: true,
        });
        let cached = a_per_split(
            &object_store,
            &table_schema,
            &splits,
            &predicate,
            Some(provider),
        )
        .await?;
        assert_eq!(
            cached, scanned,
            "each split returns the rows it returned before"
        );
        Ok(())
    }

    /// The scan leaves a decided conjunct out of the file's filter: given rows
    /// that do not satisfy it, it returns them, which only a scan that never
    /// evaluated the conjunct can do. Undecided, the same selection is filtered.
    #[tokio::test]
    async fn a_decided_conjunct_is_not_evaluated_again() -> anyhow::Result<()> {
        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let file_path = "dropped.vortex";
        let data_size = write_chunked_ascending(object_store.clone(), file_path, 4, 4_096).await?;
        let table_schema = TableSchema::from(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("p", DataType::Utf8, false),
        ])));
        let whole = [PartitionedFile::new(file_path.to_string(), data_size)];
        let like = logical2physical(&col("p").like(lit("%-7-%")), table_schema.table_schema());
        let predicate = logical2physical(
            &col("p").like(lit("%-7-%")).and(col("a").lt(lit(10_000))),
            table_schema.table_schema(),
        );
        let rows: roaring::RoaringTreemap = [0_u64, 1, 2, 12_000].into_iter().collect();
        for (decide, expected) in [(true, vec![0, 1, 2]), (false, vec![])] {
            let provider = Arc::new(DecidingProvider {
                conjunct: Arc::clone(&like),
                fixed: Some(rows.clone()),
                decide,
            });
            let read = a_per_split(
                &object_store,
                &table_schema,
                &whole,
                &predicate,
                Some(provider),
            )
            .await?;
            assert_eq!(read.concat(), expected, "decided: {decide}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn filtered_projected_scan_and_point_read_access_each_segment_once() -> anyhow::Result<()>
    {
        use datafusion::arrow::datatypes::Int64Type;

        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "filtered_projected_once.vortex";
        let ids: Vec<i64> = (1..=12_000).collect();
        let vs: Vec<i64> = (1..=12_000).map(|i| i % 97).collect();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
            ])),
            vec![
                Arc::new(datafusion::arrow::array::Int64Array::from(ids)),
                Arc::new(datafusion::arrow::array::Int64Array::from(vs)),
            ],
        )?;
        let file_schema = batch.schema();
        let size = write_arrow_to_vortex(Arc::clone(&object_store), path, batch).await?;
        let file = PartitionedFile::new(path.to_string(), size);
        let table_schema = TableSchema::from(Arc::clone(&file_schema));
        let file_metadata_cache = datafusion::prelude::SessionContext::new()
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();

        let collect_pairs = |batches: &[RecordBatch]| -> Vec<(i64, i64)> {
            let mut pairs = Vec::new();
            for batch in batches {
                let ids = batch.column(0).as_primitive::<Int64Type>();
                let vs = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    pairs.push((ids.value(row), vs.value(row)));
                }
            }
            pairs.sort_unstable();
            pairs
        };
        let expected_v13: Vec<(i64, i64)> = (1..=12_000_i64)
            .filter(|i| i % 97 == 13)
            .map(|i| (i, 13))
            .collect();
        assert_eq!(expected_v13.len(), 124);

        let shared_cache = SharedSegmentCache::new(64 << 20, false, "test_filtered_projected");

        // Filtered + projected scans (`WHERE v = 13` and non-mergeable multi-conjunct
        // `WHERE v = 13 AND v <> 14`, which `find_between` leaves as two conjuncts):
        // warm the footer and segment caches on the first scan, then verify subsequent scans with
        // the cached footer access 3 segments (`v` zones, `v` data, `id` data) with 3 hits, not 4+.
        let run_scan = |filter: PhysicalExprRef| {
            let object_store = Arc::clone(&object_store);
            let table_schema = table_schema.clone();
            let file_metadata_cache = Arc::clone(&file_metadata_cache);
            let shared_cache = Arc::clone(&shared_cache);
            let file = file.clone();
            async move {
                let mut opener = make_opener(object_store, table_schema.clone(), Some(filter));
                opener.projection =
                    ProjectionExprs::from_indices(&[0, 1], table_schema.file_schema());
                opener.file_metadata_cache = Some(file_metadata_cache);
                opener.segment_cache = Some(shared_cache);

                let batches = opener.open(file)?.await?.try_collect::<Vec<_>>().await?;
                anyhow::Ok(batches)
            }
        };
        let single_scan_filter = logical2physical(&col("v").eq(lit(13_i64)), &file_schema);
        let multi_scan_filter = logical2physical(
            &col("v").eq(lit(13_i64)).and(col("v").not_eq(lit(14_i64))),
            &file_schema,
        );
        // Warm footer and segment caches.
        assert_eq!(
            collect_pairs(&run_scan(Arc::clone(&single_scan_filter)).await?),
            expected_v13
        );
        for (label, filter) in [
            ("single-conjunct scan", single_scan_filter),
            ("multi-conjunct scan", multi_scan_filter),
        ] {
            let accesses_before = shared_cache.accesses();
            let hits_before = shared_cache.hits();
            let batches = run_scan(filter).await?;
            assert_eq!(collect_pairs(&batches), expected_v13, "{label}");
            assert_eq!(
                shared_cache.accesses() - accesses_before,
                3,
                "{label} must access zones, filter column, and output column once each"
            );
            assert_eq!(shared_cache.hits() - hits_before, 3, "{label}");
        }

        // Filtered + projected point reads (`WHERE id = 42` and multi-conjunct
        // `WHERE id = 42 AND v = 42` with key_column = `id`): warm key blocks, footer, and segment
        // caches once, then verify each point read accesses `id` and `v` once each (2, not 3+).
        let point_cache = SharedSegmentCache::new(64 << 20, false, "test_point_read");
        let run_point_read = |filter: PhysicalExprRef| {
            let object_store = Arc::clone(&object_store);
            let table_schema = table_schema.clone();
            let file_metadata_cache = Arc::clone(&file_metadata_cache);
            let point_cache = Arc::clone(&point_cache);
            let file = file.clone();
            async move {
                take_point_reads();
                let mut opener = make_opener(object_store, table_schema.clone(), Some(filter));
                opener.projection =
                    ProjectionExprs::from_indices(&[0, 1], table_schema.file_schema());
                opener.file_metadata_cache = Some(file_metadata_cache);
                opener.segment_cache = Some(point_cache);
                opener.key_column = Some(Arc::from("id"));
                let batches = opener.open(file)?.await?.try_collect::<Vec<_>>().await?;
                assert_eq!(take_point_reads(), 1);
                anyhow::Ok(batches)
            }
        };
        let single_point_filter = logical2physical(&col("id").eq(lit(42_i64)), &file_schema);
        let multi_point_filter = logical2physical(
            &col("id").eq(lit(42_i64)).and(col("v").eq(lit(42_i64))),
            &file_schema,
        );
        // First call populates key-block cache and segment cache.
        assert_eq!(
            collect_pairs(&run_point_read(Arc::clone(&single_point_filter)).await?),
            vec![(42, 42)]
        );
        for (label, filter) in [
            ("single-conjunct point read", single_point_filter),
            ("multi-conjunct point read", multi_point_filter),
        ] {
            let accesses_before = point_cache.accesses();
            let hits_before = point_cache.hits();
            let batches = run_point_read(filter).await?;
            assert_eq!(collect_pairs(&batches), vec![(42, 42)], "{label}");
            assert_eq!(
                point_cache.accesses() - accesses_before,
                2,
                "{label} must access `id` and `v` once each"
            );
            assert_eq!(point_cache.hits() - hits_before, 2, "{label}");
        }
        Ok(())
    }

    /// A task of [`SteppedExecutor`].
    struct SteppedTask {
        future: Mutex<Option<BoxFuture<'static, ()>>>,
        queued: AtomicBool,
        reads_file: bool,
        executor: Weak<SteppedExecutor>,
    }

    impl Wake for SteppedTask {
        fn wake(self: Arc<Self>) {
            let Some(executor) = self.executor.upgrade() else {
                return;
            };
            if !self.queued.swap(true, Ordering::SeqCst) {
                executor.queue.lock().push_back(self);
            }
        }
    }

    struct AbortStepped(Arc<SteppedTask>);

    impl AbortHandle for AbortStepped {
        fn abort(self: Box<Self>) {
            let future = self.0.future.lock().take();
            drop(future);
        }
    }

    /// Runs spawned tasks on the test's thread, so that the test decides when a file read
    /// finishes relative to the scan tasks that wait for it.
    struct SteppedExecutor {
        this: Weak<SteppedExecutor>,
        queue: Mutex<VecDeque<Arc<SteppedTask>>>,
        /// Whether spawned tasks read files rather than scan them.
        opening: AtomicBool,
    }

    impl SteppedExecutor {
        fn new() -> Arc<Self> {
            Arc::new_cyclic(|this| Self {
                this: Weak::clone(this),
                queue: Mutex::default(),
                opening: AtomicBool::new(false),
            })
        }

        fn push(&self, future: BoxFuture<'static, ()>, reads_file: bool) -> AbortHandleRef {
            let task = Arc::new(SteppedTask {
                future: Mutex::new(Some(future)),
                queued: AtomicBool::new(true),
                reads_file,
                executor: Weak::clone(&self.this),
            });
            self.queue.lock().push_back(Arc::clone(&task));
            Box::new(AbortStepped(task))
        }

        fn next(&self, matches: impl Fn(&SteppedTask) -> bool) -> Option<Arc<SteppedTask>> {
            let mut queue = self.queue.lock();
            let index = queue.iter().position(|task| matches(task))?;
            queue.remove(index)
        }

        fn poll(task: &Arc<SteppedTask>) {
            task.queued.store(false, Ordering::SeqCst);
            let waker = Waker::from(Arc::clone(task));
            let mut future = task.future.lock();
            if let Some(running) = future.as_mut()
                && running
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_ready()
            {
                *future = None;
            }
        }

        /// Polls the scan tasks until each waits for a file read, then finishes the reads. The
        /// tasks a read woke stay queued. Returns how many tasks the reads woke.
        fn finish_reads_scans_wait_for(&self) -> usize {
            while let Some(task) = self.next(|task| !task.reads_file) {
                Self::poll(&task);
            }
            while let Some(task) = self.next(|task| task.reads_file) {
                Self::poll(&task);
            }
            self.queue.lock().len()
        }

        /// Drives `future` and the spawned tasks. `None` once nothing is left to wake it.
        fn run<F: Future>(&self, future: F) -> Option<F::Output> {
            let mut future = std::pin::pin!(future);
            let (waker, woken) = flag_waker();
            loop {
                let polled = future.as_mut().poll(&mut Context::from_waker(&waker));
                if let Poll::Ready(output) = polled {
                    return Some(output);
                }
                while let Some(task) = self.next(|_| true) {
                    Self::poll(&task);
                }
                if !woken.swap(false, Ordering::SeqCst) {
                    return None;
                }
            }
        }
    }

    /// A waker and the flag it sets.
    fn flag_waker() -> (Waker, Arc<AtomicBool>) {
        struct Flag(Arc<AtomicBool>);
        impl Wake for Flag {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let woken = Arc::new(AtomicBool::new(false));
        (Waker::from(Arc::new(Flag(Arc::clone(&woken)))), woken)
    }

    impl Executor for SteppedExecutor {
        fn spawn(&self, future: BoxFuture<'static, ()>) -> AbortHandleRef {
            self.push(future, self.opening.load(Ordering::SeqCst))
        }

        fn spawn_io(&self, future: BoxFuture<'static, ()>) -> AbortHandleRef {
            self.push(future, true)
        }

        fn spawn_cpu(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
            self.push(async move { task() }.boxed(), false)
        }

        fn spawn_blocking_io(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
            self.push(async move { task() }.boxed(), true)
        }
    }

    /// Two partitions scan byte ranges of one file that fall in one chunk of `a`, so they
    /// share its read. The read finishes while both wait for it, and the first is dropped
    /// before it is polled again, as a satisfied `LIMIT` or a tightened `TopK` filter drops
    /// it. The second partition still gets the chunk.
    #[tokio::test]
    async fn a_dropped_partition_does_not_strand_a_read_it_shares() -> anyhow::Result<()> {
        // Exceed the scan's split row limit so both partitions read the same chunk of `a`.
        const CHUNKS: u32 = 16;
        const ROWS_PER_CHUNK: u32 = 8192;

        let object_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = "/path/shared.vortex";
        let size = write_chunked_ascending(Arc::clone(&object_store), path, CHUNKS, ROWS_PER_CHUNK)
            .await?;
        let table_schema = TableSchema::from(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("p", DataType::Utf8, false),
        ])));

        let executor = SteppedExecutor::new();
        let runtime = Arc::clone(&executor) as Arc<dyn Executor>;
        let session = VortexSession::default().with_handle(Handle::new(Arc::downgrade(&runtime)));
        let layout_readers = Arc::<DashMap<Path, Weak<dyn LayoutReader>>>::default();
        // Reading a footer also reads the end of the file, which can hold all of `a`.
        let footers = datafusion::prelude::SessionContext::new()
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        cache_footer(
            &footers,
            PartitionedFile::new(path.to_string(), size).object_meta,
            Arc::new(CachedVortexMetadata::new(
                &SESSION
                    .open_options()
                    .open_object_store(&object_store, Path::parse(path)?)
                    .await?,
            )),
            "test",
        );
        let open = |start: u64, end: u64| -> anyhow::Result<_> {
            let mut opener = make_opener(Arc::clone(&object_store), table_schema.clone(), None);
            opener.session = session.clone();
            opener.layout_readers = Arc::clone(&layout_readers);
            opener.file_metadata_cache = Some(Arc::clone(&footers));
            let file = PartitionedFile::new(path.to_string(), size)
                .with_range(i64::try_from(start)?, i64::try_from(end)?);
            executor.opening.store(true, Ordering::SeqCst);
            let stream = executor
                .run(opener.open(file)?)
                .expect("the open should finish")?;
            executor.opening.store(false, Ordering::SeqCst);
            Ok(stream)
        };
        let mut first = open(0, size / 2)?;
        let mut second = open(size / 2, size)?.try_collect::<Vec<_>>();

        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.poll_next_unpin(&mut cx).is_pending());
        assert!(second.poll_unpin(&mut cx).is_pending());
        assert!(
            executor.finish_reads_scans_wait_for() > 1,
            "both partitions should wait for the read"
        );
        drop(first);

        let batches = executor
            .run(second)
            .expect("the second partition should not wait forever")?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, (CHUNKS * ROWS_PER_CHUNK / 2) as usize);
        Ok(())
    }
}
