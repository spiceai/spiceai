// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::cmp::Ordering;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::Weak;

use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::TableSchema;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_groups::FileGroupPartitioner;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::FileOpener;
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use datafusion_physical_expr::LexOrdering;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::conjunction;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion_physical_expr::split_conjunction;
use datafusion_physical_expr_adapter::DefaultPhysicalExprAdapterFactory;
use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion_physical_expr_common::physical_expr::fmt_sql;
use datafusion_physical_plan::DisplayFormatType;
use datafusion_physical_plan::PhysicalExpr;
use datafusion_physical_plan::apply_expression_roots;
use datafusion_physical_plan::filter_pushdown::FilterPushdownPropagation;
use datafusion_physical_plan::filter_pushdown::PushedDown;
use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
use object_store::ObjectStore;
use object_store::path::Path;
use vortex::arrow::ArrowSessionExt;
use vortex::file::VORTEX_FILE_EXTENSION;
use vortex::io::InstrumentedReadAt;
use vortex::layout::LayoutReader;
use vortex::layout::scan::metrics::ScanMetrics;
use vortex::metrics::DefaultMetricsRegistry;
use vortex::metrics::Label;
use vortex::metrics::MetricsRegistry;
use vortex::session::VortexSession;
use vortex_utils::aliases::dash_map::DashMap;

use super::VortexRuntimeAccessPlanProvider;
use super::cache::StoreFooters;
use super::opener::BoundFilters;
use super::opener::NaturalSplits;
use super::opener::VortexOpener;
use super::opener::contains_dynamic_filter;
use super::opener::open_vortex_file;
use super::proven_true::FileFacts;
use super::proven_true::ProvenByFile;
use super::proven_true::ProvenTrue;
use super::proven_true::proven_true;
use super::proven_true::proven_true_by_listing;
use super::segment_cache::SharedSegmentCache;
use crate::ProjectionPushdown;
use crate::ScanConcurrency;
use crate::VortexTableOptions;
use crate::convert::exprs::DefaultExpressionConvertor;
use crate::convert::exprs::ExpressionConvertor;
use crate::convert::schema::calculate_physical_schema;
use crate::metrics::PATH_LABEL;
use crate::persistent::reader::DefaultVortexReaderFactory;
use crate::persistent::reader::VortexReaderFactory;

/// Execution plan for reading one or more Vortex files, intended to be consumed by [`DataSourceExec`].
///
/// [`DataSourceExec`]: datafusion_datasource::source::DataSourceExec
#[derive(Clone)]
pub struct VortexSource {
    pub(crate) session: VortexSession,
    pub(crate) table_schema: TableSchema,
    pub(crate) projection: ProjectionExprs,
    /// Combined predicate expression containing all filters from `DataFusion` query planning.
    /// Used with `FilePruner` to skip files based on statistics and partition values.
    pub(crate) full_predicate: Option<PhysicalExprRef>,
    /// Subset of predicates that can be pushed down into Vortex scan operations.
    /// These are expressions that Vortex can efficiently evaluate during scanning.
    pub(crate) vortex_predicate: Option<PhysicalExprRef>,
    /// Conjuncts taken out of both predicates because every file this source
    /// reads was proven to satisfy them for every row (see
    /// [`Self::without_conjuncts`]). The scan no longer evaluates them, but its
    /// rows are still restricted by them.
    proven_conjuncts: Vec<PhysicalExprRef>,
    pub(crate) batch_size: Option<usize>,
    df_metrics: ExecutionPlanMetricsSet,
    /// Shared layout readers, the source only lives as long as one scan.
    ///
    /// Sharing the readers allows us to only read every layout once from the file, even across partitions.
    layout_readers: Arc<DashMap<Path, Weak<dyn LayoutReader>>>,
    /// Shared bound filter trees, so every partition hands a file the same tree.
    bound_filters: Arc<BoundFilters>,
    /// Shared full-file natural split ranges keyed by path.
    natural_split_ranges: Arc<DashMap<Path, Arc<NaturalSplits>>>,
    /// Per file, the static filter conjuncts its footer statistics prove TRUE for
    /// every row, shared by every split of the scan (see `proven_true`).
    proven_true_by_file: ProvenByFile,
    expression_convertor: Arc<dyn ExpressionConvertor>,
    pub(super) expected_etags: bool,
    pub(crate) vortex_reader_factory: Option<Arc<dyn VortexReaderFactory>>,
    vx_metrics_registry: Arc<dyn MetricsRegistry>,
    scan_metrics: ScanMetrics,
    file_metadata_cache: Option<Arc<FileMetadataCache>>,
    segment_cache: Option<Arc<SharedSegmentCache>>,
    target_partitions: Option<usize>,
    /// Whether to enable expression pushdown into the underlying Vortex scan.
    options: VortexTableOptions,
    /// When `false`, [`FileSource::supports_repartitioning`] returns `false`, so
    /// `DataFusion`'s `repartition_file_scans` rule will not byte-range-split this
    /// source's file group. Highly selective scans (PK point lookups) set this:
    /// the fan-out only multiplies per-split Vortex footer-opens the lookup never
    /// needs. Default `true`, preserving full-scan read parallelism.
    allow_repartitioning: bool,
    /// Optional provider retained until file-open time so runtime predicates can
    /// contribute row selections after dynamic filters have been populated.
    runtime_access_plan_provider: Option<Arc<dyn VortexRuntimeAccessPlanProvider>>,
    /// Column whose equality predicates are answered from per-file key blocks.
    key_column: Option<Arc<str>>,
    /// The order in which a scan whose partitions share their files opens them.
    file_read_order: Option<FileReadOrder>,
}

/// Files ordered by the best value a sort on `column` could take from each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileReadOrder {
    /// The column's index in the table schema.
    column: usize,
    descending: bool,
}

impl FileReadOrder {
    /// `file`'s best value: its maximum for a descending sort, its minimum for an
    /// ascending one. `None` when its statistics report none.
    fn best(self, file: &PartitionedFile) -> Option<ScalarValue> {
        let column = file
            .statistics
            .as_ref()?
            .column_statistics
            .get(self.column)?;
        let bound = if self.descending {
            &column.max_value
        } else {
            &column.min_value
        };
        bound.get_value().filter(|value| !value.is_null()).cloned()
    }

    /// `files`, best first. A file with no bound could hold any value and no
    /// filter skips it, so it comes before the others. Equal files keep their
    /// order, and so do all of them when their bounds' types differ.
    fn apply(self, files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        let mut keyed: Vec<_> = files
            .into_iter()
            .map(|file| (self.best(&file), file))
            .collect();
        let mut types = keyed
            .iter()
            .filter_map(|(best, _)| best.as_ref())
            .map(ScalarValue::data_type);
        let first = types.next();
        if types.all(|data_type| Some(data_type) == first) {
            keyed.sort_by(|(a, _), (b, _)| match (a, b) {
                (Some(a), Some(b)) => {
                    let ascending = a.partial_cmp(b).unwrap_or(Ordering::Equal);
                    if self.descending {
                        ascending.reverse()
                    } else {
                        ascending
                    }
                }
                (a, b) => a.is_some().cmp(&b.is_some()),
            });
        }
        keyed.into_iter().map(|(_, file)| file).collect()
    }
}

impl VortexSource {
    /// Creates a new `VortexSource` with default configuration and a provided [`VortexSession`].
    /// Meant to be used with a [`FileScanConfig`] to scan a file with the provided schema.
    ///
    /// Can be configured using the provided methods.
    #[must_use]
    pub fn new(table_schema: TableSchema, session: VortexSession) -> Self {
        let full_schema = table_schema.table_schema();
        let indices = (0..full_schema.fields().len()).collect::<Vec<_>>();
        let projection = ProjectionExprs::from_indices(&indices, full_schema);
        let vx_metrics_registry = Arc::new(DefaultMetricsRegistry::default());
        let scan_metrics = ScanMetrics::new(vx_metrics_registry.as_ref());

        Self {
            session,
            table_schema,
            projection,
            full_predicate: None,
            vortex_predicate: None,
            proven_conjuncts: Vec::new(),
            batch_size: None,
            df_metrics: ExecutionPlanMetricsSet::default(),
            layout_readers: Arc::new(DashMap::default()),
            bound_filters: Arc::default(),
            natural_split_ranges: Arc::new(DashMap::default()),
            proven_true_by_file: Arc::new(DashMap::default()),
            expression_convertor: Arc::new(DefaultExpressionConvertor::default()),
            expected_etags: false,
            vortex_reader_factory: None,
            vx_metrics_registry,
            scan_metrics,
            file_metadata_cache: None,
            segment_cache: None,
            target_partitions: None,
            options: VortexTableOptions::default(),
            allow_repartitioning: true,
            runtime_access_plan_provider: None,
            key_column: None,
            file_read_order: None,
        }
    }

    /// Set projection-expression pushdown behavior for the underlying Vortex scan.
    #[must_use]
    pub fn with_projection_pushdown(mut self, mode: ProjectionPushdown) -> Self {
        self.options.projection_pushdown = mode;
        self
    }

    /// Set an [`ExpressionConvertor`] to control how `DataFusion` expressions should be converted and pushed down.
    #[must_use]
    pub fn with_expression_convertor(
        mut self,
        expr_convertor: Arc<dyn ExpressionConvertor>,
    ) -> Self {
        self.expression_convertor = expr_convertor;
        self
    }

    /// Set a user-defined factory to create the underlying [`VortexReadAt`]
    ///
    /// [`VortexReadAt`]: vortex::io::VortexReadAt
    #[must_use]
    pub fn with_vortex_reader_factory(
        mut self,
        vortex_reader_factory: Arc<dyn VortexReaderFactory>,
    ) -> Self {
        self.vortex_reader_factory = Some(vortex_reader_factory);
        self
    }

    fn reader_factory(&self, object_store: Arc<dyn ObjectStore>) -> Arc<dyn VortexReaderFactory> {
        self.vortex_reader_factory.as_ref().map_or_else(
            || {
                Arc::new(DefaultVortexReaderFactory::new(
                    object_store,
                    self.expected_etags,
                )) as _
            },
            Arc::clone,
        )
    }

    fn store_footers(&self, store: &Arc<dyn ObjectStore>) -> Option<StoreFooters> {
        let cache = self.file_metadata_cache.as_ref()?;
        Some(StoreFooters::new(Arc::clone(cache), Arc::clone(store)))
    }

    /// Returns the [`MetricsRegistry`] attached to this source.
    #[must_use]
    pub fn metrics_registry(&self) -> &Arc<dyn MetricsRegistry> {
        &self.vx_metrics_registry
    }

    /// Override the file metadata cache
    #[must_use]
    pub fn with_file_metadata_cache(mut self, file_metadata_cache: Arc<FileMetadataCache>) -> Self {
        self.file_metadata_cache = Some(file_metadata_cache);
        self
    }

    #[must_use]
    pub(crate) fn with_segment_cache(mut self, segment_cache: Arc<SharedSegmentCache>) -> Self {
        self.segment_cache = Some(segment_cache);
        self
    }

    /// Set the underlying scan concurrency mode. This limit is used per Vortex scan operation.
    #[must_use]
    pub fn with_scan_concurrency(mut self, scan_concurrency: ScanConcurrency) -> Self {
        self.options.scan_concurrency = scan_concurrency;
        self
    }

    /// Returns the table options for this source.
    #[must_use]
    pub fn options(&self) -> &VortexTableOptions {
        &self.options
    }

    /// Set the table options for this source.
    #[must_use]
    pub fn with_options(mut self, opts: VortexTableOptions) -> Self {
        self.options = opts;
        self
    }

    /// Control whether `DataFusion` may byte-range-split this source's file group
    /// (see [`FileSource::supports_repartitioning`]). Set `false` for highly
    /// selective scans (e.g. PK point lookups), where splitting one file into N
    /// partitions only multiplies the per-split Vortex footer-open cost without
    /// reducing work — exactly one split contains the matching row. Default
    /// `true`, so full scans keep their intra-file read parallelism.
    #[must_use]
    pub fn with_repartitioning(mut self, allow: bool) -> Self {
        self.allow_repartitioning = allow;
        self
    }

    /// Retains an access-plan provider for runtime predicate-based planning.
    #[must_use]
    pub fn with_runtime_access_plan_provider(
        mut self,
        provider: Arc<dyn VortexRuntimeAccessPlanProvider>,
    ) -> Self {
        self.runtime_access_plan_provider = Some(provider);
        self
    }

    /// Answers equality predicates on `column` from per-file key blocks: a scan of
    /// whole files filtered by `column = <integer literal>` reads only the rows of
    /// the blocks whose minimum and maximum hold the literal, and skips a file with
    /// none.
    ///
    /// The first such lookup on a file reads the column once to find those bounds,
    /// which later scans of the file reuse, so this suits a key that is looked up
    /// repeatedly, such as a primary key. A file whose planned access plan already
    /// names the rows to read skips that read. The bounds are cached by file path, size
    /// and modification time, so this is only sound for files that are never
    /// rewritten in place.
    #[must_use]
    pub fn with_key_column(mut self, column: impl Into<Arc<str>>) -> Self {
        self.key_column = Some(column.into());
        self
    }

    /// Opens the files that can hold the first rows of a sort on `column`, an index
    /// into the table schema, before the others.
    ///
    /// A top-K keeps only the best rows, and its dynamic filter skips every file
    /// whose statistics cannot beat them, so the sooner it reads the best rows the
    /// more files it skips. This applies when the scan's partitions take their
    /// files from one queue; a scan that keeps each partition's files in order
    /// ignores it. It changes neither the rows nor the ordering the scan declares.
    #[must_use]
    pub fn with_file_read_order(mut self, column: usize, descending: bool) -> Self {
        self.file_read_order = Some(FileReadOrder { column, descending });
        self
    }

    /// The number of splits this source decodes CONCURRENTLY inside one file scan
    /// for `base_config`.
    ///
    /// Exposed so a caller that accounts scan memory against a pool can charge for
    /// every in-flight decode rather than for a single emitted batch: a scan that
    /// resolves to N holds up to N canonicalized batches at once. Resolution is
    /// plan-time-stable — it reads only the file groups, the pushed-down limit, and
    /// this source's target partitions — so an accounting caller sees the same value
    /// `create_file_opener` will use.
    ///
    /// [`Self::create_file_opener`] resolves through this method, so the accounting
    /// and the scan cannot drift apart.
    #[must_use]
    pub fn resolved_scan_concurrency(&self, base_config: &FileScanConfig) -> usize {
        self.resolved_scan_concurrency_reading(
            base_config,
            planned_file_count(&base_config.file_groups),
        )
    }

    /// [`Self::resolved_scan_concurrency`] for a run of `base_config`'s scan that
    /// reads only `planned_files` of its planned files, counted as the scan plans
    /// them: a file split into byte ranges counts once per range.
    #[must_use]
    pub fn resolved_scan_concurrency_reading(
        &self,
        base_config: &FileScanConfig,
        planned_files: usize,
    ) -> usize {
        resolve_scan_concurrency(
            self.options.scan_concurrency,
            self.effective_target_partitions(base_config),
            planned_files,
            base_config.limit.is_some() && self.vortex_predicate.is_none(),
            cpu_budget::cpu_budget().scan_split_concurrency(),
        )
    }

    /// The predicate pushed into this source: every filter it took, which skips
    /// files and, where Vortex can evaluate it, rows.
    #[must_use]
    pub fn pushed_predicate(&self) -> Option<&PhysicalExprRef> {
        self.full_predicate.as_ref()
    }

    /// This source without `conjuncts`, each taken out of the predicate that
    /// skips files and out of the one the scan evaluates row by row, matched by
    /// equality with a conjunct of either. For a caller that has proven each of
    /// them TRUE for every row of every file the scan reads.
    #[must_use]
    pub fn without_conjuncts(&self, conjuncts: &[PhysicalExprRef]) -> Self {
        let keep = |predicate: Option<&PhysicalExprRef>| {
            let kept: Vec<PhysicalExprRef> = split_conjunction(predicate?)
                .into_iter()
                .filter(|conjunct| !conjuncts.iter().any(|removed| removed == *conjunct))
                .map(Arc::clone)
                .collect();
            (!kept.is_empty()).then(|| conjunction(kept))
        };
        let mut source = self.clone();
        let pushed = self
            .full_predicate
            .as_ref()
            .map_or_else(Vec::new, split_conjunction);
        source.proven_conjuncts.extend(
            conjuncts
                .iter()
                .filter(|removed| pushed.contains(removed))
                .map(Arc::clone),
        );
        source.full_predicate = keep(self.full_predicate.as_ref());
        source.vortex_predicate = keep(self.vortex_predicate.as_ref());
        source
    }

    /// The conjuncts [`Self::without_conjuncts`] took out of this source. Every
    /// row it produces satisfies them, though it no longer evaluates them: a
    /// caller reasoning about which of the table's rows this scan stands for
    /// must read them as it reads [`FileSource::filter`].
    #[must_use]
    pub fn proven_conjuncts(&self) -> &[PhysicalExprRef] {
        &self.proven_conjuncts
    }

    /// For each of `files`, whether the statistics it was listed with
    /// (`PartitionedFile::statistics`) prove every one of `conjuncts` TRUE for
    /// all its rows, without opening it; `None` when they lack something the
    /// proof reads, which leaves the file to [`Self::conjuncts_proven_true`].
    ///
    /// `conjuncts` are written as for that method. The statistics must be the
    /// file's footer statistics laid out as this source's file schema: a minimum
    /// or maximum proves as a bound, exact or not, while a null count or row
    /// count that is not exact decides nothing.
    #[must_use]
    pub fn conjuncts_proven_by_listing(
        &self,
        files: &[&PartitionedFile],
        conjuncts: &[PhysicalExprRef],
    ) -> Vec<Option<bool>> {
        let statistics: Vec<_> = files
            .iter()
            .map(|file| file.statistics.as_deref())
            .collect();
        proven_true_by_listing(conjuncts, self.table_schema.file_schema(), &statistics)
    }

    /// For each of `conjuncts`, whether `file`'s own footer statistics prove it
    /// TRUE for every row of the file: the proof a scan of the file applies to
    /// leave a conjunct out of its filter (see `proven_true`).
    ///
    /// `conjuncts` are written against the table's file schema, as this source's
    /// predicate is. Each is rewritten to the file's schema by `base_config`'s
    /// expression adapter and simplified, as the scan rewrites its filter, and
    /// then proved on its own. The footer is read through this source's metadata
    /// and segment caches, so a file the scan opens anyway is not read twice. A
    /// conjunct that holds a dynamic filter, every conjunct of a scan with
    /// partition columns, and every conjunct of a file whose footer records no
    /// statistics are never proven.
    ///
    /// # Errors
    ///
    /// When the file cannot be opened, or a conjunct cannot be rewritten to the
    /// file's schema.
    pub async fn conjuncts_proven_true(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        file: &PartitionedFile,
        conjuncts: &[PhysicalExprRef],
    ) -> DFResult<Vec<bool>> {
        let mut proven = vec![false; conjuncts.len()];
        if conjuncts.is_empty() || !self.table_schema.table_partition_cols().is_empty() {
            return Ok(proven);
        }
        let footers = self.store_footers(&object_store);
        let reader_factory = self.reader_factory(object_store);
        let labels = vec![Label::new(PATH_LABEL, file.path().to_string())];
        let reader = InstrumentedReadAt::new_with_labels(
            reader_factory.create_reader(&file.object_meta, &self.session)?,
            self.vx_metrics_registry.as_ref(),
            labels.clone(),
        );
        let vxf = open_vortex_file(
            &self.session,
            reader,
            file,
            &self.vx_metrics_registry,
            labels,
            self.segment_cache.as_ref(),
            &Arc::from(base_config.object_store_url.as_str()),
            footers.as_ref(),
        )
        .await?;
        let Some(stats) = vxf.file_stats() else {
            return Ok(proven);
        };

        let file_schema = Arc::clone(self.table_schema.file_schema());
        let this_file_schema = Arc::new(calculate_physical_schema(
            vxf.dtype(),
            &file_schema,
            &self.session.arrow(),
        )?);
        let adapter_factory: Arc<dyn PhysicalExprAdapterFactory> =
            base_config.expr_adapter_factory.as_ref().map_or_else(
                || Arc::new(DefaultPhysicalExprAdapterFactory) as _,
                Arc::clone,
            );
        let adapter = adapter_factory.create(file_schema, Arc::clone(&this_file_schema))?;
        let simplifier = PhysicalExprSimplifier::new(&this_file_schema);

        let mut rewritten = Vec::with_capacity(conjuncts.len());
        let mut indices = Vec::with_capacity(conjuncts.len());
        for (index, conjunct) in conjuncts.iter().enumerate() {
            if contains_dynamic_filter(conjunct) {
                continue;
            }
            rewritten.push(simplifier.simplify(adapter.rewrite(Arc::clone(conjunct))?)?);
            indices.push(index);
        }
        let candidates: Vec<&PhysicalExprRef> = rewritten.iter().collect();
        let facts = FileFacts {
            schema: &this_file_schema,
            stats,
            row_count: vxf.row_count(),
            session: &self.session,
        };
        for (index, holds) in indices.into_iter().zip(proven_true(&candidates, &facts)) {
            if let Some(slot) = proven.get_mut(index) {
                *slot = holds;
            }
        }
        Ok(proven)
    }

    /// Partition count the concurrency derivation divides across the planned files:
    /// the count the physical optimizer pushed in through [`Self::repartitioned`],
    /// falling back to the planned group count when the scan was never repartitioned.
    fn effective_target_partitions(&self, base_config: &FileScanConfig) -> usize {
        self.target_partitions
            .unwrap_or_else(|| base_config.file_groups.len().max(1))
    }
}

impl FileSource for VortexSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> DFResult<Arc<dyn FileOpener>> {
        let batch_size = self
            .batch_size
            .ok_or_else(|| exec_datafusion_err!("batch_size must be supplied to VortexSource"))?;

        let expr_adapter_factory = base_config
            .expr_adapter_factory
            .as_ref()
            .map_or_else(|| Arc::new(DefaultPhysicalExprAdapterFactory), Arc::clone);

        let footers = self.store_footers(&object_store);
        let vortex_reader_factory = self.reader_factory(object_store);

        let planned_file_count = planned_file_count(&base_config.file_groups);
        let target_partitions = self.effective_target_partitions(base_config);
        let scan_concurrency = self.resolved_scan_concurrency(base_config);

        tracing::debug!(
            scan_concurrency,
            mode = %self.options.scan_concurrency,
            target_partitions,
            planned_partitions = base_config.file_groups.len(),
            planned_file_count,
            limit = ?base_config.limit,
            has_filter = self.vortex_predicate.is_some(),
            "Resolved Vortex scan concurrency"
        );

        let opener = VortexOpener {
            partition,
            session: self.session.clone(),
            vortex_reader_factory,
            projection: self.projection.clone(),
            filter: self.vortex_predicate.as_ref().map(Arc::clone),
            file_pruning_predicate: self.full_predicate.as_ref().map(Arc::clone),
            expr_adapter_factory,
            table_schema: self.table_schema.clone(),
            batch_size,
            limit: base_config.limit.map(|l| l as u64),
            metrics_registry: Arc::clone(&self.vx_metrics_registry),
            scan_metrics: self.scan_metrics.clone(),
            layout_readers: Arc::clone(&self.layout_readers),
            bound_filters: Arc::clone(&self.bound_filters),
            natural_split_ranges: Arc::clone(&self.natural_split_ranges),
            has_output_ordering: !base_config.output_ordering.is_empty(),
            expression_convertor: Arc::clone(&self.expression_convertor),
            footers,
            segment_cache: self.segment_cache.as_ref().map(Arc::clone),
            object_store_url: Arc::from(base_config.object_store_url.as_str()),
            projection_pushdown: self.options.projection_pushdown.enabled(),
            scan_concurrency: Some(scan_concurrency),
            runtime_access_plan_provider: self
                .runtime_access_plan_provider
                .as_ref()
                .map(Arc::clone),
            key_column: self.key_column.as_ref().map(Arc::clone),
            proven_true: ProvenTrue::new(
                Arc::clone(&self.proven_true_by_file),
                self.vx_metrics_registry.as_ref(),
                partition,
            ),
        };

        Ok(Arc::new(opener))
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        let mut source = self.clone();
        source.batch_size = Some(batch_size);
        Arc::new(source)
    }

    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.vortex_predicate.as_ref().map(Arc::clone)
    }

    /// Every conjunct pushed into the scan is evaluated on every row, except a dynamic
    /// filter, which the opener may skip when Vortex cannot evaluate its current value.
    fn exact_filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        let predicate = self.vortex_predicate.as_ref()?;
        let exact: Vec<_> = split_conjunction(predicate)
            .into_iter()
            .filter(|conjunct| !contains_dynamic_filter(conjunct))
            .map(Arc::clone)
            .collect();
        (!exact.is_empty()).then(|| conjunction(exact))
    }

    /// Visits the pruning predicate, the predicate pushed into the Vortex scan (a subset of
    /// the pruning predicate's conjuncts, evaluated separately), and the projection.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        apply_expression_roots(
            self.full_predicate
                .iter()
                .chain(self.vortex_predicate.iter())
                .chain(self.projection.iter().map(|proj_expr| &proj_expr.expr)),
            f,
        )
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.df_metrics
    }

    fn file_type(&self) -> &str {
        VORTEX_FILE_EXTENSION
    }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                if let Some(ref predicate) = self.vortex_predicate {
                    write!(f, ", predicate: {predicate}")?;
                }
            }
            // Use TreeRender style key=value formatting to display the predicate
            DisplayFormatType::TreeRender => {
                if let Some(ref predicate) = self.vortex_predicate {
                    writeln!(f, "predicate={}", fmt_sql(predicate.as_ref()))?;
                }
            }
        }
        Ok(())
    }

    fn supports_repartitioning(&self) -> bool {
        self.allow_repartitioning
    }

    fn reorder_files(&self, files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        match self.file_read_order {
            Some(order) => order.apply(files),
            None => files,
        }
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        repartition_file_min_size: usize,
        output_ordering: Option<LexOrdering>,
        config: &FileScanConfig,
    ) -> DFResult<Option<FileScanConfig>> {
        let target_partitions = target_partitions.max(1);
        let mut source = self.clone();
        source.target_partitions = Some(target_partitions);

        let mut updated_config = config.clone();
        updated_config.file_source = Arc::new(source);

        if config.file_compression_type.is_compressed() || !self.supports_repartitioning() {
            return Ok(Some(updated_config));
        }

        if let Some(repartitioned_file_groups) = FileGroupPartitioner::new()
            .with_target_partitions(target_partitions)
            .with_repartition_file_min_size(repartition_file_min_size)
            .with_preserve_order_within_groups(output_ordering.is_some())
            .repartition_file_groups(&config.file_groups)
        {
            updated_config.file_groups = repartitioned_file_groups;
        }

        Ok(Some(updated_config))
    }

    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        if filters.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![],
            ));
        }

        let mut source = self.clone();
        source.target_partitions = Some(config.execution.target_partitions.max(1));

        // Every filter contributes to the file-pruning predicate used by `FilePruner`
        // to eliminate whole files via statistics / partition values.
        source.full_predicate = match source.full_predicate {
            Some(predicate) => Some(conjunction(
                std::iter::once(predicate).chain(filters.iter().map(Arc::clone)),
            )),
            None => Some(conjunction(filters.iter().map(Arc::clone))),
        };

        // A filter is row-evaluated inside the Vortex scan only if the convertor can
        // translate it. Hash-join *dynamic* filters appear here as a `lit(true)`
        // placeholder and are accepted; the per-conjunct decision of what actually
        // enters the scan (cheap min/max bounds vs. the expensive `InList` membership)
        // is deferred to file-open time in `VortexOpener`, once the dynamic filter has
        // materialized into its real expression.
        let row_eval: Vec<bool> = filters
            .iter()
            .map(|expr| {
                self.expression_convertor
                    .can_be_pushed_down(expr, self.table_schema.file_schema())
            })
            .collect();

        if row_eval.iter().any(|&ok| ok) {
            let supported = filters
                .iter()
                .zip(&row_eval)
                .filter(|&(_, &ok)| ok)
                .map(|(expr, _)| Arc::clone(expr));
            let predicate = match source.vortex_predicate {
                Some(predicate) => conjunction(std::iter::once(predicate).chain(supported)),
                None => conjunction(supported),
            };
            tracing::debug!(%predicate, "Saving predicate");
            source.vortex_predicate = Some(predicate);
            // Separate filtered plans can be derived from the same base source.
            source.bound_filters = Arc::default();
        }

        let pushdown_result = row_eval
            .iter()
            .map(|&ok| if ok { PushedDown::Yes } else { PushedDown::No })
            .collect();

        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(pushdown_result)
                .with_updated_node(Arc::new(source) as _),
        )
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> DFResult<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        source.projection = self.projection.try_merge(projection)?;
        Ok(Some(Arc::new(source)))
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }
}

fn planned_file_count(file_groups: &[FileGroup]) -> usize {
    file_groups.iter().map(FileGroup::len).sum::<usize>().max(1)
}

/// Resolves the splits one file scan decodes concurrently.
///
/// `max_auto_concurrency` bounds the DERIVED count only. The derivation spreads
/// the query fan-out across the planned files, so a scan reaching few files
/// concentrates all of it into one file — and the fan-out tracks the CPU
/// entitlement only while `runtime.query.target_partitions` is unset. Clamping
/// keeps a scan from running more concurrent decodes than the process has cores
/// to run them on, each of which holds a decoded batch charged to the query pool.
///
/// `Explicit` is deliberately not clamped: an operator naming a count outranks a
/// derived ceiling, as every other explicitly-set knob does.
///
/// Pure by design — the entitlement arrives as an argument rather than being read
/// from the process global here, so the arithmetic stays unit-testable.
fn resolve_scan_concurrency(
    mode: ScanConcurrency,
    target_partitions: usize,
    planned_file_count: usize,
    has_limit_without_filter: bool,
    max_auto_concurrency: usize,
) -> usize {
    match mode {
        ScanConcurrency::Auto if has_limit_without_filter => 1,
        ScanConcurrency::Auto => target_partitions
            .max(1)
            .div_ceil(planned_file_count.max(1))
            .min(max_auto_concurrency)
            .max(1),
        ScanConcurrency::Off => 1,
        ScanConcurrency::Explicit(value) => value.max(1),
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use datafusion_common::ColumnStatistics;
    use datafusion_common::Statistics;
    use datafusion_common::stats::Precision;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::BinaryExpr;
    use datafusion_physical_expr::expressions::Column;
    use datafusion_physical_expr::expressions::DynamicFilterPhysicalExpr;
    use datafusion_physical_expr::expressions::lit;
    use vortex::VortexSessionDefault;

    use super::*;

    /// A ceiling high enough not to bind, for the cases under test.
    const UNCAPPED: usize = usize::MAX;

    /// A static predicate Vortex evaluates on every row is exact, so the scan may derive
    /// constants from it; a dynamic one is not, because the opener may skip it.
    #[test]
    fn exact_filter_keeps_static_conjuncts_only() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let b: PhysicalExprRef = Arc::new(Column::new("b", 1));
        let equals_one: PhysicalExprRef = Arc::new(BinaryExpr::new(a, Operator::Eq, lit(1_i64)));
        let dynamic: PhysicalExprRef = Arc::new(DynamicFilterPhysicalExpr::new(vec![b], lit(true)));

        let exact_filter = |filters: Vec<PhysicalExprRef>| {
            VortexSource::new(TableSchema::from(&schema), VortexSession::default())
                .try_pushdown_filters(filters, &ConfigOptions::default())
                .expect("filters should be accepted")
                .updated_node
                .expect("an accepted filter should update the source")
                .exact_filter()
                .map(|filter| filter.to_string())
        };

        assert_eq!(
            exact_filter(vec![Arc::clone(&equals_one), Arc::clone(&dynamic)]),
            Some("a@0 = 1".to_string())
        );
        assert_eq!(exact_filter(vec![dynamic]), None);
    }

    /// Best first in either direction, by exact and inexact bounds alike, after the
    /// files without a bound; equal files keep their order.
    #[test]
    fn files_are_read_best_first_after_those_without_bounds() {
        let file =
            |name: &str, bounds: Option<(Precision<ScalarValue>, Precision<ScalarValue>)>| {
                let file = PartitionedFile::new(name.to_string(), 1);
                let Some((min_value, max_value)) = bounds else {
                    return file;
                };
                file.with_statistics(Arc::new(Statistics {
                    num_rows: Precision::Absent,
                    total_byte_size: Precision::Absent,
                    column_statistics: vec![
                        ColumnStatistics::new_unknown(),
                        ColumnStatistics {
                            min_value,
                            max_value,
                            ..ColumnStatistics::new_unknown()
                        },
                    ],
                }))
            };
        let exact = |v: i64| Precision::Exact(ScalarValue::Int64(Some(v)));
        let inexact = |v: i64| Precision::Inexact(ScalarValue::Int64(Some(v)));
        let null = || Precision::Exact(ScalarValue::Int64(None));
        let files = vec![
            file("a", Some((exact(3), exact(5)))),
            file("b", Some((exact(1), inexact(9)))),
            file("c", None),
            file("d", Some((exact(2), exact(9)))),
            file("e", Some((null(), null()))),
            file("f", Some((inexact(0), exact(4)))),
        ];
        let names = |files: Vec<PartitionedFile>| -> String {
            files
                .iter()
                .map(|file| file.object_meta.location.as_ref())
                .collect()
        };
        let read = |column, descending| FileReadOrder { column, descending }.apply(files.clone());
        assert_eq!(names(read(1, true)), "cebdaf");
        assert_eq!(names(read(1, false)), "cefbda");
        // No bound for the column, or none at all: the files stay as they are.
        assert_eq!(names(read(0, true)), "abcdef");
        assert_eq!(names(read(7, true)), "abcdef");

        let text = Precision::Exact(ScalarValue::Utf8(Some("z".to_string())));
        let mut mixed = files.clone();
        mixed.push(file("g", Some((text.clone(), text))));
        let order = FileReadOrder {
            column: 1,
            descending: true,
        };
        assert_eq!(names(order.apply(mixed)), "abcdefg", "bounds of two types");
    }

    #[test]
    fn auto_scan_concurrency_uses_file_count() {
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Auto, 16, 1, false, UNCAPPED),
            16
        );
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Auto, 16, 4, false, UNCAPPED),
            4
        );
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Auto, 16, 32, false, UNCAPPED),
            1
        );
    }

    #[test]
    fn auto_scan_concurrency_clamps_limit_without_filter_to_serial() {
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Auto, 16, 1, true, UNCAPPED),
            1
        );
    }

    #[test]
    fn explicit_and_off_scan_concurrency_override_auto() {
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Explicit(3), 16, 1, true, UNCAPPED),
            3
        );
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Off, 16, 1, false, UNCAPPED),
            1
        );
    }

    /// The derived count must never exceed the CPU entitlement.
    ///
    /// `target_partitions` follows the entitlement only while
    /// `runtime.query.target_partitions` is unset. Set above it, the derivation
    /// would otherwise put that many decodes in flight inside ONE file scan —
    /// more than the process can run in parallel, each holding a decoded batch
    /// charged to the query memory pool.
    #[test]
    fn auto_scan_concurrency_never_exceeds_the_cpu_entitlement() {
        // 64-way query fan-out over a single file, on an 8-core entitlement.
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Auto, 64, 1, false, 8),
            8
        );
        // Already under the ceiling: the file count still governs.
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Auto, 64, 16, false, 8),
            4
        );
        // An operator naming a count outranks the ceiling.
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Explicit(32), 64, 1, false, 8),
            32
        );
        // A degenerate ceiling must still leave a usable scan.
        assert_eq!(
            resolve_scan_concurrency(ScanConcurrency::Auto, 64, 1, false, 0),
            1
        );
    }
}
