// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::collections::HashMap;
use std::fmt::Formatter;
use std::ops::Range;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::SortOptions;
use datafusion_common::Result as DFResult;
use datafusion_common::config::ConfigOptions;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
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
use datafusion_physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion_physical_expr_adapter::DefaultPhysicalExprAdapterFactory;
use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion_physical_expr_common::physical_expr::fmt_sql;
use datafusion_physical_plan::DisplayFormatType;
use datafusion_physical_plan::PhysicalExpr;
use datafusion_physical_plan::apply_expression_roots;
use datafusion_physical_plan::filter_pushdown::FilterPushdownPropagation;
use datafusion_physical_plan::filter_pushdown::PushedDown;
use datafusion_physical_plan::metrics::Count;
use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
use object_store::ObjectStore;
use object_store::path::Path;
use vortex::arrow::ArrowSessionExt;
use vortex::file::VORTEX_FILE_EXTENSION;
use vortex::io::InstrumentedReadAt;
use vortex::layout::LayoutReader;
use vortex::metrics::DefaultMetricsRegistry;
use vortex::metrics::Label;
use vortex::metrics::MetricsRegistry;
use vortex::session::VortexSession;
use vortex_utils::aliases::dash_map::DashMap;

use super::VortexRuntimeAccessPlanProvider;
use super::opener::VortexOpener;
use super::opener::contains_dynamic_filter;
use super::opener::open_vortex_file;
use super::proven_true::FileFacts;
use super::proven_true::ProvenByFile;
use super::proven_true::ProvenTrue;
use super::proven_true::proven_true;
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

/// Immutable within a two-pass scan. The reader factory is resolved once, by
/// the first partition, even if the store registry changes between passes.
#[derive(Clone)]
pub(super) struct RowAddresses {
    pub(super) files: Arc<HashMap<Path, u64>>,
    reader: Arc<OnceLock<AddressReader>>,
    pub(super) payload_rows: Option<Count>,
}

struct AddressReader {
    factory: Arc<dyn VortexReaderFactory>,
    share_caches: bool,
}

/// A cloned source can retain the same caches while resolving a different
/// store at execution. Even the store URL and file metadata can be identical.
#[derive(Clone)]
enum ReaderOrigin {
    Store(Weak<dyn ObjectStore>),
    Factory(Weak<dyn VortexReaderFactory>),
}

impl ReaderOrigin {
    fn same_as(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Store(a), Self::Store(b)) => a.ptr_eq(b),
            (Self::Factory(a), Self::Factory(b)) => a.ptr_eq(b),
            _ => false,
        }
    }
}

const ADDRESS_FIELDS: [&str; 2] = ["__vortex_file_ordinal", "__vortex_row_index"];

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
    pub(crate) batch_size: Option<usize>,
    df_metrics: ExecutionPlanMetricsSet,
    /// Shared layout readers, the source only lives as long as one scan.
    ///
    /// Sharing the readers allows us to only read every layout once from the file, even across partitions.
    layout_readers: Arc<DashMap<Path, Weak<dyn LayoutReader>>>,
    /// Shared full-file natural split ranges keyed by path.
    natural_split_ranges: Arc<DashMap<Path, Arc<[Range<u64>]>>>,
    /// Per file, the static filter conjuncts its footer statistics prove TRUE for
    /// every row, shared by every split of the scan (see `proven_true`).
    proven_true_by_file: ProvenByFile,
    expression_convertor: Arc<dyn ExpressionConvertor>,
    pub(crate) vortex_reader_factory: Option<Arc<dyn VortexReaderFactory>>,
    vx_metrics_registry: Arc<dyn MetricsRegistry>,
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
    /// Leading Top-K key in the file schema. This is a scheduling hint only.
    topk_order: Option<(usize, SortOptions)>,
    /// Identity of the sort's dynamic filter, shared by its remapped children.
    topk_filter: Option<u64>,
    addresses: Option<RowAddresses>,
    /// Shared across independent address maps made from this source.
    address_cache_origin: Arc<OnceLock<ReaderOrigin>>,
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

        Self {
            session,
            table_schema,
            projection,
            full_predicate: None,
            vortex_predicate: None,
            batch_size: None,
            df_metrics: ExecutionPlanMetricsSet::default(),
            layout_readers: Arc::new(DashMap::default()),
            natural_split_ranges: Arc::new(DashMap::default()),
            proven_true_by_file: Arc::new(DashMap::default()),
            expression_convertor: Arc::new(DefaultExpressionConvertor::default()),
            vortex_reader_factory: None,
            vx_metrics_registry: Arc::new(DefaultMetricsRegistry::default()),
            file_metadata_cache: None,
            segment_cache: None,
            target_partitions: None,
            options: VortexTableOptions::default(),
            allow_repartitioning: true,
            runtime_access_plan_provider: None,
            key_column: None,
            topk_order: None,
            topk_filter: None,
            addresses: None,
            address_cache_origin: Arc::default(),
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
    /// repeatedly, such as a primary key. The bounds are cached by file path, size
    /// and modification time, so this is only sound for files that are never
    /// rewritten in place.
    #[must_use]
    pub fn with_key_column(mut self, column: impl Into<Arc<str>>) -> Self {
        self.key_column = Some(column.into());
        self
    }

    /// Visit promising files first without advertising any row ordering. Only
    /// the sort itself can identify which dynamic predicate is its threshold.
    #[must_use]
    pub fn with_topk_order(
        mut self,
        column: usize,
        options: SortOptions,
        filter_id: Option<u64>,
    ) -> Self {
        self.topk_order = Some((column, options));
        self.topk_filter = filter_id;
        self
    }

    /// A projection change rebuilds the producing sort with new column
    /// indices. Point both copies of its pushed predicate at that new sort,
    /// preserving the scan-side remapping and every other predicate.
    ///
    /// # Errors
    /// Returns an error if the dynamic predicate cannot be rebound.
    pub fn rebind_topk_filter(
        mut self,
        replacement: &Arc<DynamicFilterPhysicalExpr>,
    ) -> DFResult<Self> {
        let Some(id) = self.topk_filter else {
            return Ok(self);
        };
        let rebind = |predicate: PhysicalExprRef| {
            predicate
                .transform_down(|expr| {
                    if expr.is::<DynamicFilterPhysicalExpr>() && expr.expression_id() == Some(id) {
                        let children = expr.children().into_iter().cloned().collect();
                        Ok(Transformed::yes(
                            Arc::clone(replacement).with_new_children(children)?,
                        ))
                    } else {
                        Ok(Transformed::no(expr))
                    }
                })
                .data()
        };
        self.full_predicate = self.full_predicate.map(rebind).transpose()?;
        self.vortex_predicate = self.vortex_predicate.map(rebind).transpose()?;
        self.topk_filter = replacement.expression_id();
        Ok(self)
    }

    /// Project physical file columns followed by two non-null `UInt64` columns:
    /// the snapshot's file ordinal and the row's zero-based offset in that
    /// file, before any selection or filter. Byte ranges share file ordinals.
    #[must_use]
    pub fn with_row_addresses(
        mut self,
        columns: &[usize],
        files: HashMap<Path, u64>,
    ) -> Option<Self> {
        let schema = self.table_schema.file_schema();
        if schema.fields().len() != self.table_schema.table_schema().fields().len()
            || ADDRESS_FIELDS
                .iter()
                .any(|name| schema.index_of(name).is_ok())
        {
            return None;
        }
        self.table_schema = TableSchema::builder(Arc::clone(schema))
            .with_virtual_columns(
                ADDRESS_FIELDS
                    .map(|name| {
                        Field::new(name, DataType::UInt64, false).with_metadata(HashMap::from([(
                            "ARROW:extension:name".to_string(),
                            format!("vortex.{name}"),
                        )]))
                    })
                    .to_vec(),
            )
            .build();
        // These scan-local caches use only the path as a key. A second
        // address map built from the same template may resolve a different
        // store. Both passes of this map still share all three caches.
        self.layout_readers = Arc::default();
        self.natural_split_ranges = Arc::default();
        self.proven_true_by_file = Arc::default();
        self.addresses = Some(RowAddresses {
            files: Arc::new(files),
            reader: Arc::default(),
            payload_rows: None,
        });
        self.project_with_addresses(columns)
    }

    fn project_with_addresses(mut self, columns: &[usize]) -> Option<Self> {
        self.addresses.as_ref()?;
        let count = self.table_schema.file_schema().fields().len();
        if columns.iter().any(|&index| index >= count) {
            return None;
        }
        let mut indices = columns.to_vec();
        indices.extend([count, count + 1]);
        self.projection = ProjectionExprs::from_indices(&indices, self.table_schema.table_schema());
        Some(self)
    }

    /// Re-read selected physical positions from the very same files. The
    /// first pass has decided all predicates and deletions. In particular
    /// the final strict Top-K threshold would reject the cutoff row itself.
    #[must_use]
    pub fn row_address_gather(&self, columns: &[usize], payload_rows: Count) -> Option<Self> {
        let mut source = self.clone().project_with_addresses(columns)?;
        source.addresses.as_mut()?.payload_rows = Some(payload_rows);
        source.full_predicate = None;
        source.vortex_predicate = None;
        source.runtime_access_plan_provider = None;
        source.key_column = None;
        source.topk_order = None;
        source.topk_filter = None;
        source.df_metrics = ExecutionPlanMetricsSet::new();
        Some(source)
    }

    /// Whether two projections share the exact same file-to-ordinal map and
    /// reader, including across a plan rewrite.
    #[must_use]
    pub fn shares_row_addresses(&self, other: &Self) -> bool {
        matches!((&self.addresses, &other.addresses), (Some(a), Some(b)) if Arc::ptr_eq(&a.files, &b.files))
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
        resolve_scan_concurrency(
            self.options.scan_concurrency,
            self.effective_target_partitions(base_config),
            planned_file_count(&base_config.file_groups),
            base_config.limit.is_some() && self.vortex_predicate.is_none(),
            cpu_budget::cpu_budget().scan_split_concurrency(),
        )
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
        let reader_factory: Arc<dyn VortexReaderFactory> =
            self.vortex_reader_factory.as_ref().map_or_else(
                || Arc::new(DefaultVortexReaderFactory::new(object_store)) as _,
                Arc::clone,
            );
        let labels = vec![Label::new(PATH_LABEL, file.path().to_string())];
        let reader = InstrumentedReadAt::new_with_labels(
            reader_factory.create_reader(file.path().as_ref(), &self.session)?,
            self.vx_metrics_registry.as_ref(),
            labels.clone(),
        );
        let object_store_url: Arc<str> = Arc::from(base_config.object_store_url.as_str());
        let vxf = open_vortex_file(
            &self.session,
            reader,
            file,
            &self.vx_metrics_registry,
            labels,
            self.segment_cache.as_ref(),
            &object_store_url,
            self.file_metadata_cache.as_ref(),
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
    fn reorder_files(&self, mut files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        let Some((column, options)) = self.topk_order else {
            return files;
        };
        let Some(field) = self.table_schema.file_schema().fields().get(column) else {
            return files;
        };
        // A stable ordering preserves equal candidates. Unknown bounds,
        // including a missing statistic or mismatched type, stay in the
        // queue. Only FilePruner can exclude a file.
        files.sort_by(|a, b| {
            use std::cmp::Ordering;

            let [(null_a, a), (null_b, b)] = [a, b].map(|file| {
                let stats = file
                    .statistics
                    .as_ref()
                    .and_then(|s| s.column_statistics.get(column));
                let nulls = options.nulls_first
                    && stats
                        .and_then(|s| s.null_count.get_value())
                        .is_some_and(|&n| n > 0);
                let bound = stats
                    .and_then(|s| {
                        if options.descending {
                            s.max_value.get_value()
                        } else {
                            s.min_value.get_value()
                        }
                    })
                    .filter(|v| !v.is_null() && &v.data_type() == field.data_type());
                (nulls, bound)
            });
            null_b.cmp(&null_a).then_with(|| match (a, b) {
                (Some(a), Some(b)) => {
                    let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
                    if options.descending {
                        order.reverse()
                    } else {
                        order
                    }
                }
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            })
        });
        files
    }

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

        let reader = |object_store| {
            self.vortex_reader_factory.as_ref().map_or_else(
                || {
                    Arc::new(DefaultVortexReaderFactory::new(object_store))
                        as Arc<dyn VortexReaderFactory>
                },
                Arc::clone,
            )
        };
        let (vortex_reader_factory, share_caches) = if let Some(addresses) = &self.addresses {
            let pinned = addresses.reader.get_or_init(|| {
                let origin = self.vortex_reader_factory.as_ref().map_or_else(
                    || ReaderOrigin::Store(Arc::downgrade(&object_store)),
                    |factory| ReaderOrigin::Factory(Arc::downgrade(factory)),
                );
                let owner = self.address_cache_origin.get_or_init(|| origin.clone());
                AddressReader {
                    factory: reader(object_store),
                    share_caches: owner.same_as(&origin),
                }
            });
            (Arc::clone(&pinned.factory), pinned.share_caches)
        } else {
            (reader(object_store), true)
        };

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
            layout_readers: Arc::clone(&self.layout_readers),
            natural_split_ranges: Arc::clone(&self.natural_split_ranges),
            has_output_ordering: !base_config.output_ordering.is_empty(),
            expression_convertor: Arc::clone(&self.expression_convertor),
            file_metadata_cache: self
                .file_metadata_cache
                .as_ref()
                .filter(|_| share_caches)
                .cloned(),
            segment_cache: self
                .segment_cache
                .as_ref()
                .filter(|_| share_caches)
                .cloned(),
            object_store_url: Arc::from(base_config.object_store_url.as_str()),
            projection_pushdown: self.options.projection_pushdown.enabled(),
            scan_concurrency: Some(scan_concurrency),
            runtime_access_plan_provider: self
                .runtime_access_plan_provider
                .as_ref()
                .map(Arc::clone),
            // The key-block cache also identifies objects by URL and path.
            key_column: self.key_column.as_ref().filter(|_| share_caches).cloned(),
            topk_filter: self.topk_filter,
            addresses: self.addresses.clone(),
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
        // A gather consumes the address pair in the final two positions.
        if self.addresses.is_some() {
            return Ok(None);
        }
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
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion_common::stats::Precision;
    use datafusion_common::{ScalarValue, Statistics};
    use vortex::VortexSessionDefault;

    #[test]
    fn topk_orders_files_by_bounds_without_dropping_unknowns() {
        let schema = Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, true)]));
        let file = |name: &str, min, max, nulls| {
            let mut stats = Statistics::new_unknown(&schema);
            let ts = &mut stats.column_statistics[0];
            ts.min_value = Precision::Exact(ScalarValue::Int64(min));
            ts.max_value = Precision::Inexact(ScalarValue::Int64(max));
            ts.null_count = Precision::Exact(nulls);
            PartitionedFile::new(name.to_string(), 100).with_statistics(Arc::new(stats))
        };
        let files = vec![
            PartitionedFile::new("unknown", 100),
            file("old", Some(0), Some(1), 0),
            file("overlap", Some(-1), Some(4), 1),
            file("null", None, None, 3),
            file("new", Some(2), Some(4), 0),
        ];
        let source = VortexSource::new(TableSchema::from(schema), VortexSession::default());
        let order = |descending, nulls_first| {
            source
                .clone()
                .with_topk_order(
                    0,
                    SortOptions {
                        descending,
                        nulls_first,
                    },
                    None,
                )
                .reorder_files(files.clone())
                .into_iter()
                .map(|file| file.path().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            order(true, false),
            ["overlap", "new", "old", "unknown", "null"]
        );
        assert_eq!(
            order(false, false),
            ["overlap", "old", "new", "unknown", "null"]
        );
        assert_eq!(
            order(true, true),
            ["overlap", "null", "new", "old", "unknown"]
        );
    }

    /// A ceiling high enough not to bind, for the cases under test.
    const UNCAPPED: usize = usize::MAX;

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
