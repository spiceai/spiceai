// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! Reuse and observe the rows a scan actually filters. Providers that explicitly
//! need every row of a file can also use [`crate::VortexConjunctEvaluator`].

use std::collections::HashMap;
use std::ops::BitAnd;
use std::ops::Range;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Weak;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::exec_datafusion_err;
use datafusion_datasource::PartitionedFile;
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion_physical_expr_adapter::replace_columns_with_literals;
use futures::StreamExt;
use futures::stream;
use object_store::path::Path;
use parking_lot::Mutex;
use roaring::RoaringTreemap;
use vortex::array::MaskFuture;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::BitBufferMut;
use vortex::dtype::DType;
use vortex::dtype::FieldMask;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::expr::BoundExpression;
use vortex::io::InstrumentedReadAt;
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::ArrayFuture;
use vortex::layout::LayoutReader;
use vortex::layout::RowSplits;
use vortex::layout::SplitRange;
use vortex::layout::scan::scan_builder::ScanBuilder;
use vortex::mask::AllOr;
use vortex::mask::Mask;
use vortex::metrics::Label;
use vortex::metrics::MetricsRegistry;
use vortex::session::VortexSession;
use vortex_utils::aliases::dash_map::DashMap;

use crate::VortexAccessPlan;
use crate::VortexConjunctEvaluator;
use crate::convert::exprs::ExpressionConvertor;
use crate::convert::exprs::make_vortex_predicate;
use crate::convert::schema::calculate_physical_schema;
use crate::convert::schema::mark_extension_text;
use crate::persistent::opener::NaturalSplits;
use crate::persistent::opener::bound_conjuncts;
use crate::persistent::opener::contains_dynamic_filter;
use crate::persistent::opener::natural_split_ranges_for_file;
use crate::persistent::opener::open_vortex_file;
use crate::persistent::opener::shared_layout_reader;
use crate::persistent::reader::VortexReaderFactory;
use crate::persistent::segment_cache::SharedSegmentCache;

/// A runtime provider registers its cache on this open's copy of the file.
/// An immutable file can have many concurrent opens with different filters.
#[derive(Default)]
pub(super) struct ConjunctCaches(Mutex<Vec<(PhysicalExprRef, Vec<CachedTerm>)>>);

/// The rows of an immutable file one term is already evaluated for. All
/// positions are absolute.
#[derive(Clone, Debug)]
pub struct KnownRows {
    /// The positions evaluated, or `None` when every row of the file is.
    pub covered: Option<Arc<RoaringTreemap>>,
    /// The subset that were TRUE.
    pub matches: Arc<RoaringTreemap>,
}

/// Receives the file's row count, the number of input rows reused, the newly
/// evaluated positions and the subset that were TRUE.
pub type RecordRows = Arc<dyn Fn(u64, u64, RoaringTreemap, RoaringTreemap) + Send + Sync>;

/// One term of a conjunct whose rows a runtime plan provider keeps (see
/// [`VortexAccessPlan::cache_conjunct`]).
pub struct CachedTerm {
    /// Deterministic, and written against the table schema.
    pub term: PhysicalExprRef,
    /// The rows already evaluated, if any.
    pub known: Option<KnownRows>,
    /// Called for each successful evaluation. On a hit both sets are empty.
    /// Neither a skipped split nor a masked row is reported. `None` when the
    /// provider keeps no rows of this term, which is then evaluated only where
    /// no other term is known to be TRUE.
    pub record: Option<RecordRows>,
}

impl VortexAccessPlan {
    /// Reuse and extend partial answers for a conjunct on an immutable file.
    /// Called by a runtime plan provider while opening `file`.
    ///
    /// `conjunct` must be TRUE for exactly the rows at least one of `terms` is
    /// TRUE for: they are the branches of a disjunction, or the conjunct alone.
    ///
    /// The conjunct stays in the filter. A scan that cannot match it to the
    /// bound Vortex expression simply evaluates it normally.
    pub fn cache_conjunct(
        file: &PartitionedFile,
        conjunct: &PhysicalExprRef,
        terms: Vec<CachedTerm>,
    ) {
        if let Some(caches) = file.extensions.get::<ConjunctCaches>() {
            caches.0.lock().push((Arc::clone(conjunct), terms));
        }
    }
}

impl ConjunctCaches {
    /// Providers register conjuncts against the table schema. Rewrite them as
    /// the scan does before matching the static conjuncts pushed into this file.
    pub(super) fn bind(
        &self,
        inner: Arc<dyn LayoutReader>,
        pushed: &[PhysicalExprRef],
        convertor: &dyn ExpressionConvertor,
        schema: &arrow_schema::Schema,
        rewrite: impl Fn(PhysicalExprRef) -> DFResult<PhysicalExprRef>,
    ) -> DFResult<Arc<dyn LayoutReader>> {
        let bind = |adapted: &PhysicalExprRef| -> DFResult<_> {
            let bound = convertor
                .convert_predicate(adapted.as_ref(), schema)?
                .bind(inner.dtype())
                .map_err(|e| {
                    exec_datafusion_err!("Failed to bind the Vortex filter to the file: {e}")
                })?;
            // Point reads optimize the bound predicate recursively.
            // Ordinary scans may still pass the original expression.
            let optimized = bound.try_optimize_recursive().ok().flatten();
            Ok((bound, optimized))
        };
        let pending = std::mem::take(&mut *self.0.lock());
        let mut caches = Vec::with_capacity(pending.len());
        for (conjunct, terms) in pending {
            if contains_dynamic_filter(&conjunct) {
                continue;
            }
            let adapted = rewrite(Arc::clone(&conjunct))?;
            if !pushed.contains(&adapted) {
                continue;
            }
            let (bound, optimized) = bind(&adapted)?;
            let mut bound_terms = Vec::with_capacity(terms.len());
            for term in terms {
                let expr = if term.term.eq(&conjunct) {
                    None
                } else {
                    let (bound, optimized) = bind(&rewrite(term.term)?)?;
                    Some(optimized.unwrap_or(bound))
                };
                bound_terms.push(BoundTerm {
                    expr,
                    known: term.known,
                    record: term.record,
                });
            }
            caches.push(BoundConjunct {
                bound,
                optimized,
                terms: bound_terms,
            });
        }
        if caches.is_empty() {
            Ok(inner)
        } else {
            Ok(Arc::new(CachingReader { inner, caches }))
        }
    }
}

struct BoundConjunct {
    bound: BoundExpression,
    optimized: Option<BoundExpression>,
    terms: Vec<BoundTerm>,
}

struct BoundTerm {
    /// `None` when the term is the whole conjunct.
    expr: Option<BoundExpression>,
    known: Option<KnownRows>,
    record: Option<RecordRows>,
}

struct CachingReader {
    inner: Arc<dyn LayoutReader>,
    caches: Vec<BoundConjunct>,
}

impl CachingReader {
    fn cache_of(&self, expr: &BoundExpression) -> Option<&BoundConjunct> {
        self.caches
            .iter()
            .find(|cache| &cache.bound == expr)
            .or_else(|| {
                self.caches
                    .iter()
                    .find(|cache| cache.optimized.as_ref() == Some(expr))
            })
    }
}

/// Read the requested split from a shared bitmap. `Selection::IncludeRoaring`
/// takes ownership, which would copy the entire file bitmap per byte split.
fn positions_mask(
    positions: &RoaringTreemap,
    range: &Range<u64>,
    len: usize,
) -> VortexResult<Mask> {
    match positions.range_cardinality(range.clone()) {
        0 => return Ok(Mask::new_false(len)),
        count if count == len as u64 => return Ok(Mask::new_true(len)),
        _ => {}
    }
    let mut bits = BitBufferMut::new_unset(len);
    let mut rows = positions.iter();
    rows.advance_to(range.start);
    for row in rows.take_while(|&row| row < range.end) {
        let offset = usize::try_from(row - range.start)
            .map_err(|_| vortex_err!("Vortex split row offset exceeds usize"))?;
        bits.set(offset);
    }
    Ok(Mask::from_buffer(bits.freeze()))
}

#[deny(clippy::missing_trait_methods)]
impl LayoutReader for CachingReader {
    fn name(&self) -> &Arc<str> {
        self.inner.name()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn register_splits(
        &self,
        field_mask: &[FieldMask],
        split_range: &SplitRange,
        splits: &mut RowSplits,
    ) -> VortexResult<()> {
        self.inner.register_splits(field_mask, split_range, splits)
    }

    fn pruning_evaluation(
        &self,
        range: &Range<u64>,
        expr: &BoundExpression,
        mask: Mask,
    ) -> VortexResult<MaskFuture> {
        self.inner.pruning_evaluation(range, expr, mask)
    }

    fn can_prune_file(&self, expr: &BoundExpression) -> VortexResult<bool> {
        self.inner.can_prune_file(expr)
    }

    fn split_pruning_evaluation(
        &self,
        range: &Range<u64>,
        expr: &BoundExpression,
        mask: Mask,
    ) -> VortexResult<MaskFuture> {
        self.inner.split_pruning_evaluation(range, expr, mask)
    }

    fn split_pruning_is_statistics(&self, expr: &BoundExpression) -> VortexResult<bool> {
        self.inner.split_pruning_is_statistics(expr)
    }

    fn filter_evaluation(
        &self,
        range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<MaskFuture> {
        // The split task supplies a ready mask *after* row selection, zone
        // pruning and earlier conjuncts. An unresolved input is not coverage.
        let (Some(cache), Some(input)) = (self.cache_of(expr), mask.peek()) else {
            return self.inner.filter_evaluation(range, expr, mask);
        };
        let len = input.len();
        let rows = self.row_count();
        // A row TRUE in one term is TRUE in the conjunct, whatever the other
        // terms are, NULL included. Any other row needs every term's answer.
        let mut hits = Mask::new_false(len);
        let mut inputs = Vec::with_capacity(cache.terms.len());
        for term in &cache.terms {
            let missing = match &term.known {
                Some(KnownRows {
                    covered: Some(covered),
                    ..
                }) => input
                    .clone()
                    .bitand_not(&positions_mask(covered, range, len)?),
                Some(KnownRows { covered: None, .. }) => Mask::new_false(len),
                None => input.clone(),
            };
            let reused = (input.true_count() - missing.true_count()) as u64;
            if let Some(known) = &term.known
                && reused > 0
            {
                // A provider's stray match outside coverage is not a hit.
                let known =
                    (input & &positions_mask(&known.matches, range, len)?).bitand_not(&missing);
                hits = hits | &known;
            }
            inputs.push((term, missing, reused));
        }
        // Every evaluation is requested before any is awaited, so terms over
        // one column share its read.
        let mut evaluations = Vec::with_capacity(inputs.len());
        for (term, mut missing, reused) in inputs {
            if term.record.is_none() {
                missing = missing.bitand_not(&hits);
            }
            if missing.all_false() {
                if let Some(record) = &term.record {
                    record(rows, reused, RoaringTreemap::new(), RoaringTreemap::new());
                }
                continue;
            }
            let evaluated = self.inner.filter_evaluation(
                range,
                term.expr.as_ref().unwrap_or(expr),
                MaskFuture::ready(missing.clone()),
            )?;
            evaluations.push((evaluated, missing, reused, term.record.clone()));
        }
        if evaluations.is_empty() {
            return Ok(MaskFuture::ready(hits));
        }
        let range = range.clone();
        Ok(MaskFuture::new(len, async move {
            let mut result = hits;
            for (evaluated, missing, reused, record) in evaluations {
                let evaluated = evaluated.await?;
                if let Some(record) = record {
                    let mut covered = RoaringTreemap::new();
                    let mut matches = RoaringTreemap::new();
                    insert_true_rows(&mut covered, &range, &missing);
                    insert_true_rows(&mut matches, &range, &evaluated);
                    record(rows, reused, covered, matches);
                }
                result = result | &evaluated;
            }
            Ok(result)
        }))
    }

    fn projection_evaluation(
        &self,
        range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<ArrayFuture> {
        self.inner.projection_evaluation(range, expr, mask)
    }
}

/// The opener's view of one file, enough to open it and evaluate a conjunct of
/// the scan's predicate over all of its rows.
///
/// It shares the scan's caches (footer, segment, layout reader and natural
/// split ranges), so evaluating a conjunct and then scanning the file reads the
/// footer and layout once.
pub(crate) struct FileConjunctEvaluator {
    pub session: VortexSession,
    pub reader_factory: Arc<dyn VortexReaderFactory>,
    pub file: PartitionedFile,
    pub metrics_registry: Arc<dyn MetricsRegistry>,
    pub labels: Vec<Label>,
    pub file_metadata_cache: Option<Arc<FileMetadataCache>>,
    pub segment_cache: Option<Arc<SharedSegmentCache>>,
    pub object_store_url: Arc<str>,
    pub layout_readers: Arc<DashMap<Path, Weak<dyn LayoutReader>>>,
    pub natural_split_ranges: Arc<DashMap<Path, Arc<NaturalSplits>>>,
    pub expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    /// The table schema without partition columns, which the scan's predicate
    /// is written against.
    pub unified_file_schema: SchemaRef,
    pub expr_convertor: Arc<dyn ExpressionConvertor>,
    /// This file's partition values, folded into a conjunct before it is
    /// evaluated, as the opener folds them into the scan's filter.
    pub literal_value_cols: HashMap<String, ScalarValue>,
    /// How many of the file's natural splits are evaluated at once.
    pub concurrency: usize,
}

#[async_trait]
impl VortexConjunctEvaluator for FileConjunctEvaluator {
    async fn true_positions(&self, conjunct: &PhysicalExprRef) -> DFResult<Option<RoaringTreemap>> {
        if contains_dynamic_filter(conjunct) {
            return Ok(None);
        }
        let conjunct = if self.literal_value_cols.is_empty() {
            Arc::clone(conjunct)
        } else {
            replace_columns_with_literals(Arc::clone(conjunct), &self.literal_value_cols)?
        };

        let reader = self
            .reader_factory
            .create_reader(&self.file.object_meta, &self.session)?;
        let reader = InstrumentedReadAt::new_with_labels(
            reader,
            self.metrics_registry.as_ref(),
            self.labels.clone(),
        );
        let vxf = open_vortex_file(
            &self.session,
            reader,
            &self.file,
            &self.metrics_registry,
            self.labels.clone(),
            self.segment_cache.as_ref(),
            &self.object_store_url,
            self.file_metadata_cache.as_ref(),
        )
        .await?;

        // Rewritten to this file's schema exactly as the opener rewrites the
        // scan's filter, so the conjunct evaluated here is the one the scan
        // would evaluate.
        let this_file_schema = Arc::new(calculate_physical_schema(
            vxf.dtype(),
            &self.unified_file_schema,
            &self.session.arrow(),
        )?);
        let adapter = self.expr_adapter_factory.create(
            Arc::clone(&self.unified_file_schema),
            Arc::clone(&this_file_schema),
        )?;
        let conjunct =
            PhysicalExprSimplifier::new(&this_file_schema).simplify(adapter.rewrite(conjunct)?)?;
        let convertor_schema = mark_extension_text(&this_file_schema, vxf.dtype());
        if !self
            .expr_convertor
            .can_be_pushed_down(&conjunct, &convertor_schema)
        {
            return Ok(None);
        }
        let Some(predicate) =
            make_vortex_predicate(self.expr_convertor.as_ref(), &[conjunct], &convertor_schema)?
        else {
            return Ok(None);
        };

        let layout_reader =
            shared_layout_reader(&self.layout_readers, &self.file.object_meta.location, &vxf)?;
        let predicate = predicate
            .bind(layout_reader.dtype())
            .map_err(|e| exec_datafusion_err!("Failed to bind the Vortex filter to the file: {e}"))?
            .optimize_recursive()
            .map_err(|e| exec_datafusion_err!("Failed to optimize the Vortex filter: {e}"))?;
        let bound: Arc<[BoundExpression]> = bound_conjuncts(&predicate).into();
        let splits = natural_split_ranges_for_file(&self.natural_split_ranges, &self.file, || {
            // The predicate is the only expression evaluated here. The default projection reads every field.
            ScanBuilder::new(self.session.clone(), Arc::clone(&layout_reader))
                .with_projection(predicate)
                .full_file_splits()
        })?;

        // Every natural split of the file, evaluated on the session's runtime as
        // the scan's own split tasks are, a bounded number at a time and in file
        // order so each split's positions extend the set at its end.
        let handle = self.session.handle();
        let ranges = splits.row_boundaries.array_windows::<2>().copied();
        let mut evaluations = std::pin::pin!(
            stream::iter(ranges.map(|[start, end]| {
                handle.spawn(true_rows_in_range(
                    Arc::clone(&layout_reader),
                    start..end,
                    Arc::clone(&bound),
                ))
            }))
            .buffered(self.concurrency.max(1))
        );
        let mut positions = RoaringTreemap::new();
        while let Some(evaluated) = evaluations.next().await {
            let (range, mask) = evaluated.map_err(|e| {
                exec_datafusion_err!(
                    "Failed to evaluate a filter over Vortex file {}: {e}",
                    self.file.object_meta.location
                )
            })?;
            insert_true_rows(&mut positions, &range, &mask);
        }
        Ok(Some(positions))
    }
}

/// Splits evaluated at once across every whole-file evaluation in the process:
/// several partitions of a scan can each be evaluating a different file, and
/// together they must not decode more splits at once than there are cores.
static SPLIT_EVALUATIONS: LazyLock<tokio::sync::Semaphore> = LazyLock::new(|| {
    tokio::sync::Semaphore::new(cpu_budget::cpu_budget().scan_split_concurrency().max(1))
});

/// The rows of `range` for which every conjunct is TRUE, as a mask relative to
/// the range's first row: each conjunct is pruned by the zone map and then
/// evaluated, as a scan split evaluates its filter.
async fn true_rows_in_range(
    reader: Arc<dyn LayoutReader>,
    range: Range<u64>,
    conjuncts: Arc<[BoundExpression]>,
) -> VortexResult<(Range<u64>, Mask)> {
    let _permit = SPLIT_EVALUATIONS
        .acquire()
        .await
        .map_err(|_| vortex_err!("The split evaluation limiter closed"))?;
    let rows = usize::try_from(range.end - range.start)
        .map_err(|_| vortex_err!("Vortex split row range exceeds usize"))?;
    let mut mask = Mask::new_true(rows);
    for conjunct in conjuncts.iter() {
        if mask.all_false() {
            break;
        }
        let pruned = reader
            .pruning_evaluation(&range, conjunct, mask.clone())?
            .await?;
        mask = mask.bitand(&pruned);
        if mask.all_false() {
            break;
        }
        mask = reader
            .filter_evaluation(&range, conjunct, MaskFuture::ready(mask))?
            .await?;
    }
    Ok((range, mask))
}

/// Adds the rows `mask` keeps, relative to `range`'s first row, to `positions`.
fn insert_true_rows(positions: &mut RoaringTreemap, range: &Range<u64>, mask: &Mask) {
    match mask.slices() {
        AllOr::All => {
            positions.insert_range(range.clone());
        }
        AllOr::None => {}
        AllOr::Some(slices) => {
            for &(start, end) in slices {
                positions.insert_range(range.start + start as u64..range.start + end as u64);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_hits_are_relative_to_the_split_even_across_u32() -> VortexResult<()> {
        let start = u64::from(u32::MAX) - 3;
        let covered = [start - 1, start, start + 3, start + 4, start + 7, start + 8]
            .into_iter()
            .collect();
        assert_eq!(
            positions_mask(&covered, &(start..start + 8), 8)?,
            Mask::from_indices(8, [0, 3, 4, 7])
        );
        Ok(())
    }

    #[test]
    fn mask_rows_land_at_absolute_positions() {
        let mut positions = RoaringTreemap::new();
        insert_true_rows(&mut positions, &(100..108), &Mask::new_true(8));
        insert_true_rows(&mut positions, &(108..112), &Mask::new_false(4));
        insert_true_rows(
            &mut positions,
            &(112..120),
            &Mask::from_indices(8, vec![0, 3, 4, 7]),
        );
        assert_eq!(
            positions.iter().collect::<Vec<_>>(),
            vec![100, 101, 102, 103, 104, 105, 106, 107, 112, 115, 116, 119]
        );
    }
}
