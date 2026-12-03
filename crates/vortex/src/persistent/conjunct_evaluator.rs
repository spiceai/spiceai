// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! Evaluates one conjunct of a scan's predicate over every row of a file, the way
//! the scan's own filter evaluates it, for a runtime access plan provider that
//! keeps the result (see [`crate::VortexConjunctEvaluator`]).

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
use roaring::RoaringTreemap;
use vortex::array::MaskFuture;
use vortex::array::expr::forms::conjuncts;
use vortex::arrow::ArrowSessionExt;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::expr::BoundExpression;
use vortex::io::InstrumentedReadAt;
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::LayoutReader;
use vortex::mask::AllOr;
use vortex::mask::Mask;
use vortex::metrics::Label;
use vortex::metrics::MetricsRegistry;
use vortex::session::VortexSession;
use vortex_utils::aliases::dash_map::DashMap;

use crate::VortexConjunctEvaluator;
use crate::convert::exprs::ExpressionConvertor;
use crate::convert::exprs::make_vortex_predicate;
use crate::convert::schema::calculate_physical_schema;
use crate::persistent::opener::contains_dynamic_filter;
use crate::persistent::opener::natural_split_ranges_for_file;
use crate::persistent::opener::open_vortex_file;
use crate::persistent::opener::shared_layout_reader;
use crate::persistent::reader::VortexReaderFactory;
use crate::persistent::segment_cache::SharedSegmentCache;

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
    pub natural_split_ranges: Arc<DashMap<Path, Arc<[Range<u64>]>>>,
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
    async fn true_positions(
        &self,
        conjunct: &PhysicalExprRef,
    ) -> DFResult<Option<RoaringTreemap>> {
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
            .create_reader(self.file.path().as_ref(), &self.session)?;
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
        if !self
            .expr_convertor
            .can_be_pushed_down(&conjunct, &this_file_schema)
        {
            return Ok(None);
        }
        let Some(predicate) = make_vortex_predicate(self.expr_convertor.as_ref(), &[conjunct])?
        else {
            return Ok(None);
        };

        let layout_reader = shared_layout_reader(
            &self.layout_readers,
            &self.file.object_meta.location,
            &vxf,
        )?;
        let dtype = layout_reader.dtype();
        let bound: Arc<[BoundExpression]> = conjuncts(
            &predicate
                .optimize_recursive(dtype)
                .map_err(|e| exec_datafusion_err!("Failed to optimize the Vortex filter: {e}"))?,
        )
        .iter()
        .map(|conjunct| conjunct.bind(dtype))
        .collect::<VortexResult<Vec<_>>>()
        .map_err(|e| exec_datafusion_err!("Failed to bind the Vortex filter to the file: {e}"))?
        .into();
        let ranges = natural_split_ranges_for_file(
            &self.natural_split_ranges,
            &self.file.object_meta.location,
            &layout_reader,
        )?;

        // Every natural split of the file, evaluated on the session's runtime as
        // the scan's own split tasks are, a bounded number at a time and in file
        // order so each split's positions extend the set at its end.
        let handle = self.session.handle();
        let mut evaluations = std::pin::pin!(
            stream::iter(ranges.iter().cloned().map(|range| {
                handle.spawn(true_rows_in_range(
                    Arc::clone(&layout_reader),
                    range,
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
