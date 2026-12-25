/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Listing-time and in-memory segment pruning via `DataFusion`'s `FilePruner`.
//!
//! Uses footer- or batch-derived min/max statistics to drop whole Vortex files
//! (before `DataSourceExec` planning) and whole inline / RAM-tier segments
//! (before Arrow decode into the scan union) when a predicate is provably
//! unsatisfiable. Conservative: any uncertainty keeps the container.

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion_common::ScalarValue;
use datafusion_common::pruning::PrunableStatistics;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DFSchema, Result, Statistics};
use datafusion_datasource::PartitionedFile;
use datafusion_expr::utils::conjunction;
use datafusion_expr::{Expr, ident, lit};

use super::delete::{InsertRecordHandling, is_pk_visible_i64};
use super::deletion_index::DeletionIndex;
use datafusion_physical_expr::execution_props::ExecutionProps;
use datafusion_physical_expr::expressions::{CastExpr, TryCastExpr};
use datafusion_physical_expr::{PhysicalExpr, create_physical_expr, split_conjunction};
use datafusion_physical_plan::metrics::Count;
use datafusion_pruning::{FilePruner, PruningPredicate, build_pruning_predicate};

use super::column_stats::ColumnStatsAccumulator;
use crate::metadata::RecordedFileStatistics;

/// Build a physical conjunction from data-column scan filters for file/segment pruning.
///
/// # Errors
///
/// Returns an error if a filter cannot be planned as a physical expression
/// against `schema`.
pub fn build_listing_pruning_predicate(
    schema: &SchemaRef,
    filters: &[Expr],
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    if filters.is_empty() {
        return Ok(None);
    }

    let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
    let mut coerced_filters = Vec::with_capacity(filters.len());
    for filter in filters {
        let mut rewriter = TypeCoercionRewriter::new(&df_schema);
        coerced_filters.push(filter.clone().rewrite(&mut rewriter)?.data);
    }

    let Some(predicate) = conjunction(coerced_filters) else {
        return Ok(None);
    };

    let execution_props = ExecutionProps::new();
    Ok(Some(create_physical_expr(
        &predicate,
        &df_schema,
        &execution_props,
        &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default(),
    )?))
}

/// Returns `true` when the file's statistics prove the predicate cannot match any row.
///
/// The statistics are the file's Vortex footer bounds, so an `Inexact` min/max
/// prunes too (see [`vortex_datafusion::file_with_footer_bounds_for_pruning`]).
pub(crate) fn should_prune_partitioned_file(
    file: &PartitionedFile,
    schema: &SchemaRef,
    predicate: &Arc<dyn PhysicalExpr>,
) -> Result<bool> {
    if !file.has_statistics() {
        return Ok(false);
    }

    let Some(mut pruner) = FilePruner::try_new(
        Arc::clone(predicate),
        schema,
        &vortex_datafusion::file_with_footer_bounds_for_pruning(file),
        Count::default(),
    ) else {
        return Ok(false);
    };

    pruner.should_prune()
}

/// Fast path for `col = i64` listing prune: compare against Exact/Inexact
/// footer min/max without building a `FilePruner`. Returns `true` when the
/// file cannot contain `value`. Conservative: missing stats keep the file.
pub(crate) fn should_prune_i64_eq(file: &PartitionedFile, column_idx: usize, value: i64) -> bool {
    let Some(stats) = file.statistics.as_ref() else {
        return false;
    };
    let Some(col) = stats.column_statistics.get(column_idx) else {
        return false;
    };
    let min = i64_bound(&col.min_value);
    let max = i64_bound(&col.max_value);
    match (min, max) {
        (Some(lo), Some(hi)) => value < lo || value > hi,
        _ => false,
    }
}

fn i64_bound(precision: &datafusion_common::stats::Precision<ScalarValue>) -> Option<i64> {
    match precision {
        datafusion_common::stats::Precision::Exact(ScalarValue::Int64(Some(v)))
        | datafusion_common::stats::Precision::Inexact(ScalarValue::Int64(Some(v))) => Some(*v),
        _ => None,
    }
}

/// Build `pk NOT IN (hidden keys)` for sparse Int64 tombstone sets so Vortex and
/// listing-time pruning can skip rows/files before the deletion filter exec runs.
/// Returns `None` when the set is empty, too large, or not single-column Int64.
///
/// `deleted_after`, when set, keeps only the keys whose newest delete is newer
/// than it — judged on the key's fused entry, not through
/// `min_delete_seq_to_apply`, whose run skipping can miss a re-insert recorded
/// in a skipped run.
pub(crate) fn tombstone_exclusion_filter(
    pk_column_name: &str,
    tombstones: &DeletionIndex,
    insert_record_handling: InsertRecordHandling,
    min_delete_seq_to_apply: Option<i64>,
    deleted_after: Option<i64>,
    max_keys: usize,
) -> Option<Expr> {
    if !tombstones.has_deletions() {
        return None;
    }

    let mut hidden_keys = Vec::new();
    for (pk, entry) in tombstones.iter_entries() {
        if deleted_after.is_some_and(|after| {
            entry
                .delete_sequence()
                .is_none_or(|delete_sequence| delete_sequence <= after)
        }) {
            continue;
        }
        if !is_pk_visible_i64(
            pk,
            tombstones,
            insert_record_handling,
            min_delete_seq_to_apply,
        ) {
            hidden_keys.push(pk);
            if hidden_keys.len() > max_keys {
                return None;
            }
        }
    }

    if hidden_keys.is_empty() {
        return None;
    }

    let literals: Vec<Expr> = hidden_keys
        .into_iter()
        .map(|pk| lit(ScalarValue::Int64(Some(pk))))
        .collect();
    Some(Expr::InList(datafusion_expr::expr::InList::new(
        Box::new(ident(pk_column_name)),
        literals,
        true,
    )))
}

/// For each container, whether its statistics leave the predicate able to match:
/// `false` only where they prove no row matches, as [`should_prune_statistics`]
/// decides one container at a time.
///
/// Builds the pruning predicate once and evaluates every container in one pass,
/// where calling [`should_prune_statistics`] per container rebuilds it and copies
/// each container's statistics. A scan prunes every in-memory segment and inline
/// entry this way, so the per-container cost is paid per query.
pub fn statistics_may_match(
    stats: &[&Arc<Statistics>],
    schema: &SchemaRef,
    predicate: &Arc<dyn PhysicalExpr>,
) -> Vec<bool> {
    if stats
        .iter()
        .all(|container| container.column_statistics.is_empty())
    {
        return vec![true; stats.len()];
    }
    let Some(pruning_predicate) =
        build_pruning_predicate(Arc::clone(predicate), schema, &Count::default())
    else {
        return vec![true; stats.len()];
    };
    containers_may_match(stats, schema, &pruning_predicate)
}

/// [`statistics_may_match`] for a pruning predicate already built.
fn containers_may_match(
    stats: &[&Arc<Statistics>],
    schema: &SchemaRef,
    pruning_predicate: &PruningPredicate,
) -> Vec<bool> {
    let mut may_match = vec![true; stats.len()];
    let known: Vec<usize> = (0..stats.len())
        .filter(|&i| !stats[i].column_statistics.is_empty())
        .collect();
    if known.is_empty() {
        return may_match;
    }
    let prunable = TypedPrunableStatistics::new(
        known.iter().map(|&i| Arc::clone(stats[i])).collect(),
        schema,
    );
    match pruning_predicate.prune(&prunable) {
        Ok(values) => {
            for (&i, matched) in known.iter().zip(values) {
                may_match[i] = matched;
            }
        }
        Err(error) => {
            tracing::debug!(
                error = %error,
                "Ignoring error building pruning predicate for in-memory segments"
            );
        }
    }
    may_match
}

/// Whether a listed file stores each of the given columns of the table's
/// schema that it has as the table's type.
pub(crate) type StoredAsTable = Arc<dyn Fn(&PartitionedFile, &[usize]) -> bool + Send + Sync>;

/// The conjuncts of `predicate` that cast no column, joined again, and `None`
/// when every one casts a column.
///
/// `PruningPredicate` takes the cast of a file's min and max for bounds of the
/// cast of its values. That holds only for a cast that keeps the order of the
/// values it is given, and a timestamp's time of day or a number as a boolean
/// does not: a file whose times run from 23:00 to 22:00 a day later holds
/// 03:00. A conjunct left out can only match more rows, so a delete reads the
/// files it alone would have skipped.
fn conjuncts_that_cast_no_column(
    predicate: &Arc<dyn PhysicalExpr>,
) -> Option<Arc<dyn PhysicalExpr>> {
    let kept: Vec<Arc<dyn PhysicalExpr>> = split_conjunction(predicate)
        .into_iter()
        .filter(|conjunct| !casts_a_column(conjunct))
        .map(Arc::clone)
        .collect();
    (!kept.is_empty()).then(|| datafusion_physical_expr::conjunction(kept))
}

/// Whether `expr` holds a cast of anything that reads a column.
fn casts_a_column(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let is_cast =
        expr.downcast_ref::<CastExpr>().is_some() || expr.downcast_ref::<TryCastExpr>().is_some();
    if is_cast && !datafusion_physical_expr::utils::collect_columns(expr).is_empty() {
        return true;
    }
    expr.children().into_iter().any(casts_a_column)
}

/// Where the statistics of a snapshot's files come from. A delete reads a min
/// or max as a bound that lies outside every value of a file only from one of
/// these: each is the file's Vortex footer, which no cast has touched.
///
/// `DataFusion` reads an `Inexact` statistic as an estimate, which says nothing
/// of where the values lie. A producer of statistics that is not named here
/// gives a delete no bound until it is, with the reason its bounds are outer.
#[derive(Clone)]
pub(crate) enum FooterStatistics {
    /// [`PartitionedFile::statistics`] of a file the snapshot's listing found:
    /// the footer as `VortexFormat::infer_stats` reads it, lowered by the
    /// file's position deletes ([`super::vortex_format::statistics_under_deletes`]).
    ///
    /// A footer's min or max is `Inexact` when a long string was cut short:
    /// the min is the cut prefix, at or below every value, and the max is the
    /// prefix rounded up, above every value. A file with deleted rows keeps its
    /// footer's bounds, marked `Inexact`: they cover the rows left and the rows
    /// deleted. A float column's bounds leave NaN out, and `infer_stats`
    /// reports none unless the footer counts no NaN.
    ///
    /// `infer_stats` casts the bounds of a column the file stores as another
    /// type than the table's (a column widened after the file was written).
    /// `stored_as_table` says whether a file stores each of the given columns
    /// of the schema that it has as the table's type; a file that does not, or
    /// may not, is read.
    Listed { stored_as_table: StoredAsTable },
    /// [`RecordedFileStatistics`] of a file the snapshot's committed state
    /// names: the footer as the writer of the file computed it, laid out as the
    /// table schema of that time, with no deletion applied. A file recorded
    /// under another schema than the delete's is read.
    Recorded,
}

/// The files a delete need not read: those whose statistics prove its filters
/// true for none of their rows.
///
/// A file skipped in error keeps rows the delete should have removed, so every
/// doubt reads the file. A file is read when it has no statistics from its
/// snapshot's [`FooterStatistics`], statistics laid out as another schema (a
/// file written before a column was added or widened), or none for a column
/// the filters test, such as a column the file was written without or a float
/// column's bounds in a file that holds NaN.
///
/// A min or max from the footer decides whether it is `Exact` or `Inexact`, as
/// it does for a scan ([`should_prune_partitioned_file`]). A null count or row
/// count decides only when `Exact`: with rows deleted neither says how many of
/// the rows left are null.
pub(crate) struct UnmatchedFiles {
    /// The schema the files' statistics are laid out as.
    schema: SchemaRef,
    /// [`crate::stats::schema_identity`] of `schema`, by which the statistics a
    /// writer recorded with a file name the schema they are laid out as.
    identity: Option<u64>,
    /// The columns of `schema` the filters test.
    columns: Vec<usize>,
    source: FooterStatistics,
    predicate: Arc<PruningPredicate>,
}

impl UnmatchedFiles {
    /// `None` when statistics cannot decide `filters`: they do not plan against
    /// `schema`, or no statistics could prove them false. Every file is then
    /// read.
    pub(crate) fn new(
        schema: &SchemaRef,
        filters: &[Expr],
        source: FooterStatistics,
    ) -> Option<Self> {
        // A conjunct that answers anew each time it is asked says nothing of
        // a file's rows when it is asked once of the file's statistics.
        let filters: Vec<Expr> = filters
            .iter()
            .flat_map(|filter| datafusion_expr::utils::split_conjunction_owned(filter.clone()))
            .filter(|conjunct| !super::on_conflict::answers_anew(conjunct))
            .collect();
        let predicate = build_listing_pruning_predicate(schema, &filters)
            .ok()
            .flatten()?;
        let predicate = conjuncts_that_cast_no_column(&predicate)?;
        let mut columns: Vec<usize> = datafusion_physical_expr::utils::collect_columns(&predicate)
            .iter()
            .map(datafusion_physical_expr::expressions::Column::index)
            .collect();
        columns.sort_unstable();
        Some(Self {
            predicate: build_pruning_predicate(predicate, schema, &Count::default())?,
            identity: crate::stats::schema_identity(schema),
            schema: Arc::clone(schema),
            columns,
            source,
        })
    }

    /// For each of `files`, whether its statistics prove the filters true for
    /// none of its rows.
    pub(crate) fn among(&self, files: &[PartitionedFile]) -> Vec<bool> {
        let statistics: Vec<Option<Arc<Statistics>>> = files
            .iter()
            .map(|file| self.statistics(file).map(|footer| footer.bounds))
            .collect();
        let unmatched = self.unmatched(&statistics);
        #[cfg(test)]
        self.tally_skips_on_inexact_bounds(files, &unmatched);
        unmatched
    }

    /// Whether the statistics of `file` prove the filters true for none of
    /// its rows.
    pub(crate) fn proves_unmatched(&self, file: &PartitionedFile) -> bool {
        let statistics = [self.statistics(file).map(|footer| footer.bounds)];
        self.unmatched(&statistics) == [true]
    }

    /// For each of `statistics`, whether they prove the filters true for no
    /// row; `None` proves nothing.
    fn unmatched(&self, statistics: &[Option<Arc<Statistics>>]) -> Vec<bool> {
        let known: Vec<&Arc<Statistics>> = statistics.iter().flatten().collect();
        let mut may_match = containers_may_match(&known, &self.schema, &self.predicate).into_iter();
        statistics
            .iter()
            .map(|statistics| statistics.is_some() && may_match.next() == Some(false))
            .collect()
    }

    /// The footer statistics of `file` from the snapshot's
    /// [`FooterStatistics`], laid out as [`Self::schema`]; `None` reads the
    /// file.
    fn statistics(&self, file: &PartitionedFile) -> Option<FileFooterStatistics> {
        let as_produced = match &self.source {
            FooterStatistics::Listed { stored_as_table } => {
                let statistics = file.statistics.as_ref()?;
                if !stored_as_table(file, &self.columns) {
                    return None;
                }
                Arc::clone(statistics)
            }
            FooterStatistics::Recorded => {
                let recorded = file.extensions.get::<RecordedFileStatistics>()?;
                if Some(recorded.schema) != self.identity {
                    return None;
                }
                crate::stats::restore_persisted_statistics(
                    &recorded.blob,
                    &self.schema,
                    recorded.rows,
                )?
                .statistics
            }
        };
        if as_produced.column_statistics.len() != self.schema.fields().len() {
            return None;
        }
        Some(FileFooterStatistics {
            bounds: footer_bounds(&as_produced),
            as_produced,
        })
    }
}

/// The footer statistics of one file a delete may skip.
struct FileFooterStatistics {
    /// The statistics with each `Inexact` min and max marked `Exact`, which is
    /// how a pruning predicate reads a bound.
    bounds: Arc<Statistics>,
    /// The statistics as their producer gave them.
    #[cfg_attr(not(test), expect(dead_code, reason = "read by the test-only tally"))]
    as_produced: Arc<Statistics>,
}

/// `statistics` with each `Inexact` min and max marked `Exact`. Only for
/// statistics a [`FooterStatistics`] names, whose bounds lie outside every
/// value whichever they are.
fn footer_bounds(statistics: &Arc<Statistics>) -> Arc<Statistics> {
    use datafusion_common::stats::Precision;
    let inexact = |bound: &Precision<ScalarValue>| matches!(bound, Precision::Inexact(_));
    if !statistics
        .column_statistics
        .iter()
        .any(|column| inexact(&column.min_value) || inexact(&column.max_value))
    {
        return Arc::clone(statistics);
    }
    let mut bounds = statistics.as_ref().clone();
    for column in &mut bounds.column_statistics {
        for bound in [&mut column.min_value, &mut column.max_value] {
            if let Precision::Inexact(value) = &*bound {
                *bound = Precision::Exact(value.clone());
            }
        }
    }
    Arc::new(bounds)
}

/// The skips of this process's deletes that an `Inexact` min or max decided:
/// the file would have been read on its `Exact` statistics alone.
#[cfg(test)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SkipsOnInexactBounds {
    /// Listed files with no deleted row: a bound cut from a long string.
    pub(crate) cut_strings: u64,
    /// Listed files with deleted rows, whose bounds are all `Inexact`.
    pub(crate) under_deletes: u64,
    /// Files with recorded statistics: a bound cut from a long string.
    pub(crate) recorded: u64,
}

#[cfg(test)]
static SKIPS_ON_INEXACT_BOUNDS: parking_lot::Mutex<SkipsOnInexactBounds> =
    parking_lot::Mutex::new(SkipsOnInexactBounds {
        cut_strings: 0,
        under_deletes: 0,
        recorded: 0,
    });

/// Takes the tally of [`SkipsOnInexactBounds`] of this process.
#[cfg(test)]
pub(crate) fn take_skips_on_inexact_bounds() -> SkipsOnInexactBounds {
    std::mem::take(&mut *SKIPS_ON_INEXACT_BOUNDS.lock())
}

#[cfg(test)]
impl UnmatchedFiles {
    fn tally_skips_on_inexact_bounds(&self, files: &[PartitionedFile], unmatched: &[bool]) {
        use datafusion_common::stats::Precision;
        let as_produced: Vec<Option<Arc<Statistics>>> = files
            .iter()
            .map(|file| self.statistics(file).map(|footer| footer.as_produced))
            .collect();
        let on_exact = self.unmatched(&as_produced);
        let mut tally = SKIPS_ON_INEXACT_BOUNDS.lock();
        for ((skipped, on_exact), statistics) in unmatched.iter().zip(on_exact).zip(&as_produced) {
            let (true, false, Some(statistics)) = (*skipped, on_exact, statistics) else {
                continue;
            };
            let deleted_rows = statistics
                .column_statistics
                .iter()
                .any(|column| matches!(column.null_count, Precision::Inexact(_)));
            match (&self.source, deleted_rows) {
                (FooterStatistics::Recorded, _) => tally.recorded += 1,
                (FooterStatistics::Listed { .. }, true) => tally.under_deletes += 1,
                (FooterStatistics::Listed { .. }, false) => tally.cut_strings += 1,
            }
        }
    }
}

/// [`PrunableStatistics`] with each min/max array built at the schema's column
/// type. `PrunableStatistics` infers the array type from the first container's
/// value, so a first container without an exact bound makes the array fail to
/// build and no container is pruned by that column; a typed null keeps the others
/// prunable.
struct TypedPrunableStatistics {
    inner: PrunableStatistics,
    statistics: Vec<Arc<Statistics>>,
    schema: SchemaRef,
}

impl TypedPrunableStatistics {
    fn new(statistics: Vec<Arc<Statistics>>, schema: &SchemaRef) -> Self {
        Self {
            inner: PrunableStatistics::new(statistics.clone(), Arc::clone(schema)),
            statistics,
            schema: Arc::clone(schema),
        }
    }

    fn exact_bounds(
        &self,
        column: &datafusion_common::Column,
        bound: impl Fn(
            &datafusion_common::ColumnStatistics,
        ) -> &datafusion_common::stats::Precision<ScalarValue>,
    ) -> Option<arrow::array::ArrayRef> {
        let (statistics, schema) = (&self.statistics, &self.schema);
        let index = schema.index_of(column.name()).ok()?;
        let null = ScalarValue::try_from(schema.field(index).data_type()).ok()?;
        let mut has_value = false;
        let values = statistics.iter().map(|container| {
            match container.column_statistics.get(index).map(&bound) {
                Some(datafusion_common::stats::Precision::Exact(value)) => {
                    has_value = true;
                    value.clone()
                }
                _ => null.clone(),
            }
        });
        let array = ScalarValue::iter_to_array(values).ok()?;
        has_value.then_some(array)
    }
}

impl datafusion_common::pruning::PruningStatistics for TypedPrunableStatistics {
    fn min_values(&self, column: &datafusion_common::Column) -> Option<arrow::array::ArrayRef> {
        self.exact_bounds(column, |stat| &stat.min_value)
    }

    fn max_values(&self, column: &datafusion_common::Column) -> Option<arrow::array::ArrayRef> {
        self.exact_bounds(column, |stat| &stat.max_value)
    }

    fn num_containers(&self) -> usize {
        self.inner.num_containers()
    }

    fn null_counts(&self, column: &datafusion_common::Column) -> Option<arrow::array::ArrayRef> {
        self.inner.null_counts(column)
    }

    fn row_counts(&self) -> Option<arrow::array::ArrayRef> {
        self.inner.row_counts()
    }

    fn contained(
        &self,
        column: &datafusion_common::Column,
        values: &std::collections::HashSet<ScalarValue>,
    ) -> Option<arrow::array::BooleanArray> {
        self.inner.contained(column, values)
    }
}

/// Returns `true` when container statistics prove the predicate cannot match any row.
pub fn should_prune_statistics(
    stats: &Statistics,
    schema: &SchemaRef,
    predicate: &Arc<dyn PhysicalExpr>,
) -> bool {
    if stats.column_statistics.is_empty() {
        return false;
    }

    let prunable = PrunableStatistics::new(vec![Arc::new(stats.clone())], Arc::clone(schema));
    let Some(pruning_predicate) =
        build_pruning_predicate(Arc::clone(predicate), schema, &Count::default())
    else {
        return false;
    };

    match pruning_predicate.prune(&prunable) {
        Ok(values) => values.into_iter().all(|matched| !matched),
        Err(error) => {
            tracing::debug!(
                error = %error,
                "Ignoring error building pruning predicate for in-memory segment"
            );
            false
        }
    }
}

/// Compute exact min, max, and null-count statistics for one or more in-memory batches.
#[must_use]
pub fn statistics_from_record_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> Statistics {
    let num_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let column_statistics = (0..schema.fields().len())
        .map(|col_idx| {
            let mut min_value = datafusion_common::stats::Precision::Absent;
            let mut max_value = datafusion_common::stats::Precision::Absent;
            let mut null_count = 0usize;
            // A batch with a non-null value but no bound (a float column holding a
            // NaN, say) leaves the bound unknown, rather than contributing nothing.
            let mut unbounded = false;

            for batch in batches {
                if col_idx >= batch.num_columns() || batch.num_rows() == 0 {
                    continue;
                }
                let col = batch.column(col_idx);
                // Logical nulls: a dictionary key that names a null value, or a `Null`
                // column's rows, carry no null bit of their own.
                let col_nulls = col.logical_null_count();
                null_count += col_nulls;
                if unbounded {
                    continue;
                }
                let col_stats = ColumnStatsAccumulator::compute_column_stats(col.as_ref());
                if col_nulls < col.len()
                    && (col_stats.min_value.get_value().is_none()
                        || col_stats.max_value.get_value().is_none())
                {
                    unbounded = true;
                    min_value = datafusion_common::stats::Precision::Absent;
                    max_value = datafusion_common::stats::Precision::Absent;
                    continue;
                }
                min_value = merge_min(&min_value, &col_stats.min_value);
                max_value = merge_max(&max_value, &col_stats.max_value);
            }

            datafusion_common::ColumnStatistics {
                null_count: datafusion_common::stats::Precision::Exact(null_count),
                min_value,
                max_value,
                sum_value: datafusion_common::stats::Precision::Absent,
                distinct_count: datafusion_common::stats::Precision::Absent,
                byte_size: datafusion_common::stats::Precision::Absent,
            }
        })
        .collect();

    Statistics {
        num_rows: datafusion_common::stats::Precision::Exact(num_rows),
        total_byte_size: datafusion_common::stats::Precision::Absent,
        column_statistics,
    }
}

fn merge_min(
    current: &datafusion_common::stats::Precision<datafusion_common::ScalarValue>,
    next: &datafusion_common::stats::Precision<datafusion_common::ScalarValue>,
) -> datafusion_common::stats::Precision<datafusion_common::ScalarValue> {
    match (current.get_value(), next.get_value()) {
        (None, None) => datafusion_common::stats::Precision::Absent,
        (None, Some(v)) | (Some(v), None) => datafusion_common::stats::Precision::Exact(v.clone()),
        (Some(left), Some(right)) => {
            if left.partial_cmp(right) == Some(std::cmp::Ordering::Greater) {
                datafusion_common::stats::Precision::Exact(right.clone())
            } else {
                datafusion_common::stats::Precision::Exact(left.clone())
            }
        }
    }
}

fn merge_max(
    current: &datafusion_common::stats::Precision<datafusion_common::ScalarValue>,
    next: &datafusion_common::stats::Precision<datafusion_common::ScalarValue>,
) -> datafusion_common::stats::Precision<datafusion_common::ScalarValue> {
    match (current.get_value(), next.get_value()) {
        (None, None) => datafusion_common::stats::Precision::Absent,
        (None, Some(v)) | (Some(v), None) => datafusion_common::stats::Precision::Exact(v.clone()),
        (Some(left), Some(right)) => {
            if left.partial_cmp(right) == Some(std::cmp::Ordering::Less) {
                datafusion_common::stats::Precision::Exact(right.clone())
            } else {
                datafusion_common::stats::Precision::Exact(left.clone())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use std::collections::HashMap;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, true),
        ]))
    }

    fn batch(ids: &[i64], values: &[Option<i64>]) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(values.to_vec())),
            ],
        )
        .expect("batch")
    }

    #[test]
    fn statistics_from_batches_tracks_min_max() {
        let stats = statistics_from_record_batches(
            &test_schema(),
            &[
                batch(&[1, 2], &[Some(10), Some(20)]),
                batch(&[5], &[Some(5)]),
            ],
        );

        assert_eq!(
            stats.num_rows,
            datafusion_common::stats::Precision::Exact(3)
        );
        assert_eq!(
            stats.column_statistics[0].min_value,
            datafusion_common::stats::Precision::Exact(ScalarValue::Int64(Some(1)))
        );
        assert_eq!(
            stats.column_statistics[0].max_value,
            datafusion_common::stats::Precision::Exact(ScalarValue::Int64(Some(5)))
        );
    }

    #[test]
    fn prunes_segment_disjoint_from_predicate() {
        let schema = test_schema();
        let stats =
            statistics_from_record_batches(&schema, &[batch(&[1, 2, 3], &[None, None, None])]);
        let predicate = build_listing_pruning_predicate(&schema, &[col("id").eq(lit(99))])
            .expect("predicate")
            .expect("some");

        assert!(
            should_prune_statistics(&stats, &schema, &predicate),
            "segment [1,3] must be pruned for id = 99"
        );
    }

    /// Batched pruning decides every container exactly as pruning it alone does,
    /// across seeded random segments (including ones with no statistics) and a
    /// spread of predicate shapes.
    #[test]
    fn batched_pruning_matches_per_container_pruning() {
        let schema = test_schema();
        let mut seed: u64 = 0x5eed_1234_abcd_0001;
        let mut next = move |bound: i64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            i64::try_from((seed >> 33) % u64::try_from(bound).expect("positive bound"))
                .expect("fits i64")
        };
        let mut stats: Vec<Arc<Statistics>> = Vec::new();
        for _ in 0..200 {
            match next(10) {
                0 => stats.push(Arc::new(Statistics {
                    num_rows: datafusion_common::stats::Precision::Absent,
                    total_byte_size: datafusion_common::stats::Precision::Absent,
                    column_statistics: Vec::new(),
                })),
                1 => stats.push(Arc::new(Statistics::new_unknown(&schema))),
                _ => {
                    let start = next(1_000);
                    let len = 1 + next(50);
                    let ids: Vec<i64> = (start..start + len).collect();
                    let values: Vec<Option<i64>> = ids
                        .iter()
                        .map(|_| (next(4) != 0).then(|| next(500)))
                        .collect();
                    stats.push(Arc::new(statistics_from_record_batches(
                        &schema,
                        &[batch(&ids, &values)],
                    )));
                }
            }
        }
        let refs: Vec<&Arc<Statistics>> = stats.iter().collect();
        let predicates = vec![
            col("id").eq(lit(500_i64)),
            col("id").eq(lit(5_000_i64)),
            col("id").between(lit(100_i64), lit(140_i64)),
            col("id").gt(lit(900_i64)).or(col("value").lt(lit(10_i64))),
            col("value").is_null(),
            col("id").in_list(vec![lit(3_i64), lit(333_i64), lit(777_i64)], false),
            col("id").gt_eq(lit(0_i64)),
        ];
        let mut pruned = 0usize;
        for filter in predicates {
            let predicate = build_listing_pruning_predicate(&schema, std::slice::from_ref(&filter))
                .expect("predicate")
                .expect("some");
            let batched = statistics_may_match(&refs, &schema, &predicate);
            for (index, container) in stats.iter().enumerate() {
                let alone = !should_prune_statistics(container, &schema, &predicate);
                assert_eq!(
                    batched[index],
                    alone,
                    "container {index} decided differently for {filter}: {container:?}; batched over {} containers",
                    refs.len()
                );
                pruned += usize::from(!alone);
            }
        }
        assert!(
            pruned > 0,
            "the predicates must prune some containers, or nothing was compared"
        );
    }

    fn string_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]))
    }

    /// Statistics as a Vortex footer reports a string column: both bounds `Inexact`.
    fn inexact_string_stats(min: &str, max: &str) -> Arc<Statistics> {
        let bound = |v: &str| {
            datafusion_common::stats::Precision::Inexact(ScalarValue::Utf8(Some(v.to_string())))
        };
        Arc::new(Statistics {
            num_rows: datafusion_common::stats::Precision::Exact(10),
            total_byte_size: datafusion_common::stats::Precision::Absent,
            column_statistics: vec![datafusion_common::ColumnStatistics {
                null_count: datafusion_common::stats::Precision::Exact(0),
                min_value: bound(min),
                max_value: bound(max),
                sum_value: datafusion_common::stats::Precision::Absent,
                distinct_count: datafusion_common::stats::Precision::Absent,
                byte_size: datafusion_common::stats::Precision::Absent,
            }],
        })
    }

    fn string_eq(schema: &SchemaRef, value: &str) -> Arc<dyn PhysicalExpr> {
        build_listing_pruning_predicate(schema, &[col("s").eq(lit(value))])
            .expect("predicate")
            .expect("some")
    }

    #[test]
    fn prunes_file_with_inexact_string_bounds_disjoint_from_predicate() {
        let schema = string_schema();
        let file = PartitionedFile::new("f.vortex", 100)
            .with_statistics(inexact_string_stats("apple", "banana"));

        assert!(
            should_prune_partitioned_file(&file, &schema, &string_eq(&schema, "zebra"))
                .expect("prune"),
            "file ['apple', 'banana'] must be pruned for s = 'zebra'"
        );
        assert!(
            !should_prune_partitioned_file(&file, &schema, &string_eq(&schema, "apple"))
                .expect("prune"),
            "file ['apple', 'banana'] must be kept for s = 'apple'"
        );
    }

    /// A truncated string max is rounded up past the true max, so a value
    /// between the two is kept: the bound reads extra files, never too few.
    #[test]
    fn keeps_file_inside_rounded_up_inexact_string_max() {
        let schema = string_schema();
        let file = PartitionedFile::new("f.vortex", 100)
            .with_statistics(inexact_string_stats("apple", "bb"));

        for value in ["apple", "banana", "bat", "bb"] {
            assert!(
                !should_prune_partitioned_file(&file, &schema, &string_eq(&schema, value))
                    .expect("prune"),
                "file ['apple', 'bb'] must be kept for s = '{value}'"
            );
        }
    }

    /// In-memory segment statistics come from record batches, not Vortex footers,
    /// so segments keep `DataFusion`'s contract and do not read `Inexact` bounds.
    #[test]
    fn segments_do_not_prune_on_inexact_bounds() {
        let schema = string_schema();
        let stats = inexact_string_stats("apple", "banana");

        assert_eq!(
            statistics_may_match(&[&stats], &schema, &string_eq(&schema, "zebra")),
            vec![true]
        );
    }

    fn delete_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, true),
            Field::new("added", DataType::Int64, true),
        ]))
    }

    /// Statistics of a ten-row file: one `(min, max, nulls)` per column, a
    /// column without one having no statistics.
    fn delete_statistics(columns: &[Option<(i64, i64, usize)>]) -> Arc<Statistics> {
        use datafusion_common::stats::Precision;
        Arc::new(Statistics {
            num_rows: Precision::Exact(10),
            total_byte_size: Precision::Absent,
            column_statistics: columns
                .iter()
                .map(|column| match column {
                    Some((min, max, nulls)) => datafusion_common::ColumnStatistics {
                        null_count: Precision::Exact(*nulls),
                        min_value: Precision::Exact(ScalarValue::Int64(Some(*min))),
                        max_value: Precision::Exact(ScalarValue::Int64(Some(*max))),
                        ..Default::default()
                    },
                    None => datafusion_common::ColumnStatistics::default(),
                })
                .collect(),
        })
    }

    fn listed(statistics: Arc<Statistics>) -> PartitionedFile {
        let mut file = PartitionedFile::new("f.vortex", 100);
        file.statistics = Some(statistics);
        file
    }

    /// The statistics of files a snapshot lists, each of which stores the
    /// filters' columns as the table does but the one at `retyped.vortex`.
    fn listed_statistics() -> FooterStatistics {
        FooterStatistics::Listed {
            stored_as_table: Arc::new(|file, columns| {
                assert!(!columns.is_empty(), "the filters test a column");
                file.object_meta.location.as_ref() != "retyped.vortex"
            }),
        }
    }

    /// A file as a snapshot's committed state names it: no listed statistics,
    /// the ones its writer recorded under `identity`.
    fn recorded(statistics: &Statistics, schema: &SchemaRef, identity: u64) -> PartitionedFile {
        let mut file = PartitionedFile::new("f.vortex", 100);
        file.extensions.insert(RecordedFileStatistics {
            rows: 10,
            blob: crate::stats::statistics_to_persisted_blob(statistics, schema)
                .expect("blob")
                .into(),
            schema: identity,
            dictionary_columns: None,
        });
        file
    }

    /// A delete skips a file only when the statistics its snapshot's source
    /// names prove the filter true for none of its rows, and reads it on every
    /// doubt: no statistics, statistics laid out for fewer columns than the
    /// schema has (a file listed before a column was added), no statistics for
    /// the column the filter tests, a file that stores that column as another
    /// type, and statistics a writer recorded under another schema or that do
    /// not decode. Statistics from the other source prove nothing: a listed
    /// snapshot does not read recorded ones, and a snapshot whose committed
    /// state names its files reads no others. An inexact bound from either
    /// source lies outside the file's values, so it decides as an exact one
    /// does.
    #[test]
    fn a_delete_skips_only_a_file_its_statistics_prove_unmatched() {
        use datafusion_common::stats::Precision;
        let schema = delete_schema();
        let identity = crate::stats::schema_identity(&schema).expect("identity");
        let filter = [col("id").gt(lit(100_i64))];
        let of_listed =
            UnmatchedFiles::new(&schema, &filter, listed_statistics()).expect("decidable");
        let of_recorded =
            UnmatchedFiles::new(&schema, &filter, FooterStatistics::Recorded).expect("decidable");
        assert_eq!(of_listed.columns, vec![0], "the filter tests `id`");

        let below = delete_statistics(&[Some((1, 50, 0)), Some((1, 9, 0)), Some((1, 9, 0))]);
        let across = delete_statistics(&[Some((90, 150, 0)), Some((1, 9, 0)), Some((1, 9, 0))]);
        let mut inexact = (*below).clone();
        inexact.column_statistics[0].max_value = Precision::Inexact(ScalarValue::Int64(Some(50)));
        let mut inexact_across = (*across).clone();
        inexact_across.column_statistics[0].max_value =
            Precision::Inexact(ScalarValue::Int64(Some(150)));
        let mut undecodable = recorded(&below, &schema, identity);
        undecodable.extensions.insert(RecordedFileStatistics {
            rows: 10,
            blob: bytes::Bytes::from_static(b"not statistics"),
            schema: identity,
            dictionary_columns: None,
        });
        let mut retyped = listed(Arc::clone(&below));
        retyped.object_meta.location = "retyped.vortex".into();
        let mut both = recorded(&across, &schema, identity);
        both.statistics = Some(Arc::clone(&below));

        // Each file, and whether it is skipped as a listed file and as a file
        // the committed state names.
        let files = [
            (
                "listed statistics below the filter",
                listed(Arc::clone(&below)),
                true,
                false,
            ),
            (
                "listed statistics across the filter",
                listed(across),
                false,
                false,
            ),
            (
                "no statistics",
                PartitionedFile::new("f.vortex", 100),
                false,
                false,
            ),
            (
                "listed statistics for fewer columns than the schema",
                listed(delete_statistics(&[Some((1, 50, 0)), Some((1, 9, 0))])),
                false,
                false,
            ),
            (
                "an inexact listed bound below the filter",
                listed(Arc::new(inexact.clone())),
                true,
                false,
            ),
            (
                "an inexact listed bound across the filter",
                listed(Arc::new(inexact_across.clone())),
                false,
                false,
            ),
            (
                "no listed statistics for the filter's column",
                listed(delete_statistics(&[None, Some((1, 9, 0)), Some((1, 9, 0))])),
                false,
                false,
            ),
            (
                "a listed file that stores the filter's column as another type",
                retyped,
                false,
                false,
            ),
            (
                "recorded statistics below the filter",
                recorded(&below, &schema, identity),
                false,
                true,
            ),
            (
                "an inexact recorded bound below the filter",
                recorded(&inexact, &schema, identity),
                false,
                true,
            ),
            (
                "an inexact recorded bound across the filter",
                recorded(&inexact_across, &schema, identity),
                false,
                false,
            ),
            (
                "statistics recorded under another schema",
                recorded(&below, &schema, identity.wrapping_add(1)),
                false,
                false,
            ),
            (
                "recorded statistics that do not decode",
                undecodable,
                false,
                false,
            ),
            (
                "listed statistics below the filter, recorded ones across it",
                both,
                true,
                false,
            ),
        ];
        let all: Vec<PartitionedFile> = files.iter().map(|(_, file, ..)| file.clone()).collect();
        let (as_listed, as_recorded) = (of_listed.among(&all), of_recorded.among(&all));
        assert_eq!(as_listed.len(), files.len());
        assert_eq!(as_recorded.len(), files.len());
        for (((case, _, listed, recorded), as_listed), as_recorded) in
            files.iter().zip(&as_listed).zip(&as_recorded)
        {
            assert_eq!(
                as_listed, listed,
                "{case}, in a snapshot that lists its files"
            );
            assert_eq!(
                as_recorded, recorded,
                "{case}, in a snapshot whose committed state names its files"
            );
        }
    }

    /// A filter on whether a column is null is decided by the exact null and
    /// row counts alone: a file written before the column was added has no
    /// statistics for it and is read, where every row is null for it, and so
    /// is a file whose null count is inexact, as a listed file's is once it has
    /// deleted rows.
    #[test]
    fn a_delete_reads_a_file_with_no_null_count_for_a_null_test() {
        use datafusion_common::stats::Precision;
        let schema = delete_schema();
        let before_added = listed(delete_statistics(&[
            Some((1, 50, 0)),
            Some((1, 9, 0)),
            None,
        ]));
        let none_null = listed(delete_statistics(&[
            Some((1, 50, 0)),
            Some((1, 9, 0)),
            Some((1, 9, 0)),
        ]));
        let all_null = listed(delete_statistics(&[
            Some((1, 50, 0)),
            Some((1, 9, 0)),
            Some((1, 9, 10)),
        ]));
        let mut uncounted =
            (*delete_statistics(&[Some((1, 50, 0)), Some((1, 9, 0)), Some((1, 9, 10))])).clone();
        uncounted.num_rows = Precision::Absent;
        let mut inexact_none_null =
            (*delete_statistics(&[Some((1, 50, 0)), Some((1, 9, 0)), Some((1, 9, 0))])).clone();
        inexact_none_null.column_statistics[2].null_count = Precision::Inexact(0);
        let mut inexact_all_null =
            (*delete_statistics(&[Some((1, 50, 0)), Some((1, 9, 0)), Some((1, 9, 10))])).clone();
        inexact_all_null.column_statistics[2].null_count = Precision::Inexact(10);
        let files = [
            before_added,
            none_null,
            all_null,
            listed(Arc::new(uncounted)),
            listed(Arc::new(inexact_none_null)),
            listed(Arc::new(inexact_all_null)),
        ];

        let is_null = UnmatchedFiles::new(&schema, &[col("added").is_null()], listed_statistics())
            .expect("decidable");
        assert_eq!(
            is_null.among(&files),
            vec![false, true, false, false, false, false]
        );
        let is_not_null =
            UnmatchedFiles::new(&schema, &[col("added").is_not_null()], listed_statistics())
                .expect("decidable");
        assert_eq!(
            is_not_null.among(&files),
            vec![false, false, true, false, false, false]
        );
    }

    /// Filters statistics cannot decide skip no file: a column the schema does
    /// not have, and a filter no bound can prove false.
    #[test]
    fn a_delete_skips_no_file_for_a_filter_statistics_cannot_decide() {
        let schema = delete_schema();
        for source in [listed_statistics(), FooterStatistics::Recorded] {
            let missing = [col("missing").gt(lit(100_i64))];
            assert!(UnmatchedFiles::new(&schema, &missing, source.clone()).is_none());
            assert!(UnmatchedFiles::new(&schema, &[lit(true)], source.clone()).is_none());
            assert!(UnmatchedFiles::new(&schema, &[], source).is_none());
        }
    }

    #[test]
    fn tombstone_exclusion_builds_negated_in_list() {
        let index = DeletionIndex::from_map(HashMap::from([(10, 1), (20, 2)]));
        let filter =
            tombstone_exclusion_filter("id", &index, InsertRecordHandling::Ignore, None, None, 256)
                .expect("filter");
        let Expr::InList(in_list) = filter else {
            panic!("expected negated IN list");
        };
        assert!(in_list.negated);
        assert_eq!(in_list.list.len(), 2);
    }

    /// Only keys whose newest delete is newer than every datalake file may be
    /// excluded from every branch: an older delete can name a key whose live
    /// copy is in a newer datalake file.
    #[test]
    fn tombstone_exclusion_keeps_only_keys_deleted_after_the_bound() {
        let index = DeletionIndex::from_map(HashMap::from([(10, 1), (20, 5)]));
        let filter = tombstone_exclusion_filter(
            "id",
            &index,
            InsertRecordHandling::Apply,
            None,
            Some(3),
            256,
        )
        .expect("filter");
        let Expr::InList(in_list) = filter else {
            panic!("expected negated IN list");
        };
        assert!(in_list.negated);
        assert_eq!(in_list.list, vec![lit(ScalarValue::Int64(Some(20)))]);
        assert!(
            tombstone_exclusion_filter(
                "id",
                &index,
                InsertRecordHandling::Apply,
                None,
                Some(5),
                256
            )
            .is_none(),
            "no key is deleted after the newest datalake file"
        );
    }

    #[test]
    fn tombstone_exclusion_skips_reinserted_upsert_keys() {
        let index = DeletionIndex::from_maps(HashMap::from([(10, 5)]), HashMap::from([(10, 6)]));
        assert!(
            tombstone_exclusion_filter("id", &index, InsertRecordHandling::Apply, None, None, 256)
                .is_none(),
            "re-inserted keys must not be pushed into NOT IN"
        );
    }

    /// A segment's null count is the column's logical nulls. A dictionary row whose key is
    /// valid but whose dictionary value is null, and every row of a `Null`-typed column, is
    /// null without a null bit of its own; counting only null bits reports none, and
    /// `IS NULL` then prunes a segment that holds a matching row.
    #[test]
    fn segment_statistics_count_logical_nulls() {
        use arrow::array::{ArrayRef, DictionaryArray, Int32Array, NullArray, StringArray};
        use arrow::datatypes::Int32Type;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "tag",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("nothing", DataType::Null, true),
        ]));
        // Key 0 names the null dictionary value; key 1 names "x".
        let tags = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StringArray::from(vec![None, Some("x")])) as ArrayRef,
        )
        .expect("dictionary");
        let segment = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(tags),
                Arc::new(NullArray::new(2)),
            ],
        )
        .expect("batch");
        let stats = statistics_from_record_batches(&schema, &[segment]);
        assert_eq!(
            stats.column_statistics[1].null_count,
            datafusion_common::stats::Precision::Exact(1)
        );
        assert_eq!(
            stats.column_statistics[2].null_count,
            datafusion_common::stats::Precision::Exact(2)
        );
        for column in ["tag", "nothing"] {
            let predicate = build_listing_pruning_predicate(&schema, &[col(column).is_null()])
                .expect("predicate")
                .expect("some");
            assert!(
                !should_prune_statistics(&stats, &schema, &predicate),
                "a segment holding a null {column} must be kept for {column} IS NULL"
            );
        }
    }

    #[test]
    fn keeps_segment_overlapping_predicate() {
        let schema = test_schema();
        let stats =
            statistics_from_record_batches(&schema, &[batch(&[1, 2, 3], &[None, None, None])]);
        let predicate = build_listing_pruning_predicate(&schema, &[col("id").eq(lit(2))])
            .expect("predicate")
            .expect("some");

        assert!(
            !should_prune_statistics(&stats, &schema, &predicate),
            "segment containing id=2 must be kept"
        );
    }
}
