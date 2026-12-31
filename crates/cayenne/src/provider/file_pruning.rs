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

use std::sync::{Arc, LazyLock};

use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Schema, SchemaRef};
use cayenne_metastore_actions::proto::KeyValueList;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion_common::ScalarValue;
use datafusion_common::pruning::PrunableStatistics;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DFSchema, Result, Statistics};
use datafusion_datasource::PartitionedFile;
use datafusion_expr::{Expr, Operator};
use datafusion_expr::utils::conjunction;

use datafusion_physical_expr::execution_props::ExecutionProps;
use datafusion_physical_expr::{PhysicalExpr, create_physical_expr};
use datafusion_physical_plan::metrics::Count;
use datafusion_pruning::{FilePruner, build_pruning_predicate};

use super::column_stats::ColumnStatsAccumulator;

static PRUNE_KEY_VALUES: LazyLock<bool> =
    LazyLock::new(|| std::env::var("SPICED_TEST_KEY_VALUE_PRUNE").as_deref() != Ok("0"));

fn string_type(data_type: &DataType) -> bool {
    data_type.is_string()
        || matches!(data_type, DataType::Dictionary(_, values) if values.is_string())
}

pub(super) fn string_sort_key<'a>(sort_columns: &[String], schema: &'a Schema) -> Option<&'a str> {
    let entry = sort_columns.first()?;
    // As in sort_stream, a literal column name wins over a direction suffix.
    let field = schema.field_with_name(entry.trim()).ok().or_else(|| {
        let (name, _) = util::stream_utils::parse_sort_entry(entry)?;
        schema.field_with_name(name).ok()
    })?;
    string_type(field.data_type()).then_some(field.name())
}

fn key_literal_hash(expr: &Expr) -> Option<u64> {
    match expr {
        Expr::Literal(value, _) if string_type(&value.data_type()) => {
            Some(hash_index::hash_key_bytes_oneshot(value.try_as_str()??.as_bytes()))
        }
        // Only representation changes preserve the literal's UTF-8 bytes.
        Expr::Cast(cast) if string_type(cast.field.data_type()) => key_literal_hash(&cast.expr),
        _ => None,
    }
}

fn requested_keys(expr: &Expr, column: &str) -> Option<Vec<u64>> {
    let is_key = |expr: &Expr| matches!(expr, Expr::Column(c) if c.name == column);
    match expr {
        Expr::BinaryExpr(bin) if bin.op == Operator::And => {
            requested_keys(&bin.left, column).or_else(|| requested_keys(&bin.right, column))
        }
        Expr::BinaryExpr(bin) if bin.op == Operator::Eq => {
            let value = if is_key(&bin.left) {
                &bin.right
            } else if is_key(&bin.right) {
                &bin.left
            } else {
                return None;
            };
            Some(vec![key_literal_hash(value)?])
        }
        Expr::InList(list) if !list.negated && is_key(&list.expr) && !list.list.is_empty() => {
            list.list.iter().map(key_literal_hash).collect()
        }
        _ => None,
    }
}

/// One necessary conjunct suffices. Every branch of a scan uses the same hashes.
pub(super) struct KeyValueProbe {
    column: String,
    hashes: Vec<u64>,
    skipped: u64,
    has_value: u64,
    no_list: u64,
}

impl KeyValueProbe {
    pub(super) fn new(sort_columns: &[String], schema: &Schema, filters: &[Expr]) -> Option<Self> {
        if filters.is_empty() || !*PRUNE_KEY_VALUES {
            return None;
        }
        let column = string_sort_key(sort_columns, schema)?;
        let mut hashes = filters.iter().find_map(|expr| requested_keys(expr, column))?;
        hashes.sort_unstable();
        hashes.dedup();
        Some(Self {
            column: column.to_owned(),
            hashes,
            skipped: 0,
            has_value: 0,
            no_list: 0,
        })
    }

    pub(super) fn should_prune(&mut self, list: Option<&KeyValueList>) -> bool {
        let Some(list) = list.filter(|list| list.column == self.column) else {
            self.no_list += 1;
            return false;
        };
        if self.hashes.iter().any(|hash| list.hashes.binary_search(hash).is_ok()) {
            self.has_value += 1;
            return false;
        }
        self.skipped += 1;
        true
    }

    pub(super) fn report(&self, table: &str) {
        telemetry::cayenne::track_key_value_list_files(table, self.skipped, self.has_value, self.no_list);
    }
}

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
    let mut may_match = vec![true; stats.len()];
    let known: Vec<usize> = (0..stats.len())
        .filter(|&i| !stats[i].column_statistics.is_empty())
        .collect();
    if known.is_empty() {
        return may_match;
    }
    let Some(pruning_predicate) =
        build_pruning_predicate(Arc::clone(predicate), schema, &Count::default())
    else {
        return may_match;
    };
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

    #[test]
    fn key_value_list_prunes_only_disjoint_bare_string_conjuncts() {
        use datafusion_expr::{cast, ident};

        let schema = Schema::new(vec![Field::new("ScopeName", DataType::Utf8View, true)]);
        let mut hashes = ["a", "b", "c", "zzz"].map(|s| hash_index::hash_key_bytes(&[s.as_bytes()]));
        hashes.sort_unstable();
        let list = KeyValueList {
            column: "ScopeName".into(),
            hashes: hashes.to_vec(),
        };
        let key = ident("ScopeName");
        let probe = |filter| KeyValueProbe::new(&["ScopeName DESC".into()], &schema, &[filter]);
        let skip = |filter| probe(filter).is_some_and(|mut p| p.should_prune(Some(&list)));
        let absent = key.clone().eq(lit("zz"));
        assert!(!skip(key.clone().eq(lit("b"))));
        assert!(skip(absent.clone()));
        assert!(skip(lit("zz").eq(key.clone())));
        assert!(skip(col("other").eq(lit(1)).and(absent.clone())));
        assert!(!skip(absent.clone().or(col("other").eq(lit(1)))));
        assert!(!skip(key.clone().in_list(vec![lit("zz"), lit("c")], false)));
        assert!(skip(key.clone().in_list(vec![lit("zz"), lit("x")], false)));
        assert!(!skip(key.clone().in_list(vec![lit("zz"), col("other")], false)));
        assert!(!skip(key.clone().in_list(vec![lit("zz")], true)));
        assert!(!skip(key.clone().not_eq(lit("zz"))));
        assert!(!skip(key.clone().like(lit("zz"))));
        assert!(!skip(cast(key.clone(), DataType::Utf8).eq(lit("zz"))));
        assert!(!skip(key.clone().eq(cast(lit("01"), DataType::Int64))));
        for value in [
            ScalarValue::LargeUtf8(Some("zz".into())),
            ScalarValue::Utf8View(Some("zz".into())),
            ScalarValue::Dictionary(Box::new(DataType::Int32), Box::new(ScalarValue::from("zz"))),
        ] {
            assert!(skip(key.clone().eq(cast(lit(value), DataType::Utf8View))));
        }
        let mut probe = probe(absent).expect("an equality probe");
        assert!(!probe.should_prune(None));
        assert!(!probe.should_prune(Some(&KeyValueList {
            column: "scopename".into(),
            hashes: vec![],
        })));
        assert!(probe.should_prune(Some(&KeyValueList {
            column: "ScopeName".into(),
            hashes: vec![],
        })));
        assert_eq!((probe.skipped, probe.has_value, probe.no_list), (1, 0, 2));
    }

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
