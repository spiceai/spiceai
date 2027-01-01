// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! Filter conjuncts a file's own statistics prove TRUE for every row of the file.
//!
//! A conjunct that holds for every row of a file removes nothing from it, so the
//! scan of that file leaves it out: Vortex then neither reads the columns only
//! that conjunct references nor evaluates it row by row. A time-window filter
//! (`timestamp > now() - INTERVAL '1 day'`) over files that lie wholly inside the
//! window is the common case. Zone pruning cannot help there: it proves zones
//! FALSE, never TRUE, so without this every row in the window is decoded and
//! compared.
//!
//! A conjunct `C` is left out of a file's scan only when all of these hold:
//!
//! 1. `C` is built only from forms that are never NULL and never fail when the
//!    columns they read are not NULL (see [`never_null_over_non_null_columns`]):
//!    columns, non-NULL literals, comparisons, `AND`/`OR`/`NOT`, `IN` over non-NULL
//!    literals, `IS [NOT] NULL`, and casts that cannot fail and keep order.
//!    No function call is accepted, so `C` is deterministic, and no dynamic filter.
//! 2. Every column `C` references has an exact null count of 0 in the file's
//!    footer, so `C` is TRUE or FALSE on every row of the file, never NULL.
//! 3. `DataFusion`'s [`PruningPredicate`] for `NOT C`, given only the footer's
//!    minimum and maximum (as bounds, below), null count and row count, proves
//!    that no row of the file can make `NOT C` TRUE.
//!
//! By 2, no row makes `C` NULL, and by 3, no row makes it FALSE, so `C` is TRUE
//! for every row of the file, and so for every subset of its rows a split, a row
//! selection or a deletion vector reads.
//!
//! The footer statistics are the ones the Vortex writer computed from every row
//! of the file. A scan reads them from the footer it opens the file with, not
//! from `PartitionedFile::statistics`, which a table provider may have restored
//! from elsewhere or downgraded to estimates. A caller that has not opened the
//! file can ask what the listed statistics prove
//! ([`proven_true_by_listing`]): they decide a file only where they keep the
//! null count and row count exact, and otherwise leave it to the footer.
//!
//! A footer minimum or maximum marked `Inexact` is a bound: Vortex defines an
//! `Inexact` min as at most the true min and an `Inexact` max as at least the
//! true max, and it records the bounds of string and binary columns that way
//! even when no value was truncated. Bounds enclose every value of the column,
//! so a `NOT C` that no value between them can make TRUE is made TRUE by no
//! row. They are read as exact here, as file pruning reads them
//! ([`file_with_footer_bounds_for_pruning`](super::format::file_with_footer_bounds_for_pruning)),
//! and the statistics built for the proof are never given to the planner.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::SchemaRef;
use arrow_schema::TimeUnit;
use datafusion_common::Column;
use datafusion_common::ColumnStatistics;
use datafusion_common::ScalarValue;
use datafusion_common::Statistics;
use datafusion_common::arrow::array::ArrayRef;
use datafusion_common::arrow::array::BooleanArray;
use datafusion_common::arrow::array::UInt64Array;
use datafusion_common::pruning::PrunableStatistics;
use datafusion_common::pruning::PruningStatistics;
use datafusion_common::stats::Precision;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_plan::expressions as df_expr;
use datafusion_pruning::PruningPredicate;
use datafusion_pruning::PruningPredicateBuilder;
use object_store::path::Path;
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::PType;
use vortex::expr::stats::Stat;
use vortex::file::FileStatistics;
use vortex::metrics::Counter;
use vortex::metrics::MetricBuilder;
use vortex::metrics::MetricsRegistry;
use vortex::session::VortexSession;
use vortex_utils::aliases::dash_map::DashMap;
use vortex_utils::aliases::dash_map::Entry;

use super::format::bounds_account_for_nan;
use super::format::column_stats;
use super::format::stat_bound_to_df;
use crate::PrecisionExt as _;
use crate::metrics::PARTITION_LABEL;

/// Name of the internal counter of conjuncts left out of a file's scan.
///
/// It counts each conjunct once per file and scan, however many splits read the
/// file. It lives in the source's Vortex metrics registry, which is not exported
/// to users; tests read it through `VortexMetricsFinder`.
pub const CONJUNCTS_PROVEN_TRUE_METRIC: &str = "vortex.scan.filter.conjuncts_proven_true";

/// For each file a scan opened: its static conjuncts, in order, each with
/// whether the file proved it TRUE for every row.
pub(crate) type ProvenByFile = Arc<DashMap<Path, Arc<[(PhysicalExprRef, bool)]>>>;

/// The conjuncts each file of one scan proved TRUE, shared by every split of the
/// scan, and the count of them.
#[derive(Clone)]
pub(crate) struct ProvenTrue {
    /// For each file a split of this scan opened: its static conjuncts, in
    /// order, each with whether the file proved it. Every split of a file
    /// computes the same list, so the first to open the file proves it and the
    /// rest reuse the answer.
    by_file: ProvenByFile,
    conjuncts_proven_true: Counter,
}

/// What a file's footer says about its rows, as the proof reads it.
pub(crate) struct FileFacts<'a> {
    /// The file's columns, as the filter refers to them.
    pub schema: &'a SchemaRef,
    /// The footer statistics, looked up by the names of `schema`'s columns.
    pub stats: &'a FileStatistics,
    pub row_count: u64,
    pub session: &'a VortexSession,
}

impl ProvenTrue {
    /// Shares `by_file` with every other opener of the same scan, and counts the
    /// conjuncts this opener proves in `registry`.
    pub(crate) fn new(
        by_file: ProvenByFile,
        registry: &dyn MetricsRegistry,
        partition: usize,
    ) -> Self {
        let conjuncts_proven_true = MetricBuilder::new(registry)
            .add_label(PARTITION_LABEL, partition.to_string())
            .counter(CONJUNCTS_PROVEN_TRUE_METRIC);
        Self {
            by_file,
            conjuncts_proven_true,
        }
    }

    /// `conjuncts` without the ones `file`'s statistics prove TRUE for every row.
    ///
    /// `from_dynamic[i]` says whether `conjuncts[i]` came from a dynamic filter,
    /// whose value can change while the file is read; those are always kept.
    pub(crate) fn retain_unproven(
        &self,
        path: &Path,
        conjuncts: Vec<PhysicalExprRef>,
        from_dynamic: &[bool],
        file: &FileFacts<'_>,
    ) -> Vec<PhysicalExprRef> {
        if from_dynamic.len() != conjuncts.len() {
            return conjuncts;
        }
        let static_conjuncts: Vec<&PhysicalExprRef> = conjuncts
            .iter()
            .zip(from_dynamic)
            .filter(|&(_, &dynamic)| !dynamic)
            .map(|(conjunct, _)| conjunct)
            .collect();
        if static_conjuncts.is_empty() {
            return conjuncts;
        }

        let proven = self.proven_for_file(path, &static_conjuncts, file);
        if !proven.iter().any(|&proven| proven) {
            return conjuncts;
        }

        let mut proven = proven.into_iter();
        conjuncts
            .into_iter()
            .zip(from_dynamic)
            .filter(|&(_, &dynamic)| dynamic || !proven.next().unwrap_or(false))
            .map(|(conjunct, _)| conjunct)
            .collect()
    }

    /// Whether each of `conjuncts` is proven TRUE for every row of the file.
    fn proven_for_file(
        &self,
        path: &Path,
        conjuncts: &[&PhysicalExprRef],
        file: &FileFacts<'_>,
    ) -> Vec<bool> {
        let entry = match self.by_file.entry(path.clone()) {
            Entry::Occupied(entry) => {
                let cached = entry.get();
                let same_conjuncts = cached.len() == conjuncts.len()
                    && cached
                        .iter()
                        .zip(conjuncts)
                        .all(|((cached, _), conjunct)| cached == *conjunct);
                if same_conjuncts {
                    return cached.iter().map(|&(_, proven)| proven).collect();
                }
                // Every split of a file in one scan computes the same static
                // conjuncts, so this is a source reused with another filter:
                // its answer replaces the old one.
                Entry::Occupied(entry)
            }
            vacant @ Entry::Vacant(_) => vacant,
        };
        let proven = proven_true(conjuncts, file);
        self.count(&proven);
        tracing::debug!(
            file = %path,
            proven = count_true(&proven),
            conjuncts = conjuncts.len(),
            "Filter conjuncts the file's statistics prove true for every row are left out of its scan"
        );
        let record: Arc<[(PhysicalExprRef, bool)]> = conjuncts
            .iter()
            .zip(&proven)
            .map(|(&conjunct, &proven)| (Arc::clone(conjunct), proven))
            .collect();
        entry.insert(record);
        proven
    }

    fn count(&self, proven: &[bool]) {
        self.conjuncts_proven_true
            .add(u64::try_from(count_true(proven)).unwrap_or(u64::MAX));
    }
}

fn count_true(flags: &[bool]) -> usize {
    flags.iter().filter(|&&flag| flag).count()
}

/// Whether each of `conjuncts` is TRUE for every row of `file` (see the module
/// documentation for the rule).
pub(crate) fn proven_true(conjuncts: &[&PhysicalExprRef], file: &FileFacts<'_>) -> Vec<bool> {
    // The conjuncts whose form and columns allow a proof, with the columns
    // they read: only those columns' statistics are converted.
    let candidates: Vec<Option<_>> = conjuncts
        .iter()
        .map(|conjunct| {
            if !never_null_over_non_null_columns(conjunct, file.schema, file.row_count) {
                return None;
            }
            let columns = collect_columns(conjunct);
            let provable = !columns.is_empty()
                && columns
                    .iter()
                    .all(|column| has_no_nulls(file, column.name()));
            provable.then_some(columns)
        })
        .collect();
    let needed: HashSet<&str> = candidates
        .iter()
        .flatten()
        .flat_map(|columns| columns.iter().map(df_expr::Column::name))
        .collect();
    if needed.is_empty() {
        return vec![false; conjuncts.len()];
    }
    let statistics = PrunableStatistics::new(
        vec![Arc::new(exact_statistics(file, &needed))],
        Arc::clone(file.schema),
    );
    conjuncts
        .iter()
        .zip(&candidates)
        .map(|(conjunct, candidate)| {
            candidate.is_some()
                && negation_cannot_hold(conjunct, file.schema, &statistics) == [true]
        })
        .collect()
}

/// For each of `files`, whether its listed statistics prove every one of
/// `conjuncts` TRUE for all its rows, by the rule of the module documentation;
/// `None` when they lack something the proof reads, so that only the file's
/// footer can tell.
///
/// `conjuncts` are written against `schema`, the table's file schema, whose
/// columns the statistics describe in order. Each minimum and maximum, exact or
/// not, must enclose the column's values, as those of a footer do. The
/// statistics of a file written under a narrower schema are converted to
/// `schema`'s types: every type a column can widen to keeps the order of its
/// values, so the converted bounds enclose the converted values.
pub(crate) fn proven_true_by_listing(
    conjuncts: &[PhysicalExprRef],
    schema: &SchemaRef,
    files: &[Option<&Statistics>],
) -> Vec<Option<bool>> {
    let mut proven = vec![Some(true); files.len()];
    for conjunct in conjuncts {
        let decided = conjunct_proven_by_listing(conjunct, schema, files);
        for (proven, decided) in proven.iter_mut().zip(decided) {
            // One conjunct that is not proven settles the file, whatever the
            // others would need the footer for.
            *proven = match (*proven, decided) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
        }
    }
    proven
}

/// [`proven_true_by_listing`] for one conjunct.
fn conjunct_proven_by_listing(
    conjunct: &PhysicalExprRef,
    schema: &SchemaRef,
    files: &[Option<&Statistics>],
) -> Vec<Option<bool>> {
    let mut proven = vec![None; files.len()];
    let columns: Result<Vec<usize>, _> = collect_columns(conjunct)
        .iter()
        .map(|column| schema.index_of(column.name()))
        .collect();
    let Ok(columns) = columns else {
        return proven;
    };
    let most_rows = files
        .iter()
        .flatten()
        .filter_map(|statistics| exact_rows(statistics))
        .max()
        .unwrap_or(0);
    // A form refused here may still be provable once the scan's expression
    // adapter rewrites it over the columns a file stores.
    if columns.is_empty() || !never_null_over_non_null_columns(conjunct, schema, most_rows) {
        return proven;
    }

    let mut bounded = Vec::with_capacity(files.len());
    for (proven, statistics) in proven.iter_mut().zip(files) {
        let Some(statistics) = statistics.filter(|statistics| {
            statistics.column_statistics.len() == schema.fields().len()
                && exact_rows(statistics).is_some()
        }) else {
            continue;
        };
        let read = || {
            columns
                .iter()
                .filter_map(|&column| statistics.column_statistics.get(column))
        };
        if read().any(|column| matches!(column.null_count, Precision::Exact(1..))) {
            *proven = Some(false);
        } else if read().all(|column| {
            column.null_count == Precision::Exact(0)
                && bound(&column.min_value).is_some()
                && bound(&column.max_value).is_some()
        }) {
            bounded.push((proven, statistics));
        }
    }
    if bounded.is_empty() {
        return proven;
    }
    let listed = ListedStatistics {
        schema,
        files: bounded.iter().map(|&(_, statistics)| statistics).collect(),
    };
    let holds = negation_cannot_hold(conjunct, schema, &listed);
    for ((proven, _), holds) in bounded.into_iter().zip(holds) {
        *proven = Some(holds);
    }
    proven
}

/// The file's row count, when its statistics keep it exact.
fn exact_rows(statistics: &Statistics) -> Option<u64> {
    match statistics.num_rows {
        Precision::Exact(rows) => u64::try_from(rows).ok(),
        Precision::Inexact(_) | Precision::Absent => None,
    }
}

/// The value of a minimum or maximum, exact or not.
fn bound(value: &Precision<ScalarValue>) -> Option<&ScalarValue> {
    value.get_value().filter(|value| !value.is_null())
}

/// The listed statistics of several files as pruning reads them, one container
/// per file, with inexact bounds given as they are. Never give it to the
/// planner: it would answer `MIN`/`MAX` from a bound.
struct ListedStatistics<'a> {
    schema: &'a SchemaRef,
    files: Vec<&'a Statistics>,
}

impl ListedStatistics<'_> {
    fn bounds(
        &self,
        column: &Column,
        value: impl Fn(&ColumnStatistics) -> &Precision<ScalarValue>,
    ) -> Option<ArrayRef> {
        let index = self.schema.index_of(column.name()).ok()?;
        ScalarValue::iter_to_array(self.files.iter().map(|file| {
            file.column_statistics
                .get(index)
                .and_then(|column| bound(value(column)))
                .cloned()
                .unwrap_or(ScalarValue::Null)
        }))
        .ok()
    }
}

impl PruningStatistics for ListedStatistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.bounds(column, |column| &column.min_value)
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.bounds(column, |column| &column.max_value)
    }

    fn num_containers(&self) -> usize {
        self.files.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let index = self.schema.index_of(column.name()).ok()?;
        let counts: UInt64Array = self
            .files
            .iter()
            .map(|file| match file.column_statistics.get(index)?.null_count {
                Precision::Exact(nulls) => u64::try_from(nulls).ok(),
                Precision::Inexact(_) | Precision::Absent => None,
            })
            .collect();
        Some(Arc::new(counts))
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let counts: UInt64Array = self.files.iter().map(|file| exact_rows(file)).collect();
        Some(Arc::new(counts))
    }

    fn contained(&self, _: &Column, _: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

/// Whether the footer records an exact null count of 0 for the column `name`.
fn has_no_nulls(file: &FileFacts<'_>, name: &str) -> bool {
    let Some((stats, _dtype)) = column_stats(file.stats, name) else {
        return false;
    };
    stats
        .get_as::<u64>(Stat::NullCount, &PType::U64.into())
        .as_exact()
        == Some(0)
}

/// For each file `statistics` describe, whether `DataFusion`'s pruning proves
/// that `NOT conjunct` holds for none of its rows.
fn negation_cannot_hold(
    conjunct: &PhysicalExprRef,
    schema: &SchemaRef,
    statistics: &impl PruningStatistics,
) -> Vec<bool> {
    let unproven = || vec![false; statistics.num_containers()];
    // `PruningPredicate` reads a `NOT` only over a bare column, so the negation
    // is pushed through comparisons, `IN` lists and `AND`/`OR` first.
    let negation: PhysicalExprRef = Arc::new(df_expr::NotExpr::new(Arc::clone(conjunct)));
    let Ok(negation) = PhysicalExprSimplifier::new(schema).simplify(negation) else {
        return unproven();
    };
    let pruning: PruningPredicate = match PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(schema))
        .try_build(negation)
    {
        Ok(pruning) if !pruning.always_true() => pruning,
        _ => return unproven(),
    };
    pruning.prune(statistics).map_or_else(
        |_| unproven(),
        |may_hold| may_hold.into_iter().map(|may_hold| !may_hold).collect(),
    )
}

/// The footer statistics of the `needed` columns as `DataFusion` statistics,
/// with the minimum and maximum of each marked exact whether the footer records
/// them as exact or as bounds (see the module documentation); every other
/// column is unknown. `PrunableStatistics` reads only exact values. Never give
/// the result to the planner: it would answer `MIN`/`MAX` from a bound.
fn exact_statistics(file: &FileFacts<'_>, needed: &HashSet<&str>) -> Statistics {
    let column_statistics = file
        .schema
        .fields()
        .iter()
        .map(|field| {
            if needed.contains(field.name().as_str()) {
                column_statistics(file, field)
            } else {
                ColumnStatistics::new_unknown()
            }
        })
        .collect();
    Statistics {
        num_rows: usize::try_from(file.row_count).map_or(Precision::Absent, Precision::Exact),
        total_byte_size: Precision::Absent,
        column_statistics,
    }
}

fn column_statistics(file: &FileFacts<'_>, field: &Field) -> ColumnStatistics {
    let unknown = ColumnStatistics::new_unknown();
    let Some((stats_set, stats_dtype)) = column_stats(file.stats, field.name()) else {
        return unknown;
    };
    let null_count = stats_set
        .get_as::<u64>(Stat::NullCount, &PType::U64.into())
        .map(|count| usize::try_from(count).unwrap_or(usize::MAX))
        .to_df();
    if !bounds_account_for_nan(&stats_set, &stats_dtype) {
        return ColumnStatistics {
            null_count,
            ..unknown
        };
    }
    // A dictionary column's bounds are values of its value type; the pruning
    // casts them to the dictionary type it compares in.
    let value_type = match field.data_type() {
        DataType::Dictionary(_, value_type) => value_type.as_ref(),
        data_type => data_type,
    };
    let Ok(target_dtype) = file
        .session
        .arrow()
        .from_arrow_field(&field.clone().with_data_type(value_type.clone()))
    else {
        return ColumnStatistics {
            null_count,
            ..unknown
        };
    };
    let bound = |stat: Stat| match stat_bound_to_df(
        stat,
        stats_set.get(stat),
        &stats_dtype,
        &target_dtype,
        value_type,
    )
    .to_df()
    {
        Precision::Inexact(value) => Precision::Exact(value),
        bound => bound,
    };
    ColumnStatistics {
        null_count,
        min_value: bound(Stat::Min),
        max_value: bound(Stat::Max),
        ..unknown
    }
}

/// Whether `expr` can be neither NULL nor an error on a row whose referenced
/// columns are all non-NULL, in a batch of at most `rows` rows.
///
/// Only the forms listed here are accepted; anything else — a function call, a
/// `CASE`, arithmetic, a `TRY_CAST`, a dynamic filter, a NULL literal — is not.
/// A function call can be volatile or produce NULL from non-NULL input, and
/// arithmetic or a narrowing cast can fail on a row, so leaving such a conjunct
/// out could turn a NULL into a match or an error into an answer.
pub(crate) fn never_null_over_non_null_columns(
    expr: &PhysicalExprRef,
    schema: &SchemaRef,
    rows: u64,
) -> bool {
    if expr.downcast_ref::<df_expr::Column>().is_some() {
        return true;
    }
    if let Some(literal) = expr.downcast_ref::<df_expr::Literal>() {
        return !literal.value().is_null();
    }
    if let Some(binary) = expr.downcast_ref::<df_expr::BinaryExpr>() {
        return matches!(
            binary.op(),
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
                | Operator::And
                | Operator::Or
        ) && never_null_over_non_null_columns(binary.left(), schema, rows)
            && never_null_over_non_null_columns(binary.right(), schema, rows);
    }
    if let Some(not) = expr.downcast_ref::<df_expr::NotExpr>() {
        return never_null_over_non_null_columns(not.arg(), schema, rows);
    }
    if let Some(is_null) = expr.downcast_ref::<df_expr::IsNullExpr>() {
        return never_null_over_non_null_columns(is_null.arg(), schema, rows);
    }
    if let Some(is_not_null) = expr.downcast_ref::<df_expr::IsNotNullExpr>() {
        return never_null_over_non_null_columns(is_not_null.arg(), schema, rows);
    }
    if let Some(in_list) = expr.downcast_ref::<df_expr::InListExpr>() {
        return never_null_over_non_null_columns(in_list.expr(), schema, rows)
            && in_list.list().iter().all(|item| {
                item.downcast_ref::<df_expr::Literal>()
                    .is_some_and(|literal| !literal.value().is_null())
            });
    }
    if let Some(cast) = expr.downcast_ref::<df_expr::CastExpr>() {
        let Ok(from) = cast.expr().data_type(schema) else {
            return false;
        };
        return cast_is_total_and_monotonic(&from, cast.cast_type(), rows)
            && never_null_over_non_null_columns(cast.expr(), schema, rows);
    }
    false
}

/// Whether casting `from` to `to` succeeds for every value in a batch of at
/// most `rows` rows and never reverses the order of two values (`a <= b`
/// implies `cast(a) <= cast(b)`).
///
/// A cast the pruning proof passes through must be both: one that can fail
/// would turn the query's error into an answer once the conjunct is left out,
/// and one that reorders values would let bounds on the column say nothing
/// about bounds on the cast.
fn cast_is_total_and_monotonic(from: &DataType, to: &DataType, rows: u64) -> bool {
    // A cast into a dictionary fails on a batch with more distinct values than
    // its keys index.
    if let DataType::Dictionary(key, _) = to
        && !dictionary_keys_index_every_value(from, key, rows)
    {
        return false;
    }
    let from = dictionary_value_type(from);
    let to = dictionary_value_type(to);
    if from == to || (is_string(from) && is_string(to)) {
        return true;
    }
    match (from, to) {
        // A coarser or equal unit divides, which keeps order and cannot
        // overflow. Between two time zones the stored instant is unchanged;
        // to or from no time zone the wall-clock value moves with the zone's
        // offset, so those are not accepted.
        (DataType::Timestamp(from_unit, from_tz), DataType::Timestamp(to_unit, to_tz)) => {
            unit_rank(*to_unit) <= unit_rank(*from_unit) && from_tz.is_some() == to_tz.is_some()
        }
        (DataType::Float32, DataType::Float64) | (DataType::Date32, DataType::Date64) => true,
        // Integer to float rounds to the nearest float, which keeps order;
        // `Float32` holds every 16-bit integer exactly.
        (_, DataType::Float64) => from.is_integer(),
        (_, DataType::Float32) => from.is_integer() && from.primitive_width() <= Some(2),
        _ => is_integer_widening(from, to),
    }
}

/// Whether `from` to `to` is an integer cast to a wider type that holds every
/// value of `from`: signed to signed or unsigned to unsigned of more bits, or
/// unsigned to signed of more bits.
fn is_integer_widening(from: &DataType, to: &DataType) -> bool {
    let (Some(from_width), Some(to_width)) = (from.primitive_width(), to.primitive_width()) else {
        return false;
    };
    let same_sign = (from.is_signed_integer() && to.is_signed_integer())
        || (from.is_unsigned_integer() && to.is_unsigned_integer());
    let unsigned_to_signed = from.is_unsigned_integer() && to.is_signed_integer();
    (same_sign || unsigned_to_signed) && to_width > from_width
}

/// Whether dictionary keys of type `key` index every distinct value a batch of
/// at most `rows` rows of `from` can hold: a batch holds at most `rows` distinct
/// values, a dictionary batch at most as many as its own keys index, and an
/// integer or boolean batch at most as many as its type has.
fn dictionary_keys_index_every_value(from: &DataType, key: &DataType, rows: u64) -> bool {
    let Some(indexed) = dictionary_key_capacity(key) else {
        return false;
    };
    let of_type = match from {
        DataType::Dictionary(from_key, _) => dictionary_key_capacity(from_key),
        DataType::Boolean => Some(2),
        data_type if data_type.is_integer() => data_type
            .primitive_width()
            .and_then(|bytes| u32::try_from(bytes * 8).ok())
            .and_then(|bits| 1_u128.checked_shl(bits)),
        _ => None,
    };
    let rows = u128::from(rows);
    of_type.map_or(rows, |of_type| of_type.min(rows)) <= indexed
}

/// How many values dictionary keys of type `key` index: a signed key indexes
/// only its non-negative values.
fn dictionary_key_capacity(key: &DataType) -> Option<u128> {
    Some(match key {
        DataType::Int8 => 1 << 7,
        DataType::UInt8 => 1 << 8,
        DataType::Int16 => 1 << 15,
        DataType::UInt16 => 1 << 16,
        DataType::Int32 => 1 << 31,
        DataType::UInt32 => 1 << 32,
        DataType::Int64 => 1 << 63,
        DataType::UInt64 => 1 << 64,
        _ => return None,
    })
}

fn dictionary_value_type(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::Dictionary(_, value_type) => value_type.as_ref(),
        data_type => data_type,
    }
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Finer units rank higher.
fn unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use arrow_schema::SchemaRef;
    use arrow_schema::TimeUnit;
    use datafusion::logical_expr::Expr;
    use datafusion::logical_expr::cast;
    use datafusion::logical_expr::col;
    use datafusion::logical_expr::lit;
    use datafusion::physical_expr::planner::logical2physical;
    use datafusion::scalar::ScalarValue;
    use datafusion_common::ColumnStatistics;
    use datafusion_common::Statistics;
    use datafusion_common::stats::Precision;
    use datafusion_physical_expr::PhysicalExprRef;
    use vortex::VortexSessionDefault;
    use vortex::array::stats::StatsSet;
    use vortex::dtype::DType;
    use vortex::dtype::FieldName;
    use vortex::dtype::FieldPath;
    use vortex::dtype::Nullability;
    use vortex::dtype::PType;
    use vortex::expr::stats::Precision as VxPrecision;
    use vortex::expr::stats::Stat;
    use vortex::file::FileStatistics;
    use vortex::layout::layouts::file_stats::AggregateStat;
    use vortex::layout::layouts::file_stats::AggregateStats;
    use vortex::scalar::Scalar;
    use vortex::scalar::ScalarValue as VxScalarValue;
    use vortex::session::VortexSession;

    use super::FileFacts;
    use super::cast_is_total_and_monotonic;
    use super::never_null_over_non_null_columns;
    use super::proven_true;
    use super::proven_true_by_listing;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("w", DataType::Int64, true),
        ]))
    }

    /// Footer statistics for two `Int64` columns: each `(min, max, nulls)`,
    /// with the bounds marked exact or not.
    fn stats(columns: [(i64, i64, u64, bool); 2]) -> FileStatistics {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let sets: Vec<StatsSet> = columns
            .iter()
            .map(|&(min, max, nulls, exact)| {
                let mut set = StatsSet::default();
                let bound = |value: i64| {
                    if exact {
                        VxPrecision::Exact(VxScalarValue::from(value))
                    } else {
                        VxPrecision::Inexact(VxScalarValue::from(value))
                    }
                };
                set.set(Stat::Min, bound(min));
                set.set(Stat::Max, bound(max));
                set.set(
                    Stat::NullCount,
                    VxPrecision::Exact(VxScalarValue::from(nulls)),
                );
                set
            })
            .collect();
        let aggregates: Vec<AggregateStats> = sets
            .iter()
            .map(|set| aggregate_stats(set, &dtype))
            .collect();
        FileStatistics::new(
            aggregates.into(),
            vec![dtype.clone(), dtype].into(),
            vec![
                FieldPath::from_name(FieldName::from("v")),
                FieldPath::from_name(FieldName::from("w")),
            ]
            .into(),
        )
    }

    /// The footer aggregates that record `set` for a column of `dtype`.
    fn aggregate_stats(set: &StatsSet, dtype: &DType) -> AggregateStats {
        AggregateStats::new(
            set.iter()
                .filter_map(|(stat, value)| {
                    let aggregate_fn = vortex::aggregates::stat_aggregate_fn(*stat)?;
                    let stat_dtype = stat.dtype(dtype)?;
                    let value = match value.clone() {
                        VxPrecision::Exact(value) => {
                            VxPrecision::Exact(Scalar::try_new(stat_dtype, Some(value)).ok()?)
                        }
                        VxPrecision::Inexact(value) => {
                            VxPrecision::Inexact(Scalar::try_new(stat_dtype, Some(value)).ok()?)
                        }
                        VxPrecision::Absent => return None,
                    };
                    Some(AggregateStat::from_value(aggregate_fn, value))
                })
                .collect(),
        )
    }

    fn proven(expr: &Expr, file_stats: &FileStatistics) -> bool {
        let schema = schema();
        let session = VortexSession::default();
        let conjunct: PhysicalExprRef = logical2physical(expr, &schema);
        let facts = FileFacts {
            schema: &schema,
            stats: file_stats,
            row_count: 1_000,
            session: &session,
        };
        proven_true(&[&conjunct], &facts) == vec![true]
    }

    /// `v` in `[10, 20]` and `w` in `[-5, 5]`, no NULLs, exact bounds.
    fn inside() -> FileStatistics {
        stats([(10, 20, 0, true), (-5, 5, 0, true)])
    }

    #[test]
    fn comparisons_the_bounds_decide_are_proven() {
        let file = inside();
        for (expr, expected) in [
            (col("v").gt(lit(9_i64)), true),
            (col("v").gt(lit(10_i64)), false),
            (col("v").gt_eq(lit(10_i64)), true),
            (col("v").gt_eq(lit(11_i64)), false),
            (col("v").lt(lit(21_i64)), true),
            (col("v").lt(lit(20_i64)), false),
            (col("v").lt_eq(lit(20_i64)), true),
            (col("v").lt_eq(lit(19_i64)), false),
            (col("v").not_eq(lit(9_i64)), true),
            (col("v").not_eq(lit(15_i64)), false),
            (col("v").eq(lit(15_i64)), false),
            (col("v").between(lit(10_i64), lit(20_i64)), true),
            (col("v").between(lit(11_i64), lit(20_i64)), false),
            (col("v").in_list(vec![lit(1_i64), lit(2_i64)], true), true),
            (col("v").in_list(vec![lit(1_i64), lit(12_i64)], true), false),
            (lit(9_i64).lt(col("v")), true),
            // Either side of an OR proves it; an AND needs both.
            (col("v").gt(lit(100_i64)).or(col("w").lt(lit(6_i64))), true),
            (col("v").gt(lit(100_i64)).or(col("w").lt(lit(5_i64))), false),
            (col("v").gt(lit(9_i64)).and(col("w").gt(lit(-6_i64))), true),
            (col("v").gt(lit(9_i64)).and(col("w").gt(lit(-5_i64))), false),
            (cast(col("v"), DataType::Float64).gt(lit(9.5_f64)), true),
            (cast(col("v"), DataType::Float64).gt(lit(10.5_f64)), false),
        ] {
            assert_eq!(proven(&expr, &file), expected, "{expr}");
        }
    }

    /// Listed statistics for the two columns: each `(min, max, nulls)`.
    type Listed = [(Precision<i64>, Precision<i64>, Precision<usize>); 2];

    fn listed(num_rows: Precision<usize>, columns: Listed) -> Statistics {
        let value = |value: Precision<i64>| value.map(|value| ScalarValue::Int64(Some(value)));
        Statistics {
            num_rows,
            total_byte_size: Precision::Absent,
            column_statistics: columns
                .into_iter()
                .map(|(min, max, nulls)| ColumnStatistics {
                    min_value: value(min),
                    max_value: value(max),
                    null_count: nulls,
                    ..ColumnStatistics::new_unknown()
                })
                .collect(),
        }
    }

    /// Listed statistics decide each file on its own: as the footer would where
    /// they keep what the proof reads, and not at all where they do not.
    #[test]
    fn listed_statistics_decide_a_file_only_when_they_are_complete() {
        use Precision::{Absent, Exact, Inexact};
        let w = (Exact(-5), Exact(5), Exact(0));
        let rows = Exact(1_000);
        let mut short = listed(rows, [(Exact(10), Exact(20), Exact(0)), w]);
        short.column_statistics.pop();
        let files = [
            // (statistics, whether `v > 9` holds for the whole file)
            (
                Some(listed(rows, [(Exact(10), Exact(20), Exact(0)), w])),
                Some(true),
            ),
            (
                Some(listed(rows, [(Exact(9), Exact(20), Exact(0)), w])),
                Some(false),
            ),
            // An inexact bound still encloses the values.
            (
                Some(listed(rows, [(Inexact(10), Inexact(20), Exact(0)), w])),
                Some(true),
            ),
            (
                Some(listed(rows, [(Inexact(9), Inexact(20), Exact(0)), w])),
                Some(false),
            ),
            // One NULL row makes the conjunct NULL there, whatever the bounds.
            (
                Some(listed(rows, [(Exact(10), Exact(20), Exact(1)), w])),
                Some(false),
            ),
            (
                Some(listed(rows, [(Absent, Absent, Exact(1_000)), w])),
                Some(false),
            ),
            // A count that is an estimate, or a missing bound, decides nothing.
            (
                Some(listed(rows, [(Exact(10), Exact(20), Inexact(0)), w])),
                None,
            ),
            (
                Some(listed(rows, [(Exact(10), Exact(20), Absent), w])),
                None,
            ),
            (Some(listed(rows, [(Absent, Exact(20), Exact(0)), w])), None),
            (Some(listed(rows, [(Exact(10), Absent, Exact(0)), w])), None),
            (
                Some(listed(
                    Inexact(1_000),
                    [(Exact(10), Exact(20), Exact(0)), w],
                )),
                None,
            ),
            // Statistics laid out as another schema, and none at all.
            (Some(short), None),
            (None, None),
        ];
        let schema = schema();
        let statistics: Vec<Option<&Statistics>> = files
            .iter()
            .map(|(statistics, _)| statistics.as_ref())
            .collect();
        let decide = |exprs: &[Expr]| {
            let conjuncts: Vec<PhysicalExprRef> = exprs
                .iter()
                .map(|expr| logical2physical(expr, &schema))
                .collect();
            proven_true_by_listing(&conjuncts, &schema, &statistics)
        };
        let above = col("v").gt(lit(9_i64));
        let expected: Vec<Option<bool>> = files.iter().map(|&(_, expected)| expected).collect();
        assert_eq!(decide(std::slice::from_ref(&above)), expected);

        // Beside a conjunct every complete file proves, the same files decide.
        let within = col("w").lt(lit(6_i64));
        assert_eq!(decide(&[above.clone(), within]), expected);
        // Beside one no complete file proves, each complete file is settled.
        let settled: Vec<Option<bool>> = files
            .iter()
            .map(|(statistics, _)| {
                statistics
                    .as_ref()
                    .is_some_and(|s| s.num_rows == rows && s.column_statistics.len() == 2)
                    .then_some(false)
            })
            .collect();
        assert_eq!(decide(&[above, col("w").lt(lit(5_i64))]), settled);

        // Forms the proof refuses are left to the footer, whose columns the
        // scan's expression adapter can rewrite them over.
        for refused in [
            datafusion::functions::math::expr_fn::abs(col("v")).gt(lit(9_i64)),
            cast(col("v"), DataType::Int8).gt(lit(9_i8)),
            col("v").gt(lit(ScalarValue::Int64(None))),
        ] {
            assert_eq!(decide(&[refused]), vec![None; files.len()]);
        }
    }

    /// The listed proof agrees with the footer's on every form and bound.
    #[test]
    fn listed_statistics_decide_as_the_footer_does() {
        use Precision::{Exact, Inexact};
        let schema = schema();
        for exact in [true, false] {
            for nulls in [0_u64, 3] {
                let columns = [(10, 20, nulls, exact), (-5, 5, 0, true)];
                let footer = stats(columns);
                let listed = listed(
                    Exact(1_000),
                    columns.map(|(min, max, nulls, exact)| {
                        let bound = |value| if exact { Exact(value) } else { Inexact(value) };
                        (
                            bound(min),
                            bound(max),
                            Exact(usize::try_from(nulls).expect("a small count")),
                        )
                    }),
                );
                for at in -7_i64..=22 {
                    for column in ["v", "w"] {
                        for expr in [
                            col(column).gt(lit(at)),
                            col(column).gt_eq(lit(at)),
                            col(column).lt(lit(at)),
                            col(column).lt_eq(lit(at)),
                            col(column).eq(lit(at)),
                            col(column).not_eq(lit(at)),
                            col("v").gt(lit(at)).or(col("w").lt(lit(at))),
                            col("v").gt(lit(at)).and(col("w").lt(lit(at))),
                            col(column).in_list(vec![lit(at), lit(at + 1)], true),
                            cast(col(column), DataType::Float64).gt_eq(lit(9.5_f64)),
                        ] {
                            let conjunct = logical2physical(&expr, &schema);
                            assert_eq!(
                                proven_true_by_listing(&[conjunct], &schema, &[Some(&listed)]),
                                vec![Some(proven(&expr, &footer))],
                                "{expr} with {nulls} NULLs, exact bounds: {exact}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_column_with_a_null_proves_nothing() {
        // `v > 9` holds for every non-NULL `v`, but is NULL on the NULL row.
        let file = stats([(10, 20, 1, true), (-5, 5, 0, true)]);
        assert!(!proven(&col("v").gt(lit(9_i64)), &file));
        // NULLs in a column the conjunct does not read do not matter.
        assert!(proven(&col("w").lt(lit(6_i64)), &file));
        // An OR is NULL when one side is NULL and the other FALSE.
        assert!(!proven(
            &col("w").lt(lit(6_i64)).or(col("v").gt(lit(9_i64))),
            &file
        ));
    }

    /// Inexact bounds enclose the values, so they prove what every value
    /// between them satisfies and nothing a value at a bound could break.
    #[test]
    fn inexact_bounds_prove_what_they_enclose() {
        let file = stats([(10, 20, 0, false), (-5, 5, 0, true)]);
        for (expr, expected) in [
            (col("v").gt(lit(9_i64)), true),
            (col("v").lt(lit(21_i64)), true),
            (col("v").not_eq(lit(25_i64)), true),
            (col("v").gt(lit(10_i64)), false),
            (col("v").lt(lit(20_i64)), false),
            (col("v").eq(lit(15_i64)), false),
        ] {
            assert_eq!(proven(&expr, &file), expected, "{expr}");
        }
    }

    #[test]
    fn forms_that_can_be_null_or_fail_are_not_proven() {
        let file = inside();
        for expr in [
            // NULL in the list makes `v NOT IN (...)` NULL for any `v` not in it.
            col("v").in_list(vec![lit(1_i64), lit(ScalarValue::Int64(None))], true),
            // Arithmetic can overflow.
            (col("v") + lit(1_i64)).gt(lit(10_i64)),
            // A narrowing cast can fail.
            cast(col("v"), DataType::Int8).gt(lit(9_i8)),
            // `abs` is a function call.
            datafusion::functions::math::expr_fn::abs(col("v")).gt(lit(9_i64)),
        ] {
            assert!(!proven(&expr, &file), "{expr}");
        }
    }

    #[test]
    #[expect(
        clippy::similar_names,
        reason = "the dictionary types are named by their key types, which differ by a letter"
    )]
    fn accepted_casts_are_total_and_keep_order() {
        let ns_utc = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let us_utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let ns_ny = DataType::Timestamp(TimeUnit::Nanosecond, Some("America/New_York".into()));
        let ns = DataType::Timestamp(TimeUnit::Nanosecond, None);
        let s = DataType::Timestamp(TimeUnit::Second, None);
        let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let dict_of =
            |key: DataType, values: DataType| DataType::Dictionary(Box::new(key), Box::new(values));
        let dict_i8 = dict_of(DataType::Int8, DataType::Utf8);
        let dict_u8 = dict_of(DataType::UInt8, DataType::Utf8);
        let dict_u32 = dict_of(DataType::UInt32, DataType::Utf8);
        let dict_i64 = dict_of(DataType::Int64, DataType::Utf8);
        let dict_i32_view = dict_of(DataType::Int32, DataType::Utf8View);
        let dict_i16_ints = dict_of(DataType::Int16, DataType::Int16);
        let dict_u16_ints = dict_of(DataType::UInt16, DataType::Int16);
        // Into a dictionary: only where its keys index every distinct value a
        // batch of the input can hold, which is at most the rows of the file
        // it is read from.
        let file_rows: u64 = 1 << 20;
        for (from, to, rows, expected) in [
            (&DataType::Utf8, &dict, file_rows, true),
            (&DataType::Utf8View, &dict, file_rows, true),
            (&DataType::LargeUtf8, &dict, file_rows, true),
            (&DataType::Utf8, &dict_u32, file_rows, true),
            (&DataType::Utf8, &dict_i32_view, file_rows, true),
            (&DataType::Utf8, &dict_i8, file_rows, false),
            (&DataType::Utf8, &dict_u8, file_rows, false),
            (&DataType::Utf8, &dict_i8, 128, true),
            (&DataType::Utf8, &dict_i8, 129, false),
            (&DataType::Utf8, &dict_u32, 1 << 32, true),
            (&DataType::Utf8, &dict_u32, (1 << 32) + 1, false),
            (&DataType::Utf8View, &dict_i64, u64::MAX, false),
            (&DataType::Utf8View, &dict_i64, 1 << 63, true),
            (&dict, &dict_i8, file_rows, false),
            (&dict, &dict_u32, file_rows, true),
            (&dict_i8, &dict_u8, file_rows, true),
            (&dict_u8, &dict_i8, file_rows, false),
            (
                &DataType::Boolean,
                &dict_of(DataType::Int8, DataType::Boolean),
                file_rows,
                true,
            ),
            (&DataType::Int16, &dict_i16_ints, file_rows, false),
            (&DataType::Int16, &dict_i16_ints, 1 << 15, true),
            (&DataType::Int16, &dict_u16_ints, file_rows, true),
        ] {
            assert_eq!(
                cast_is_total_and_monotonic(from, to, rows),
                expected,
                "{from} -> {to} over {rows} rows"
            );
        }
        for (from, to, expected) in [
            (&ns_utc, &us_utc, true),
            (&us_utc, &ns_utc, false),
            (&ns_utc, &ns_ny, true),
            (&ns, &ns_utc, false),
            (&ns_utc, &ns, false),
            (&ns, &s, true),
            (&dict, &DataType::Utf8, true),
            (&DataType::Utf8, &DataType::Utf8View, true),
            (&DataType::Int32, &DataType::Int64, true),
            (&DataType::Int64, &DataType::Int32, false),
            (&DataType::Int64, &DataType::UInt64, false),
            (&DataType::Int64, &DataType::Boolean, false),
            (&DataType::Utf8, &DataType::Int64, false),
            (&DataType::Float64, &DataType::Int64, false),
            (&DataType::Date32, &DataType::Date64, true),
            (&DataType::Date32, &ns, false),
        ] {
            assert_eq!(
                cast_is_total_and_monotonic(from, to, file_rows),
                expected,
                "{from} -> {to}"
            );
        }
    }

    #[test]
    fn the_null_free_forms_are_the_listed_ones() {
        let schema = schema();
        let accepted = |expr: &Expr| {
            never_null_over_non_null_columns(&logical2physical(expr, &schema), &schema, 1_000)
        };
        assert!(accepted(
            &col("v").gt(lit(1_i64)).and(col("w").is_not_null())
        ));
        assert!(accepted(&col("v").in_list(vec![lit(1_i64)], false)));
        assert!(!accepted(&col("v").gt(lit(ScalarValue::Int64(None)))));
        assert!(!accepted(
            &datafusion::logical_expr::try_cast(col("v"), DataType::Int32).gt(lit(1_i32))
        ));
    }
}
