/*
Copyright 2025-2026 The Spice.ai OSS Authors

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

//! Deletion sink for Cayenne tables.
//!
//! This module provides `CayenneDeletionSink`, which handles the process of marking
//! rows as deleted by writing deletion vectors to storage.
//!
//! # Deletion Strategies
//!
//! The sink supports three deletion strategies based on table configuration:
//!
//! - **Position-based**: For tables WITHOUT a primary key.
//!   Scans the table to find matching rows and records their file-local positions.
//!   Creates per-file deletion vectors that map to `RoaringBitmap` for efficient
//!   exclusion during Vortex scans.
//!
//! - **Int64 PK-based**: For tables with a single-column Int64 primary key.
//!   Optimized path that extracts PK values directly without `RowConverter` overhead.
//!   The deleted PKs (at the write's `delete_sequence`) are folded into the published
//!   [`super::super::deletion_index::DeletionIndex`] via `extend_max_deletes`.
//!
//! - **Key-based**: For tables with composite or non-integer primary keys.
//!   Uses Arrow's `RowConverter` to create deterministic byte keys, which are folded
//!   into the published [`super::super::deletion_index::KeyDeletionIndex`] via
//!   `extend_max_deletes`.
//!
//! # Workflow
//!
//! 1. Receive deletion request with filter expressions
//! 2. Scan table (and protected snapshots) to find matching rows
//! 3. Extract identifiers (positions or keys) based on deletion strategy
//! 4. Write deletion vectors to storage via `DeletionVectorWriter`
//! 5. Register delete files in catalog
//! 6. Update in-memory caches for immediate query consistency

use super::super::Error;
use super::super::deletion_index::{DeletionIndex, KeyDeletionIndex};
use super::super::deletion_strategy::{
    Int64PkDeletionSnapshot, PkDeletionStrategyWithCache, PositionDeletionVector,
    RowConverterDeletionSnapshot,
};
use super::super::file_pruning::{FooterStatistics, UnmatchedFiles};
use super::super::memory_account::CayenneMemoryAccount;
use super::super::on_conflict::{PkDeletionSnapshot, pk_deletion_snapshot_for_strategy};
use super::super::pk_validation::null_primary_key_message;
use super::super::table::DeletionRequestSource;
use super::super::utils::{bytes_key, convert_to_u64_box, i64_key};
use super::filter_exec::{InsertRecordHandling, is_pk_visible_i64, is_pk_visible_row_key};
use super::vector_io::DeletionVectorWriteResult;
use super::vector_io::{
    DeletionIdentifier, DeletionVectorWriteSpec, DeletionVectorWriter,
    cleanup_uncommitted_delete_paths,
};
use crate::catalog::MetadataCatalog;
use crate::dataset_storage::DatasetStorage;
use crate::metadata::{DeleteFile, TableMetadata};
use arc_swap::ArcSwap;
use arrow::array::{Array, ArrayRef};
use arrow_schema::SchemaRef;
use std::collections::HashMap;

use crate::row_converter::RowConverter;
use async_trait::async_trait;
use data_components::delete::DeletionSink;
use datafusion::catalog::Session;
use datafusion::datasource::listing::{ListingTable, ListingTableUrl};
use datafusion::execution::TaskContext;
use datafusion::execution::context::SessionContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execute_stream;
use datafusion_catalog::TableProvider;
use datafusion_common::DFSchema;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::utils::project_schema;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{PartitionedFile, TableSchema};
use datafusion_expr::Expr;
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_physical_expr::{PhysicalExpr, create_physical_expr};
use futures::StreamExt;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::Mutex as TokioMutex;

// Position-based deletion methods implemented in sink/position_based.rs
mod position_based;

// File-based deletion for time-based retention (deletes entire expired files)
pub(crate) mod file_based;

mod pk_filter_extract;
use pk_filter_extract::ExtractedPkDeletes;

const PK_DELETE_FLUSH_BATCH_SIZE: usize = 50_000;

/// How many of the keys a delete stages a scan shows.
///
/// A scan of a table with a primary key shows one row of a key, so a key
/// counts once, when any live matched row of it passes the delete's shown
/// filter, however many rows of the key the delete's scan returns and in
/// whatever order. The scan returns a row twice where a rewrite commits
/// between the capture of the protected snapshots and the capture of the main
/// listing. Two live rows of one key with different times would count by
/// either; a rewrite copies a row unchanged.
///
/// It holds the keys shown in the chunk being staged, which is staged once
/// it reaches [`PK_DELETE_FLUSH_BATCH_SIZE`] keys, and the staged keys no row
/// has shown.
struct ShownKeys<K> {
    in_chunk: HashSet<K>,
    hidden: HashSet<K>,
    count: usize,
}

impl<K: Eq + std::hash::Hash + Clone> ShownKeys<K> {
    fn new() -> Self {
        Self {
            in_chunk: HashSet::new(),
            hidden: HashSet::new(),
            count: 0,
        }
    }

    /// A live matched row of `key`, a key of the chunk being staged, passes
    /// the shown filter.
    fn shows(&mut self, key: K) {
        self.in_chunk.insert(key);
    }

    /// Adds `key`, a key of the chunk being staged, to `staged`, the keys the
    /// delete removes.
    fn stage(&mut self, key: K, staged: &mut HashSet<K>) {
        let shown = self.in_chunk.contains(&key);
        if staged.contains(&key) {
            if shown && self.hidden.remove(&key) {
                self.count += 1;
            }
            return;
        }
        if shown {
            self.count += 1;
        } else {
            self.hidden.insert(key.clone());
        }
        staged.insert(key);
    }

    /// Every key of the chunk is staged.
    fn end_chunk(&mut self) {
        self.in_chunk.clear();
    }
}

enum StagedPkDelete {
    Int64 {
        delete_files: Vec<DeleteFile>,
        /// This delete's primary keys, de-duplicated across chunks. Published by
        /// merging (compare-and-swap) onto the live snapshot at commit.
        new_pks: HashSet<i64>,
        /// The count of the keys a scan shows, for a delete with a shown filter.
        shown: Option<ShownKeys<i64>>,
        /// The single delete sequence shared by every chunk of this delete.
        delete_sequence: Option<i64>,
        /// The table's storage, which uncommitted vector files are removed through.
        storage: Option<Arc<DatasetStorage>>,
    },
    RowKeys {
        delete_files: Vec<DeleteFile>,
        new_keys: HashSet<Box<[u8]>>,
        shown: Option<ShownKeys<Box<[u8]>>>,
        delete_sequence: Option<i64>,
        storage: Option<Arc<DatasetStorage>>,
    },
}

impl Drop for StagedPkDelete {
    fn drop(&mut self) {
        let (delete_files, storage) = match self {
            Self::Int64 {
                delete_files,
                storage,
                ..
            }
            | Self::RowKeys {
                delete_files,
                storage,
                ..
            } => (std::mem::take(delete_files), storage.take()),
        };
        if delete_files.is_empty() {
            return;
        }
        let paths = delete_files
            .into_iter()
            .map(|file| std::path::PathBuf::from(file.path))
            .collect::<Vec<_>>();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                cleanup_uncommitted_delete_paths(&paths, storage.as_deref()).await;
            });
        } else {
            cleanup_uncommitted_delete_paths_blocking(paths);
        }
    }
}

/// Bump `scan_input_version` so [`crate::ScanViewReuse::UntilInvalidated`] recaptures.
fn bump_scan_input_version(version: Option<&AtomicU64>) {
    if let Some(version) = version {
        version.fetch_add(1, Ordering::Release);
    }
}

/// The rows a delete removed.
///
/// A delete by key counts `removed` in keys and `shown` in rows. The two are
/// one count while a table holds one live row for a key. On a table that
/// holds two, `shown` can pass `removed`, so neither is taken from the other.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DeletedRows {
    /// Every stored row the delete removed.
    pub(crate) removed: u64,
    /// The rows of `removed` the delete's shown filter is TRUE for
    /// ([`CayenneDeletionSink::with_shown_filter`]); all of them when the
    /// delete has no such filter.
    pub(crate) shown: u64,
}

impl DeletedRows {
    /// The rows of both, or `None` when a count overflows.
    pub(crate) fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            removed: self.removed.checked_add(other.removed)?,
            shown: self.shown.checked_add(other.shown)?,
        })
    }
}

/// The warning of a `DELETE` statement on `table` whose count cannot be taken
/// by the filter of the table's retention period: what failed, what it means
/// for the count the statement reports, that the rows are deleted, where to
/// report it, and the cause.
pub(crate) fn uncounted_retention_filter_warning(
    table: &str,
    cause: &dyn std::fmt::Display,
) -> String {
    format!(
        "Failed to evaluate the `retention_period` filter of table '{table}' (Cayenne), so the number of rows this DELETE reports includes rows that queries no longer return. Every row the DELETE matches is deleted. This is a bug; report it at https://github.com/spiceai/spiceai/issues. Cause: {cause}"
    )
}

/// A `DELETE` statement's shown filter: the filter scans keep rows by, by
/// which the statement counts the rows it removes, with what the statement
/// met where a part of it could not count by it.
///
/// A statement removes rows from more than one place (data files, inline
/// rows, the in-memory tier), and each plans the filter for the rows it
/// reads. A part that asks the filter of rows it fails on, and finds that it
/// fails with no row to ask too, counts each of those rows and says so here
/// ([`rows_asked_in_halves`]). The statement logs [`Self::uncounted_warning`]
/// once, whichever parts said so.
#[derive(Debug, Clone)]
pub(crate) struct StatementShownFilter {
    filter: Expr,
    /// The failure of the filter with no row to ask, as a part of the
    /// statement first met it.
    uncounted: Arc<OnceLock<String>>,
}

impl StatementShownFilter {
    pub(crate) fn new(filter: Expr) -> Self {
        Self {
            filter,
            uncounted: Arc::default(),
        }
    }

    pub(crate) fn filter(&self) -> &Expr {
        &self.filter
    }

    /// The same statement's filter written as `filter`, for a part that plans
    /// it in another form.
    fn written_as(&self, filter: Expr) -> Self {
        Self {
            filter,
            uncounted: Arc::clone(&self.uncounted),
        }
    }

    /// The warning the statement on `table` logs, once: `None` when every
    /// part of it counted by the filter.
    pub(crate) fn uncounted_warning(&self, table: &str) -> Option<String> {
        self.uncounted
            .get()
            .map(|cause| uncounted_retention_filter_warning(table, cause))
    }
}

/// The shown filter of one table's `DELETE` statements that last answered
/// with no row to ask ([`ShownFilter::answers_for_no_row`]): the stored schema
/// it was written for, and its shape ([`ShownFilterShape`]).
///
/// A statement writes its filter for its own time, so the filters of two
/// statements on one stored schema differ in the cutoff the time column is
/// compared with and in nothing else. Planning a filter and asking it of no
/// row finds one thing, whether it fails whatever the rows are, and the value
/// of a cutoff is no part of that ([`without_cutoff_values`]). So a statement
/// whose filter has the remembered shape, for the remembered schema, has its
/// answer without planning and asking again. Asking is not free: it evaluates
/// every function of the filter, and one that takes a pattern compiles it.
///
/// Only a filter that answered is remembered: one that fails is planned and
/// asked at every statement, and each statement has its warning. A filter for
/// another stored schema forgets the remembered one before it is asked. Each
/// table has its own, shared by the clones of its provider. Two statements at
/// one time may both plan and ask; neither waits for the other, and the lock
/// is held for a comparison alone.
///
/// A part of a delete whose filter fails on rows still asks it of no row
/// itself ([`ShownFilter::counts`]), whatever is remembered here.
#[derive(Debug, Default)]
pub(crate) struct AnsweredForNoRow {
    answered: parking_lot::Mutex<Option<ShownFilterShape>>,
}

impl AnsweredForNoRow {
    /// Whether a filter of `shape` answered with no row to ask. A shape for
    /// another stored schema than the remembered one forgets it.
    pub(crate) fn holds(&self, shape: &ShownFilterShape) -> bool {
        let mut answered = self.answered.lock();
        let Some(known) = answered.as_ref() else {
            return false;
        };
        if !Arc::ptr_eq(&known.schema, &shape.schema) && known.schema != shape.schema {
            *answered = None;
            return false;
        }
        known.cutoffs == shape.cutoffs && known.filter == shape.filter
    }

    /// Remembers that a filter of `shape` answered with no row to ask.
    pub(crate) fn remember(&self, shape: ShownFilterShape) {
        *self.answered.lock() = Some(shape);
    }
}

/// A shown filter as [`AnsweredForNoRow`] compares it with another: two
/// filters of one shape, for one stored schema, give one answer when they are
/// planned and asked of no row.
#[derive(Debug)]
pub(crate) struct ShownFilterShape {
    /// The stored schema the filter was written for.
    schema: SchemaRef,
    /// The filter with the table's types, and each cutoff's value left out
    /// ([`without_cutoff_values`]).
    filter: Expr,
    /// How many cutoffs were left out: a filter that itself compares the
    /// time column with a NULL holds one fewer.
    cutoffs: usize,
}

impl ShownFilterShape {
    /// The shape of `filter`, written for the stored `schema`, whose time
    /// column is `time_column`. `None` when the filter cannot be given the
    /// types of `schema`: such a filter is planned and asked.
    pub(crate) fn of(schema: &SchemaRef, time_column: &str, filter: &Expr) -> Option<Self> {
        let types = DFSchema::try_from(Arc::clone(schema)).ok()?;
        // As a delete coerces the filter before it plans it, so a cutoff here
        // is a literal the planned comparison reads as it is written.
        let coerced = filter
            .clone()
            .rewrite(&mut TypeCoercionRewriter::new(&types))
            .ok()?
            .data;
        let (filter, cutoffs) = without_cutoff_values(coerced, &types, time_column)?;
        Some(Self {
            schema: Arc::clone(schema),
            filter,
            cutoffs,
        })
    }
}

/// `filter`, which has the types of `schema`, with the value of each cutoff
/// left out, and how many there were. `None` when a NULL of a cutoff's type
/// cannot be written.
///
/// A cutoff is a literal that a comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`)
/// reads beside `time_column` in a form the filter of a period reads it in
/// ([`is_the_time_column_as_a_period_reads_it`]), where the literal is not
/// NULL, is a timestamp, a date, an integer, a float or a text, and has
/// exactly the type of that operand. Each becomes the NULL of its type. Every
/// other node stays as it is written: the pattern a function takes, a literal
/// beside another column, a literal beside the time column in any other form,
/// a literal of another type than the operand it is compared with, a literal
/// under a cast or a function.
///
/// Two filters that differ in their cutoffs alone, planned for one schema and
/// asked of no row ([`ShownFilter::plan`], [`ShownFilter::answers_for_no_row`]),
/// give one answer, because nothing there reads the value of a cutoff:
/// - Planning reads the type of a literal, never its value. Type coercion
///   puts a cast around a literal whose type is not the other operand's, and
///   a cutoff has that type, so the planned comparison holds the literal as
///   it is written.
/// - With no row, the operand beside a cutoff is an array of no value: each
///   form it can have is one value for each row. The comparison makes a
///   one-value array of the literal, which fails for no value of these types,
///   and compares no row with it. Its answer is an array of no value for
///   every cutoff, so what an `AND` or an `OR` asks after it does not depend
///   on the cutoff either.
/// - [`counted_where_a_cast_fails`] rewrites casts by their types and reads
///   no literal.
///
/// A literal that a cast, a function or another operator reads can fail by
/// its value with no row to ask (`CAST('not-a-date' AS TIMESTAMP)`), so it
/// stays in the shape with its value, and a filter that holds another value
/// there has another shape. So does a literal beside an operand that reads
/// the time column and is one value for the whole batch (`arrow_typeof(t)`):
/// the comparison of two such values has an answer with no row to ask, which
/// decides what else of the filter is asked.
fn without_cutoff_values(
    filter: Expr,
    schema: &DFSchema,
    time_column: &str,
) -> Option<(Expr, usize)> {
    use arrow_schema::DataType;
    use datafusion_common::ScalarValue;
    use datafusion_common::tree_node::Transformed;
    use datafusion_expr::{BinaryExpr, ExprSchemable, Operator};

    // The type of `literal` when it is a cutoff that `operand` is compared with.
    let cutoff_type = |literal: &Expr, operand: &Expr| -> Option<DataType> {
        let Expr::Literal(value, None) = literal else {
            return None;
        };
        let data_type = value.data_type();
        let fails_for_no_value = matches!(
            data_type,
            DataType::Timestamp(_, _)
                | DataType::Date32
                | DataType::Date64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        );
        let is_cutoff = fails_for_no_value
            && !value.is_null()
            && is_the_time_column_as_a_period_reads_it(operand, time_column)
            && operand.get_type(schema).is_ok_and(|read| read == data_type);
        is_cutoff.then_some(data_type)
    };
    let null_of = |data_type: &DataType| {
        ScalarValue::try_from(data_type).map(|null| Box::new(Expr::Literal(null, None)))
    };
    let mut cutoffs = 0_usize;
    let shape = filter
        .transform_down(|expr| {
            let (left, op, right) = match expr {
                Expr::BinaryExpr(BinaryExpr { left, op, right })
                    if matches!(
                        op,
                        Operator::Eq
                            | Operator::NotEq
                            | Operator::Lt
                            | Operator::LtEq
                            | Operator::Gt
                            | Operator::GtEq
                    ) =>
                {
                    (left, op, right)
                }
                other => return Ok(Transformed::no(other)),
            };
            let (left, right, found) =
                if let Some(data_type) = cutoff_type(right.as_ref(), left.as_ref()) {
                    (left, null_of(&data_type)?, true)
                } else if let Some(data_type) = cutoff_type(left.as_ref(), right.as_ref()) {
                    (null_of(&data_type)?, right, true)
                } else {
                    (left, right, false)
                };
            let compared = Expr::BinaryExpr(BinaryExpr { left, op, right });
            Ok(if found {
                cutoffs += 1;
                Transformed::yes(compared)
            } else {
                Transformed::no(compared)
            })
        })
        .ok()?
        .data;
    Some((shape, cutoffs))
}

/// Whether `operand` is the time column `time_column` in a form the filter of
/// a retention period reads it in beside a cutoff. Those the writers of such a
/// filter build (`util::timestamp_filter`) are:
/// - the column itself: an epoch number, a date, and the text bound of an
///   ISO 8601 text (`unix_comparison`, `date_comparison`,
///   `iso8601_text_superset`);
/// - a `CAST` or a `TRY_CAST` of such an operand: a timestamp read in
///   nanoseconds, and the instant an ISO 8601 text names
///   (`instant_comparison`, `convert_timestamp_expr`,
///   `iso8601_instant_comparison`);
/// - `DataFusion`'s `regexp_replace` of such an operand, whose other arguments
///   are literals: the rewrite of a compact ISO 8601 text to the spelling a
///   cast reads (`iso8601_extended_spelling`). The function is known by its
///   implementation, the one object every call of
///   `datafusion::functions::regex::regexp_replace()` shares and the writer
///   puts in the filter, and never by its name: a function registered under
///   that name has another implementation, and can be one value for the
///   whole batch.
///
/// Each of these is one value for each row, so with no row to ask it is an
/// array of no value. No other form is taken for one of them, whatever it
/// reads: an operand can read the column and still be one value for the whole
/// batch (`arrow_typeof(t)`).
fn is_the_time_column_as_a_period_reads_it(operand: &Expr, time_column: &str) -> bool {
    use datafusion_expr::{Cast, TryCast};

    match operand {
        Expr::Column(column) => column.name == time_column,
        Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) => {
            is_the_time_column_as_a_period_reads_it(expr, time_column)
        }
        Expr::ScalarFunction(function)
            if Arc::ptr_eq(
                function.func.inner(),
                datafusion::functions::regex::regexp_replace().inner(),
            ) =>
        {
            let mut arguments = function.args.iter();
            arguments
                .next()
                .is_some_and(|text| is_the_time_column_as_a_period_reads_it(text, time_column))
                && arguments.all(|argument| matches!(argument, Expr::Literal(..)))
        }
        _ => false,
    }
}

/// A delete's shown filter ([`CayenneDeletionSink::with_shown_filter`]),
/// planned to be asked of the rows a scan of the delete returns.
pub(super) struct ShownRows {
    filter: ShownFilter,
    /// How often this delete has asked the filter, and of how many rows.
    evaluations: AtomicU64,
    rows: AtomicU64,
}

/// How often one delete asked its shown filter, and of how many rows in all.
/// It asks the filter of the rows it matched, many at a time, and of no other.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ShownFilterAsks {
    pub(crate) evaluations: u64,
    pub(crate) rows: u64,
}

impl ShownRows {
    /// `shown`, already coerced to the table's types, planned against
    /// `schema`, the columns a scan returns; `None` for no filter.
    fn plan(
        shown: Option<&StatementShownFilter>,
        schema: &SchemaRef,
    ) -> super::super::Result<Option<Self>> {
        let Some(shown) = shown else {
            return Ok(None);
        };
        let types = DFSchema::try_from(Arc::clone(schema))?;
        let filter = ShownFilter::plan(shown, &types, |filter| {
            CayenneDeletionSink::build_physical_filters(std::slice::from_ref(filter), schema)
                .map(|mut planned| planned.pop())
        })?;
        Ok(filter.map(|filter| Self {
            filter,
            evaluations: AtomicU64::new(0),
            rows: AtomicU64::new(0),
        }))
    }

    /// How often the delete has asked the filter so far.
    fn asks(&self) -> ShownFilterAsks {
        ShownFilterAsks {
            evaluations: self.evaluations.load(Ordering::Relaxed),
            rows: self.rows.load(Ordering::Relaxed),
        }
    }

    /// For each row of `batch`, whether the delete counts it as shown
    /// ([`ShownFilter::counts`]).
    fn of(&self, batch: &arrow::record_batch::RecordBatch) -> arrow::array::BooleanArray {
        self.rows
            .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
        self.filter.counts(batch, &self.evaluations)
    }
}

/// The filter scans keep rows by, planned for a delete to count the rows it
/// removes that a scan showed.
///
/// The filter only counts. It decides no row a delete removes and fails no
/// delete. A filter that fails with no row to ask has no count for a row: it
/// is asked of no row as it is planned, the delete counts every row it
/// removes when that fails, and the statement is told
/// ([`StatementShownFilter::uncounted_warning`]).
///
/// A time that cannot be read fails it, and such a row is not known to
/// be hidden, as a row with no time is not. So a row counts when the filter is
/// TRUE for it, when the filter has no answer for it because a cast cannot
/// read a value of the row, and when the filter fails on it otherwise. A row
/// the filter answers FALSE for does not count, whatever a cast cannot read,
/// nor does a row it answers NULL for with every value read, as a scan's
/// filter drops it.
///
/// It is built for the filter of a retention period: one cast, the time
/// column's, read by comparisons under `AND` and `OR`. For a filter whose
/// casts are all read through comparisons, `AND`, `OR` and `NOT` it never
/// counts fewer rows than some reading of the unreadable values shows. With
/// casts on two columns it can count a row that no reading shows (a row with
/// no time beside another column's unreadable value). A filter that reads a
/// cast any other way is asked itself, row by row where it fails
/// ([`every_cast_is_read_through_comparisons`]), and so is a filter with a
/// cast whose `TRY_CAST` is not known to be NULL where the cast fails
/// ([`try_cast_is_null_where_it_fails`]). A cast from one text type to another
/// parses nothing and is no cast in any of this.
pub(crate) struct ShownFilter {
    filter: Arc<dyn PhysicalExpr>,
    /// For a filter with casts, [`counted_where_a_cast_fails`] of it.
    where_a_cast_fails: Option<Arc<dyn PhysicalExpr>>,
    /// Where the statement keeps the failure of its filter with no row to
    /// ask ([`StatementShownFilter`]).
    uncounted: Arc<OnceLock<String>>,
    /// Whether the filter was asked of no row after it failed on rows.
    asked_of_no_row: AtomicBool,
}

impl ShownFilter {
    /// `shown` as `plan` plans an expression against the rows the filter is
    /// asked of, whose columns are those of `schema`; `None` when `plan`
    /// plans it to nothing.
    pub(crate) fn plan<E>(
        shown: &StatementShownFilter,
        schema: &DFSchema,
        plan: impl Fn(&Expr) -> Result<Option<Arc<dyn PhysicalExpr>>, E>,
    ) -> Result<Option<Self>, E> {
        let Some(planned) = plan(&shown.filter)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            filter: planned,
            where_a_cast_fails: counted_where_a_cast_fails(&shown.filter, schema)
                .and_then(|counted| plan(&counted).ok().flatten()),
            uncounted: Arc::clone(&shown.uncounted),
            asked_of_no_row: AtomicBool::new(false),
        }))
    }

    /// Asks the filter, in each form a delete asks it, of no row of `schema`,
    /// the columns it was planned against.
    ///
    /// # Errors
    ///
    /// The failure of a filter that fails then: it fails whatever the rows
    /// are, and no row's value is the cause.
    pub(crate) fn answers_for_no_row(&self, schema: &SchemaRef) -> datafusion_common::Result<()> {
        let no_row = arrow::record_batch::RecordBatch::new_empty(Arc::clone(schema));
        for form in self.expressions() {
            shown_filter_answers(form, &no_row)?;
        }
        Ok(())
    }

    /// The expressions the filter is asked as.
    pub(crate) fn expressions(&self) -> impl Iterator<Item = &Arc<dyn PhysicalExpr>> {
        std::iter::once(&self.filter).chain(&self.where_a_cast_fails)
    }

    /// For each row of `rows`, whether the delete counts it. `evaluations`
    /// counts each asking.
    ///
    /// The filter is asked as a scan asks it. A failure names no row, so a
    /// filter that fails is asked once more, in the form whose casts answer
    /// NULL where they fail ([`counted_where_a_cast_fails`]). A failure of
    /// that form is no cast's, and it is asked of each half of the rows
    /// ([`rows_asked_in_halves`]). A row's answer is the same on each path,
    /// so it does not depend on the rows beside it.
    ///
    /// A filter with no such form (it has no cast, reads a cast through
    /// something other than a comparison, or has a cast whose `TRY_CAST` is
    /// not known to be NULL where it fails) is asked itself, of halves of the
    /// rows: a row it fails on alone counts.
    pub(crate) fn counts(
        &self,
        rows: &arrow::record_batch::RecordBatch,
        evaluations: &AtomicU64,
    ) -> arrow::array::BooleanArray {
        let Some(where_a_cast_fails) = &self.where_a_cast_fails else {
            return self.asked_in_halves(&self.filter, rows, evaluations);
        };
        evaluations.fetch_add(1, Ordering::Relaxed);
        let error = match shown_filter_answers(&self.filter, rows) {
            Ok(answers) => return answers,
            Err(error) => error,
        };
        tracing::debug!(
            "A delete counts as shown the rows the filter scans keep rows by cannot answer for: {error}"
        );
        self.tells_the_statement_of_a_failure_with_no_row(&self.filter, rows);
        self.asked_in_halves(where_a_cast_fails, rows, evaluations)
    }

    /// [`rows_asked_in_halves`] of `form`, a form of this filter. Its failure
    /// with no row to ask is told to the statement.
    fn asked_in_halves(
        &self,
        form: &Arc<dyn PhysicalExpr>,
        rows: &arrow::record_batch::RecordBatch,
        evaluations: &AtomicU64,
    ) -> arrow::array::BooleanArray {
        let asked = rows_asked_in_halves(form, rows, evaluations);
        if let Some(cause) = asked.failure_with_no_row {
            self.asked_of_no_row.store(true, Ordering::Relaxed);
            self.uncounted.get_or_init(|| cause.to_string());
        } else if asked.failed {
            self.tells_the_statement_of_a_failure_with_no_row(form, rows);
        }
        asked.shown
    }

    /// Tells the statement when `form`, a form of this filter that failed on
    /// `rows`, fails with no row to ask too: it fails whatever the rows are,
    /// and each row it is asked of counts.
    ///
    /// It is asked of no row once for each plan of the filter. That is no
    /// asking of rows, and no count of the askings has it.
    fn tells_the_statement_of_a_failure_with_no_row(
        &self,
        form: &Arc<dyn PhysicalExpr>,
        rows: &arrow::record_batch::RecordBatch,
    ) {
        if self.asked_of_no_row.swap(true, Ordering::Relaxed) {
            return;
        }
        if let Err(cause) = shown_filter_answers(form, &rows.slice(0, 0)) {
            self.uncounted.get_or_init(|| cause.to_string());
        }
    }
}

/// For a `filter` with casts, an expression that fails on no cast and is TRUE
/// for the rows a delete counts ([`ShownFilter`]). `None` for a filter with no
/// cast, for one that reads a cast through anything but comparisons
/// ([`every_cast_is_read_through_comparisons`]), and for one with a cast whose
/// `TRY_CAST` is not known to be NULL where it fails
/// ([`try_cast_is_null_where_it_fails`]).
///
/// Each cast answers NULL where it fails. A row counts when the filter is then
/// TRUE, or is NULL beside a cast that failed on the row. Where the filter is
/// then FALSE its answer does not rest on the value the cast could not read
/// (`FALSE AND ...`), and it stands. A filter that fails with its casts
/// evaluated agrees with this form wherever it does not fail: a comparison a
/// scan skips never changes an answer.
///
/// A cast from one text type to another ([`reads_text_as_text`]) stays a
/// cast and is no failure of a row. Should one fail, this form fails as a
/// whole, and is asked of halves of the rows as for any other failure of it.
fn counted_where_a_cast_fails(filter: &Expr, schema: &DFSchema) -> Option<Expr> {
    use datafusion_common::tree_node::Transformed;
    use datafusion_expr::expr::{Cast, TryCast};

    let has_another_cast = filter.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::Cast(cast) if !reads_text_as_text(cast, schema)
                && !try_cast_is_null_where_it_fails(cast, schema)
        ))
    });
    if !every_cast_is_read_through_comparisons(filter, true, schema)
        || !matches!(has_another_cast, Ok(false))
    {
        return None;
    }
    let mut fails: Vec<Expr> = Vec::new();
    let lenient = filter
        .clone()
        .transform_up(|expr| {
            Ok(match expr {
                Expr::Cast(cast) if reads_text_as_text(&cast, schema) => {
                    Transformed::no(Expr::Cast(cast))
                }
                Expr::Cast(Cast { expr, field }) => {
                    let read = Expr::TryCast(TryCast {
                        expr: expr.clone(),
                        field,
                    });
                    fails.push((*expr).is_not_null().and(read.clone().is_null()));
                    Transformed::yes(read)
                }
                other => Transformed::no(other),
            })
        })
        .ok()?
        .data;
    let fails = fails.into_iter().reduce(Expr::or)?;
    Some(lenient.clone().is_true().or(lenient.is_null().and(fails)))
}

/// Whether `cast` reads one text type (`Utf8`, `LargeUtf8`, `Utf8View`) as
/// another, with `schema` giving the columns' types. Such a cast parses
/// nothing, so it cannot read a value wrongly. Type coercion writes one around
/// a text column that a function takes as another text type.
fn reads_text_as_text(cast: &datafusion_expr::expr::Cast, schema: &DFSchema) -> bool {
    use arrow_schema::DataType;
    use datafusion_expr::ExprSchemable;

    let is_text = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    };
    is_text(cast.field.data_type()) && cast.expr.get_type(schema).is_ok_and(|read| is_text(&read))
}

/// Whether `TRY_CAST` is NULL for exactly the values `cast` fails on, with
/// `schema` giving the columns' types: `cast` reads a text as a timestamp.
///
/// [`counted_where_a_cast_fails`] reads a failure from that NULL. A kernel
/// whose `TRY_CAST` wraps a value out of the range, as the one that reads a
/// `Date64` as a timestamp does, would turn a failure into an answer. So a
/// cast is one of these only with a test that shows its `TRY_CAST` to be NULL
/// where it fails and equal to it elsewhere.
fn try_cast_is_null_where_it_fails(cast: &datafusion_expr::expr::Cast, schema: &DFSchema) -> bool {
    use arrow_schema::DataType;
    use datafusion_expr::ExprSchemable;

    matches!(cast.field.data_type(), DataType::Timestamp(_, _))
        && cast.expr.get_type(schema).is_ok_and(|read| {
            matches!(
                read,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        })
}

/// Whether every cast of `expr` reaches its root through comparisons, `AND`,
/// `OR` and `NOT` alone, but a cast from one text type to another
/// ([`reads_text_as_text`]), which may be anywhere. `through_comparisons` says
/// that `expr` itself does.
///
/// [`counted_where_a_cast_fails`] lets a cast answer NULL where it fails.
/// Through these nodes a NULL is a value not known: they answer TRUE or FALSE
/// only where every reading of it gives that answer. A node of any other kind
/// may answer for the NULL itself (`IS NOT NULL`, `COALESCE`, `IS DISTINCT
/// FROM`, a `CASE`, a function), which would turn a failure into an answer: a
/// time that cannot be read would count as a row with no time does.
fn every_cast_is_read_through_comparisons(
    expr: &Expr,
    through_comparisons: bool,
    schema: &DFSchema,
) -> bool {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::{BinaryExpr, Operator};

    if let Expr::Cast(cast) = expr
        && !through_comparisons
        && !reads_text_as_text(cast, schema)
    {
        return false;
    }
    let children_through_comparisons = through_comparisons
        && match expr {
            Expr::BinaryExpr(BinaryExpr { op, .. }) => matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::And
                    | Operator::Or
            ),
            Expr::Not(_) => true,
            _ => false,
        };
    let mut holds = true;
    let visited = expr.apply_children(|child| {
        holds = every_cast_is_read_through_comparisons(child, children_through_comparisons, schema);
        Ok(if holds {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    visited.is_ok() && holds
}

/// For each row of `rows`, whether `filter` is TRUE for it, or fails when asked
/// of it alone.
///
/// The filter is asked of all the rows, then of each half of the rows it
/// failed on, down to the rows it fails on alone. A filter that fails with no
/// row to ask fails whatever the rows are, and is then TRUE for every row:
/// that failure is returned beside the answers. A single row it fails on is
/// not asked of no row. `evaluations` counts each asking.
fn rows_asked_in_halves(
    filter: &Arc<dyn PhysicalExpr>,
    rows: &arrow::record_batch::RecordBatch,
    evaluations: &AtomicU64,
) -> AskedInHalves {
    let mut shown = arrow::array::BooleanBufferBuilder::new(rows.num_rows());
    let mut failed: Option<(usize, datafusion_common::DataFusionError)> = None;
    let mut failure_with_no_row = None;
    let mut asked_of_no_row = false;
    let mut waiting = vec![rows.clone()];
    while let Some(rows) = waiting.pop() {
        evaluations.fetch_add(1, Ordering::Relaxed);
        let error = match shown_filter_answers(filter, &rows) {
            Ok(answers) => {
                shown.append_buffer(answers.values());
                continue;
            }
            Err(error) => error,
        };
        let fails_with_no_row = !asked_of_no_row && rows.num_rows() > 1 && {
            asked_of_no_row = true;
            evaluations.fetch_add(1, Ordering::Relaxed);
            match shown_filter_answers(filter, &rows.slice(0, 0)) {
                Ok(_) => false,
                Err(cause) => {
                    failure_with_no_row = Some(cause);
                    true
                }
            }
        };
        if rows.num_rows() <= 1 || fails_with_no_row {
            shown.append_n(rows.num_rows(), true);
            let (count, _) = failed.get_or_insert((0, error));
            *count += rows.num_rows();
        } else {
            let first = rows.num_rows() / 2;
            // The first half is asked next, so the answers stay in row order.
            waiting.push(rows.slice(first, rows.num_rows() - first));
            waiting.push(rows.slice(0, first));
        }
    }
    let failed = match failed {
        Some((count, error)) => {
            tracing::debug!(
                "A delete counts {count} rows as shown, because the filter scans keep rows by fails on them: {error}"
            );
            true
        }
        None => false,
    };
    AskedInHalves {
        shown: arrow::array::BooleanArray::new(shown.finish(), None),
        failed,
        failure_with_no_row,
    }
}

/// The answers of [`rows_asked_in_halves`], and where the filter failed.
struct AskedInHalves {
    /// For each row, whether the filter is TRUE for it or fails on it.
    shown: arrow::array::BooleanArray,
    /// Whether the filter failed on a row.
    failed: bool,
    /// Its failure with no row to ask, where it was asked of no row.
    failure_with_no_row: Option<datafusion_common::DataFusionError>,
}

/// For each row of `rows`, whether `filter` is TRUE for it.
fn shown_filter_answers(
    filter: &Arc<dyn PhysicalExpr>,
    rows: &arrow::record_batch::RecordBatch,
) -> datafusion_common::Result<arrow::array::BooleanArray> {
    let value = filter.evaluate(rows)?.into_array(rows.num_rows())?;
    let answers = value
        .as_any()
        .downcast_ref::<arrow::array::BooleanArray>()
        .ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(format!(
                "The shown filter of a delete did not evaluate to BooleanArray, got {:?}",
                value.data_type()
            ))
        })?;
    Ok(if answers.null_count() == 0 {
        answers.clone()
    } else {
        arrow::compute::prep_null_mask_filter(answers)
    })
}

pub(crate) struct PreparedDeletionPublish {
    strategy: PkDeletionStrategyWithCache,
    table_memory: Arc<CayenneMemoryAccount>,
    delete_files: Vec<DeleteFile>,
    publish: PreparedDeletionCache,
    /// The data files the delete leaves no row in, which its commit takes out
    /// of the current snapshot instead of naming them in `delete_files`.
    removed_data_files: crate::catalog::RemovedDataFiles,
    deleted_count: u64,
    /// The rows of `deleted_count` the delete's shown filter is TRUE for
    /// ([`CayenneDeletionSink::with_shown_filter`]); `deleted_count` when the
    /// delete has no such filter.
    shown_count: u64,
    /// Whether this delete's key vectors name every key its filter names: the
    /// keys came from the filter itself (a `pk IN (...)` list), not from the rows
    /// a scan of the data files found. Such vectors hide the table's inline rows
    /// of those keys too, which a scan-built delete never sees.
    names_every_filter_key: bool,
    cleanup_armed: bool,
    /// Set once the catalog commit that names the files is asked for, until
    /// [`Self::mark_catalog_committed`]: dropped meanwhile, the publish cannot
    /// tell whether that commit lands, so it removes only files no commit can
    /// still name.
    commit_in_flight: Option<DeleteCommitInFlight>,
    scan_input_version: Option<Arc<AtomicU64>>,
    /// The table's storage, which uncommitted vector files are removed through.
    storage: Option<Arc<DatasetStorage>>,
}

/// A delete's catalog commit that was asked for and whose outcome its caller
/// has not seen. It can land after the caller stopped waiting: a `SQLite`
/// transaction whose `COMMIT` is already on the writer thread commits there, and
/// an object store may apply a conditional write its caller gave up on.
pub(crate) struct DeleteCommitInFlight {
    catalog: Arc<dyn MetadataCatalog>,
    table_id: String,
    /// The table's mark that the catalog may hold a change its memory does not
    /// ([`crate::CayenneTableProvider::mark_publication_outcome_unknown`]), set
    /// when the delete is dropped before its commit returned: a commit that
    /// lands then is in the catalog but was never published, and the table
    /// would go on serving and rewriting the rows it deleted. `None` once the
    /// commit returned an error, which its caller reports.
    outcome_unknown: Option<Arc<AtomicBool>>,
}

impl DeleteCommitInFlight {
    /// The files of `paths` no commit can still name, which are safe to remove.
    /// A local file is one the catalog does not name once every change it has
    /// begun has landed or been abandoned. An object-store file is left for the
    /// orphan sweep, which retires it only once no commit names it. When the
    /// catalog cannot tell, every file stays.
    async fn unnamed(&self, paths: Vec<std::path::PathBuf>) -> Vec<std::path::PathBuf> {
        let local: Vec<std::path::PathBuf> = paths
            .into_iter()
            .filter(|path| !crate::is_object_store_path(&path.to_string_lossy()))
            .collect();
        if local.is_empty() {
            return local;
        }
        if let Err(error) = self.catalog.settle_changes().await {
            tracing::debug!(
                %error,
                table_id = %self.table_id,
                "Kept the deletion vectors of a delete whose commit outcome is unknown"
            );
            return Vec::new();
        }
        match self.catalog.get_table_delete_files(&self.table_id).await {
            Ok(named) => {
                let named: HashSet<String> = named.into_iter().map(|file| file.path).collect();
                local
                    .into_iter()
                    .filter(|path| !named.contains(path.to_string_lossy().as_ref()))
                    .collect()
            }
            Err(error) => {
                tracing::debug!(
                    %error,
                    table_id = %self.table_id,
                    "Kept the deletion vectors of a delete whose commit outcome is unknown"
                );
                Vec::new()
            }
        }
    }
}

enum PreparedDeletionCache {
    Int64 {
        pks: HashSet<i64>,
        sequence: Option<i64>,
    },
    RowKeys {
        keys: HashSet<Box<[u8]>>,
        sequence: Option<i64>,
    },
    /// Each data file's complete deletion vector after this delete, keyed by the
    /// file's path: the positions it already held plus the ones this delete adds.
    /// `removed` are the paths of the files the delete took out of the snapshot,
    /// whose vectors go with them.
    Positions {
        vectors: HashMap<String, Arc<PositionDeletionVector>>,
        removed: Vec<String>,
    },
}

/// The keys a key-list delete removes from the inline rows, and the sequence
/// that hides them: an inline row with this key and a sequence at or below
/// `delete_sequence` is deleted.
#[derive(Debug)]
pub(crate) struct InlineRemoval {
    pub(crate) delete_sequence: i64,
    pub(crate) int64_pk: Vec<i64>,
    pub(crate) row_keys: Vec<Box<[u8]>>,
}

impl PreparedDeletionPublish {
    pub(crate) fn delete_files(&self) -> &[DeleteFile] {
        &self.delete_files
    }

    /// Whether this delete's files are position deletion vectors that each hold
    /// every position deleted from their data file, and so replace the earlier
    /// vectors for that file.
    pub(crate) fn replaces_earlier_deletion_vectors(&self) -> bool {
        // See `CayenneDeletionSink::position_deletion_vectors_replaced_by` for why a
        // primary-key table's vectors never replace each other.
        matches!(self.publish, PreparedDeletionCache::Positions { .. })
            && self.strategy.is_position_based()
    }

    pub(crate) fn deleted_count(&self) -> u64 {
        self.deleted_count
    }

    /// The rows this delete removes from the data files, with those of them
    /// its shown filter is TRUE for.
    pub(crate) fn deleted_rows(&self) -> DeletedRows {
        DeletedRows {
            removed: self.deleted_count,
            shown: self.shown_count,
        }
    }

    /// The data files the delete's commit takes out of the current snapshot.
    pub(crate) fn removed_data_files(&self) -> &crate::catalog::RemovedDataFiles {
        &self.removed_data_files
    }

    /// Whether the delete takes data files out of the current snapshot, which
    /// its publish must make every new scan of the table see.
    pub(crate) fn removes_data_files(&self) -> bool {
        !self.removed_data_files.is_empty()
    }

    /// The data files whose earlier vectors this delete replaces: the files it
    /// writes a vector for and the files it removes.
    fn data_files_with_replaced_vectors(&self) -> HashSet<&str> {
        let removed = match &self.publish {
            PreparedDeletionCache::Positions { removed, .. } => removed.as_slice(),
            _ => &[],
        };
        self.delete_files
            .iter()
            .filter_map(|file| file.source_data_file_path.as_deref())
            .chain(removed.iter().map(String::as_str))
            .collect()
    }

    /// The keys this delete tombstones; none for a position delete.
    pub(crate) fn tombstoned_keys(&self) -> crate::provider::table::UnpublishedKeyDeletes {
        match &self.publish {
            PreparedDeletionCache::Int64 { pks, sequence } => {
                crate::provider::table::UnpublishedKeyDeletes {
                    pk_i64: pks.clone(),
                    delete_sequence: *sequence,
                    ..Default::default()
                }
            }
            PreparedDeletionCache::RowKeys { keys, sequence } => {
                crate::provider::table::UnpublishedKeyDeletes {
                    row_keys: keys.clone(),
                    delete_sequence: *sequence,
                    ..Default::default()
                }
            }
            PreparedDeletionCache::Positions { .. } => {
                crate::provider::table::UnpublishedKeyDeletes::default()
            }
        }
    }

    /// Replace the computed count with the non-authoritative sentinel `0`. Used
    /// by the CDC `pk IN (...)` fast path: its extracted keys are an upper bound
    /// (not verified live rows), so returning a real count would require the
    /// table scan that path deliberately skips. The CDC caller discards the count.
    #[must_use]
    pub(crate) fn with_sentinel_count(mut self) -> Self {
        self.deleted_count = 0;
        self.shown_count = 0;
        self.names_every_filter_key = true;
        self
    }

    /// The removal this delete makes from the inline rows, when its key vectors
    /// name every key its filter names (see `names_every_filter_key`): the delete
    /// sequence, and the keys as Int64 primary keys or as row keys. `None` for a
    /// delete built from a scan of the data files, or a position delete.
    pub(crate) fn inline_removal(&self) -> Option<InlineRemoval> {
        if !self.names_every_filter_key {
            return None;
        }
        match &self.publish {
            PreparedDeletionCache::Int64 {
                pks,
                sequence: Some(sequence),
            } => Some(InlineRemoval {
                delete_sequence: *sequence,
                int64_pk: pks.iter().copied().collect(),
                row_keys: Vec::new(),
            }),
            PreparedDeletionCache::RowKeys {
                keys,
                sequence: Some(sequence),
            } => Some(InlineRemoval {
                delete_sequence: *sequence,
                int64_pk: Vec::new(),
                row_keys: keys.iter().cloned().collect(),
            }),
            _ => None,
        }
    }

    fn cleanup_paths(&self) -> Vec<std::path::PathBuf> {
        self.delete_files
            .iter()
            .map(|file| std::path::PathBuf::from(&file.path))
            .collect()
    }

    pub(crate) fn publish(mut self) -> super::super::Result<()> {
        let publish = std::mem::replace(
            &mut self.publish,
            PreparedDeletionCache::Int64 {
                pks: HashSet::new(),
                sequence: None,
            },
        );
        match publish {
            PreparedDeletionCache::Int64 { pks, sequence } => {
                let snapshot =
                    self.strategy
                        .int64_pk_snapshot()
                        .ok_or_else(|| Error::Internal {
                            table: "unknown".to_string(),
                            message: "Atomic Int64 deletion used with incompatible strategy"
                                .to_string(),
                        })?;
                if let Some(sequence) = sequence {
                    snapshot.rcu(|current| {
                        Arc::new(Int64PkDeletionSnapshot::from_index(
                            current
                                .tombstones
                                .extend_max_deletes(pks.iter().map(|&pk| (pk, sequence))),
                        ))
                    });
                }
            }
            PreparedDeletionCache::RowKeys { keys, sequence } => {
                let snapshot =
                    self.strategy
                        .row_keys_snapshot()
                        .ok_or_else(|| Error::Internal {
                            table: "unknown".to_string(),
                            message: "Atomic key deletion used with incompatible strategy"
                                .to_string(),
                        })?;
                if let Some(sequence) = sequence {
                    snapshot.rcu(|current| {
                        Arc::new(RowConverterDeletionSnapshot::from_index(
                            current
                                .tombstones
                                .extend_max_deletes(keys.iter().map(|key| (key, sequence))),
                        ))
                    });
                }
            }
            PreparedDeletionCache::Positions { vectors, removed } => {
                // Unchanged files keep sharing their vectors with the previous
                // snapshot through the inner `Arc`s; only the outer map is copied.
                self.strategy.position_cache().rcu(|current| {
                    let mut next = HashMap::clone(current);
                    next.extend(
                        vectors
                            .iter()
                            .map(|(path, vector)| (path.clone(), Arc::clone(vector))),
                    );
                    for path in &removed {
                        next.remove(path);
                    }
                    Arc::new(next)
                });
            }
        }
        self.table_memory
            .set_deletion_bytes(self.strategy.approx_resident_bytes());
        bump_scan_input_version(self.scan_input_version.as_deref());
        Ok(())
    }

    pub(crate) fn mark_catalog_committed(&mut self) {
        self.cleanup_armed = false;
        self.commit_in_flight = None;
    }

    /// Record that the catalog commit naming the files is about to be asked
    /// for on `catalog`: from here until [`Self::mark_catalog_committed`], a
    /// drop removes only the files that commit did not name, and a drop before
    /// the commit returned sets `outcome_unknown`, the table's mark that it must
    /// reload from its catalog before it works again.
    pub(crate) fn catalog_commit_started(
        &mut self,
        catalog: &Arc<dyn MetadataCatalog>,
        table_id: &str,
        outcome_unknown: Option<&Arc<AtomicBool>>,
    ) {
        self.commit_in_flight = Some(DeleteCommitInFlight {
            catalog: Arc::clone(catalog),
            table_id: table_id.to_string(),
            outcome_unknown: outcome_unknown.map(Arc::clone),
        });
    }

    /// Record that the catalog commit returned an error, which the caller
    /// reports: the table's mark is not set, and a drop still removes only the
    /// files the catalog does not name.
    pub(crate) fn catalog_commit_returned_error(&mut self) {
        if let Some(commit) = &mut self.commit_in_flight {
            commit.outcome_unknown = None;
        }
    }
}

impl Drop for PreparedDeletionPublish {
    fn drop(&mut self) {
        if let Some(commit) = &self.commit_in_flight
            && let Some(outcome_unknown) = &commit.outcome_unknown
        {
            tracing::debug!(
                table_id = %commit.table_id,
                "A delete was cancelled before its commit returned, so the table reloads from its catalog"
            );
            outcome_unknown.store(true, Ordering::Release);
        }
        if !self.cleanup_armed {
            return;
        }
        let paths = self.cleanup_paths();
        let storage = self.storage.take();
        let commit_in_flight = self.commit_in_flight.take();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let paths = match commit_in_flight {
                    Some(commit) => commit.unnamed(paths).await,
                    None => paths,
                };
                cleanup_uncommitted_delete_paths(&paths, storage.as_deref()).await;
            });
        } else if commit_in_flight.is_none() {
            cleanup_uncommitted_delete_paths_blocking(paths);
        }
    }
}

fn cleanup_uncommitted_delete_paths_blocking(paths: Vec<std::path::PathBuf>) {
    std::thread::spawn(move || {
        for path in paths {
            // Object-store files are removed through the store, never as a local
            // path; without a runtime they are left for the sweep.
            // An inline vector has no file.
            let name = path.to_string_lossy();
            if crate::is_object_store_path(&name)
                || super::vector_io::is_inline_deletion_path(&name)
            {
                continue;
            }
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => tracing::warn!(
                    %error,
                    "Failed to clean uncommitted deletion-vector file"
                ),
            }
        }
    });
}

/// One table a filtered delete scans, with the visibility rules its rows are read under.
///
/// Both are carried rather than derived from each other, because the three sources do
/// not line up two-by-two: the main listing applies re-inserts with no sequence cutoff
/// (`apply_deletion_filter_with_insert_records`), a protected snapshot ignores them and
/// has a cutoff (`apply_partial_deletion_filter`), and the COLD tier ignores them with
/// its files' sequence as the cutoff (`apply_cold_deletion_filter`). Deriving the mode
/// from "is there a cutoff" alone is not enough, and cold is the case where it costs a
/// row: its files hold superseded data, so treating a re-inserted key as live there
/// matches the stale value and tombstones the key — deleting the replacement that never
/// matched the predicate.
#[derive(Clone)]
pub(crate) struct DeleteScanSource {
    /// Only deletions NEWER than this apply to these rows. `None` — every deletion
    /// applies — for the main listing; a cold-tier source carries the sequence
    /// its files were written at.
    pub(crate) min_delete_seq: Option<i64>,
    /// Whether a key re-inserted after its delete reads as live again.
    pub(crate) insert_records: InsertRecordHandling,
    pub(crate) table: DeleteScanTable,
    /// The deletion index as it stood when `table` was captured, taken under the same
    /// `listing_fence` read. `None` for a source captured without one.
    ///
    /// A row's liveness is only meaningful against the index its source was captured
    /// with. A seq-prefix bake or a current-snapshot compaction folds the rows a
    /// tombstone hides out of the files and then prunes that tombstone, both under
    /// `listing_fence.write()`, so a source captured before that publish still holds the
    /// superseded version while the live index no longer says it is superseded. Judged
    /// by the live index alone, a predicate matching the retired value then tombstones
    /// the KEY and deletes the replacement that never matched (#13913). The live index
    /// is still consulted as well, because a tombstone added after the capture — an
    /// upsert that superseded the version in between — must hide it too.
    pub(crate) tombstones_at_capture: Option<PkDeletionSnapshot>,
}

/// The data files of one snapshot a delete reads.
///
/// A table whose committed state is the only record of its files (its data is in
/// the object-native location) reads the files that state names for the
/// snapshot, captured with the rest of the delete's view of the table. Its
/// snapshot directory can also hold files an append has uploaded and not
/// committed, and files no commit will ever name, so a listing of it would let
/// the delete act on rows that are not in the table: report them, write
/// deletion vectors for them, and hide them once the append commits. Scans of
/// such a table read the same committed files. Every other table lists the
/// snapshot directory, as its scans do.
#[derive(Clone)]
pub(crate) struct DeleteScanTable {
    listing: Arc<ListingTable>,
    /// The snapshot's committed files; `None` lists the directory.
    committed_files: Option<Arc<[PartitionedFile]>>,
    /// The snapshot the committed files are of, and each file's path in its
    /// manifest by the file's location; `None` lists the directory, or reads
    /// the committed files for a delete that takes none out.
    committed_manifest: Option<Arc<CommittedManifest>>,
    /// Whether the statistics the listing reads from a file's footer may tell
    /// a delete to skip the file. Never for a table whose committed state
    /// names its files: only the statistics recorded there with a file decide
    /// for it.
    skips_by_listed_statistics: bool,
}

/// The snapshot a [`DeleteScanTable`] reads the committed files of, with the
/// manifest path and physical row count of each file by its location.
pub(crate) struct CommittedManifest {
    pub(crate) snapshot_id: String,
    pub(crate) files: HashMap<String, (String, i64)>,
}

impl DeleteScanTable {
    /// Read `listing`'s snapshot directory by listing it.
    pub(crate) fn listed(listing: Arc<ListingTable>) -> Self {
        Self {
            listing,
            committed_files: None,
            committed_manifest: None,
            skips_by_listed_statistics: true,
        }
    }

    /// Read the files `catalog` names for `snapshot_id`, the snapshot of table
    /// `table_id` that `listing` reads, whose committed state is the only
    /// record of its files. A row's path is relative to `listing`'s directory:
    /// the table's own directory in a flat table, the snapshot's folder
    /// otherwise.
    ///
    /// Directory partitions keep their listing, and a delete then reads every
    /// file the listing finds: the footers a listing reads are not the
    /// committed state's record of a file. File tags follow the committed
    /// files in the manifest, together with their recorded footer statistics.
    ///
    /// `manifest_paths` keeps each file's manifest path for a delete that may
    /// take files out of the snapshot ([`Self::committed_manifest`]).
    pub(crate) async fn committed(
        listing: Arc<ListingTable>,
        snapshot_id: &str,
        catalog: &dyn MetadataCatalog,
        table_id: &str,
        manifest_paths: bool,
        check_file_etags: bool,
    ) -> datafusion_common::Result<Self> {
        if !listing.options().table_partition_cols.is_empty() {
            return Ok(Self {
                skips_by_listed_statistics: false,
                ..Self::listed(listing)
            });
        }
        let Some(url) = listing.table_paths().first() else {
            return Err(datafusion_common::DataFusionError::Internal(format!(
                "the snapshot of table {table_id} a delete reads has no path"
            )));
        };
        let prefix = url.prefix();
        if !prefix.parts().any(|part| part.as_ref() == table_id) {
            return Err(datafusion_common::DataFusionError::Internal(format!(
                "the directory '{prefix}' a delete of table {table_id} reads belongs to another table"
            )));
        }
        let manifest = catalog
            .get_snapshot_files(table_id, snapshot_id)
            .await
            .map_err(|error| datafusion_common::DataFusionError::External(Box::new(error)))?;
        let committed_manifest = manifest_paths.then(|| {
            Arc::new(CommittedManifest {
                snapshot_id: snapshot_id.to_string(),
                files: manifest
                    .iter()
                    .map(|file| {
                        (
                            super::super::table::CayenneTableProvider::manifest_file_location(
                                prefix,
                                &file.file_path,
                            )
                            .to_string(),
                            (file.file_path.clone(), file.row_count),
                        )
                    })
                    .collect(),
            })
        });
        let files = super::super::table::CayenneTableProvider::manifest_files_as_partitioned_files(
            prefix,
            manifest,
            check_file_etags,
        );
        Ok(Self {
            listing,
            committed_files: Some(files.into()),
            committed_manifest,
            skips_by_listed_statistics: false,
        })
    }

    /// The snapshot whose committed files this reads, with each file's manifest
    /// path; `None` when it lists a directory or reads them without the paths.
    pub(crate) fn committed_manifest(&self) -> Option<&Arc<CommittedManifest>> {
        self.committed_manifest.as_ref()
    }

    /// The snapshot directory, for logs.
    pub(crate) fn path(&self) -> &str {
        self.listing
            .table_paths()
            .first()
            .map_or("unknown", ListingTableUrl::as_str)
    }

    /// The store the snapshot's files are in.
    pub(crate) fn object_store_url(&self) -> Option<ObjectStoreUrl> {
        self.listing
            .table_paths()
            .first()
            .map(ListingTableUrl::object_store)
    }

    /// The snapshot's data files, for a delete to read.
    pub(crate) async fn files(
        &self,
        state: &dyn Session,
    ) -> datafusion_common::Result<Vec<PartitionedFile>> {
        let files = self.files_as_named(state).await?;
        Ok(self.without_listed_versions(files))
    }

    /// The snapshot's data files as its committed state or its directory
    /// listing names them. A listed file has the `ETag` its listing reported,
    /// which the footer cache holds the file's footer under.
    async fn files_as_named(
        &self,
        state: &dyn Session,
    ) -> datafusion_common::Result<Vec<PartitionedFile>> {
        if let Some(files) = &self.committed_files {
            return Ok(files.to_vec());
        }
        Ok(self
            .listing
            .list_files_for_scan(state, &[], None)
            .await?
            .file_groups
            .into_iter()
            .flat_map(FileGroup::into_inner)
            .collect())
    }

    /// `files` with no `ETag` on those a directory listing found: a listing
    /// reports a file's current `ETag`, which is no committed version for a
    /// read of the file to require.
    fn without_listed_versions(&self, mut files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        if self.committed_files.is_none() {
            for file in &mut files {
                file.object_meta.e_tag = None;
            }
        }
        files
    }

    /// The snapshot's data files that may hold a row `filters` match: all of
    /// them but the ones whose statistics prove the filters true for none of
    /// their rows ([`UnmatchedFiles`]).
    pub(crate) async fn files_matching(
        &self,
        state: &dyn Session,
        filters: &[Expr],
    ) -> datafusion_common::Result<MatchingFiles> {
        // A listed file's statistics are taken for its footer's only while the
        // footer cache holds that footer for the object the listing found, its
        // `ETag` included. So the files are decided on as the listing names
        // them, and the ones left to read lose the listing's `ETag` after.
        let files = self.files_as_named(state).await?;
        let mut matching = match self.unmatched_files(state, filters) {
            Some(unmatched) => MatchingFiles::of(&unmatched, files).await,
            None => MatchingFiles { files, skipped: 0 },
        };
        matching.files = self.without_listed_versions(matching.files);
        Ok(matching)
    }

    /// Decides the files a delete by `filters` need not read. The statistics of
    /// a snapshot's files are laid out as its listing's schema: the ones its
    /// listing read from each footer, or the ones its committed state recorded
    /// with each file it names. `None` reads every file.
    fn unmatched_files(&self, state: &dyn Session, filters: &[Expr]) -> Option<UnmatchedFiles> {
        if self.committed_files.is_none() && !self.skips_by_listed_statistics {
            return None;
        }
        let schema = self.listing.schema();
        let source = if self.committed_files.is_some() {
            FooterStatistics::Recorded
        } else {
            let format = Arc::clone(&self.listing.options().format);
            let runtime_env = Arc::clone(state.runtime_env());
            let schema = Arc::clone(&schema);
            FooterStatistics::Listed {
                stored_as_table: Arc::new(move |file, columns| {
                    let format: &dyn std::any::Any = format.as_ref();
                    format
                        .downcast_ref::<vortex_datafusion::VortexFormat>()
                        .and_then(|format| {
                            format.cached_footer_stores_columns_as(
                                &runtime_env,
                                &file.object_meta,
                                &schema,
                                columns,
                            )
                        })
                        == Some(true)
                }),
            }
        };
        UnmatchedFiles::new(&schema, filters, source)
    }

    /// A plan reading `projection` of every row of the snapshot's files that
    /// may hold a row `filters` match ([`Self::files_matching`]), with the
    /// position deletes its file format applies. The caller applies `filters`
    /// to the rows it reads.
    pub(crate) async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
    ) -> datafusion_common::Result<DeleteScan> {
        let Some(files) = &self.committed_files else {
            let plan = self.listing.scan(state, projection, filters, None).await?;
            return Ok(match self.unmatched_files(state, filters) {
                Some(unmatched) => DeleteScan::of_matching_files(&unmatched, plan).await,
                None => DeleteScan::of(plan),
            });
        };
        let MatchingFiles { files, skipped } = match self.unmatched_files(state, filters) {
            Some(unmatched) => MatchingFiles::of(&unmatched, files.to_vec()).await,
            None => MatchingFiles {
                files: files.to_vec(),
                skipped: 0,
            },
        };
        let schema = self.listing.schema();
        if files.is_empty() {
            return Ok(DeleteScan {
                plan: Arc::new(EmptyExec::new(project_schema(&schema, projection)?)),
                files_read: 0,
                files_skipped: skipped,
            });
        }
        let Some(object_store_url) = self.object_store_url() else {
            return Err(datafusion_common::DataFusionError::Internal(
                "a snapshot a delete reads has no path".to_string(),
            ));
        };
        let format = &self.listing.options().format;
        let file_source = format.file_source(TableSchema::builder(schema).build());
        let files_read = files.len();
        let file_groups = FileGroup::new(files).split_files(state.config().target_partitions());
        let config = FileScanConfigBuilder::new(object_store_url, file_source)
            .with_file_groups(file_groups)
            .with_projection_indices(projection.cloned())?
            .build();
        Ok(DeleteScan {
            plan: format.create_physical_plan(state, config).await?,
            files_read,
            files_skipped: skipped,
        })
    }
}

/// How many files one call decides on before it lets other tasks run.
const UNMATCHED_FILES_BATCH: usize = 1024;

/// The files of a snapshot a delete reads, and how many more it skips because
/// their statistics prove its filters true for none of their rows.
pub(crate) struct MatchingFiles {
    pub(crate) files: Vec<PartitionedFile>,
    pub(crate) skipped: usize,
}

impl MatchingFiles {
    async fn of(unmatched: &UnmatchedFiles, files: Vec<PartitionedFile>) -> Self {
        let mut skip = Vec::with_capacity(files.len());
        for (batch_index, batch) in files.chunks(UNMATCHED_FILES_BATCH).enumerate() {
            if batch_index > 0 {
                tokio::task::yield_now().await;
            }
            skip.extend(unmatched.among(batch));
        }
        let listed = files.len();
        let files: Vec<PartitionedFile> = files
            .into_iter()
            .zip(skip)
            .filter_map(|(file, skip)| (!skip).then_some(file))
            .collect();
        Self {
            skipped: listed - files.len(),
            files,
        }
    }
}

/// A plan reading the files of a snapshot a delete reads, with how many it
/// reads and how many it skips ([`MatchingFiles`]).
pub(crate) struct DeleteScan {
    pub(crate) plan: Arc<dyn ExecutionPlan>,
    pub(crate) files_read: usize,
    pub(crate) files_skipped: usize,
}

impl DeleteScan {
    /// `plan` as it is, reading every file it lists.
    fn of(plan: Arc<dyn ExecutionPlan>) -> Self {
        let files_read = plan
            .downcast_ref::<DataSourceExec>()
            .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
            .map_or(0, |config| {
                config.file_groups.iter().map(FileGroup::len).sum()
            });
        Self {
            plan,
            files_read,
            files_skipped: 0,
        }
    }

    /// `plan`, a scan of a snapshot's listed files, without the files
    /// `unmatched` lets a delete skip. A plan of another shape is read as it is.
    async fn of_matching_files(unmatched: &UnmatchedFiles, plan: Arc<dyn ExecutionPlan>) -> Self {
        let Some((scan, config)) = plan.downcast_ref::<DataSourceExec>().and_then(|scan| {
            let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
            Some((scan, config))
        }) else {
            return Self::of(plan);
        };
        let mut file_groups = Vec::with_capacity(config.file_groups.len());
        let (mut files_read, mut files_skipped) = (0, 0);
        for group in &config.file_groups {
            let MatchingFiles { files, skipped } =
                MatchingFiles::of(unmatched, group.files().to_vec()).await;
            files_read += files.len();
            files_skipped += skipped;
            if !files.is_empty() {
                file_groups.push(FileGroup::new(files));
            }
        }
        if files_skipped == 0 {
            return Self::of(plan);
        }
        let plan: Arc<dyn ExecutionPlan> = if file_groups.is_empty() {
            Arc::new(EmptyExec::new(plan.schema()))
        } else {
            let mut config = config.clone();
            config.file_groups = file_groups;
            Arc::new(scan.clone().with_data_source(Arc::new(config)))
        };
        Self {
            plan,
            files_read,
            files_skipped,
        }
    }
}

impl StagedPkDelete {
    fn new(
        strategy: &PkDeletionStrategyWithCache,
        table_name: &str,
        storage: Option<&Arc<DatasetStorage>>,
    ) -> super::super::Result<Self> {
        match strategy {
            PkDeletionStrategyWithCache::Int64Pk { .. } => Ok(Self::Int64 {
                delete_files: Vec::new(),
                new_pks: HashSet::new(),
                shown: None,
                delete_sequence: None,
                storage: storage.map(Arc::clone),
            }),
            PkDeletionStrategyWithCache::RowConverterBased { .. } => Ok(Self::RowKeys {
                delete_files: Vec::new(),
                new_keys: HashSet::new(),
                shown: None,
                delete_sequence: None,
                storage: storage.map(Arc::clone),
            }),
            PkDeletionStrategyWithCache::PositionBased { .. } => Err(Error::Internal {
                table: table_name.to_string(),
                message: "Primary-key delete staging used with position-based strategy".to_string(),
            }),
        }
    }

    /// Counts, of the keys this delete stages, the ones a scan shows
    /// ([`ShownKeys`]).
    fn count_shown_keys(&mut self) {
        match self {
            Self::Int64 { shown, .. } => *shown = Some(ShownKeys::new()),
            Self::RowKeys { shown, .. } => *shown = Some(ShownKeys::new()),
        }
    }

    /// A live matched row of `pk`, a key of the chunk being staged, passes the
    /// delete's shown filter.
    fn shows_int64(&mut self, pk: i64) {
        if let Self::Int64 {
            shown: Some(shown), ..
        } = self
        {
            shown.shows(pk);
        }
    }

    /// [`Self::shows_int64`] for a composite or non-integer primary key.
    fn shows_row_key(&mut self, key: &[u8]) {
        if let Self::RowKeys {
            shown: Some(shown), ..
        } = self
            && !shown.in_chunk.contains(key)
        {
            shown.shows(key.into());
        }
    }

    /// How many of the staged keys a scan shows; `None` for a delete that does
    /// not count them, every key of which counts.
    fn shown_count(&self) -> Option<usize> {
        match self {
            Self::Int64 { shown, .. } => shown.as_ref().map(|shown| shown.count),
            Self::RowKeys { shown, .. } => shown.as_ref().map(|shown| shown.count),
        }
    }

    fn absorb(
        &mut self,
        results: Vec<DeletionVectorWriteResult>,
        delete_sequence: i64,
        table_name: &str,
    ) -> super::super::Result<()> {
        match self {
            Self::Int64 {
                delete_files,
                new_pks,
                shown,
                delete_sequence: staged_sequence,
                ..
            } => {
                // Every chunk shares the one reserved delete sequence.
                *staged_sequence = Some(delete_sequence);
                for result in results {
                    delete_files.push(result.delete_file);
                    match result.identifiers {
                        DeletionIdentifier::KeyBased(keys) => {
                            for key in keys {
                                let bytes: [u8; 8] =
                                    key.as_ref().try_into().map_err(|_| Error::Internal {
                                        table: table_name.to_string(),
                                        message:
                                            "Int64 deletion key did not contain exactly 8 bytes"
                                                .to_string(),
                                    })?;
                                let pk = i64::from_be_bytes(bytes);
                                match shown.as_mut() {
                                    Some(shown) => shown.stage(pk, new_pks),
                                    None => {
                                        new_pks.insert(pk);
                                    }
                                }
                            }
                        }
                        DeletionIdentifier::PositionBased { .. } => {
                            return Err(Error::Internal {
                                table: table_name.to_string(),
                                message: "Unexpected position identifiers in atomic Int64 delete"
                                    .to_string(),
                            });
                        }
                    }
                }
                if let Some(shown) = shown {
                    shown.end_chunk();
                }
            }
            Self::RowKeys {
                delete_files,
                new_keys,
                shown,
                delete_sequence: staged_sequence,
                ..
            } => {
                *staged_sequence = Some(delete_sequence);
                for result in results {
                    delete_files.push(result.delete_file);
                    match result.identifiers {
                        DeletionIdentifier::KeyBased(result_keys) => match shown.as_mut() {
                            Some(shown) => {
                                for key in result_keys {
                                    shown.stage(key, new_keys);
                                }
                            }
                            None => new_keys.extend(result_keys),
                        },
                        DeletionIdentifier::PositionBased { .. } => {
                            return Err(Error::Internal {
                                table: table_name.to_string(),
                                message: "Unexpected position identifiers in atomic key delete"
                                    .to_string(),
                            });
                        }
                    }
                }
                if let Some(shown) = shown {
                    shown.end_chunk();
                }
            }
        }
        Ok(())
    }

    /// Number of rows this delete removes: one per key. Every key it holds is
    /// the key of a row its scan found live in the source it was read from,
    /// against that source's own cutoff (see
    /// [`CayenneDeletionSink::is_live_int64_pk`]), so a key written again after
    /// an earlier delete counts, and a key deleted before this delete began, or a
    /// superseded version, never reaches this set. Judging the keys again against
    /// the whole-table index cannot be right for every source: a datalake file's
    /// rows are live by its sequence cutoff, and a composite-key upsert's
    /// tombstone carries no re-insert record.
    fn new_count(&self) -> usize {
        match self {
            Self::Int64 { new_pks, .. } => new_pks.len(),
            Self::RowKeys { new_keys, .. } => new_keys.len(),
        }
    }
}

/// Deletion sink for Cayenne tables.
///
/// This sink handles the process of marking rows as deleted by writing
/// deletion vectors to storage. Supports three deletion strategies:
/// - Position-based deletion (for tables without primary key)
/// - Int64 PK deletion (for tables with single-column Int64 primary key)
/// - Key-based deletion (for tables with composite/non-integer primary key)
#[derive(Clone)]
pub struct CayenneDeletionSink {
    table_metadata: TableMetadata,
    catalog: Arc<dyn MetadataCatalog>,
    listing_table: Arc<ArcSwap<ListingTable>>,
    schema: SchemaRef,
    filters: Vec<Expr>,
    /// Deletion strategy for this table, with embedded caches.
    pk_deletion_strategy: PkDeletionStrategyWithCache,
    /// Shared table memory account updated when this sink publishes deletion cache snapshots.
    table_memory: Arc<CayenneMemoryAccount>,
    /// `RowConverter` for converting primary key columns to byte representation.
    /// Only set for tables with composite or non-integer primary keys.
    pk_row_converter: Option<Arc<RowConverter>>,
    /// Indices of primary key columns in the table schema.
    pk_column_indices: Vec<usize>,
    /// Extra listing tables to also scan for deletion keys, beyond the main listing
    /// table — the protected snapshots and (for cold-tier tables) the cold-tier files —
    /// each paired with the delete sequence its rows are visible above.
    ///
    /// A protected snapshot carries `max_delete_seq_at_creation`: only deletes NEWER than
    /// that apply to its rows, which is precisely what tells a superseded version from
    /// the row that replaced it. Without it, a key-based delete can match a version an
    /// upsert already retired and tombstone the KEY, taking the live row with it. A
    /// cold-tier source carries the sequence its files were written at, for the same
    /// reason. `None` is the base case — the current snapshot, where every delete
    /// applies.
    additional_scan_tables: Vec<DeleteScanSource>,
    /// How the main listing table treats an upsert's re-insert marker. Carried from the
    /// caller rather than fixed here, because it is conditional in exactly the way
    /// `scan` makes it conditional: with no protected snapshot, main holds the only copy
    /// of a key and a re-insert marker means the row is live (`Apply`); with a protected
    /// snapshot present, the replacement lives THERE and main holds only the superseded
    /// version, which the marker must not resurrect (`Ignore`). Assuming `Apply` lets a
    /// predicate matching only the retired value tombstone the KEY and take the
    /// replacement — which never matched the predicate — with it.
    main_insert_records: InsertRecordHandling,
    /// The table's live protected-snapshot map, re-read under the execution-time
    /// `write_lock` to catch the one transition `main_insert_records` cannot be captured
    /// across: the plan is built before that lock is taken, so an ordinary upsert can
    /// publish a protected snapshot in between and turn a captured `Apply` into the
    /// resurrection case. Only 0 -> non-empty is unsafe; a capture that already saw one
    /// is `Ignore` and stays correct however many more appear.
    protected_snapshots: Arc<ArcSwap<HashMap<String, i64>>>,
    /// Shared `RuntimeEnv` for S3 object store access.
    runtime_env: Arc<RuntimeEnv>,
    /// Shared write lock to prevent concurrent writes/refreshes from racing with deletions.
    /// `None` when the caller already holds the write lock (e.g. retention filters applied
    /// during `write_all_append`).
    write_lock: Option<Arc<TokioMutex<()>>>,
    /// Set once a write of the owning table could not learn whether its catalog
    /// commit happened; the sink then refuses to run.
    publication_outcome_unknown: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Shared in-memory sequence allocator (lever B2) of the owning
    /// `CayenneTableProvider`. The DML `DELETE` sink routes its sequence
    /// allocations through the SAME allocator as every other writer of this
    /// table, so memory and the DB `current_sequence_number` never diverge.
    seq_allocator: Arc<TokioMutex<super::super::table::SeqAllocator>>,
    /// The owning table's `scan_input_version`. Bumped when this sink publishes
    /// a deletion so [`crate::ScanViewReuse::UntilInvalidated`] recaptures
    /// rather than serving the pre-delete view. `None` on internal persist-only
    /// helpers that are not a user-visible delete.
    scan_input_version: Option<Arc<AtomicU64>>,
    /// SQL needs an exact count. Only CDC can skip counting deleted keys,
    /// and only a periodic time cutoff can leave a partial partition intact.
    source: DeletionRequestSource,
    /// The owning table's `listing_fence` and `scan_state_lock`, taken in that order —
    /// the pairing `scan` uses — to capture the main listing together with the deletion
    /// index it is judged by (see [`DeleteScanSource::tombstones_at_capture`]). `None` on
    /// internal persist-only helpers, which capture without them.
    capture_locks: Option<CaptureLocks>,
    /// The owning table, which reclaims the files of the position deletion
    /// vectors a delete supersedes. `None` leaves those files in place.
    owner: Option<Arc<super::super::CayenneTableProvider>>,
    /// The owning table's storage when its data path is an object-store URL;
    /// deletion vectors are written, read and removed through its store.
    dataset_storage: Option<Arc<DatasetStorage>>,
    /// Whether the main source reads the current snapshot's committed files
    /// instead of listing its directory (see [`DeleteScanTable`]).
    /// The owning table's current snapshot id, when the main source is read from
    /// its committed files; `None` lists the directory.
    committed_snapshot: Option<Arc<parking_lot::RwLock<String>>>,
    /// See [`Self::with_shown_filter`].
    shown: Option<StatementShownFilter>,
}

/// The locks a coherent (listing, deletion index) capture holds, outer first.
#[derive(Clone)]
pub(crate) struct CaptureLocks {
    pub(crate) listing_fence: Arc<tokio::sync::RwLock<()>>,
    pub(crate) scan_state_lock: Arc<tokio::sync::RwLock<()>>,
}

impl CaptureLocks {
    /// Both read guards, taken in `scan`'s order: `listing_fence`, then
    /// `scan_state_lock`.
    pub(crate) async fn read(
        &self,
    ) -> (
        tokio::sync::RwLockReadGuard<'_, ()>,
        tokio::sync::RwLockReadGuard<'_, ()>,
    ) {
        let fence = self.listing_fence.read().await;
        let state = self.scan_state_lock.read().await;
        (fence, state)
    }
}

impl CayenneDeletionSink {
    /// Create a new deletion sink.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        table_metadata: TableMetadata,
        catalog: Arc<dyn MetadataCatalog>,
        listing_table: Arc<ArcSwap<ListingTable>>,
        schema: SchemaRef,
        filters: &[Expr],
        pk_deletion_strategy: PkDeletionStrategyWithCache,
        table_memory: Arc<CayenneMemoryAccount>,
        pk_row_converter: Option<Arc<RowConverter>>,
        pk_column_indices: Vec<usize>,
        additional_scan_tables: Vec<DeleteScanSource>,
        main_insert_records: InsertRecordHandling,
        protected_snapshots: Arc<ArcSwap<HashMap<String, i64>>>,
        runtime_env: Arc<RuntimeEnv>,
        write_lock: Option<Arc<TokioMutex<()>>>,
        seq_allocator: Arc<TokioMutex<super::super::table::SeqAllocator>>,
        dataset_storage: Option<Arc<DatasetStorage>>,
    ) -> Self {
        Self {
            table_metadata,
            catalog,
            listing_table,
            schema,
            filters: filters.to_vec(),
            pk_deletion_strategy,
            table_memory,
            pk_row_converter,
            pk_column_indices,
            additional_scan_tables,
            main_insert_records,
            protected_snapshots,
            runtime_env,
            write_lock,
            publication_outcome_unknown: None,
            seq_allocator,
            source: DeletionRequestSource::Cdc,
            scan_input_version: None,
            capture_locks: None,
            owner: None,
            dataset_storage,
            committed_snapshot: None,
            shown: None,
        }
    }

    /// Read the main source from the committed files of the current snapshot
    /// `current_snapshot` names, for a table whose committed state is the only
    /// record of its files; `None` lists the main directory.
    #[must_use]
    pub(crate) fn with_committed_files(
        mut self,
        current_snapshot: Option<Arc<parking_lot::RwLock<String>>>,
    ) -> Self {
        self.committed_snapshot = current_snapshot;
        self
    }

    /// Wire the owning table, so a position delete reclaims the deletion vectors
    /// it supersedes.
    #[must_use]
    pub(crate) fn with_owner(mut self, table: super::super::CayenneTableProvider) -> Self {
        self.owner = Some(Arc::new(table));
        self
    }

    /// The table's catalog rows for the position deletion vectors that
    /// `prepared` replaces: every earlier row naming a data file it writes a
    /// vector for or removes.
    ///
    /// Only for a table with no primary key. Each vector `prepared` writes holds
    /// every position deleted from its data file, because it was built from the
    /// position cache, which every committed vector of the table updates. The
    /// caller holds the table's write lock, which every writer of such a table's
    /// vectors holds, so no row can be added or removed between this read and the
    /// commit that removes these rows. A primary-key table on position deletes
    /// also publishes vectors from a staged upsert that holds only that upsert's
    /// positions and does not take the write lock, so its rows are never replaced.
    pub(crate) async fn position_deletion_vectors_replaced_by(
        &self,
        prepared: &PreparedDeletionPublish,
    ) -> super::super::Result<Vec<DeleteFile>> {
        let data_files = prepared.data_files_with_replaced_vectors();
        if data_files.is_empty() {
            return Ok(Vec::new());
        }
        let new_paths: HashSet<&str> = prepared
            .delete_files()
            .iter()
            .map(|file| file.path.as_str())
            .collect();
        Ok(self
            .catalog
            .get_table_delete_files(&self.table_metadata.table_id)
            .await?
            .into_iter()
            .filter(|row| {
                !new_paths.contains(row.path.as_str())
                    && row
                        .source_data_file_path
                        .as_deref()
                        .is_some_and(|data_file| data_files.contains(data_file))
            })
            .collect())
    }

    /// Reclaim the files of `replaced` vector rows once the commit that dropped
    /// them has succeeded. See
    /// [`super::super::CayenneTableProvider::remove_dropped_deletion_vector_files`].
    pub(crate) fn remove_replaced_deletion_vector_files(&self, replaced: Vec<DeleteFile>) {
        if let Some(table) = &self.owner {
            table.remove_dropped_deletion_vector_files(replaced);
        }
    }

    /// Refuse to run once `flag` is set: a write of the owning table could not
    /// learn whether its catalog commit happened.
    #[must_use]
    pub(crate) fn with_publication_outcome_fence(
        mut self,
        flag: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        self.publication_outcome_unknown = Some(flag);
        self
    }

    /// Wire the owning table's capture locks, so the main listing is captured with the
    /// deletion index it is judged by.
    #[must_use]
    pub(crate) fn with_capture_locks(mut self, capture_locks: CaptureLocks) -> Self {
        self.capture_locks = Some(capture_locks);
        self
    }

    /// The main listing as a scan source, captured together with the deletion index
    /// under the same read guards `scan` captures the same rows under. Its
    /// committed files, when it reads them, are read under the same guards.
    async fn capture_main_scan_source(&self) -> datafusion_common::Result<DeleteScanSource> {
        let _guards = match &self.capture_locks {
            Some(locks) => Some(locks.read().await),
            None => None,
        };
        let listing = self.listing_table.load_full();
        let tombstones_at_capture = pk_deletion_snapshot_for_strategy(&self.pk_deletion_strategy);
        let table = if let Some(current) = &self.committed_snapshot {
            // Read under the same guards as the listing, which the owning table
            // publishes together with the snapshot id.
            let snapshot_id = current.read().clone();
            DeleteScanTable::committed(
                listing,
                &snapshot_id,
                self.catalog.as_ref(),
                &self.table_metadata.table_id,
                self.pk_deletion_strategy.is_position_based()
                    && self.catalog.keeps_retirement_record(),
                self.owner
                    .as_ref()
                    .is_some_and(|table| table.check_file_etags),
            )
            .await?
        } else {
            DeleteScanTable::listed(listing)
        };
        Ok(DeleteScanSource {
            min_delete_seq: None,
            insert_records: self.live_main_insert_records(),
            table,
            tombstones_at_capture: Some(tombstones_at_capture),
        })
    }

    /// Wire the owning table's scan-input version so a published delete
    /// invalidates the demand scan-view cache.
    #[must_use]
    pub(crate) fn with_scan_input_version(mut self, version: Arc<AtomicU64>) -> Self {
        self.scan_input_version = Some(version);
        self
    }

    pub(crate) fn with_request_source(mut self, source: DeletionRequestSource) -> Self {
        self.source = source;
        self
    }

    /// Count, among the rows the delete removes, those `shown` is TRUE for
    /// ([`PreparedDeletionPublish::deleted_rows`]): the filter every scan of
    /// the table applies, so the rows a scan showed before the delete.
    ///
    /// The delete removes the same rows with or without it. Its scan returns
    /// the filter's columns beside what it already reads, and the filter is
    /// asked of the rows the delete's own filters matched. It selects no file
    /// and no row: the files read are those the delete's filters read.
    #[must_use]
    pub(crate) fn with_shown_filter(mut self, shown: Option<StatementShownFilter>) -> Self {
        self.shown = shown;
        self
    }

    /// [`Self::with_shown_filter`]'s filter with the table's types.
    fn coerced_shown_filter(&self) -> super::super::Result<Option<StatementShownFilter>> {
        let Some(shown) = &self.shown else {
            return Ok(None);
        };
        let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let mut rewriter = TypeCoercionRewriter::new(&df_schema);
        let coerced = shown.filter.clone().rewrite(&mut rewriter)?.data;
        Ok(Some(shown.written_as(coerced)))
    }

    fn assigned_delete_sequence(
        sequence: Option<i64>,
        table_name: &str,
    ) -> super::super::Result<i64> {
        sequence.ok_or_else(|| Error::Internal {
            table: table_name.to_string(),
            message: "Deletion-vector write completed without assigning a delete sequence"
                .to_string(),
        })
    }

    /// A `DELETE` without a filter of a table without a primary key, which
    /// deletes by position: not supported (retention always has a filter).
    fn delete_all_by_position_unsupported(&self) -> Error {
        Error::Internal {
            table: self.table_metadata.table_name.clone(),
            message: "Position-based deletion without primary key is not yet supported for delete-all operations".to_string(),
        }
    }

    // NOTE: delete_filtered_rows_streaming_position_based is implemented in sink/position_based.rs

    /// Extract Int64 primary key values from a batch whose key is at `pk_indices`.
    fn extract_int64_pk_values(
        &self,
        batch: &arrow::array::RecordBatch,
        pk_indices: &[usize],
    ) -> super::super::Result<Vec<i64>> {
        use arrow::array::Int64Array;

        let table_name = &self.table_metadata.table_name;

        // For Int64 PK strategy, we only have one PK column
        let pk_column_index = pk_indices.first().ok_or_else(|| Error::Internal {
            table: table_name.clone(),
            message: "Int64 PK strategy requires exactly one PK column index".to_string(),
        })?;

        let pk_column = batch.column(*pk_column_index);
        let pk_array = pk_column
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::Internal {
                table: table_name.clone(),
                message: format!(
                    "Expected Int64Array for PK column at index {pk_column_index}, got {:?}",
                    pk_column.data_type()
                ),
            })?;

        if pk_array.null_count() > 0 {
            return Err(Error::DataValidation {
                table: table_name.clone(),
                message: null_primary_key_message(batch, std::slice::from_ref(pk_column_index)),
            });
        }

        let pk_values: Vec<i64> = pk_array.values().iter().copied().collect();
        Ok(pk_values)
    }

    /// How the main listing table must treat an upsert's re-insert marker, re-checked
    /// against the live protected-snapshot map.
    ///
    /// `main_insert_records` is decided while the DELETE plan is built, which is before
    /// the execution-time `write_lock` is held, so an ordinary upsert can publish a
    /// protected snapshot in the gap. Scanning main with `Apply` once one exists is the
    /// resurrection case: main then holds only the superseded version, a predicate
    /// matching its retired value tombstones the KEY, and that tombstone hides the
    /// replacement that never matched.
    ///
    /// Downgrading to `Ignore` leaves a residual, and it is the safe direction to be
    /// wrong in. The snapshot published after the capture is not in
    /// `additional_scan_tables` either, so a key whose superseded version matched is
    /// left undeleted rather than destroyed. The resulting STATE is the one the serial
    /// order "this DELETE, then that upsert" produces — the key survives at the
    /// replacement value, which is where the upsert put it — so no row is lost or
    /// resurrected. What diverges is the `rows affected` handed back to the client: it
    /// under-reports those keys, and a user `DELETE` has no later pass to correct that
    /// (retention, which re-runs, does). The next `DELETE` captures the snapshot and
    /// sees them.
    ///
    /// Rebuilding the scan sources here against the live map would narrow that window
    /// but not close it: `write_lock` is not the boundary that orders protected-snapshot
    /// publication. A mem-tier checkpoint drops `write_lock` right after its capture and
    /// publishes under `listing_fence.write()` alone (see `RewriteScope`), so a snapshot
    /// can still appear while this DELETE holds `write_lock`, and mid-scan.
    fn live_main_insert_records(&self) -> InsertRecordHandling {
        if self.main_insert_records == InsertRecordHandling::Apply
            && !self.protected_snapshots.load().is_empty()
        {
            // Counted, because the trade is only sound while it stays rare: a rate that
            // climbs with ingest load means user DELETEs routinely under-report the rows
            // they affected, which is the point at which rebuilding the scan sources
            // against the live map — and paying a fence for the residual race above —
            // buys something. Without the counter that is unanswerable.
            telemetry::cayenne::track_delete_main_visibility_downgrade(&[
                telemetry::KeyValue::new("table", self.table_metadata.table_name.clone()),
            ]);
            return InsertRecordHandling::Ignore;
        }
        self.main_insert_records
    }

    /// Whether an Int64-keyed row from a snapshot whose deletions are visible above
    /// `min_delete_seq` is still live. `None` is the base case — the current snapshot,
    /// where every delete applies.
    ///
    /// Delegates to the read path's own predicate rather than probing the index directly:
    /// a bare `get_with_min_seq(..).is_none()` is only half the rule, and misses that a
    /// tombstoned key re-inserted after its delete is visible again.
    ///
    /// Live only if live under BOTH the index captured with the source and the current
    /// one — see [`DeleteScanSource::tombstones_at_capture`] for why neither alone is
    /// enough. The second probe is skipped while the two are the same index, which is
    /// every row unless a prune landed after the capture.
    fn is_live_int64_pk(&self, pk: i64, source: &DeleteScanSource) -> bool {
        let PkDeletionStrategyWithCache::Int64Pk {
            deletion_snapshot, ..
        } = &self.pk_deletion_strategy
        else {
            return true;
        };
        let visible = |tombstones: &DeletionIndex| {
            is_pk_visible_i64(pk, tombstones, source.insert_records, source.min_delete_seq)
        };
        let current = deletion_snapshot.load();
        visible(&current.tombstones)
            && match &source.tombstones_at_capture {
                Some(PkDeletionSnapshot::Int64Pk { tombstones })
                    if !Arc::ptr_eq(tombstones, &current.tombstones) =>
                {
                    visible(tombstones)
                }
                _ => true,
            }
    }

    /// [`Self::is_live_int64_pk`] for composite / non-integer primary keys.
    fn is_live_row_key(&self, key: &[u8], source: &DeleteScanSource) -> bool {
        let PkDeletionStrategyWithCache::RowConverterBased {
            deletion_snapshot, ..
        } = &self.pk_deletion_strategy
        else {
            return true;
        };
        let visible = |tombstones: &KeyDeletionIndex| {
            is_pk_visible_row_key(
                key,
                tombstones,
                source.insert_records,
                source.min_delete_seq,
            )
        };
        let current = deletion_snapshot.load();
        visible(&current.tombstones)
            && match &source.tombstones_at_capture {
                Some(PkDeletionSnapshot::RowConverterBased { tombstones })
                    if !Arc::ptr_eq(tombstones, &current.tombstones) =>
                {
                    visible(tombstones)
                }
                _ => true,
            }
    }

    /// Extract row keys from a batch whose key is at `pk_indices`, using the `RowConverter`.
    fn extract_row_keys(
        batch: &arrow::array::RecordBatch,
        pk_indices: &[usize],
        row_converter: &RowConverter,
    ) -> super::super::Result<Vec<Box<[u8]>>> {
        let pk_columns: Vec<ArrayRef> = pk_indices
            .iter()
            .map(|&idx| Arc::clone(batch.column(idx)))
            .collect();

        let rows = row_converter.convert_columns(&pk_columns)?;

        let row_keys: Vec<Box<[u8]>> = rows.iter().map(|row| bytes_key(row.as_ref())).collect();

        Ok(row_keys)
    }

    async fn prepare_delete_filtered_rows_from_tables(
        &self,
        ctx: &SessionContext,
        tables: &[DeleteScanSource],
    ) -> super::super::Result<Option<PreparedDeletionPublish>> {
        let table_name = &self.table_metadata.table_name;

        // For position-based deletion, use the streaming per-file approach directly.
        // This avoids loading all data into memory and provides correct file-local row IDs.
        if self.pk_deletion_strategy.is_position_based() {
            return Err(Error::Internal {
                table: table_name.clone(),
                message: "Staged key delete cannot use a position-based strategy".to_string(),
            });
        }

        let coerced_filters = self.coerce_filters_for_schema()?;

        // PK-IN-list fast path: when the filter encodes the PK deletion values
        // directly (`pk IN (...)`), extract them and write deletion vectors
        // WITHOUT a full table scan.
        //
        // This path cannot produce a verified count: the extracted key set is
        // the filter's UPPER BOUND on deletions (some keys may not exist), so a
        // meaningful "rows deleted" number would require the scan it is avoiding.
        // It therefore returns 0. CDC/internal callers don't surface the count
        // and take this fast path.
        //
        // A user-visible `DELETE` surfaces "rows affected" to the
        // client, so it must NOT take the fast path: it falls through to the
        // scan-based path below, which extracts PKs from the LIVE rows the scan
        // matched and thus counts only rows actually removed.
        if self.source == DeletionRequestSource::Cdc {
            match self.try_extract_pks_from_filters(&coerced_filters) {
                Some(ExtractedPkDeletes::Int64(pk_values)) => {
                    tracing::debug!(
                        table = %table_name,
                        count = pk_values.len(),
                        "Fast-path delete: extracted Int64 PK values directly from filters, skipping table scan"
                    );
                    if pk_values.is_empty() {
                        return Ok(None);
                    }
                    let mut delete_sequence = None;
                    let mut staged = StagedPkDelete::new(
                        &self.pk_deletion_strategy,
                        table_name,
                        self.dataset_storage.as_ref(),
                    )?;
                    let row_keys = pk_values.into_iter().map(i64_key).collect();
                    let results = self
                        .write_key_based_chunk_with_shared_sequence(row_keys, &mut delete_sequence)
                        .await?;
                    staged.absorb(
                        results,
                        Self::assigned_delete_sequence(delete_sequence, table_name)?,
                        table_name,
                    )?;
                    return self
                        .prepare_staged_pk_deletions(staged)
                        .map(|prepared| Some(prepared.with_sentinel_count()));
                }
                Some(ExtractedPkDeletes::RowKeys(row_keys)) => {
                    tracing::debug!(
                        table = %table_name,
                        count = row_keys.len(),
                        "Fast-path delete: extracted row keys directly from filters, skipping table scan"
                    );
                    if row_keys.is_empty() {
                        return Ok(None);
                    }
                    let mut delete_sequence = None;
                    let mut staged = StagedPkDelete::new(
                        &self.pk_deletion_strategy,
                        table_name,
                        self.dataset_storage.as_ref(),
                    )?;
                    let results = self
                        .write_key_based_chunk_with_shared_sequence(row_keys, &mut delete_sequence)
                        .await?;
                    staged.absorb(
                        results,
                        Self::assigned_delete_sequence(delete_sequence, table_name)?,
                        table_name,
                    )?;
                    return self
                        .prepare_staged_pk_deletions(staged)
                        .map(|prepared| Some(prepared.with_sentinel_count()));
                }
                None => {}
            }
        }

        // Read only the key and filter columns, and the shown filter's. Filters
        // are pushed to the scan for pruning only and are re-applied exactly
        // below; the shown filter is never pushed, so it selects no file.
        let shown_filter = self.coerced_shown_filter()?;
        let mut read_filters = coerced_filters.clone();
        read_filters.extend(shown_filter.as_ref().map(|shown| shown.filter.clone()));
        let (scan_projection, scan_schema) = self.filtered_delete_projection(&read_filters)?;
        let physical_filters = Self::build_physical_filters(&coerced_filters, &scan_schema)?;
        let shown_rows = ShownRows::plan(shown_filter.as_ref(), &scan_schema)?;
        // Key columns lead the projected batch.
        let projected_pk_indices: Vec<usize> = (0..self.pk_column_indices.len()).collect();

        match &self.pk_deletion_strategy {
            PkDeletionStrategyWithCache::Int64Pk { .. } => {
                let mut pending_pk_values: Vec<i64> =
                    Vec::with_capacity(PK_DELETE_FLUSH_BATCH_SIZE);
                let mut delete_sequence: Option<i64> = None;
                let mut staged = StagedPkDelete::new(
                    &self.pk_deletion_strategy,
                    table_name,
                    self.dataset_storage.as_ref(),
                )?;
                if shown_rows.is_some() {
                    staged.count_shown_keys();
                }

                for source in tables {
                    let scan_plan = self
                        .scan_matching_files(ctx, source, &scan_projection, &coerced_filters)
                        .await?;
                    let mut stream = execute_stream(scan_plan, ctx.task_ctx())?;

                    while let Some(batch_result) = stream.next().await {
                        let batch =
                            self.apply_physical_filters_to_batch(batch_result?, &physical_filters)?;
                        if batch.num_rows() == 0 {
                            continue;
                        }

                        // Drop rows this snapshot's own visibility already retires. A
                        // tombstone newer than the snapshot's threshold means an upsert
                        // superseded this version; tombstoning its KEY would take the row
                        // that replaced it — which never matched the predicate — with it.
                        // One bloom-prefiltered probe per row: no second scan, and nothing
                        // held that the raw scan did not already hold.
                        let shown = shown_rows.as_ref().map(|shown| shown.of(&batch));
                        for (row, pk) in self
                            .extract_int64_pk_values(&batch, &projected_pk_indices)?
                            .into_iter()
                            .enumerate()
                        {
                            if !self.is_live_int64_pk(pk, source) {
                                continue;
                            }
                            if shown.as_ref().is_some_and(|shown| shown.value(row)) {
                                staged.shows_int64(pk);
                            }
                            pending_pk_values.push(pk);
                        }

                        if pending_pk_values.len() >= PK_DELETE_FLUSH_BATCH_SIZE {
                            let chunk_values = std::mem::take(&mut pending_pk_values);
                            let row_keys = chunk_values.into_iter().map(i64_key).collect();
                            let results = self
                                .write_key_based_chunk_with_shared_sequence(
                                    row_keys,
                                    &mut delete_sequence,
                                )
                                .await?;
                            staged.absorb(
                                results,
                                Self::assigned_delete_sequence(delete_sequence, table_name)?,
                                table_name,
                            )?;
                        }
                    }
                }

                if !pending_pk_values.is_empty() {
                    let chunk_values = std::mem::take(&mut pending_pk_values);
                    let row_keys = chunk_values.into_iter().map(i64_key).collect();
                    let results = self
                        .write_key_based_chunk_with_shared_sequence(row_keys, &mut delete_sequence)
                        .await?;
                    staged.absorb(
                        results,
                        Self::assigned_delete_sequence(delete_sequence, table_name)?,
                        table_name,
                    )?;
                }
                self.note_shown_filter_asks(shown_rows.as_ref());
                if delete_sequence.is_none() {
                    return Ok(None);
                }
                self.prepare_staged_pk_deletions(staged).map(Some)
            }
            PkDeletionStrategyWithCache::RowConverterBased { .. } => {
                let Some(row_converter) = self.pk_row_converter.as_ref() else {
                    return Err(Error::Internal {
                        table: table_name.clone(),
                        message: "RowConverter not available for RowConverterBased strategy"
                            .to_string(),
                    });
                };

                let mut pending_row_keys: Vec<Box<[u8]>> =
                    Vec::with_capacity(PK_DELETE_FLUSH_BATCH_SIZE);
                let mut delete_sequence: Option<i64> = None;
                let mut staged = StagedPkDelete::new(
                    &self.pk_deletion_strategy,
                    table_name,
                    self.dataset_storage.as_ref(),
                )?;
                if shown_rows.is_some() {
                    staged.count_shown_keys();
                }

                for source in tables {
                    let scan_plan = self
                        .scan_matching_files(ctx, source, &scan_projection, &coerced_filters)
                        .await?;
                    let mut stream = execute_stream(scan_plan, ctx.task_ctx())?;

                    while let Some(batch_result) = stream.next().await {
                        let batch =
                            self.apply_physical_filters_to_batch(batch_result?, &physical_filters)?;
                        if batch.num_rows() == 0 {
                            continue;
                        }

                        // See the Int64 branch: this snapshot's threshold is what tells
                        // a superseded version from the row that replaced it.
                        let shown = shown_rows.as_ref().map(|shown| shown.of(&batch));
                        for (row, key) in
                            Self::extract_row_keys(&batch, &projected_pk_indices, row_converter)?
                                .into_iter()
                                .enumerate()
                        {
                            if !self.is_live_row_key(&key, source) {
                                continue;
                            }
                            if shown.as_ref().is_some_and(|shown| shown.value(row)) {
                                staged.shows_row_key(&key);
                            }
                            pending_row_keys.push(key);
                        }

                        if pending_row_keys.len() >= PK_DELETE_FLUSH_BATCH_SIZE {
                            let chunk_keys = std::mem::take(&mut pending_row_keys);
                            let results = self
                                .write_key_based_chunk_with_shared_sequence(
                                    chunk_keys,
                                    &mut delete_sequence,
                                )
                                .await?;
                            staged.absorb(
                                results,
                                Self::assigned_delete_sequence(delete_sequence, table_name)?,
                                table_name,
                            )?;
                        }
                    }
                }

                if !pending_row_keys.is_empty() {
                    let chunk_keys = std::mem::take(&mut pending_row_keys);
                    let results = self
                        .write_key_based_chunk_with_shared_sequence(
                            chunk_keys,
                            &mut delete_sequence,
                        )
                        .await?;
                    staged.absorb(
                        results,
                        Self::assigned_delete_sequence(delete_sequence, table_name)?,
                        table_name,
                    )?;
                }
                self.note_shown_filter_asks(shown_rows.as_ref());
                if delete_sequence.is_none() {
                    return Ok(None);
                }
                self.prepare_staged_pk_deletions(staged).map(Some)
            }
            PkDeletionStrategyWithCache::PositionBased { .. } => {
                unreachable!(
                    "PositionBased strategy should have returned early via delete_filtered_rows_position_based"
                )
            }
        }
    }

    pub(crate) async fn prepare_delete(
        &self,
    ) -> super::super::Result<Option<PreparedDeletionPublish>> {
        let ctx = SessionContext::new_with_config_rt(
            util::session_state::session_config(),
            Arc::clone(&self.runtime_env),
        );
        let mut all_tables = vec![self.capture_main_scan_source().await?];
        all_tables.extend(self.additional_scan_tables.iter().cloned());
        if self.filters.is_empty() && self.pk_deletion_strategy.is_position_based() {
            Err(self.delete_all_by_position_unsupported())
        } else if self.pk_deletion_strategy.is_position_based() {
            // As in `delete_from`: a position tombstone can only hide the version it
            // matched, so the per-snapshot visibility rules carry nothing for it.
            let position_tables: Vec<DeleteScanTable> = all_tables
                .iter()
                .map(|source| source.table.clone())
                .collect();
            self.prepare_delete_filtered_rows_position_based(&ctx, &position_tables)
                .await
        } else {
            self.prepare_delete_filtered_rows_from_tables(&ctx, &all_tables)
                .await
        }
    }

    /// Attempt to extract primary key values directly from the deletion filters,
    /// without scanning any data files.
    ///
    /// Expects a single filter expr and recognizes the following filter shapes:
    ///
    /// - **Single PK**: `pk_col IN (v1, v2, ...)` — a flat `Expr::InList`.
    /// - **Composite PK (OR-of-AND)**: A balanced OR tree of AND-equality
    ///   conjunctions, e.g. `(pk1 = a AND pk2 = b) OR (pk1 = c AND pk2 = d)`.
    /// - **Composite PK (tuple-IN)**: `(pk1, pk2, ...) IN ((a, b, ...), (c, d, ...))`.
    fn try_extract_pks_from_filters(&self, filters: &[Expr]) -> Option<ExtractedPkDeletes> {
        if filters.len() != 1 {
            return None;
        }
        let filter = &filters[0];
        let pk_columns = &self.table_metadata.primary_key;

        match &self.pk_deletion_strategy {
            PkDeletionStrategyWithCache::Int64Pk { .. } => {
                if pk_columns.len() != 1 {
                    return None;
                }
                pk_filter_extract::try_extract_int64_in_list(filter, &pk_columns[0])
                    .map(ExtractedPkDeletes::Int64)
            }
            PkDeletionStrategyWithCache::RowConverterBased { .. } => {
                let row_converter = self.pk_row_converter.as_ref()?;
                // Single non-Int64 PK - try InList first.
                if pk_columns.len() == 1 {
                    let pk_idx = *self.pk_column_indices.first()?;
                    let target_type = self.schema.field(pk_idx).data_type();
                    if let Some(keys) = pk_filter_extract::try_extract_in_list_row_keys(
                        filter,
                        &pk_columns[0],
                        target_type,
                        row_converter,
                    ) {
                        return Some(ExtractedPkDeletes::RowKeys(keys));
                    }
                }
                // Composite PK — balanced OR-of-AND equality tree or tuple-IN of struct literals.
                let pk_target_types: Vec<&arrow_schema::DataType> = self
                    .pk_column_indices
                    .iter()
                    .map(|&idx| self.schema.field(idx).data_type())
                    .collect();
                if let Some(keys) = pk_filter_extract::try_extract_tuple_in_pk_keys(
                    filter,
                    pk_columns,
                    &pk_target_types,
                    row_converter,
                ) {
                    return Some(ExtractedPkDeletes::RowKeys(keys));
                }
                pk_filter_extract::try_extract_or_of_and_pk_keys(
                    filter,
                    pk_columns,
                    &pk_target_types,
                    row_converter,
                )
                .map(ExtractedPkDeletes::RowKeys)
            }
            PkDeletionStrategyWithCache::PositionBased { .. } => None,
        }
    }

    fn coerce_filters_for_schema(&self) -> super::super::Result<Vec<Expr>> {
        let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let mut coerced_filters = Vec::with_capacity(self.filters.len());

        for filter in &self.filters {
            let mut rewriter = TypeCoercionRewriter::new(&df_schema);
            coerced_filters.push(filter.clone().rewrite(&mut rewriter)?.data);
        }

        Ok(coerced_filters)
    }

    /// A plan reading `projection` of the files of `source` that may hold a row
    /// `filters` match ([`DeleteScanTable::scan`]).
    async fn scan_matching_files(
        &self,
        ctx: &SessionContext,
        source: &DeleteScanSource,
        projection: &Vec<usize>,
        filters: &[Expr],
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let scan = source
            .table
            .scan(&ctx.state(), Some(projection), filters)
            .await?;
        tracing::debug!(
            table_path = %source.table.path(),
            files_read = scan.files_read,
            files_skipped = scan.files_skipped,
            "Key delete scan planned for table"
        );
        #[cfg(test)]
        self.tally_delete_scan_files(scan.files_read, scan.files_skipped);
        Ok(scan.plan)
    }

    /// Says how often a delete that has scanned its files asked its shown
    /// filter, and of how many rows.
    pub(super) fn note_shown_filter_asks(&self, shown: Option<&ShownRows>) {
        let Some(shown) = shown else {
            return;
        };
        let asks = shown.asks();
        tracing::debug!(
            table = %self.table_metadata.table_name,
            evaluations = asks.evaluations,
            rows = asks.rows,
            "Delete asked its shown filter of the rows it matched"
        );
        #[cfg(test)]
        if let Some(owner) = &self.owner {
            owner.tally_delete_shown_filter_asks(asks);
        }
    }

    /// Count the files a delete reads and skips, for tests of the table that
    /// owns this sink.
    #[cfg(test)]
    pub(super) fn tally_delete_scan_files(&self, read: usize, skipped: usize) {
        if let Some(owner) = &self.owner {
            owner.tally_delete_scan_files(read, skipped);
        }
    }

    /// Projection for a filtered delete scan: key columns first, then any other
    /// column the filters reference.
    fn filtered_delete_projection(
        &self,
        filters: &[Expr],
    ) -> super::super::Result<(Vec<usize>, SchemaRef)> {
        let mut projection = self.pk_column_indices.clone();
        for filter in filters {
            for column in filter.column_refs() {
                let index = self.schema.index_of(&column.name)?;
                if !projection.contains(&index) {
                    projection.push(index);
                }
            }
        }
        let schema = Arc::new(self.schema.project(&projection)?);
        Ok((projection, schema))
    }

    fn build_physical_filters(
        filters: &[Expr],
        schema: &SchemaRef,
    ) -> super::super::Result<Vec<Arc<dyn PhysicalExpr>>> {
        let df_schema = DFSchema::try_from(Arc::clone(schema))?;
        let execution_props = ExecutionProps::new();

        let physical_filters = filters
            .iter()
            .map(|filter| create_physical_expr(filter, &df_schema, &execution_props, &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default()))
            .collect::<datafusion_common::Result<Vec<_>>>()?;

        Ok(physical_filters)
    }

    fn apply_physical_filters_to_batch(
        &self,
        mut batch: arrow::record_batch::RecordBatch,
        physical_filters: &[Arc<dyn PhysicalExpr>],
    ) -> super::super::Result<arrow::record_batch::RecordBatch> {
        let table_name = &self.table_metadata.table_name;

        for filter in physical_filters {
            if batch.num_rows() == 0 {
                break;
            }

            let filter_value = filter.evaluate(&batch)?;
            let filter_array = filter_value.into_array(batch.num_rows())?;
            let filter_array = filter_array
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: format!(
                        "Filter expression did not evaluate to BooleanArray, got {:?}",
                        filter_array.data_type()
                    ),
                })?;

            batch = arrow::compute::filter_record_batch(&batch, filter_array)?;
        }

        Ok(batch)
    }

    async fn write_key_based_chunk_with_shared_sequence(
        &self,
        row_keys: Vec<Box<[u8]>>,
        delete_sequence: &mut Option<i64>,
    ) -> super::super::Result<Vec<DeletionVectorWriteResult>> {
        if row_keys.is_empty() {
            return Ok(Vec::new());
        }
        let sequence = if let Some(sequence) = delete_sequence {
            *sequence
        } else {
            let sequence = super::super::table::reserve_sequences_in(
                &self.seq_allocator,
                &self.catalog,
                &self.table_metadata.table_id,
                &self.table_metadata.table_name,
                1,
            )
            .await?;
            *delete_sequence = Some(sequence);
            sequence
        };
        let mut metadata = self.table_metadata.clone();
        metadata.current_sequence_number = sequence;
        DeletionVectorWriter::new(&metadata, self.dataset_storage.as_ref())
            .write(vec![DeletionVectorWriteSpec::new_key_based(row_keys)])
            .await
    }

    /// The publish of `staged`. Its count of shown rows is the keys a scan
    /// showed ([`ShownKeys`]), or every key for a delete with no shown filter.
    fn prepare_staged_pk_deletions(
        &self,
        mut staged: StagedPkDelete,
    ) -> super::super::Result<PreparedDeletionPublish> {
        let count = |rows: usize, what: &str| {
            convert_to_u64_box(rows, what).map_err(|error| Error::Internal {
                table: self.table_metadata.table_name.clone(),
                message: error.to_string(),
            })
        };
        let deleted_count = count(staged.new_count(), "deleted row count")?;
        let shown_count = match staged.shown_count() {
            Some(shown) => count(shown, "deleted shown row count")?,
            None => deleted_count,
        };
        let (delete_files, publish) = match &mut staged {
            StagedPkDelete::Int64 {
                new_pks,
                delete_sequence,
                delete_files,
                ..
            } => (
                std::mem::take(delete_files),
                PreparedDeletionCache::Int64 {
                    pks: std::mem::take(new_pks),
                    sequence: *delete_sequence,
                },
            ),
            StagedPkDelete::RowKeys {
                new_keys,
                delete_sequence,
                delete_files,
                ..
            } => (
                std::mem::take(delete_files),
                PreparedDeletionCache::RowKeys {
                    keys: std::mem::take(new_keys),
                    sequence: *delete_sequence,
                },
            ),
        };
        Ok(PreparedDeletionPublish {
            strategy: self.pk_deletion_strategy.clone(),
            table_memory: Arc::clone(&self.table_memory),
            delete_files,
            publish,
            removed_data_files: crate::catalog::RemovedDataFiles::default(),
            deleted_count,
            shown_count,
            names_every_filter_key: false,
            cleanup_armed: true,
            commit_in_flight: None,
            scan_input_version: self.scan_input_version.as_ref().map(Arc::clone),
            storage: self.dataset_storage.clone(),
        })
    }
}

#[async_trait]
impl DeletionSink for CayenneDeletionSink {
    async fn delete_from(
        &self,
        _context: Arc<TaskContext>,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        // Acquire write lock (if provided) to prevent racing with concurrent inserts or catalog refreshes.
        // When called from within write_all_append (e.g. retention filters), the caller already
        // holds the lock, so write_lock is None to avoid deadlocking the non-reentrant mutex.
        let _write_guard = match &self.write_lock {
            Some(lock) => Some(lock.lock().await),
            None => None,
        };
        if let Some(flag) = &self.publication_outcome_unknown {
            super::super::table::ensure_outcome_known(
                flag,
                &self.table_metadata.table_name,
                crate::metastore_layout::is_object_native_data_path(&self.table_metadata.path),
            )?;
        }

        let ctx = SessionContext::new_with_config_rt(
            util::session_state::session_config(),
            Arc::clone(&self.runtime_env),
        );

        // Collect all tables to scan: main listing table + the extra tables
        // (protected snapshots and, for cold-tier tables, the cold-tier files).
        let mut all_tables = vec![self.capture_main_scan_source().await?];
        all_tables.extend(self.additional_scan_tables.iter().cloned());

        if self.filters.is_empty() && self.pk_deletion_strategy.is_position_based() {
            return Err(Box::new(self.delete_all_by_position_unsupported()));
        }
        let prepared = if self.pk_deletion_strategy.is_position_based() {
            // A position tombstone names a file and row position, so it can only ever
            // hide the version it matched — the per-snapshot thresholds that keep a key
            // tombstone off a live row carry nothing for it.
            let position_tables: Vec<DeleteScanTable> = all_tables
                .iter()
                .map(|source| source.table.clone())
                .collect();
            return self
                .delete_filtered_rows_position_based(&ctx, &position_tables)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>);
        } else {
            self.prepare_delete_filtered_rows_from_tables(&ctx, &all_tables)
                .await
        }
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;

        let Some(mut prepared) = prepared else {
            return Ok(0);
        };
        prepared.catalog_commit_started(
            &self.catalog,
            &self.table_metadata.table_id,
            self.publication_outcome_unknown.as_ref(),
        );
        if let Err(error) = self
            .catalog
            .add_delete_files(prepared.delete_files().to_vec())
            .await
        {
            prepared.catalog_commit_returned_error();
            return Err(Box::new(error));
        }
        let deleted = prepared.deleted_count();
        prepared.mark_catalog_committed();
        prepared
            .publish()
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow::array::{BooleanArray, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use std::ops::Div;

    use arrow::array::{Array, AsArray};
    use datafusion::logical_expr::{Expr, cast, col, lit, not};
    use datafusion::prelude::SessionContext;
    use datafusion_common::{DFSchema, ScalarValue};
    use datafusion_physical_expr::PhysicalExpr;

    use super::{
        AnsweredForNoRow, ShownFilter, ShownFilterAsks, ShownFilterShape, ShownKeys, ShownRows,
        StatementShownFilter, TypeCoercionRewriter, counted_where_a_cast_fails, reads_text_as_text,
        rows_asked_in_halves, try_cast_is_null_where_it_fails,
    };

    /// 2020-01-01T00:00:00Z.
    const CUTOFF_NANOS: i64 = 1_577_836_800_000_000_000;

    /// `time`, read as a timestamp, is 2020-01-01 or later. It is NULL for a
    /// row with no time and fails on a time that is no timestamp.
    fn is_2020_or_later(time: Expr) -> Expr {
        let cutoff = ScalarValue::TimestampNanosecond(Some(CUTOFF_NANOS), None);
        cast(time, DataType::Timestamp(TimeUnit::Nanosecond, None)).gt_eq(lit(cutoff))
    }

    fn planned(schema: &Arc<Schema>, filter: &Expr) -> Arc<dyn PhysicalExpr> {
        SessionContext::new()
            .create_physical_expr(
                filter.clone(),
                &DFSchema::try_from(Arc::clone(schema)).expect("schema"),
            )
            .expect("plan the filter")
    }

    fn keeps_2020_and_later(schema: &Arc<Schema>, time: Expr) -> Arc<dyn PhysicalExpr> {
        planned(schema, &is_2020_or_later(time))
    }

    fn shown_filter(schema: &Arc<Schema>, filter: &Expr) -> ShownFilter {
        let types = DFSchema::try_from(Arc::clone(schema)).expect("schema");
        ShownFilter::plan(
            &StatementShownFilter::new(filter.clone()),
            &types,
            |filter| Ok::<_, datafusion_common::DataFusionError>(Some(planned(schema, filter))),
        )
        .expect("plan the filter")
        .expect("a filter")
    }

    /// The rows a delete counts by `filter`, from the filter asked of each row
    /// alone: it is TRUE for the row, or fails.
    fn counted_one_by_one(filter: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> BooleanArray {
        let counted: Vec<bool> = (0..batch.num_rows())
            .map(|row| {
                let row = batch.slice(row, 1);
                match filter.evaluate(&row).and_then(|value| value.into_array(1)) {
                    Ok(value) => {
                        let value = value.as_boolean();
                        value.is_valid(0) && value.value(0)
                    }
                    Err(_) => true,
                }
            })
            .collect();
        BooleanArray::from(counted)
    }

    /// `count` times of every kind, in an order `seed` fixes.
    fn mixed_times(seed: u64, count: usize) -> Vec<Option<&'static str>> {
        const KINDS: [Option<&str>; 12] = [
            Some("2031-05-01T12:00:00Z"),
            Some("2020-01-01T00:00:00Z"),
            Some("2019-12-31T23:59:59Z"),
            Some("1999-05-01T12:00:00Z"),
            None,
            Some("not-a-date"),
            Some("2020-02-30T00:00:00Z"),
            Some("2031-13-01T00:00:00Z"),
            Some("1abc"),
            Some(""),
            Some(" 2031-05-01T12:00:00Z"),
            Some("yesterday"),
        ];
        let mut state = seed;
        (0..count)
            .map(|row| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                // Every kind is in the first rows, whatever the seed.
                let kind = if row < KINDS.len() {
                    row
                } else {
                    usize::try_from(state >> 33).expect("31 bits") % KINDS.len()
                };
                KINDS[kind]
            })
            .collect()
    }

    fn rows(times: &[Option<&str>]) -> RecordBatch {
        rows_with(times, &vec![None; times.len()])
    }

    /// Rows of ids from 0, each with a `time` and an `other` text.
    fn rows_with(times: &[Option<&str>], others: &[Option<&str>]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("time", DataType::Utf8, true),
            Field::new("other", DataType::Utf8, true),
        ]));
        let ids: Vec<i64> = (0_i64..).take(times.len()).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(times.to_vec())),
                Arc::new(StringArray::from(others.to_vec())),
            ],
        )
        .expect("rows")
    }

    /// The answers for all of `batch`, after checking that each row asked
    /// alone, and each part of the rows, has the same.
    fn counted(filter: &ShownFilter, batch: &RecordBatch) -> BooleanArray {
        let all = filter.counts(batch, &AtomicU64::new(0));
        for row in 0..batch.num_rows() {
            assert_eq!(
                filter.counts(&batch.slice(row, 1), &AtomicU64::new(0)),
                all.slice(row, 1),
                "row {row} asked alone"
            );
            assert_eq!(
                filter.counts(
                    &batch.slice(row, batch.num_rows() - row),
                    &AtomicU64::new(0)
                ),
                all.slice(row, batch.num_rows() - row),
                "the rows from row {row}"
            );
        }
        all
    }

    /// Each row is answered for itself, in row order: a row the filter fails
    /// on counts, whatever the rows beside it, and a row the filter is FALSE or
    /// NULL for does not. So it is for the filter asked of halves of the rows,
    /// and for the filter asked in the form whose casts answer NULL.
    #[test]
    fn a_row_the_shown_filter_fails_on_counts_and_decides_no_other_row() {
        const AFTER: &str = "2021-06-01T00:00:00";
        const BEFORE: &str = "2019-06-01T00:00:00";
        let cases: [(&[Option<&str>], &[bool]); 6] = [
            (&[], &[]),
            (&[Some("not-a-date")], &[true]),
            (&[None], &[false]),
            (&[Some(BEFORE), Some("not-a-date")], &[false, true]),
            (
                &[
                    Some(BEFORE),
                    Some(AFTER),
                    None,
                    Some(BEFORE),
                    Some(AFTER),
                    Some("2020-02-30T00:00:00"),
                    Some(BEFORE),
                    None,
                    Some(AFTER),
                ],
                &[false, true, false, false, true, true, false, false, true],
            ),
            (
                &[
                    Some("yesterday"),
                    Some(BEFORE),
                    Some("2020-13-01T00:00:00"),
                    Some("not-a-date"),
                    Some(AFTER),
                    None,
                    Some("not-a-date"),
                ],
                &[true, false, true, true, true, false, true],
            ),
        ];
        for (times, shown) in cases {
            let batch = rows(times);
            let filter = keeps_2020_and_later(&batch.schema(), col("time"));
            assert_eq!(
                rows_asked_in_halves(&filter, &batch, &AtomicU64::new(0)).shown,
                BooleanArray::from(shown.to_vec()),
                "the rows of times {times:?}, asked in halves"
            );
            assert_eq!(
                shown_filter(&batch.schema(), &is_2020_or_later(col("time")))
                    .counts(&batch, &AtomicU64::new(0)),
                BooleanArray::from(shown.to_vec()),
                "the rows of times {times:?}"
            );
        }
    }

    /// One row that cannot be read among `n` costs about `2 * log2(n)` more
    /// askings, and `n` rows that cannot be read cost `2 * n`.
    #[test]
    fn the_shown_filter_is_asked_of_halves_of_the_rows_it_fails_on() {
        let asks = |times: &[Option<&str>]| {
            let batch = rows(times);
            let filter = keeps_2020_and_later(&batch.schema(), col("time"));
            let evaluations = AtomicU64::new(0);
            let asked = rows_asked_in_halves(&filter, &batch, &evaluations);
            assert!(
                asked.failure_with_no_row.is_none(),
                "{:?}",
                asked.failure_with_no_row
            );
            (
                asked.shown.true_count(),
                evaluations.load(Ordering::Relaxed),
            )
        };
        let readable = vec![Some("2021-06-01T00:00:00"); 8];
        assert_eq!(asks(&readable), (8, 1));
        let mut one = readable.clone();
        one[5] = Some("not-a-date");
        // All 8, no row, [0, 4), [4, 8), [4, 6), [4], [5], [6, 8).
        assert_eq!(asks(&one), (8, 8));
        // The 15 halves of 8 rows, and no row.
        assert_eq!(asks(&[Some("not-a-date"); 8]), (8, 16));
    }

    /// The warning of a statement whose count cannot be taken by the filter
    /// names the table, the count it reports, that the rows are deleted, where
    /// to report it, and the cause.
    #[test]
    fn the_warning_of_an_uncounted_delete_names_the_table_the_count_and_the_cause() {
        assert_eq!(
            super::uncounted_retention_filter_warning("orders", &"no time in 'x'"),
            "Failed to evaluate the `retention_period` filter of table 'orders' (Cayenne), so the number of rows this DELETE reports includes rows that queries no longer return. Every row the DELETE matches is deleted. This is a bug; report it at https://github.com/spiceai/spiceai/issues. Cause: no time in 'x'"
        );
    }

    /// A part of a statement that counts by a filter failing whatever the rows
    /// are counts every row it is asked of, and the statement has the warning
    /// with the cause: one warning, however many parts and batches met it. A
    /// filter that fails on a row's value alone gives the statement none.
    #[test]
    fn a_shown_filter_that_fails_with_no_row_counts_every_row_and_the_statement_warns() {
        let batch = rows(&[Some("not-a-date"), Some("2019-06-01T00:00:00")]);
        let schema = batch.schema();
        let types = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
        let plan = |statement: &StatementShownFilter| {
            ShownFilter::plan(statement, &types, |filter| {
                Ok::<_, datafusion_common::DataFusionError>(Some(planned(&schema, filter)))
            })
            .expect("plan the filter")
            .expect("a planned filter")
        };

        let fails = StatementShownFilter::new(is_2020_or_later(lit("not-a-date")));
        let part = plan(&fails);
        assert!(part.answers_for_no_row(&schema).is_err());
        assert!(fails.uncounted_warning("orders").is_none());
        assert_eq!(
            part.counts(&batch, &AtomicU64::new(0)),
            BooleanArray::from(vec![true, true])
        );
        let warning = fails.uncounted_warning("orders").expect("a warning");
        assert!(
            warning.starts_with(
                "Failed to evaluate the `retention_period` filter of table 'orders' (Cayenne), so the number of rows this DELETE reports includes rows that queries no longer return."
            ) && warning.contains("Cause: ")
                && warning.contains("not-a-date"),
            "{warning}"
        );
        // A second part of the statement meets the same failure: one warning.
        let second = plan(&fails.written_as(fails.filter().clone()));
        assert_eq!(
            second.counts(&batch, &AtomicU64::new(0)),
            BooleanArray::from(vec![true, true])
        );
        assert_eq!(fails.uncounted_warning("orders"), Some(warning));

        // One row alone is asked of no row too, and so is a filter with no
        // cast, which has one form.
        let one_row = batch.slice(1, 1);
        let fails = StatementShownFilter::new(is_2020_or_later(lit("not-a-date")));
        assert_eq!(
            plan(&fails).counts(&one_row, &AtomicU64::new(0)),
            BooleanArray::from(vec![true])
        );
        assert!(fails.uncounted_warning("orders").is_some());
        let no_cast =
            datafusion::functions::datetime::expr_fn::to_timestamp(vec![lit("not-a-date")])
                .lt_eq(lit(ScalarValue::TimestampNanosecond(Some(0), None)));
        for rows in [&batch, &one_row] {
            let fails = StatementShownFilter::new(no_cast.clone());
            assert_eq!(
                plan(&fails).counts(rows, &AtomicU64::new(0)).true_count(),
                rows.num_rows()
            );
            assert!(
                fails
                    .uncounted_warning("orders")
                    .is_some_and(|warning| warning.contains("not-a-date")),
                "{} rows",
                rows.num_rows()
            );
        }

        let answers = StatementShownFilter::new(is_2020_or_later(col("time")));
        let part = plan(&answers);
        part.answers_for_no_row(&schema)
            .expect("a filter that fails on a value alone answers for no row");
        assert_eq!(
            part.counts(&batch, &AtomicU64::new(0)),
            BooleanArray::from(vec![true, false])
        );
        assert!(answers.uncounted_warning("orders").is_none());
    }

    /// A filter that fails whatever the rows are counts every row, is asked
    /// of no half of them, and its failure with no row to ask is returned.
    #[test]
    fn a_shown_filter_that_fails_with_no_row_counts_every_row() {
        let batch = rows(&[Some("2019-06-01T00:00:00"), None, Some("not-a-date"), None]);
        let filter = keeps_2020_and_later(&batch.schema(), lit("not-a-date"));
        let evaluations = AtomicU64::new(0);
        let asked = rows_asked_in_halves(&filter, &batch, &evaluations);
        assert_eq!(asked.shown, BooleanArray::from(vec![true; 4]));
        assert!(asked.failed);
        assert_eq!(evaluations.load(Ordering::Relaxed), 2);
        let cause = asked
            .failure_with_no_row
            .expect("the failure with no row to ask");
        assert!(cause.to_string().contains("not-a-date"), "{cause}");
    }

    /// A filter that fails on a cast is asked twice, however many rows it
    /// fails on, and a filter that fails on no row once.
    #[test]
    fn a_shown_filter_that_fails_on_a_cast_is_asked_twice() {
        let asks = |times: &[Option<&str>]| {
            let batch = rows(times);
            let filter = shown_filter(&batch.schema(), &is_2020_or_later(col("time")));
            let evaluations = AtomicU64::new(0);
            let shown = filter.counts(&batch, &evaluations);
            (shown.true_count(), evaluations.load(Ordering::Relaxed))
        };
        let readable = vec![Some("2021-06-01T00:00:00"); 8];
        assert_eq!(asks(&readable), (8, 1));
        let mut one = readable.clone();
        one[5] = Some("not-a-date");
        assert_eq!(asks(&one), (8, 2));
        assert_eq!(asks(&[Some("not-a-date"); 8]), (8, 2));
        assert_eq!(
            asks(&[Some("not-a-date"), None, Some("2019-06-01T00:00:00")]),
            (1, 2)
        );
    }

    /// The filter a retention period keeps rows by, on a time column of ISO
    /// text, counts each row as the filter asked of that row alone does:
    /// whatever rows are beside it, and however many of them cannot be read.
    #[test]
    fn the_shown_filter_of_a_text_time_counts_each_row_as_asked_alone() {
        const SEED: u64 = 0x0005_eed1_5542;
        let times = mixed_times(SEED, 300);
        let batch = rows(&times);
        let schema = batch.schema();
        let keep = crate::TimeRetentionFilterBuilder::try_new("time", 3600, &schema)
            .expect("retention builder")
            .at(CUTOFF_NANOS + 3_600_000_000_000)
            .keep_filter(&schema)
            .expect("keep filter");
        let alone = counted_one_by_one(&planned(&schema, &keep), &batch);
        // The kinds, in the order `mixed_times` gives its first rows.
        assert_eq!(
            alone.slice(0, 12),
            BooleanArray::from(vec![
                true, true, false, false, true, true, true, true, false, false, false, true
            ]),
            "seed {SEED:#x}: a live time, the cutoff, two expired times, no time, three times that \
             are no timestamp, and three texts that sort before every live time, then `yesterday`"
        );
        let filter = shown_filter(&schema, &keep);
        assert_eq!(counted(&filter, &batch), alone, "seed {SEED:#x}");
        for (start, length) in [(0, 300), (0, 12), (12, 288), (7, 1), (100, 64), (299, 1)] {
            let part = batch.slice(start, length);
            let evaluations = AtomicU64::new(0);
            assert_eq!(
                filter.counts(&part, &evaluations),
                alone.slice(start, length),
                "seed {SEED:#x}: rows {start}..{}",
                start + length
            );
            assert!(
                evaluations.load(Ordering::Relaxed) <= 2,
                "seed {SEED:#x}: rows {start}..{} are asked at most twice",
                start + length
            );
        }
    }

    /// A failure that is no cast's is found by asking halves of the rows, with
    /// or without a cast in the filter: the row it fails on counts, and every
    /// other row has its own answer.
    #[test]
    fn a_shown_filter_that_fails_on_no_cast_is_asked_of_halves() {
        const AFTER: Option<&str> = Some("2021-06-01T00:00:00");
        const BEFORE: Option<&str> = Some("2019-06-01T00:00:00");
        const UNREADABLE: Option<&str> = Some("not-a-date");
        let times = [
            AFTER, AFTER, UNREADABLE, BEFORE, None, AFTER, AFTER, AFTER, AFTER, AFTER, AFTER,
            AFTER, UNREADABLE,
        ];
        let batch = rows(&times);
        let schema = batch.schema();
        // `10 / id > 0` fails for id 0, is TRUE for ids 1 to 10 and FALSE over 10.
        let divides = lit(10_i64).div(col("id")).gt(lit(0_i64));
        let cases = [
            (
                divides.clone(),
                [
                    true, true, true, true, true, true, true, true, true, true, true, false, false,
                ],
            ),
            // Id 2 cannot be read, id 3 is before 2020, id 4 has no time, and for id
            // 12 the division is FALSE whatever its time is.
            (
                is_2020_or_later(col("time")).and(divides),
                [
                    true, true, true, false, false, true, true, true, true, true, true, false,
                    false,
                ],
            ),
        ];
        for (filter, shown) in cases {
            let planned = shown_filter(&schema, &filter);
            assert_eq!(
                counted(&planned, &batch),
                BooleanArray::from(shown.to_vec()),
                "`{filter}`"
            );
            let evaluations = AtomicU64::new(0);
            planned.counts(&batch, &evaluations);
            assert!(
                evaluations.load(Ordering::Relaxed) > 2,
                "`{filter}` is asked of halves"
            );
        }
    }

    /// A row whose time is read and is before the cutoff does not count beside
    /// a row whose time cannot be read, which does.
    #[test]
    fn a_shown_filter_false_for_a_row_stays_false_beside_a_row_it_fails_on() {
        let batch = rows(&[
            Some("2019-06-01T00:00:00"),
            Some("not-a-date"),
            Some("2019-06-01T00:00:00"),
            Some("2021-06-01T00:00:00"),
            Some("2019-06-01T00:00:00"),
        ]);
        let filter = shown_filter(&batch.schema(), &is_2020_or_later(col("time")));
        let evaluations = AtomicU64::new(0);
        assert_eq!(
            filter.counts(&batch, &evaluations),
            BooleanArray::from(vec![false, true, false, true, false])
        );
        assert_eq!(evaluations.load(Ordering::Relaxed), 2);
        counted(&filter, &batch);
    }

    /// Two casts, of two columns, that fail on different rows: each row counts
    /// by its own values. The filter is `time` in 2020 or later AND `other`
    /// in 2020 or later.
    #[test]
    fn a_shown_filter_with_two_casts_counts_each_row_by_its_own_values() {
        const AFTER: Option<&str> = Some("2021-06-01T00:00:00");
        const BEFORE: Option<&str> = Some("2019-06-01T00:00:00");
        const UNREADABLE: Option<&str> = Some("not-a-date");
        // (time, other, counted)
        let cases = [
            // Both read.
            (AFTER, AFTER, true),
            (AFTER, BEFORE, false),
            (BEFORE, AFTER, false),
            // One cast fails, and the answer rests on it.
            (UNREADABLE, AFTER, true),
            (AFTER, UNREADABLE, true),
            // Both fail.
            (UNREADABLE, UNREADABLE, true),
            // One cast fails, and the other half is FALSE whatever it would read.
            (BEFORE, UNREADABLE, false),
            (UNREADABLE, BEFORE, false),
            // No time, with every value read: NULL, as a scan drops it.
            (None, AFTER, false),
            // No time, beside a value that cannot be read: not TRUE whatever it would
            // read, and counted, as the filter cannot tell that.
            (None, UNREADABLE, true),
        ];
        let times: Vec<Option<&str>> = cases.iter().map(|(time, _, _)| *time).collect();
        let others: Vec<Option<&str>> = cases.iter().map(|(_, other, _)| *other).collect();
        let shown: Vec<bool> = cases.iter().map(|(_, _, shown)| *shown).collect();
        let batch = rows_with(&times, &others);
        let filter = shown_filter(
            &batch.schema(),
            &is_2020_or_later(col("time")).and(is_2020_or_later(col("other"))),
        );
        let evaluations = AtomicU64::new(0);
        assert_eq!(
            filter.counts(&batch, &evaluations),
            BooleanArray::from(shown)
        );
        assert_eq!(evaluations.load(Ordering::Relaxed), 2);
        counted(&filter, &batch);
    }

    /// The filter's casts, as timestamps or numbers, for the tests of filters
    /// that read a cast through something other than a comparison.
    fn time_read() -> Expr {
        cast(col("time"), DataType::Timestamp(TimeUnit::Nanosecond, None))
    }

    fn timestamp(nanos: i64) -> Expr {
        lit(ScalarValue::TimestampNanosecond(Some(nanos), None))
    }

    /// A filter that reads a cast through anything but a comparison is asked
    /// itself, row by row where it fails: a time that cannot be read fails it
    /// and counts. Read as the NULL of a row with no time, that time would be
    /// answered for, and the row would not count.
    ///
    /// The rows are a time after the cutoff, one before it, no time, and a
    /// time that cannot be read.
    #[test]
    fn a_shown_filter_that_reads_a_cast_through_no_comparison_counts_a_row_it_fails_on() {
        use datafusion::functions::core::expr_fn::coalesce;
        use datafusion::logical_expr::{Operator, binary_expr, when};

        /// 1999-01-01T00:00:00Z.
        const BEFORE_NANOS: i64 = 915_148_800_000_000_000;
        let batch = rows(&[
            Some("2021-06-01T00:00:00"),
            Some("2019-06-01T00:00:00"),
            None,
            Some("not-a-date"),
        ]);
        let schema = batch.schema();
        let cutoff = || timestamp(CUTOFF_NANOS);
        // (the filter, the rows it counts)
        let cases = [
            (time_read().is_not_null(), [true, true, false, true]),
            (time_read().is_null(), [false, false, true, true]),
            // As the simplifier every filter of a table goes through writes a
            // `COALESCE`: a `CASE`. A `COALESCE` is planned in no other form.
            (
                util::expr::simplify_expr(
                    coalesce(vec![time_read(), timestamp(BEFORE_NANOS)]).gt_eq(cutoff()),
                    &schema,
                )
                .expect("simplify"),
                [true, false, false, true],
            ),
            (
                binary_expr(time_read(), Operator::IsDistinctFrom, cutoff()),
                [true, true, true, true],
            ),
            (
                binary_expr(time_read(), Operator::IsNotDistinctFrom, cutoff()),
                [false, false, false, true],
            ),
            (
                when(time_read().gt_eq(cutoff()), lit(true))
                    .otherwise(lit(false))
                    .expect("a CASE"),
                [true, false, false, true],
            ),
            (
                time_read().gt_eq(cutoff()).is_not_true(),
                [false, true, true, true],
            ),
            (
                is_2020_or_later(col("time")).or(time_read().is_null()),
                [true, false, true, true],
            ),
        ];
        let mut counted_fewer = Vec::new();
        for (filter, shown) in &cases {
            let planned_filter = shown_filter(&schema, filter);
            let counts = counted(&planned_filter, &batch);
            assert_eq!(
                counted_one_by_one(&planned(&schema, filter), &batch),
                BooleanArray::from(shown.to_vec()),
                "`{filter}` asked of each row alone"
            );
            if counts != BooleanArray::from(shown.to_vec()) {
                counted_fewer.push(format!("`{filter}` counts {counts:?}, not {shown:?}"));
            }
        }
        assert!(counted_fewer.is_empty(), "{counted_fewer:#?}");
        let types = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
        let not_simplified = coalesce(vec![time_read(), timestamp(BEFORE_NANOS)]).gt_eq(cutoff());
        for filter in cases
            .iter()
            .map(|(filter, _)| filter)
            .chain([&not_simplified])
        {
            assert!(
                counted_where_a_cast_fails(filter, &types).is_none(),
                "`{filter}` has no form whose casts answer NULL"
            );
        }
    }

    /// A cast from one text type to another is no cast a NULL test must not
    /// read: it parses nothing. A filter with such a test keeps the form whose
    /// casts answer NULL, and the same test of a cast that parses does not.
    ///
    /// The rows are a time after the cutoff, a time that cannot be read, and
    /// the same two with no `other` value.
    #[test]
    fn a_shown_filter_that_tests_a_cast_of_text_to_text_for_null_is_asked_twice() {
        let batch = rows_with(
            &[
                Some("2021-06-01T00:00:00"),
                Some("not-a-date"),
                Some("2021-06-01T00:00:00"),
                Some("not-a-date"),
            ],
            &[
                Some("2021-06-01T00:00:00"),
                Some("2021-06-01T00:00:00"),
                None,
                None,
            ],
        );
        let schema = batch.schema();
        let types = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
        let has_other = |read_as: DataType| cast(col("other"), read_as).is_not_null();
        // The time counts where it is in 2020 or later, or cannot be read, and
        // `other` has a value: FALSE for a row with none, whatever its time.
        let shown = BooleanArray::from(vec![true, true, false, false]);

        for text in [DataType::LargeUtf8, DataType::Utf8View, DataType::Utf8] {
            let filter = has_other(text.clone()).and(is_2020_or_later(col("time")));
            let form = counted_where_a_cast_fails(&filter, &types)
                .unwrap_or_else(|| panic!("`{filter}` keeps the form whose casts answer NULL"))
                .to_string();
            assert!(
                form.contains(&format!("CAST(other AS {text}) IS NOT NULL"))
                    && !form.contains("TRY_CAST(other")
                    && form.contains("TRY_CAST(time AS Timestamp(ns))"),
                "the cast of text to text stays a cast, and the time's does not: `{form}`"
            );
            let planned_filter = shown_filter(&schema, &filter);
            assert_eq!(counted(&planned_filter, &batch), shown, "`{filter}`");
            let evaluations = AtomicU64::new(0);
            planned_filter.counts(&batch, &evaluations);
            assert_eq!(evaluations.load(Ordering::Relaxed), 2, "`{filter}`");
        }

        // Every `other` value here is a time, so the cast that parses it
        // fails on no row and the filter counts the same rows.
        let filter = has_other(DataType::Timestamp(TimeUnit::Nanosecond, None))
            .and(is_2020_or_later(col("time")));
        assert!(
            counted_where_a_cast_fails(&filter, &types).is_none(),
            "`{filter}` tests a cast that parses for NULL"
        );
        let planned_filter = shown_filter(&schema, &filter);
        assert_eq!(counted(&planned_filter, &batch), shown, "`{filter}`");
        let evaluations = AtomicU64::new(0);
        planned_filter.counts(&batch, &evaluations);
        assert!(
            evaluations.load(Ordering::Relaxed) > 2,
            "`{filter}` is asked of halves of the rows"
        );
    }

    /// A filter that reads its cast through a comparison, `AND`, `OR` or `NOT`
    /// keeps the form whose casts answer NULL, so a batch with a time that
    /// cannot be read is asked twice. That time fails the filter, and its row
    /// counts.
    ///
    /// The rows are a time after the cutoff, one before it, no time, and a
    /// time that cannot be read; `other` is `a` in each.
    #[test]
    fn a_shown_filter_that_reads_a_cast_through_comparisons_is_asked_twice() {
        let batch = rows_with(
            &[
                Some("2021-06-01T00:00:00"),
                Some("1999-01-01T00:00:00"),
                None,
                Some("not-a-date"),
            ],
            &[Some("a"); 4],
        );
        let schema = batch.schema();
        let types = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
        let cutoff = || timestamp(CUTOFF_NANOS);
        let cases = [
            (time_read().eq(cutoff()), [false, false, false, true]),
            (time_read().not_eq(cutoff()), [true, true, false, true]),
            (time_read().lt(cutoff()), [false, true, false, true]),
            (time_read().lt_eq(cutoff()), [false, true, false, true]),
            (time_read().gt(cutoff()), [true, false, false, true]),
            (time_read().gt_eq(cutoff()), [true, false, false, true]),
            (
                time_read().gt_eq(cutoff()).and(col("other").eq(lit("a"))),
                [true, false, false, true],
            ),
            (
                time_read().gt_eq(cutoff()).or(col("other").eq(lit("b"))),
                [true, false, false, true],
            ),
            (not(time_read().gt_eq(cutoff())), [false, true, false, true]),
        ];
        for (filter, shown) in cases {
            assert!(
                counted_where_a_cast_fails(&filter, &types).is_some(),
                "`{filter}` keeps the form whose casts answer NULL"
            );
            let planned_filter = shown_filter(&schema, &filter);
            assert_eq!(
                counted(&planned_filter, &batch),
                BooleanArray::from(shown.to_vec()),
                "`{filter}`"
            );
            let evaluations = AtomicU64::new(0);
            planned_filter.counts(&batch, &evaluations);
            assert_eq!(evaluations.load(Ordering::Relaxed), 2, "`{filter}`");
        }
    }

    /// Asked of a row alone, a filter answers by the order of its halves: with
    /// the cast first it fails on a time that cannot be read, and with a half
    /// that is FALSE for the row first it never reads the time. A delete's
    /// count does not turn on that order: such a row counts in neither.
    ///
    /// The filter is `time` in 2020 or later AND `other` is `a`.
    #[test]
    fn a_shown_filter_counts_the_same_rows_whichever_half_of_an_and_is_first() {
        const AFTER: Option<&str> = Some("2021-06-01T00:00:00");
        const UNREADABLE: Option<&str> = Some("not-a-date");
        let batch = rows_with(
            &[UNREADABLE, UNREADABLE, AFTER, AFTER, None],
            &[Some("b"), Some("a"), Some("a"), Some("b"), Some("a")],
        );
        let schema = batch.schema();
        let is_a = || col("other").eq(lit("a"));
        let cast_first = is_2020_or_later(col("time")).and(is_a());
        let cast_last = is_a().and(is_2020_or_later(col("time")));

        assert_eq!(
            counted_one_by_one(&planned(&schema, &cast_first), &batch),
            BooleanArray::from(vec![true, true, true, false, false]),
            "asked alone with the cast first, the filter fails on both times that cannot be read"
        );
        assert_eq!(
            counted_one_by_one(&planned(&schema, &cast_last), &batch),
            BooleanArray::from(vec![false, true, true, false, false]),
            "asked alone with the cast last, the filter is FALSE for the first row"
        );
        for filter in [cast_first, cast_last] {
            assert_eq!(
                counted(&shown_filter(&schema, &filter), &batch),
                BooleanArray::from(vec![false, true, true, false, false]),
                "`{filter}`"
            );
        }
    }

    /// A text and a date of each kind, read as each kind of timestamp.
    fn casts_to_timestamps() -> Vec<(DataType, DataType)> {
        let mut casts = Vec::new();
        for read in [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Date32,
            DataType::Date64,
        ] {
            for unit in [
                TimeUnit::Second,
                TimeUnit::Millisecond,
                TimeUnit::Microsecond,
                TimeUnit::Nanosecond,
            ] {
                for zone in [None, Some("UTC"), Some("+02:00")] {
                    casts.push((
                        read.clone(),
                        DataType::Timestamp(unit, zone.map(Into::into)),
                    ));
                }
            }
        }
        casts
    }

    /// [`try_cast_is_null_where_it_fails`] of the cast that reads a `read`
    /// as a `read_as`.
    fn answers_null_where_it_fails(read: &DataType, read_as: &DataType) -> bool {
        let types = DFSchema::try_from(Schema::new(vec![Field::new("v", read.clone(), true)]))
            .expect("schema");
        let Expr::Cast(cast) = cast(col("v"), read_as.clone()) else {
            panic!("a cast");
        };
        try_cast_is_null_where_it_fails(&cast, &types)
    }

    /// The casts a delete lets answer NULL where they fail read a text as a
    /// timestamp. No other cast is one: not the cast that reads a date, nor
    /// one to a number, nor one from a timestamp.
    #[test]
    fn the_casts_that_answer_null_where_they_fail_read_a_text_as_a_timestamp() {
        for (read, read_as) in casts_to_timestamps() {
            assert_eq!(
                answers_null_where_it_fails(&read, &read_as),
                !matches!(read, DataType::Date32 | DataType::Date64),
                "{read} as {read_as}"
            );
        }
        let nanoseconds = DataType::Timestamp(TimeUnit::Nanosecond, None);
        for (read, read_as) in [
            (DataType::Utf8, DataType::Int64),
            (DataType::Utf8, DataType::Date32),
            (DataType::Int64, nanoseconds.clone()),
            (DataType::Float64, nanoseconds.clone()),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                nanoseconds,
            ),
            (DataType::Date32, DataType::Date64),
            (DataType::Float64, DataType::Int64),
        ] {
            assert!(
                !answers_null_where_it_fails(&read, &read_as),
                "{read} as {read_as}"
            );
        }
    }

    /// `TRY_CAST` is NULL for exactly the values a cast fails on, and is the
    /// cast's value for every other, for each cast a delete lets answer NULL
    /// where it fails ([`try_cast_is_null_where_it_fails`]), and whether it is
    /// asked of a value alone or of all of them.
    ///
    /// A timestamp counts nanoseconds from 1677-09-21T00:12:43.145224192 to
    /// 2262-04-11T23:47:16.854775807. The values are texts of those ends, of
    /// the nanoseconds next past them, of 9999-12-31 and of the year 1, texts
    /// that are no time, and no value. The values a cast with no zone or in
    /// UTC fails on come from that calendar, not from the cast.
    #[test]
    fn try_cast_is_null_for_exactly_the_values_the_cast_fails_on() {
        use arrow::array::{ArrayRef, Date64Array};
        use datafusion::logical_expr::try_cast;

        const TEXTS: [Option<&str>; 14] = [
            Some("2262-04-11T23:47:16.854775807"),
            Some("2262-04-11T23:47:16.854775808"),
            Some("1677-09-21T00:12:43.145224192"),
            Some("1677-09-21T00:12:43.145224191"),
            Some("2262-04-12T00:00:00"),
            Some("9999-12-31T23:59:59"),
            Some("0001-01-01T00:00:00"),
            Some("2020-01-01T00:00:00"),
            Some("2020-01-01T00:00:00+02:00"),
            Some("2020-01-01"),
            Some("not-a-date"),
            Some(""),
            Some("2020-02-30T00:00:00"),
            None,
        ];
        /// The texts no timestamp of any unit reads, and the ones past its
        /// nanoseconds.
        const NO_TIME: [usize; 3] = [10, 11, 12];
        const NO_NANOSECONDS: [usize; 8] = [1, 3, 4, 5, 6, 10, 11, 12];
        // 2262-04-11, 2262-04-12 and 9999-12-31, for a `Date64` should its cast
        // become one of these.
        const MILLISECONDS: [Option<i64>; 5] = [
            Some(9_223_286_400_000),
            Some(9_223_372_800_000),
            Some(253_402_214_400_000),
            Some(0),
            None,
        ];

        let mut casts = 0;
        for (read, read_as) in casts_to_timestamps() {
            if !answers_null_where_it_fails(&read, &read_as) {
                continue;
            }
            casts += 1;
            let case = format!("{read} as {read_as}");
            let DataType::Timestamp(unit, zone) = &read_as else {
                panic!("{case}: a timestamp");
            };
            let values: ArrayRef = match &read {
                DataType::Date64 => Arc::new(Date64Array::from(MILLISECONDS.to_vec())),
                text => arrow::compute::cast(&StringArray::from(TEXTS.to_vec()), text)
                    .expect("texts of the type"),
            };
            let schema = Arc::new(Schema::new(vec![Field::new("v", read.clone(), true)]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values]).expect("values");
            let strict = planned(&schema, &cast(col("v"), read_as.clone()));
            let lenient = planned(&schema, &try_cast(col("v"), read_as.clone()));
            let of_all = lenient
                .evaluate(&batch)
                .and_then(|tried| tried.into_array(batch.num_rows()))
                .unwrap_or_else(|error| panic!("{case}: TRY_CAST fails: {error}"));

            let mut fails = Vec::new();
            for value in 0..batch.num_rows() {
                let alone = batch.slice(value, 1);
                let tried = ScalarValue::try_from_array(&of_all, value).expect("a value");
                let tried_alone = lenient
                    .evaluate(&alone)
                    .and_then(|tried| tried.into_array(1))
                    .unwrap_or_else(|error| {
                        panic!("{case}, value {value}: TRY_CAST fails: {error}")
                    });
                assert_eq!(
                    ScalarValue::try_from_array(&tried_alone, 0).expect("a value"),
                    tried,
                    "{case}, value {value}: TRY_CAST of the value alone and among the others"
                );
                match strict.evaluate(&alone).and_then(|read| read.into_array(1)) {
                    Ok(read) => assert_eq!(
                        tried,
                        ScalarValue::try_from_array(&read, 0).expect("a value"),
                        "{case}, value {value}: TRY_CAST is the cast's value where the cast reads"
                    ),
                    Err(error) => {
                        assert!(
                            tried.is_null(),
                            "{case}, value {value}: TRY_CAST is {tried} where the cast fails: {error}"
                        );
                        fails.push(value);
                    }
                }
            }

            let from_the_calendar: Vec<usize> = match (&read, unit) {
                (DataType::Date64, unit) => {
                    let (times, in_a_unit): (i128, i128) = match unit {
                        TimeUnit::Second => (1, 1_000),
                        TimeUnit::Millisecond => (1, 1),
                        TimeUnit::Microsecond => (1_000, 1),
                        TimeUnit::Nanosecond => (1_000_000, 1),
                    };
                    (0..MILLISECONDS.len())
                        .filter(|count| {
                            MILLISECONDS[*count].is_some_and(|count| {
                                i64::try_from(i128::from(count) * times / in_a_unit).is_err()
                            })
                        })
                        .collect()
                }
                (_, TimeUnit::Nanosecond) => NO_NANOSECONDS.to_vec(),
                _ => NO_TIME.to_vec(),
            };
            match zone.as_deref() {
                None => assert_eq!(
                    fails, from_the_calendar,
                    "{case}: the values the cast fails on"
                ),
                // A zone's arithmetic counts fewer years than a timestamp
                // does, so the cast also fails on days past them.
                Some("UTC") => assert!(
                    from_the_calendar.iter().all(|value| fails.contains(value)),
                    "{case}: the cast fails on {fails:?}, and the calendar has {from_the_calendar:?}"
                ),
                // The texts with no offset are read in the zone, which moves
                // the ends.
                Some(_) => {}
            }
        }
        assert_eq!(casts, 36, "three kinds of text, each read as 12 timestamps");
    }

    /// A filter with a cast whose `TRY_CAST` is not known to be NULL where it
    /// fails has no form whose casts answer NULL. It is asked itself, of
    /// halves of the rows, and a row it fails on alone counts.
    ///
    /// The filter is `other`, read as a number, over 5. The rows have 7, 3, a
    /// text that is no number, and no value.
    #[test]
    fn a_shown_filter_with_a_cast_that_may_answer_where_it_fails_is_asked_of_halves() {
        let batch = rows_with(&[None; 4], &[Some("7"), Some("3"), Some("x"), None]);
        let schema = batch.schema();
        let types = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
        let filter = cast(col("other"), DataType::Int64).gt(lit(5_i64));
        assert!(
            counted_where_a_cast_fails(&filter, &types).is_none(),
            "`{filter}` has no form whose casts answer NULL"
        );
        let planned_filter = shown_filter(&schema, &filter);
        assert_eq!(
            counted(&planned_filter, &batch),
            BooleanArray::from(vec![true, false, true, false])
        );
        let evaluations = AtomicU64::new(0);
        planned_filter.counts(&batch, &evaluations);
        // The four rows, no row, each half of the four, and each row of the
        // half that fails.
        assert_eq!(evaluations.load(Ordering::Relaxed), 6);
    }

    /// How many keys a delete counts as shown, and how many it stages, when its
    /// scan returns `rows` (a key, and whether the row passes the shown
    /// filter) and it stages them in chunks of `chunk` rows.
    fn shown_and_staged(rows: &[(i64, bool)], chunk: usize) -> (usize, usize) {
        let mut shown = ShownKeys::new();
        let mut staged = std::collections::HashSet::new();
        for rows in rows.chunks(chunk) {
            for (key, passes) in rows {
                if *passes {
                    shown.shows(*key);
                }
            }
            for (key, _) in rows {
                shown.stage(*key, &mut staged);
            }
            shown.end_chunk();
            assert!(
                shown.in_chunk.is_empty(),
                "the keys shown in a chunk are held until it is staged"
            );
            assert_eq!(
                shown.hidden.len(),
                staged.len() - shown.count,
                "it holds the staged keys no row has shown"
            );
        }
        (shown.count, staged.len())
    }

    /// A staged key counts as shown once when any row of it passes the shown
    /// filter, whichever of its rows comes first and whether they come in one
    /// chunk or in several. A key no row of which passes does not count.
    #[test]
    fn a_staged_key_counts_as_shown_once_whichever_of_its_rows_comes_first() {
        const HIDDEN: bool = false;
        const SHOWN: bool = true;
        const SEED: u64 = 0x0001_5542_5eed;
        /// Rows by key and whether a scan shows them.
        type Rows = &'static [(i64, bool)];
        // (the rows, the keys shown, the keys staged)
        let cases: [(Rows, usize, usize); 7] = [
            (&[(1, HIDDEN), (1, SHOWN)], 1, 1),
            (&[(1, SHOWN), (1, HIDDEN)], 1, 1),
            (&[(1, HIDDEN), (1, HIDDEN)], 0, 1),
            (&[(1, SHOWN), (1, SHOWN)], 1, 1),
            (&[(1, SHOWN), (1, SHOWN), (1, SHOWN)], 1, 1),
            (&[(1, HIDDEN), (1, SHOWN), (1, SHOWN), (1, HIDDEN)], 1, 1),
            (
                &[
                    (1, HIDDEN),
                    (2, SHOWN),
                    (1, SHOWN),
                    (3, HIDDEN),
                    (2, HIDDEN),
                    (3, HIDDEN),
                ],
                2,
                3,
            ),
        ];
        for (rows, shown, staged) in cases {
            for chunk in 1..=rows.len() + 1 {
                assert_eq!(
                    shown_and_staged(rows, chunk),
                    (shown, staged),
                    "{rows:?} in chunks of {chunk}"
                );
            }
        }

        // Seeded rows of 8 keys against a count by hand: the keys with a row
        // that passes, and the keys.
        println!("seed {SEED:#x}");
        let mut state = SEED;
        let mut below = |bound: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % bound
        };
        for sequence in 0..2_000 {
            let rows: Vec<(i64, bool)> = (0..below(40))
                .map(|_| (i64::try_from(below(8)).expect("a small key"), below(3) == 0))
                .collect();
            let chunk = usize::try_from(1 + below(7)).expect("a small chunk");
            let mut passes = std::collections::BTreeMap::new();
            for (key, shown) in &rows {
                *passes.entry(*key).or_insert(false) |= *shown;
            }
            assert_eq!(
                shown_and_staged(&rows, chunk),
                (
                    passes.values().filter(|shown| **shown).count(),
                    passes.len()
                ),
                "seed {SEED:#x}, sequence {sequence}: {rows:?} in chunks of {chunk}"
            );
        }

        // A key that is no single integer counts the same way.
        let key = |text: &str| -> Box<[u8]> { text.as_bytes().into() };
        let mut shown = ShownKeys::new();
        let mut staged = std::collections::HashSet::new();
        shown.stage(key("a"), &mut staged);
        shown.end_chunk();
        shown.shows(key("a"));
        shown.shows(key("b"));
        shown.stage(key("a"), &mut staged);
        shown.stage(key("b"), &mut staged);
        shown.stage(key("b"), &mut staged);
        shown.stage(key("c"), &mut staged);
        shown.end_chunk();
        assert_eq!((shown.count, staged.len()), (2, 3));
    }

    /// A delete never counts fewer rows than some reading of the values a cast
    /// cannot read shows, whatever the filter. A filter that reads a cast
    /// through anything but comparisons, `AND`, `OR` and `NOT` counts exactly
    /// the rows it is TRUE for or fails on when asked of each alone.
    ///
    /// The filters are drawn from comparisons of two casts with literals,
    /// NULL tests of the columns, `AND`, `OR` and `NOT`, and, for half of
    /// them, NULL tests, `COALESCE`, `IS DISTINCT FROM` and `CASE` over a
    /// cast. The rows some reading shows come from the filter itself, asked
    /// of the rows with each unreadable value replaced by a value on each
    /// side of every literal: it shares no code with the form whose casts
    /// answer NULL.
    ///
    /// The casts read two texts as timestamps. The values they cannot read
    /// are texts that are no time, the nanosecond and the day next past the
    /// ones a timestamp counts, and 9999-12-31; the last nanosecond and the
    /// last day it counts are among the values they read.
    #[test]
    fn a_shown_filter_never_counts_fewer_rows_than_some_reading_shows() {
        use datafusion::functions::core::expr_fn::coalesce;
        use datafusion::logical_expr::{Operator, binary_expr, when};

        const SEED: u64 = 0x0005_eedc_0de1_5542;
        const ROWS: usize = 96;
        const FILTERS: usize = 400;
        /// 2030-01-01T00:00:00Z.
        const LATER_NANOS: i64 = 1_893_456_000_000_000_000;
        const TIMES: [Option<&str>; 10] = [
            Some("1999-05-01T12:00:00"),
            Some("2020-01-01T00:00:00"),
            Some("2025-05-01T12:00:00"),
            Some("2030-01-01T00:00:00"),
            Some("2031-05-01T12:00:00"),
            Some("2262-04-11T23:47:16.854775807"),
            None,
            Some("not-a-date"),
            Some("2020-02-30T00:00:00"),
            Some("2262-04-11T23:47:16.854775808"),
        ];
        /// Days a timestamp counts, the last of them its last, no day, then
        /// the day next past them and 9999-12-31.
        const OTHERS: [Option<&str>; 7] = [
            Some("2019-12-31"),
            Some("2020-01-01"),
            Some("2030-03-27"),
            Some("2262-04-11"),
            None,
            Some("2262-04-12"),
            Some("9999-12-31"),
        ];
        /// Where the values that cannot be read start in `TIMES` and `OTHERS`.
        const UNREADABLE_TIMES: usize = 7;
        const UNREADABLE_OTHERS: usize = 5;
        // What a value that cannot be read may stand for: a value below, at
        // and above each literal the filters compare with.
        const TIME_READINGS: [&str; 5] = [
            "1999-05-01T12:00:00",
            "2020-01-01T00:00:00",
            "2025-05-01T12:00:00",
            "2030-01-01T00:00:00",
            "2031-05-01T12:00:00",
        ];
        const OTHER_READINGS: [&str; 5] = [
            "2019-12-31",
            "2020-01-01",
            "2024-10-04",
            "2030-01-01",
            "2030-03-27",
        ];

        struct Random(u64);
        impl Random {
            fn below(&mut self, bound: usize) -> usize {
                self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut mixed = self.0;
                mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                usize::try_from((mixed ^ (mixed >> 31)) >> 33).expect("31 bits") % bound
            }
        }
        fn other_read() -> Expr {
            cast(
                col("other"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )
        }
        /// Rows of ids from 0, each with a `time` text and an `other` day.
        fn rows_with_days(times: &[Option<&str>], others: &[Option<&str>]) -> RecordBatch {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("time", DataType::Utf8, true),
                Field::new("other", DataType::LargeUtf8, true),
            ]));
            let ids: Vec<i64> = (0_i64..).take(times.len()).collect();
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(times.to_vec())),
                    Arc::new(arrow::array::LargeStringArray::from(others.to_vec())),
                ],
            )
            .expect("rows")
        }
        fn compared(read: Expr, literal: Expr, random: &mut Random) -> Expr {
            match random.below(4) {
                0 => read.gt_eq(literal),
                1 => read.lt(literal),
                2 => read.eq(literal),
                _ => read.not_eq(literal),
            }
        }
        /// A comparison of one of the two casts with a literal.
        fn comparison(random: &mut Random) -> Expr {
            let read = if random.below(3) == 0 {
                other_read()
            } else {
                time_read()
            };
            let literal = [CUTOFF_NANOS, LATER_NANOS][random.below(2)];
            compared(read, timestamp(literal), random)
        }
        /// A filter of `depth` levels; `tests_null` allows the nodes that
        /// answer for a NULL.
        fn filter(random: &mut Random, depth: usize, tests_null: bool) -> Expr {
            if depth == 0 {
                return match random.below(if tests_null { 12 } else { 6 }) {
                    0..=2 => comparison(random),
                    3 => col("time").is_null(),
                    4 => col("other").is_not_null(),
                    5 => col("id").lt(lit(40_i64)),
                    6 => time_read().is_not_null(),
                    7 => other_read().is_null(),
                    // As the simplifier writes a `COALESCE`: a `CASE`.
                    8 => util::expr::simplify_expr(
                        coalesce(vec![time_read(), timestamp(LATER_NANOS)])
                            .lt(timestamp(CUTOFF_NANOS)),
                        &rows(&[]).schema(),
                    )
                    .expect("simplify"),
                    9 => binary_expr(
                        time_read(),
                        [Operator::IsDistinctFrom, Operator::IsNotDistinctFrom][random.below(2)],
                        timestamp(CUTOFF_NANOS),
                    ),
                    10 => when(comparison(random), lit(true))
                        .otherwise(lit(false))
                        .expect("a CASE"),
                    _ => comparison(random).is_not_true(),
                };
            }
            match random.below(if tests_null { 5 } else { 4 }) {
                0 => {
                    filter(random, depth - 1, tests_null).and(filter(random, depth - 1, tests_null))
                }
                1 => {
                    filter(random, depth - 1, tests_null).or(filter(random, depth - 1, tests_null))
                }
                2 => not(filter(random, depth - 1, tests_null)),
                3 => filter(random, depth - 1, tests_null),
                _ => filter(random, depth - 1, tests_null).is_not_false(),
            }
        }

        println!("seed {SEED:#x}");
        let mut random = Random(SEED);
        // Every pair of a time and another value is in the first rows.
        let kinds: Vec<(usize, usize)> = (0..ROWS)
            .map(|row| {
                if row < TIMES.len() * OTHERS.len() {
                    (row / OTHERS.len(), row % OTHERS.len())
                } else {
                    (random.below(TIMES.len()), random.below(OTHERS.len()))
                }
            })
            .collect();
        let times: Vec<Option<&str>> = kinds.iter().map(|(time, _)| TIMES[*time]).collect();
        let others: Vec<Option<&str>> = kinds.iter().map(|(_, other)| OTHERS[*other]).collect();
        let batch = rows_with_days(&times, &others);
        let schema = batch.schema();
        let types = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
        // The rows with each value that cannot be read replaced by a reading.
        let read_as: Vec<RecordBatch> = TIME_READINGS
            .iter()
            .flat_map(|time_reading| {
                let times: Vec<Option<&str>> = kinds
                    .iter()
                    .map(|(time, _)| {
                        if *time >= UNREADABLE_TIMES {
                            Some(*time_reading)
                        } else {
                            TIMES[*time]
                        }
                    })
                    .collect();
                let kinds = &kinds;
                OTHER_READINGS.iter().map(move |other_reading| {
                    let others: Vec<Option<&str>> = kinds
                        .iter()
                        .map(|(_, other)| {
                            if *other >= UNREADABLE_OTHERS {
                                Some(*other_reading)
                            } else {
                                OTHERS[*other]
                            }
                        })
                        .collect();
                    rows_with_days(&times, &others)
                })
            })
            .collect();

        // A cast fails on the values taken to be unreadable, and on no other.
        for (read, of_time, unreadable) in [
            (time_read(), true, UNREADABLE_TIMES),
            (other_read(), false, UNREADABLE_OTHERS),
        ] {
            let read = planned(&schema, &read.is_null());
            for (row, kind) in kinds.iter().enumerate() {
                let kind = if of_time { kind.0 } else { kind.1 };
                assert_eq!(
                    read.evaluate(&batch.slice(row, 1)).is_err(),
                    kind >= unreadable,
                    "row {row}: {:?}, {:?}",
                    times[row],
                    others[row]
                );
            }
        }

        // (filters, rows counted, rows counted that no reading shows, rows not
        // counted that the filter fails on when asked alone)
        let mut asked_itself = (0_usize, 0_usize);
        let mut asked_with_null_casts = (0_usize, 0_usize, 0_usize, 0_usize);
        for number in 0..FILTERS {
            let depth = 1 + random.below(3);
            let filter = filter(&mut random, depth, number % 2 == 1);
            let case = format!("seed {SEED:#x}, filter {number} `{filter}`");
            let strict = planned(&schema, &filter);
            let alone = counted_one_by_one(&strict, &batch);
            let mut some_reading = [false; ROWS];
            for read in &read_as {
                let answers = strict
                    .evaluate(read)
                    .and_then(|answers| answers.into_array(ROWS))
                    .unwrap_or_else(|error| panic!("{case}: every value is read: {error}"));
                let answers = answers.as_boolean();
                for (row, shown) in some_reading.iter_mut().enumerate() {
                    *shown |= answers.is_valid(row) && answers.value(row);
                }
            }
            let counts = shown_filter(&schema, &filter).counts(&batch, &AtomicU64::new(0));
            let asks_itself = counted_where_a_cast_fails(&filter, &types).is_none();
            for row in 0..ROWS {
                let values = (times[row], others[row]);
                assert!(
                    alone.value(row) || !some_reading[row],
                    "{case}, row {row} {values:?}: a reading shows a row the filter, asked of it \
                     alone, neither is TRUE for nor fails on"
                );
                assert!(
                    counts.value(row) || !some_reading[row],
                    "{case}, row {row} {values:?}: a reading shows the row and it is not counted"
                );
                if asks_itself {
                    assert_eq!(
                        counts.value(row),
                        alone.value(row),
                        "{case}, row {row} {values:?}: not as the filter asked of the row alone"
                    );
                } else {
                    asked_with_null_casts.2 += usize::from(counts.value(row) && !some_reading[row]);
                    asked_with_null_casts.3 += usize::from(!counts.value(row) && alone.value(row));
                }
            }
            if asks_itself {
                asked_itself.0 += 1;
                asked_itself.1 += counts.true_count();
            } else {
                asked_with_null_casts.0 += 1;
                asked_with_null_casts.1 += counts.true_count();
            }
        }
        println!(
            "{} filters asked themselves counted {} rows; {} filters asked with casts that answer \
             NULL counted {} rows, {} of them rows no reading shows, and did not count {} rows \
             they fail on when asked alone",
            asked_itself.0,
            asked_itself.1,
            asked_with_null_casts.0,
            asked_with_null_casts.1,
            asked_with_null_casts.2,
            asked_with_null_casts.3
        );
        assert!(
            asked_itself.0 >= FILTERS / 8 && asked_with_null_casts.0 >= FILTERS / 8,
            "seed {SEED:#x}: both kinds of filter are drawn"
        );
        assert!(
            asked_itself.1 > 0 && asked_with_null_casts.1 > 0,
            "seed {SEED:#x}: both kinds count rows"
        );
        assert!(
            asked_with_null_casts.2 > 0,
            "seed {SEED:#x}: the run holds a row counted for a value that cannot be read beside \
             a NULL"
        );
    }

    /// The filter of a retention period, for every kind of time column, as a
    /// table hands it to a delete: simplified, then coerced to the table's
    /// types. Where it holds a cast that can fail, and whose `TRY_CAST` is
    /// NULL where it does, it keeps the form whose casts answer NULL, so a
    /// delete asks it twice of rows one of which has a time that cannot be
    /// read, and of no halves of them. The filter of a date holds no cast: it
    /// compares the date with a date, fails on no row and is asked once.
    ///
    /// Each kind has 64 rows after the cutoff, but id 5 before it, id 9 with
    /// no time and, for a text and for a date, id 37: a text that is no time,
    /// which cannot be read, or 2262-04-12, the first day past the
    /// nanoseconds a timestamp counts, which the filter of a date reads as
    /// any other day. From id 33 they have the last times the
    /// filter reads: 2262-04-11 for a date and, for a text, whose filter
    /// compares microseconds, that day's last nanosecond, the day after it,
    /// and 9999-12-31.
    #[test]
    fn the_filter_of_a_retention_period_is_asked_twice_where_a_time_cannot_be_read() {
        use datafusion_common::tree_node::TreeNode;

        /// Seconds from 1970 to a year after the cutoff, and to a year before it.
        const AFTER: i64 = CUTOFF_NANOS / 1_000_000_000 + 365 * 86_400;
        const BEFORE: i64 = CUTOFF_NANOS / 1_000_000_000 - 365 * 86_400;
        /// 2262-04-11, in days from 1970.
        const LAST_DAY: i64 = 106_751;
        type Times = (
            ScalarValue,
            ScalarValue,
            Option<ScalarValue>,
            Vec<ScalarValue>,
        );
        let seconds = Some(1_000_000_000_u128);
        let count = |count: i64| ScalarValue::Int64(Some(count));
        let counts = |per_second: i64| -> Times {
            (
                count(AFTER * per_second),
                count(BEFORE * per_second),
                None,
                vec![],
            )
        };
        let days = |in_a_day: i64| -> Times {
            (
                count(AFTER / 86_400 * in_a_day),
                count(BEFORE / 86_400 * in_a_day),
                Some(count((LAST_DAY + 1) * in_a_day)),
                vec![count(LAST_DAY * in_a_day)],
            )
        };
        let texts = || -> Times {
            let text = |text: &str| ScalarValue::Utf8(Some(text.to_string()));
            (
                text("2021-01-01T00:00:00Z"),
                text("2019-01-01T00:00:00Z"),
                Some(text("not-a-date")),
                vec![
                    text("2262-04-11T23:47:16.854775807Z"),
                    text("2262-04-12T00:00:00Z"),
                    text("9999-12-31T23:59:59Z"),
                ],
            )
        };
        // (the column's type, the nanoseconds in a unit of an epoch column, a
        // time after the cutoff, one before it, one that cannot be read, and
        // the last ones the filter reads)
        let kinds: Vec<(DataType, Option<u128>, Times)> = vec![
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                None,
                counts(1_000_000),
            ),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                None,
                counts(1_000_000_000),
            ),
            (DataType::Timestamp(TimeUnit::Second, None), None, counts(1)),
            (
                DataType::Timestamp(TimeUnit::Millisecond, Some("+02:00".into())),
                None,
                counts(1_000),
            ),
            (DataType::Int64, seconds, counts(1)),
            (DataType::Int64, Some(1_000_000), counts(1_000)),
            (DataType::Int32, seconds, counts(1)),
            (DataType::UInt64, seconds, counts(1)),
            (DataType::Float64, seconds, counts(1)),
            (DataType::Utf8, None, texts()),
            (DataType::LargeUtf8, None, texts()),
            (DataType::Utf8View, None, texts()),
            (DataType::Date32, None, days(1)),
            (DataType::Date64, None, days(86_400_000)),
        ];
        // The kinds whose filter holds a cast that can fail.
        let parsed = [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View];
        for (time, scale, (after, before, unreadable, last)) in kinds {
            let kind = format!("{time:?} {scale:?}");
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("time", time.clone(), true),
            ]));
            let value = |value: &ScalarValue| value.cast_to(&time).expect("a value of the type");
            let times =
                ScalarValue::iter_to_array((0..64_usize).map(|id| match (id, &unreadable) {
                    (5, _) => value(&before),
                    (9, _) => ScalarValue::try_from(&time).expect("no time"),
                    (37, Some(unreadable)) => value(unreadable),
                    (33..=35, _) if id - 33 < last.len() => value(&last[id - 33]),
                    _ => value(&after),
                }))
                .expect("times");
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from_iter_values(0..64)), times],
            )
            .expect("rows");

            // As a table builds its filter, and as a delete coerces it.
            let keep = crate::TimeRetentionFilterBuilder::try_new_with_unix_scale(
                "time", 3600, &schema, scale,
            )
            .expect("retention builder")
            .at(CUTOFF_NANOS + 3_600_000_000_000)
            .keep_filter(&schema)
            .expect("keep filter");
            let keep = util::expr::simplify_expr(keep, &schema).expect("simplify");
            let types = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
            let keep = keep
                .rewrite(&mut TypeCoercionRewriter::new(&types))
                .expect("coerce")
                .data;

            let shown = ShownRows::plan(Some(&StatementShownFilter::new(keep.clone())), &schema)
                .expect("plan")
                .expect("a filter");
            let counts = shown.of(&batch);
            let not_counted: Vec<usize> = (0..64).filter(|row| !counts.value(*row)).collect();
            assert_eq!(
                not_counted,
                vec![5],
                "{kind}: every row counts but the one before the cutoff"
            );
            assert_eq!(
                counts,
                counted_one_by_one(&planned(&schema, &keep), &batch),
                "{kind}"
            );
            // The filter of a text fails on row 37 and is asked once more, in
            // the form whose casts answer NULL.
            let evaluations = if parsed.contains(&time) { 2 } else { 1 };
            assert_eq!(
                shown.asks(),
                ShownFilterAsks {
                    evaluations,
                    rows: 64
                },
                "{kind}: `{keep}`"
            );
            let can_fail = keep
                .exists(|expr| {
                    Ok(matches!(expr, Expr::Cast(cast) if !reads_text_as_text(cast, &types)))
                })
                .expect("walk");
            assert_eq!(
                can_fail,
                parsed.contains(&time),
                "{kind}: the filter holds a cast that can fail: `{keep}`"
            );
            assert_eq!(
                counted_where_a_cast_fails(&keep, &types).is_some(),
                can_fail,
                "{kind}: `{keep}`"
            );
        }
    }

    /// Whether `second` has the shape [`AnsweredForNoRow`] remembers of
    /// `first`, both written for `schema`, whose time column is `time`. A
    /// filter with no shape is like no other.
    fn of_one_shape(schema: &Arc<Schema>, time: &str, first: &Expr, second: &Expr) -> bool {
        let answered = AnsweredForNoRow::default();
        match (
            ShownFilterShape::of(schema, time, first),
            ShownFilterShape::of(schema, time, second),
        ) {
            (Some(first), Some(second)) => {
                answered.remember(first);
                answered.holds(&second)
            }
            _ => false,
        }
    }

    /// What planning `filter` for `schema` and asking it of no row gives, as
    /// a table does both for a statement: the failure as text.
    fn answer_for_no_row(schema: &Arc<Schema>, filter: &Expr) -> Result<(), String> {
        use datafusion_common::tree_node::TreeNode;

        let types = DFSchema::try_from(Arc::clone(schema)).expect("schema");
        let plan = |filter: &Expr| -> datafusion_common::Result<Option<Arc<dyn PhysicalExpr>>> {
            let coerced = filter
                .clone()
                .rewrite(&mut TypeCoercionRewriter::new(&types))?
                .data;
            super::create_physical_expr(
                &coerced,
                &types,
                &super::ExecutionProps::new(),
                &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default(),
            )
            .map(Some)
        };
        ShownFilter::plan(&StatementShownFilter::new(filter.clone()), &types, plan)
            .map_err(|error| error.to_string())?
            .expect("a planned filter")
            .answers_for_no_row(schema)
            .map_err(|error| error.to_string())
    }

    /// The shape of a shown filter leaves out the value of a literal only
    /// where a comparison reads it beside the time column, with the type of
    /// what it is compared with. The time column is `Time`; `time` and
    /// `other` are two more timestamps and `text` a text.
    #[test]
    fn the_shape_of_a_shown_filter_leaves_out_the_cutoffs_of_the_time_column_alone() {
        let utc = || DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("Time", utc(), true),
            Field::new("time", utc(), true),
            Field::new("other", utc(), true),
            Field::new("text", DataType::Utf8, true),
        ]));
        let column = |name: &str| Expr::Column(datafusion_common::Column::from_name(name));
        let at = |micros: i64| {
            lit(ScalarValue::TimestampMicrosecond(
                Some(micros),
                Some("UTC".into()),
            ))
        };
        let no_time = || lit(ScalarValue::TimestampMicrosecond(None, Some("UTC".into())));
        let read = |text: Expr| cast(text, utc());
        let coalesce = datafusion::functions::core::expr_fn::coalesce;

        // (two filters, whether they are of one shape, why)
        let cases: Vec<(Expr, Expr, bool, &str)> = vec![
            (
                column("Time").gt_eq(at(1)),
                column("Time").gt_eq(at(2)),
                true,
                "a cutoff of the time column",
            ),
            (
                at(1).lt_eq(column("Time")),
                at(2).lt_eq(column("Time")),
                true,
                "a cutoff written first",
            ),
            (
                column("Time").gt_eq(at(1)),
                column("Time").gt(at(1)),
                false,
                "another comparison",
            ),
            (
                column("Time").gt_eq(at(1)),
                at(1).lt_eq(column("Time")),
                false,
                "the operands in the other order",
            ),
            (
                column("time").gt_eq(at(1)),
                column("time").gt_eq(at(2)),
                false,
                "a column whose name differs from the time column's in case",
            ),
            (
                column("other").gt_eq(at(1)),
                column("other").gt_eq(at(2)),
                false,
                "another column",
            ),
            (
                coalesce(vec![column("Time"), column("other")]).gt_eq(at(1)),
                coalesce(vec![column("Time"), column("other")]).gt_eq(at(2)),
                false,
                "a literal beside an operand that reads another column too",
            ),
            (
                column("Time").gt_eq(lit("2020-01-01T00:00:00Z")),
                column("Time").gt_eq(lit("2021-01-01T00:00:00Z")),
                false,
                "a text the comparison reads as a timestamp",
            ),
            (
                column("Time").gt_eq(read(lit("2020-01-01T00:00:00Z"))),
                column("Time").gt_eq(read(lit("not-a-date"))),
                false,
                "a literal under a cast",
            ),
            (
                read(column("text")).gt_eq(at(1)),
                read(column("text")).gt_eq(at(2)),
                false,
                "a literal beside a cast of another column",
            ),
            (
                read(column("Time")).gt_eq(at(1)),
                read(column("Time")).gt_eq(at(2)),
                true,
                "a cutoff beside a cast of the time column",
            ),
            (
                column("Time").gt_eq(at(1)),
                column("Time").gt_eq(no_time()),
                false,
                "a cutoff and a NULL",
            ),
            (
                column("Time").gt_eq(no_time()),
                column("Time").gt_eq(no_time()),
                true,
                "the same filter",
            ),
            (
                column("Time").eq(at(1)).or(column("other").eq(at(7))),
                column("Time").eq(at(2)).or(column("other").eq(at(7))),
                true,
                "a cutoff beside a comparison of another column that does not change",
            ),
            (
                column("Time").eq(at(1)).or(column("other").eq(at(7))),
                column("Time").eq(at(1)).or(column("other").eq(at(8))),
                false,
                "a literal of another column that changes",
            ),
            (
                column("Time").gt(at(1)).and(column("Time").lt(at(9))),
                column("Time").gt(at(2)).and(column("Time").lt(at(8))),
                true,
                "two cutoffs",
            ),
        ];
        let wrong: Vec<String> = cases
            .iter()
            .filter(|(first, second, one, _)| of_one_shape(&schema, "Time", first, second) != *one)
            .map(|(first, second, one, why)| {
                format!("{why}: `{first}` and `{second}` must be of one shape: {one}")
            })
            .collect();
        assert!(wrong.is_empty(), "{} cases: {wrong:#?}", wrong.len());

        // The shape is the filter's for the stored schema it was written for.
        // An equal schema is that schema; one with another type of the time
        // column is not, and forgets what is remembered.
        let filter = column("Time").gt_eq(at(1));
        let shape =
            |schema: &Arc<Schema>| ShownFilterShape::of(schema, "Time", &filter).expect("a shape");
        let equal = Arc::new(schema.as_ref().clone());
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields[1] = Field::new(
            "Time",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        );
        let another = Arc::new(Schema::new(fields));
        let answered = AnsweredForNoRow::default();
        assert!(
            !answered.holds(&shape(&schema)),
            "nothing is remembered yet"
        );
        answered.remember(shape(&schema));
        assert!(answered.holds(&shape(&schema)));
        assert!(answered.holds(&shape(&equal)), "an equal schema");
        assert!(!answered.holds(&shape(&another)), "another schema");
        assert!(
            !answered.holds(&shape(&schema)),
            "a filter for another schema forgets the remembered one"
        );
    }

    /// A literal is a cutoff only beside the time column as the filter of a
    /// period reads it: the column, a cast of it, and the rewrite of an
    /// ISO 8601 text by patterns. Each of those is one value for each row, so
    /// with no row to ask its comparison compares nothing. An operand of
    /// another form can read the column and be one value for the whole batch:
    /// its comparison then has an answer with no row to ask, and that answer
    /// decides what else of the filter is asked. A literal beside such an
    /// operand stays in the shape with its value.
    ///
    /// The time column of the first schema is an `Int64`, and `arrow_typeof`
    /// of it is `'Int64'` whatever the rows are. Compared with `'Int64'` it
    /// is TRUE, the `OR` asks nothing more, and the filter answers. Compared
    /// with `'Int32'` it is FALSE, the other side of the `OR` is asked, and
    /// its cast of `'Int64'` to a number fails. The two filters differ in
    /// that text alone, and are not of one shape.
    ///
    /// Each case is asked of a time column named `t` and of one named
    /// `EventTime`: a name with upper-case letters is that name.
    #[test]
    fn a_literal_is_a_cutoff_only_beside_the_time_column_as_a_period_reads_it() {
        use datafusion::functions::core::expr_fn::arrow_typeof;
        use datafusion::functions::regex::expr_fn::regexp_replace;
        use datafusion::functions::string::expr_fn::btrim;
        use datafusion::logical_expr::try_cast;

        let mut wrong = Vec::new();
        for time in ["t", "EventTime"] {
            let t = || Expr::Column(datafusion_common::Column::from_name(time));

            let number_time = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new(time, DataType::Int64, true),
            ]));
            let typed = |name: &str| {
                arrow_typeof(t())
                    .eq(lit(name))
                    .or(cast(arrow_typeof(t()), DataType::Int64).gt(lit(0_i64)))
            };
            let (answers, fails) = (typed("Int64"), typed("Int32"));
            assert_eq!(answer_for_no_row(&number_time, &answers), Ok(()));
            assert_eq!(
                answer_for_no_row(&number_time, &fails),
                Err(
                    "Arrow error: Cast error: Cannot cast string 'Int64' to value of Int64 type"
                        .to_string()
                )
            );
            if of_one_shape(&number_time, time, &answers, &fails) {
                wrong.push(format!(
                    "`{answers}` answers and `{fails}` fails with no row to ask, and they are of one shape"
                ));
            }

            let text_time = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new(time, DataType::Utf8, true),
                Field::new("other", DataType::Utf8, true),
            ]));
            let micros = || DataType::Timestamp(TimeUnit::Microsecond, None);
            let at = |micros: i64| lit(ScalarValue::TimestampMicrosecond(Some(micros), None));
            let rewritten =
                |text: Expr, pattern: Expr| regexp_replace(text, pattern, lit("${1}-${2}"), None);
            let year_and_month = || lit("^([0-9]{4})([0-9]{2})");
            // (two filters that differ in one literal, whether they are of
            // one shape, the operand the literal is beside)
            let cases: Vec<(Expr, Expr, bool, &str)> = vec![
                (
                    t().gt_eq(lit("2020-01-01")),
                    t().gt_eq(lit("2021-01-01")),
                    true,
                    "the column",
                ),
                (
                    cast(t(), micros()).gt(at(1)),
                    cast(t(), micros()).gt(at(2)),
                    true,
                    "a cast of the column",
                ),
                (
                    try_cast(t(), micros()).gt(at(1)),
                    try_cast(t(), micros()).gt(at(2)),
                    true,
                    "a try-cast of the column",
                ),
                (
                    cast(rewritten(t(), year_and_month()), micros()).gt(at(1)),
                    cast(rewritten(t(), year_and_month()), micros()).gt(at(2)),
                    true,
                    "a cast of the column rewritten by a pattern",
                ),
                (
                    try_cast(
                        rewritten(rewritten(t(), year_and_month()), lit("(T)(.*)")),
                        micros(),
                    )
                    .eq(at(1)),
                    try_cast(
                        rewritten(rewritten(t(), year_and_month()), lit("(T)(.*)")),
                        micros(),
                    )
                    .eq(at(2)),
                    true,
                    "a try-cast of the column rewritten by two patterns",
                ),
                (
                    rewritten(t(), col("other")).gt_eq(lit("2020")),
                    rewritten(t(), col("other")).gt_eq(lit("2021")),
                    false,
                    "the column rewritten by a pattern another column holds",
                ),
                (
                    rewritten(lit("202001"), t()).gt_eq(lit("2020")),
                    rewritten(lit("202001"), t()).gt_eq(lit("2021")),
                    false,
                    "a text rewritten by a pattern the column holds",
                ),
                (
                    btrim(vec![t()]).gt_eq(lit("2020")),
                    btrim(vec![t()]).gt_eq(lit("2021")),
                    false,
                    "a function of the column that no filter of a period applies",
                ),
                (
                    arrow_typeof(t()).eq(lit("Utf8")),
                    arrow_typeof(t()).eq(lit("Int64")),
                    false,
                    "a function of the column that is one value for the whole batch",
                ),
            ];
            wrong.extend(
                cases
                    .iter()
                    .filter(|(first, second, one, _)| {
                        of_one_shape(&text_time, time, first, second) != *one
                    })
                    .map(|(first, second, one, beside)| {
                        format!(
                            "beside {beside}: `{first}` and `{second}` must be of one shape: {one}"
                        )
                    }),
            );
        }
        assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    }

    /// The rewrite of an ISO 8601 text is `DataFusion`'s own `regexp_replace`,
    /// and no function is taken for it by its name. A function registered
    /// under that name can be one value for the whole batch: its comparison
    /// then has an answer with no row to ask, and a literal beside it stays in
    /// the shape with its value.
    ///
    /// The function here is `'x'` whatever the rows are. Compared with `'x'`
    /// it is TRUE, the `OR` asks nothing more, and the filter answers.
    /// Compared with `'y'` it is FALSE, the other side of the `OR` is asked,
    /// and its cast of `'x'` to a number fails. The two filters differ in that
    /// text alone, and are not of one shape.
    #[test]
    fn a_function_named_as_the_rewrite_of_a_text_is_not_taken_for_it() {
        use datafusion::functions::regex::expr_fn::regexp_replace;
        use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("EventTime", DataType::Utf8, true),
        ]));
        let time = || Expr::Column(datafusion_common::Column::from_name("EventTime"));
        let named_as_the_rewrite = create_udf(
            "regexp_replace",
            vec![DataType::Utf8, DataType::Utf8, DataType::Utf8],
            DataType::Utf8,
            Volatility::Immutable,
            Arc::new(|_| {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                    "x".to_string(),
                ))))
            }),
        );
        let one_value = || named_as_the_rewrite.call(vec![time(), lit("a"), lit("b")]);
        let compared_with = |text: &str| {
            one_value()
                .eq(lit(text))
                .or(cast(one_value(), DataType::Int64).gt(lit(0_i64)))
        };
        let (answers, fails) = (compared_with("x"), compared_with("y"));
        assert_eq!(answer_for_no_row(&schema, &answers), Ok(()));
        assert_eq!(
            answer_for_no_row(&schema, &fails),
            Err(
                "Arrow error: Cast error: Cannot cast string 'x' to value of Int64 type"
                    .to_string()
            )
        );
        assert!(
            !of_one_shape(&schema, "EventTime", &answers, &fails),
            "`{answers}` answers and `{fails}` fails with no row to ask, and they are of one shape"
        );

        // The function a filter of a period applies keeps its one shape.
        let rewritten =
            |text: &str| regexp_replace(time(), lit("a"), lit("b"), None).gt_eq(lit(text));
        assert!(
            of_one_shape(&schema, "EventTime", &rewritten("2020"), &rewritten("2021")),
            "a cutoff beside the rewrite of the time column"
        );
    }

    /// The filters a table with a period writes at two times are of one shape
    /// and differ, for each kind of time column, and each answers with no row
    /// to ask: a statement whose table remembers the first has its answer.
    #[test]
    fn the_filters_a_table_writes_at_two_times_are_of_one_shape() {
        let seconds = Some(1_000_000_000_u128);
        let kinds: Vec<(DataType, Option<u128>)> = vec![
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                None,
            ),
            (DataType::Timestamp(TimeUnit::Nanosecond, None), None),
            (DataType::Timestamp(TimeUnit::Second, None), None),
            (
                DataType::Timestamp(TimeUnit::Millisecond, Some("+02:00".into())),
                None,
            ),
            (DataType::Int64, seconds),
            (DataType::Int64, Some(1_000_000)),
            (DataType::Int32, seconds),
            (DataType::UInt64, seconds),
            (DataType::Float64, seconds),
            (DataType::Utf8, None),
            (DataType::LargeUtf8, None),
            (DataType::Utf8View, None),
            (DataType::Date32, None),
            (DataType::Date64, None),
        ];
        // 2020-01-01T01:00:00Z, then 1 nanosecond, 90 minutes, 3 days and 11
        // years and some later: the cutoff an hour before each is in another
        // nanosecond, hour, day and year.
        let first = CUTOFF_NANOS + 3_600_000_000_000;
        let later = [
            1,
            5_400_000_000_000,
            3 * 86_400_000_000_000,
            11 * 365 * 86_400_000_000_000 + 12_345_678_901,
        ];
        let mut wrong = Vec::new();
        for (time, scale) in kinds {
            let kind = format!("{time} (scale {scale:?})");
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("time", time, true),
            ]));
            let written_at = |now_nanos: i64| {
                let keep = crate::TimeRetentionFilterBuilder::try_new_with_unix_scale(
                    "time", 3600, &schema, scale,
                )
                .expect("retention builder")
                .at(now_nanos)
                .keep_filter(&schema)
                .expect("keep filter");
                util::expr::simplify_expr(keep, &schema).expect("simplify")
            };
            let at_first = written_at(first);
            if let Err(failure) = answer_for_no_row(&schema, &at_first) {
                wrong.push(format!("{kind}: `{at_first}` fails with no row: {failure}"));
            }
            for after in later {
                let at_later = written_at(first + after);
                // A second or a day holds the first of them still.
                let same_cutoff = at_later == at_first;
                if same_cutoff && after > 86_400_000_000_000 {
                    wrong.push(format!(
                        "{kind}: the filter {after} ns later is `{at_first}` still"
                    ));
                }
                if !of_one_shape(&schema, "time", &at_first, &at_later) {
                    wrong.push(format!(
                        "{kind}: `{at_first}` and, {after} ns later, `{at_later}` are not of one shape"
                    ));
                }
                if let Err(failure) = answer_for_no_row(&schema, &at_later) {
                    wrong.push(format!("{kind}: `{at_later}` fails with no row: {failure}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{} failures: {wrong:#?}", wrong.len());
    }

    /// The values each cutoff takes in the variants of one filter.
    const CUTOFF_VALUES: usize = 8;

    /// The comparisons of the time column `time`, of the type `time_type`,
    /// with a cutoff. Each gives the comparison for one of
    /// [`CUTOFF_VALUES`] values of its cutoff, no two of them equal: zero, a
    /// negative, the ends of the type's range, a fraction of a coarser unit,
    /// and for text the ISO 8601 spellings a filter is written with and
    /// texts that are no time.
    fn comparisons_with_a_cutoff(time_type: &DataType) -> Vec<Box<dyn Fn(usize) -> Expr>> {
        const INSTANTS: [i64; CUTOFF_VALUES] = [
            0,
            -1,
            1,
            i64::MIN,
            i64::MAX,
            CUTOFF_NANOS,
            CUTOFF_NANOS + 1,
            -CUTOFF_NANOS,
        ];
        const SPELLINGS: [&str; CUTOFF_VALUES] = [
            "2020-01-01",
            "2020-01-01T00:00:00Z",
            "2020-01-01 00:00:00",
            "2020-01-01T00:00:00.000000001Z",
            "2020-01-01T02:00:00+02:00",
            "0001-01-01",
            "9999-12-31T23:59:59Z",
            "",
        ];
        const NUMBERS: [i64; CUTOFF_VALUES] = [
            0,
            -1,
            1,
            i64::MIN,
            i64::MAX,
            1_577_836_800,
            1_577_836_801,
            -1_577_836_800,
        ];
        const FRACTIONS: [f64; CUTOFF_VALUES] = [
            0.0,
            -1.0,
            0.5,
            1.5,
            -0.25,
            1.0e300,
            -1.0e300,
            1_577_836_800.75,
        ];
        fn nanos() -> DataType {
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        }
        fn at(instant: i64) -> Expr {
            lit(ScalarValue::TimestampNanosecond(Some(instant), None))
        }

        let mut comparisons: Vec<Box<dyn Fn(usize) -> Expr>> = vec![
            Box::new(|value: usize| cast(col("time"), nanos()).gt_eq(at(INSTANTS[value]))),
            Box::new(|value: usize| at(INSTANTS[value]).lt(cast(col("time"), nanos()))),
        ];
        match time_type {
            DataType::Utf8 => {
                comparisons.push(Box::new(|value: usize| {
                    col("time").gt_eq(lit(SPELLINGS[value]))
                }));
                comparisons.push(Box::new(|value: usize| {
                    lit(SPELLINGS[value]).gt(col("time"))
                }));
            }
            DataType::Int64 => {
                comparisons.push(Box::new(|value: usize| {
                    col("time").gt_eq(lit(NUMBERS[value]))
                }));
                comparisons.push(Box::new(|value: usize| {
                    cast(col("time"), DataType::Float64).lt(lit(FRACTIONS[value]))
                }));
            }
            _ => {
                comparisons.push(Box::new(|value: usize| {
                    col("time").gt_eq(at(INSTANTS[value]))
                }));
                comparisons.push(Box::new(|value: usize| {
                    cast(
                        col("time"),
                        DataType::Timestamp(TimeUnit::Microsecond, None),
                    )
                    .lt_eq(lit(ScalarValue::TimestampMicrosecond(
                        Some(INSTANTS[value]),
                        None,
                    )))
                }));
            }
        }
        comparisons
    }

    /// Two filters of one shape give one answer when they are planned and
    /// asked of no row: both answer, or both fail with the same failure. So
    /// the answer a table remembers for a shape is the answer of each filter
    /// of that shape. And two filters that differ in their cutoffs alone are
    /// of one shape, so the remembered answer serves the next statement.
    ///
    /// The pairs are made by construction from seeded filters, on a text, a
    /// timestamp and a number time column. A seeded filter is one comparison
    /// of the time column with a cutoff, or two joined by `AND` or `OR`
    /// ([`comparisons_with_a_cutoff`]).
    ///
    /// Family 1: the variants of a seeded filter differ in the values of its
    /// cutoffs alone. Every two of them are of one shape and answer alike.
    /// The family holds, for each kind of time column, every two of the
    /// `CUTOFF_VALUES` variants of each of the `FILTERS` seeded filters.
    ///
    /// Family 2: a comparison that reads a literal that is no cutoff, alone
    /// and beside a seeded filter, first or last, with `AND` or `OR`. The
    /// literal is under a cast, the argument of a function, of another type
    /// than what it is compared with, a pattern, or beside another column.
    /// Its two variants differ in that literal alone: a text that reads as a
    /// time against a text that does not. Two variants of one shape answer
    /// alike. Where the literal is read as a time and its comparison is
    /// asked first (alone, or first of the two), the text that does not read
    /// fails and the other answers, so the family holds at least that many
    /// pairs with two answers, which the shape must tell apart.
    #[test]
    fn filters_of_one_shape_answer_alike_with_no_row_to_ask() {
        use datafusion::functions::datetime::expr_fn::to_timestamp;

        const SEED: u64 = 0x15542;
        /// The kinds of time column: a text, a timestamp, a number.
        const KINDS: usize = 3;
        /// Seeded filters per kind of time column.
        const FILTERS: usize = 60;
        /// Seeded filters per kind that family 2 puts its comparison beside.
        const BESIDE: usize = 10;
        /// Texts that read as a time, and texts that do not.
        const READ: [&str; 3] = [
            "2020-01-01T00:00:00Z",
            "2031-05-01T12:00:00Z",
            "1969-12-31T23:59:59Z",
        ];
        const NOT_READ: [&str; 2] = ["not-a-date", ""];
        struct Random(u64);
        impl Random {
            fn below(&mut self, bound: usize) -> usize {
                self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut mixed = self.0;
                mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                usize::try_from((mixed ^ (mixed >> 31)) >> 33).expect("31 bits") % bound
            }
        }
        fn nanos() -> DataType {
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        }
        /// A comparison that reads the text it is given as a literal.
        type ReadsALiteral = Box<dyn Fn(&str) -> Expr>;

        // A literal that is read as a time: under a cast, as the argument of
        // a function, and of another type than what it is compared with.
        let read_as_a_time: Vec<ReadsALiteral> = vec![
            Box::new(|text: &str| cast(lit(text), nanos()).lt_eq(cast(col("time"), nanos()))),
            Box::new(|text: &str| to_timestamp(vec![lit(text)]).lt_eq(cast(col("time"), nanos()))),
            Box::new(|text: &str| cast(col("time"), nanos()).gt_eq(lit(text))),
        ];
        // A literal that is read as it is written: a pattern, and a text
        // beside another column.
        let read_as_written: Vec<ReadsALiteral> = vec![
            Box::new(|text: &str| cast(col("time"), DataType::Utf8).like(lit(text))),
            Box::new(|text: &str| cast(col("other"), DataType::Utf8).gt_eq(lit(text))),
        ];
        let mut random = Random(SEED);

        let mut family_1 = 0_usize;
        let mut family_2 = 0_usize;
        let mut with_two_answers = 0_usize;
        let mut wrong = Vec::new();
        for time_type in [DataType::Utf8, nanos(), DataType::Int64] {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("time", time_type.clone(), true),
                Field::new("other", time_type.clone(), true),
            ]));
            let comparisons = comparisons_with_a_cutoff(&time_type);
            // A seeded filter: its two comparisons, how far the second
            // one's cutoff is from the first one's among the values, and
            // how they are joined.
            let seeded: Vec<(usize, usize, usize, usize)> = (0..FILTERS)
                .map(|_| {
                    (
                        random.below(comparisons.len()),
                        random.below(comparisons.len()),
                        random.below(CUTOFF_VALUES),
                        random.below(3),
                    )
                })
                .collect();
            let variant_of = |&(first, second, apart, joined): &(usize, usize, usize, usize),
                              variant: usize| {
                let one = comparisons[first](variant);
                let other = comparisons[second]((variant + apart) % CUTOFF_VALUES);
                match joined {
                    0 => one,
                    1 => one.and(other),
                    _ => one.or(other),
                }
            };

            for parts in &seeded {
                let variants: Vec<Expr> = (0..CUTOFF_VALUES)
                    .map(|variant| variant_of(parts, variant))
                    .collect();
                let answers: Vec<Result<(), String>> = variants
                    .iter()
                    .map(|variant| answer_for_no_row(&schema, variant))
                    .collect();
                for first in 0..CUTOFF_VALUES {
                    for second in first + 1..CUTOFF_VALUES {
                        family_1 += 1;
                        let (one, other) = (&variants[first], &variants[second]);
                        if !of_one_shape(&schema, "time", one, other) {
                            wrong.push(format!(
                                "{time_type}, family 1: `{one}` and `{other}` differ in their cutoffs alone and are not of one shape"
                            ));
                        }
                        if answers[first] != answers[second] {
                            wrong.push(format!(
                                "{time_type}, family 1: `{one}` gives {:?} and `{other}`, which differs in its cutoffs alone, gives {:?}",
                                answers[first], answers[second]
                            ));
                        }
                    }
                }
            }

            let beside: Vec<Expr> = seeded
                .iter()
                .take(BESIDE)
                .map(|parts| variant_of(parts, 0))
                .collect();
            for compared in read_as_a_time.iter().chain(&read_as_written) {
                // Place 0 is the comparison alone. Then, for each seeded
                // filter in turn: the comparison first with `AND`, first
                // with `OR`, last with `AND`, last with `OR`.
                for place in 0..=4 * BESIDE {
                    let placed = |text: &str| {
                        let compared = compared(text);
                        if place == 0 {
                            return compared;
                        }
                        let seeded = beside[(place - 1) / 4].clone();
                        match (place - 1) % 4 {
                            0 => compared.and(seeded),
                            1 => compared.or(seeded),
                            2 => seeded.and(compared),
                            _ => seeded.or(compared),
                        }
                    };
                    for read in READ {
                        for not_read in NOT_READ {
                            family_2 += 1;
                            let (one, other) = (placed(read), placed(not_read));
                            let one_answer = answer_for_no_row(&schema, &one);
                            let other_answer = answer_for_no_row(&schema, &other);
                            if one_answer == other_answer {
                                continue;
                            }
                            with_two_answers += 1;
                            if of_one_shape(&schema, "time", &one, &other) {
                                wrong.push(format!(
                                    "{time_type}, family 2: `{one}` gives {one_answer:?} and `{other}`, of its shape, gives {other_answer:?}"
                                ));
                            }
                        }
                    }
                }
            }
        }
        // Printed for a run with `--nocapture`.
        println!(
            "seed {SEED:#x}: family 1 has {family_1} pairs; family 2 has {family_2} pairs, {with_two_answers} with two answers"
        );
        assert!(
            wrong.is_empty(),
            "seed {SEED:#x}: {} of {} pairs: {:#?}",
            wrong.len(),
            family_1 + family_2,
            &wrong[..wrong.len().min(8)]
        );
        // Every two of the variants of each seeded filter, for each kind.
        let every_two = CUTOFF_VALUES * (CUTOFF_VALUES - 1) / 2;
        assert_eq!(
            family_1,
            KINDS * FILTERS * every_two,
            "seed {SEED:#x}: the pairs of family 1"
        );
        assert!(
            family_1 >= 1_000,
            "seed {SEED:#x}: family 1 has {family_1} pairs"
        );
        // A literal read as a time, asked first: alone, and first of two
        // with `AND` and with `OR` beside each seeded filter; each text that
        // reads against each that does not.
        let told_apart =
            KINDS * read_as_a_time.len() * (1 + 2 * BESIDE) * READ.len() * NOT_READ.len();
        assert!(
            with_two_answers >= told_apart,
            "seed {SEED:#x}: family 2 has {family_2} pairs, {with_two_answers} with two answers; its construction gives at least {told_apart}"
        );
    }
}
