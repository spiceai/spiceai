// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! [`MemTable`] for querying `Vec<RecordBatch>` by `DataFusion`.

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder};
use arrow::compute::filter_record_batch;
use datafusion::catalog::Session;
use datafusion::dataframe::DataFrame;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::scalar::ScalarValue;
use datafusion_table_providers::util::column_reference::ColumnReference;
use datafusion_table_providers::util::constraints::{
    UpsertOptions, validate_batch_with_constraints,
};
use datafusion_table_providers::util::on_conflict::OnConflict;
use futures::stream;
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Debug};

use std::sync::{Arc, Mutex};

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use arrow_row::{RowConverter, SortField};
use async_trait::async_trait;
use datafusion::common::{Constraint, Constraints, SchemaExt};
use datafusion::datasource::{TableProvider, TableType, provider_as_source};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, Operator, is_not_true};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use futures::StreamExt;
use tokio::sync::RwLock;

use crate::delete::{DeletionExec, DeletionSink};
use datafusion_table_providers::util::retriable_error::check_and_mark_retriable_error;

/// Hashes primary keys with a fixed seed, so key sets built by different hasher
/// instances agree on lookups.
///
/// A set builds a fresh hasher for every key it hashes. `XxHash64` keeps its
/// streaming state inline, where the streaming `XxHash3_64` heap-allocates its
/// state and derives a secret from the seed each time, which turned every pass over
/// a table's keys into an allocation per key.
#[derive(Clone)]
struct PrimaryKeyHasher {
    hasher: twox_hash::XxHash64,
}

impl Default for PrimaryKeyHasher {
    fn default() -> Self {
        Self {
            hasher: twox_hash::XxHash64::with_seed(7),
        }
    }
}

impl std::hash::Hasher for PrimaryKeyHasher {
    fn finish(&self) -> u64 {
        self.hasher.finish()
    }

    fn write(&mut self, bytes: &[u8]) {
        self.hasher.write(bytes);
    }
}

/// Type alias for partition data
pub type PartitionData = Arc<RwLock<Vec<RecordBatch>>>;

const DELETE_REPLACE_MAX_RETRIES: usize = 8;

/// In-memory data source for presenting a `Vec<RecordBatch>` as a
/// data source that can be queried by `DataFusion`. This allows data to
/// be pre-loaded into memory and then repeatedly queried without
/// incurring additional file I/O overhead.
#[derive(Debug)]
pub struct MemTable {
    schema: SchemaRef,
    pub(crate) batches: Vec<PartitionData>,
    constraints: Constraints,
    column_defaults: HashMap<String, Expr>,
    /// Optional pre-known sort order(s). Must be `SortExpr`s.
    /// inserting data into this table removes the order
    pub sort_order: Arc<Mutex<Vec<Vec<Expr>>>>,

    pub on_conflict: Option<OnConflict>,

    /// How an [`OnConflict::Upsert`] resolves primary key duplicates within one write
    /// (`upsert_dedup` / `upsert_dedup_by_row_id`).
    upsert_options: UpsertOptions,

    /// Optional columns to sort by during insert operations.
    /// When specified, data is sorted before being written to improve
    /// zone map efficiency for range queries.
    sort_columns: Vec<String>,
}

impl MemTable {
    /// Create a new in-memory table from the provided schema and record batches
    pub fn try_new(schema: SchemaRef, mut partitions: Vec<Vec<RecordBatch>>) -> Result<Self> {
        for batches in partitions.iter().flatten() {
            let batches_schema = batches.schema();
            if !schema.contains(&batches_schema) {
                tracing::debug!(
                    "mem table schema does not contain batches schema. \
                        Target_schema: {schema:?}. Batches Schema: {batches_schema:?}"
                );
                return Err(DataFusionError::Plan(
                    "Mismatch between schema and batches".to_string(),
                ));
            }
        }

        // Add at least one partition
        if partitions.is_empty() {
            partitions.extend([vec![]]);
        }

        Ok(Self {
            schema,
            batches: partitions
                .into_iter()
                .map(|e| Arc::new(RwLock::new(e)))
                .collect::<Vec<_>>(),
            constraints: Constraints::new_unverified(vec![]),
            column_defaults: HashMap::new(),
            sort_order: Arc::new(Mutex::new(vec![])),
            on_conflict: None,
            upsert_options: UpsertOptions::default(),
            sort_columns: Vec::new(),
        })
    }

    #[must_use]
    pub fn with_sort_columns(mut self, sort_columns: Vec<String>) -> Self {
        self.sort_columns = sort_columns;
        self
    }

    #[must_use]
    pub fn with_on_conflict(mut self, on_conflict: OnConflict) -> Self {
        if !matches!(
            on_conflict,
            OnConflict::Upsert(_) | OnConflict::DoNothing(_)
        ) {
            tracing::warn!(
                "In-memory tables only support on_conflict upsert or drop on the primary key, but got: {on_conflict:?}. Setting will be ignored."
            );
            return self;
        }

        self.on_conflict = Some(on_conflict);
        self
    }

    /// Sets how an [`OnConflict::Upsert`] resolves rows that share a primary key within one write.
    ///
    /// * `remove_duplicates` (`upsert_dedup`): exact duplicate rows collapse to one; rows that share
    ///   a primary key but differ elsewhere are still an error.
    /// * `last_write_wins` (`upsert_dedup_by_row_id`): the last row for each primary key wins.
    #[must_use]
    pub fn with_upsert_options(mut self, upsert_options: UpsertOptions) -> Self {
        self.upsert_options = upsert_options;
        self
    }

    pub async fn try_with_constraints(mut self, constraints: Constraints) -> Result<Self> {
        self.ensure_batches_satisfy_constraints(&constraints)
            .await?;
        self.constraints = constraints;
        Ok(self)
    }

    async fn ensure_batches_satisfy_constraints(&self, constraints: &Constraints) -> Result<()> {
        if constraints.iter().len() == 0 {
            return Ok(());
        }
        // Keep track of uniquness of rows per constraint.
        let mut constraint_keys: Vec<
            HashSet<String, std::hash::BuildHasherDefault<PrimaryKeyHasher>>,
        > = Vec::with_capacity(constraints.iter().len());
        for b in &self.batches {
            let p = &*b.read().await;
            let p: Vec<_> = p.iter().collect();
            for (i, c) in constraints.iter().enumerate() {
                let valid_ids = match c {
                    Constraint::PrimaryKey(pk) => {
                        let pks = primary_key_identifier(&p, pk)?;
                        check_and_filter_non_null_unique_primary_keys::<
                            std::hash::BuildHasherDefault<PrimaryKeyHasher>,
                        >(&pks, constraint_keys.get(i))?
                    }
                    Constraint::Unique(u) => {
                        let ids = constraint_identifiers(&p, u)?;
                        let as_str: Vec<_> = ids.iter().map(String::as_str).collect();
                        check_and_filter_unique_constraint::<
                            std::hash::BuildHasherDefault<PrimaryKeyHasher>,
                        >(&as_str, constraint_keys.get(i))?
                    }
                };
                // Keep track of ids to ensure uniqueness across all partitions.
                if let Some(existing) = constraint_keys.get_mut(i) {
                    existing.extend(valid_ids);
                } else {
                    constraint_keys.insert(i, valid_ids);
                }
            }
        }

        Ok(())
    }

    /// Attempt to retrieve the primary key from the constraints, and ensure that there are no unsupported [`Constraint::Unique`].
    fn get_and_ensure_only_primary_keys(&self) -> Result<Option<Vec<usize>>> {
        if let Some(constraints) = self.constraints() {
            match constraints.iter().next() {
                Some(Constraint::PrimaryKey(pk)) => {
                    return Ok(Some(pk.clone()));
                }
                Some(Constraint::Unique(_)) => {
                    return Err(DataFusionError::Execution(
                        "Unique constraints are not supported for in-memory tables. If possible, consider using a primary key.".to_string(),
                    ));
                }
                _ => return Ok(None),
            }
        }
        Ok(None)
    }

    fn verify_on_conflict_matches_primary_key(
        &self,
        pk: &[usize],
        on_conflict: &ColumnReference,
    ) -> Result<()> {
        let schema = self.schema();

        let pk_names: HashSet<&str> = pk
            .iter()
            .map(|&idx| schema.field(idx).name().as_str())
            .collect();

        let on_conflict_set: HashSet<&str> = on_conflict.iter().collect();

        if pk_names != on_conflict_set {
            return Err(DataFusionError::Execution(
                "Primary key columns must match the on_conflict definition".to_string(),
            ));
        }
        Ok(())
    }

    /// Assign column defaults
    #[must_use]
    pub fn with_column_defaults(mut self, column_defaults: HashMap<String, Expr>) -> Self {
        self.column_defaults = column_defaults;
        self
    }
}

#[async_trait]
impl TableProvider for MemTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn constraints(&self) -> Option<&Constraints> {
        Some(&self.constraints)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut partitions = vec![];
        for arc_inner_vec in &self.batches {
            let inner_vec = arc_inner_vec.read().await;
            partitions.push(inner_vec.clone());
        }
        Ok(Arc::new(DataSourceExec::new(Arc::new(
            MemorySourceConfig::try_new(
                &partitions,
                self.schema(),
                projection.map(<[usize]>::to_vec),
            )?,
        ))))
    }

    /// Returns an `ExecutionPlan` that inserts the execution results of a given [`ExecutionPlan`] into this [`MemTable`].
    ///
    /// The [`ExecutionPlan`] must have the same schema as this [`MemTable`].
    ///
    /// # Arguments
    ///
    /// * `state` - The [`SessionState`] containing the context for executing the plan.
    /// * `input` - The [`ExecutionPlan`] to execute and insert.
    ///
    /// # Returns
    ///
    /// * A plan that returns the number of rows written.
    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        overwrite: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Create a physical plan from the logical plan.
        // Check that the schema of the plan matches the schema of this table.
        if let Err(e) = self
            .schema()
            .logically_equivalent_names_and_types(&input.schema())
        {
            return Err(DataFusionError::Execution(format!(
                "Inserting query must have the same schema with the table. {e}"
            )));
        }

        let primary_key = self.get_and_ensure_only_primary_keys()?;

        // In-memory tables only support primary keys constraints. Support for `OnConflict` is limited to `Upsert` matching the primary key.
        // So we verify that the `on_conflict` and  the primary key matches
        if let (
            Some(OnConflict::Upsert(on_conflict) | OnConflict::DoNothing(on_conflict)),
            Some(pk),
        ) = (&self.on_conflict, &primary_key)
        {
            self.verify_on_conflict_matches_primary_key(pk, on_conflict)?;
        }

        let sink = Arc::new(MemSink::new(
            self.batches.clone(),
            overwrite,
            primary_key,
            self.schema(),
            self.on_conflict.clone(),
            self.upsert_options.clone(),
            self.sort_columns.clone(),
        ));
        Ok(Arc::new(DataSinkExec::new(input, sink, None)))
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.column_defaults.get(column)
    }

    async fn delete_from(
        &self,
        _state: &dyn Session,
        filters: Vec<Expr>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let primary_key = self.constraints().and_then(|constraints| {
            constraints.iter().find_map(|constraint| match constraint {
                Constraint::PrimaryKey(primary_key) => Some(primary_key.clone()),
                Constraint::Unique(_) => None,
            })
        });

        Ok(Arc::new(DeletionExec::new(Arc::new(MemDeletionSink::new(
            self.batches.clone(),
            self.schema(),
            primary_key,
            &filters,
        )))))
    }
}

impl MemTable {
    /// Deletes one matching row from this table for each row in `rows`, matching by the
    /// full Arrow row representation.
    ///
    /// This is used by CDC streams that do not have a primary key but include a full
    /// before-image for deletes. It preserves duplicate row multiplicity by removing at
    /// most one existing row per delete row.
    pub async fn delete_matching_rows(&self, rows: &RecordBatch) -> Result<u64> {
        if rows.num_rows() == 0 {
            return Ok(0);
        }

        let rows = reorder_record_batch_to_schema(rows, &self.schema)?;
        let converter = row_converter_for_schema(&self.schema)?;
        let delete_counts = row_key_counts(&rows, &converter)?;

        for _ in 0..DELETE_REPLACE_MAX_RETRIES {
            let snapshot = snapshot_partitions(&self.batches).await;
            let (replacement, deleted) =
                delete_matching_rows_from_snapshot(&snapshot, &converter, &delete_counts)?;

            if replace_partitions_if_unchanged(&self.batches, &snapshot, replacement).await {
                return Ok(deleted);
            }
        }

        Err(concurrent_delete_error())
    }
}

fn delete_matching_rows_from_snapshot(
    snapshot: &[Vec<RecordBatch>],
    converter: &RowConverter,
    delete_counts: &HashMap<Vec<u8>, usize>,
) -> Result<(Vec<Vec<RecordBatch>>, u64)> {
    let mut delete_counts = delete_counts.clone();
    let mut deleted = 0_u64;
    let mut replacement = Vec::with_capacity(snapshot.len());

    for partition_batches in snapshot {
        let mut filtered_batches = Vec::with_capacity(partition_batches.len());

        for batch in partition_batches {
            if batch.num_rows() == 0 {
                continue;
            }

            let existing_rows = converter
                .convert_columns(batch.columns())
                .map_err(|source| DataFusionError::ArrowError(Box::new(source), None))?;
            let mut keep_row_builder = BooleanBuilder::with_capacity(batch.num_rows());
            let mut removed_from_batch = false;

            for row_idx in 0..batch.num_rows() {
                let key = existing_rows.row(row_idx);
                let should_delete = if let Some(count) = delete_counts.get_mut(key.as_ref()) {
                    if *count > 0 {
                        *count -= 1;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };

                if should_delete {
                    deleted += 1;
                    removed_from_batch = true;
                }
                keep_row_builder.append_value(!should_delete);
            }

            if removed_from_batch {
                let filtered_batch = filter_record_batch(batch, &keep_row_builder.finish())?;
                if filtered_batch.num_rows() > 0 {
                    filtered_batches.push(filtered_batch);
                }
            } else {
                filtered_batches.push(batch.clone());
            }
        }

        replacement.push(filtered_batches);
    }

    Ok((replacement, deleted))
}

async fn snapshot_partitions(batches: &[PartitionData]) -> Vec<Vec<RecordBatch>> {
    let mut snapshot = Vec::with_capacity(batches.len());
    for partition in batches {
        snapshot.push(partition.read().await.clone());
    }
    snapshot
}

async fn replace_partitions_if_unchanged(
    batches: &[PartitionData],
    expected: &[Vec<RecordBatch>],
    replacement: Vec<Vec<RecordBatch>>,
) -> bool {
    let writable_targets =
        futures::future::join_all(batches.iter().map(|target| target.write())).await;

    if writable_targets
        .iter()
        .zip(expected)
        .any(|(current, expected)| !record_batches_are_same(current.as_slice(), expected))
    {
        return false;
    }

    for (mut target, batches) in writable_targets.into_iter().zip(replacement) {
        *target = batches;
    }

    true
}

fn record_batches_are_same(left: &[RecordBatch], right: &[RecordBatch]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| record_batch_is_same(left, right))
}

fn record_batch_is_same(left: &RecordBatch, right: &RecordBatch) -> bool {
    let left_schema = left.schema();
    let right_schema = right.schema();

    left.num_rows() == right.num_rows()
        && left.num_columns() == right.num_columns()
        && Arc::ptr_eq(&left_schema, &right_schema)
        && left
            .columns()
            .iter()
            .zip(right.columns())
            .all(|(left, right)| Arc::ptr_eq(left, right))
}

fn concurrent_delete_error() -> DataFusionError {
    DataFusionError::Execution(format!(
        "Failed to delete rows from in-memory table because concurrent writes modified the table during {DELETE_REPLACE_MAX_RETRIES} delete attempts; retry the delete"
    ))
}

fn row_converter_for_schema(schema: &SchemaRef) -> Result<RowConverter> {
    let sort_fields = schema
        .fields()
        .iter()
        .map(|field| SortField::new(field.data_type().clone()))
        .collect();

    RowConverter::new(sort_fields)
        .map_err(|source| DataFusionError::ArrowError(Box::new(source), None))
}

fn reorder_record_batch_to_schema(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let batch_schema = batch.schema();
    if schema.fields().len() != batch_schema.fields().len() {
        return Err(DataFusionError::Execution(format!(
            "Deleting rows by full-row match requires the same number of columns as the table. Expected {}, got {}.",
            schema.fields().len(),
            batch_schema.fields().len()
        )));
    }

    for field in schema.fields() {
        let index = batch_schema.index_of(field.name()).map_err(|e| {
            DataFusionError::Execution(format!(
                "Deleting rows by full-row match requires table column '{}' in the delete batch. {e}",
                field.name()
            ))
        })?;
        let batch_field = batch_schema.field(index);
        if field.data_type() != batch_field.data_type() {
            return Err(DataFusionError::Execution(format!(
                "Deleting rows by full-row match requires table column '{}' to have type {}, got {}.",
                field.name(),
                field.data_type(),
                batch_field.data_type()
            )));
        }
    }

    if schema
        .fields()
        .iter()
        .zip(batch_schema.fields().iter())
        .all(|(field, batch_field)| {
            field.name() == batch_field.name() && field.data_type() == batch_field.data_type()
        })
    {
        return Ok(batch.clone());
    }

    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            let index = batch_schema.index_of(field.name()).map_err(|e| {
                DataFusionError::Execution(format!(
                    "Deleting rows by full-row match requires table column '{}' in the delete batch. {e}",
                    field.name()
                ))
            })?;
            Ok(Arc::clone(batch.column(index)) as ArrayRef)
        })
        .collect::<Result<Vec<_>>>()?;

    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|source| DataFusionError::ArrowError(Box::new(source), None))
}

fn row_key_counts(
    batch: &RecordBatch,
    converter: &RowConverter,
) -> Result<HashMap<Vec<u8>, usize>> {
    let rows = converter
        .convert_columns(batch.columns())
        .map_err(|source| DataFusionError::ArrowError(Box::new(source), None))?;
    let mut counts = HashMap::with_capacity(batch.num_rows());

    for row_idx in 0..rows.num_rows() {
        *counts
            .entry(rows.row(row_idx).as_ref().to_vec())
            .or_insert(0) += 1;
    }

    Ok(counts)
}

/// Implements for writing to a [`MemTable`]
struct MemSink {
    /// Target locations for writing data
    batches: Vec<PartitionData>,
    overwrite: InsertOp,

    /// Optional primary key columns. If present, primary key values must be unique, ordered ascendingly.
    primary_key: Option<Vec<usize>>,
    schema: SchemaRef,
    on_conflict: Option<OnConflict>,
    upsert_options: UpsertOptions,

    /// Optional columns to sort by before writing
    sort_columns: Vec<String>,
}

impl Debug for MemSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemSink")
            .field("num_partitions", &self.batches.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for MemSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                let partition_count = self.batches.len();
                write!(f, "MemoryTable (partitions={partition_count})")
            }
        }
    }
}

impl MemSink {
    fn new(
        batches: Vec<PartitionData>,
        overwrite: InsertOp,
        primary_key: Option<Vec<usize>>,
        schema: SchemaRef,
        on_conflict: Option<OnConflict>,
        upsert_options: UpsertOptions,
        sort_columns: Vec<String>,
    ) -> Self {
        Self {
            batches,
            overwrite,
            primary_key: primary_key.map(|pks| {
                let mut z = pks;
                z.sort_unstable();
                z
            }),
            schema,
            on_conflict,
            upsert_options,
            sort_columns,
        }
    }

    /// Resolves primary key duplicates within one write as the configured `on_conflict` asks,
    /// so the uniqueness check that follows only fails when the duplicates were not resolvable.
    ///
    /// `batches` must be in arrival order: `drop` keeps the first row per key and
    /// `upsert_dedup_by_row_id` keeps the last.
    async fn resolve_duplicates_in_write(
        &self,
        batches: Vec<RecordBatch>,
        pks: &[usize],
    ) -> Result<Vec<RecordBatch>> {
        let resolves_duplicates = match &self.on_conflict {
            Some(OnConflict::DoNothing(_)) => true,
            Some(OnConflict::Upsert(_)) => {
                self.upsert_options.remove_duplicates || self.upsert_options.last_write_wins
            }
            _ => false,
        };
        if !resolves_duplicates || matches!(self.overwrite, InsertOp::Replace) {
            return Ok(batches);
        }

        // Common case: no duplicates, nothing to resolve.
        let converter = primary_key_row_converter(&self.schema, pks)?;
        let mut keys = Vec::new();
        for batch in &batches {
            keys.extend(primary_key_rows(batch, pks, &converter)?);
        }
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(keys.len());
        let has_duplicates = keys
            .iter()
            .flatten()
            .any(|key| !seen.insert(key.as_slice()));
        if !has_duplicates {
            return Ok(batches);
        }

        if matches!(self.on_conflict, Some(OnConflict::DoNothing(_))) {
            return keep_first_per_key(&batches, &keys);
        }

        // The shared helper adds these working columns, and would overwrite a user column of the
        // same name.
        if let Some(field) = self
            .schema
            .fields()
            .iter()
            .find(|field| DEDUP_WORKING_COLUMNS.contains(&field.name().as_str()))
        {
            return Err(DataFusionError::Plan(format!(
                "on_conflict upsert options cannot be used on a table with a column named '{}'",
                field.name()
            )));
        }

        let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(pks.to_vec())]);
        validate_batch_with_constraints(batches, &constraints, &self.upsert_options)
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))?
            .into_iter()
            .map(|batch| {
                arrow_tools::record_batch::try_cast_to(batch, Arc::clone(&self.schema))
                    .map_err(DataFusionError::from)
            })
            .collect()
    }
}

/// Columns `validate_batch_with_constraints` adds while resolving duplicates.
const DEDUP_WORKING_COLUMNS: [&str; 2] = ["__row_num", "__max_row_num"];

/// A [`RowConverter`] over the primary key columns `pks` of `schema`.
fn primary_key_row_converter(schema: &SchemaRef, pks: &[usize]) -> Result<RowConverter> {
    let sort_fields = pks
        .iter()
        .map(|&idx| SortField::new(schema.field(idx).data_type().clone()))
        .collect();
    RowConverter::new(sort_fields)
        .map_err(|source| DataFusionError::ArrowError(Box::new(source), None))
}

/// Each row's primary key in `batch` as its `arrow_row` encoding, or `None` when any key column
/// is null.
///
/// Unlike [`extract_primary_keys_str`], the encoding is collision-free: two rows share a key
/// only when every key column is equal, so it is safe to discard a row on a key match.
fn primary_key_rows(
    batch: &RecordBatch,
    pks: &[usize],
    converter: &RowConverter,
) -> Result<Vec<Option<Vec<u8>>>> {
    let columns: Vec<ArrayRef> = pks
        .iter()
        .map(|&idx| Arc::clone(batch.column(idx)))
        .collect();
    let rows = converter
        .convert_columns(&columns)
        .map_err(|source| DataFusionError::ArrowError(Box::new(source), None))?;
    Ok((0..batch.num_rows())
        .map(|row_idx| {
            if columns.iter().any(|column| column.is_null(row_idx)) {
                None
            } else {
                Some(rows.row(row_idx).as_ref().to_vec())
            }
        })
        .collect())
}

/// Keeps the first row for each primary key in `batches` (in order). `keys` holds one key per
/// row across `batches`, from [`primary_key_rows`]; rows with a null key are kept so the null
/// check can reject them.
fn keep_first_per_key(
    batches: &[RecordBatch],
    keys: &[Option<Vec<u8>>],
) -> Result<Vec<RecordBatch>> {
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(keys.len());
    let mut keys = keys.iter();
    let mut kept = Vec::with_capacity(batches.len());
    for batch in batches {
        let mask: BooleanArray = (&mut keys)
            .take(batch.num_rows())
            .map(|key| Some(key.as_deref().is_none_or(|key| seen.insert(key))))
            .collect();
        let filtered = filter_record_batch(batch, &mask)?;
        if filtered.num_rows() > 0 {
            kept.push(filtered);
        }
    }
    Ok(kept)
}

/// Drops the rows of `batches` whose primary key is held by a row of `existing`
/// (`on_conflict: drop` keeps the stored row).
fn drop_existing_keys(
    batches: Vec<RecordBatch>,
    existing: &[&RecordBatch],
    schema: &SchemaRef,
    pks: &[usize],
) -> Result<Vec<RecordBatch>> {
    if existing.iter().all(|batch| batch.num_rows() == 0) {
        return Ok(batches);
    }
    let converter = primary_key_row_converter(schema, pks)?;
    let mut existing_keys = HashSet::new();
    for batch in existing {
        existing_keys.extend(
            primary_key_rows(batch, pks, &converter)?
                .into_iter()
                .flatten(),
        );
    }
    let mut kept = Vec::with_capacity(batches.len());
    for batch in batches {
        let mask: BooleanArray = primary_key_rows(&batch, pks, &converter)?
            .into_iter()
            .map(|key| Some(key.is_none_or(|key| !existing_keys.contains(&key))))
            .collect();
        let filtered = filter_record_batch(&batch, &mask)?;
        if filtered.num_rows() > 0 {
            kept.push(filtered);
        }
    }
    Ok(kept)
}

/// Check that all primary key ids are non-null and unique.
///
/// If `existing_pks` is provided, also check uniqueness of `pks` against `existing_pks`.
///
/// Returns a set of unique, non-null primary key ids.
///
/// # Visibility
/// This function is public for benchmarking purposes.
pub(crate) fn check_and_filter_non_null_unique_primary_keys<S: std::hash::BuildHasher + Default>(
    pks: &[Option<String>],
    existing_pks: Option<&HashSet<String, S>>,
) -> Result<HashSet<String, S>> {
    let num_pks = pks.len();

    // First check uniqueness
    let non_null_pks: Vec<&str> = pks.iter().filter_map(|opt| opt.as_deref()).collect();
    let unique_set = check_and_filter_unique_constraint::<S>(&non_null_pks, existing_pks)?;

    if num_pks != non_null_pks.len() {
        return Err(DataFusionError::Execution(
            "Primary key values must be non-null".to_string(),
        ));
    }
    Ok(unique_set)
}

/// Check that all non-null primary key ids are unique.
///
/// If `existing_ids` is provided, also check uniqueness of `ids` against `existing_ids`. Do
/// not check for nullity, or uniqueness of null values.
///
/// Returns a set of unique ids.
///
/// # Visibility
/// This function is public for benchmarking purposes.
pub(crate) fn check_and_filter_unique_constraint<S: std::hash::BuildHasher + Default>(
    ids: &[&str],
    existing_ids: Option<&HashSet<String, S>>,
) -> Result<HashSet<String, S>> {
    // Optimization: For large datasets, sort first then check for duplicates
    // This can be faster than HashSet insertion for very large batches due to better cache locality
    if ids.len() > 10_000 {
        // For large datasets, sort and check for consecutive duplicates
        let mut sorted_ids: Vec<&str> = ids.to_vec();
        sorted_ids.sort_unstable();

        // Build HashSet incrementally while validating uniqueness
        // This avoids a separate O(n) allocation pass after validation
        let mut unique_set = HashSet::with_capacity_and_hasher(ids.len(), S::default());

        if let Some(existing) = existing_ids {
            // Path with existing IDs check
            let mut prev: Option<&str> = None;
            for &id in &sorted_ids {
                // Check for consecutive duplicates in sorted array
                if prev.is_some_and(|p| p == id) {
                    return Err(DataFusionError::Execution(
                        "Primary key values must be unique".to_string(),
                    ));
                }

                // Check against existing ids
                if existing.contains(id) {
                    return Err(DataFusionError::Execution(format!(
                        "Primary key ({id}) already exists and is not unique"
                    )));
                }

                // Insert into set while validating (only allocate once per string)
                unique_set.insert(id.to_string());
                prev = Some(id);
            }
        } else {
            // Fast path without existing IDs check
            let mut prev: Option<&str> = None;
            for &id in &sorted_ids {
                // Check for consecutive duplicates in sorted array
                if prev.is_some_and(|p| p == id) {
                    return Err(DataFusionError::Execution(
                        "Primary key values must be unique".to_string(),
                    ));
                }

                // Insert into set while validating (only allocate once per string)
                unique_set.insert(id.to_string());
                prev = Some(id);
            }
        }

        Ok(unique_set)
    } else {
        // For smaller datasets, use HashSet (better for small sizes).
        // Check with &str first so duplicate/conflict paths do not allocate a throwaway String.
        let mut unique_set = HashSet::with_capacity_and_hasher(ids.len(), S::default());
        for &id in ids {
            if unique_set.contains(id) {
                return Err(DataFusionError::Execution(
                    "Primary key values must be unique".to_string(),
                ));
            }
            if existing_ids.is_some_and(|existing| existing.contains(id)) {
                return Err(DataFusionError::Execution(format!(
                    "Primary key ({id}) already exists and is not unique"
                )));
            }
            unique_set.insert(id.to_string());
        }

        Ok(unique_set)
    }
}

/// Format an unsigned integer into a `String` via a stack digit buffer (avoids `fmt` machinery).
#[inline]
fn u64_to_key_string(mut n: u64) -> String {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    match String::from_utf8(buf[i..].to_vec()) {
        Ok(s) => s,
        // Only ASCII digits are written above; this branch is unreachable in practice.
        Err(e) => String::from_utf8_lossy(&e.into_bytes()).into_owned(),
    }
}

/// Format a signed integer into a `String` via a stack digit buffer (avoids `fmt` machinery).
#[inline]
fn i64_to_key_string(n: i64) -> String {
    if n >= 0 {
        return u64_to_key_string(n.cast_unsigned());
    }
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    let mut n = n.unsigned_abs();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    i -= 1;
    buf[i] = b'-';
    match String::from_utf8(buf[i..].to_vec()) {
        Ok(s) => s,
        Err(e) => String::from_utf8_lossy(&e.into_bytes()).into_owned(),
    }
}

/// Create primary key values for a [`RecordBatch`]. For composite keys, values are concatenated with a delimiter '|'.
///
/// `pk_indices_ordered` should be in ascending order.
///
/// If any primary key value is `Null`, the entire key is [`Option::None`].
///
/// # Visibility
/// This function is public for benchmarking purposes.
pub(crate) fn extract_primary_keys_str(
    batch: &RecordBatch,
    pk_indices_ordered: &[usize],
) -> Result<Vec<Option<String>>> {
    use arrow::datatypes::DataType;

    let num_rows = batch.num_rows();

    // Optimization: Fast path for single-column primary keys
    // Avoids ScalarValue conversion and string concatenation overhead
    if pk_indices_ordered.len() == 1 {
        let col = batch.column(pk_indices_ordered[0]);
        let mut keys = Vec::with_capacity(num_rows);

        // Further optimization: Use direct downcasting for common primitive types
        // This avoids the expensive ScalarValue::try_from_array() conversion
        match col.data_type() {
            DataType::Int8 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::Int8Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to Int8Array".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(i64_to_key_string(i64::from(array.value(row_idx))))
                    });
                }
            }
            DataType::Int16 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::Int16Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to Int16Array".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(i64_to_key_string(i64::from(array.value(row_idx))))
                    });
                }
            }
            DataType::Int32 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to Int32Array".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(i64_to_key_string(i64::from(array.value(row_idx))))
                    });
                }
            }
            DataType::Int64 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to Int64Array".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(i64_to_key_string(array.value(row_idx)))
                    });
                }
            }
            DataType::UInt8 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::UInt8Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to UInt8Array".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(u64_to_key_string(u64::from(array.value(row_idx))))
                    });
                }
            }
            DataType::UInt16 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::UInt16Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to UInt16Array".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(u64_to_key_string(u64::from(array.value(row_idx))))
                    });
                }
            }
            DataType::UInt32 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::UInt32Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to UInt32Array".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(u64_to_key_string(u64::from(array.value(row_idx))))
                    });
                }
            }
            DataType::UInt64 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::UInt64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to UInt64Array".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(u64_to_key_string(array.value(row_idx)))
                    });
                }
            }
            DataType::Utf8 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("Failed to downcast to StringArray".to_string())
                    })?;
                for row_idx in 0..num_rows {
                    // Ownership is required by the Vec<Option<String>> return type.
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(String::from(array.value(row_idx)))
                    });
                }
            }
            DataType::LargeUtf8 => {
                let array = col
                    .as_any()
                    .downcast_ref::<arrow::array::LargeStringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "Failed to downcast to LargeStringArray".to_string(),
                        )
                    })?;
                for row_idx in 0..num_rows {
                    keys.push(if array.is_null(row_idx) {
                        None
                    } else {
                        Some(String::from(array.value(row_idx)))
                    });
                }
            }
            // Fallback to ScalarValue conversion for less common types
            _ => {
                for row_idx in 0..num_rows {
                    if col.is_null(row_idx) {
                        keys.push(None);
                    } else {
                        let val = ScalarValue::try_from_array(col, row_idx)
                            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                        keys.push(Some(val.to_string()));
                    }
                }
            }
        }
        return Ok(keys);
    }

    // Composite key path: concatenate into one String (no intermediate Vec of part Strings).
    let mut keys = Vec::with_capacity(num_rows);

    'row: for row_idx in 0..num_rows {
        let mut key = String::new();
        for (part_i, &col_idx) in pk_indices_ordered.iter().enumerate() {
            let col = batch.column(col_idx);

            // Optimization: Check nullity first before expensive conversion
            if col.is_null(row_idx) {
                keys.push(None);
                continue 'row;
            }

            let val = ScalarValue::try_from_array(col, row_idx)
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            if part_i > 0 {
                key.push('|');
            }
            // `String` as `fmt::Write` never fails; append Display output without a temp String.
            let _ = std::fmt::Write::write_fmt(&mut KeyPartWriter(&mut key), format_args!("{val}"));
        }
        keys.push(Some(key));
    }

    Ok(keys)
}

/// Appends one part of a composite key, escaping `\\` and the `|` delimiter so that distinct
/// keys such as `("a|b", "c")` and `("a", "b|c")` never render alike.
struct KeyPartWriter<'a>(&'a mut String);

impl std::fmt::Write for KeyPartWriter<'_> {
    fn write_str(&mut self, part: &str) -> fmt::Result {
        if !part.contains(['|', '\\']) {
            self.0.push_str(part);
            return Ok(());
        }
        for c in part.chars() {
            if c == '|' || c == '\\' {
                self.0.push('\\');
            }
            self.0.push(c);
        }
        Ok(())
    }
}

fn extract_constraint_keys_str(
    batch: &RecordBatch,
    pk_indices_ordered: &[usize],
) -> Result<Vec<String>> {
    let num_rows = batch.num_rows();
    let mut keys = Vec::with_capacity(num_rows);

    for row_idx in 0..num_rows {
        let mut key = String::new();
        for (part_i, &col_idx) in pk_indices_ordered.iter().enumerate() {
            let col = batch.column(col_idx);
            let val = ScalarValue::try_from_array(col, row_idx)
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            if part_i > 0 {
                key.push('|');
            }
            let _ = std::fmt::Write::write_fmt(&mut KeyPartWriter(&mut key), format_args!("{val}"));
        }
        keys.push(key);
    }

    Ok(keys)
}

fn constraint_identifiers(rb: &[&RecordBatch], constraint_idx: &[usize]) -> Result<Vec<String>> {
    let mut total_rows = 0usize;
    for b in rb {
        total_rows += b.num_rows();
    }
    let mut new_keys = Vec::with_capacity(total_rows);
    for b in rb {
        new_keys.extend(extract_constraint_keys_str(b, constraint_idx)?);
    }
    Ok(new_keys)
}

/// Filter elements of `existing_batches` that have primary keys from `overwriting_primary_keys`.
///
/// This is one part of `InsertOp::Replace` functionality, and still requires the new rows (with conflicting PKs), to be added.
///
/// This function modifies `existing_batches` in place. All-or-nothing: on `Err` it still
/// holds exactly the batches it held before the call, so an overwrite that cannot be applied
/// does not take the rows it was filtering with it.
///
/// # Visibility
/// This function is public for benchmarking purposes.
pub(crate) fn filter_existing<S: std::hash::BuildHasher>(
    existing_batches: &mut Vec<RecordBatch>,
    overwriting_primary_keys: &HashSet<String, S>,
    pk_indices_ordered: &[usize],
) -> Result<()> {
    if existing_batches.is_empty() {
        return Ok(());
    }

    // Optimization: For large key sets, convert to sorted vector for binary search
    // Binary search is O(log n) vs HashSet's O(1), but has better cache locality
    // and can be faster for moderately sized sets due to fewer cache misses
    let use_sorted_search = overwriting_primary_keys.len() > 1000;
    let sorted_keys = if use_sorted_search {
        let mut keys: Vec<&str> = overwriting_primary_keys
            .iter()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        Some(keys)
    } else {
        None
    };
    let is_overwritten = |key: &str| match &sorted_keys {
        Some(sorted) => sorted.binary_search(&key).is_ok(),
        None => overwriting_primary_keys.contains(key),
    };

    // Instead of concatenating, we can filter each batch individually.
    //
    // Read the batches rather than draining them: both steps below are fallible, and
    // `existing_batches` is the table's only copy of these rows. Draining as we went would
    // leave it empty on the error path, turning a failed overwrite into the loss of every
    // row the table held.
    //
    // A batch that loses no row is kept as it is, with no filter mask built for it: an
    // upsert usually replaces no existing row at all.
    let mut filtered = Vec::with_capacity(existing_batches.len());
    let mut changed = false;
    for batch in existing_batches.iter() {
        if batch.num_rows() == 0 {
            changed = true;
            continue;
        }
        match rows_to_keep(batch, pk_indices_ordered, &is_overwritten)? {
            None => filtered.push(batch.clone()),
            Some(keep) => {
                changed = true;
                let filtered_batch = filter_record_batch(batch, &keep)?;
                if filtered_batch.num_rows() > 0 {
                    filtered.push(filtered_batch);
                }
            }
        }
    }

    // Every fallible step is done, so the batches can be replaced without losing rows.
    if changed {
        *existing_batches = filtered;
    }
    Ok(())
}

/// Calls `visit` with each row's primary key, as [`extract_primary_keys_str`] renders it,
/// stopping at the first error `visit` returns.
///
/// A single string key is visited as the `&str` its array already holds, so a pass over
/// a table's keys allocates nothing for the tables whose keys are strings; any other key
/// is rendered by [`extract_primary_keys_str`].
fn for_each_primary_key(
    batch: &RecordBatch,
    pk_indices_ordered: &[usize],
    mut visit: impl FnMut(usize, Option<&str>) -> Result<()>,
) -> Result<()> {
    use arrow::datatypes::DataType;

    if let [pk] = pk_indices_ordered {
        let column = batch.column(*pk);
        match column.data_type() {
            DataType::Utf8 => {
                let keys = column.as_string::<i32>();
                for row_idx in 0..keys.len() {
                    visit(
                        row_idx,
                        (!keys.is_null(row_idx)).then(|| keys.value(row_idx)),
                    )?;
                }
                return Ok(());
            }
            DataType::LargeUtf8 => {
                let keys = column.as_string::<i64>();
                for row_idx in 0..keys.len() {
                    visit(
                        row_idx,
                        (!keys.is_null(row_idx)).then(|| keys.value(row_idx)),
                    )?;
                }
                return Ok(());
            }
            _ => {}
        }
    }

    for (row_idx, key) in extract_primary_keys_str(batch, pk_indices_ordered)?
        .iter()
        .enumerate()
    {
        visit(row_idx, key.as_deref())?;
    }
    Ok(())
}

/// The rows of `batch` to keep once the rows whose primary key `is_removed` accepts
/// are dropped, or `None` when no row is dropped.
fn rows_to_keep(
    batch: &RecordBatch,
    pk_indices_ordered: &[usize],
    is_removed: &dyn Fn(&str) -> bool,
) -> Result<Option<BooleanArray>> {
    let num_rows = batch.num_rows();
    let mut keep: Option<BooleanBuilder> = None;
    for_each_primary_key(batch, pk_indices_ordered, |row_idx, key| {
        let Some(key) = key else {
            unreachable!(
                "Primary keys in `MemSink` record batch contain(s) null(s). This should be impossible, We check non-nullity of primary keys at insertion."
            );
        };
        let removed = is_removed(key);
        match &mut keep {
            Some(builder) => builder.append_value(!removed),
            None if removed => {
                let mut builder = BooleanBuilder::with_capacity(num_rows);
                builder.append_n(row_idx, true);
                builder.append_value(false);
                keep = Some(builder);
            }
            None => {}
        }
        Ok(())
    })?;
    Ok(keep.map(|mut builder| builder.finish()))
}

/// Fails if a row of `batch` has a primary key in `new_keys`, which appending the rows
/// `new_keys` belongs to would duplicate.
fn ensure_primary_keys_absent<S: std::hash::BuildHasher>(
    batch: &RecordBatch,
    pk_indices_ordered: &[usize],
    new_keys: &HashSet<String, S>,
) -> Result<()> {
    for_each_primary_key(batch, pk_indices_ordered, |_, key| match key {
        Some(key) if new_keys.contains(key) => Err(DataFusionError::Execution(format!(
            "Primary key ({key}) already exists and is not unique"
        ))),
        _ => Ok(()),
    })
}

// Public wrappers for benchmarking with standard hasher
#[cfg(feature = "bench")]
pub mod bench_wrappers {
    use std::collections::{HashSet, hash_map::RandomState};

    use super::{
        RecordBatch, Result,
        check_and_filter_non_null_unique_primary_keys as check_and_filter_pks_impl,
        check_and_filter_unique_constraint as check_constraint_impl,
        extract_primary_keys_str as extract_pks_impl, filter_existing as filter_existing_impl,
    };

    /// Public wrapper for benchmarking `check_and_filter_non_null_unique_primary_keys`
    #[expect(clippy::implicit_hasher)]
    pub fn check_and_filter_non_null_unique_primary_keys(
        pks: &[Option<String>],
        existing_pks: Option<&HashSet<String>>,
    ) -> Result<HashSet<String>> {
        check_and_filter_pks_impl::<RandomState>(pks, existing_pks)
    }

    /// Public wrapper for benchmarking `check_and_filter_unique_constraint`
    #[expect(clippy::implicit_hasher)]
    pub fn check_and_filter_unique_constraint(
        ids: &[&str],
        existing_ids: Option<&HashSet<String>>,
    ) -> Result<HashSet<String>> {
        check_constraint_impl::<RandomState>(ids, existing_ids)
    }

    /// Public wrapper for benchmarking `extract_primary_keys_str`
    pub fn extract_primary_keys_str(
        batch: &RecordBatch,
        pk_indices_ordered: &[usize],
    ) -> Result<Vec<Option<String>>> {
        extract_pks_impl(batch, pk_indices_ordered)
    }

    /// Public wrapper for benchmarking `filter_existing`
    #[expect(clippy::implicit_hasher)]
    pub fn filter_existing(
        existing_batches: &mut Vec<RecordBatch>,
        overwriting_primary_keys: &HashSet<String>,
        pk_indices_ordered: &[usize],
    ) -> Result<()> {
        filter_existing_impl::<RandomState>(
            existing_batches,
            overwriting_primary_keys,
            pk_indices_ordered,
        )
    }
}

fn primary_key_identifier(
    rb: &[&RecordBatch],
    primary_keys_ordered: &[usize],
) -> Result<Vec<Option<String>>> {
    let mut total_rows = 0usize;
    for b in rb {
        total_rows += b.num_rows();
    }
    let mut new_keys = Vec::with_capacity(total_rows);
    for b in rb {
        new_keys.extend(extract_primary_keys_str(b, primary_keys_ordered)?);
    }
    Ok(new_keys)
}

#[async_trait]
impl DataSink for MemSink {
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let num_partitions = self.batches.len();

        // Collect data in arrival order; duplicate resolution below depends on it.
        let mut arrived = vec![];
        let mut data = data;
        while let Some(batch) = data
            .next()
            .await
            .transpose()
            .map_err(check_and_mark_retriable_error)?
        {
            let batch = arrow_tools::record_batch::try_cast_to(batch, Arc::clone(&self.schema))
                .map_err(DataFusionError::from)?;
            arrived.push(batch);
        }

        if let Some(ref pks) = self.primary_key {
            arrived = self.resolve_duplicates_in_write(arrived, pks).await?;
        }

        let mut writable_targets: Vec<_> =
            futures::future::join_all(self.batches.iter().map(|target| target.write())).await;

        // `on_conflict: drop` keeps the stored row, so drop incoming rows whose key already exists.
        if let (InsertOp::Append, Some(OnConflict::DoNothing(_)), Some(pks)) =
            (self.overwrite, &self.on_conflict, &self.primary_key)
        {
            let existing: Vec<_> = writable_targets.iter().flat_map(|t| t.iter()).collect();
            arrived = drop_existing_keys(arrived, &existing, &self.schema, pks)?;
        }

        // Distribute data into partitions (round-robin)
        let mut new_batches = vec![vec![]; num_partitions];
        let mut row_count = 0;
        for (i, batch) in arrived.into_iter().enumerate() {
            row_count += batch.num_rows();
            new_batches[i % num_partitions].push(batch);
        }

        // Ensure new data has no primary key conflicts internally, and generate primary key ids for later comparison to existing partition data.
        // We must also check for null values in primary keys. With that we can safely assume [`self.batches`] has no null primary keys.
        //
        // For InsertOp::Replace, we allow duplicate primary keys in new data because the operation will:
        // 1. Remove all existing rows matching ANY of the new primary keys
        // 2. Insert all new rows (even if they share primary keys)
        // This is essential for caching scenarios where multiple result rows share the same request metadata.
        let mut new_key_set: HashSet<String, std::hash::BuildHasherDefault<PrimaryKeyHasher>> =
            HashSet::default();
        if let Some(ref pks) = self.primary_key {
            let batch_flat: Vec<_> = new_batches.iter().flatten().collect();
            let new_primary_key_ids = primary_key_identifier(&batch_flat, pks)?;

            // For InsertOp::Replace, we don't require unique primary keys in new data
            // because we'll remove all existing rows with these keys before inserting
            if matches!(self.overwrite, InsertOp::Replace) {
                // Just collect unique keys and check for nulls, don't enforce uniqueness
                for id in new_primary_key_ids {
                    if let Some(key) = id {
                        new_key_set.insert(key);
                    } else {
                        return Err(DataFusionError::Execution(
                            "Primary key values cannot be null".to_string(),
                        ));
                    }
                }
            } else {
                // For Append/Overwrite, require unique primary keys
                new_key_set = check_and_filter_non_null_unique_primary_keys::<
                    std::hash::BuildHasherDefault<PrimaryKeyHasher>,
                >(&new_primary_key_ids, None)?;
            }
        }

        for (target, mut batches) in writable_targets.iter_mut().zip(new_batches) {
            // Depending on [`InsertOp`], we may need to mutate the existing `target` before adding new data.
            match self.overwrite {
                // Ensure no primary key conflicts between new data that is being appended, and existing data (since we are not replacing).
                InsertOp::Append => {
                    if let Some(ref pks) = self.primary_key {
                        // Mem-table only supports on_conflict upsert that matches primary keys, so we
                        // remove existing data that collides with new primary keys similarly to `InsertOp::Replace`.
                        //
                        // Once the colliding rows are gone nothing left can conflict, so only a
                        // plain append checks the existing keys against the new ones.
                        if matches!(self.on_conflict, Some(OnConflict::Upsert(_))) {
                            filter_existing(&mut *target, &new_key_set, pks)?;
                        } else if matches!(self.on_conflict, Some(OnConflict::DoNothing(_))) {
                            // Incoming rows with existing keys were already dropped above.
                        } else {
                            for rb in &**target {
                                ensure_primary_keys_absent(rb, pks, &new_key_set)?;
                            }
                        }
                    }
                }
                // Already handled primary conflicts in new data.
                InsertOp::Overwrite => {
                    target.clear();
                }
                // Remove existing data that collides with new primary keys. New data will be added in their place.
                InsertOp::Replace => {
                    if let Some(ref pks) = self.primary_key {
                        filter_existing(&mut *target, &new_key_set, pks)?;
                    }
                }
            }

            // IMPORTANT: Sort happens AFTER deduplication/filtering to ensure we only sort
            // the final data that will actually be written. This matches Cayenne's behavior
            // where sorting happens after retention filters are applied.
            if !self.sort_columns.is_empty() && !batches.is_empty() {
                // Concatenate batches in this partition for sorting
                let schema = batches[0].schema();
                let combined_batch = if batches.len() == 1 {
                    // SAFETY: We've just checked that batches.len() == 1, so pop() cannot fail
                    match batches.pop() {
                        Some(batch) => batch,
                        None => unreachable!("batches.len() == 1 guarantees pop() succeeds"),
                    }
                } else {
                    arrow::compute::concat_batches(&schema, &batches)
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
                };

                let sorted_stream = RecordBatchStreamAdapter::new(
                    Arc::clone(&schema),
                    stream::iter(vec![Ok(combined_batch)]),
                );

                let sorted_stream = util::stream_utils::sort_stream(
                    Box::pin(sorted_stream),
                    &self.sort_columns,
                    context,
                )?;

                // Collect sorted batches
                batches = datafusion::physical_plan::common::collect(sorted_stream).await?;
            }

            target.append(&mut batches);
        }

        Ok(row_count as u64)
    }
}

struct MemDeletionSink {
    batches: Vec<PartitionData>,
    schema: SchemaRef,
    primary_key: Option<Vec<usize>>,
    filters: Vec<Expr>,
}

impl MemDeletionSink {
    fn new(
        batches: Vec<PartitionData>,
        schema: SchemaRef,
        primary_key: Option<Vec<usize>>,
        filters: &[Expr],
    ) -> Self {
        Self {
            batches,
            schema,
            primary_key,
            filters: filters.to_vec(),
        }
    }

    async fn delete_primary_keys(
        &self,
        primary_key_values: &HashSet<String, std::hash::BuildHasherDefault<PrimaryKeyHasher>>,
        primary_key: &[usize],
    ) -> Result<u64> {
        let batches = self.batches.clone();

        for _ in 0..DELETE_REPLACE_MAX_RETRIES {
            let snapshot = snapshot_partitions(&batches).await;
            let (new_batches, deleted) =
                delete_primary_keys_from_snapshot(&snapshot, primary_key_values, primary_key)?;

            if replace_partitions_if_unchanged(&batches, &snapshot, new_batches).await {
                return Ok(deleted);
            }
        }

        Err(concurrent_delete_error())
    }
}

fn delete_primary_keys_from_snapshot(
    snapshot: &[Vec<RecordBatch>],
    primary_key_values: &HashSet<String, std::hash::BuildHasherDefault<PrimaryKeyHasher>>,
    primary_key: &[usize],
) -> Result<(Vec<Vec<RecordBatch>>, u64)> {
    let mut new_batches = Vec::with_capacity(snapshot.len());
    let mut deleted = 0_u64;

    for partition_batches in snapshot {
        let mut filtered_batches = Vec::with_capacity(partition_batches.len());

        for batch in partition_batches {
            if batch.num_rows() == 0 {
                continue;
            }

            let keys = extract_primary_keys_str(batch, primary_key)?;
            let mut keep_row_builder = BooleanBuilder::with_capacity(keys.len());
            let mut removed_from_batch = false;

            for key in keys {
                let should_delete = key.is_some_and(|key| primary_key_values.contains(&key));
                if should_delete {
                    deleted += 1;
                    removed_from_batch = true;
                }
                keep_row_builder.append_value(!should_delete);
            }

            if removed_from_batch {
                let filtered_batch = filter_record_batch(batch, &keep_row_builder.finish())?;
                if filtered_batch.num_rows() > 0 {
                    filtered_batches.push(filtered_batch);
                }
            } else {
                filtered_batches.push(batch.clone());
            }
        }

        new_batches.push(filtered_batches);
    }

    Ok((new_batches, deleted))
}

#[async_trait]
impl DeletionSink for MemDeletionSink {
    async fn delete_from(
        &self,
        _context: Arc<TaskContext>,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(primary_key) = &self.primary_key
            && let Some(primary_key_values) =
                delete_primary_key_values(&self.filters, &self.schema, primary_key)
        {
            return Ok(self
                .delete_primary_keys(&primary_key_values, primary_key)
                .await?);
        }

        let ctx = util::session_state::session_context();

        for _ in 0..DELETE_REPLACE_MAX_RETRIES {
            let batches = self.batches.clone();
            let tmp_batches = snapshot_partitions(&batches).await;

            let rows_before_delete: usize = tmp_batches
                .iter()
                .flatten()
                .map(RecordBatch::num_rows)
                .sum();
            let provider = MemTable::try_new(Arc::clone(&self.schema), tmp_batches.clone())?;

            let mut df = DataFrame::new(
                ctx.state(),
                LogicalPlanBuilder::scan("?table?", provider_as_source(Arc::new(provider)), None)?
                    .build()?,
            );

            for filter in self.filters.clone() {
                df = df.filter(is_not_true(filter))?;
            }

            let mut new_batches = vec![vec![]; batches.len()];
            let mut rows_after_delete = 0_usize;
            let mut i = 0;
            for vec in df.collect_partitioned().await? {
                for batch in vec {
                    rows_after_delete += batch.num_rows();
                    new_batches[i].push(batch);
                }

                i = (i + 1) % batches.len();
            }

            let count = rows_before_delete.checked_sub(rows_after_delete).ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "Delete output row count ({rows_after_delete}) exceeds input row count ({rows_before_delete})"
                ))
            })?;

            if replace_partitions_if_unchanged(&batches, &tmp_batches, new_batches).await {
                return Ok(count as u64);
            }
        }

        Err(Box::new(concurrent_delete_error()))
    }
}

fn delete_primary_key_values(
    filters: &[Expr],
    schema: &SchemaRef,
    primary_key: &[usize],
) -> Option<HashSet<String, std::hash::BuildHasherDefault<PrimaryKeyHasher>>> {
    let [primary_key_index] = primary_key else {
        return None;
    };
    let primary_key_name = schema.field(*primary_key_index).name();
    let mut keys = HashSet::default();

    for filter in filters {
        collect_delete_primary_key_values(filter, primary_key_name, &mut keys)?;
    }

    Some(keys)
}

fn collect_delete_primary_key_values(
    expr: &Expr,
    primary_key_name: &str,
    keys: &mut HashSet<String, std::hash::BuildHasherDefault<PrimaryKeyHasher>>,
) -> Option<()> {
    match expr {
        Expr::InList(in_list) if !in_list.negated => {
            if !matches!(in_list.expr.as_ref(), Expr::Column(column) if column.name() == primary_key_name)
            {
                return None;
            }

            for value in &in_list.list {
                keys.insert(literal_key_value(value)?);
            }
            Some(())
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            if let Some(value) = equality_literal_for_column(
                binary.left.as_ref(),
                binary.right.as_ref(),
                primary_key_name,
            ) {
                keys.insert(value);
                return Some(());
            }
            if let Some(value) = equality_literal_for_column(
                binary.right.as_ref(),
                binary.left.as_ref(),
                primary_key_name,
            ) {
                keys.insert(value);
                return Some(());
            }
            None
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
            collect_delete_primary_key_values(binary.left.as_ref(), primary_key_name, keys)?;
            collect_delete_primary_key_values(binary.right.as_ref(), primary_key_name, keys)
        }
        _ => None,
    }
}

fn equality_literal_for_column(left: &Expr, right: &Expr, column_name: &str) -> Option<String> {
    if matches!(left, Expr::Column(column) if column.name() == column_name) {
        return literal_key_value(right);
    }
    None
}

fn literal_key_value(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(value, _) if value.is_null() => None,
        Expr::Literal(value, _) => Some(value.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use super::{PartitionData, replace_partitions_if_unchanged, snapshot_partitions};
    use arrow::{
        array::{Int32Array, LargeStringArray, RecordBatch, StringArray, UInt64Array},
        datatypes::{DataType, Field, Schema, SchemaRef},
    };
    use arrow_array::Array;
    use arrow_buffer::ArrowNativeType;
    use datafusion::{
        catalog::TableProvider,
        common::{Constraint, Constraints},
        error::DataFusionError,
        execution::context::SessionContext,
        logical_expr::{cast, col, lit},
        physical_plan::collect,
        scalar::ScalarValue,
    };
    use datafusion_table_providers::util::{on_conflict::OnConflict, test::MockExec};
    use tokio::sync::RwLock;

    use crate::arrow::write::MemTable;

    fn create_batch_with_string_columns(data: &[(&str, Vec<&str>)]) -> (RecordBatch, SchemaRef) {
        let fields: Vec<_> = data
            .iter()
            .map(|(name, _)| {
                arrow::datatypes::Field::new((*name).to_string(), DataType::Utf8, false)
            })
            .collect();
        let schema = Arc::new(Schema::new(fields));

        let arrays = data
            .iter()
            .map(|(_, values)| {
                let arr = StringArray::from(values.clone());
                Arc::new(arr) as Arc<dyn arrow::array::Array>
            })
            .collect::<Vec<_>>();

        (
            RecordBatch::try_new(Arc::clone(&schema), arrays).expect("data should be created"),
            Arc::clone(&schema),
        )
    }

    fn create_batch_with_nullable_string_columns(
        data: &[(&str, Vec<Option<&str>>)],
    ) -> (RecordBatch, SchemaRef) {
        let fields: Vec<_> = data
            .iter()
            .map(|(name, _)| {
                arrow::datatypes::Field::new((*name).to_string(), DataType::Utf8, true)
            })
            .collect();
        let schema = Arc::new(Schema::new(fields));

        let arrays = data
            .iter()
            .map(|(_, values)| {
                let arr = StringArray::from(values.clone());
                Arc::new(arr) as Arc<dyn arrow::array::Array>
            })
            .collect::<Vec<_>>();

        (
            RecordBatch::try_new(Arc::clone(&schema), arrays).expect("data should be created"),
            Arc::clone(&schema),
        )
    }

    #[tokio::test]
    async fn test_write_all_append_not_primary_key() {
        let (rb, schema) = create_batch_with_string_columns(&[(
            "primary_key",
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
        )]);
        let table = MemTable::try_new(schema, vec![vec![rb]]).expect("mem table should be created");
        let ctx = SessionContext::new();
        let state = ctx.state();

        let (insert_rb, new_schema) = create_batch_with_string_columns(&[(
            "primary_key",
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
        )]);
        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be successful");

        let result = collect(insertion, ctx.task_ctx())
            .await
            .expect("insert successful")
            .first()
            .expect("result should have at least one batch")
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("result should be UInt64Array")
            .value(0)
            .to_i64()
            .expect("insert_into result should return i64");

        assert_eq!(result, 3);

        // Ensure new values have changed correctly.
        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("Scan plan can be constructed");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("Query successful");

        let mut results = vec![];
        for rb in &result {
            let values: Vec<_> = rb
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("result should be StringArray")
                .into_iter()
                .collect();
            results.extend(values.clone());
        }

        assert_eq!(
            vec![
                Some("1970-01-01"),
                Some("2012-12-01T11:11:11Z"),
                Some("2012-12-01T11:11:12Z"),
                Some("1970-01-01"),
                Some("2012-12-01T11:11:11Z"),
                Some("2012-12-01T11:11:12Z")
            ],
            results
        );
    }

    #[tokio::test]
    async fn test_insert_normalizes_nullable_input_to_table_schema() {
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let table = MemTable::try_new(Arc::clone(&table_schema), vec![vec![]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("satisfy primary key constraints")
            .with_on_conflict(OnConflict::try_from("upsert:id").expect("create on_conflict"));
        let ctx = SessionContext::new();
        let state = ctx.state();

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let input_batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
                Arc::new(StringArray::from(vec![Some("Alice"), Some("Bob")])),
            ],
        )
        .expect("input batch should be created");
        let exec = Arc::new(MockExec::new(vec![Ok(input_batch)], input_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be successful");

        collect(insertion, ctx.task_ctx())
            .await
            .expect("insert successful");

        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("scan plan can be constructed after insert");
        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("query successful");

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].schema(), table_schema);
    }

    #[tokio::test]
    async fn test_try_with_constraints() {
        // Primary key constraint
        let (rb, schema) = create_batch_with_string_columns(&[
            (
                "primary_key",
                vec!["1970-01-01", "2012-12-01T11:11:11Z", "1970-01-01"],
            ),
            ("value", vec!["a", "b", "c"]),
        ]);
        let err = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect_err("MemTable::try_with_constraints should check constraints on initial data");
        assert!(
            matches!(
                &err,
                DataFusionError::Execution(message) if message == "Primary key values must be unique"
            ),
            "the repeated primary key '1970-01-01' must be rejected as not unique, got: {err:?}"
        );

        // Unique constraint
        let (rb, schema) = create_batch_with_string_columns(&[
            (
                "constraint",
                vec!["1970-01-01", "2012-12-01T11:11:11Z", "1970-01-01"],
            ),
            ("value", vec!["a", "b", "c"]),
        ]);
        let err = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::Unique(vec![
                0,
            ])]))
            .await
            .expect_err("MemTable::try_with_constraints should check constraints on initial data");
        assert!(
            matches!(
                &err,
                DataFusionError::Execution(message) if message == "Primary key values must be unique"
            ),
            "the repeated unique value '1970-01-01' must be rejected as not unique, got: {err:?}"
        );

        // Unique constraint, nullity is not checked.
        let (rb, schema) = create_batch_with_nullable_string_columns(&[
            (
                "constraint",
                vec![Some("2012-12-01T11:11:11Z"), None, Some("1970-01-01")],
            ),
            ("value", vec![Some("a"), Some("b"), Some("c")]),
        ]);
        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::Unique(vec![
                0,
            ])]))
            .await
            .expect(
                "MemTable::try_with_constraints should not check nullity on [`Constraint::Unique`].",
            );
        assert_eq!(
            table.constraints(),
            Some(&Constraints::new_unverified(vec![Constraint::Unique(
                vec![0]
            )])),
            "the accepted unique constraint must be applied to the table"
        );
    }

    /// A two-partition `(id, v)` table with primary key `id` and the given `on_conflict`.
    fn on_conflict_table(
        on_conflict: &str,
        upsert_options: datafusion_table_providers::util::constraints::UpsertOptions,
    ) -> MemTable {
        let (_, schema) = create_batch_with_string_columns(&[("id", vec![]), ("v", vec![])]);
        let key = if on_conflict.ends_with(":(id,v)") {
            vec![0, 1]
        } else {
            vec![0]
        };
        let mut table =
            MemTable::try_new(schema, vec![vec![], vec![]]).expect("mem table should be created");
        table.constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(key)]);
        table
            .with_on_conflict(OnConflict::try_from(on_conflict).expect("valid on_conflict"))
            .with_upsert_options(upsert_options)
    }

    /// Writes each `rows` slice as one incoming batch, in order.
    async fn write_batches(
        table: &MemTable,
        op: datafusion::logical_expr::dml::InsertOp,
        batches: &[&[(&str, &str)]],
    ) -> Result<(), DataFusionError> {
        let ctx = SessionContext::new();
        let schema = table.schema();
        let batches = batches
            .iter()
            .map(|rows| {
                let (rb, _) = create_batch_with_string_columns(&[
                    ("id", rows.iter().map(|(id, _)| *id).collect()),
                    ("v", rows.iter().map(|(_, v)| *v).collect()),
                ]);
                Ok(rb)
            })
            .collect();
        let exec = Arc::new(MockExec::new(batches, schema));
        let insertion = table.insert_into(&ctx.state(), exec, op).await?;
        collect(insertion, ctx.task_ctx()).await.map(|_| ())
    }

    async fn sorted_rows(table: &MemTable) -> Vec<(String, String)> {
        let ctx = SessionContext::new();
        let plan = table
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan plan");
        let mut rows = vec![];
        for rb in collect(plan, ctx.task_ctx()).await.expect("scan") {
            let id = rb
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("id");
            let v = rb
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("v");
            for i in 0..rb.num_rows() {
                rows.push((id.value(i).to_string(), v.value(i).to_string()));
            }
        }
        rows.sort();
        rows
    }

    fn rows(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected
            .iter()
            .map(|(id, v)| ((*id).to_string(), (*v).to_string()))
            .collect()
    }

    #[tokio::test]
    async fn upsert_dedup_collapses_exact_duplicates_within_a_write() {
        use datafusion::logical_expr::dml::InsertOp;
        use datafusion_table_providers::util::constraints::UpsertOptions;
        let table = on_conflict_table(
            "upsert:id",
            UpsertOptions::default().with_remove_duplicates(true),
        );
        write_batches(
            &table,
            InsertOp::Overwrite,
            &[&[("1", "a"), ("2", "b")], &[("1", "a")]],
        )
        .await
        .expect("exact duplicates are collapsed, not rejected");
        assert_eq!(sorted_rows(&table).await, rows(&[("1", "a"), ("2", "b")]));

        // Appending exact duplicates of a new value upserts the stored row once.
        write_batches(&table, InsertOp::Append, &[&[("1", "n")], &[("1", "n")]])
            .await
            .expect("exact duplicates are collapsed on append");
        assert_eq!(sorted_rows(&table).await, rows(&[("1", "n"), ("2", "b")]));
    }

    #[tokio::test]
    async fn upsert_dedup_rejects_rows_that_share_a_key_but_differ() {
        use datafusion::logical_expr::dml::InsertOp;
        use datafusion_table_providers::util::constraints::UpsertOptions;
        let table = on_conflict_table(
            "upsert:id",
            UpsertOptions::default().with_remove_duplicates(true),
        );
        let err = write_batches(
            &table,
            InsertOp::Overwrite,
            &[&[("1", "x"), ("2", "b")], &[("1", "z")]],
        )
        .await
        .expect_err("non-identical duplicates cannot be collapsed");
        assert!(
            err.to_string().contains("violates uniqueness"),
            "expected a uniqueness error, got: {err}"
        );
        assert!(sorted_rows(&table).await.is_empty(), "nothing is written");
    }

    #[tokio::test]
    async fn upsert_dedup_by_row_id_keeps_the_last_row_per_key() {
        use datafusion::logical_expr::dml::InsertOp;
        use datafusion_table_providers::util::constraints::UpsertOptions;
        let table = on_conflict_table(
            "upsert:id",
            UpsertOptions::default()
                .with_remove_duplicates(true)
                .with_last_write_wins(true),
        );
        // Three batches across two partitions: the last `1` arrives in the third batch.
        write_batches(
            &table,
            InsertOp::Overwrite,
            &[&[("1", "x"), ("2", "b")], &[("1", "y")], &[("1", "z")]],
        )
        .await
        .expect("the last row per key wins");
        assert_eq!(sorted_rows(&table).await, rows(&[("1", "z"), ("2", "b")]));
    }

    #[tokio::test]
    async fn drop_keeps_the_first_row_per_key() {
        use datafusion::logical_expr::dml::InsertOp;
        use datafusion_table_providers::util::constraints::UpsertOptions;
        let table = on_conflict_table("do_nothing:id", UpsertOptions::default());
        write_batches(
            &table,
            InsertOp::Overwrite,
            &[&[("1", "x"), ("2", "b")], &[("1", "y")], &[("1", "z")]],
        )
        .await
        .expect("later duplicates are dropped");
        assert_eq!(sorted_rows(&table).await, rows(&[("1", "x"), ("2", "b")]));

        // On append the stored row wins over an incoming row with the same key.
        write_batches(&table, InsertOp::Append, &[&[("2", "q"), ("3", "c")]])
            .await
            .expect("incoming rows with an existing key are dropped");
        assert_eq!(
            sorted_rows(&table).await,
            rows(&[("1", "x"), ("2", "b"), ("3", "c")])
        );
    }

    /// `drop` discards a row only when every key column matches. A rendering that joins the key
    /// columns with a separator makes `("a|b", "c")` and `("a", "b|c")` look alike, which would
    /// silently lose one of them.
    #[tokio::test]
    async fn drop_keeps_distinct_composite_keys_that_render_alike() {
        use datafusion::logical_expr::dml::InsertOp;
        use datafusion_table_providers::util::constraints::UpsertOptions;
        let table = on_conflict_table("do_nothing:(id,v)", UpsertOptions::default());
        write_batches(
            &table,
            InsertOp::Overwrite,
            &[&[("a|b", "c"), ("a", "b|c")]],
        )
        .await
        .expect("distinct keys within a write");
        assert_eq!(
            sorted_rows(&table).await,
            rows(&[("a", "b|c"), ("a|b", "c")])
        );

        let table = on_conflict_table("do_nothing:(id,v)", UpsertOptions::default());
        write_batches(&table, InsertOp::Overwrite, &[&[("a|b", "c")]])
            .await
            .expect("first write");
        write_batches(&table, InsertOp::Append, &[&[("a", "b|c"), ("a|b", "c")]])
            .await
            .expect("append keeps the distinct key and drops the stored one");
        assert_eq!(
            sorted_rows(&table).await,
            rows(&[("a", "b|c"), ("a|b", "c")])
        );
    }

    #[test]
    fn composite_keys_that_differ_never_render_alike() {
        let (rb, _) = create_batch_with_string_columns(&[
            ("a", vec!["a|b", "a", r"a\", r"a\|b"]),
            ("b", vec!["c", "b|c", "|b", "c"]),
        ]);
        let keys = super::extract_primary_keys_str(&rb, &[0, 1]).expect("keys");
        let distinct: HashSet<_> = keys.iter().collect();
        assert_eq!(distinct.len(), keys.len(), "{keys:?}");
    }

    #[tokio::test]
    async fn upsert_dedup_refuses_a_column_named_like_its_working_columns() {
        use datafusion::logical_expr::dml::InsertOp;
        use datafusion_table_providers::util::constraints::UpsertOptions;
        let (_, schema) =
            create_batch_with_string_columns(&[("id", vec![]), ("__max_row_num", vec![])]);
        let mut table = MemTable::try_new(Arc::clone(&schema), vec![vec![]])
            .expect("mem table should be created");
        table.constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        let table = table
            .with_on_conflict(OnConflict::try_from("upsert:id").expect("valid on_conflict"))
            .with_upsert_options(UpsertOptions::default().with_last_write_wins(true));
        let (rb, _) = create_batch_with_string_columns(&[
            ("id", vec!["1", "1"]),
            ("__max_row_num", vec!["x", "y"]),
        ]);
        let ctx = SessionContext::new();
        let exec = Arc::new(MockExec::new(vec![Ok(rb)], schema));
        let insertion = table
            .insert_into(&ctx.state(), exec, InsertOp::Overwrite)
            .await
            .expect("insert plan");
        let err = collect(insertion, ctx.task_ctx())
            .await
            .expect_err("a column the helper would overwrite is refused");
        assert!(err.to_string().contains("__max_row_num"), "{err}");
    }

    #[tokio::test]
    async fn plain_upsert_still_rejects_duplicates_within_a_write() {
        use datafusion::logical_expr::dml::InsertOp;
        use datafusion_table_providers::util::constraints::UpsertOptions;
        let table = on_conflict_table("upsert:id", UpsertOptions::default());
        let err = write_batches(&table, InsertOp::Overwrite, &[&[("1", "a")], &[("1", "a")]])
            .await
            .expect_err("plain upsert keeps rejecting duplicates within a write");
        assert_eq!(
            err.strip_backtrace(),
            "Execution error: Primary key values must be unique"
        );
    }

    #[tokio::test]
    async fn test_write_all_replace_primary_key() {
        let (rb, schema) = create_batch_with_string_columns(&[
            (
                "primary_key",
                vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            ),
            ("value", vec!["a", "b", "c"]),
        ]);
        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("satisfy primary key constraints");
        let ctx = SessionContext::new();
        let state = ctx.state();

        let (insert_rb, new_schema) = create_batch_with_string_columns(&[
            ("primary_key", vec!["2012-12-01T11:11:11Z"]),
            ("value", vec!["y"]),
        ]);
        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Replace,
            )
            .await
            .expect("insertion should be successful");

        let result = collect(insertion, ctx.task_ctx())
            .await
            .expect("insert successful")
            .first()
            .expect("result should have at least one batch")
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("result should be UInt64Array")
            .value(0)
            .to_i64()
            .expect("insert_into result should return i64");

        assert_eq!(result, 1);

        // Ensure new values have changed correctly.
        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("Scan plan can be constructed");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("Query successful");

        let mut results = vec![];
        for rb in &result {
            let values: Vec<_> = rb
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("result should be StringArray")
                .into_iter()
                .collect();
            results.extend(values.clone());
        }
        assert_eq!(vec![Some("a"), Some("c"), Some("y")], results);
    }

    #[tokio::test]
    async fn test_write_all_overwrite_primary_key() {
        let (rb, schema) = create_batch_with_string_columns(&[
            (
                "primary_key",
                vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            ),
            ("value", vec!["a", "b", "c"]),
        ]);
        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("satisfy primary key constraints");
        let ctx = SessionContext::new();
        let state = ctx.state();
        let (insert_rb, new_schema) = create_batch_with_string_columns(&[
            (
                "primary_key",
                vec!["1970-01-01", "2012-12-01T11:11:21Z", "2012-12-01T11:11:22Z"],
            ),
            ("value", vec!["x", "y", "z"]),
        ]);
        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Overwrite,
            )
            .await
            .expect("insertion should be successful");

        let result = collect(insertion, ctx.task_ctx())
            .await
            .expect("insert successful")
            .first()
            .expect("result should have at least one batch")
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("result should be UInt64Array")
            .value(0)
            .to_i64()
            .expect("insert_into result should return i64");

        assert_eq!(result, 3);

        // Ensure new values have changed correctly.
        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("Scan plan can be constructed");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("Query successful");

        let mut results = vec![];
        for rb in &result {
            let values: Vec<_> = rb
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("result should be StringArray")
                .into_iter()
                .collect();
            results.extend(values.clone());
        }

        assert_eq!(vec![Some("x"), Some("y"), Some("z")], results);
    }

    #[tokio::test]
    async fn test_write_all_append_primary_key_conflict() {
        let (rb, schema) = create_batch_with_string_columns(&[(
            "primary_key",
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
        )]);
        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("satisfy primary key constraints");
        let ctx = SessionContext::new();
        let state = ctx.state();

        let (insert_rb, new_schema) =
            create_batch_with_string_columns(&[("primary_key", vec!["1970-01-01"])]);
        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be successful");

        assert!(
            collect(insertion, ctx.task_ctx()).await.is_err(),
            "insertion should fail due to primary key conflict"
        );
    }

    #[tokio::test]
    async fn test_write_all_append_primary_key_on_conflict_upsert() {
        let (rb, schema) = create_batch_with_string_columns(&[
            (
                "primary_key",
                vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            ),
            ("value", vec!["a", "b", "c"]),
        ]);
        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("satisfy primary key constraints")
            .with_on_conflict(
                OnConflict::try_from("upsert:primary_key").expect("create on_conflict"),
            );
        let ctx = SessionContext::new();
        let state = ctx.state();

        let (insert_rb, new_schema) = create_batch_with_string_columns(&[
            ("primary_key", vec!["1970-01-01", "1970-01-02"]),
            ("value", vec!["x", "y"]),
        ]);
        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be successful");

        let result = collect(insertion, ctx.task_ctx())
            .await
            .expect("insert successful")
            .first()
            .expect("result should have at least one batch")
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("result should be UInt64Array")
            .value(0)
            .to_i64()
            .expect("insert_into result should return i64");

        assert_eq!(result, 2);

        // Ensure new values have changed correctly.
        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("Scan plan can be constructed");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("Query successful");

        let mut results = vec![];
        for rb in &result {
            let values: Vec<_> = rb
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("result should be StringArray")
                .into_iter()
                .collect();
            results.extend(values.clone());
        }

        assert_eq!(vec![Some("b"), Some("c"), Some("x"), Some("y")], results);
    }

    #[tokio::test]
    async fn test_write_all_append_primary_key() {
        let (rb, schema) = create_batch_with_string_columns(&[
            (
                "primary_key",
                vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            ),
            ("value", vec!["a", "b", "c"]),
        ]);
        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("satisfy primary key constraints");
        let ctx = SessionContext::new();
        let state = ctx.state();

        let (insert_rb, new_schema) = create_batch_with_string_columns(&[
            (
                "primary_key",
                vec!["1970-01-02", "2012-12-01T11:11:21Z", "2012-12-01T11:11:22Z"],
            ),
            ("value", vec!["x", "y", "z"]),
        ]);
        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be successful");

        let result = collect(insertion, ctx.task_ctx())
            .await
            .expect("insert successful")
            .first()
            .expect("result should have at least one batch")
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("result should be UInt64Array")
            .value(0)
            .to_i64()
            .expect("insert_into result should return i64");

        assert_eq!(result, 3);

        // Ensure new values have changed correctly.
        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("Scan plan can be constructed");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("Query successful");

        let mut results = vec![];
        for rb in &result {
            let values: Vec<_> = rb
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("result should be StringArray")
                .into_iter()
                .collect();
            results.extend(values.clone());
        }

        assert_eq!(
            vec![
                Some("a"),
                Some("b"),
                Some("c"),
                Some("x"),
                Some("y"),
                Some("z")
            ],
            results
        );
    }

    #[tokio::test]
    #[expect(clippy::unreadable_literal)]
    async fn test_delete_from() {
        let (rb, schema) = create_batch_with_string_columns(&[(
            "time_in_string",
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
        )]);
        let table = MemTable::try_new(schema, vec![vec![rb]]).expect("mem table should be created");
        let ctx = SessionContext::new();
        let state = ctx.state();
        let filter = cast(
            col("time_in_string"),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
        )
        .lt(lit(ScalarValue::TimestampMillisecond(
            Some(1354360272000),
            None,
        )));

        let plan = TableProvider::delete_from(&table, &state, vec![filter])
            .await
            .expect("deletion should be successful");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("deletion successful");

        let actual = result
            .first()
            .expect("result should have at least one batch")
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("result should be UInt64Array");
        let expected = UInt64Array::from(vec![2]);
        assert_eq!(actual, &expected);
    }

    #[tokio::test]
    async fn test_delete_from_error_preserves_existing_batches() {
        let (rb, schema) = create_batch_with_string_columns(&[("id", vec!["1", "2", "3"])]);
        let table = MemTable::try_new(Arc::clone(&schema), vec![vec![rb]])
            .expect("mem table should be created");
        let ctx = SessionContext::new();
        let state = ctx.state();

        let plan = TableProvider::delete_from(&table, &state, vec![col("missing").eq(lit("x"))])
            .await
            .expect("deletion plan should be created");
        let result = collect(plan, ctx.task_ctx()).await;
        assert!(result.is_err(), "delete should fail for missing column");

        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("scan plan can be constructed");
        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("query successful");
        let remaining_ids: Vec<_> = result
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("id column should be StringArray")
                    .iter()
            })
            .collect();

        assert_eq!(remaining_ids, vec![Some("1"), Some("2"), Some("3")]);
    }

    #[tokio::test]
    async fn test_conditional_partition_replace_preserves_concurrent_append() {
        let (first_batch, _) = create_batch_with_string_columns(&[("id", vec!["1"])]);
        let (second_batch, _) = create_batch_with_string_columns(&[("id", vec!["2"])]);
        let partition: PartitionData = Arc::new(RwLock::new(vec![first_batch]));
        let batches = vec![Arc::clone(&partition)];
        let snapshot = snapshot_partitions(&batches).await;

        partition.write().await.push(second_batch);

        let replaced = replace_partitions_if_unchanged(&batches, &snapshot, vec![vec![]]).await;
        assert!(!replaced, "replacement should detect concurrent writes");

        let current = partition.read().await;
        assert_eq!(current.len(), 2, "concurrent append should be preserved");
    }

    #[tokio::test]
    async fn test_delete_from_primary_key_in_list() {
        let (rb, schema) = create_batch_with_string_columns(&[("id", vec!["1", "2", "3", "4"])]);
        let table = MemTable::try_new(Arc::clone(&schema), vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("table should satisfy primary key constraint");
        let ctx = SessionContext::new();
        let state = ctx.state();

        let plan = TableProvider::delete_from(
            &table,
            &state,
            vec![col("id").in_list(vec![lit("2"), lit("4")], false)],
        )
        .await
        .expect("deletion plan should be created");
        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("deletion should complete");
        let deleted = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("delete count should be UInt64")
            .value(0);
        assert_eq!(deleted, 2);

        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("scan should succeed");
        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("collect should succeed");
        let remaining_ids: Vec<_> = result
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("id column should be StringArray")
                    .iter()
            })
            .collect();
        assert_eq!(remaining_ids, vec![Some("1"), Some("3")]);
    }

    #[tokio::test]
    async fn test_delete_matching_rows_reorders_columns() {
        let (rb, schema) = create_batch_with_string_columns(&[
            ("id", vec!["1", "2", "3"]),
            ("value", vec!["a", "b", "c"]),
        ]);
        let table = MemTable::try_new(Arc::clone(&schema), vec![vec![rb]])
            .expect("mem table should be created");
        let (delete_rows, _) =
            create_batch_with_string_columns(&[("value", vec!["b"]), ("id", vec!["2"])]);

        let deleted = table
            .delete_matching_rows(&delete_rows)
            .await
            .expect("delete by reordered full-row batch should succeed");
        assert_eq!(deleted, 1);

        let ctx = SessionContext::new();
        let plan = table
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan should succeed");
        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("collect should succeed");
        let remaining_ids: Vec<_> = result
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("id column should be StringArray")
                    .iter()
            })
            .collect();
        assert_eq!(remaining_ids, vec![Some("1"), Some("3")]);
    }

    #[tokio::test]
    async fn test_composite_primary_key() {
        // Test composite primary key handling
        let (rb, schema) = create_batch_with_string_columns(&[
            ("pk1", vec!["a", "a", "b", "b"]),
            ("pk2", vec!["1", "2", "1", "2"]),
            ("value", vec!["v1", "v2", "v3", "v4"]),
        ]);

        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![
                Constraint::PrimaryKey(vec![0, 1]), // Composite key on pk1 and pk2
            ]))
            .await
            .expect("satisfy composite primary key constraints");

        let ctx = SessionContext::new();
        let state = ctx.state();

        // Try to insert duplicate composite key
        let (insert_rb, new_schema) = create_batch_with_string_columns(&[
            ("pk1", vec!["a", "c"]),
            ("pk2", vec!["1", "1"]),
            ("value", vec!["v5", "v6"]),
        ]);

        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be successful");

        assert!(
            collect(insertion, ctx.task_ctx()).await.is_err(),
            "insertion should fail due to composite primary key conflict on (a,1)"
        );
    }

    #[tokio::test]
    async fn test_multiple_partitions() {
        // Test with multiple partitions
        let (rb1, schema) =
            create_batch_with_string_columns(&[("id", vec!["1", "2"]), ("value", vec!["a", "b"])]);
        let (rb2, _) =
            create_batch_with_string_columns(&[("id", vec!["3", "4"]), ("value", vec!["c", "d"])]);

        let table = MemTable::try_new(Arc::clone(&schema), vec![vec![rb1], vec![rb2]])
            .expect("mem table with multiple partitions should be created");

        let ctx = SessionContext::new();
        let state = ctx.state();

        // Verify scanning returns all data from all partitions
        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("scan should succeed");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("collect should succeed");

        let total_rows: usize = result.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 4, "should have all 4 rows from both partitions");
    }

    #[tokio::test]
    async fn test_null_primary_key_rejection() {
        // Test that null primary keys are rejected
        let (rb, schema) = create_batch_with_nullable_string_columns(&[
            ("id", vec![Some("1"), None, Some("3")]),
            ("value", vec![Some("a"), Some("b"), Some("c")]),
        ]);

        let err = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect_err("should reject null values in primary key column");

        assert!(
            matches!(
                &err,
                DataFusionError::Execution(message) if message == "Primary key values must be non-null"
            ),
            "the NULL primary key must be rejected as a null key, not a uniqueness or schema error, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_empty_table_operations() {
        // Test operations on empty table
        let schema = Arc::new(Schema::new(vec![
            arrow::datatypes::Field::new("id", DataType::Utf8, false),
            arrow::datatypes::Field::new("value", DataType::Utf8, false),
        ]));

        let table = MemTable::try_new(Arc::clone(&schema), vec![])
            .expect("empty mem table should be created");

        let ctx = SessionContext::new();
        let state = ctx.state();

        // Test scan on empty table
        let plan = table
            .scan(&state, None, &[], None)
            .await
            .expect("scan should succeed on empty table");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("collect should succeed");

        assert_eq!(result.len(), 0, "empty table should return no batches");

        // Test insert into empty table
        let (insert_rb, _) =
            create_batch_with_string_columns(&[("id", vec!["1", "2"]), ("value", vec!["a", "b"])]);

        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], Arc::clone(&schema)));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should succeed");

        let result = collect(insertion, ctx.task_ctx())
            .await
            .expect("insert should succeed");

        assert_eq!(
            result[0]
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("should be u64")
                .value(0),
            2,
            "should have inserted 2 rows"
        );
    }

    #[tokio::test]
    async fn test_extract_primary_keys_str() {
        // Test the primary key extraction function directly
        let (rb, _) = create_batch_with_string_columns(&[
            ("pk1", vec!["a", "b", "c"]),
            ("pk2", vec!["1", "2", "3"]),
            ("data", vec!["x", "y", "z"]),
        ]);

        // Single column primary key
        let keys = super::extract_primary_keys_str(&rb, &[0]).expect("extraction should succeed");
        assert_eq!(
            keys,
            vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("c".to_string())
            ]
        );

        // Composite primary key
        let keys =
            super::extract_primary_keys_str(&rb, &[0, 1]).expect("extraction should succeed");
        assert_eq!(
            keys,
            vec![
                Some("a|1".to_string()),
                Some("b|2".to_string()),
                Some("c|3".to_string())
            ]
        );

        // Test with nullable values
        let (rb_nullable, _) = create_batch_with_nullable_string_columns(&[
            ("pk1", vec![Some("a"), None, Some("c")]),
            ("pk2", vec![Some("1"), Some("2"), Some("3")]),
        ]);

        let keys = super::extract_primary_keys_str(&rb_nullable, &[0, 1])
            .expect("extraction should succeed");
        assert_eq!(keys[0], Some("a|1".to_string()));
        assert_eq!(keys[1], None, "should be None when any part is null");
        assert_eq!(keys[2], Some("c|3".to_string()));
    }

    #[tokio::test]
    async fn test_check_and_filter_functions() {
        // Test check_and_filter_non_null_unique_primary_keys
        let pks = vec![
            Some("a".to_string()),
            Some("b".to_string()),
            Some("c".to_string()),
        ];

        let result = super::check_and_filter_non_null_unique_primary_keys::<
            std::collections::hash_map::RandomState,
        >(&pks, None)
        .expect("should succeed with unique keys");
        assert_eq!(result.len(), 3);

        // Test with duplicates
        let pks_with_dup = vec![
            Some("a".to_string()),
            Some("b".to_string()),
            Some("a".to_string()),
        ];

        let result = super::check_and_filter_non_null_unique_primary_keys::<
            std::collections::hash_map::RandomState,
        >(&pks_with_dup, None);
        assert!(result.is_err(), "should fail with duplicate keys");

        // Test with null
        let pks_with_null = vec![Some("a".to_string()), None, Some("c".to_string())];

        let result = super::check_and_filter_non_null_unique_primary_keys::<
            std::collections::hash_map::RandomState,
        >(&pks_with_null, None);
        assert!(result.is_err(), "should fail with null primary key");

        // Test against existing set
        let mut existing = HashSet::new();
        existing.insert("b".to_string());

        let pks_conflict = vec![
            Some("a".to_string()),
            Some("b".to_string()),
            Some("c".to_string()),
        ];

        let result = super::check_and_filter_non_null_unique_primary_keys::<
            std::collections::hash_map::RandomState,
        >(&pks_conflict, Some(&existing));
        assert!(
            result.is_err(),
            "should fail when key exists in existing set"
        );
    }

    #[tokio::test]
    async fn test_large_dataset_optimization_path() {
        // Test the optimization path for large datasets (> 10,000 rows)
        let large_ids_owned: Vec<String> = (0..15_000).map(|i| format!("id_{i:05}")).collect();
        let large_ids: Vec<&str> = large_ids_owned.iter().map(String::as_str).collect();

        // Test successful case with unique values
        let result = super::check_and_filter_unique_constraint::<
            std::collections::hash_map::RandomState,
        >(&large_ids, None)
        .expect("should succeed with unique large dataset");
        assert_eq!(result.len(), 15_000);

        // Test with duplicate in large dataset
        let mut large_ids_dup_owned: Vec<String> = large_ids_owned.clone();
        large_ids_dup_owned[10_000] = large_ids_dup_owned[5_000].clone(); // Create duplicate
        let large_ids_dup: Vec<&str> = large_ids_dup_owned.iter().map(String::as_str).collect();

        let result = super::check_and_filter_unique_constraint::<
            std::collections::hash_map::RandomState,
        >(&large_ids_dup, None);
        assert!(
            result.is_err(),
            "should fail with duplicate in large dataset"
        );
    }

    #[tokio::test]
    async fn test_filter_existing() {
        // Test the filter_existing function
        let (rb1, _) = create_batch_with_string_columns(&[
            ("id", vec!["1", "2", "3"]),
            ("value", vec!["a", "b", "c"]),
        ]);
        let (rb2, _) = create_batch_with_string_columns(&[
            ("id", vec!["4", "5", "6"]),
            ("value", vec!["d", "e", "f"]),
        ]);

        let mut existing_batches = vec![rb1, rb2];
        let mut overwriting_keys = HashSet::new();
        overwriting_keys.insert("2".to_string());
        overwriting_keys.insert("5".to_string());

        super::filter_existing(&mut existing_batches, &overwriting_keys, &[0])
            .expect("filter should succeed");

        // Collect remaining IDs
        let mut remaining_ids = Vec::new();
        for batch in &existing_batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("should be string array");
            for i in 0..ids.len() {
                remaining_ids.push(ids.value(i));
            }
        }

        assert_eq!(
            remaining_ids,
            vec!["1", "3", "4", "6"],
            "should filter out ids 2 and 5"
        );
    }

    /// Scans every row of `table` as `(key, value)`, sorted by key.
    async fn scan_key_values(table: &MemTable, ctx: &SessionContext) -> Vec<(String, String)> {
        let plan = table
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan plan can be constructed");
        let mut rows: Vec<(String, String)> = collect(plan, ctx.task_ctx())
            .await
            .expect("scan succeeds")
            .iter()
            .flat_map(|rb| {
                let values = rb
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("values are strings");
                (0..rb.num_rows())
                    .map(|i| {
                        let key = ScalarValue::try_from_array(rb.column(0), i)
                            .expect("key value")
                            .to_string();
                        (key, values.value(i).to_string())
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        rows.sort();
        rows
    }

    /// Upserts `inserted` into a table holding `existing`, keyed on column 0.
    async fn upsert_into(existing: RecordBatch, inserted: RecordBatch) -> Vec<(String, String)> {
        let schema = existing.schema();
        let key = schema.field(0).name().clone();
        let table = MemTable::try_new(Arc::clone(&schema), vec![vec![existing]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("satisfy primary key constraints")
            .with_on_conflict(
                OnConflict::try_from(format!("upsert:{key}").as_str()).expect("create on_conflict"),
            );
        let ctx = SessionContext::new();
        let exec = Arc::new(MockExec::new(vec![Ok(inserted)], Arc::clone(&schema)));
        let insertion = table
            .insert_into(
                &ctx.state(),
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be planned");
        collect(insertion, ctx.task_ctx())
            .await
            .expect("insertion should succeed");
        scan_key_values(&table, &ctx).await
    }

    /// An upsert over a non-string primary key renders keys the long way, and must
    /// replace exactly the rows whose keys the new data carries.
    #[tokio::test]
    async fn an_upsert_over_an_integer_key_replaces_only_matching_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let batch = |ids: Vec<i32>, values: Vec<&str>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(values)),
                ],
            )
            .expect("batch should be created")
        };

        let rows = upsert_into(
            batch(vec![1, 2, 3], vec!["a", "b", "c"]),
            batch(vec![2, 4], vec!["x", "y"]),
        )
        .await;

        assert_eq!(
            rows,
            [("1", "a"), ("2", "x"), ("3", "c"), ("4", "y")]
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .to_vec(),
            "key 2 must be replaced, keys 1 and 3 kept, key 4 added"
        );
    }

    /// A `LargeUtf8` key is judged in place as a string, and must replace exactly
    /// the rows whose keys the new data carries.
    #[tokio::test]
    async fn an_upsert_over_a_large_string_key_replaces_only_matching_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::LargeUtf8, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let batch = |ids: Vec<&str>, values: Vec<&str>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(LargeStringArray::from(ids)),
                    Arc::new(StringArray::from(values)),
                ],
            )
            .expect("batch should be created")
        };

        let rows = upsert_into(
            batch(vec!["k1", "k2", "k3"], vec!["a", "b", "c"]),
            batch(vec!["k3", "k4"], vec!["x", "y"]),
        )
        .await;

        assert_eq!(
            rows,
            [("k1", "a"), ("k2", "b"), ("k3", "x"), ("k4", "y")]
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .to_vec(),
            "key k3 must be replaced, keys k1 and k2 kept, key k4 added"
        );
    }

    /// A plain append of a key the table already holds must fail naming that key.
    #[tokio::test]
    async fn a_plain_append_names_the_primary_key_it_would_duplicate() {
        let (rb, schema) = create_batch_with_string_columns(&[("primary_key", vec!["a", "b"])]);
        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]))
            .await
            .expect("satisfy primary key constraints");
        let ctx = SessionContext::new();

        let (insert_rb, new_schema) =
            create_batch_with_string_columns(&[("primary_key", vec!["c", "b"])]);
        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &ctx.state(),
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be planned");

        let error = collect(insertion, ctx.task_ctx())
            .await
            .expect_err("appending an existing primary key must fail");
        assert!(
            error
                .to_string()
                .contains("Primary key (b) already exists and is not unique"),
            "the error must name the duplicated key, got: {error}"
        );
    }

    #[tokio::test]
    async fn test_on_conflict_validation() {
        // Test on_conflict validation with primary key mismatch
        let (rb, schema) = create_batch_with_string_columns(&[
            ("pk1", vec!["a", "b"]),
            ("pk2", vec!["1", "2"]),
            ("value", vec!["v1", "v2"]),
        ]);

        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![
                Constraint::PrimaryKey(vec![0, 1]), // Composite key
            ]))
            .await
            .expect("constraints should be satisfied")
            .with_on_conflict(
                OnConflict::try_from("upsert:pk1").expect("create on_conflict"), // Only one column
            );

        let ctx = SessionContext::new();
        let state = ctx.state();

        let (insert_rb, new_schema) = create_batch_with_string_columns(&[
            ("pk1", vec!["c"]),
            ("pk2", vec!["3"]),
            ("value", vec!["v3"]),
        ]);

        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let result = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await;

        assert!(
            result.is_err(),
            "should fail when on_conflict columns don't match primary key"
        );
    }

    #[tokio::test]
    async fn test_on_conflict_validation_column_order() {
        // Tests that composite primary key validation works correctly when
        // primary key / on_conflict columns indices are not lexicographically ordered.
        let (rb, schema) = create_batch_with_string_columns(&[
            ("pk1", vec!["a", "b"]),
            ("pk2", vec!["1", "2"]),
            ("value", vec!["v1", "v2"]),
        ]);

        let table = MemTable::try_new(schema, vec![vec![rb]])
            .expect("mem table should be created")
            .try_with_constraints(Constraints::new_unverified(vec![
                Constraint::PrimaryKey(vec![1, 0]), // Composite key
            ]))
            .await
            .expect("constraints should be satisfied")
            .with_on_conflict(
                OnConflict::try_from("upsert:(pk2,pk1)").expect("create on_conflict"),
            );

        let ctx = SessionContext::new();
        let state = ctx.state();

        // Try to insert duplicate composite key
        let (insert_rb, new_schema) = create_batch_with_string_columns(&[
            ("pk1", vec!["a", "c"]),
            ("pk2", vec!["1", "1"]),
            ("value", vec!["v5", "v6"]),
        ]);

        let exec = Arc::new(MockExec::new(vec![Ok(insert_rb)], new_schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should be successful");

        assert!(
            collect(insertion, ctx.task_ctx()).await.is_ok(),
            "insertion should succeed"
        );
    }

    #[tokio::test]
    async fn test_delete_with_multiple_filters() {
        // Test deletion with multiple filters
        let (rb, schema) = create_batch_with_string_columns(&[
            ("id", vec!["1", "2", "3", "4", "5"]),
            ("category", vec!["A", "B", "A", "B", "C"]),
            ("value", vec!["10", "20", "30", "40", "50"]),
        ]);

        let table = MemTable::try_new(schema, vec![vec![rb]]).expect("mem table should be created");

        let ctx = SessionContext::new();
        let state = ctx.state();

        // Delete rows where category = 'A' OR id = '4'
        let filter1 = col("category").eq(lit("A"));
        let filter2 = col("id").eq(lit("4"));

        let plan = TableProvider::delete_from(&table, &state, vec![filter1, filter2])
            .await
            .expect("deletion should succeed");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("deletion should complete");

        let deleted_count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("should be u64")
            .value(0);

        // Should delete rows with id 1, 3 (category A) and 4 (id match)
        assert_eq!(deleted_count, 3, "should delete 3 rows");

        // Verify remaining data
        let scan = table
            .scan(&state, None, &[], None)
            .await
            .expect("scan should succeed");
        let remaining = collect(scan, ctx.task_ctx())
            .await
            .expect("collect should succeed");

        let remaining_ids: Vec<_> = remaining[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("should be string")
            .iter()
            .flatten()
            .collect();

        assert_eq!(
            remaining_ids,
            vec!["2", "5"],
            "only ids 2 and 5 should remain"
        );
    }

    #[tokio::test]
    async fn test_schema_mismatch_detection() {
        // Test that schema mismatches are properly detected
        let schema1 = Arc::new(Schema::new(vec![
            arrow::datatypes::Field::new("id", DataType::Utf8, false),
            arrow::datatypes::Field::new("value", DataType::Int32, false),
        ]));

        let schema2 = Arc::new(Schema::new(vec![
            arrow::datatypes::Field::new("id", DataType::Utf8, false),
            arrow::datatypes::Field::new("value", DataType::Utf8, false), // Different type
        ]));

        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema1),
            vec![
                Arc::new(StringArray::from(vec!["1", "2"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20])),
            ],
        )
        .expect("batch should be created");

        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema2),
            vec![
                Arc::new(StringArray::from(vec!["3", "4"])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .expect("batch should be created");

        // Control: a batch of the table's own schema is accepted, so the rejection below is
        // caused by the mismatched `value` type and not by the check refusing every batch.
        MemTable::try_new(Arc::clone(&schema1), vec![vec![batch1]])
            .expect("a batch matching the table schema should be accepted");

        let err = MemTable::try_new(schema1, vec![vec![batch2]])
            .expect_err("should fail with mismatched schema");
        assert!(
            matches!(
                &err,
                DataFusionError::Plan(message) if message == "Mismatch between schema and batches"
            ),
            "a batch whose `value` column is Utf8 instead of Int32 must be rejected as a schema mismatch, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_round_robin_partitioning() {
        // Test that inserts are distributed round-robin across partitions
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "id",
            DataType::Utf8,
            false,
        )]));

        // Create table with 3 partitions
        let table = MemTable::try_new(Arc::clone(&schema), vec![vec![], vec![], vec![]])
            .expect("3-partition table should be created");

        let ctx = SessionContext::new();
        let state = ctx.state();

        // Insert 9 rows
        let mut batches = Vec::new();
        for i in 0..9 {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(vec![format!("{i}")]))],
            )
            .expect("batch should be created");
            batches.push(Ok(batch));
        }

        let exec = Arc::new(MockExec::new(batches, schema));
        let insertion = table
            .insert_into(
                &state,
                exec,
                datafusion::logical_expr::dml::InsertOp::Append,
            )
            .await
            .expect("insertion should succeed");

        collect(insertion, ctx.task_ctx())
            .await
            .expect("insert should complete");

        // Verify distribution across partitions
        for (i, partition) in table.batches.iter().enumerate() {
            let p = partition.read().await;
            let row_count: usize = p.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(
                row_count, 3,
                "partition {i} should have 3 rows due to round-robin distribution"
            );
        }
    }
}
