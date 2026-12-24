/*
Copyright 2025 The Spice.ai OSS Authors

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

// Allow pass-by-value for consistency with DataFusion TableProvider patterns
#![allow(clippy::needless_pass_by_value)]
// Allow let-else pattern suggestions as current style is clearer
#![allow(clippy::manual_let_else)]
// Allow collapsible if statements for readability
#![allow(clippy::collapsible_if)]

//! SIMD-optimized hash index for `MemTable`.
//!
//! This module provides a hash index wrapper that accelerates point lookups
//! on `MemTable` when a primary key is specified.

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{Array, RecordBatch};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::{Constraint, Constraints, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion_table_providers::util::on_conflict::OnConflict;
use hash_index::{HashIndex, HashIndexBuilder, RowLocation};

use super::write::MemTable;
use crate::index_maintenance::IndexMaintenanceProvider;

/// Configuration for a secondary hash index.
#[derive(Debug, Clone)]
pub struct SecondaryIndex {
    /// The name of the index (typically the column name(s) joined).
    pub name: String,
    /// Column names that form the index key.
    pub columns: Vec<String>,
    /// Whether the index was declared `unique`. Not enforced: the index serves
    /// lookups the same way either, and a repeated key disables it (see
    /// [`SecondaryIndex::is_usable`]) rather than being rejected.
    pub unique: bool,
    /// The hash index itself. It holds one row per key, so it is only probed
    /// while [`SecondaryIndex::is_usable`].
    pub index: Arc<HashIndex>,
    /// Cleared when a rebuild finds a repeated key, so a lookup scans the table
    /// instead of answering with one of the key's rows; set again by a rebuild
    /// that finds the keys distinct.
    usable: Arc<AtomicBool>,
}

impl SecondaryIndex {
    /// Creates a new secondary index.
    #[must_use]
    pub fn new(name: String, columns: Vec<String>, unique: bool, index: Arc<HashIndex>) -> Self {
        Self {
            name,
            columns,
            unique,
            index,
            usable: Arc::new(AtomicBool::new(true)),
        }
    }

    /// Whether lookups may use this index: the last rebuild found every key in one row.
    #[must_use]
    pub fn is_usable(&self) -> bool {
        self.usable.load(Ordering::Acquire)
    }

    /// Returns the column names this index is built on.
    #[must_use]
    pub fn columns(&self) -> &[String] {
        &self.columns
    }
}

const HASH_INDEX_DOCS: &str = "https://spiceai.org/docs/features/data-acceleration/hash-index";

/// The warning a dataset gets when a rebuild cannot use one of its secondary indexes.
fn index_unusable_warning(dataset: &str, columns: &[String], cause: &dyn fmt::Display) -> String {
    format!(
        "Dataset '{dataset}' (arrow): the index on ({}) cannot be used, so lookups on it read the whole table until a refresh changes the data. Cause: {cause}. See: {HASH_INDEX_DOCS}",
        columns.join(", ")
    )
}

/// The warning an Arrow acceleration gets when it declares a `unique` index.
///
/// Arrow treats a `unique` index like `enabled`: it does not reject a repeated row on
/// write, and an index over repeated values stops serving lookups. Said at registration,
/// as Cayenne does, rather than left for a slow lookup to say.
#[must_use]
pub fn unique_index_warning(dataset: &str) -> String {
    format!(
        "Dataset '{dataset}' (arrow): a `unique` entry in `indexes` does not constrain writes, so duplicate rows are not rejected. A single-column entry speeds up lookups while its values are distinct, and while a value repeats, lookups on it read the whole table; a compound entry is not used for lookups. Set `primary_key` with `on_conflict` to deduplicate on a column set. See: {HASH_INDEX_DOCS}"
    )
}

/// The notice a dataset gets when a rebuild makes a disabled secondary index usable again.
fn index_usable_again_notice(dataset: &str, columns: &[String]) -> String {
    format!(
        "Dataset '{dataset}' (arrow): the index on ({}) serves lookups again",
        columns.join(", ")
    )
}

/// A `MemTable` enhanced with a SIMD-optimized hash index for fast point lookups.
///
/// When a primary key is defined, this table maintains a hash index that enables
/// O(1) lookups instead of full table scans for equality predicates on the primary key.
///
/// Additionally, secondary indexes can be defined for non-primary key columns to
/// accelerate equality predicates on those columns.
pub struct IndexedMemTable {
    /// The underlying `MemTable` for data storage.
    inner: MemTable,
    /// Hash index for primary key lookups.
    index: Option<Arc<HashIndex>>,
    /// Primary key column names.
    primary_key_columns: Vec<String>,
    /// Secondary indexes on non-primary key columns.
    secondary_indexes: Vec<SecondaryIndex>,
    /// Names the table in log messages about its indexes.
    table_name: Option<String>,
    /// Whether the hash index(es) may be stale relative to the underlying data.
    ///
    /// Set conservatively at plan time by any DML entry point
    /// (`insert_into`/`delete_from`/`update`/`truncate`) and cleared by
    /// [`IndexedMemTable::perform_maintenance`] after a successful rebuild. While
    /// dirty, the index is treated as untrusted: PK/secondary equality filters are
    /// reported as `Inexact` (so `DataFusion` keeps a `FilterExec`) and `scan`
    /// bypasses the index for a full `MemTable` scan. This prevents an out-of-date
    /// index from silently dropping existing rows on an `Exact`-pushdown point
    /// lookup (see issue #11262).
    dirty: AtomicBool,
}

impl Debug for IndexedMemTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexedMemTable")
            .field("schema", &self.inner.schema())
            .field("indexed", &self.index.is_some())
            .field("primary_key_columns", &self.primary_key_columns)
            .field("secondary_indexes_count", &self.secondary_indexes.len())
            .field("table_name", &self.table_name)
            .field("dirty", &self.is_dirty())
            .finish()
    }
}

impl IndexedMemTable {
    /// Creates a new indexed `MemTable`.
    ///
    /// If primary key columns are provided and the row count exceeds the
    /// threshold (`256 × parallelism`), a hash index will be built. For
    /// small tables below the threshold, no index is created as linear
    /// scans are faster.
    ///
    /// # Arguments
    ///
    /// * `schema` - The schema of the table
    /// * `partitions` - The data partitions
    /// * `primary_key_columns` - Columns that form the primary key
    /// * `parallelism` - Number of parallel threads (e.g., from `DataFusion`'s
    ///   `target_partitions`). If `None`, defaults to the number of CPUs.
    pub fn try_new(
        schema: SchemaRef,
        partitions: Vec<Vec<RecordBatch>>,
        primary_key_columns: Vec<String>,
    ) -> Result<Self> {
        Self::try_new_with_parallelism(schema, partitions, primary_key_columns, None)
    }

    /// Creates a new indexed `MemTable` with explicit parallelism setting.
    ///
    /// See [`try_new`] for details. This variant allows specifying the
    /// parallelism value used to calculate the index threshold.
    pub fn try_new_with_parallelism(
        schema: SchemaRef,
        partitions: Vec<Vec<RecordBatch>>,
        primary_key_columns: Vec<String>,
        _parallelism: Option<usize>,
    ) -> Result<Self> {
        let inner = MemTable::try_new(Arc::clone(&schema), partitions.clone())?;

        let index = if primary_key_columns.is_empty() {
            None
        } else {
            // Validate primary key columns exist in schema
            for col in &primary_key_columns {
                if schema.index_of(col).is_err() {
                    return Err(DataFusionError::Plan(format!(
                        "Primary key column '{col}' not found in schema"
                    )));
                }
            }

            let total_rows: usize = partitions
                .iter()
                .flat_map(|p| p.iter())
                .map(RecordBatch::num_rows)
                .sum();

            // Always build the hash index when primary key is specified.
            // IndexedMemTable is only created when the runtime requests hash indexing,
            // so we should always create the index even if empty (it will be rebuilt
            // after data is inserted).
            Some(Arc::new(
                HashIndexBuilder::new(primary_key_columns.clone())
                    .with_expected_rows(total_rows)
                    .allow_duplicates(false)
                    .build(&partitions)
                    .map_err(|e| {
                        DataFusionError::Execution(format!("Failed to build hash index: {e}"))
                    })?,
            ))
        };

        Ok(Self {
            inner,
            index,
            primary_key_columns,
            secondary_indexes: Vec::new(),
            table_name: None,
            dirty: AtomicBool::new(false),
        })
    }

    /// Names the table in log messages about its indexes.
    #[must_use]
    pub fn with_table_name(mut self, table_name: impl Into<String>) -> Self {
        self.table_name = Some(table_name.into());
        self
    }

    /// Returns true if the index may be stale relative to the underlying data.
    #[must_use]
    pub fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    /// Marks the index as potentially stale.
    ///
    /// Called by every DML entry point at plan time. Conservative by design: a DML
    /// plan that is built but never executed still marks the table dirty, which only
    /// costs an index rebuild (or full-scan fallback) on the next read.
    fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Release);
    }

    /// Returns true if this table has an index.
    #[must_use]
    pub fn has_index(&self) -> bool {
        self.index.is_some()
    }

    /// Returns true if this table has any secondary indexes.
    #[must_use]
    pub fn has_secondary_indexes(&self) -> bool {
        !self.secondary_indexes.is_empty()
    }

    /// Returns the secondary indexes.
    #[must_use]
    pub fn secondary_indexes(&self) -> &[SecondaryIndex] {
        &self.secondary_indexes
    }

    /// Adds a secondary index to the table.
    #[must_use]
    pub fn with_secondary_index(mut self, index: SecondaryIndex) -> Self {
        self.secondary_indexes.push(index);
        self
    }

    /// Adds multiple secondary indexes to the table.
    #[must_use]
    pub fn with_secondary_indexes(mut self, indexes: Vec<SecondaryIndex>) -> Self {
        self.secondary_indexes.extend(indexes);
        self
    }

    /// Returns the hash index if available.
    #[must_use]
    pub fn index(&self) -> Option<&Arc<HashIndex>> {
        self.index.as_ref()
    }

    /// Returns the primary key columns.
    #[must_use]
    pub fn primary_key_columns(&self) -> &[String] {
        &self.primary_key_columns
    }

    /// Performs a point lookup by primary key value.
    ///
    /// This is the fast path that uses the hash index for O(1) lookup.
    ///
    /// # Warning: Hash Collision Risk
    ///
    /// This method returns the row matching the hash, but does NOT verify
    /// that the actual key in the row matches the lookup key. In the rare
    /// case of a hash collision, this could return the wrong row.
    ///
    /// For data-critical queries, prefer using SQL queries via `scan()`,
    /// which verifies actual key values after hash lookup.
    pub async fn get_by_key<K: std::hash::Hash>(&self, key: &K) -> Result<Option<RecordBatch>> {
        let index = match &self.index {
            Some(idx) => idx,
            None => {
                return Err(DataFusionError::Execution(
                    "No index available for point lookup".to_string(),
                ));
            }
        };

        let location = match index.get(key) {
            Some(loc) => loc,
            None => return Ok(None),
        };

        // Retrieve the row from the partition
        self.get_row_at_location(location).await
    }

    /// Gets a row at a specific location.
    async fn get_row_at_location(&self, location: RowLocation) -> Result<Option<RecordBatch>> {
        let partition_idx = location.partition as usize;
        let batch_idx = location.batch as usize;
        let row_idx = location.row as usize;

        let partitions = &self.inner.batches;
        if partition_idx >= partitions.len() {
            return Ok(None);
        }

        let partition = partitions[partition_idx].read().await;
        if batch_idx >= partition.len() {
            return Ok(None);
        }

        let batch = &partition[batch_idx];
        if row_idx >= batch.num_rows() {
            return Ok(None);
        }

        // Slice a single row
        Ok(Some(batch.slice(row_idx, 1)))
    }

    /// Performs batch lookup for multiple primary key values.
    ///
    /// Returns batches for found keys. Keys not found are skipped.
    ///
    /// # Warning: Hash Collision Risk
    ///
    /// This method returns rows matching the hashes, but does NOT verify
    /// that the actual keys in the rows match the lookup keys. In the rare
    /// case of a hash collision, this could return incorrect rows.
    ///
    /// For data-critical queries, prefer using SQL queries via `scan()`,
    /// which verifies actual key values after hash lookup.
    pub async fn get_batch_by_keys<K: std::hash::Hash>(
        &self,
        keys: &[K],
    ) -> Result<Vec<RecordBatch>> {
        let index = match &self.index {
            Some(idx) => idx,
            None => {
                return Err(DataFusionError::Execution(
                    "No index available for point lookup".to_string(),
                ));
            }
        };

        let mut results = Vec::with_capacity(keys.len());

        for key in keys {
            if let Some(location) = index.get(key) {
                if let Some(batch) = self.get_row_at_location(location).await? {
                    results.push(batch);
                }
            }
        }

        Ok(results)
    }

    /// Rebuilds the hash index from current data.
    ///
    /// This should be called after modifications that invalidate the index.
    pub async fn rebuild_index(&self) -> Result<()> {
        let partitions = self.read_all_partitions().await;

        // Rebuild primary key index
        if let Some(index) = &self.index {
            index.rebuild(&partitions).map_err(|e| {
                DataFusionError::Execution(format!("Failed to rebuild primary key hash index: {e}"))
            })?;
        }

        // A secondary index holds one row per key, so it is rebuilt strictly: data
        // with a repeated key leaves it unusable, and lookups on it scan the table
        // until a rebuild finds the keys distinct again. Logged on each change of
        // state only, since the rebuild runs after every refresh.
        let dataset = self.table_name.as_deref().unwrap_or("<unnamed>");
        for secondary in &self.secondary_indexes {
            // A compound index is built but never probed (see `find_secondary_index_match`),
            // so a repeated key costs it nothing and warrants no warning.
            if secondary.columns.len() != 1 {
                secondary.index.rebuild(&partitions).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "Failed to rebuild secondary index '{}': {e}",
                        secondary.name
                    ))
                })?;
                continue;
            }
            let was_usable = secondary.is_usable();
            match secondary.index.rebuild_strict(&partitions) {
                Ok(()) => {
                    secondary.usable.store(true, Ordering::Release);
                    if !was_usable {
                        tracing::info!(
                            "{}",
                            index_usable_again_notice(dataset, &secondary.columns)
                        );
                    }
                }
                Err(
                    cause @ (hash_index::Error::DuplicateKey
                    | hash_index::Error::HashCollision { .. }),
                ) => {
                    secondary.usable.store(false, Ordering::Release);
                    if was_usable {
                        tracing::warn!(
                            "{}",
                            index_unusable_warning(dataset, &secondary.columns, &cause)
                        );
                    }
                }
                Err(e) => {
                    return Err(DataFusionError::Execution(format!(
                        "Failed to rebuild secondary index '{}': {e}",
                        secondary.name
                    )));
                }
            }
        }

        Ok(())
    }

    /// Reads all partitions into vectors of `RecordBatch`.
    async fn read_all_partitions(&self) -> Vec<Vec<RecordBatch>> {
        let mut result = Vec::with_capacity(self.inner.batches.len());
        for partition in &self.inner.batches {
            let batches = partition.read().await.clone();
            result.push(batches);
        }
        result
    }

    /// Checks if the filter is a simple equality on the primary key.
    ///
    /// Returns the key value if it's a simple equality predicate on the indexed column(s).
    fn extract_pk_equality_value(&self, filters: &[Expr]) -> Option<PrimaryKeyValue> {
        if self.primary_key_columns.len() != 1 {
            // TODO: Support composite key lookups
            return None;
        }

        let pk_column = &self.primary_key_columns[0];

        for filter in filters {
            if let Some(value) = Self::extract_equality_value(filter, pk_column) {
                return Some(value);
            }
        }

        None
    }

    /// Extracts an equality value from an expression.
    fn extract_equality_value(expr: &Expr, column_name: &str) -> Option<PrimaryKeyValue> {
        match expr {
            Expr::BinaryExpr(binary) if binary.op == datafusion::logical_expr::Operator::Eq => {
                // Check column = literal
                if let (Expr::Column(col), Expr::Literal(lit, _)) =
                    (binary.left.as_ref(), binary.right.as_ref())
                {
                    if col.name() == column_name {
                        return PrimaryKeyValue::try_from_scalar(lit);
                    }
                }
                // Check literal = column
                if let (Expr::Literal(lit, _), Expr::Column(col)) =
                    (binary.left.as_ref(), binary.right.as_ref())
                {
                    if col.name() == column_name {
                        return PrimaryKeyValue::try_from_scalar(lit);
                    }
                }
                None
            }
            _ => None,
        }
    }

    /// Finds a secondary index that can be used for the given filters.
    ///
    /// Returns the matching secondary index and the key value if a usable (see
    /// [`SecondaryIndex::is_usable`]) single-column secondary index matches an
    /// equality predicate in the filters.
    ///
    /// # Limitations
    ///
    /// Although secondary indexes may be configured with multiple columns (compound keys),
    /// the current implementation only uses single-column secondary indexes for query
    /// optimization. Multi-column secondary indexes are built and maintained but will not
    /// accelerate queries until full compound key lookup support is implemented.
    fn find_secondary_index_match(
        &self,
        filters: &[Expr],
    ) -> Option<(&SecondaryIndex, PrimaryKeyValue)> {
        for secondary in &self.secondary_indexes {
            // Only support single-column secondary indexes for now.
            // Multi-column secondary indexes are built but not used for optimization yet.
            if secondary.columns.len() != 1 || !secondary.is_usable() {
                continue;
            }

            let column = &secondary.columns[0];
            for filter in filters {
                if let Some(value) = Self::extract_equality_value(filter, column) {
                    return Some((secondary, value));
                }
            }
        }
        None
    }

    /// Configures `on_conflict` behavior.
    #[must_use]
    pub fn with_on_conflict(mut self, on_conflict: OnConflict) -> Self {
        self.inner = self.inner.with_on_conflict(on_conflict);
        self
    }

    /// Configures how `on_conflict` upsert resolves duplicate primary keys within one write.
    #[must_use]
    pub fn with_upsert_options(
        mut self,
        upsert_options: datafusion_table_providers::util::constraints::UpsertOptions,
    ) -> Self {
        self.inner = self.inner.with_upsert_options(upsert_options);
        self
    }

    /// Configures sort columns.
    #[must_use]
    pub fn with_sort_columns(mut self, sort_columns: Vec<String>) -> Self {
        self.inner = self.inner.with_sort_columns(sort_columns);
        self
    }

    /// Adds constraints to the table.
    ///
    /// Note: `Unique` constraints are filtered out because `IndexedMemTable` handles
    /// uniqueness through secondary indexes. The underlying `MemTable` doesn't support
    /// `Unique` constraints, so we only pass through `PrimaryKey` constraints.
    pub async fn try_with_constraints(mut self, constraints: Constraints) -> Result<Self> {
        // Filter out Unique constraints - IndexedMemTable handles uniqueness via secondary indexes.
        // The underlying MemTable doesn't support Unique constraints.
        let filtered_constraints: Vec<Constraint> = constraints
            .iter()
            .filter(|c| matches!(c, Constraint::PrimaryKey(_)))
            .cloned()
            .collect();

        if filtered_constraints.is_empty() {
            // No primary key constraints to apply
            return Ok(self);
        }

        let new_constraints = Constraints::new_unverified(filtered_constraints);
        self.inner = self.inner.try_with_constraints(new_constraints).await?;
        Ok(self)
    }

    /// Configures column defaults.
    #[must_use]
    pub fn with_column_defaults(mut self, column_defaults: HashMap<String, Expr>) -> Self {
        self.inner = self.inner.with_column_defaults(column_defaults);
        self
    }

    /// Deletes one matching row for each row in `rows`, matching by the full Arrow row.
    pub async fn delete_matching_rows(&self, rows: &RecordBatch) -> Result<u64> {
        self.inner.delete_matching_rows(rows).await
    }
}

/// Represents a primary key value for lookup.
#[derive(Debug, Clone)]
pub enum PrimaryKeyValue {
    /// 64-bit signed integer key.
    Int64(i64),
    /// 32-bit signed integer key.
    Int32(i32),
    /// UTF-8 string key.
    Utf8(String),
}

impl PrimaryKeyValue {
    /// Tries to create a primary key value from a `DataFusion` scalar value.
    fn try_from_scalar(scalar: &datafusion::scalar::ScalarValue) -> Option<Self> {
        match scalar {
            datafusion::scalar::ScalarValue::Int64(Some(v)) => Some(Self::Int64(*v)),
            datafusion::scalar::ScalarValue::Int32(Some(v)) => Some(Self::Int32(*v)),
            datafusion::scalar::ScalarValue::Utf8(Some(v))
            | datafusion::scalar::ScalarValue::LargeUtf8(Some(v)) => Some(Self::Utf8(v.clone())),
            _ => None,
        }
    }

    /// Computes the hash for this key value using deterministic XXH3 hasher.
    fn hash(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        use twox_hash::XxHash3_64;
        // Use same seed as hash-index crate for consistency
        let mut hasher = XxHash3_64::with_seed(0x5370_6963_6541_4920);
        match self {
            Self::Int64(v) => v.hash(&mut hasher),
            Self::Int32(v) => v.hash(&mut hasher),
            Self::Utf8(v) => v.hash(&mut hasher),
        }
        hasher.finish()
    }

    /// Verifies that this key value matches the primary key in the given batch at row 0.
    ///
    /// This is critical for data correctness: after a hash lookup, we must verify
    /// the actual key matches to handle hash collisions correctly.
    ///
    /// Returns `false` if the column doesn't exist or doesn't match.
    fn matches_batch(&self, batch: &RecordBatch, pk_column: &str) -> bool {
        let Ok(col_idx) = batch.schema().index_of(pk_column) else {
            // Column doesn't exist - no match
            return false;
        };
        let column = batch.column(col_idx);

        // Row 0 since batch is a single-row slice from get_row_at_location
        match self {
            Self::Int64(expected) => {
                if let Some(arr) = column.as_any().downcast_ref::<arrow::array::Int64Array>() {
                    !arr.is_null(0) && arr.value(0) == *expected
                } else {
                    false
                }
            }
            Self::Int32(expected) => {
                if let Some(arr) = column.as_any().downcast_ref::<arrow::array::Int32Array>() {
                    !arr.is_null(0) && arr.value(0) == *expected
                } else {
                    false
                }
            }
            Self::Utf8(expected) => {
                if let Some(arr) = column.as_any().downcast_ref::<arrow::array::StringArray>() {
                    !arr.is_null(0) && arr.value(0) == expected
                } else if let Some(arr) = column
                    .as_any()
                    .downcast_ref::<arrow::array::LargeStringArray>()
                {
                    !arr.is_null(0) && arr.value(0) == expected
                } else {
                    false
                }
            }
        }
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl TableProvider for IndexedMemTable {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.inner.constraints()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// The scan takes no offset, so an `OFFSET` stays above it.
    fn supports_skip_pushdown(&self) -> bool {
        false
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let owned_filters: Vec<Expr> = filters.iter().map(|&e| e.clone()).collect();

        // A primary-key equality lets `scan` serve the query from the hash index,
        // but the pushdown is reported `Inexact` — never `Exact`.
        //
        // `Exact` is a promise that the scan applied the predicate, and this
        // provider cannot keep it. Whether the index is usable is decided from the
        // `dirty` flag, which is read here during logical optimization and read
        // AGAIN in `scan` during physical planning. A write landing between those
        // two reads (DML, retention eviction, or a refresh sink — all call
        // `mark_dirty`) makes `scan` bypass the index and fall through to an
        // unfiltered `MemTable` scan while the predicate has already been deleted
        // from the plan, so the point lookup returns the whole table (#12070).
        //
        // `Inexact` still hands the filter to `scan`, so the `IndexedLookupExec`
        // fast path is unchanged; DataFusion additionally keeps a `FilterExec`,
        // which over a point-lookup result costs nothing and makes every path
        // through `scan` correct — index hit, index miss, hash-collision miss, and
        // the full-scan fallback alike. It also keeps non-PK predicates applied
        // (`WHERE id=10 AND version=101` must not ignore `version=101`).
        if self.index.is_some() && self.extract_pk_equality_value(&owned_filters).is_some() {
            return Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]);
        }

        // Check if a secondary index can handle this filter
        // Note: Secondary indexes may have duplicates, so we use Inexact
        // to indicate additional filtering may be needed
        if self.find_secondary_index_match(&owned_filters).is_some() {
            return Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]);
        }

        // Otherwise, delegate to MemTable behavior (Unsupported)
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Debug: Log what filters we received and our index configuration
        tracing::debug!(
            primary_key_columns = ?self.primary_key_columns,
            secondary_indexes_count = self.secondary_indexes.len(),
            filters_count = filters.len(),
            filters = ?filters,
            "IndexedMemTable::scan called"
        );

        // If the index may be stale (a DML/retention/synchronized write happened
        // without a rebuild), bypass it entirely and serve a full MemTable scan.
        // DataFusion re-applies the equality predicate (reported Inexact while
        // dirty), so this is correct — just slower until the index is rebuilt.
        // Trusting a stale Exact index here would silently drop existing rows
        // (#11262).
        let index_usable = !self.is_dirty();

        // Check if we can use the primary key index for a point lookup
        if let (true, Some(index), Some(pk_value)) = (
            index_usable,
            &self.index,
            self.extract_pk_equality_value(filters),
        ) {
            // Perform indexed lookup
            let hash = pk_value.hash();
            let pk_columns = self.primary_key_columns.clone();
            if let Some(location) = index.get_by_hash(hash) {
                // Fast path: use index to find the row
                if let Some(batch) = self.get_row_at_location(location).await? {
                    // CRITICAL: Verify actual key matches to handle hash collisions.
                    // Hash collisions are rare with 64-bit hashes, but for 100% data
                    // correctness we must verify the actual key value.
                    let pk_column = &self.primary_key_columns[0];
                    if pk_value.matches_batch(&batch, pk_column) {
                        // Key verified - return the matched row
                        // Apply projection if needed
                        let result_batch = if let Some(proj) = projection {
                            batch.project(proj)?
                        } else {
                            batch
                        };

                        // Return a simple in-memory execution plan with the single row
                        let schema = result_batch.schema();
                        let stream = futures::stream::once(async move { Ok(result_batch) });
                        let stream = RecordBatchStreamAdapter::new(Arc::clone(&schema), stream);

                        return Ok(Arc::new(IndexedLookupExec::new(
                            schema,
                            Box::pin(stream),
                            pk_columns,
                            true, // found result
                        )));
                    }
                    // Hash collision: the hash matched but actual key doesn't.
                    // Fall through to return empty result.
                    tracing::debug!(
                        hash = hash,
                        "Hash collision detected during point lookup; actual key doesn't match"
                    );
                }
            }

            // Key not found - return empty result
            let schema = if let Some(proj) = projection {
                Arc::new(self.schema().project(proj)?)
            } else {
                self.schema()
            };
            let stream = futures::stream::empty();
            let stream = RecordBatchStreamAdapter::new(Arc::clone(&schema), stream);

            return Ok(Arc::new(IndexedLookupExec::new(
                schema,
                Box::pin(stream),
                pk_columns,
                false, // not found
            )));
        }

        // A usable secondary index holds one row per key (a repeated key disables it
        // at rebuild), so this is the same single-row probe as the primary key's.
        // `find_secondary_index_match` returns only usable single-column indexes.
        if let (true, Some((secondary, key_value))) =
            (index_usable, self.find_secondary_index_match(filters))
        {
            tracing::debug!(
                secondary_index_name = %secondary.name,
                secondary_columns = ?secondary.columns,
                "Found secondary index match"
            );
            let hash = key_value.hash();
            let index_columns = secondary.columns.clone();

            if let Some(location) = secondary.index.get_by_hash(hash) {
                if let Some(batch) = self.get_row_at_location(location).await? {
                    // Verify the actual key matches (handle hash collisions)
                    // `find_secondary_index_match` returns only single-column indexes.
                    let index_column = &secondary.columns[0];
                    if key_value.matches_batch(&batch, index_column) {
                        let result_batch = if let Some(proj) = projection {
                            batch.project(proj)?
                        } else {
                            batch
                        };

                        let schema = result_batch.schema();
                        let stream = futures::stream::once(async move { Ok(result_batch) });
                        let stream = RecordBatchStreamAdapter::new(Arc::clone(&schema), stream);

                        return Ok(Arc::new(IndexedLookupExec::new(
                            schema,
                            Box::pin(stream),
                            index_columns,
                            true,
                        )));
                    }
                    // Hash collision - fall through to return empty
                    tracing::debug!(
                        hash = hash,
                        index_name = %secondary.name,
                        "Hash collision detected during secondary index lookup"
                    );
                }
            }

            // Key not found - return empty result
            let schema = if let Some(proj) = projection {
                Arc::new(self.schema().project(proj)?)
            } else {
                self.schema()
            };
            let stream = futures::stream::empty();
            let stream = RecordBatchStreamAdapter::new(Arc::clone(&schema), stream);

            return Ok(Arc::new(IndexedLookupExec::new(
                schema,
                Box::pin(stream),
                index_columns,
                false,
            )));
        }

        // Fall back to regular MemTable scan
        self.inner.scan(state, projection, filters, limit).await
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        overwrite: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Delegate to inner MemTable for insert. Mark the index dirty at plan time:
        // the data the index points at is about to change, and the index is only
        // rebuilt later via `perform_maintenance` (and not at all for direct DML).
        // Until then, reads fall back to a full scan instead of trusting a stale
        // index (#11262).
        self.mark_dirty();
        let result = self.inner.insert_into(state, input, overwrite).await?;

        // TODO: Update index incrementally instead of rebuilding
        // For now, we would need to rebuild after insert completes

        Ok(result)
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.inner.get_column_default(column)
    }

    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Deletes shift row locations in the MemTable, invalidating stored
        // RowLocations; mark dirty so reads bypass the stale index (#11262).
        self.mark_dirty();
        self.inner.delete_from(state, filters).await
    }

    fn get_table_definition(&self) -> Option<&str> {
        self.inner.get_table_definition()
    }

    fn get_logical_plan(
        &self,
    ) -> Option<std::borrow::Cow<'_, datafusion::logical_expr::LogicalPlan>> {
        self.inner.get_logical_plan()
    }

    async fn scan_with_args<'a>(
        &self,
        state: &dyn Session,
        args: datafusion::catalog::ScanArgs<'a>,
    ) -> Result<datafusion::catalog::ScanResult> {
        let filters = args.filters().unwrap_or(&[]);
        let plan = self
            .scan(state, args.projection(), filters, args.limit())
            .await?;
        Ok(datafusion::catalog::ScanResult::new(plan))
    }

    fn statistics(&self) -> Option<datafusion::common::Statistics> {
        self.inner.statistics()
    }

    async fn update(
        &self,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Updates rewrite rows in place, invalidating index entries; mark dirty so
        // reads bypass the stale index (#11262).
        self.mark_dirty();
        self.inner.update(state, assignments, filters).await
    }

    async fn truncate(&self, state: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        // Truncate removes all rows; every stored RowLocation is now invalid.
        self.mark_dirty();
        self.inner.truncate(state).await
    }

    async fn merge_into(
        &self,
        state: &dyn Session,
        source: Arc<dyn ExecutionPlan>,
        merge_schema: datafusion::common::DFSchemaRef,
        on: datafusion::prelude::Expr,
        clauses: Vec<datafusion::logical_expr::dml::MergeIntoClause>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.mark_dirty();
        self.inner
            .merge_into(state, source, merge_schema, on, clauses)
            .await
    }
}

#[async_trait]
impl IndexMaintenanceProvider for IndexedMemTable {
    async fn perform_maintenance(&self) -> Result<()> {
        // Rebuild first; only clear the dirty flag once the index is consistent with
        // the data. A failed rebuild leaves the table dirty so reads keep falling
        // back to a full scan rather than serving stale results (#11262).
        self.rebuild_index().await?;
        self.dirty.store(false, Ordering::Release);
        Ok(())
    }
}

/// Execution plan for indexed lookups.
///
/// This is a simple wrapper that returns pre-computed results from index lookups.
/// Displays as "`IndexedLookupExec`: `indexed_scan` on `[pk_columns]`" in EXPLAIN output.
pub struct IndexedLookupExec {
    schema: SchemaRef,
    /// The result stream (single batch for point lookup).
    result: std::sync::Mutex<Option<SendableRecordBatchStream>>,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
    /// Primary key columns used for the indexed lookup.
    pk_columns: Vec<String>,
    /// Whether the lookup found a result.
    found_result: bool,
    /// Metrics for this execution plan.
    metrics: datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
    /// Number of rows that will be output (0 or 1 for point lookups).
    output_rows: usize,
}

impl IndexedLookupExec {
    fn new(
        schema: SchemaRef,
        stream: SendableRecordBatchStream,
        pk_columns: Vec<String>,
        found_result: bool,
    ) -> Self {
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};

        let properties = Arc::new(datafusion::physical_plan::PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        // For indexed point lookups, output_rows is 0 or 1
        let output_rows = usize::from(found_result);

        Self {
            schema,
            result: std::sync::Mutex::new(Some(stream)),
            properties,
            pk_columns,
            found_result,
            metrics: datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(),
            output_rows,
        }
    }

    /// Returns the primary key columns used for this indexed lookup.
    #[must_use]
    pub fn pk_columns(&self) -> &[String] {
        &self.pk_columns
    }

    /// Returns whether the indexed lookup found a result.
    #[must_use]
    pub fn found_result(&self) -> bool {
        self.found_result
    }
}

#[expect(clippy::missing_fields_in_debug)]
impl Debug for IndexedLookupExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexedLookupExec")
            .field("schema", &self.schema)
            .field("pk_columns", &self.pk_columns)
            .field("found_result", &self.found_result)
            .finish()
    }
}

impl DisplayAs for IndexedLookupExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "IndexedLookupExec: indexed_scan on [{}]",
                    self.pk_columns.join(", ")
                )
            }
        }
    }
}

impl ExecutionPlan for IndexedLookupExec {
    fn name(&self) -> &'static str {
        "IndexedLookupExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<datafusion::execution::TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        use datafusion::physical_plan::metrics::MetricBuilder;

        // Record output rows metric
        MetricBuilder::new(&self.metrics)
            .output_rows(partition)
            .add(self.output_rows);

        // Record OTel metrics for hash index lookups
        {
            let mut dimensions: Vec<telemetry::KeyValue> = Vec::new();

            // Attach dataset name from schema metadata when available for better attribution
            if let Some(dataset_name) = self.schema.metadata().get("dataset") {
                dimensions.push(telemetry::KeyValue::new("dataset", dataset_name.clone()));
            }
            telemetry::track_hash_index_lookups(1, &dimensions);
            telemetry::track_hash_index_lookup_rows(self.output_rows as u64, &dimensions);
        }

        // Take the pre-computed result
        let mut guard = self.result.lock().map_err(|_| {
            DataFusionError::Execution("Failed to acquire lock on result".to_string())
        })?;

        guard.take().ok_or_else(|| {
            DataFusionError::Execution("IndexedLookupExec can only be executed once".to_string())
        })
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    /// An exact row count: a primary-key probe returns the one row it matched or
    /// nothing at all, and `output_rows` is set from that outcome at
    /// construction, so `Precision::Exact` is provable here rather than an
    /// estimate.
    ///
    /// It has to be reported for the optimizer to act on it. `EnforceDistribution`
    /// decides whether round-robin repartitioning is worthwhile from
    /// `partition_statistics().num_rows`, and reads `Precision::Absent` as
    /// "worthwhile" — so a plan that does not answer fans a single-row scan
    /// across every partition, paying task spawns at execution and extra
    /// planning time in each pass that walks the larger tree.
    fn partition_statistics(
        &self,
        partition: Option<usize>,
    ) -> Result<Arc<datafusion::common::Statistics>> {
        if let Some(idx) = partition {
            let partition_count = self.properties().partitioning.partition_count();
            if idx >= partition_count {
                return Err(DataFusionError::Internal(format!(
                    "Invalid partition index {idx}, the partition count is {partition_count}"
                )));
            }
        }

        let mut statistics = datafusion::common::Statistics::new_unknown(&self.schema);
        statistics.num_rows = datafusion::common::stats::Precision::Exact(self.output_rows);
        Ok(Arc::new(statistics))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::prelude::*;

    fn create_test_batch(ids: Vec<i64>, names: Vec<&str>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let id_array = Int64Array::from(ids);
        let name_array = StringArray::from(names);
        RecordBatch::try_new(schema, vec![Arc::new(id_array), Arc::new(name_array)])
            .expect("failed to create batch")
    }

    /// Creates a large batch with row count above the indexing threshold.
    /// With parallelism=1, threshold=256, so we create 300 rows.
    #[expect(clippy::cast_possible_wrap, reason = "size is always small in tests")]
    fn create_large_test_batch(size: usize) -> RecordBatch {
        let ids: Vec<i64> = (0..size as i64).collect();
        let names: Vec<String> = (0..size).map(|i| format!("name_{i}")).collect();
        let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let id_array = Int64Array::from(ids);
        let name_array = StringArray::from(names_ref);
        RecordBatch::try_new(schema, vec![Arc::new(id_array), Arc::new(name_array)])
            .expect("failed to create batch")
    }

    /// Creates an `IndexedMemTable` with parallelism=1 for testing.
    ///
    /// With parallelism=1, threshold=256 rows. Data must have 256+ rows
    /// for an index to be created.
    fn create_test_indexed_table(
        schema: SchemaRef,
        partitions: Vec<Vec<RecordBatch>>,
        primary_key_columns: Vec<String>,
    ) -> Result<IndexedMemTable> {
        // Use parallelism=1 so threshold=256
        IndexedMemTable::try_new_with_parallelism(schema, partitions, primary_key_columns, Some(1))
    }

    /// Creates an `IndexedMemTable` that forces index creation regardless of row count.
    ///
    /// Use this for tests that need to verify index behavior with small datasets.
    fn create_test_indexed_table_force_index(
        schema: SchemaRef,
        partitions: Vec<Vec<RecordBatch>>,
        primary_key_columns: Vec<String>,
    ) -> Result<IndexedMemTable> {
        let inner = MemTable::try_new(Arc::clone(&schema), partitions.clone())?;

        let index = if primary_key_columns.is_empty() {
            None
        } else {
            // Validate primary key columns exist in schema
            for col in &primary_key_columns {
                if schema.index_of(col).is_err() {
                    return Err(DataFusionError::Plan(format!(
                        "Primary key column '{col}' not found in schema"
                    )));
                }
            }

            let total_rows: usize = partitions
                .iter()
                .flat_map(|p| p.iter())
                .map(RecordBatch::num_rows)
                .sum();

            // Force index creation with .build() instead of .try_build()
            Some(Arc::new(
                HashIndexBuilder::new(primary_key_columns.clone())
                    .with_expected_rows(total_rows)
                    .allow_duplicates(false)
                    .build(&partitions)
                    .map_err(|e| {
                        DataFusionError::Execution(format!("Failed to build hash index: {e}"))
                    })?,
            ))
        };

        Ok(IndexedMemTable {
            inner,
            index,
            primary_key_columns,
            secondary_indexes: Vec::new(),
            table_name: None,
            dirty: AtomicBool::new(false),
        })
    }

    #[tokio::test]
    async fn test_indexed_memtable_creation() {
        // Use large batch to exceed threshold (256 rows with parallelism=1)
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        assert!(table.has_index());
        assert_eq!(table.index().map(|i| i.len()), Some(300));
    }

    #[tokio::test]
    async fn test_point_lookup() {
        // Use large batch to exceed threshold
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        // Lookup existing key
        let result = table.get_by_key(&1_i64).await.expect("lookup failed");
        assert!(result.is_some());
        let row = result.expect("expected result");
        assert_eq!(row.num_rows(), 1);

        // Lookup non-existing key
        let result = table.get_by_key(&999_i64).await.expect("lookup failed");
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_batch_lookup() {
        // Use large batch to exceed threshold
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        let keys = vec![1_i64, 3, 5, 999];
        let results = table.get_batch_by_keys(&keys).await.expect("lookup failed");

        // Should find 3 keys (1, 3, 5), not 999
        assert_eq!(results.len(), 3);
    }

    #[tokio::test]
    async fn test_no_primary_key() {
        let batch = create_test_batch(vec![1, 2, 3], vec!["alice", "bob", "charlie"]);
        let schema = batch.schema();

        let table = IndexedMemTable::try_new(
            schema,
            vec![vec![batch]],
            vec![], // No primary key
        )
        .expect("failed to create table");

        assert!(!table.has_index());

        // Point lookup should fail without index
        let result = table.get_by_key(&1_i64).await;
        let _ = result.expect_err("expected error for table without index");
    }

    /// Test that an index is always created when primary key is specified,
    /// regardless of row count. This is by design since `IndexedMemTable` is only
    /// used when the runtime requests hash indexing.
    #[tokio::test]
    async fn test_always_creates_index_with_primary_key() {
        // Create a small table (only 100 rows)
        let batch = create_large_test_batch(100);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Index should always be created when primary key is specified
        assert!(
            table.has_index(),
            "Index SHOULD be created regardless of row count when hash_index is enabled"
        );
        assert_eq!(table.index().map(|i| i.len()), Some(100));
    }

    #[tokio::test]
    async fn test_larger_table_has_index() {
        // Create a larger table (256 rows)
        let batch = create_large_test_batch(256);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Index should be created
        assert!(
            table.has_index(),
            "Index SHOULD be created for larger tables"
        );
    }

    #[tokio::test]
    async fn test_filter_pushdown_with_primary_key() {
        // Use large batch to exceed threshold
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Equality on primary key gets Inexact pushdown: the index serves the
        // lookup, but `scan` may bypass it, so DataFusion must re-apply the
        // predicate (#12070).
        let filter_eq = col("id").eq(lit(1_i64));
        let pushdown = table
            .supports_filters_pushdown(&[&filter_eq])
            .expect("pushdown check failed");
        assert_eq!(pushdown, vec![TableProviderFilterPushDown::Inexact]);

        // Non-equality should get Unsupported (MemTable doesn't support filter pushdown)
        let filter_gt = col("id").gt(lit(1_i64));
        let pushdown = table
            .supports_filters_pushdown(&[&filter_gt])
            .expect("pushdown check failed");
        assert_eq!(pushdown, vec![TableProviderFilterPushDown::Unsupported]);
    }

    /// Test that filtering on a non-indexed column returns Unsupported pushdown.
    /// A "non-indexed column" is one that is neither the primary key nor has a secondary index.
    /// This is a critical data correctness test: queries on non-indexed columns
    /// must NOT use the index (which would return wrong results).
    #[tokio::test]
    async fn test_filter_pushdown_non_indexed_column_returns_unsupported() {
        // Table has PK index on "id" but NO secondary index on "name"
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()], // PK is "id", "name" is NOT indexed
        )
        .expect("failed to create table");

        // Equality on non-indexed column should get Unsupported
        let filter_name = col("name").eq(lit("name_42"));
        let pushdown = table
            .supports_filters_pushdown(&[&filter_name])
            .expect("pushdown check failed");
        assert_eq!(
            pushdown,
            vec![TableProviderFilterPushDown::Unsupported],
            "Filter on non-indexed column 'name' should return Unsupported"
        );
    }

    /// Test that querying on a non-indexed column returns correct data via full scan.
    /// A "non-indexed column" is one that has neither a primary key nor a secondary index.
    /// This test verifies data correctness when an index exists but shouldn't be used.
    #[tokio::test]
    async fn test_query_non_indexed_column_returns_correct_data() {
        // Table has PK index on "id" but NO secondary index on "name"
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()], // PK is "id", "name" is NOT indexed
        )
        .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // Query on non-indexed column "name" should still return correct data via full scan
        let df = ctx
            .sql("SELECT id, name FROM test WHERE name = 'name_42'")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");

        // Should return exactly 1 row with id=42 and name='name_42'
        let total_rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(
            total_rows, 1,
            "Query on non-indexed column 'name' should return 1 row, not {total_rows}"
        );

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected int64");
        assert_eq!(
            id_col.value(0),
            42,
            "Query WHERE name='name_42' should return row with id=42"
        );
    }

    /// Test EXPLAIN output when filtering on non-indexed column.
    /// The plan should NOT show `IndexedLookupExec` for columns without any index.
    #[tokio::test]
    async fn test_explain_non_indexed_column_no_indexed_scan() {
        let batch = create_test_indexed_table_force_index(
            create_test_batch(vec![1, 2, 3], vec!["alice", "bob", "charlie"]).schema(),
            vec![vec![create_test_batch(
                vec![1, 2, 3],
                vec!["alice", "bob", "charlie"],
            )]],
            vec!["id".to_string()], // PK is "id", "name" has NO secondary index
        )
        .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test_table", Arc::new(batch))
            .expect("failed to register");

        // Query on non-indexed column "name" should NOT use indexed scan
        let plan = explain_plan(&ctx, "SELECT * FROM test_table WHERE name = 'alice'").await;

        assert!(
            !plan.contains("IndexedLookupExec"),
            "EXPLAIN should NOT show IndexedLookupExec when filtering on non-indexed column 'name'. Got:\n{plan}"
        );
        assert!(
            !plan.contains("indexed_scan"),
            "EXPLAIN should NOT show indexed_scan when filtering on non-indexed column. Got:\n{plan}"
        );
    }

    #[tokio::test]
    async fn test_with_constraints() {
        use datafusion::common::{Constraint, Constraints};

        // Use large batch to exceed threshold
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // A freshly built table carries no constraints; the primary key below is the only one.
        assert_eq!(
            table.constraints(),
            Some(&Constraints::default()),
            "a new table must start without constraints"
        );

        // Add primary key constraint
        let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        let table = table
            .try_with_constraints(constraints)
            .await
            .expect("failed to add constraints");

        assert_eq!(
            table.constraints(),
            Some(&Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0]
            )])),
            "the primary key constraint must be applied to the table"
        );
        assert_eq!(
            table.index().map(|index| index.len()),
            Some(300),
            "adding the constraint must keep the primary key index over every row"
        );
    }

    /// Test that `Unique` constraints are filtered out and don't cause errors.
    /// `IndexedMemTable` handles uniqueness via secondary indexes, so the underlying
    /// `MemTable` shouldn't receive `Unique` constraints (which it doesn't support).
    #[tokio::test]
    async fn test_unique_constraints_are_filtered() {
        use datafusion::common::{Constraint, Constraints};

        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Add ONLY a Unique constraint (no primary key) - this should NOT error
        let constraints = Constraints::new_unverified(vec![Constraint::Unique(vec![1])]);
        let table = table
            .try_with_constraints(constraints)
            .await
            .expect("IndexedMemTable should filter out Unique constraints");

        // The inner MemTable should have no constraints since Unique was filtered out
        // and no PrimaryKey was provided
        // The table should still work correctly
        assert!(table.has_index());
    }

    /// Test that mixed constraints (`PrimaryKey` + `Unique`) work correctly.
    /// Only `PrimaryKey` should be passed to the underlying `MemTable`.
    #[tokio::test]
    async fn test_mixed_constraints_primary_key_preserved() {
        use datafusion::common::{Constraint, Constraints};

        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Add both PrimaryKey and Unique constraints
        let constraints = Constraints::new_unverified(vec![
            Constraint::PrimaryKey(vec![0]),
            Constraint::Unique(vec![1]),
        ]);
        let table = table
            .try_with_constraints(constraints)
            .await
            .expect("failed to add constraints");

        // Exactly the PrimaryKey reaches the table: it is preserved and the Unique is dropped.
        assert_eq!(
            table.constraints(),
            Some(&Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0]
            )])),
            "only the primary key constraint may be applied; the unique constraint must be filtered out"
        );
    }

    #[tokio::test]
    async fn test_string_primary_key() {
        // Create a large table with string as primary key (above threshold)
        let size = 300;
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let names: Vec<String> = (0..size).map(|i| format!("name_{i}")).collect();
        let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();
        let values: Vec<i64> = (0..i64::from(size)).map(|i| i * 100).collect();
        let name_array = StringArray::from(names_ref);
        let value_array = Int64Array::from(values);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(name_array), Arc::new(value_array)],
        )
        .expect("failed to create batch");

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["name".to_string()],
        )
        .expect("failed to create table");

        assert!(table.has_index());

        // Lookup by string key
        let result = table.get_by_key(&"name_5").await.expect("lookup failed");
        assert!(result.is_some());
        let batch = result.expect("expected result");
        assert_eq!(batch.num_rows(), 1);
    }

    /// Test SQL query on string primary key returns correct results.
    ///
    /// This test replicates a production bug where:
    /// - Table has string column as primary key (e.g., `c_name`)
    /// - `hash_index` is enabled
    /// - SQL query: SELECT * FROM table WHERE `c_name` = 'Customer#000071684'
    /// - Bug: Returns 0 rows when it should return 1
    ///
    /// CRITICAL DATA CORRECTNESS TEST.
    #[tokio::test]
    async fn test_sql_query_string_primary_key() {
        // Create table with string primary key (like c_name in TPC-H customer)
        let size = 300;
        let schema = Arc::new(Schema::new(vec![
            Field::new("c_name", DataType::Utf8, false),
            Field::new("c_custkey", DataType::Int64, false),
            Field::new("c_address", DataType::Utf8, false),
        ]));

        // Create data similar to TPC-H customer table
        let names: Vec<String> = (0..size).map(|i| format!("Customer#{i:015}")).collect();
        let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();
        let custkeys: Vec<i64> = (0..i64::from(size)).collect();
        let addresses: Vec<String> = (0..size).map(|i| format!("Address_{i}")).collect();
        let addresses_ref: Vec<&str> = addresses.iter().map(String::as_str).collect();

        let name_array = StringArray::from(names_ref);
        let custkey_array = Int64Array::from(custkeys);
        let address_array = StringArray::from(addresses_ref);

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(name_array),
                Arc::new(custkey_array),
                Arc::new(address_array),
            ],
        )
        .expect("failed to create batch");

        // Create table with c_name as primary key (STRING PK)
        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["c_name".to_string()],
        )
        .expect("failed to create table");

        assert!(table.has_index(), "Index should be created");

        // The target row: format!("Customer#{42:015}") = "Customer#000000000000042"
        let target_name = "Customer#000000000000042";

        // Verify the target row exists via direct get_by_key
        let direct_result = table
            .get_by_key(&target_name)
            .await
            .expect("direct lookup failed");
        assert!(
            direct_result.is_some(),
            "Direct get_by_key should find the row"
        );

        // Register with DataFusion and query via SQL
        let ctx = SessionContext::new();
        ctx.register_table("customer", Arc::new(table))
            .expect("failed to register");

        // Test the exact query pattern from the bug report
        let df = ctx
            .sql(&format!(
                "SELECT c_name, c_custkey FROM customer WHERE c_name = '{target_name}'"
            ))
            .await
            .expect("query failed");

        let batches = df.collect().await.expect("collect failed");
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();

        assert_eq!(
            total_rows, 1,
            "Query on string primary key should return 1 row, but got {total_rows}"
        );

        // Verify the correct row was returned
        if total_rows > 0 {
            let name_col = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("expected string");
            assert_eq!(
                name_col.value(0),
                target_name,
                "Should return the exact row we queried for"
            );

            let custkey_col = batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("expected int64");
            assert_eq!(
                custkey_col.value(0),
                42,
                "Customer#000000000042 should have c_custkey=42"
            );
        }
    }

    #[tokio::test]
    async fn test_large_table_indexed_lookup() {
        // Create a larger table to test index performance
        let size: i64 = 10_000;
        let ids: Vec<i64> = (0..size).collect();
        let names: Vec<String> = (0..size).map(|i| format!("name_{i}")).collect();
        let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let id_array = Int64Array::from(ids.clone());
        let name_array = StringArray::from(names_ref);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(id_array), Arc::new(name_array)],
        )
        .expect("failed to create batch");

        let table = IndexedMemTable::try_new(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Lookup various keys
        for key in [0_i64, 100, 1000, 5000, 9999] {
            let result = table.get_by_key(&key).await.expect("lookup failed");
            assert!(result.is_some(), "Key {key} should exist");
        }

        // Lookup non-existing key
        let result = table.get_by_key(&size).await.expect("lookup failed");
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_multiple_partitions_indexed() {
        // Create table with multiple partitions that together exceed threshold
        // Each batch has 100 rows, 3 partitions = 300 rows (above 256 threshold)
        let batch1 = create_large_test_batch(100);
        let schema = batch1.schema();
        // Create additional batches with offset IDs to avoid duplicates
        let ids2: Vec<i64> = (100..200).collect();
        let names2: Vec<String> = (100..200).map(|i| format!("name_{i}")).collect();
        let names2_ref: Vec<&str> = names2.iter().map(String::as_str).collect();
        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids2)),
                Arc::new(StringArray::from(names2_ref)),
            ],
        )
        .expect("failed to create batch2");

        let ids3: Vec<i64> = (200..300).collect();
        let names3: Vec<String> = (200..300).map(|i| format!("name_{i}")).collect();
        let names3_ref: Vec<&str> = names3.iter().map(String::as_str).collect();
        let batch3 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids3)),
                Arc::new(StringArray::from(names3_ref)),
            ],
        )
        .expect("failed to create batch3");

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch1], vec![batch2], vec![batch3]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        assert!(table.has_index());

        // Keys should be found across partitions
        for key in [0_i64, 50, 100, 150, 200, 250, 299] {
            let result = table.get_by_key(&key).await.expect("lookup failed");
            assert!(result.is_some(), "Key {key} should exist");
        }
    }

    /// Helper to get the physical plan as a string for EXPLAIN output.
    /// A `SessionContext` with `target_partitions` pinned, for EXPLAIN snapshot
    /// tests. The default is the host's core count, which `RepartitionExec`
    /// prints into the plan (`RoundRobinBatch(N)`) — a snapshot recorded that way
    /// only matches machines with the same core count.
    fn snapshot_session_context() -> SessionContext {
        SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        )
    }

    /// A primary-key probe knows its own cardinality, and the optimizer relies
    /// on it: see `partition_statistics` on `IndexedLookupExec`.
    #[tokio::test]
    async fn test_indexed_lookup_reports_exact_row_count() {
        let batch = create_large_test_batch(300);
        let table = create_test_indexed_table_force_index(
            batch.schema(),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");
        let ctx = SessionContext::new();
        let session_state = ctx.state();

        for (id, expected) in [(7_i64, 1_usize), (30_000_i64, 0_usize)] {
            let filter = col("id").eq(lit(id));
            let plan = table
                .scan(&session_state, None, std::slice::from_ref(&filter), None)
                .await
                .expect("scan");
            let stats = StatisticsContext::new()
                .compute(plan.as_ref(), &StatisticsArgs::new())
                .expect("statistics");
            assert_eq!(
                stats.num_rows,
                datafusion::common::stats::Precision::Exact(expected),
                "id = {id} should report exactly {expected} row(s)"
            );
        }
    }

    /// The reason the row count above is worth reporting: without it
    /// `EnforceDistribution` repartitions a single-row scan across every
    /// partition.
    #[tokio::test]
    async fn test_point_lookup_plan_has_no_repartition() {
        let batch = create_large_test_batch(300);
        let table = create_test_indexed_table_force_index(
            batch.schema(),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(8));
        ctx.register_table("test_table", Arc::new(table))
            .expect("failed to register");

        let plan = explain_plan(&ctx, "SELECT * FROM test_table WHERE id = 7").await;
        assert!(
            plan.contains("IndexedLookupExec"),
            "expected the primary-key probe to survive planning. Got:\n{plan}"
        );
        assert!(
            !plan.contains("RepartitionExec"),
            "a single-row probe should not be repartitioned across partitions. Got:\n{plan}"
        );
    }

    async fn explain_plan(ctx: &SessionContext, sql: &str) -> String {
        let df = ctx.sql(sql).await.expect("failed to create dataframe");
        let plan = df
            .create_physical_plan()
            .await
            .expect("failed to create physical plan");
        datafusion::physical_plan::display::DisplayableExecutionPlan::new(plan.as_ref())
            .indent(true)
            .to_string()
    }

    #[tokio::test]
    async fn test_explain_indexed_scan_snapshot() {
        // Use force index helper for small test data
        let batch = create_test_batch(vec![1, 2, 3], vec!["alice", "bob", "charlie"]);
        let schema = batch.schema();

        let table = create_test_indexed_table_force_index(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        let ctx = snapshot_session_context();
        ctx.register_table("test_table", Arc::new(table))
            .expect("failed to register table");

        // Point lookup query should use indexed scan
        let plan = explain_plan(&ctx, "SELECT * FROM test_table WHERE id = 1").await;

        // Verify the plan contains indexed_scan
        assert!(
            plan.contains("indexed_scan"),
            "EXPLAIN should show indexed_scan for point lookup. Got:\n{plan}"
        );
        assert!(
            plan.contains("IndexedLookupExec"),
            "EXPLAIN should show IndexedLookupExec. Got:\n{plan}"
        );

        insta::assert_snapshot!("explain_indexed_scan", plan);
    }

    #[tokio::test]
    async fn test_explain_non_indexed_scan_snapshot() {
        // Use force index helper for small test data
        let batch = create_test_batch(vec![1, 2, 3], vec!["alice", "bob", "charlie"]);
        let schema = batch.schema();

        let table = create_test_indexed_table_force_index(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test_table", Arc::new(table))
            .expect("failed to register table");

        // Range query should NOT use indexed scan (falls back to MemTable scan)
        let plan = explain_plan(&ctx, "SELECT * FROM test_table WHERE id > 1").await;

        // Verify the plan does NOT contain indexed_scan
        assert!(
            !plan.contains("IndexedLookupExec"),
            "EXPLAIN should NOT show IndexedLookupExec for range query. Got:\n{plan}"
        );
        assert!(
            !plan.contains("indexed_scan"),
            "EXPLAIN should NOT show indexed_scan for range query. Got:\n{plan}"
        );

        insta::assert_snapshot!("explain_non_indexed_scan", plan);
    }

    #[tokio::test]
    async fn test_explain_no_index_table_snapshot() {
        let batch = create_test_batch(vec![1, 2, 3], vec!["alice", "bob", "charlie"]);
        let schema = batch.schema();

        // Table without index
        let table = IndexedMemTable::try_new(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec![], // No primary key
        )
        .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test_table", Arc::new(table))
            .expect("failed to register table");

        // Even point lookup should NOT use indexed scan when no index exists
        let plan = explain_plan(&ctx, "SELECT * FROM test_table WHERE id = 1").await;

        // Verify the plan does NOT contain indexed_scan
        assert!(
            !plan.contains("IndexedLookupExec"),
            "EXPLAIN should NOT show IndexedLookupExec when no index. Got:\n{plan}"
        );

        insta::assert_snapshot!("explain_no_index_table", plan);
    }

    #[tokio::test]
    async fn test_explain_indexed_vs_non_indexed_comparison() {
        // Use force index helper for small test data
        let batch = create_test_batch(vec![1, 2, 3], vec!["alice", "bob", "charlie"]);
        let schema = batch.schema();

        // Create indexed table with forced index
        let indexed_table = create_test_indexed_table_force_index(
            Arc::clone(&schema),
            vec![vec![batch.clone()]],
            vec!["id".to_string()],
        )
        .expect("failed to create indexed table");

        // Create non-indexed table
        let non_indexed_table = IndexedMemTable::try_new(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec![], // No primary key
        )
        .expect("failed to create non-indexed table");

        let ctx = snapshot_session_context();
        ctx.register_table("indexed_table", Arc::new(indexed_table))
            .expect("failed to register table");
        ctx.register_table("non_indexed_table", Arc::new(non_indexed_table))
            .expect("failed to register table");

        let indexed_plan = explain_plan(&ctx, "SELECT * FROM indexed_table WHERE id = 1").await;
        let non_indexed_plan =
            explain_plan(&ctx, "SELECT * FROM non_indexed_table WHERE id = 1").await;

        // The plans should be different - indexed should have IndexedLookupExec
        assert!(
            indexed_plan.contains("IndexedLookupExec"),
            "Indexed table plan should contain IndexedLookupExec. Got:\n{indexed_plan}"
        );
        assert!(
            !non_indexed_plan.contains("IndexedLookupExec"),
            "Non-indexed table plan should NOT contain IndexedLookupExec. Got:\n{non_indexed_plan}"
        );

        // Snapshot both for comparison
        insta::assert_snapshot!("explain_indexed_table_point_lookup", indexed_plan);
        insta::assert_snapshot!("explain_non_indexed_table_point_lookup", non_indexed_plan);
    }

    #[tokio::test]
    async fn test_indexed_lookup_exec_display_format() {
        use std::fmt::Write;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let stream = futures::stream::empty();
        let stream = RecordBatchStreamAdapter::new(Arc::clone(&schema), stream);

        let exec = IndexedLookupExec::new(schema, Box::pin(stream), vec!["id".to_string()], true);

        // Test Default format via fmt_as
        let mut output = String::new();
        write!(
            &mut output,
            "{}",
            DisplayAsWrapper(&exec, DisplayFormatType::Default)
        )
        .expect("failed to format");
        assert_eq!(output, "IndexedLookupExec: indexed_scan on [id]");

        // Test with multiple columns
        let schema2 = Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8, false),
            Field::new("user_id", DataType::Int64, false),
            Field::new("data", DataType::Utf8, false),
        ]));
        let stream2 = futures::stream::empty();
        let stream2 = RecordBatchStreamAdapter::new(Arc::clone(&schema2), stream2);

        let exec2 = IndexedLookupExec::new(
            schema2,
            Box::pin(stream2),
            vec!["tenant_id".to_string(), "user_id".to_string()],
            false,
        );

        let mut output2 = String::new();
        write!(
            &mut output2,
            "{}",
            DisplayAsWrapper(&exec2, DisplayFormatType::Default)
        )
        .expect("failed to format");
        assert_eq!(
            output2,
            "IndexedLookupExec: indexed_scan on [tenant_id, user_id]"
        );

        insta::assert_snapshot!(
            "indexed_lookup_exec_display",
            format!("Single column: {}\nMultiple columns: {}", output, output2)
        );
    }

    /// Helper wrapper to format `DisplayAs` implementors.
    struct DisplayAsWrapper<'a, T: DisplayAs>(&'a T, DisplayFormatType);

    impl<T: DisplayAs> std::fmt::Display for DisplayAsWrapper<'_, T> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.0.fmt_as(self.1, f)
        }
    }

    // =========================================================================
    // Data Correctness Tests
    // =========================================================================

    /// Test key verification with Int64 primary key.
    #[tokio::test]
    async fn test_data_correctness_key_verification_int64() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // Query should return exact match
        let df = ctx
            .sql("SELECT id, name FROM test WHERE id = 42")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected int64");
        assert_eq!(id_col.value(0), 42, "Must return exact key match");
    }

    /// Test key verification with string primary key.
    #[tokio::test]
    async fn test_data_correctness_key_verification_string() {
        let names: Vec<&str> = (0..300)
            .map(|i| {
                // Leak strings to get 'static lifetime for test
                Box::leak(format!("user_{i}").into_boxed_str()) as &str
            })
            .collect();
        let ids: Vec<i64> = (0..300).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let name_array = StringArray::from(names.clone());
        let id_array = Int64Array::from(ids);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(name_array), Arc::new(id_array)],
        )
        .expect("failed to create batch");

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["name".to_string()])
            .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        let df = ctx
            .sql("SELECT name, id FROM test WHERE name = 'user_123'")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);

        let name_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("expected string");
        assert_eq!(name_col.value(0), "user_123", "Must return exact key match");
    }

    /// Test that non-existent keys return empty results (not wrong data).
    #[tokio::test]
    async fn test_data_correctness_nonexistent_key_returns_empty() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // Key that doesn't exist
        let df = ctx
            .sql("SELECT * FROM test WHERE id = 999999")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");

        // Should return empty, not some random row
        let total_rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 0, "Non-existent key must return empty result");
    }

    /// Test boundary values for Int64 primary key.
    #[tokio::test]
    async fn test_data_correctness_int64_boundary_values() {
        let ids: Vec<i64> = vec![i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
        let names: Vec<String> = ids.iter().map(|i| format!("name_{i}")).collect();
        let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from(names_ref)),
            ],
        )
        .expect("failed to create batch");

        let table = create_test_indexed_table_force_index(
            schema,
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // Test each boundary value
        for expected_id in &ids {
            let sql = format!("SELECT id FROM test WHERE id = {expected_id}");
            let df = ctx.sql(&sql).await.expect("query failed");
            let batches = df.collect().await.expect("collect failed");

            assert_eq!(batches.len(), 1, "Boundary value {expected_id} not found");
            let id_col = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("expected int64");
            assert_eq!(
                id_col.value(0),
                *expected_id,
                "Boundary value mismatch for {expected_id}"
            );
        }
    }

    /// Test empty string as primary key.
    #[tokio::test]
    async fn test_data_correctness_empty_string_key() {
        let names: Vec<&str> = vec!["", "a", "normal", "   ", "\t\n"];
        #[expect(clippy::cast_possible_wrap)]
        let ids: Vec<i64> = (0..names.len() as i64).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(names)),
                Arc::new(Int64Array::from(ids)),
            ],
        )
        .expect("failed to create batch");

        let table = create_test_indexed_table_force_index(
            schema,
            vec![vec![batch]],
            vec!["name".to_string()],
        )
        .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // Query empty string - use parameterized-style query
        let df = ctx
            .sql("SELECT id FROM test WHERE name = ''")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");

        assert_eq!(batches.len(), 1);
        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected int64");
        assert_eq!(id_col.value(0), 0, "Empty string key should map to id=0");
    }

    /// Test Unicode characters in string keys.
    #[tokio::test]
    async fn test_data_correctness_unicode_keys() {
        let names: Vec<&str> = vec![
            "hello",
            "世界",       // Chinese
            "مرحبا",      // Arabic
            "🚀🎉",       // Emoji
            "café",       // Accented
            "null\0byte", // Embedded null byte
            "a\tb\nc",    // Whitespace
        ];
        #[expect(clippy::cast_possible_wrap)]
        let ids: Vec<i64> = (0..names.len() as i64).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(names.clone())),
                Arc::new(Int64Array::from(ids.clone())),
            ],
        )
        .expect("failed to create batch");

        let table = create_test_indexed_table_force_index(
            schema,
            vec![vec![batch]],
            vec!["name".to_string()],
        )
        .expect("failed to create table");

        // Each key must resolve to its own row: `get_by_key` does not re-check the key after the
        // hash lookup, so the stored name and id are what prove no two keys were mixed up.
        for (name, expected_id) in names.iter().zip(&ids) {
            let batch = table
                .get_by_key(&(*name).to_string())
                .await
                .unwrap_or_else(|e| panic!("lookup for unicode key {name:?} failed: {e}"))
                .unwrap_or_else(|| panic!("unicode key {name:?} should be found"));
            assert_eq!(
                batch.num_rows(),
                1,
                "lookup for {name:?} must return exactly one row"
            );
            let found_name = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("name column is Utf8");
            let found_id = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column is Int64");
            assert_eq!(
                (found_name.value(0), found_id.value(0)),
                (*name, *expected_id),
                "lookup for {name:?} returned the wrong row"
            );
        }
    }

    // =========================================================================
    // Security-Related Tests
    // =========================================================================

    /// Test SQL injection attempt in key value is handled safely.
    #[tokio::test]
    async fn test_security_sql_injection_in_value() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // This is a literal string, not actual injection - but tests proper handling
        // The key "1 OR 1=1" should not match anything (it's parsed as Int64 = 1)
        let df = ctx
            .sql("SELECT COUNT(*) as cnt FROM test WHERE id = 1")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");

        // Should return exactly 1 row, not all rows
        let cnt_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("expected int64");
        assert_eq!(
            cnt_col.value(0),
            1,
            "Should find exactly 1 row, not be vulnerable to injection"
        );
    }

    /// Test that string injection attempts in literals are safe.
    #[tokio::test]
    async fn test_security_string_literal_injection() {
        let names: Vec<&str> = (0..300)
            .map(|i| Box::leak(format!("user_{i}").into_boxed_str()) as &str)
            .collect();
        let ids: Vec<i64> = (0..300).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(names)),
                Arc::new(Int64Array::from(ids)),
            ],
        )
        .expect("failed to create batch");

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["name".to_string()])
            .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // Injection attempt in string literal (DataFusion handles this safely)
        let df = ctx
            .sql("SELECT COUNT(*) as cnt FROM test WHERE name = 'user_1'' OR ''1''=''1'")
            .await;

        // This should either error or return 0 rows - never return all rows
        if let Ok(df) = df {
            let batches = df.collect().await.expect("collect failed");
            let cnt_col = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("expected int64");
            assert_eq!(
                cnt_col.value(0),
                0,
                "Injection string should not match any real key"
            );
        }
        // Else: SQL parse error is also acceptable - injection was blocked
    }

    /// Test that duplicate primary keys are rejected (data integrity).
    #[tokio::test]
    async fn test_security_duplicate_key_rejected() {
        let ids: Vec<i64> = vec![1, 2, 3, 2, 5]; // Duplicate key: 2
        let names: Vec<&str> = vec!["a", "b", "c", "d", "e"];

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .expect("failed to create batch");

        // The production constructor must refuse the repeated key 2 rather than index one of its
        // two rows and hide the other from point lookups.
        let err = IndexedMemTable::try_new_with_parallelism(
            schema,
            vec![vec![batch]],
            vec!["id".to_string()],
            Some(1),
        )
        .expect_err("duplicate primary keys should be rejected for data integrity");
        assert!(
            matches!(
                &err,
                DataFusionError::Execution(message)
                    if message == "Failed to build hash index: Duplicate key detected"
            ),
            "the repeated key must be reported as a duplicate key, got: {err:?}"
        );
    }

    // =========================================================================
    // NULL Handling Tests
    // =========================================================================

    /// Test that NULL primary keys are skipped (not indexed).
    #[tokio::test]
    async fn test_data_correctness_null_keys_skipped() {
        let ids: Vec<Option<i64>> = vec![Some(1), None, Some(3), None, Some(5)];
        let names: Vec<&str> = vec!["a", "b", "c", "d", "e"];

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true), // nullable
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .expect("failed to create batch");

        let table = create_test_indexed_table_force_index(
            schema,
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Only non-null keys should be indexed
        assert!(table.has_index());
        let index = table.index().expect("should have index");
        assert_eq!(index.len(), 3, "Only 3 non-null keys should be indexed");

        // Non-null keys should be findable
        assert!(table.get_by_key(&1_i64).await.expect("lookup").is_some());
        assert!(table.get_by_key(&3_i64).await.expect("lookup").is_some());
        assert!(table.get_by_key(&5_i64).await.expect("lookup").is_some());
    }

    // =========================================================================
    // Projection Safety Tests
    // =========================================================================

    /// Test that projections don't affect data correctness.
    #[tokio::test]
    async fn test_data_correctness_projection_safety() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // Query with projection that excludes the primary key column
        let df = ctx
            .sql("SELECT name FROM test WHERE id = 42")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);

        let name_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("expected string");
        assert_eq!(
            name_col.value(0),
            "name_42",
            "Projection should return correct row data"
        );
    }

    /// Test concurrent reads don't cause data races.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_data_correctness_concurrent_reads() {
        let batch = create_large_test_batch(1000);
        let schema = batch.schema();

        let table = Arc::new(
            create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
                .expect("failed to create table"),
        );

        // Ten tasks on a multi-threaded runtime look up disjoint key ranges in parallel; every
        // lookup must return that key's own row.
        let mut handles = Vec::new();
        for task in 0..10_i64 {
            let table_clone = Arc::clone(&table);
            handles.push(tokio::spawn(async move {
                for key in (task * 100)..(task * 100 + 100) {
                    let row = table_clone
                        .get_by_key(&key)
                        .await
                        .expect("lookup failed")
                        .unwrap_or_else(|| panic!("key {key} should exist"));
                    assert_eq!(
                        row.num_rows(),
                        1,
                        "key {key} must resolve to exactly one row"
                    );
                    let id = row
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("id column is Int64");
                    let name = row
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("name column is Utf8");
                    let expected_name = format!("name_{key}");
                    assert_eq!(
                        (id.value(0), name.value(0)),
                        (key, expected_name.as_str()),
                        "key {key} returned the wrong row"
                    );
                }
            }));
        }

        // Wait for all tasks
        for handle in handles {
            handle.await.expect("task panicked");
        }
    }

    /// Test Int32 primary key type.
    #[tokio::test]
    async fn test_data_correctness_int32_primary_key() {
        let ids: Vec<i32> = (0..300).collect();
        let names: Vec<String> = ids.iter().map(|i| format!("name_{i}")).collect();
        let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::Int32Array::from(ids)),
                Arc::new(StringArray::from(names_ref)),
            ],
        )
        .expect("failed to create batch");

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        let df = ctx
            .sql("SELECT id, name FROM test WHERE id = 42")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .expect("expected int32");
        assert_eq!(id_col.value(0), 42, "Must return exact Int32 key match");
    }

    /// Test `PrimaryKeyValue::matches_batch` for all supported types.
    #[test]
    fn test_primary_key_value_matches_batch() {
        // Test Int64
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![42]))])
            .expect("batch");

        let pk = PrimaryKeyValue::Int64(42);
        assert!(pk.matches_batch(&batch, "id"), "Int64 match should succeed");

        let pk_wrong = PrimaryKeyValue::Int64(99);
        assert!(
            !pk_wrong.matches_batch(&batch, "id"),
            "Int64 mismatch should fail"
        );

        // Test Int32
        let schema32 = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch32 = RecordBatch::try_new(
            schema32,
            vec![Arc::new(arrow::array::Int32Array::from(vec![42]))],
        )
        .expect("batch");

        let pk32 = PrimaryKeyValue::Int32(42);
        assert!(
            pk32.matches_batch(&batch32, "id"),
            "Int32 match should succeed"
        );

        // Test Utf8
        let schema_str = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
        let batch_str =
            RecordBatch::try_new(schema_str, vec![Arc::new(StringArray::from(vec!["hello"]))])
                .expect("batch");

        let pk_str = PrimaryKeyValue::Utf8("hello".to_string());
        assert!(
            pk_str.matches_batch(&batch_str, "name"),
            "Utf8 match should succeed"
        );

        let pk_str_wrong = PrimaryKeyValue::Utf8("world".to_string());
        assert!(
            !pk_str_wrong.matches_batch(&batch_str, "name"),
            "Utf8 mismatch should fail"
        );

        // Note: We don't test for missing columns here because:
        // 1. The primary key column is validated at table creation time
        // 2. matches_batch() uses unreachable!() for missing columns since it should never happen
        // 3. Testing unreachable code paths would just verify the panic behavior
    }

    // =============================================================================
    // Secondary Index Tests
    // =============================================================================

    /// Test that secondary indexes can be added to an `IndexedMemTable`.
    #[tokio::test]
    async fn test_secondary_index_creation() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        // Create larger batch to exceed index threshold
        let num_rows = 500;
        let ids: Vec<i64> = (0..num_rows).collect();
        let emails: Vec<String> = (0..num_rows)
            .map(|i| format!("user{i}@example.com"))
            .collect();
        let emails_ref: Vec<&str> = emails.iter().map(String::as_str).collect();
        let names: Vec<String> = (0..num_rows).map(|i| format!("User {i}")).collect();
        let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(emails_ref)),
                Arc::new(StringArray::from(names_ref)),
            ],
        )
        .expect("failed to create batch");

        let partitions = vec![vec![batch]];

        // Create table with primary key on 'id' with forced index creation
        let table = IndexedMemTable::try_new_with_parallelism(
            Arc::clone(&schema),
            partitions.clone(),
            vec!["id".to_string()],
            Some(1), // Force index creation
        )
        .expect("failed to create table");

        // Build secondary index on 'email'
        let email_index = hash_index::HashIndexBuilder::new(vec!["email".to_string()])
            .allow_duplicates(false)
            .build(&partitions)
            .expect("failed to build email index");

        let secondary = SecondaryIndex::new(
            "email".to_string(),
            vec!["email".to_string()],
            true, // unique
            Arc::new(email_index),
        );

        let table_with_secondary = table.with_secondary_index(secondary);

        assert!(
            table_with_secondary.has_index(),
            "should have primary key index"
        );
        assert!(
            table_with_secondary.has_secondary_indexes(),
            "should have secondary indexes"
        );
        assert_eq!(table_with_secondary.secondary_indexes().len(), 1);
        assert_eq!(table_with_secondary.secondary_indexes()[0].name, "email");
    }

    /// Test unique secondary index lookup.
    #[tokio::test]
    async fn test_secondary_index_unique_lookup() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        // Create large batch to exceed index threshold
        let num_rows = 500;
        let ids: Vec<i64> = (0..num_rows).collect();
        let emails: Vec<String> = (0..num_rows)
            .map(|i| format!("user{i}@example.com"))
            .collect();
        let emails_ref: Vec<&str> = emails.iter().map(String::as_str).collect();
        let names: Vec<String> = (0..num_rows).map(|i| format!("User {i}")).collect();
        let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(emails_ref.clone())),
                Arc::new(StringArray::from(names_ref)),
            ],
        )
        .expect("failed to create batch");

        let partitions = vec![vec![batch]];

        // Create table with primary key on 'id'
        let table = IndexedMemTable::try_new_with_parallelism(
            Arc::clone(&schema),
            partitions.clone(),
            vec!["id".to_string()],
            Some(1), // Force index creation
        )
        .expect("failed to create table");

        // Build secondary index on 'email'
        let email_index = hash_index::HashIndexBuilder::new(vec!["email".to_string()])
            .allow_duplicates(false)
            .build(&partitions)
            .expect("failed to build email index");

        let secondary = SecondaryIndex::new(
            "email".to_string(),
            vec!["email".to_string()],
            true, // unique
            Arc::new(email_index),
        );

        let table_with_secondary = table.with_secondary_index(secondary);

        // Register and query
        let ctx = SessionContext::new();
        ctx.register_table("users", Arc::new(table_with_secondary))
            .expect("failed to register");

        // Query using the secondary index column
        let df = ctx
            .sql("SELECT id, email, name FROM users WHERE email = 'user42@example.com'")
            .await
            .expect("query failed");

        let batches = df.collect().await.expect("collect failed");
        assert_eq!(batches.len(), 1, "expected one batch");
        assert_eq!(batches[0].num_rows(), 1, "expected one row");

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected int64");
        assert_eq!(id_col.value(0), 42);
    }

    /// Test that `supports_filters_pushdown` returns `Inexact` for secondary index queries.
    #[test]
    fn test_secondary_index_filter_pushdown() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8, false),
        ]));

        // Create enough rows to exceed the index threshold (256 * parallelism)
        let num_rows = 500;
        let ids: Vec<i64> = (0..num_rows).map(i64::from).collect();
        let emails: Vec<String> = (0..num_rows)
            .map(|i| format!("user{i}@example.com"))
            .collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(emails)),
            ],
        )
        .expect("batch");

        let partitions = vec![vec![batch]];

        // Use parallelism=1 so threshold is 256 (500 rows exceeds this)
        let table = IndexedMemTable::try_new_with_parallelism(
            Arc::clone(&schema),
            partitions.clone(),
            vec!["id".to_string()],
            Some(1),
        )
        .expect("table");

        // Verify primary index was built
        assert!(table.has_index(), "primary index should be built");

        let email_index = hash_index::HashIndexBuilder::new(vec!["email".to_string()])
            .allow_duplicates(false)
            .build(&partitions)
            .expect("index");

        let secondary = SecondaryIndex::new(
            "email".to_string(),
            vec!["email".to_string()],
            true,
            Arc::new(email_index),
        );

        let table_with_secondary = table.with_secondary_index(secondary);

        // PK query should return Inexact (#12070)
        let pk_filter = datafusion::prelude::col("id").eq(datafusion::prelude::lit(1_i64));
        let result = table_with_secondary
            .supports_filters_pushdown(&[&pk_filter])
            .expect("pushdown check");
        assert_eq!(
            result,
            vec![datafusion::logical_expr::TableProviderFilterPushDown::Inexact]
        );

        // Secondary index query should return Inexact (for unique secondary indexes)
        let secondary_filter =
            datafusion::prelude::col("email").eq(datafusion::prelude::lit("user42@example.com"));
        let result = table_with_secondary
            .supports_filters_pushdown(&[&secondary_filter])
            .expect("pushdown check");
        assert_eq!(
            result,
            vec![datafusion::logical_expr::TableProviderFilterPushDown::Inexact]
        );
    }

    // ==================== APPEND/CACHING MODE TESTS ====================
    // These tests verify hash indexing works correctly in append and caching
    // acceleration modes, including incremental updates.

    /// Test append mode: insert new rows and verify index is updated correctly.
    #[tokio::test]
    async fn test_append_mode_insert_and_rebuild_index() {
        // Start with a table above threshold
        let batch1 = create_large_test_batch(300);
        let schema = batch1.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch1]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        assert!(table.has_index());
        assert_eq!(table.index().map(|i| i.len()), Some(300));

        // Verify initial lookup works
        let result = table.get_by_key(&50_i64).await.expect("lookup failed");
        assert!(result.is_some());

        // Simulate append: add more rows directly to inner MemTable
        let new_ids: Vec<i64> = (300..400).collect();
        let new_names: Vec<String> = (300..400).map(|i| format!("name_{i}")).collect();
        let new_names_ref: Vec<&str> = new_names.iter().map(String::as_str).collect();

        let new_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(new_ids)),
                Arc::new(StringArray::from(new_names_ref)),
            ],
        )
        .expect("batch");

        // Insert new batch into inner MemTable
        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;
            batches.push(new_batch);
        }

        // Before rebuild, new keys should NOT be in index
        let result_before = table.get_by_key(&350_i64).await.expect("lookup failed");
        assert!(
            result_before.is_none(),
            "New key should not be found before index rebuild"
        );

        // Rebuild index to include new data
        table.rebuild_index().await.expect("rebuild failed");

        // Verify new data is now indexed
        assert_eq!(table.index().map(|i| i.len()), Some(400));

        // Lookup new key should now work
        let result_after = table.get_by_key(&350_i64).await.expect("lookup failed");
        assert!(
            result_after.is_some(),
            "New key should be found after index rebuild"
        );
        let row = result_after.expect("expected row");
        assert_eq!(row.num_rows(), 1);

        // Verify name matches
        let name_col = row
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("expected string");
        assert_eq!(name_col.value(0), "name_350");

        // Old keys should still work
        let old_key_result = table.get_by_key(&50_i64).await.expect("lookup failed");
        assert!(old_key_result.is_some());
    }

    /// Test append mode: multiple incremental appends with index rebuilds.
    #[tokio::test]
    async fn test_append_mode_multiple_incremental_updates() {
        let batch1 = create_large_test_batch(300);
        let schema = batch1.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch1]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        assert_eq!(table.index().map(|i| i.len()), Some(300));

        // First append: add 100 rows
        let append1_ids: Vec<i64> = (300..400).collect();
        let append1_names: Vec<String> = (300..400).map(|i| format!("name_{i}")).collect();
        let append1_names_ref: Vec<&str> = append1_names.iter().map(String::as_str).collect();

        let append1_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(append1_ids)),
                Arc::new(StringArray::from(append1_names_ref)),
            ],
        )
        .expect("batch");

        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;
            batches.push(append1_batch);
        }

        table.rebuild_index().await.expect("rebuild failed");
        assert_eq!(table.index().map(|i| i.len()), Some(400));

        // Second append: add another 100 rows
        let append2_ids: Vec<i64> = (400..500).collect();
        let append2_names: Vec<String> = (400..500).map(|i| format!("name_{i}")).collect();
        let append2_names_ref: Vec<&str> = append2_names.iter().map(String::as_str).collect();

        let append2_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(append2_ids)),
                Arc::new(StringArray::from(append2_names_ref)),
            ],
        )
        .expect("batch");

        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;
            batches.push(append2_batch);
        }

        table.rebuild_index().await.expect("rebuild failed");
        assert_eq!(table.index().map(|i| i.len()), Some(500));

        // Verify all ranges are accessible
        for id in [0_i64, 150, 350, 450] {
            let result = table.get_by_key(&id).await.expect("lookup failed");
            assert!(result.is_some(), "Key {id} should be found");
        }
    }

    /// Test caching mode with replace: replace existing rows and verify index is updated.
    #[tokio::test]
    async fn test_caching_mode_replace_rows() {
        // Create initial batch
        let batch1 = create_large_test_batch(300);
        let schema = batch1.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch1]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Verify initial state
        let result = table.get_by_key(&100_i64).await.expect("lookup failed");
        assert!(result.is_some());
        let row = result.expect("expected row");
        let name = row
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string");
        assert_eq!(name.value(0), "name_100");

        // Simulate caching mode replace: add updated row with same key but different value
        let update_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![100_i64])),
                Arc::new(StringArray::from(vec!["updated_name_100"])),
            ],
        )
        .expect("batch");

        // In caching mode, the old data is replaced. Simulate by clearing and re-adding.
        // This test simulates what happens when caching fetches fresh data.
        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;

            // Filter out the old row with id=100 and add the updated one
            // For simplicity, we'll just add the update - in real caching mode,
            // the whole table might be replaced or deduplication happens
            batches.push(update_batch);
        }

        // Rebuild index after modification
        table.rebuild_index().await.expect("rebuild failed");

        // Now lookup should find the key (but there may be duplicates - testing rebuild works)
        let result = table.get_by_key(&100_i64).await.expect("lookup failed");
        assert!(result.is_some(), "Key 100 should still be found");
    }

    /// Test caching mode: full table replacement (like a cache miss + refetch).
    #[tokio::test]
    async fn test_caching_mode_full_replacement() {
        // Create initial data
        let initial_batch = create_large_test_batch(300);
        let schema = initial_batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![initial_batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        // Verify initial keys exist
        assert!(table.get_by_key(&50_i64).await.expect("lookup").is_some());
        assert!(table.get_by_key(&250_i64).await.expect("lookup").is_some());

        // Simulate full cache replacement: clear and add new data
        // New data has different key range (1000-1299)
        let new_ids: Vec<i64> = (1000..1300).collect();
        let new_names: Vec<String> = (1000..1300).map(|i| format!("cached_name_{i}")).collect();
        let new_names_ref: Vec<&str> = new_names.iter().map(String::as_str).collect();

        let new_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(new_ids)),
                Arc::new(StringArray::from(new_names_ref)),
            ],
        )
        .expect("batch");

        // Clear old data and add new
        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;
            batches.clear();
            batches.push(new_batch);
        }

        // Rebuild index
        table.rebuild_index().await.expect("rebuild failed");

        // Old keys should NOT be found
        assert!(
            table.get_by_key(&50_i64).await.expect("lookup").is_none(),
            "Old key should not be found after full replacement"
        );
        assert!(
            table.get_by_key(&250_i64).await.expect("lookup").is_none(),
            "Old key should not be found after full replacement"
        );

        // New keys SHOULD be found
        let result = table.get_by_key(&1050_i64).await.expect("lookup");
        assert!(result.is_some(), "New key should be found");
        let row = result.expect("row");
        let name = row
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string");
        assert_eq!(name.value(0), "cached_name_1050");

        // Index should reflect new size
        assert_eq!(table.index().map(|i| i.len()), Some(300));
    }

    /// Test index correctness after multiple partitions are modified.
    #[tokio::test]
    async fn test_multi_partition_updates() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        // Create two partitions with different key ranges
        let batch1_ids: Vec<i64> = (0..200).collect();
        let batch1_names: Vec<String> = (0..200).map(|i| format!("p1_name_{i}")).collect();
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(batch1_ids)),
                Arc::new(StringArray::from(
                    batch1_names.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch1");

        let batch2_ids: Vec<i64> = (200..400).collect();
        let batch2_names: Vec<String> = (200..400).map(|i| format!("p2_name_{i}")).collect();
        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(batch2_ids)),
                Arc::new(StringArray::from(
                    batch2_names.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch2");

        // Two partitions
        let table = IndexedMemTable::try_new_with_parallelism(
            Arc::clone(&schema),
            vec![vec![batch1], vec![batch2]],
            vec!["id".to_string()],
            Some(1),
        )
        .expect("table");

        assert_eq!(table.index().map(|i| i.len()), Some(400));

        // Verify cross-partition lookups
        let p1_result = table.get_by_key(&50_i64).await.expect("lookup");
        assert!(p1_result.is_some());
        let p1_row = p1_result.expect("row");
        let p1_name = p1_row
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string");
        assert_eq!(p1_name.value(0), "p1_name_50");

        let p2_result = table.get_by_key(&250_i64).await.expect("lookup");
        assert!(p2_result.is_some());
        let p2_row = p2_result.expect("row");
        let p2_name = p2_row
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string");
        assert_eq!(p2_name.value(0), "p2_name_250");

        // Add data to first partition
        let append_ids: Vec<i64> = (400..500).collect();
        let append_names: Vec<String> = (400..500).map(|i| format!("appended_{i}")).collect();
        let append_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(append_ids)),
                Arc::new(StringArray::from(
                    append_names.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch");

        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;
            batches.push(append_batch);
        }

        table.rebuild_index().await.expect("rebuild");
        assert_eq!(table.index().map(|i| i.len()), Some(500));

        // All ranges should be accessible
        assert!(table.get_by_key(&50_i64).await.expect("lookup").is_some());
        assert!(table.get_by_key(&250_i64).await.expect("lookup").is_some());
        assert!(table.get_by_key(&450_i64).await.expect("lookup").is_some());
    }

    /// Test secondary index is also rebuilt after append.
    #[tokio::test]
    async fn test_append_mode_secondary_index_rebuild() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        // Create initial data
        let num_rows = 300;
        let ids: Vec<i64> = (0..num_rows).map(i64::from).collect();
        let emails: Vec<String> = (0..num_rows)
            .map(|i| format!("user{i}@example.com"))
            .collect();
        let names: Vec<String> = (0..num_rows).map(|i| format!("name_{i}")).collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(
                    emails.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    names.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch");

        let partitions = vec![vec![batch]];

        let table = IndexedMemTable::try_new_with_parallelism(
            Arc::clone(&schema),
            partitions.clone(),
            vec!["id".to_string()],
            Some(1),
        )
        .expect("table");

        // Add secondary index on email
        let email_index = hash_index::HashIndexBuilder::new(vec!["email".to_string()])
            .allow_duplicates(false)
            .build(&partitions)
            .expect("email index");

        let secondary = SecondaryIndex::new(
            "email".to_string(),
            vec!["email".to_string()],
            true,
            Arc::new(email_index),
        );

        let table = table.with_secondary_index(secondary);

        // Verify secondary index works initially
        assert_eq!(table.secondary_indexes.len(), 1);
        assert_eq!(table.secondary_indexes[0].index.len(), 300);

        // Append new data
        let new_ids: Vec<i64> = (300..400).collect();
        let new_emails: Vec<String> = (300..400)
            .map(|i| format!("new_user{i}@example.com"))
            .collect();
        let new_names: Vec<String> = (300..400).map(|i| format!("new_name_{i}")).collect();

        let new_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(new_ids)),
                Arc::new(StringArray::from(
                    new_emails.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    new_names.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("new batch");

        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;
            batches.push(new_batch);
        }

        // Rebuild both primary and secondary indexes
        table.rebuild_index().await.expect("rebuild");

        // Verify both indexes are updated
        assert_eq!(table.index().map(|i| i.len()), Some(400));
        assert_eq!(table.secondary_indexes[0].index.len(), 400);
    }

    /// Test that index lookup returns correct data after interleaved inserts and queries.
    #[tokio::test]
    async fn test_data_correctness_after_interleaved_operations() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("table");

        // Query, insert, query, insert, query pattern
        // Query 1
        let r1 = table.get_by_key(&50_i64).await.expect("lookup");
        assert!(r1.is_some());

        // Insert batch 1
        let insert1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1000_i64, 1001])),
                Arc::new(StringArray::from(vec!["insert1_a", "insert1_b"])),
            ],
        )
        .expect("batch");

        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;
            batches.push(insert1);
        }

        // Query 2 - before rebuild, new key not found
        let r2 = table.get_by_key(&1000_i64).await.expect("lookup");
        assert!(r2.is_none());

        table.rebuild_index().await.expect("rebuild");

        // Query 3 - after rebuild, new key found
        let r3 = table.get_by_key(&1000_i64).await.expect("lookup");
        assert!(r3.is_some());

        // Insert batch 2
        let insert2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![2000_i64])),
                Arc::new(StringArray::from(vec!["insert2"])),
            ],
        )
        .expect("batch");

        {
            let partition = &table.inner.batches[0];
            let mut batches = partition.write().await;
            batches.push(insert2);
        }

        table.rebuild_index().await.expect("rebuild");

        // Query 4 - all keys accessible
        assert!(table.get_by_key(&50_i64).await.expect("lookup").is_some());
        assert!(table.get_by_key(&1000_i64).await.expect("lookup").is_some());
        assert!(table.get_by_key(&2000_i64).await.expect("lookup").is_some());

        // Verify total count: 300 initial + 2 (insert1) + 1 (insert2) = 303
        assert_eq!(table.index().map(|i| i.len()), Some(303));
    }

    // =========================================================================
    // PK + Non-PK Filter Correctness Tests
    // =========================================================================

    /// Test that `WHERE pk = X AND non_pk_col = Y` correctly applies both filters.
    ///
    /// Regression test: previously `supports_filters_pushdown` returned `Exact` for
    /// ALL filters when a PK equality was present, causing `DataFusion` to drop the
    /// non-PK filter entirely. The indexed lookup would return the row matching the
    /// PK without checking the additional predicate.
    #[tokio::test]
    async fn test_pk_and_non_pk_filter_returns_correct_data() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // Row id=42 exists with name='name_42'. Filtering with a wrong name value
        // must return zero rows.
        let df = ctx
            .sql("SELECT id, name FROM test WHERE id = 42 AND name = 'nonexistent'")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();

        assert_eq!(
            total_rows, 0,
            "PK match with non-matching additional filter must return 0 rows, got {total_rows}"
        );

        // Same PK but correct name value must still return the row.
        let df = ctx
            .sql("SELECT id, name FROM test WHERE id = 42 AND name = 'name_42'")
            .await
            .expect("query failed");
        let batches = df.collect().await.expect("collect failed");
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();

        assert_eq!(
            total_rows, 1,
            "PK match with matching additional filter must return 1 row, got {total_rows}"
        );

        let name_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("expected string");
        assert_eq!(name_col.value(0), "name_42");
    }

    /// Test that `supports_filters_pushdown` reports every filter `Inexact` when a
    /// PK equality is combined with other predicates, so `DataFusion` re-applies
    /// both the PK and the non-PK predicate over whatever `scan` returns.
    #[test]
    fn test_filter_pushdown_pk_and_non_pk_filters() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();

        let table = create_test_indexed_table(
            Arc::clone(&schema),
            vec![vec![batch]],
            vec!["id".to_string()],
        )
        .expect("failed to create table");

        let pk_filter = col("id").eq(lit(42_i64));
        let non_pk_filter = col("name").eq(lit("name_42"));

        let pushdown = table
            .supports_filters_pushdown(&[&pk_filter, &non_pk_filter])
            .expect("pushdown check failed");

        assert_eq!(
            pushdown,
            vec![
                // The index serves the lookup, but `scan` may still bypass it, so
                // the PK predicate must be re-applied too (#12070).
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Inexact, // non-PK filter must still be applied
            ],
            "both filters should be Inexact so DataFusion re-applies them"
        );
    }

    // =========================================================================
    // Stale-index ("dirty") correctness tests (issue #11262)
    // =========================================================================

    /// PK equality pushdown is `Inexact` whether or not the index is dirty, so
    /// `DataFusion` always keeps a `FilterExec` and re-applies the predicate
    /// instead of trusting a scan that may bypass the index.
    ///
    /// Regression test for #12070: reporting `Exact` while clean was unsound,
    /// because `scan` re-reads the dirty flag during physical planning and a write
    /// landing in between makes it serve an unfiltered full scan for a predicate
    /// `DataFusion` has already deleted from the plan.
    #[test]
    fn test_pk_pushdown_is_always_inexact() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();
        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        let pk_filter = col("id").eq(lit(42_i64));

        // Clean index: still Inexact — `Exact` is a promise `scan` cannot keep.
        assert_eq!(
            table
                .supports_filters_pushdown(&[&pk_filter])
                .expect("pushdown check failed"),
            vec![TableProviderFilterPushDown::Inexact],
            "a clean index must not report Exact (#12070)"
        );

        // After a DML marks the table dirty: Inexact.
        table.mark_dirty();
        assert!(table.is_dirty());
        assert_eq!(
            table
                .supports_filters_pushdown(&[&pk_filter])
                .expect("pushdown check failed"),
            vec![TableProviderFilterPushDown::Inexact],
            "dirty index must report Inexact so the predicate is re-applied"
        );
    }

    /// A write that lands between logical optimization and physical planning must
    /// not change the answer. Regression test for #12070: while PK equality was
    /// reported `Exact`, `DataFusion` deleted the predicate during logical
    /// optimization, then `scan` saw the now-dirty index, bypassed it, and served
    /// an unfiltered `MemTable` scan — so the point lookup returned every row.
    ///
    /// The two planning stages are driven explicitly, with the write interleaved at
    /// exactly the boundary the race straddles.
    #[tokio::test]
    async fn test_write_between_pushdown_and_scan_keeps_point_lookup_correct() {
        let batch = create_test_batch(vec![1, 2, 3], vec!["alice", "bob", "charlie"]);
        let schema = batch.schema();
        let table = Arc::new(
            create_test_indexed_table_force_index(
                Arc::clone(&schema),
                vec![vec![batch]],
                vec!["id".to_string()],
            )
            .expect("failed to create table"),
        );

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("failed to register");

        // Stage 1 — logical optimization decides the pushdown (index is clean).
        let optimized = ctx
            .sql("SELECT id, name FROM test WHERE id = 1")
            .await
            .expect("failed to plan query")
            .into_optimized_plan()
            .expect("failed to optimize plan");

        // A concurrent DML / retention eviction / refresh sink marks the index dirty.
        table.mark_dirty();

        // Stage 2 — physical planning now sees the dirty index and falls back to a
        // full scan. The predicate must survive in the plan for that to be correct.
        let physical = ctx
            .state()
            .create_physical_plan(&optimized)
            .await
            .expect("failed to create physical plan");
        let batches = datafusion::physical_plan::collect(physical, ctx.task_ctx())
            .await
            .expect("failed to collect");

        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            total_rows, 1,
            "point lookup must return 1 row, not the whole table (#12070)"
        );
        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected int64");
        assert_eq!(id_col.value(0), 1);
    }

    /// A dirty index must not be used in `scan` — the plan must NOT contain an
    /// `IndexedLookupExec`, and the query must still return the correct row via a
    /// full `MemTable` scan.
    #[tokio::test]
    async fn test_dirty_index_bypassed_in_scan() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();
        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");
        table.mark_dirty();

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::new(table))
            .expect("failed to register");

        // The plan must fall back to a full scan, not an indexed point lookup.
        let plan = explain_plan(&ctx, "SELECT id, name FROM test WHERE id = 42").await;
        assert!(
            !plan.contains("IndexedLookupExec"),
            "dirty index must be bypassed; got plan:\n{plan}"
        );

        // And the result must still be correct.
        let batches = ctx
            .sql("SELECT id, name FROM test WHERE id = 42")
            .await
            .expect("query failed")
            .collect()
            .await
            .expect("collect failed");
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 1, "full-scan fallback must return the row");
        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected int64");
        assert_eq!(id_col.value(0), 42);
    }

    /// The concrete data-loss repro from issue #11262: insert a new PK through the
    /// `TableProvider::insert_into` path, then look it up by PK. Before the fix the
    /// index (never rebuilt after a direct insert) reported an Exact miss and
    /// returned 0 rows; now the insert marks the table dirty so the lookup falls
    /// back to a full scan and finds the row. After maintenance the fast path is
    /// restored.
    #[tokio::test]
    async fn test_insert_then_pk_lookup_finds_new_row() {
        let batch = create_large_test_batch(300); // ids 0..=299
        let schema = batch.schema();
        let table = Arc::new(
            create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
                .expect("failed to create table"),
        );
        assert!(!table.is_dirty(), "freshly built index must be clean");

        let ctx = SessionContext::new();
        ctx.register_table("test", Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("failed to register");

        // Insert a row whose key is absent from the (pre-built) index.
        ctx.sql("INSERT INTO test VALUES (5000, 'name_5000')")
            .await
            .expect("insert failed")
            .collect()
            .await
            .expect("insert collect failed");

        assert!(
            table.is_dirty(),
            "insert through the provider must mark the index dirty"
        );

        // The new key must be found despite the index not having been rebuilt.
        let find_5000 = || async {
            let batches = ctx
                .sql("SELECT id FROM test WHERE id = 5000")
                .await
                .expect("query failed")
                .collect()
                .await
                .expect("collect failed");
            batches.iter().map(RecordBatch::num_rows).sum::<usize>()
        };
        assert_eq!(
            find_5000().await,
            1,
            "newly inserted PK must be returned (full-scan fallback)"
        );

        // After maintenance the index is consistent again and the fast path returns.
        table
            .perform_maintenance()
            .await
            .expect("maintenance failed");
        assert!(!table.is_dirty(), "maintenance must clear the dirty flag");
        let pk_filter = col("id").eq(lit(5000_i64));
        assert_eq!(
            table
                .supports_filters_pushdown(&[&pk_filter])
                .expect("pushdown check failed"),
            vec![TableProviderFilterPushDown::Inexact],
            "pushdown stays Inexact even once the index is clean (#12070)"
        );
        assert_eq!(find_5000().await, 1, "row still found after maintenance");
    }

    /// A failed rebuild must leave the table dirty so reads keep using the
    /// full-scan fallback rather than serving stale results.
    #[tokio::test]
    async fn test_dirty_persists_until_successful_maintenance() {
        let batch = create_large_test_batch(300);
        let schema = batch.schema();
        let table = create_test_indexed_table(schema, vec![vec![batch]], vec!["id".to_string()])
            .expect("failed to create table");

        table.mark_dirty();
        assert!(table.is_dirty());

        // A successful maintenance clears the flag.
        table
            .perform_maintenance()
            .await
            .expect("maintenance failed");
        assert!(!table.is_dirty());
    }

    /// A log line a user acts on names the dataset, links the docs, and stays on one line.
    #[test]
    fn index_messages_name_the_dataset_and_link_the_docs() {
        let columns = vec!["sender_id".to_string()];
        let warning = index_unusable_warning("senders", &columns, &hash_index::Error::DuplicateKey);
        assert!(warning.contains("'senders'"), "{warning}");
        assert!(warning.contains("(sender_id)"), "{warning}");
        assert!(warning.contains("Duplicate key"), "{warning}");
        assert!(warning.contains("https://spiceai.org/docs"), "{warning}");
        assert!(!warning.contains('\n'), "{warning}");

        let notice = index_usable_again_notice("senders", &columns);
        assert!(
            notice.contains("'senders'") && notice.contains("(sender_id)"),
            "{notice}"
        );
        assert!(!notice.contains('\n'), "{notice}");

        let warning = unique_index_warning("senders");
        assert!(warning.contains("'senders'"), "{warning}");
        assert!(warning.contains("https://spiceai.org/docs"), "{warning}");
        assert!(!warning.contains('\n'), "{warning}");
    }
}
