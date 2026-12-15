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

//! Metastore backend abstraction for Cayenne catalog storage.
//!
//! This module provides a trait-based abstraction over the database that stores
//! Cayenne metadata. `sqlite::SqliteMetastore` implements it.

pub(crate) mod actions;
pub mod object_native;
pub mod snapshot;
pub mod sqlite;
pub(crate) mod state_reader;

/// The folder of a table's directory the object-native metastore stores the
/// table's blobs in (schema, statistics, NDV sketches, PK index, cold files'
/// statistics and bloom filters), each under a name unique to its upload.
pub(crate) const BLOB_DIR: &str = "blobs";

use std::collections::HashSet;
use std::fmt::Display;

use super::catalog::{CatalogError, CatalogResult};
use async_trait::async_trait;

/// The Cayenne metastore schema version stamped into the backing database's
/// `user_version` header by [`Metastore::init_schema`] on every open.
///
/// Bump this whenever a schema change makes a catalog written by the new code
/// **unsafe to open with an older binary** — i.e. the older binary would return
/// silently wrong results rather than fail cleanly.
///
/// Version history:
/// - `1` — metadata-only upsert publish (#11260): upsert commits stop writing
///   per-key `cayenne_insert_record` rows and instead stamp `reinsert_sequence`
///   on key-based delete files. A pre-#11260 binary reads an empty insert-record
///   table for post-upgrade upserts and silently filters out the current version
///   of every upserted row. The gate below turns that latent silent-row-loss into
///   a loud [`CatalogError::IncompatibleSchemaVersion`] on any future downgrade to
///   a build whose max supported version is lower than the stamped one (#11291).
pub const CAYENNE_METASTORE_SCHEMA_VERSION: i64 = 1;

/// Guard against opening a metastore that was written by a **newer** Spice build
/// than this one supports.
///
/// `stored_version` is the `user_version` header read from the catalog before any
/// migration runs. A stored version greater than [`CAYENNE_METASTORE_SCHEMA_VERSION`]
/// means the catalog carries a schema this build does not understand; continuing
/// would risk silently wrong results (see the version history above), so we refuse
/// to open it with a loud error instead. A stored version less than or equal to the
/// current one is a legacy or same-version catalog and is safe to migrate forward
/// (each backend re-stamps `user_version` to the current value after migrating).
///
/// A stamp of `0` — a fresh database, or any catalog written before this gate
/// existed — is always accepted.
///
/// # Errors
///
/// Returns [`CatalogError::IncompatibleSchemaVersion`] if `stored_version` is
/// greater than [`CAYENNE_METASTORE_SCHEMA_VERSION`].
pub fn ensure_supported_schema_version(stored_version: i64) -> CatalogResult<()> {
    if stored_version > CAYENNE_METASTORE_SCHEMA_VERSION {
        return Err(CatalogError::IncompatibleSchemaVersion {
            found: stored_version,
            supported: CAYENNE_METASTORE_SCHEMA_VERSION,
        });
    }
    Ok(())
}

/// How a metadata table stores its `table_id` column.
///
/// A `TEXT` bind against a `BLOB` column is not an error in `SQLite` — the
/// comparison simply never matches — so a filter that guesses wrong reads zero
/// rows and reports nothing. Every consumer that binds a `table_id` reads this
/// off the [`ExpectedTable`] it is already holding, so a new table cannot be
/// added without deciding which encoding it uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableIdEncoding {
    /// The 36-character hyphenated UUID, bound as `MetastoreValue::Text`.
    Text,
    /// The 16 raw UUID bytes of [`table_id_to_key_bytes`], bound as
    /// `MetastoreValue::Blob`.
    ///
    /// Used by the high-write per-key marker tables to cut WAL volume on hot
    /// upsert bursts. The encoding and a foreign key to `cayenne_table` are
    /// mutually exclusive — `SQLite` never equates a `BLOB` child value to a
    /// `TEXT`-affinity parent key — so a table keyed this way is also outside
    /// `cayenne_table`'s `ON DELETE CASCADE` and must be cleared explicitly.
    RawUuidBlob,
}

/// Expected column definitions for a metadata table.
///
/// Used by [`validate_existing_schema`] to compare the actual schema of an existing
/// metadata table against the expected schema. Only column names are checked — types
/// and constraints are not compared because `SQLite` type affinity makes
/// exact type matching unreliable and columns may be added with `ALTER TABLE`.
#[derive(Debug, Clone)]
pub struct ExpectedTable {
    /// The table name (e.g., `"cayenne_table"`).
    pub name: &'static str,
    /// How this table stores `table_id`; see [`TableIdEncoding`].
    pub table_id_encoding: TableIdEncoding,
    /// The ordered list of expected column names.
    pub columns: &'static [&'static str],
}

/// Expected schema definitions for all Cayenne metadata tables.
///
/// These must be kept in sync with the DDL constants in `sqlite.rs`.
/// When the schema changes, update both the DDL constants **and** these definitions.
pub const EXPECTED_TABLES: &[ExpectedTable] = &[
    ExpectedTable {
        name: "cayenne_table",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "table_id",
            "table_name",
            "path",
            "path_is_relative",
            "schema_json",
            "primary_key_json",
            "on_conflict_json",
            "current_snapshot_id",
            "partition_column",
            "vortex_config_json",
            "current_sequence_number",
        ],
    },
    ExpectedTable {
        name: "cayenne_delete_file",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "delete_file_id",
            "table_id",
            "path",
            "path_is_relative",
            "format",
            "delete_count",
            "file_size_bytes",
            "source_data_file_path",
            "sequence_number",
            // Metadata-only publish: per-commit reinsert sequence (added last,
            // matching the DDL column order + the ALTER backfill).
            "reinsert_sequence",
        ],
    },
    ExpectedTable {
        name: "cayenne_partition",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "partition_id",
            "table_id",
            "partition_columns_json",
            "partition_values_json",
            "partition_key",
            "path",
            "path_is_relative",
            "record_count",
            "file_size_bytes",
        ],
    },
    ExpectedTable {
        name: "cayenne_insert_record",
        table_id_encoding: TableIdEncoding::RawUuidBlob,
        // Composite-PK table keyed on (table_id, pk_bytes); the former
        // `insert_record_id` UUID column was never read and is dropped. SQLite
        // declares it `WITHOUT ROWID`.
        //
        // `table_id` stores the 16 raw bytes of the UUID (`BLOB`) rather than
        // the 36-char text — a pure re-encoding to cut WAL write volume on hot
        // upsert bursts (see [`table_id_to_key_bytes`] and the DDL doc in
        // `sqlite.rs`). Only column *names* are validated here, so the
        // text→blob value change does not affect schema validation.
        columns: &["table_id", "pk_bytes", "sequence_number"],
    },
    ExpectedTable {
        // Durable federated write-back marker set (#11838): one row per PK a
        // durable-write-back table has committed to the accelerator but not yet
        // reconciled to the federated source. Same (table_id, pk_bytes) shape as
        // cayenne_insert_record plus first_marked_at (lag metric). Never cleared
        // at checkpoint/overwrite.
        name: "cayenne_pending_write_back",
        table_id_encoding: TableIdEncoding::RawUuidBlob,
        columns: &["table_id", "pk_bytes", "sequence_number", "first_marked_at"],
    },
    ExpectedTable {
        name: "cayenne_snapshot_sequence",
        table_id_encoding: TableIdEncoding::Text,
        columns: &["table_id", "snapshot_id", "sequence_number"],
    },
    ExpectedTable {
        name: "cayenne_table_statistics",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "table_id",
            "statistics_blob",
            "num_rows",
            "ndv_sketches",
            "num_rows_exact",
        ],
    },
    ExpectedTable {
        name: "cayenne_snapshot_file_statistics",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "table_id",
            "snapshot_id",
            "file_path",
            "file_size_bytes",
            "num_rows",
            "statistics_blob",
        ],
    },
    ExpectedTable {
        // Authoritative per-snapshot data-file manifest (manifest snapshot
        // model). Captured in metastore snapshots so a snapshot-bootstrapped
        // node inherits the complete file set. Column order MUST match the DDL
        // in `sqlite.rs` and the export/import column order.
        name: "cayenne_snapshot_file",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "table_id",
            "snapshot_id",
            "file_path",
            "row_count",
            "file_size_bytes",
            "min_sequence",
            "max_sequence",
            "digest",
        ],
    },
    ExpectedTable {
        // Cold-tier object-store manifest. Table-scoped (no snapshot_id),
        // append-only. Carries each cold file's stats blob inline (one row, no
        // join) so listing-time pruning needs no object-store round-trip.
        // Column order MUST match the DDL in `sqlite.rs` and the
        // export/import column order.
        name: "cayenne_cold_tier_file",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "table_id",
            "file_url",
            "row_count",
            "file_size_bytes",
            "min_sequence",
            "max_sequence",
            "statistics_blob",
            "pk_bloom_blob",
        ],
    },
    ExpectedTable {
        name: "cayenne_pk_index",
        table_id_encoding: TableIdEncoding::Text,
        columns: &["table_id", "snapshot_id", "index_blob"],
    },
    ExpectedTable {
        name: "cayenne_index_run",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "table_id",
            "index_key",
            "run_name",
            "row_count",
            "size_bytes",
        ],
    },
    ExpectedTable {
        name: "cayenne_inlined_data",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "inlined_id",
            "table_id",
            "partition_key",
            "data_ipc",
            "record_count",
            "sequence_number",
            "created_at",
        ],
    },
    ExpectedTable {
        name: "cayenne_inlined_delete",
        table_id_encoding: TableIdEncoding::Text,
        columns: &[
            "inlined_id",
            "table_id",
            "delete_ipc",
            "delete_count",
            "sequence_number",
            "created_at",
            // Per-tombstone durable activation flag. A staged inline-conflict
            // upsert writes its tombstone with `published = 0` and the read
            // filter (`load_inlined_deletion_maps`) applies the tombstone ONLY
            // when this is `1`, so a tombstone observed by an inline-cache
            // rebuild before its replacement snapshot publishes cannot hide the
            // old inline row (no transient vanish). The owning snapshot's
            // finalize flips it durably to `1`. MUST stay last so the
            // ALTER TABLE backfill on existing DBs yields the same column order.
            "published",
        ],
    },
];

/// Encode a `table_id` UUID string into the compact key bytes stored in the
/// `cayenne_insert_record.table_id` column.
///
/// `cayenne_insert_record` is a hot, high-volume table: one row per
/// deleted-then-reinserted PK of a CDC burst (20K–55K rows on hot upsert
/// tables), and `table_id` is the leading field of its clustered
/// `WITHOUT ROWID` primary key — physically rewritten on every row even though
/// it is identical across the whole burst. Storing the 16 raw bytes of the
/// UUID instead of its 36-char hyphenated text both narrows each B-tree cell
/// and packs more rows per leaf page, cutting the WAL frames a burst writes by
/// roughly a third.
///
/// This is a **pure re-encoding of an existing constant**: the same value is
/// produced at every write, read, delete, and migration access path, so the
/// `(table_id, pk_bytes)` upsert conflict target and the `WHERE table_id = ?`
/// prefix scan are preserved exactly. The only consumer of the table
/// (`get_insert_records`) reads back `pk_bytes` + `sequence_number` and never
/// the encoded key beyond the `WHERE` filter, so the on-disk encoding is
/// invisible to deletion-visibility ordering.
///
/// The function is **total**: a well-formed UUID (every production `table_id`
/// is minted via `uuid::Uuid::now_v7().to_string()`) yields its 16 raw bytes;
/// any other string falls back to its raw UTF-8 bytes. Because writer and
/// reader call this same function, they always agree on the stored key
/// regardless of which branch is taken — the fallback can never desync the
/// upsert/lookup, it only forgoes the size win for a (non-production) non-UUID
/// id. The hyphenated-text form is never written, so no other code path needs
/// to recognise the legacy encoding except the one-shot `init_schema`
/// migration, which converts existing TEXT rows via this same function.
#[must_use]
pub fn table_id_to_key_bytes(table_id: &str) -> Vec<u8> {
    match uuid::Uuid::parse_str(table_id) {
        Ok(uuid) => uuid.as_bytes().to_vec(),
        Err(_) => table_id.as_bytes().to_vec(),
    }
}

/// The value to bind for a `WHERE table_id = ?` filter against a table using
/// `encoding`.
///
/// Read the encoding off the [`ExpectedTable`] rather than deciding it by name:
/// that is what keeps the filter and the schema from drifting apart.
#[must_use]
pub(crate) fn table_id_filter_value(encoding: TableIdEncoding, table_id: &str) -> MetastoreValue {
    match encoding {
        TableIdEncoding::Text => MetastoreValue::Text(table_id.to_string()),
        TableIdEncoding::RawUuidBlob => MetastoreValue::Blob(table_id_to_key_bytes(table_id)),
    }
}

/// Every metadata table that keys `table_id` as [`TableIdEncoding::RawUuidBlob`]
/// — which is exactly the set outside `cayenne_table`'s `ON DELETE CASCADE`, so
/// it is also the set a caller deleting a table has to clear by hand.
pub(crate) fn blob_keyed_tables() -> impl Iterator<Item = &'static ExpectedTable> {
    EXPECTED_TABLES
        .iter()
        .filter(|table| table.table_id_encoding == TableIdEncoding::RawUuidBlob)
}

/// Delete the rows `table_id` owns in every [`blob_keyed_tables`] table.
///
/// Those are the tables `cayenne_table`'s `ON DELETE CASCADE` cannot reach, so
/// both callers that remove a table's rows — the catalog dropping it and the
/// snapshot import replacing it — have to clear them by hand, and they do it
/// through here so a table added to one is not missed by the other.
///
/// # Errors
///
/// Returns an error naming the table whose rows could not be deleted.
pub(crate) async fn clear_blob_keyed_marker_rows(
    transaction: &dyn MetastoreTransaction,
    table_id: &str,
) -> CatalogResult<()> {
    for table in blob_keyed_tables() {
        transaction
            .execute(ExecuteParams {
                sql: &format!("DELETE FROM {} WHERE table_id = ?", table.name),
                params: vec![table_id_filter_value(table.table_id_encoding, table_id)],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: format!(
                    "Failed to delete the rows of {} for the table being removed.",
                    table.name
                ),
                source: Box::new(e),
            })?;
    }
    Ok(())
}

/// Which of a partition's candidate child tables [`partition_child_table_ids`]
/// returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartitionChildren {
    /// The table each partition opens: its current-scheme name if a table by
    /// that name exists, else its legacy one if that is rooted at the
    /// partition's directory. What a snapshot exports.
    Opened,
    /// The current-scheme table wherever it is rooted, plus the legacy one if
    /// it is rooted at the partition's directory. What a drop, or an import's
    /// clear of the reader's own copy, removes.
    All,
}

/// Resolve the `table_id`s of `parent_name`'s per-partition child tables.
///
/// A partitioned Cayenne table's partitions are catalog tables of their own:
/// each has its own `cayenne_table` row, its own `table_id`, and its own
/// dependent rows. Three callers need that set — the catalog drops the children
/// with their parent, the metastore snapshot exports them with it, and the
/// snapshot's import clears the reader's own before replacing them — and each
/// takes the part of it [`PartitionChildren`] names. What counts as a child is
/// decided here once, so a drop and a snapshot cannot disagree about it.
///
/// A table under the partition's current-scheme name is its child wherever it
/// is rooted: `infer_existing_partitions` opens that name first and never looks
/// at the path. A legacy-scheme name (`{parent}_{values}`) is matched only at the
/// partition's own directory ([`crate::partition_creator`] passes one path to
/// both the partition row and the child table), because that convention can
/// also spell an unrelated table an operator happens to have accelerated into
/// the same metastore — partitioning `events` by year spells `events_2024`.
///
/// `children` picks between them: an export takes the one table each partition
/// opens, so a restore reads what the source reads, and a current-scheme child
/// rooted elsewhere reaches [`snapshot::DatasetMetastoreSlice::validate`], which
/// refuses it; a drop or an import's clear takes both candidates, so nothing is
/// left for a recreated partition to open.
///
/// The key is **derived** from the partition's stored values rather than read
/// from `cayenne_partition.partition_key`, because deriving is what
/// `infer_existing_partitions` does when it opens a child: a child that can
/// only be found under the stored key is a child the runtime cannot open.
///
/// A child never has partitions of its own, so this does not recurse. Empty for
/// an unpartitioned table, which has no `cayenne_partition` rows.
///
/// # Errors
///
/// Returns an error if a metastore query fails, or if a partition's stored
/// `partition_values_json` cannot be read — a partition whose values will not
/// parse cannot be matched to its child, and silently omitting one is the
/// failure this lookup exists to prevent.
pub(crate) async fn partition_child_table_ids(
    metastore: &impl MetastoreBackend,
    parent_name: &str,
    parent_table_id: &str,
    children: PartitionChildren,
) -> CatalogResult<Vec<String>> {
    // `ORDER BY partition_id` so the child set — and therefore a slice built
    // from it — is the same on every read of the same metastore.
    let partitions: Vec<(String, String)> = metastore
        .query(
            QueryParams {
                sql: "SELECT partition_values_json, path FROM cayenne_partition \
                      WHERE table_id = ? ORDER BY partition_id",
                params: vec![MetastoreValue::Text(parent_table_id.to_string())],
            },
            |row| Ok((row.get_string(0)?, row.get_string(1)?)),
        )
        .await?;

    let mut child_ids: Vec<String> = Vec::new();
    // `child_ids` keeps export order; membership is answered by the set, so a
    // snapshot with many partitions does not spend quadratic time here.
    let mut seen_child_ids: HashSet<String> = HashSet::new();
    for (values_json, path) in partitions {
        let values: Vec<String> =
            serde_json::from_str(&values_json).map_err(|e| CatalogError::Database {
                message: format!(
                    "cannot resolve the partition child tables of '{parent_name}': a partition's stored values are unreadable: {e}"
                ),
            })?;
        let [current_name, legacy_name] =
            crate::partition_naming::partition_child_candidate_names(parent_name, &values);
        let candidates: Vec<(String, String, String)> = metastore
            .query(
                QueryParams {
                    sql: "SELECT table_id, table_name, path FROM cayenne_table \
                          WHERE table_name IN (?1, ?2)",
                    params: vec![
                        MetastoreValue::Text(current_name.clone()),
                        MetastoreValue::Text(legacy_name.clone()),
                    ],
                },
                |row| Ok((row.get_string(0)?, row.get_string(1)?, row.get_string(2)?)),
            )
            .await?;
        // `cayenne_table(table_name)` is unique, so each name has at most one row.
        let (mut current, mut legacy) = (None, None);
        for (id, name, child_path) in candidates {
            if name == current_name {
                current = Some(id);
            } else if name == legacy_name && child_path == path {
                legacy = Some(id);
            }
        }
        let matched: Vec<String> = match children {
            PartitionChildren::Opened => current.or(legacy).into_iter().collect(),
            PartitionChildren::All => current.into_iter().chain(legacy).collect(),
        };
        // One table can answer two partitions: a current-scheme name is matched
        // wherever it is rooted, and one partition's current-scheme name can be
        // another's legacy name (see `DatasetMetastoreSlice::validate`). Listing
        // it twice would export its rows twice and fail the import's INSERT on
        // `cayenne_table(table_name)`, so keep each id once.
        for id in matched {
            if seen_child_ids.insert(id.clone()) {
                child_ids.push(id);
            }
        }
    }
    Ok(child_ids)
}

/// Validate the existing metadata table schemas against the expected definitions.
///
/// Compares the actual column names of each metadata table against
/// [`EXPECTED_TABLES`]. If any table has a different set of columns (missing,
/// extra, or reordered), returns a [`CatalogError::SchemaMismatch`] that tells
/// the user to clear their acceleration data.
///
/// `actual_columns_fn` is an async callback that returns the ordered list of
/// column names for a given table. It should return an empty `Vec` if the table
/// does not yet exist (the table will be created by the DDL that runs before
/// validation).
///
/// # Errors
///
/// Returns [`CatalogError::SchemaMismatch`] when the existing schema does not
/// match the expected schema.
pub async fn validate_existing_schema<F, Fut>(actual_columns_fn: F) -> CatalogResult<()>
where
    F: Fn(&'static str) -> Fut,
    Fut: std::future::Future<Output = CatalogResult<Vec<String>>>,
{
    for expected in EXPECTED_TABLES {
        let actual_columns = actual_columns_fn(expected.name).await?;

        // If the table has no columns it was freshly created — nothing to validate.
        if actual_columns.is_empty() {
            continue;
        }

        let expected_columns: Vec<&str> = expected.columns.to_vec();
        let actual_refs: Vec<&str> = actual_columns.iter().map(String::as_str).collect();

        if expected_columns != actual_refs {
            tracing::debug!(
                "Cayenne schema mismatch for '{}': expected columns [{}], found [{}]",
                expected.name,
                expected_columns.join(", "),
                actual_refs.join(", ")
            );
            return Err(super::catalog::CatalogError::SchemaMismatch {
                table: expected.name.to_string(),
            });
        }
    }

    Ok(())
}

pub(crate) fn duplicate_delete_file_index_error_message(
    engine: &str,
    error: impl Display,
) -> String {
    format!(
        "Failed to enforce unique delete-file paths for cayenne_delete_file; existing metadata may contain duplicate (table_id, path) rows. To diagnose, run: SELECT table_id, path, COUNT(*) AS cnt FROM cayenne_delete_file GROUP BY table_id, path HAVING cnt > 1; after reviewing and backing up the duplicates, you can deduplicate with: DELETE FROM cayenne_delete_file WHERE rowid NOT IN (SELECT MIN(rowid) FROM cayenne_delete_file GROUP BY table_id, path); underlying {engine} error: {error}"
    )
}

/// Parameters for querying a single row from the database.
#[derive(Debug)]
pub struct QueryRowParams<'a> {
    /// SQL query to execute
    pub sql: &'a str,
    /// Parameters to bind to the query
    pub params: Vec<MetastoreValue>,
}

/// Parameters for executing a SQL statement that modifies data.
#[derive(Debug)]
pub struct ExecuteParams<'a> {
    /// SQL statement to execute
    pub sql: &'a str,
    /// Parameters to bind to the statement
    pub params: Vec<MetastoreValue>,
}

/// Parameters for querying multiple rows from the database.
#[derive(Debug)]
pub struct QueryParams<'a> {
    /// SQL query to execute
    pub sql: &'a str,
    /// Parameters to bind to the query
    pub params: Vec<MetastoreValue>,
}

/// A value that can be stored in or retrieved from the metastore.
#[derive(Debug, Clone)]
pub enum MetastoreValue {
    /// Integer value
    Integer(i64),
    /// Text value
    Text(String),
    /// Boolean value
    Bool(bool),
    /// Blob (binary) value
    Blob(Vec<u8>),
    /// Null value
    Null,
}

impl Display for MetastoreValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MetastoreValue::Integer(v) => write!(f, "integer {v}"),
            MetastoreValue::Text(v) => write!(f, "text '{v}'"),
            MetastoreValue::Bool(v) => write!(f, "bool {v}"),
            MetastoreValue::Blob(v) => write!(f, "blob ({} bytes)", v.len()),
            MetastoreValue::Null => write!(f, "NULL"),
        }
    }
}

impl From<i64> for MetastoreValue {
    fn from(v: i64) -> Self {
        Self::Integer(v)
    }
}

impl From<String> for MetastoreValue {
    fn from(v: String) -> Self {
        Self::Text(v)
    }
}

impl From<&str> for MetastoreValue {
    fn from(v: &str) -> Self {
        Self::Text(v.to_string())
    }
}

impl From<bool> for MetastoreValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl<T: Into<MetastoreValue>> From<Option<T>> for MetastoreValue {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::Null,
        }
    }
}

/// A row returned from a query.
pub trait MetastoreRow: Send {
    /// Get the raw `MetastoreValue` for a column by index. Used by
    /// generic export/import logic that does not know the column types.
    ///
    /// # Errors
    ///
    /// Returns an error if the column index is out of bounds.
    fn get_value(&self, index: usize) -> CatalogResult<MetastoreValue>;

    /// Get an i64 value from the row by column index.
    ///
    /// # Errors
    ///
    /// Returns an error if the column index is out of bounds or if the value
    /// cannot be converted to i64.
    fn get_i64(&self, index: usize) -> CatalogResult<i64>;

    /// Get a String value from the row by column index.
    ///
    /// # Errors
    ///
    /// Returns an error if the column index is out of bounds or if the value
    /// cannot be converted to String.
    fn get_string(&self, index: usize) -> CatalogResult<String>;

    /// Get a bool value from the row by column index.
    ///
    /// # Errors
    ///
    /// Returns an error if the column index is out of bounds or if the value
    /// cannot be converted to bool.
    fn get_bool(&self, index: usize) -> CatalogResult<bool>;

    /// Get a blob (binary) value from the row by column index.
    ///
    /// # Errors
    ///
    /// Returns an error if the column index is out of bounds or if the value
    /// cannot be converted to a byte array.
    fn get_blob(&self, index: usize) -> CatalogResult<Vec<u8>>;

    /// Get an optional i64 value from the row by column index.
    ///
    /// # Errors
    ///
    /// Returns an error if the column index is out of bounds.
    fn get_optional_i64(&self, index: usize) -> CatalogResult<Option<i64>>;

    /// Get an optional String value from the row by column index.
    ///
    /// # Errors
    ///
    /// Returns an error if the column index is out of bounds.
    fn get_optional_string(&self, index: usize) -> CatalogResult<Option<String>>;

    /// Get an optional blob (binary) value from the row by column index.
    /// Returns `None` for SQL `NULL`.
    ///
    /// # Errors
    ///
    /// Returns an error if the column index is out of bounds.
    fn get_optional_blob(&self, index: usize) -> CatalogResult<Option<Vec<u8>>>;
}

/// Trait for types that can be extracted from a metastore row.
pub trait MetastoreGetValue: Sized {
    /// Extract this type from a metastore value.
    ///
    /// # Errors
    ///
    /// Returns an error if the value cannot be converted to this type.
    fn from_value(value: &MetastoreValue) -> CatalogResult<Self>;
}

impl MetastoreGetValue for i64 {
    fn from_value(value: &MetastoreValue) -> CatalogResult<Self> {
        match value {
            MetastoreValue::Integer(v) => Ok(*v),
            _ => Err(super::catalog::CatalogError::Database {
                message: format!("Expected integer value, found {value}"),
            }),
        }
    }
}

impl MetastoreGetValue for String {
    fn from_value(value: &MetastoreValue) -> CatalogResult<Self> {
        match value {
            MetastoreValue::Text(v) => Ok(v.clone()),
            _ => Err(super::catalog::CatalogError::Database {
                message: format!("Expected text value, found {value}"),
            }),
        }
    }
}

impl MetastoreGetValue for bool {
    fn from_value(value: &MetastoreValue) -> CatalogResult<Self> {
        match value {
            MetastoreValue::Bool(v) => Ok(*v),
            MetastoreValue::Integer(v) => Ok(*v != 0),
            _ => Err(super::catalog::CatalogError::Database {
                message: format!("Expected boolean value, found {value}"),
            }),
        }
    }
}

impl MetastoreGetValue for Vec<u8> {
    fn from_value(value: &MetastoreValue) -> CatalogResult<Self> {
        match value {
            MetastoreValue::Blob(v) => Ok(v.clone()),
            _ => Err(super::catalog::CatalogError::Database {
                message: format!("Expected blob value, found {value}"),
            }),
        }
    }
}

impl<T: MetastoreGetValue> MetastoreGetValue for Option<T> {
    fn from_value(value: &MetastoreValue) -> CatalogResult<Self> {
        match value {
            MetastoreValue::Null => Ok(None),
            _ => Ok(Some(T::from_value(value)?)),
        }
    }
}

/// A metastore transaction that provides exclusive access to the underlying
/// connection for the duration of its lifetime.
///
/// The transaction must be explicitly committed via `commit()`, otherwise it will
/// automatically rollback when dropped.
#[async_trait]
pub trait MetastoreTransaction: Send + Sync {
    /// Execute a SQL statement that modifies data within the transaction.
    ///
    /// # Errors
    ///
    /// Returns an error if the statement cannot be executed.
    async fn execute(&self, params: ExecuteParams<'_>) -> CatalogResult<()>;

    /// Execute one parameterized statement once per entry of `params`, in order,
    /// within the transaction.
    ///
    /// Equivalent to calling [`Self::execute`] once per entry, but the statement
    /// is prepared once and entries reach the connection in bounded chunks rather
    /// than one round trip each, so a bulk rewrite does not pay a round trip per
    /// row while it holds the metastore write lock. The first entry that fails
    /// stops the batch and returns its error; entries before it stay applied
    /// until the caller rolls the transaction back.
    ///
    /// Every entry is bound before it runs, so a caller whose rows carry large
    /// blobs should pass them a few at a time rather than hold all of them here.
    ///
    /// # Errors
    ///
    /// Returns the error of the first entry that fails to execute.
    async fn execute_many(&self, sql: &str, params: Vec<Vec<MetastoreValue>>) -> CatalogResult<()>;

    /// Query a single row within the transaction and return its values.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or returns no rows.
    async fn query_row_values(
        &self,
        params: QueryRowParams<'_>,
    ) -> CatalogResult<Vec<MetastoreValue>>;

    /// Execute a batch of SQL statements within the transaction.
    ///
    /// # Errors
    ///
    /// Returns an error if any statement in the batch fails.
    async fn execute_batch(&self, sql: &str) -> CatalogResult<()>;

    /// Commit the transaction.
    ///
    /// After calling this, the transaction guard will not rollback on drop.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction cannot be committed.
    async fn commit(self: Box<Self>) -> CatalogResult<()>;

    /// Explicitly rollback the transaction.
    ///
    /// This is optional as the transaction will automatically rollback on drop.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction cannot be rolled back.
    async fn rollback(self: Box<Self>) -> CatalogResult<()>;
}

/// Where a [`MetastoreBackend::execute_in_transaction`] failed, so a caller can
/// keep a different policy for a transaction that never began than for one that
/// was rolled back.
#[derive(Debug)]
pub enum TransactionStepError {
    /// The transaction did not begin: its turn on the writer did not come in
    /// time, or `BEGIN` failed. None of its statements ran.
    Begin(CatalogError),
    /// A statement or the commit failed, and the transaction was rolled back.
    Apply(CatalogError),
}

/// Trait for metastore backend implementations.
///
/// This trait abstracts the database layer for the Cayenne catalog, so the catalog
/// logic does not depend on `SQLite` directly.
#[async_trait]
pub trait MetastoreBackend: Send + Sync {
    /// Initialize the metastore schema (create tables if they don't exist).
    ///
    /// # Errors
    ///
    /// Returns an error if the schema cannot be initialized.
    async fn init_schema(&self) -> CatalogResult<()>;

    /// Execute a SQL statement that modifies data (INSERT, UPDATE, DELETE).
    ///
    /// # Errors
    ///
    /// Returns an error if the statement cannot be executed.
    async fn execute(&self, params: ExecuteParams<'_>) -> CatalogResult<()>;

    /// Execute a batch of SQL statements (separated by semicolons).
    ///
    /// # Errors
    ///
    /// Returns an error if any statement in the batch fails.
    async fn execute_batch(&self, sql: &str) -> CatalogResult<()>;

    /// Execute a batch of SQL statements inside one backend transaction.
    ///
    /// The backend must keep exclusive access to the connection until the
    /// transaction commits or rolls back, so no other catalog operation can
    /// observe or inherit a partially-applied transaction.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction cannot begin, any statement in the
    /// batch fails, or the transaction cannot commit. Backends should make a
    /// best-effort rollback before returning an error.
    async fn execute_transaction_batch(&self, sql: &str) -> CatalogResult<()>;

    /// Run `statements`, in order, as one backend transaction in a single trip
    /// to the backend's writer: begin, every statement, then commit, rolling
    /// back when any of them fails.
    ///
    /// A caller that would otherwise drive a [`MetastoreTransaction`] one
    /// statement at a time waits for the writer once instead of once per
    /// statement, and the writer is held only while the statements run. The
    /// statements are shared rather than consumed, so a caller retrying an
    /// attempt that hit a write conflict sends the same parameters again
    /// without copying them.
    ///
    /// The commit runs only while its caller still waits for it: a caller that
    /// goes away before then leaves the transaction rolled back, as a dropped
    /// [`MetastoreTransaction`] does.
    ///
    /// # Errors
    ///
    /// [`TransactionStepError::Begin`] if the transaction did not begin, so
    /// nothing ran; [`TransactionStepError::Apply`] if a statement or the commit
    /// failed, after the transaction was rolled back.
    async fn execute_in_transaction(
        &self,
        statements: std::sync::Arc<[ExecuteParams<'static>]>,
    ) -> Result<(), TransactionStepError>;

    /// Query a single row from the database.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or returns no rows.
    async fn query_row<F, T>(&self, params: QueryRowParams<'_>, f: F) -> CatalogResult<T>
    where
        F: FnOnce(&dyn MetastoreRow) -> CatalogResult<T> + Send + 'static,
        T: Send + 'static;

    /// Query multiple rows from the database.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    async fn query<F, T>(&self, params: QueryParams<'_>, f: F) -> CatalogResult<Vec<T>>
    where
        F: Fn(&dyn MetastoreRow) -> CatalogResult<T> + Send + 'static,
        T: Send + 'static;

    /// Begin a new transaction, acquiring exclusive access to the connection.
    ///
    /// The returned transaction holds a lock on the underlying connection,
    /// preventing other operations from interleaving. This ensures that
    /// multi-statement transactions (BEGIN...COMMIT) are atomic even when
    /// multiple tasks share the same metastore.
    ///
    /// The backend-specific BEGIN statement is sent automatically
    /// (`BEGIN IMMEDIATE` for `SQLite`).
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction cannot be started.
    async fn begin_transaction(&self) -> CatalogResult<Box<dyn MetastoreTransaction>>;

    /// Shutdown the metastore, performing any necessary cleanup.
    ///
    /// # Errors
    ///
    /// Returns an error if cleanup fails.
    async fn shutdown(&self) -> CatalogResult<()>;

    /// Run a background WAL checkpoint off the hot path (cycle-5 TASK 2b).
    ///
    /// The default pass is PASSIVE — it drains the WAL into the main DB
    /// without blocking writers or waiting for readers. Implementations MAY
    /// escalate to a TRUNCATE checkpoint past a size threshold; TRUNCATE
    /// briefly blocks writers, which is acceptable here precisely because this
    /// runs on the background maintenance tick, never inside a hot CDC commit
    /// (the inline `wal_autocheckpoint` is disabled). Default implementation
    /// does nothing (backends without a WAL).
    ///
    /// # Errors
    ///
    /// Returns an error if the checkpoint statement fails. A busy WAL is NOT an
    /// error (the checkpoint simply does partial work).
    async fn checkpoint_wal(&self) -> CatalogResult<()> {
        Ok(())
    }

    /// Reclaim a bounded number of freelist pages off the hot path, returning
    /// how many were reclaimed.
    ///
    /// Only meaningful for a backend whose file keeps freed pages on a freelist
    /// AND has been created in an incremental auto-vacuum mode; the default
    /// implementation reclaims nothing, which is also the correct answer for a
    /// database in the default (non-reclaiming) mode — there, freed pages are
    /// reused for new inserts and the file plateaus at its high-water mark.
    ///
    /// Bounded per call by design: reclamation relocates pages under the write
    /// lock, so an unbounded pass over a large freelist would stall writers for
    /// as long as it took. Callers run this on the background maintenance tick,
    /// never inside a hot commit, and let successive ticks converge.
    ///
    /// # Errors
    ///
    /// Returns an error if the reclamation statement fails.
    async fn incremental_vacuum(&self) -> CatalogResult<u64> {
        Ok(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::CatalogError;

    /// A well-formed UUID `table_id` encodes to its 16 raw bytes (the compact
    /// WAL-volume form), and those bytes equal `Uuid::as_bytes`.
    #[test]
    fn test_table_id_to_key_bytes_uuid_is_16_raw_bytes() {
        let id = uuid::Uuid::now_v7();
        let bytes = table_id_to_key_bytes(&id.to_string());
        assert_eq!(bytes.len(), 16, "a UUID must encode to exactly 16 bytes");
        assert_eq!(
            bytes,
            id.as_bytes().to_vec(),
            "the encoded bytes must be the UUID's raw bytes"
        );
        // Strictly smaller than the 36-char hyphenated text (the whole point).
        assert!(bytes.len() < id.to_string().len());
    }

    /// The encoder is total and deterministic: a non-UUID string falls back to
    /// its raw UTF-8 bytes (never panics), and repeated calls agree — so the
    /// writer and reader always produce the same key regardless of input.
    #[test]
    fn test_table_id_to_key_bytes_non_uuid_falls_back_to_utf8() {
        for s in ["bench-table-id", "", "not-a-uuid", "1234"] {
            let a = table_id_to_key_bytes(s);
            let b = table_id_to_key_bytes(s);
            assert_eq!(a, b, "encoding must be deterministic for {s:?}");
            assert_eq!(
                a,
                s.as_bytes().to_vec(),
                "a non-UUID id must fall back to its raw UTF-8 bytes"
            );
        }
    }

    /// UUIDs that differ only in case / hyphenation still encode to the same
    /// 16 bytes (UUID parsing is canonicalizing), so the key is stable.
    #[test]
    fn test_table_id_to_key_bytes_uuid_canonicalizes() {
        let id = uuid::Uuid::now_v7();
        let lower = id.to_string();
        let upper = lower.to_uppercase();
        assert_eq!(
            table_id_to_key_bytes(&lower),
            table_id_to_key_bytes(&upper),
            "case differences in a UUID must not change the encoded key"
        );
    }

    #[tokio::test]
    async fn test_validate_existing_schema_matching_columns() {
        // When actual columns exactly match expected columns, validation passes.
        let result = validate_existing_schema(|table_name| async move {
            let expected = EXPECTED_TABLES
                .iter()
                .find(|t| t.name == table_name)
                .expect("table should exist in EXPECTED_TABLES");
            Ok(expected.columns.iter().map(|c| (*c).to_string()).collect())
        })
        .await;

        assert!(result.is_ok(), "Matching schema should pass validation");
    }

    #[tokio::test]
    async fn test_validate_existing_schema_empty_table_skipped() {
        // When a table returns no columns (freshly created), it should be skipped.
        let result = validate_existing_schema(|_table_name| async move {
            Ok(Vec::new()) // Simulate a table that doesn't exist yet
        })
        .await;

        assert!(
            result.is_ok(),
            "Empty (new) tables should be skipped during validation"
        );
    }

    #[tokio::test]
    async fn test_validate_existing_schema_extra_column_fails() {
        // When a table has an extra column not in the expected schema, validation fails.
        let result = validate_existing_schema(|table_name| async move {
            let expected = EXPECTED_TABLES
                .iter()
                .find(|t| t.name == table_name)
                .expect("table should exist in EXPECTED_TABLES");
            let mut cols: Vec<String> = expected.columns.iter().map(|c| (*c).to_string()).collect();
            cols.push("unexpected_new_column".to_string());
            Ok(cols)
        })
        .await;

        assert!(result.is_err(), "Extra column should fail validation");
        let err = result.expect_err("should be SchemaMismatch");
        assert!(
            matches!(err, CatalogError::SchemaMismatch { .. }),
            "Error should be SchemaMismatch, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_validate_existing_schema_missing_column_fails() {
        // When a table is missing a column from the expected schema, validation fails.
        let result = validate_existing_schema(|table_name| async move {
            let expected = EXPECTED_TABLES
                .iter()
                .find(|t| t.name == table_name)
                .expect("table should exist in EXPECTED_TABLES");
            // Return all columns except the last one
            let cols: Vec<String> = expected.columns[..expected.columns.len() - 1]
                .iter()
                .map(|c| (*c).to_string())
                .collect();
            Ok(cols)
        })
        .await;

        assert!(result.is_err(), "Missing column should fail validation");
        let err = result.expect_err("should be SchemaMismatch");
        assert!(
            matches!(err, CatalogError::SchemaMismatch { .. }),
            "Error should be SchemaMismatch, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_validate_existing_schema_reordered_columns_fails() {
        // When columns are in a different order, validation fails.
        let result = validate_existing_schema(|table_name| async move {
            let expected = EXPECTED_TABLES
                .iter()
                .find(|t| t.name == table_name)
                .expect("table should exist in EXPECTED_TABLES");
            let mut cols: Vec<String> = expected.columns.iter().map(|c| (*c).to_string()).collect();
            // Swap first two columns if there are at least 2
            if cols.len() >= 2 {
                cols.swap(0, 1);
            }
            Ok(cols)
        })
        .await;

        assert!(result.is_err(), "Reordered columns should fail validation");
        let err = result.expect_err("should be SchemaMismatch");
        assert!(
            matches!(err, CatalogError::SchemaMismatch { .. }),
            "Error should be SchemaMismatch, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_schema_mismatch_error_message_is_actionable() {
        // The error message should tell users what to do.
        let err = CatalogError::SchemaMismatch {
            table: "cayenne_table".to_string(),
        };
        let msg = err.to_string();
        assert!(
            msg.contains("clear your acceleration data"),
            "Error message should tell the user to clear data: {msg}"
        );
        assert!(
            msg.contains("cayenne_table"),
            "Error message should name the mismatched table: {msg}"
        );
    }

    #[test]
    fn test_ensure_supported_schema_version_accepts_legacy_and_current() {
        // A fresh/legacy database reads user_version 0; a same-version catalog
        // reads the current version. Both are safe to migrate forward and open.
        ensure_supported_schema_version(0).expect("legacy (v0) catalog must open");
        ensure_supported_schema_version(CAYENNE_METASTORE_SCHEMA_VERSION)
            .expect("same-version catalog must open");
    }

    #[test]
    fn test_ensure_supported_schema_version_rejects_newer() {
        // A catalog stamped by a newer build must be refused loudly rather than
        // opened and read with silently-wrong (dropped-row) results (#11291).
        let newer = CAYENNE_METASTORE_SCHEMA_VERSION + 1;
        let err =
            ensure_supported_schema_version(newer).expect_err("a newer catalog must be rejected");
        match err {
            CatalogError::IncompatibleSchemaVersion { found, supported } => {
                assert_eq!(found, newer, "reported version must be the stored one");
                assert_eq!(
                    supported, CAYENNE_METASTORE_SCHEMA_VERSION,
                    "reported supported version must be this build's max"
                );
            }
            other => panic!("expected IncompatibleSchemaVersion, got: {other}"),
        }
        // The message must be actionable and free of internal jargon.
        let msg = CatalogError::IncompatibleSchemaVersion {
            found: newer,
            supported: CAYENNE_METASTORE_SCHEMA_VERSION,
        }
        .to_string();
        assert!(
            msg.contains("newer version of Spice") && msg.contains("Upgrade Spice"),
            "message should tell the user to upgrade: {msg}"
        );
    }
}
