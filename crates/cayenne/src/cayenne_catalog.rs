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

//! Metadata catalog implementation for Cayenne.

use super::catalog::{
    CatalogError, CatalogResult, ClearedTableState, ColdTombstoneKeep, DatalakeMoveRead,
    MemTierDurableCommit, MetadataCatalog, SnapshotSequenceCommit,
};
use super::metadata::{
    ColdTierFile, CompressionStrategy, CreateTableOptions, DeleteFile, DeletionType,
    IndexRunRecord, InlinedData, InlinedDataStats, InlinedDelete, PartitionMetadata,
    PkConflictDetection, SettingsChangeAction, SnapshotFile, SnapshotFileStatistics, TableMetadata,
    TableStatistics, TableStorageStats, VortexConfig,
};
use super::metastore::sqlite::{SqliteMetastore, is_memory_db_path};
use super::metastore::{
    ExecuteParams, MetastoreBackend, MetastoreGetValue, MetastoreRow, MetastoreTransaction,
    MetastoreValue, QueryParams, QueryRowParams, TransactionStepError,
};
use arrow_tools::map_entries::conforming_schema;
use async_trait::async_trait;
use datafusion_table_providers::util::on_conflict::OnConflict;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use write_retry::{
    DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS, is_retryable_write_conflict_message, retry_backoff_delay,
};

struct ExistingDeleteFileRecord {
    delete_file_id: String,
    path_is_relative: bool,
    format: String,
    delete_count: i64,
    file_size_bytes: i64,
    source_data_file_path: Option<String>,
    sequence_number: i64,
    reinsert_sequence: Option<i64>,
}

fn metastore_value_at(values: &[MetastoreValue], index: usize) -> CatalogResult<&MetastoreValue> {
    values.get(index).ok_or_else(|| CatalogError::Database {
        message: format!("Expected metastore value at index {index}"),
    })
}

fn existing_delete_file_record_from_values(
    values: &[MetastoreValue],
) -> CatalogResult<ExistingDeleteFileRecord> {
    Ok(ExistingDeleteFileRecord {
        delete_file_id: String::from_value(metastore_value_at(values, 0)?)?,
        path_is_relative: bool::from_value(metastore_value_at(values, 1)?)?,
        format: String::from_value(metastore_value_at(values, 2)?)?,
        delete_count: i64::from_value(metastore_value_at(values, 3)?)?,
        file_size_bytes: i64::from_value(metastore_value_at(values, 4)?)?,
        source_data_file_path: Option::<String>::from_value(metastore_value_at(values, 5)?)?,
        sequence_number: Option::<i64>::from_value(metastore_value_at(values, 6)?)?.unwrap_or(0),
        reinsert_sequence: Option::<i64>::from_value(metastore_value_at(values, 7)?)?,
    })
}

/// Refuse deletion vectors carried inline: this metastore stores each vector's
/// object path and has no column for an inline vector's keys or positions, so
/// recording one would lose its deletes. Only the object-native metastore
/// writes them.
fn refuse_inline_deletion_vectors(delete_files: &[DeleteFile]) -> CatalogResult<()> {
    match delete_files.iter().find(|file| file.is_inline()) {
        Some(file) => Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "Failed to record deleted rows of table {}: they were written inline \
                 ({}), which only a dataset whose state is in a state location stores, \
                 and this table's metastore stores deleted rows as files only. This is a \
                 bug; please report it at https://github.com/spiceai/spiceai/issues",
                file.table_id, file.path
            ),
        }),
        None => Ok(()),
    }
}

fn ensure_reinsert_keys_have_key_based_delete_file(
    table_id: &str,
    delete_files: &[DeleteFile],
    reinsert_key_count: usize,
) -> CatalogResult<()> {
    if reinsert_key_count == 0 {
        return Ok(());
    }

    if delete_files.is_empty() {
        return Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "Cannot commit {reinsert_key_count} on-conflict reinsert keys for table {table_id} without delete files; metadata-only publish stores reinsert_sequence on delete-file rows"
            ),
        });
    }

    if !delete_files
        .iter()
        .any(|delete_file| delete_file.deletion_type == DeletionType::KeyBased)
    {
        return Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "Cannot commit {reinsert_key_count} on-conflict reinsert keys for table {table_id} without a key-based delete file; metadata-only publish reconstructs reinserts from key-based delete vectors carrying reinsert_sequence"
            ),
        });
    }

    Ok(())
}

/// Validate an on-conflict publication's delete files and stamp its key-based
/// ones with the sequence its `reinsert_key_count` replaced keys are written at.
fn stamp_on_conflict_delete_files(
    table_id: &str,
    delete_files: &mut [DeleteFile],
    reinsert_key_count: usize,
    insert_sequence: Option<i64>,
) -> CatalogResult<()> {
    let reinsert_sequence = insert_sequence.filter(|_| reinsert_key_count > 0);
    ensure_reinsert_keys_have_key_based_delete_file(table_id, delete_files, reinsert_key_count)?;
    for file in delete_files {
        if file.table_id != table_id {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "Deferred on-conflict payload spans multiple tables".to_string(),
            });
        }
        if file.deletion_type == DeletionType::KeyBased {
            file.reinsert_sequence = reinsert_sequence;
        }
        if reinsert_sequence.is_some_and(|sequence| sequence <= file.sequence_number) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "Deferred upsert reinsert sequence must exceed delete sequence {}",
                    file.sequence_number
                ),
            });
        }
    }
    Ok(())
}

/// The metastore plus a process-local op counter. Query / execute / begin
/// increment the counter; shutdown / WAL checkpoint / vacuum do not (those are
/// maintenance, not scan-path catalog I/O).
#[derive(Debug)]
struct MetastoreImpl {
    backend: SqliteMetastore,
    query_count: AtomicU64,
}

impl MetastoreImpl {
    fn sqlite(metastore: SqliteMetastore) -> Self {
        Self {
            backend: metastore,
            query_count: AtomicU64::new(0),
        }
    }

    fn note_query(&self) {
        self.query_count.fetch_add(1, Ordering::Relaxed);
    }

    fn query_count(&self) -> u64 {
        self.query_count.load(Ordering::Relaxed)
    }

    /// Helper to query a single row from metastore
    pub(crate) async fn query_row_helper<F, T>(
        &self,
        params: QueryRowParams<'_>,
        f: F,
    ) -> CatalogResult<T>
    where
        F: FnOnce(&dyn MetastoreRow) -> CatalogResult<T> + Send + 'static,
        T: Send + 'static,
    {
        self.note_query();
        self.backend.query_row(params, f).await
    }

    /// Helper to execute a statement on metastore
    pub(crate) async fn execute_helper(&self, params: ExecuteParams<'_>) -> CatalogResult<()> {
        self.note_query();
        self.backend.execute(params).await
    }

    /// Helper to execute a transactional batch on metastore
    pub(crate) async fn execute_transaction_batch_helper(&self, sql: &str) -> CatalogResult<()> {
        self.note_query();
        self.backend.execute_transaction_batch(sql).await
    }

    /// Helper to run statements as one transaction in one trip to the writer
    pub(crate) async fn execute_in_transaction_helper(
        &self,
        statements: Arc<[ExecuteParams<'static>]>,
    ) -> Result<(), TransactionStepError> {
        self.note_query();
        self.backend.execute_in_transaction(statements).await
    }

    /// Helper to query multiple rows from metastore
    pub(crate) async fn query_helper<F, T>(
        &self,
        params: QueryParams<'_>,
        f: F,
    ) -> CatalogResult<Vec<T>>
    where
        F: Fn(&dyn MetastoreRow) -> CatalogResult<T> + Send + 'static,
        T: Send + 'static,
    {
        self.note_query();
        self.backend.query(params, f).await
    }

    /// Shutdown the metastore, performing any necessary cleanup.
    pub(crate) async fn shutdown(&self) -> CatalogResult<()> {
        self.backend.shutdown().await
    }

    /// Run a non-blocking WAL checkpoint off the hot path (cycle-5 TASK 2b).
    pub(crate) async fn checkpoint_wal(&self) -> CatalogResult<()> {
        self.backend.checkpoint_wal().await
    }

    pub(crate) async fn incremental_vacuum(&self) -> CatalogResult<u64> {
        self.backend.incremental_vacuum().await
    }

    /// Begin a transaction on the underlying metastore.
    ///
    /// The backend sends its own BEGIN statement (`BEGIN IMMEDIATE`). The returned
    /// transaction object
    /// holds exclusive access to the connection.
    pub(crate) async fn begin_transaction(
        &self,
    ) -> CatalogResult<Box<dyn super::metastore::MetastoreTransaction>> {
        self.note_query();
        self.backend.begin_transaction().await
    }
}

/// Metadata catalog for Cayenne with pluggable metastore backends.
///
/// The catalog manages metadata for tables and their "virtual files". In Cayenne,
/// a "file" is not a single physical file, but rather a Vortex `ListingTable` at a
/// unique directory. The metastore database tracks:
/// - Tables and their schemas
/// - `DataFile` entries (metadata for each `ListingTable`/virtual file)
/// - `DeleteFile` entries (deletion vectors for each virtual file)
///
/// Operations on files (read, append, delete, stats) are delegated to the
/// corresponding Vortex `ListingTable` provider.
///
/// ## Concurrency Model
///
/// The catalog uses a `SQLite` metastore in WAL mode, which allows:
/// - Multiple concurrent readers
/// - One writer at a time (serialized by the backend)
///
/// The backend handles locking and concurrency automatically.
pub struct CayenneCatalog {
    connection_string: String,
    metastore: MetastoreImpl,
}

/// The snapshot a rewrite replaces and the files of it the rewrite read, as a
/// commit that replaces it checks them ([`MetadataCatalog::set_current_snapshot`]).
#[derive(Clone, Copy, Debug)]
pub struct ReplacedSnapshot<'a> {
    /// The snapshot the rewrite was built from.
    pub snapshot_id: &'a str,
    /// The files of it the rewrite read, as its manifest names them; `None`
    /// for a rewrite that does not keep the snapshot's rows.
    pub read_files: Option<&'a [String]>,
}

impl ReplacedSnapshot<'_> {
    /// Fails with [`CatalogError::SnapshotReplaced`] unless `table_id` still
    /// points at the snapshot, and with [`CatalogError::SnapshotFilesChanged`]
    /// when the snapshot's manifest names a file with rows outside the read
    /// set, both read inside `txn`, so they commit with the caller's change.
    async fn ensure_in_txn(
        self,
        txn: &dyn MetastoreTransaction,
        table_id: &str,
    ) -> CatalogResult<()> {
        CayenneCatalog::ensure_current_snapshot_in_txn(txn, table_id, self.snapshot_id).await?;
        if let Some(read) = self.read_files {
            CayenneCatalog::ensure_snapshot_files_read_in_txn(
                txn,
                table_id,
                self.snapshot_id,
                read,
            )
            .await?;
        }
        Ok(())
    }
}

/// The snapshot a datalake move replaces and what the move read of the table
/// ([`MetadataCatalog::commit_overwrite_to_cold`]).
#[derive(Clone, Copy, Debug)]
pub struct MovedSnapshot<'a> {
    /// The snapshot the move read.
    pub snapshot_id: &'a str,
    /// What the move read; `None` checks only that the table still points at
    /// the snapshot.
    pub read: Option<DatalakeMoveRead<'a>>,
}

impl MovedSnapshot<'_> {
    /// [`ReplacedSnapshot::ensure_in_txn`] over the files the move read, then
    /// fails with [`CatalogError::UnreadTableState`] when the table holds a
    /// protected snapshot or an inline entry the move did not read, every check
    /// read inside `txn`, so they commit with the caller's change.
    async fn ensure_in_txn(
        self,
        txn: &dyn MetastoreTransaction,
        table_id: &str,
    ) -> CatalogResult<()> {
        ReplacedSnapshot {
            snapshot_id: self.snapshot_id,
            read_files: self.read.map(|read| read.files),
        }
        .ensure_in_txn(txn, table_id)
        .await?;
        let Some(read) = self.read else {
            return Ok(());
        };
        for (state, sql, read) in [
            (
                ClearedTableState::ProtectedSnapshot,
                "SELECT COUNT(*), MIN(snapshot_id) FROM cayenne_snapshot_sequence \
                 WHERE table_id = ?1 AND snapshot_id NOT IN (SELECT value FROM json_each(?2))",
                read.protected_snapshots,
            ),
            (
                ClearedTableState::InlineEntry,
                "SELECT COUNT(*), MIN(inlined_id) FROM cayenne_inlined_data \
                 WHERE table_id = ?1 AND inlined_id NOT IN (SELECT value FROM json_each(?2))",
                read.inlined,
            ),
        ] {
            let read_json = serde_json::to_string(read).map_err(|e| {
                CatalogError::InvalidOperationNoSource {
                    message: format!("Failed to encode the {state} ids a datalake move read: {e}"),
                }
            })?;
            let values = txn
                .query_row_values(QueryRowParams {
                    sql,
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(read_json),
                    ],
                })
                .await?;
            if i64::from_value(metastore_value_at(&values, 0)?)? != 0 {
                return Err(CatalogError::UnreadTableState {
                    table_id: table_id.to_string(),
                    state,
                    id: String::from_value(metastore_value_at(&values, 1)?)?,
                });
            }
        }
        #[cfg(test)]
        crate::catalog::run_after_snapshot_check_hook(
            crate::catalog::SnapshotCheck::TableStateRead,
        )
        .await;
        Ok(())
    }
}

impl CayenneCatalog {
    /// Create a new Cayenne catalog over the `SQLite` metastore at
    /// `connection_string`: a `sqlite://path` URL or a bare path.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::UnsupportedMetastoreScheme`] for a URL with any
    /// scheme other than `sqlite://`.
    pub fn new(connection_string: impl Into<String>) -> CatalogResult<Self> {
        let connection_string = connection_string.into();
        if let Some((scheme, _)) = connection_string.split_once("://")
            && scheme != "sqlite"
        {
            return Err(CatalogError::UnsupportedMetastoreScheme {
                scheme: scheme.to_string(),
            });
        }
        let metastore = MetastoreImpl::sqlite(SqliteMetastore::new(&connection_string));

        Ok(Self {
            connection_string,
            metastore,
        })
    }

    /// Number of metastore query / execute / begin operations this catalog has
    /// issued. Tests and benches use this to prove a scan-view cache hit does
    /// not round-trip the metastore. WAL checkpoint, vacuum, and shutdown are
    /// not counted (maintenance, not scan-path I/O).
    #[must_use]
    pub fn metastore_query_count(&self) -> u64 {
        self.metastore.query_count()
    }

    /// Get the database file path from the connection string.
    fn db_path(&self) -> &str {
        self.connection_string
            .strip_prefix("sqlite://")
            .unwrap_or(&self.connection_string)
    }

    /// Perform catalog shutdown maintenance tasks.
    ///
    /// Runs a WAL checkpoint and `PRAGMA optimize` to ensure the catalog is in
    /// a clean state before shutdown, preventing large WAL files from lingering
    /// between runs.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError`] if the catalog cannot be opened or if the
    /// maintenance pragma statements fail to execute.
    pub async fn shutdown(&self) -> CatalogResult<()> {
        self.metastore.shutdown().await
    }

    /// Open a transaction on the underlying metastore.
    ///
    /// The backend sends its own BEGIN statement (`BEGIN IMMEDIATE`). The returned
    /// handle owns
    /// exclusive access to the connection until `commit` or `rollback` is
    /// called, or the handle is dropped (which auto-rolls-back).
    ///
    /// Used by the cross-partition coordinator (issue #10125) to batch every
    /// partition's [`Self::commit_compaction_in_txn`] call inside a single
    /// transaction. Single-partition callers should prefer the higher-level
    /// [`MetadataCatalog::commit_compaction`].
    ///
    /// # Errors
    ///
    /// Returns an error if the backend cannot begin a transaction (e.g.
    /// connection failure, busy timeout).
    pub async fn begin_transaction(&self) -> CatalogResult<Box<dyn MetastoreTransaction>> {
        self.metastore.begin_transaction().await
    }

    /// Persist `schema` for `table_id`. When `drop_statistics` is true, also
    /// drop table, snapshot-file, and cold-tier statistics in the same
    /// transaction so a decimal scale change cannot decode leftover unscaled
    /// min/max with the new scale.
    async fn persist_table_schema(
        &self,
        table_id: &str,
        schema: &arrow_schema::SchemaRef,
        drop_statistics: bool,
    ) -> CatalogResult<()> {
        let schema_json = serialize_schema_ipc_base64(schema.as_ref())?;
        let schema_err = |source: CatalogError| CatalogError::InvalidOperation {
            message: format!("Failed to update schema for table {table_id}"),
            source: Box::new(source),
        };
        if !drop_statistics {
            return self
                .metastore
                .execute_helper(ExecuteParams {
                    sql: "UPDATE cayenne_table SET schema_json = ?1 WHERE table_id = ?2",
                    params: vec![
                        MetastoreValue::Text(schema_json),
                        MetastoreValue::Text(table_id.to_string()),
                    ],
                })
                .await
                .map_err(schema_err);
        }

        let txn = self.begin_transaction().await?;
        let table_id_owned = table_id.to_string();
        txn.execute(ExecuteParams {
            sql: "UPDATE cayenne_table SET schema_json = ?1 WHERE table_id = ?2",
            params: vec![
                MetastoreValue::Text(schema_json),
                MetastoreValue::Text(table_id_owned.clone()),
            ],
        })
        .await
        .map_err(schema_err)?;
        txn.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_table_statistics WHERE table_id = ?1",
            params: vec![MetastoreValue::Text(table_id_owned.clone())],
        })
        .await?;
        txn.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_snapshot_file_statistics WHERE table_id = ?1",
            params: vec![MetastoreValue::Text(table_id_owned.clone())],
        })
        .await?;
        txn.execute(ExecuteParams {
            sql: "UPDATE cayenne_cold_tier_file SET statistics_blob = ?1 WHERE table_id = ?2",
            params: vec![
                MetastoreValue::Blob(Vec::new()),
                MetastoreValue::Text(table_id_owned),
            ],
        })
        .await?;
        txn.commit().await?;
        tracing::debug!(
            table_id,
            "Dropped persisted statistics during a logical schema change"
        );
        Ok(())
    }

    /// Return the durable current-snapshot pointer for a table ID.
    ///
    /// Cross-partition recovery uses this catalog-only lookup before all
    /// partition providers are necessarily open. The pointer is the global
    /// commit decision; provider-local state must not be used to infer it.
    ///
    /// # Errors
    ///
    /// Returns an error if the table does not exist or the metastore query fails.
    pub async fn current_snapshot_id_for_table(&self, table_id: &str) -> CatalogResult<String> {
        self.metastore
            .query_row_helper(
                QueryRowParams {
                    sql: "SELECT current_snapshot_id FROM cayenne_table WHERE table_id = ?1",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| row.get_string(0),
            )
            .await
    }

    /// Atomically point multiple tables at snapshots cloned from their current
    /// ones, and invalidate statistics derived from the previous snapshots.
    ///
    /// A position delete names its data file by path, so those of the previous
    /// snapshot's files are pointed at the clones, which keep the file names.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid identifiers, missing tables, or metastore failures.
    pub async fn set_current_snapshots_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        snapshots: &[(&str, &str)],
    ) -> CatalogResult<()> {
        for (table_id, snapshot_id) in snapshots {
            if uuid::Uuid::parse_str(table_id).is_err()
                || uuid::Uuid::parse_str(snapshot_id).is_err()
            {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Invalid table or snapshot UUID in cross-partition append: table_id={table_id}, snapshot_id={snapshot_id}"
                    ),
                });
            }
            let current_values = txn
                .query_row_values(QueryRowParams {
                    sql: "SELECT COUNT(*), MAX(current_snapshot_id) FROM cayenne_table WHERE table_id = ?1",
                    params: vec![MetastoreValue::Text((*table_id).to_string())],
                })
                .await?;
            let count = i64::from_value(metastore_value_at(&current_values, 0)?)?;
            if count != 1 {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Expected exactly one Cayenne table for cross-partition append table_id={table_id}, found {count}"
                    ),
                });
            }
            let previous_snapshot_id = String::from_value(metastore_value_at(&current_values, 1)?)?;
            txn.execute(ExecuteParams {
                sql: "UPDATE cayenne_delete_file \
                      SET source_data_file_path = replace(source_data_file_path, ?1, ?2) \
                      WHERE table_id = ?3 AND instr(source_data_file_path, ?1) > 0",
                params: vec![
                    MetastoreValue::Text(format!("/{previous_snapshot_id}/")),
                    MetastoreValue::Text(format!("/{snapshot_id}/")),
                    MetastoreValue::Text((*table_id).to_string()),
                ],
            })
            .await?;
            txn.execute(ExecuteParams {
                sql: "UPDATE cayenne_table SET current_snapshot_id = ?1 WHERE table_id = ?2",
                params: vec![
                    MetastoreValue::Text((*snapshot_id).to_string()),
                    MetastoreValue::Text((*table_id).to_string()),
                ],
            })
            .await?;
            // Exact table statistics are snapshot state: after the pointer
            // advances they no longer describe the visible rows. Delete them in
            // this SAME transaction so a crash immediately after commit cannot
            // reopen the new snapshot with the old snapshot's exact count (which
            // DataFusion may substitute directly into COUNT(*)).
            txn.execute(ExecuteParams {
                sql: "DELETE FROM cayenne_table_statistics WHERE table_id = ?1",
                params: vec![MetastoreValue::Text((*table_id).to_string())],
            })
            .await?;
        }
        Ok(())
    }

    /// Delete a table's persisted exact statistics inside a caller-owned
    /// transaction whose commit adds rows to the table without moving its
    /// current snapshot. They no longer describe the visible rows, and
    /// `DataFusion` may substitute an exact count directly into `COUNT(*)`.
    ///
    /// # Errors
    ///
    /// Returns an error if the statement fails.
    pub async fn clear_table_statistics_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
    ) -> CatalogResult<()> {
        txn.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_table_statistics WHERE table_id = ?1",
            params: vec![MetastoreValue::Text(table_id.to_string())],
        })
        .await?;
        Ok(())
    }

    /// Apply one deferred on-conflict payload in a caller-owned transaction.
    /// The caller commits this together with all participating snapshot pointers.
    ///
    /// # Errors
    ///
    /// Returns an error if payload validation or any transactional mutation fails.
    pub async fn apply_prepared_on_conflict_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        prepared: &mut crate::provider::on_conflict::PreparedOnConflictDeletionPublish,
    ) -> CatalogResult<()> {
        let Some(payload) = prepared.durable_payload.as_mut() else {
            return Ok(());
        };
        Self::apply_prepared_on_conflict_payload_in_txn(
            txn,
            payload,
            &prepared.target_snapshot_id,
            prepared.snapshot_sequence,
            prepared.insert_sequence,
        )
        .await
    }

    async fn apply_prepared_on_conflict_payload_in_txn(
        txn: &mut dyn MetastoreTransaction,
        payload: &mut crate::provider::on_conflict::PreparedOnConflictDurablePayload,
        target_snapshot_id: &str,
        snapshot_sequence: i64,
        insert_sequence: Option<i64>,
    ) -> CatalogResult<()> {
        stamp_on_conflict_delete_files(
            &payload.table_id,
            &mut payload.delete_files,
            payload.insert_pk_bytes.len(),
            insert_sequence,
        )?;
        Self::write_on_conflict_rows_in_txn(
            txn,
            &payload.table_id,
            &payload.delete_files,
            payload.inline_tombstone.as_ref(),
            &payload.pending_durable_flips,
            target_snapshot_id,
            snapshot_sequence,
        )
        .await
    }

    /// Write an on-conflict publication's rows, its delete files already
    /// stamped by [`stamp_on_conflict_delete_files`].
    async fn write_on_conflict_rows_in_txn(
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        delete_files: &[DeleteFile],
        inline_tombstone: Option<&InlinedDelete>,
        pending_durable_flips: &[String],
        target_snapshot_id: &str,
        snapshot_sequence: i64,
    ) -> CatalogResult<()> {
        const MAX_PARAMS: usize = 32_000;

        for chunk in delete_files.chunks(MAX_PARAMS / 10) {
            let (sql, params) = Self::build_insert_delete_files_chunk_sql(chunk)?;
            txn.execute(ExecuteParams { sql: &sql, params }).await?;
        }
        txn.execute(ExecuteParams {
            sql: SNAPSHOT_SEQUENCE_UPSERT_SQL,
            params: vec![
                MetastoreValue::Text(table_id.to_string()),
                MetastoreValue::Text(target_snapshot_id.to_string()),
                MetastoreValue::Integer(snapshot_sequence),
            ],
        })
        .await?;
        if let Some(tombstone) = inline_tombstone {
            txn.execute(ExecuteParams {
                // An exact replay is a no-op, including an ambiguous-commit
                // retry after the first transaction actually committed. A
                // mismatched payload deliberately assigns NULL to the NOT NULL
                // `table_id` column so the transaction fails instead of
                // accepting conflicting metadata for the same tombstone ID.
                sql: "INSERT INTO cayenne_inlined_delete (inlined_id, table_id, delete_ipc, delete_count, sequence_number, published) VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(inlined_id) DO UPDATE SET table_id = CASE WHEN cayenne_inlined_delete.table_id = excluded.table_id AND cayenne_inlined_delete.delete_ipc = excluded.delete_ipc AND cayenne_inlined_delete.delete_count = excluded.delete_count AND cayenne_inlined_delete.sequence_number = excluded.sequence_number AND cayenne_inlined_delete.published = excluded.published THEN cayenne_inlined_delete.table_id ELSE NULL END",
                params: vec![
                    MetastoreValue::Text(tombstone.inlined_id.clone()),
                    MetastoreValue::Text(tombstone.table_id.clone()),
                    MetastoreValue::Blob(tombstone.delete_ipc.clone()),
                    MetastoreValue::Integer(tombstone.delete_count),
                    MetastoreValue::Integer(tombstone.sequence_number),
                    MetastoreValue::Integer(i64::from(tombstone.published)),
                ],
            })
            .await?;
        }
        for inlined_id in pending_durable_flips {
            txn.execute(ExecuteParams {
                sql: "UPDATE cayenne_inlined_delete SET published = 1 WHERE table_id = ?1 AND inlined_id = ?2",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(inlined_id.clone()),
                ],
            })
            .await?;
        }
        Ok(())
    }

    /// Replace one snapshot's exact manifest inside the caller-owned transaction.
    ///
    /// # Errors
    ///
    /// Returns an error if a manifest row targets another table/snapshot or a
    /// metastore mutation fails.
    pub async fn replace_snapshot_files_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()> {
        if let Some(file) = files
            .iter()
            .find(|file| file.table_id != table_id || file.snapshot_id != snapshot_id)
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "Snapshot manifest row does not match target {table_id}/{snapshot_id}: {}/{}",
                    file.table_id, file.snapshot_id
                ),
            });
        }
        txn.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_snapshot_file WHERE table_id = ?1 AND snapshot_id = ?2",
            params: vec![
                MetastoreValue::Text(table_id.to_string()),
                MetastoreValue::Text(snapshot_id.to_string()),
            ],
        })
        .await?;
        txn.execute_many(
            SNAPSHOT_FILE_INSERT_SQL,
            files.iter().map(snapshot_file_params).collect(),
        )
        .await
    }

    async fn existing_delete_file_record(
        &self,
        table_id: &str,
        path: &str,
    ) -> CatalogResult<Option<ExistingDeleteFileRecord>> {
        let records = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT delete_file_id, path_is_relative, format, delete_count,
                              file_size_bytes, source_data_file_path, sequence_number, reinsert_sequence
                    FROM cayenne_delete_file
                    WHERE table_id = ?1 AND path = ?2
                    ORDER BY delete_file_id DESC
                    LIMIT 1
                ",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(path.to_string()),
                    ],
                },
                |row| {
                    Ok(ExistingDeleteFileRecord {
                        delete_file_id: row.get_string(0)?,
                        path_is_relative: row.get_bool(1)?,
                        format: row.get_string(2)?,
                        delete_count: row.get_i64(3)?,
                        file_size_bytes: row.get_i64(4)?,
                        source_data_file_path: row.get_optional_string(5)?,
                        sequence_number: row.get_optional_i64(6)?.unwrap_or(0),
                        reinsert_sequence: row.get_optional_i64(7)?,
                    })
                },
            )
            .await?;

        Ok(records.into_iter().next())
    }

    async fn validate_existing_delete_file_if_present_in_transaction(
        tx: &dyn MetastoreTransaction,
        delete_file: &DeleteFile,
    ) -> CatalogResult<()> {
        // The failing `ON CONFLICT DO UPDATE` path uses SQLite's default ABORT
        // conflict mode: the statement is rolled back, but the transaction stays
        // open for this validation read.
        let count_values = tx
            .query_row_values(QueryRowParams {
                sql: r"
                    SELECT COUNT(*)
                    FROM cayenne_delete_file
                    WHERE table_id = ?1 AND path = ?2
                ",
                params: vec![
                    MetastoreValue::Text(delete_file.table_id.clone()),
                    MetastoreValue::Text(delete_file.path.clone()),
                ],
            })
            .await?;
        let existing_count = i64::from_value(metastore_value_at(&count_values, 0)?)?;
        if existing_count == 0 {
            return Ok(());
        }

        let record_values = tx
            .query_row_values(QueryRowParams {
                sql: r"
                    SELECT delete_file_id, path_is_relative, format, delete_count,
                          file_size_bytes, source_data_file_path, sequence_number, reinsert_sequence
                    FROM cayenne_delete_file
                    WHERE table_id = ?1 AND path = ?2
                    ORDER BY delete_file_id DESC
                    LIMIT 1
                ",
                params: vec![
                    MetastoreValue::Text(delete_file.table_id.clone()),
                    MetastoreValue::Text(delete_file.path.clone()),
                ],
            })
            .await?;
        let existing_record = existing_delete_file_record_from_values(&record_values)?;
        validate_existing_delete_file_record(delete_file, &existing_record)
    }

    /// Fail with [`CatalogError::SnapshotReplaced`] unless `table_id` still points
    /// at `replaced_snapshot_id`. Read inside the caller's transaction, so the
    /// check and the pointer swap after it commit together: a replacement that
    /// commits in between conflicts with this transaction instead of being
    /// overwritten by it.
    async fn ensure_current_snapshot_in_txn(
        txn: &dyn MetastoreTransaction,
        table_id: &str,
        replaced_snapshot_id: &str,
    ) -> CatalogResult<()> {
        let values = txn
            .query_row_values(QueryRowParams {
                sql: "SELECT current_snapshot_id FROM cayenne_table WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await?;
        let current = String::from_value(metastore_value_at(&values, 0)?)?;
        if current != replaced_snapshot_id {
            return Err(CatalogError::SnapshotReplaced {
                table_id: table_id.to_string(),
                replaced: replaced_snapshot_id.to_string(),
                current,
            });
        }
        #[cfg(test)]
        crate::catalog::run_after_snapshot_check_hook(crate::catalog::SnapshotCheck::Current).await;
        Ok(())
    }

    /// Name the files of a publication that joins its table's current snapshot
    /// ([`crate::catalog::CatalogPublication::joins_current_snapshot`]) in that
    /// snapshot's manifest, and mark the table's persisted row count inexact, as it
    /// does not count their rows.
    async fn add_files_to_current_snapshot_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        publication: &crate::catalog::CatalogPublication<'_>,
    ) -> CatalogResult<()> {
        let (table_id, snapshot_id) = (publication.table_id, publication.snapshot_id);
        if publication.files.is_empty()
            || publication
                .files
                .iter()
                .any(|file| file.table_id != table_id || file.snapshot_id != snapshot_id)
            || !publication.delete_files.is_empty()
            || !publication.insert_pk_bytes.is_empty()
            || publication.inline_tombstone.is_some()
            || !publication.pending_durable_flips.is_empty()
            || !publication.dirty_pk_bytes.is_empty()
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "A publication that joins the current snapshot {table_id}/{snapshot_id} must carry the files it adds there and nothing else"
                ),
            });
        }
        Self::ensure_current_snapshot_in_txn(txn, table_id, snapshot_id).await?;
        for file in publication.files {
            txn.execute(ExecuteParams {
                sql: SNAPSHOT_FILE_UPSERT_SQL,
                params: snapshot_file_params(file),
            })
            .await?;
        }
        // Kept rather than deleted: the write's maintenance adds its rows to the
        // stored count, and without one would count from zero.
        txn.execute(ExecuteParams {
            sql: "UPDATE cayenne_table_statistics SET num_rows_exact = 0 WHERE table_id = ?1",
            params: vec![MetastoreValue::Text(table_id.to_string())],
        })
        .await?;
        Ok(())
    }

    /// Fails with [`CatalogError::SnapshotFilesChanged`] when the manifest of
    /// `snapshot_id`, as `txn` reads it, names a file of nonzero size outside
    /// `read` (as [`crate::catalog::ensure_snapshot_files_read`]). The
    /// metastore finds such a file from `read` passed as one JSON array, so the
    /// check binds one parameter however many files the snapshot holds.
    async fn ensure_snapshot_files_read_in_txn(
        txn: &dyn MetastoreTransaction,
        table_id: &str,
        snapshot_id: &str,
        read: &[String],
    ) -> CatalogResult<()> {
        let read_json =
            serde_json::to_string(read).map_err(|e| CatalogError::InvalidOperationNoSource {
                message: format!("Failed to encode the files a rewrite read: {e}"),
            })?;
        let values = txn
            .query_row_values(QueryRowParams {
                sql: "SELECT COUNT(*), MIN(file_path) FROM cayenne_snapshot_file \
                      WHERE table_id = ?1 AND snapshot_id = ?2 AND file_size_bytes > 0 \
                      AND file_path NOT IN (SELECT value FROM json_each(?3))",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(snapshot_id.to_string()),
                    MetastoreValue::Text(read_json),
                ],
            })
            .await?;
        if i64::from_value(metastore_value_at(&values, 0)?)? == 0 {
            #[cfg(test)]
            crate::catalog::run_after_snapshot_check_hook(crate::catalog::SnapshotCheck::FilesRead)
                .await;
            return Ok(());
        }
        Err(CatalogError::SnapshotFilesChanged {
            table_id: table_id.to_string(),
            snapshot_id: snapshot_id.to_string(),
            file: String::from_value(metastore_value_at(&values, 1)?)?,
        })
    }

    /// The statements of one [`MetadataCatalog::set_current_snapshot`] attempt:
    /// fail with [`CatalogError::SnapshotReplaced`] unless `table_id` still points
    /// at `replaced_snapshot_id`, then point it at `new_snapshot_id`.
    async fn swap_current_snapshot_in_txn(
        txn: &dyn MetastoreTransaction,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
    ) -> CatalogResult<()> {
        Self::ensure_current_snapshot_in_txn(txn, table_id, replaced_snapshot_id).await?;
        txn.execute(ExecuteParams {
            sql: "UPDATE cayenne_table SET current_snapshot_id = ?1 WHERE table_id = ?2",
            params: vec![
                MetastoreValue::Text(new_snapshot_id.to_string()),
                MetastoreValue::Text(table_id.to_string()),
            ],
        })
        .await
        .map_err(|e| CatalogError::FailedToSetCurrentSnapshot {
            source: Box::new(e),
        })
    }

    /// Delete the rows of `table_id` whose `inlined_id` is one of `inlined_ids`
    /// in the inline table `delete_sql` names, inside `txn`, with `delete_sql`
    /// binding the table id as `?1` and one id as `?2`. One prepared statement
    /// runs for every id ([`MetastoreTransaction::execute_many`]) rather than a
    /// statement per id: a transaction holds the metastore's write lock while
    /// its statements are sent one at a time, and an inline flush removes every
    /// entry it captured, typically dozens.
    async fn delete_inlined_ids_in_txn(
        txn: &dyn MetastoreTransaction,
        delete_sql: &str,
        table_id: &str,
        inlined_ids: &[String],
    ) -> CatalogResult<()> {
        if inlined_ids.is_empty() {
            return Ok(());
        }
        txn.execute_many(
            delete_sql,
            inlined_ids
                .iter()
                .map(|inlined_id| {
                    vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(inlined_id.clone()),
                    ]
                })
                .collect(),
        )
        .await
    }

    /// The statements of one [`MetadataCatalog::commit_inlined_mutation`]
    /// attempt: rewrite `updated_data`, delete `deleted_inlined_ids`, and insert
    /// `data` stamped with `assigned_sequence`.
    async fn apply_inlined_mutation_in_txn(
        txn: &dyn MetastoreTransaction,
        table_id: &str,
        updated_data: &[InlinedData],
        deleted_inlined_ids: &[String],
        data: &[InlinedData],
        assigned_sequence: i64,
    ) -> CatalogResult<()> {
        ensure_raw_inline_entries(updated_data.iter().chain(data))?;
        for updated in updated_data {
            txn.execute(ExecuteParams {
                sql: UPDATE_INLINED_DATA_SQL,
                params: vec![
                    MetastoreValue::Blob(updated.data_ipc.clone()),
                    MetastoreValue::Integer(updated.record_count),
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(updated.inlined_id.clone()),
                ],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to execute inline mutation transaction".to_string(),
                source: Box::new(e),
            })?;
        }

        Self::delete_inlined_ids_in_txn(
            txn,
            DELETE_INLINED_DATA_BY_ID_SQL,
            table_id,
            deleted_inlined_ids,
        )
        .await
        .map_err(|e| CatalogError::InvalidOperation {
            message: "Failed to execute inline mutation transaction".to_string(),
            source: Box::new(e),
        })?;

        for data_entry in data {
            // Lever B2: stamp the caller-allocated sequence directly, replacing
            // the prior correlated subquery read of the DB counter (which no
            // longer moves inside this txn). Cloned per attempt so a retry
            // re-binds the same row against the unchanged pre-state.
            let (_inlined_id, insert) =
                inlined_data_insert(data_entry.clone(), table_id, assigned_sequence);
            txn.execute(insert)
                .await
                .map_err(|e| CatalogError::InvalidOperation {
                    message: "Failed to execute inline mutation transaction".to_string(),
                    source: Box::new(e),
                })?;
        }
        Ok(())
    }

    /// [`Self::apply_inlined_mutation_in_txn`]'s statements, in its order, then
    /// the `delete_files` rows, for [`MetastoreBackend::execute_in_transaction`]:
    /// built once, taking the payloads by value, so every attempt binds the same
    /// rows against the unchanged pre-state without copying them.
    fn inlined_mutation_statements(
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        data: Vec<InlinedData>,
        assigned_sequence: i64,
        delete_files: &[DeleteFile],
    ) -> CatalogResult<Arc<[ExecuteParams<'static>]>> {
        refuse_inline_deletion_vectors(delete_files)?;
        let updates = updated_data.into_iter().map(|updated| ExecuteParams {
            sql: UPDATE_INLINED_DATA_SQL,
            params: vec![
                MetastoreValue::Blob(updated.data_ipc),
                MetastoreValue::Integer(updated.record_count),
                MetastoreValue::Text(table_id.to_string()),
                MetastoreValue::Text(updated.inlined_id),
            ],
        });
        let deletes = deleted_inlined_ids
            .into_iter()
            .map(|inlined_id| ExecuteParams {
                sql: DELETE_INLINED_DATA_BY_ID_SQL,
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(inlined_id),
                ],
            });
        let inserts = data
            .into_iter()
            .map(|data_entry| inlined_data_insert(data_entry, table_id, assigned_sequence).1);
        let delete_files = delete_files.iter().map(|delete_file| ExecuteParams {
            sql: &DELETE_FILE_INSERT_SQL,
            params: delete_file_params(delete_file),
        });
        Ok(updates
            .chain(deletes)
            .chain(inserts)
            .chain(delete_files)
            .collect())
    }

    /// Apply a compaction commit's catalog mutations inside the caller's
    /// `MetastoreTransaction`, without opening a new transaction.
    ///
    /// This is the building block for cross-partition atomic commits
    /// (issue #10125): the coordinator opens one transaction via
    /// [`Self::begin_transaction`], calls this method for every participating
    /// partition, then commits the transaction once. Either every partition's
    /// snapshot pointer advances or none do.
    ///
    /// The mutations and their order match
    /// [`MetadataCatalog::commit_compaction`]:
    ///
    /// 1. `DELETE FROM cayenne_delete_file       WHERE table_id = ?`
    /// 2. `DELETE FROM cayenne_insert_record     WHERE table_id = ?`
    /// 3. `DELETE FROM cayenne_snapshot_sequence WHERE table_id = ?`
    /// 4. `UPDATE cayenne_table SET current_snapshot_id = ? WHERE table_id = ?`
    ///
    /// Caller owns transaction lifecycle: `commit` and retry-on-conflict are
    /// the coordinator's responsibility. This method does not retry — a
    /// `SQLITE_BUSY` / write-conflict on the borrowed transaction is surfaced
    /// to the caller so it can roll back and retry the entire cross-partition
    /// batch.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::InvalidOperationNoSource`] if either UUID is
    /// malformed (validated to prevent SQL injection — both values are
    /// interpolated into the batch SQL).
    /// Returns [`CatalogError::FailedToSetCurrentSnapshot`] if the
    /// `execute_batch` call against the borrowed transaction fails.
    pub async fn commit_compaction_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
    ) -> CatalogResult<()> {
        // Validate that IDs are well-formed UUIDs to prevent SQL injection.
        // Both values are generated internally via uuid::Uuid::now_v7(), but
        // we enforce the invariant here since they are interpolated into
        // batch SQL.
        for (name, value) in [("table_id", table_id), ("new_snapshot_id", new_snapshot_id)] {
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!("{name} is not a valid UUID: {value}"),
                });
            }
        }
        Self::ensure_current_snapshot_in_txn(&*txn, table_id, replaced_snapshot_id).await?;

        let table_id_literal = sql_text_literal(table_id);
        // `cayenne_insert_record.table_id` is a raw-UUID-bytes BLOB, so it must
        // be matched with a BLOB literal, not the TEXT literal the other tables
        // use (a TEXT literal never equals a BLOB in SQLite).
        let insert_record_table_id_literal = insert_record_table_id_blob_literal(table_id);
        let new_snapshot_id_literal = sql_text_literal(new_snapshot_id);
        let batch_sql = format!(
            "DELETE FROM cayenne_delete_file WHERE table_id = {table_id_literal}; \
             DELETE FROM cayenne_insert_record WHERE table_id = {insert_record_table_id_literal}; \
             DELETE FROM cayenne_snapshot_sequence WHERE table_id = {table_id_literal}; \
             UPDATE cayenne_table SET current_snapshot_id = {new_snapshot_id_literal} WHERE table_id = {table_id_literal};"
        );

        txn.execute_batch(&batch_sql)
            .await
            .map_err(|e| CatalogError::FailedToSetCurrentSnapshot {
                source: Box::new(e),
            })
    }

    /// Sequence-fenced counterpart of [`Self::commit_compaction_in_txn`].
    ///
    /// Clears only delete files / insert records with `sequence_number <=
    /// cutoff` and only the protected snapshots named in
    /// `protected_snapshot_ids_to_clear`, then advances the snapshot pointer.
    /// Same statement order as the wholesale version for crash-safety parity.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::InvalidOperationNoSource`] if `table_id`,
    /// `new_snapshot_id`, or any id in `protected_snapshot_ids_to_clear` is not a
    /// valid UUID (they are interpolated into the batch SQL).
    /// Returns [`CatalogError::FailedToSetCurrentSnapshot`] if the `execute_batch`
    /// call against the borrowed transaction fails, and the errors of
    /// [`ReplacedSnapshot::ensure_in_txn`].
    pub async fn commit_compaction_fenced_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        replaced: ReplacedSnapshot<'_>,
        new_snapshot_id: &str,
        clear: crate::catalog::TombstoneClear<'_>,
        protected_snapshot_ids_to_clear: &[String],
    ) -> CatalogResult<()> {
        // Validate all interpolated UUIDs (table id, new snapshot id, every
        // protected snapshot id and every listed delete file id) to prevent SQL
        // injection. A cutoff is an i64 and is interpolated as a bare integer
        // literal (no injection surface).
        for (name, value) in [("table_id", table_id), ("new_snapshot_id", new_snapshot_id)] {
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!("{name} is not a valid UUID: {value}"),
                });
            }
        }
        for id in protected_snapshot_ids_to_clear {
            if uuid::Uuid::parse_str(id).is_err() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!("protected snapshot id is not a valid UUID: {id}"),
                });
            }
        }
        if let crate::catalog::TombstoneClear::DeleteFiles { retire, relink } = clear {
            for id in retire.iter().chain(relink.iter().map(|(id, _)| id)) {
                if uuid::Uuid::parse_str(id).is_err() {
                    return Err(CatalogError::InvalidOperationNoSource {
                        message: format!("delete file id is not a valid UUID: {id}"),
                    });
                }
            }
        }
        replaced.ensure_in_txn(&*txn, table_id).await?;

        let table_id_literal = sql_text_literal(table_id);
        let insert_record_table_id_literal = insert_record_table_id_blob_literal(table_id);
        let new_snapshot_id_literal = sql_text_literal(new_snapshot_id);

        // Clear only the protected snapshots that were folded into this rewrite.
        // An empty set means none existed at fence-capture time, so emit no
        // snapshot-sequence DELETE (an `IN ()` clause is invalid SQL, and there
        // is nothing to clear).
        let snapshot_sequence_delete = if protected_snapshot_ids_to_clear.is_empty() {
            String::new()
        } else {
            let id_list = protected_snapshot_ids_to_clear
                .iter()
                .map(|id| sql_text_literal(id))
                .collect::<Vec<_>>()
                .join(", ");
            // CAS guard, the counterpart of `swap_protected_snapshots_in_txn`'s:
            // every protected snapshot this rewrite folded must still be
            // registered. The rewrite's output already holds their rows, so if a
            // concurrent writer swapped one for a merged snapshot (or removed it)
            // after the rewrite captured its fence, the snapshot that replaced it
            // would stay registered beside the output and its rows would be read
            // twice. A second provider instance for the same table is one way that
            // happens — its `compaction_lock` is its own, so nothing in memory
            // serializes its protected-snapshot merge against this rewrite — and
            // a retention delete that empties a protected snapshot is another.
            let folded = protected_snapshot_ids_to_clear.len();
            let count_values = txn
                .query_row_values(QueryRowParams {
                    sql: &format!(
                        "SELECT COUNT(*) FROM cayenne_snapshot_sequence \
                         WHERE table_id = {table_id_literal} AND snapshot_id IN ({id_list})"
                    ),
                    params: vec![],
                })
                .await?;
            let registered =
                usize::try_from(i64::from_value(metastore_value_at(&count_values, 0)?)?)
                    .unwrap_or(0);
            if registered != folded {
                return Err(CatalogError::ProtectedSnapshotsReplaced {
                    table_id: table_id.to_string(),
                    folded,
                    missing: folded.saturating_sub(registered),
                });
            }
            format!(
                "DELETE FROM cayenne_snapshot_sequence \
                 WHERE table_id = {table_id_literal} AND snapshot_id IN ({id_list}); "
            )
        };

        let tombstone_delete = match clear {
            crate::catalog::TombstoneClear::Through(cutoff) => format!(
                "DELETE FROM cayenne_delete_file \
                   WHERE table_id = {table_id_literal} AND sequence_number <= {cutoff}; \
                 DELETE FROM cayenne_insert_record \
                   WHERE table_id = {insert_record_table_id_literal} AND sequence_number <= {cutoff}; "
            ),
            crate::catalog::TombstoneClear::DeleteFiles { retire, relink } => {
                let retire_statement = (!retire.is_empty()).then(|| {
                    format!(
                        "DELETE FROM cayenne_delete_file \
                           WHERE table_id = {table_id_literal} AND delete_file_id IN ({}); ",
                        retire
                            .iter()
                            .map(|id| sql_text_literal(id))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                });
                retire_statement
                    .into_iter()
                    .chain(relink.iter().map(|(id, data_file_path)| {
                        format!(
                            "UPDATE cayenne_delete_file SET source_data_file_path = {} \
                               WHERE table_id = {table_id_literal} AND delete_file_id = {}; ",
                            sql_text_literal(data_file_path),
                            sql_text_literal(id)
                        )
                    }))
                    .collect::<String>()
            }
        };
        let batch_sql = format!(
            "{tombstone_delete}\
             {snapshot_sequence_delete}\
             UPDATE cayenne_table SET current_snapshot_id = {new_snapshot_id_literal} \
               WHERE table_id = {table_id_literal};"
        );

        txn.execute_batch(&batch_sql)
            .await
            .map_err(|e| CatalogError::FailedToSetCurrentSnapshot {
                source: Box::new(e),
            })
    }

    /// CAS-validate and swap a subset of protected-snapshot sequence rows
    /// inside the caller's `MetastoreTransaction`, without opening a new one.
    ///
    /// Returns `Ok(false)` (and makes no mutation) if any input snapshot is no
    /// longer present in `cayenne_snapshot_sequence` — the caller should roll
    /// back / discard the rewritten output.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::InvalidOperationNoSource`] if any UUID is
    /// malformed, or propagates the metastore error if a statement fails.
    pub async fn swap_protected_snapshots_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        old_snapshot_ids: &[String],
        new_snapshot_id: &str,
        new_sequence_number: i64,
    ) -> CatalogResult<bool> {
        // Validate UUIDs to keep the interpolated batch SQL injection-free.
        // All ids are generated internally via `uuid::Uuid::now_v7()`, but we
        // enforce the invariant here since they are interpolated as SQL literals.
        if uuid::Uuid::parse_str(table_id).is_err() {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!("table_id is not a valid UUID: {table_id}"),
            });
        }
        if uuid::Uuid::parse_str(new_snapshot_id).is_err() {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!("new_snapshot_id is not a valid UUID: {new_snapshot_id}"),
            });
        }
        for id in old_snapshot_ids {
            if uuid::Uuid::parse_str(id).is_err() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!("old_snapshot_id is not a valid UUID: {id}"),
                });
            }
        }

        if old_snapshot_ids.is_empty() {
            return Ok(false);
        }

        let table_id_literal = sql_text_literal(table_id);
        let id_list = old_snapshot_ids
            .iter()
            .map(|id| sql_text_literal(id))
            .collect::<Vec<_>>()
            .join(", ");

        // CAS guard: every input snapshot must still be active. If a concurrent
        // compaction already consumed one of them, abort without mutating.
        let count_sql = format!(
            "SELECT COUNT(*) FROM cayenne_snapshot_sequence \
             WHERE table_id = {table_id_literal} AND snapshot_id IN ({id_list})"
        );
        let count_values = txn
            .query_row_values(QueryRowParams {
                sql: &count_sql,
                params: vec![],
            })
            .await?;
        let existing = i64::from_value(metastore_value_at(&count_values, 0)?)?;
        if existing != i64::try_from(old_snapshot_ids.len()).unwrap_or(i64::MAX) {
            return Ok(false);
        }

        let new_snapshot_id_literal = sql_text_literal(new_snapshot_id);
        // Drop the merged-away inputs' non-authoritative cached rows in the SAME
        // transaction as the roster swap: the `cayenne_snapshot_file` manifest and
        // the `cayenne_snapshot_file_statistics` per-file stats cache. The physical
        // `.vortex` dirs are reclaimed LATER via retire+sweep.
        let batch_sql = format!(
            "DELETE FROM cayenne_snapshot_sequence \
                WHERE table_id = {table_id_literal} AND snapshot_id IN ({id_list}); \
             DELETE FROM cayenne_snapshot_file \
                WHERE table_id = {table_id_literal} AND snapshot_id IN ({id_list}); \
             DELETE FROM cayenne_snapshot_file_statistics \
                WHERE table_id = {table_id_literal} AND snapshot_id IN ({id_list}); \
             INSERT INTO cayenne_snapshot_sequence \
                (table_id, snapshot_id, sequence_number) \
                VALUES ({table_id_literal}, {new_snapshot_id_literal}, {new_sequence_number}) \
                ON CONFLICT(table_id, snapshot_id) DO UPDATE SET sequence_number = excluded.sequence_number;"
        );
        txn.execute_batch(&batch_sql).await?;
        Ok(true)
    }

    /// In-transaction body of [`MetadataCatalog::swap_cold_tier_files`]:
    /// `Ok(false)` with no mutation when a removed file is no longer registered.
    ///
    /// # Errors
    ///
    /// Returns the first failing statement's error (which rolls back the whole
    /// transaction at the caller).
    async fn swap_cold_tier_files_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        removed_file_urls: &[String],
        added: &[ColdTierFile],
    ) -> CatalogResult<bool> {
        if removed_file_urls.is_empty() {
            return Ok(false);
        }
        // CAS guard: every removed file must still be registered. URLs are user
        // paths, so they are bound as parameters, never interpolated.
        for url in removed_file_urls {
            let values = txn
                .query_row_values(QueryRowParams {
                    sql: "SELECT COUNT(*) FROM cayenne_cold_tier_file \
                          WHERE table_id = ?1 AND file_url = ?2",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(url.clone()),
                    ],
                })
                .await?;
            if i64::from_value(metastore_value_at(&values, 0)?)? != 1 {
                return Ok(false);
            }
        }
        for url in removed_file_urls {
            txn.execute(ExecuteParams {
                sql: "DELETE FROM cayenne_cold_tier_file WHERE table_id = ?1 AND file_url = ?2",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(url.clone()),
                ],
            })
            .await?;
        }
        for f in added {
            txn.execute(ExecuteParams {
                sql: COLD_TIER_FILE_UPSERT_SQL,
                params: vec![
                    MetastoreValue::Text(f.table_id.clone()),
                    MetastoreValue::Text(f.file_url.clone()),
                    MetastoreValue::Integer(f.row_count),
                    MetastoreValue::Integer(f.file_size_bytes),
                    MetastoreValue::Integer(f.min_sequence),
                    MetastoreValue::Integer(f.max_sequence),
                    MetastoreValue::Blob(f.statistics_blob.clone()),
                    f.pk_bloom
                        .clone()
                        .map_or(MetastoreValue::Null, MetastoreValue::Blob),
                ],
            })
            .await?;
        }
        Ok(true)
    }

    /// Apply an overwrite commit's catalog mutations inside the caller's
    /// `MetastoreTransaction`, without opening a new transaction.
    ///
    /// Like [`Self::commit_compaction_in_txn`], this is the building block for
    /// cross-partition atomic commits; the coordinator opens one transaction,
    /// calls this method per participating partition, then commits.
    ///
    /// Differs from `commit_compaction_in_txn` in that overwrite REPLACES all
    /// of a table's contents, so anything keyed on the old snapshot must be
    /// dropped atomically with the pointer flip:
    ///
    /// 1. `DELETE FROM cayenne_delete_file       WHERE table_id = ?`
    /// 2. `DELETE FROM cayenne_insert_record     WHERE table_id = ?`
    /// 3. `DELETE FROM cayenne_snapshot_sequence WHERE table_id = ?`
    /// 4. `DELETE FROM cayenne_inlined_data      WHERE table_id = ?`
    /// 5. `DELETE FROM cayenne_inlined_delete    WHERE table_id = ?`
    /// 6. `DELETE FROM cayenne_table_statistics  WHERE table_id = ?`
    /// 7. `DELETE FROM cayenne_pk_index           WHERE table_id = ?`
    /// 8. `UPDATE cayenne_table SET current_snapshot_id = ? WHERE table_id = ?`
    ///
    /// Without (4)-(6) in the same transaction, a crash between the pointer
    /// flip and the (separate, post-commit) clears in `PreparedOverwrite::finish`
    /// would leave the catalog pointing at the new snapshot while inlined
    /// rows from the old snapshot continued to surface in scans (which UNION
    /// the listing table with inlined data) and stale table stats biased
    /// the query planner.
    ///
    /// # Errors
    ///
    /// In-transaction body of [`MetadataCatalog::commit_overwrite_to_cold`]: the
    /// cold-tier graduation's per-attempt work, factored out so the retry loop
    /// mirrors [`Self::commit_overwrite`]. In one transaction it (a) runs the
    /// standard overwrite clear + snapshot flip via
    /// [`Self::commit_overwrite_in_txn`] — which also clears the prior cold
    /// generation's manifest rows — then (b) inserts this graduation's new
    /// cold-file rows.
    ///
    /// Replace-all (a): `cold_files` is the whole new manifest — the files this
    /// promotion wrote from the warm tier plus every cold file it carries
    /// forward — so the prior manifest rows are cleared first and re-registered
    /// from `cold_files`, which keeps a repeated promotion from double-counting.
    ///
    /// `keep` narrows the overwrite clear's deletion-state half: see
    /// [`MetadataCatalog::commit_overwrite_to_cold`]. `moved` is checked first
    /// ([`MovedSnapshot::ensure_in_txn`]).
    ///
    /// # Errors
    ///
    /// Returns the errors of [`MovedSnapshot::ensure_in_txn`], and the first
    /// failing statement's error (which rolls back the whole transaction at the
    /// caller).
    async fn commit_overwrite_to_cold_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        moved: MovedSnapshot<'_>,
        new_snapshot_id: &str,
        cold_files: &[ColdTierFile],
        keep: ColdTombstoneKeep<'_>,
    ) -> CatalogResult<()> {
        moved.ensure_in_txn(&*txn, table_id).await?;
        let (clear, rewritten_delete_files) = match keep {
            ColdTombstoneKeep::Nothing => (TombstoneClear::All, &[][..]),
            ColdTombstoneKeep::Above(cutoff) => (TombstoneClear::AtOrBelow(cutoff), &[][..]),
            ColdTombstoneKeep::Rewritten {
                delete_files,
                insert_records_above,
            } => (
                TombstoneClear::DeleteFilesAndInsertRecordsAtOrBelow(insert_records_above),
                delete_files,
            ),
        };
        // The proven overwrite clear FIRST (it also clears the cold manifest —
        // replace-all), then register this graduation's cold files, so cold
        // graduation is exactly an overwrite whose new content lives on the
        // cold store. No inline payload: a graduation's content is the cold files
        // registered below, and the overwrite clear correctly drops the warm
        // tier's inline corpus along with everything else keyed on the old snapshot.
        self.commit_overwrite_clearing_in_txn(
            txn,
            table_id,
            new_snapshot_id,
            None,
            rewritten_delete_files,
            clear,
        )
        .await?;
        // One statement per file rather than `execute_many`: each row carries
        // a statistics blob and a primary-key bloom of up to
        // `COLD_PK_BLOOM_PER_FILE_MAX_BYTES`, so binding them all at once would
        // hold a second copy of every bloom for the whole write transaction,
        // while a round trip per file is noise beside writing its blobs.
        for f in cold_files {
            txn.execute(ExecuteParams {
                sql: COLD_TIER_FILE_UPSERT_SQL,
                params: vec![
                    MetastoreValue::Text(f.table_id.clone()),
                    MetastoreValue::Text(f.file_url.clone()),
                    MetastoreValue::Integer(f.row_count),
                    MetastoreValue::Integer(f.file_size_bytes),
                    MetastoreValue::Integer(f.min_sequence),
                    MetastoreValue::Integer(f.max_sequence),
                    MetastoreValue::Blob(f.statistics_blob.clone()),
                    f.pk_bloom
                        .clone()
                        .map_or(MetastoreValue::Null, MetastoreValue::Blob),
                ],
            })
            .await?;
        }
        Ok(())
    }

    /// # Errors
    ///
    /// Returns [`CatalogError::InvalidOperationNoSource`] if either UUID is
    /// malformed.
    /// Returns [`CatalogError::FailedToSetCurrentSnapshot`] if the
    /// `execute_batch` call against the borrowed transaction fails, and
    /// [`CatalogError::InvalidOperation`] if inserting the overwrite's inline
    /// replacement row fails after it.
    pub async fn commit_overwrite_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        new_snapshot_id: &str,
        inlined: Option<&InlinedData>,
        delete_files: &[crate::metadata::DeleteFile],
    ) -> CatalogResult<()> {
        self.commit_overwrite_clearing_in_txn(
            txn,
            table_id,
            new_snapshot_id,
            inlined,
            delete_files,
            TombstoneClear::All,
        )
        .await
    }

    /// [`Self::commit_overwrite_in_txn`], with the deletion-state clear narrowed
    /// by `clear` (see [`MetadataCatalog::commit_overwrite_to_cold`]).
    /// [`TombstoneClear::All`] is the overwrite's wholesale clear.
    async fn commit_overwrite_clearing_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        new_snapshot_id: &str,
        inlined: Option<&InlinedData>,
        delete_files: &[crate::metadata::DeleteFile],
        clear: TombstoneClear,
    ) -> CatalogResult<()> {
        ensure_raw_inline_entries(inlined)?;
        for (name, value) in [("table_id", table_id), ("new_snapshot_id", new_snapshot_id)] {
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!("{name} is not a valid UUID: {value}"),
                });
            }
        }

        let table_id_literal = sql_text_literal(table_id);
        // `cayenne_insert_record.table_id` is a raw-UUID-bytes BLOB, so it must
        // be matched with a BLOB literal, not the TEXT literal the other tables
        // use (a TEXT literal never equals a BLOB in SQLite).
        let insert_record_table_id_literal = insert_record_table_id_blob_literal(table_id);
        let new_snapshot_id_literal = sql_text_literal(new_snapshot_id);
        // NOTE: the cold-tier (datalake) manifest is cleared too — an overwrite
        // replaces the WHOLE visible table, and cold files are part of it. Not
        // clearing them double-counts every cold-resident row on the next scan
        // (a full refresh after a promotion would return 2x rows). The
        // cold-graduation commit reuses this clear and re-registers its new
        // cold files AFTER it (see `commit_overwrite_to_cold_in_txn`).
        //
        // A promotion that carries cold files forward keeps the tombstones that
        // still hide superseded rows of those files: every key-based delete file
        // and insert record above the cutoff survives. Position-based delete
        // files name warm files this clear retires, so they go regardless.
        // `cutoff` is an i64, interpolated as a bare integer literal.
        let tombstone_clear = match clear {
            TombstoneClear::All => format!(
                "DELETE FROM cayenne_delete_file WHERE table_id = {table_id_literal}; \
                 DELETE FROM cayenne_insert_record WHERE table_id = {insert_record_table_id_literal}; "
            ),
            TombstoneClear::AtOrBelow(cutoff) => format!(
                "DELETE FROM cayenne_delete_file WHERE table_id = {table_id_literal} \
                   AND (source_data_file_path IS NOT NULL OR sequence_number <= {cutoff}); \
                 DELETE FROM cayenne_insert_record WHERE table_id = {insert_record_table_id_literal} \
                   AND sequence_number <= {cutoff}; "
            ),
            // The kept tombstones arrive rewritten in `delete_files`, inserted
            // below, so every existing delete file goes.
            TombstoneClear::DeleteFilesAndInsertRecordsAtOrBelow(cutoff) => format!(
                "DELETE FROM cayenne_delete_file WHERE table_id = {table_id_literal}; \
                 DELETE FROM cayenne_insert_record WHERE table_id = {insert_record_table_id_literal} \
                   AND sequence_number <= {cutoff}; "
            ),
        };
        let batch_sql = format!(
            "{tombstone_clear}\
             DELETE FROM cayenne_snapshot_sequence WHERE table_id = {table_id_literal}; \
             DELETE FROM cayenne_inlined_data WHERE table_id = {table_id_literal}; \
             DELETE FROM cayenne_inlined_delete WHERE table_id = {table_id_literal}; \
             DELETE FROM cayenne_table_statistics WHERE table_id = {table_id_literal}; \
             DELETE FROM cayenne_snapshot_file_statistics WHERE table_id = {table_id_literal}; \
             DELETE FROM cayenne_pk_index WHERE table_id = {table_id_literal}; \
             DELETE FROM cayenne_cold_tier_file WHERE table_id = {table_id_literal}; \
             UPDATE cayenne_table SET current_snapshot_id = {new_snapshot_id_literal} WHERE table_id = {table_id_literal};"
        );

        txn.execute_batch(&batch_sql).await.map_err(|e| {
            CatalogError::FailedToSetCurrentSnapshot {
                source: Box::new(e),
            }
        })?;

        // The overwrite's own replacement rows, when the whole refresh fit inline.
        // Inserted AFTER the batch — which just deleted every inline row for this
        // table — and inside the same transaction, so a reader either sees the old
        // snapshot with the old inline corpus or the new snapshot with exactly
        // these rows, never a mix. Bound as a parameter rather than folded into the
        // `execute_batch` SQL above because `data_ipc` is a binary BLOB.
        if let Some(inlined) = inlined {
            let (_inlined_id, insert) =
                inlined_data_insert(inlined.clone(), table_id, inlined.sequence_number);
            // NOT `FailedToSetCurrentSnapshot`: the snapshot UPDATE above already
            // succeeded, so reporting this as a snapshot failure points at the
            // wrong statement.
            txn.execute(insert)
                .await
                .map_err(|e| CatalogError::InvalidOperation {
                    message: "Failed to insert the inlined replacement rows for the overwrite"
                        .to_string(),
                    source: Box::new(e),
                })?;
        }

        // The position deletes that hide the copies later copies superseded, or
        // a promotion's rewritten key deletes, after the batch above cleared the
        // previous snapshot's.
        for chunk in delete_files.chunks(32_000 / 10) {
            let (sql, params) = Self::build_insert_delete_files_chunk_sql(chunk)?;
            txn.execute(ExecuteParams { sql: &sql, params }).await?;
        }
        Ok(())
    }

    /// Mark primary keys dirty for durable federated write-back (#11838) inside
    /// the caller's commit transaction. Chunked monotone upsert into
    /// `cayenne_pending_write_back`: an existing marker keeps `MAX(old, new)`
    /// sequence (never regresses) and its original `first_marked_at`.
    ///
    /// `dirty_pk_bytes` are the `RowConverter` `OwnedRow` encodings of the full
    /// primary keys (bit-identical to the keyset/footprint `pk_digest` input).
    pub(crate) async fn mark_dirty_keys_in_txn(
        &self,
        txn: &mut dyn MetastoreTransaction,
        table_id: &str,
        dirty_pk_bytes: &[Vec<u8>],
        sequence_number: i64,
    ) -> CatalogResult<()> {
        use std::fmt::Write as _;
        const MAX_PARAMS: usize = 32_000;
        const PARAMS_PER_ROW: usize = 3;
        const MAX_ROWS_PER_CHUNK: usize = MAX_PARAMS / PARAMS_PER_ROW;

        for chunk in dirty_pk_bytes.chunks(MAX_ROWS_PER_CHUNK) {
            const PREFIX: &str = "INSERT INTO cayenne_pending_write_back \
                 (table_id, pk_bytes, sequence_number) VALUES ";
            const SUFFIX: &str = " ON CONFLICT(table_id, pk_bytes) DO UPDATE SET \
                 sequence_number = MAX(cayenne_pending_write_back.sequence_number, excluded.sequence_number)";
            let mut sql = String::with_capacity(PREFIX.len() + SUFFIX.len() + chunk.len() * 20);
            sql.push_str(PREFIX);
            let mut params = Vec::with_capacity(chunk.len() * PARAMS_PER_ROW);
            for (i, pk_bytes) in chunk.iter().enumerate() {
                let base = i * PARAMS_PER_ROW + 1; // 1-indexed
                if i > 0 {
                    sql.push_str(", ");
                }
                let _ = write!(sql, "(?{}, ?{}, ?{})", base, base + 1, base + 2);
                params.push(blob_keyed_table_id_value(table_id));
                params.push(MetastoreValue::Blob(pk_bytes.clone()));
                params.push(MetastoreValue::Integer(sequence_number));
            }
            sql.push_str(SUFFIX);
            txn.execute(ExecuteParams { sql: &sql, params }).await?;
        }
        Ok(())
    }

    /// Reconcile a reopened table's stored `VortexConfig` with the requested options for
    /// every setting that can change without rewriting a stored row, and return the
    /// changed settings an operator configures that this applied.
    ///
    /// Two kinds of setting qualify:
    ///
    /// - **Layout** — sort order, clustering, compression, delta encoding and the write
    ///   shard key decide how rows are written, never how a stored row is read: every
    ///   Vortex file is self-describing, pruning reads each file's own footer
    ///   statistics, and a scan claims a sort order only for a snapshot this process
    ///   has itself rewritten in that order. Rows already stored keep their layout until
    ///   a refresh or compaction rewrites them.
    /// - **Runtime** — scan concurrency and the datalake tier, which describe how the
    ///   table is run.
    ///
    /// The provider writes with the requested layout settings either way — they reach
    /// it through its `CayenneContext` — and the stored copy is what the datalake tier
    /// and the next open compare against, so persisting them keeps the stored
    /// configuration the one the table runs with rather than the one it was created
    /// with.
    ///
    /// Callers apply this only once the settings that define the stored rows match
    /// ([`identity_setting_changes`]): when those differ the table is either kept with
    /// its stored settings wholesale or rebuilt, and persisting part of the new
    /// settings would leave a mixed state.
    ///
    /// One change is rejected instead of persisted: moving (or unsetting) the cold
    /// location while cold files exist, because the cold manifest's absolute file URLs
    /// point at the old location and the next promotion's replace-all would strand them.
    async fn reconcile_in_place_settings(
        &self,
        stored: &mut TableMetadata,
        options: &CreateTableOptions,
    ) -> CatalogResult<Vec<SettingChange>> {
        let normalize = |loc: &Option<String>| -> Option<String> {
            loc.as_deref()
                .map(|l| l.trim().trim_end_matches('/').to_string())
                .filter(|l| !l.is_empty())
        };
        let stored_loc = normalize(&stored.vortex_config.cold_tier_location);
        let configured_loc = normalize(&options.vortex_config.cold_tier_location);

        if let Some(ref stored_loc) = stored_loc
            && configured_loc.as_ref() != Some(stored_loc)
        {
            let cold_files = self.list_cold_tier_files(&stored.table_id).await?;
            if !cold_files.is_empty() {
                return Err(CatalogError::ColdTierLocationChanged {
                    table_name: stored.table_name.clone(),
                    stored: stored_loc.clone(),
                    configured: configured_loc.unwrap_or_else(|| "<unset>".to_string()),
                });
            }
        }

        let mut applied = layout_setting_changes(&stored.vortex_config, &options.vortex_config);
        // Reached only once the identity comparison passed, so a conflict-detection
        // change here turns the check off for a keyed table, or changes it on a table
        // without a primary key, where it checks nothing. The recorded `on_conflict`
        // follows it: a table without the check records none.
        if disables_pk_conflict_detection(stored, options) {
            applied.push(SettingChange::new(
                "`cayenne_pk_conflict_detection`",
                format!("'{}'", stored.vortex_config.pk_conflict_detection.as_str()),
                format!("'{}'", options.vortex_config.pk_conflict_detection.as_str()),
            ));
        }
        let on_conflict_differs = stored.on_conflict.as_ref().map(ToString::to_string)
            != options.on_conflict.as_ref().map(ToString::to_string);
        let stored_vc = &stored.vortex_config;
        let new_vc = &options.vortex_config;
        let fields_differ = !applied.is_empty()
            || on_conflict_differs
            || stored_vc.pk_conflict_detection != new_vc.pk_conflict_detection
            || stored_vc.sort_columns_origin != new_vc.sort_columns_origin
            || stored_vc.scan_concurrency != new_vc.scan_concurrency
            || stored_vc.cold_tier_location != new_vc.cold_tier_location
            || stored_vc.cold_target_file_size_mb != new_vc.cold_target_file_size_mb
            || stored_vc.cold_clustering_run_size_mb != new_vc.cold_clustering_run_size_mb
            || stored_vc.cold_tier_warm_max_bytes != new_vc.cold_tier_warm_max_bytes
            || stored_vc.cold_tier_warm_max_files != new_vc.cold_tier_warm_max_files
            || stored_vc.cold_tier_background_interval_ms
                != new_vc.cold_tier_background_interval_ms;
        if !fields_differ {
            return Ok(applied);
        }

        // Layout.
        stored
            .vortex_config
            .sort_columns
            .clone_from(&new_vc.sort_columns);
        stored.vortex_config.sort_columns_origin = new_vc.sort_columns_origin;
        stored
            .vortex_config
            .cluster_by
            .clone_from(&new_vc.cluster_by);
        stored
            .vortex_config
            .compression_strategy
            .clone_from(&new_vc.compression_strategy);
        stored.vortex_config.delta_encoding = new_vc.delta_encoding;
        stored
            .vortex_config
            .shard_key_columns
            .clone_from(&new_vc.shard_key_columns);
        stored.vortex_config.pk_conflict_detection = new_vc.pk_conflict_detection;
        stored.on_conflict.clone_from(&options.on_conflict);

        // Runtime.
        stored.vortex_config.scan_concurrency = new_vc.scan_concurrency;
        stored
            .vortex_config
            .cold_tier_location
            .clone_from(&new_vc.cold_tier_location);
        stored.vortex_config.cold_target_file_size_mb = new_vc.cold_target_file_size_mb;
        stored.vortex_config.cold_clustering_run_size_mb = new_vc.cold_clustering_run_size_mb;
        stored.vortex_config.cold_tier_warm_max_bytes = new_vc.cold_tier_warm_max_bytes;
        stored.vortex_config.cold_tier_warm_max_files = new_vc.cold_tier_warm_max_files;
        stored.vortex_config.cold_tier_background_interval_ms =
            new_vc.cold_tier_background_interval_ms;

        let vortex_config_json = serde_json::to_string(&stored.vortex_config).map_err(|e| {
            CatalogError::InvalidOperation {
                message: format!(
                    "Failed to serialize updated runtime configuration for table {}.",
                    stored.table_name
                ),
                source: Box::new(e),
            }
        })?;
        let on_conflict_json = stored.on_conflict.as_ref().map(ToString::to_string);
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "UPDATE cayenne_table SET vortex_config_json = ?1, on_conflict_json = ?2 WHERE table_id = ?3",
                params: vec![
                    MetastoreValue::Text(vortex_config_json),
                    on_conflict_json.map_or(MetastoreValue::Null, MetastoreValue::Text),
                    MetastoreValue::Text(stored.table_id.clone()),
                ],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: format!(
                    "Failed to persist updated runtime configuration for table {}.",
                    stored.table_name
                ),
                source: Box::new(e),
            })?;
        tracing::debug!(
            table = stored.table_name.as_str(),
            "Reconciled layout and runtime configuration from spicepod params on table reopen"
        );
        Ok(applied)
    }

    /// Record `expressions`, as the dataset writes them, as the `partition_by`
    /// expressions `table_name` is written with (`None` for an unpartitioned table), when
    /// they differ from the recorded ones other than as
    /// [`crate::metadata::same_partition_expression`] allows. The next open compares
    /// against them ([`identity_setting_changes`]).
    ///
    /// The caller records the expressions a table has just opened under, its stored
    /// partitions included, and only once the open has succeeded: a table whose open
    /// failed under different expressions must not record them, or restoring the ones
    /// it was written with would then be refused too. An unpartitioned open records
    /// `None`, so expressions removed from a table with no partitions do not refuse
    /// different ones added later.
    ///
    /// # Errors
    ///
    /// Returns an error if the table cannot be read or its configuration cannot be
    /// written.
    pub async fn record_partition_expressions(
        &self,
        table_name: &str,
        expressions: Option<&[String]>,
    ) -> CatalogResult<()> {
        let mut stored = self.get_table(table_name).await?;
        let unchanged = match (stored.vortex_config.partition_by.as_deref(), expressions) {
            (None, None) => true,
            (Some(stored), Some(requested)) => {
                stored.len() == requested.len()
                    && stored.iter().zip(requested).all(|(stored, requested)| {
                        crate::metadata::same_partition_expression(stored, requested)
                    })
            }
            _ => false,
        };
        if unchanged {
            return Ok(());
        }
        stored.vortex_config.partition_by = expressions.map(<[String]>::to_vec);
        let vortex_config_json = serde_json::to_string(&stored.vortex_config).map_err(|e| {
            CatalogError::InvalidOperation {
                message: format!(
                    "Failed to serialize the partition expressions of table {table_name}."
                ),
                source: Box::new(e),
            }
        })?;
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "UPDATE cayenne_table SET vortex_config_json = ?1 WHERE table_id = ?2",
                params: vec![
                    MetastoreValue::Text(vortex_config_json),
                    MetastoreValue::Text(stored.table_id),
                ],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: format!(
                    "Failed to record the partition expressions of table {table_name}."
                ),
                source: Box::new(e),
            })
    }

    /// Check that the data files the metastore records for `table`'s current
    /// snapshot are on disk, as the metastore recorded them, before the table is
    /// opened. A scan lists the snapshot directory, so a file removed or truncated
    /// outside Spice would otherwise be served as missing rows, or fail every query
    /// that reads it, with the table reported ready.
    ///
    /// What a mismatch does follows `options.vortex_config.settings_change`, the
    /// same rule a settings change that the stored rows cannot adopt follows:
    /// - [`SettingsChangeAction::Rebuild`] (a reload from the source restores every
    ///   row): refuse the open with
    ///   [`CatalogError::StoredDataFilesRequireRebuild`], so the caller drops the
    ///   table and reloads it.
    /// - [`SettingsChangeAction::HoldUntilSourceReadable`] (it would be rebuilt, but
    ///   its source cannot be read yet): refuse the open with
    ///   [`CatalogError::StoredDataFilesDamaged`], so it is not served short and the
    ///   next load can rebuild it.
    /// - [`SettingsChangeAction::KeepStored`] (the table can hold rows a reload would
    ///   not bring back): a truncated or resized file, or a missing snapshot
    ///   directory, refuses the open, since the stored rows cannot be read; files
    ///   that are only missing are warned about and the rest served. The manifest
    ///   is maintained best-effort beside the directory listing, so a missing file
    ///   alone is not proof of damage for a table that cannot be rebuilt.
    ///
    /// A recorded file that a flush of the write buffer has staged, and not yet
    /// moved into its snapshot, is checked where it is and is not missing: the
    /// flush commits its staged file's record before it moves the file, and the
    /// table's recovery finishes that move when the table opens. Only a file
    /// recovery will move counts ([`staged_inline_flush_files`]). That holds
    /// when the snapshot directory itself is gone, which recovery creates
    /// again: the directory is missing only when a recorded file is not staged.
    ///
    /// Only local data directories are checked; S3 and `mode: memory` tables keep
    /// their data elsewhere.
    async fn verify_stored_data_files(
        &self,
        table: &TableMetadata,
        options: &CreateTableOptions,
    ) -> CatalogResult<()> {
        self.verify_stored_data_files_with(
            table,
            options.vortex_config.memory_mode,
            options.vortex_config.settings_change,
            options.vortex_config.verifies_data_file_digests(),
        )
        .await
    }

    /// The sequences recorded for `table`'s protected snapshots. A table without a
    /// primary key has no such snapshot in this catalog, so a sequence recorded for one
    /// stands for no rows the table serves.
    async fn protected_snapshot_sequences(
        &self,
        table: &TableMetadata,
    ) -> CatalogResult<HashMap<String, i64>> {
        if table.primary_key.is_empty() {
            return Ok(HashMap::new());
        }
        self.get_all_snapshot_sequences(&table.table_id).await
    }

    async fn verify_stored_data_files_with(
        &self,
        table: &TableMetadata,
        memory_mode: bool,
        settings_change: SettingsChangeAction,
        verify_digests: bool,
    ) -> CatalogResult<()> {
        verify_stored_data_files_in(
            table,
            memory_mode,
            settings_change,
            verify_digests,
            self.protected_snapshot_sequences(table),
            |snapshot_id| async move {
                self.get_snapshot_files(&table.table_id, &snapshot_id).await
            },
        )
        .await
    }

    /// The labels every partition of table `table_id` records, for a refusal to name
    /// with the recorded expressions. Empty when it has no partitions, they disagree,
    /// or they cannot be read: the refusal then names the expressions alone.
    async fn stored_partition_labels(&self, table_id: &str) -> Vec<String> {
        match self.get_partitions(table_id).await {
            Ok(partitions) => {
                let mut labels = partitions
                    .into_iter()
                    .map(|partition| partition.partition_columns);
                let first = labels.next().unwrap_or_default();
                if labels.all(|labels| labels == first) {
                    first
                } else {
                    Vec::new()
                }
            }
            Err(error) => {
                tracing::debug!(
                    "Could not read the partitions of table {table_id} to name their labels: {error}"
                );
                Vec::new()
            }
        }
    }

    async fn validate_existing_table_configuration(
        &self,
        table_name: &str,
        options: &CreateTableOptions,
    ) -> CatalogResult<TableMetadata> {
        match self.get_table(table_name).await {
            Ok(mut stored_metadata) => {
                log_runtime_footer_cache_drift(table_name, &stored_metadata, options);

                // Settings that define the stored rows cannot be applied to them in
                // place: the table is rebuilt when the caller can afford it, and kept
                // with its stored settings wholesale otherwise.
                let identity_changes = identity_setting_changes(&stored_metadata, options);
                if !identity_changes.is_empty() {
                    if options.vortex_config.settings_change == SettingsChangeAction::Rebuild {
                        return Err(CatalogError::SettingsChangeRequiresRebuild {
                            table_name: table_name.to_string(),
                            changes: describe_setting_changes(&identity_changes),
                        });
                    }
                    // The partitioned provider routes and prunes rows by the requested
                    // expressions, not the stored ones, so a table kept with its stored
                    // settings would still be pruned by an expression its partitions were
                    // not written with and serve wrong rows. Refused rather than kept.
                    if let Some((stored, requested)) =
                        changed_partition_expressions(&stored_metadata, options)
                    {
                        return Err(CatalogError::PartitionExpressionsChanged {
                            table_name: table_name.to_string(),
                            stored: stored.to_vec(),
                            stored_labels: self
                                .stored_partition_labels(&stored_metadata.table_id)
                                .await,
                            requested: requested.to_vec(),
                        });
                    }
                    // Rows written with the check off may share a key, so they cannot
                    // give the one row per key the spicepod asks for. Kept, the table
                    // would also go on writing without the check, since the provider
                    // follows the stored mode, so this change is refused rather than
                    // kept.
                    if enables_pk_conflict_detection(&stored_metadata, options) {
                        if options.vortex_config.settings_change
                            == SettingsChangeAction::HoldUntilSourceReadable
                        {
                            return Err(CatalogError::PkConflictDetectionChangeHeld {
                                table_name: table_name.to_string(),
                            });
                        }
                        return Err(CatalogError::PkConflictDetectionEnabledOnExistingTable {
                            table_name: table_name.to_string(),
                        });
                    }
                    let warning = if options.vortex_config.settings_change
                        == SettingsChangeAction::HoldUntilSourceReadable
                    {
                        settings_held_warning(table_name, &identity_changes)
                    } else {
                        settings_kept_warning(
                            table_name,
                            &identity_changes,
                            options.vortex_config.memory_mode,
                        )
                    };
                    tracing::warn!("{warning}");
                    return Err(CatalogError::ChangedConfiguration {
                        table_name: table_name.to_string(),
                    });
                }

                let applied = self
                    .reconcile_in_place_settings(&mut stored_metadata, options)
                    .await?;
                if !applied.is_empty() {
                    tracing::info!(
                        "{}",
                        settings_applied_in_place_message(table_name, &applied)
                    );
                }

                if configuration_schemas_match(&stored_metadata.schema, &options.schema)
                    || lacks_only_optional_trailing_columns(
                        &stored_metadata.schema,
                        &options.schema,
                    )
                {
                    return Ok(stored_metadata);
                }

                // Widening schema evolution (policy-gated by the runtime via
                // `vortex_config.schema_evolution`): when the requested schema is a
                // lossless widening of the stored one within the policy's evolution
                // set, commit the widened schema and proceed with the existing
                // table_id/data. Otherwise the stored schema stays canonical; the
                // evolution attempt has already said why.
                if !options.vortex_config.schema_evolution.is_disabled() {
                    return match self
                        .try_widening_schema_evolution(table_name, stored_metadata, options)
                        .await?
                    {
                        Ok(evolved_metadata) => Ok(evolved_metadata),
                        Err(_stored_metadata) => Err(CatalogError::ChangedConfiguration {
                            table_name: table_name.to_string(),
                        }),
                    };
                }

                tracing::warn!("{}", schema_kept_warning(table_name));
                Err(CatalogError::ChangedConfiguration {
                    table_name: table_name.to_string(),
                })
            }
            Err(e) => Err(CatalogError::InvalidMetadata {
                table_name: table_name.to_string(),
                source: Box::new(e),
            }),
        }
    }

    /// Attempt to evolve the stored schema to the requested one in place.
    ///
    /// Returns `Ok(Ok(evolved_metadata))` when the requested schema is a
    /// lossless widening within the configured
    /// [`crate::metadata::SchemaEvolutionMode`]'s evolution set and the
    /// metastore UPDATE committed; `Ok(Err(stored_metadata))` when the change
    /// is outside the evolution set (block-equivalent — the caller keeps the
    /// stored schema, and this has already logged why); `Err(_)` only when the
    /// metastore UPDATE itself fails.
    async fn try_widening_schema_evolution(
        &self,
        table_name: &str,
        stored_metadata: TableMetadata,
        options: &CreateTableOptions,
    ) -> CatalogResult<std::result::Result<TableMetadata, TableMetadata>> {
        use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};

        // Constraint guard: Cayenne persists typed PK row-encodings (and the
        // Int64Pk deletion-strategy flip keys off the PK type), so widening or
        // nullability-relaxing a PK column must classify Incompatible.
        let ctx = EvolutionContext {
            constraint_columns: &stored_metadata.primary_key,
        };
        match classify(&stored_metadata.schema, &options.schema, &ctx) {
            SchemaEvolution::Widening(plan)
                if options.vortex_config.schema_evolution.allows(&plan) =>
            {
                // A scale or unit change and leftover stats blobs cannot be
                // committed separately: the blobs store raw integers decoded
                // with the *current* schema's scale or unit (123.45 at scale 2
                // becomes 1.2345 at scale 4; a seconds bound read as
                // milliseconds). One transaction publishes the schema and
                // drops table, snapshot-file, and cold-tier stats.
                self.persist_table_schema(
                    &stored_metadata.table_id,
                    &plan.evolved_schema,
                    plan.reinterprets_stored_bounds(),
                )
                .await?;
                tracing::info!(
                    table = table_name,
                    "Cayenne table schema evolved in place: {}",
                    plan.describe()
                );
                Ok(Ok(TableMetadata {
                    schema: Arc::clone(&plan.evolved_schema),
                    ..stored_metadata
                }))
            }
            SchemaEvolution::Widening(plan) => {
                tracing::warn!(
                    table = table_name,
                    "Cayenne table schema changed ({}), but the change is outside the configured on_schema_change evolution set (append_new_columns only evolves added nullable columns); keeping the previously stored schema. Set on_schema_change: sync_all_columns to evolve type widening and nullability changes.",
                    plan.describe()
                );
                Ok(Err(stored_metadata))
            }
            SchemaEvolution::Incompatible { reason } => {
                tracing::warn!(
                    table = table_name,
                    "Cayenne table schema changed but cannot be evolved in place: {reason}. Keeping the previously stored schema."
                );
                Ok(Err(stored_metadata))
            }
            // A reorder/nullability-tighten-only difference: the stored schema
            // remains canonical, and nothing the operator configured is lost by
            // keeping it.
            SchemaEvolution::Identical => Ok(Err(stored_metadata)),
        }
    }

    /// Execute a single parameterized `INSERT OR REPLACE` for a chunk of insert
    /// records that fits within `SQLite`'s parameter limit.
    async fn insert_records_chunk(
        &self,
        table_id: &str,
        pk_bytes_list: Vec<Vec<u8>>,
        sequence_number: i64,
    ) -> CatalogResult<()> {
        let (sql, params) =
            Self::build_insert_records_chunk_sql(table_id, &pk_bytes_list, sequence_number);

        self.metastore
            .execute_helper(ExecuteParams { sql: &sql, params })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to add insert record entries in batch".to_string(),
                source: Box::new(e),
            })?;
        Ok(())
    }

    /// Build the SQL and parameters for a single chunk of insert records.
    fn build_insert_records_chunk_sql(
        table_id: &str,
        pk_bytes_list: &[Vec<u8>],
        sequence_number: i64,
    ) -> (String, Vec<MetastoreValue>) {
        use std::fmt::Write as _;

        const PREFIX: &str = "INSERT OR REPLACE INTO cayenne_insert_record \
             (table_id, pk_bytes, sequence_number) VALUES ";
        // Each "(?N, ?N, ?N)" row is ≤ 28 bytes for the placeholder counts we hit.
        let mut sql = String::with_capacity(PREFIX.len() + pk_bytes_list.len() * 28);
        sql.push_str(PREFIX);
        let mut params = Vec::with_capacity(pk_bytes_list.len() * 3);

        for (i, pk_bytes) in pk_bytes_list.iter().enumerate() {
            let base = i * 3 + 1; // SQLite params are 1-indexed
            if i > 0 {
                sql.push_str(", ");
            }
            // `write!` into a `String` is infallible.
            let _ = write!(sql, "(?{}, ?{}, ?{})", base, base + 1, base + 2);
            params.push(blob_keyed_table_id_value(table_id));
            params.push(MetastoreValue::Blob(pk_bytes.clone()));
            params.push(MetastoreValue::Integer(sequence_number));
        }

        (sql, params)
    }

    /// Build a multi-VALUES `INSERT ... ON CONFLICT(table_id, path) DO UPDATE`
    /// for a chunk of delete-file rows. Each row uses 10 parameters; the
    /// per-row `ON CONFLICT` clause references `excluded` (the single
    /// conflicting row), so the idempotency check is the same as the
    /// single-row form previously emitted in `commit_on_conflict_deletions`.
    fn build_insert_delete_files_chunk_sql(
        delete_files: &[DeleteFile],
    ) -> CatalogResult<(String, Vec<MetastoreValue>)> {
        refuse_inline_deletion_vectors(delete_files)?;
        let sql = Self::insert_delete_files_sql(delete_files.len());
        let params = delete_files.iter().flat_map(delete_file_params).collect();
        Ok((sql, params))
    }

    /// The SQL of [`Self::build_insert_delete_files_chunk_sql`] for `rows` rows.
    fn insert_delete_files_sql(rows: usize) -> String {
        use std::fmt::Write as _;

        const PARAMS_PER_ROW: usize = 10;
        const PREFIX: &str = "INSERT INTO cayenne_delete_file (\
                 delete_file_id, table_id, path, path_is_relative, \
                 format, delete_count, file_size_bytes, source_data_file_path, sequence_number, \
                 reinsert_sequence\
             ) VALUES ";
        // The idempotent re-commit equality list includes `reinsert_sequence` so a
        // replayed publish with the SAME per-commit reinsert sequence is a no-op,
        // while a genuinely conflicting metadata change still trips the NULL guard.
        const SUFFIX: &str = " \
             ON CONFLICT(table_id, path) DO UPDATE SET \
                 path = CASE \
                     WHEN cayenne_delete_file.path_is_relative = excluded.path_is_relative \
                         AND cayenne_delete_file.format = excluded.format \
                         AND cayenne_delete_file.delete_count = excluded.delete_count \
                         AND cayenne_delete_file.file_size_bytes = excluded.file_size_bytes \
                         AND cayenne_delete_file.source_data_file_path IS excluded.source_data_file_path \
                         AND cayenne_delete_file.sequence_number = excluded.sequence_number \
                         AND cayenne_delete_file.reinsert_sequence IS excluded.reinsert_sequence \
                     THEN cayenne_delete_file.path \
                     ELSE NULL \
                 END";
        // Each "(?N, ?N, ?N, ?N, ?N, ?N, ?N, ?N, ?N, ?N)" row averages ~70 bytes.
        let mut sql = String::with_capacity(PREFIX.len() + SUFFIX.len() + rows * 70);
        sql.push_str(PREFIX);
        for i in 0..rows {
            let base = i * PARAMS_PER_ROW + 1; // 1-indexed
            if i > 0 {
                sql.push_str(", ");
            }
            let _ = write!(
                sql,
                "(?{}, ?{}, ?{}, ?{}, ?{}, ?{}, ?{}, ?{}, ?{}, ?{})",
                base,
                base + 1,
                base + 2,
                base + 3,
                base + 4,
                base + 5,
                base + 6,
                base + 7,
                base + 8,
                base + 9,
            );
        }
        sql.push_str(SUFFIX);
        sql
    }

    /// Build a single batched `UPDATE … SET published = 1 WHERE table_id = ?
    /// AND inlined_id IN (?, ?, …)` for a chunk of deferred tombstone flips
    /// (cycle-8 TASK D4).
    ///
    /// Exactly equivalent to running one `UPDATE … WHERE inlined_id = ?` per id
    /// (each flip is an idempotent set-to-1; the order of the rows updated is
    /// irrelevant since every match lands the same constant), but collapses N
    /// per-row writer round-trips into one statement — shrinking both the
    /// statement count and the WAL frame churn the folded Stage-A txn holds the
    /// writer across. `table_id` binds once as `?1`; each id is `?2..`.
    fn build_flip_published_chunk_sql(
        table_id: &str,
        inlined_ids: &[String],
    ) -> (String, Vec<MetastoreValue>) {
        use std::fmt::Write as _;

        const PREFIX: &str = "UPDATE cayenne_inlined_delete SET published = 1 \
             WHERE table_id = ?1 AND inlined_id IN (";
        let mut sql = String::with_capacity(PREFIX.len() + inlined_ids.len() * 6 + 1);
        sql.push_str(PREFIX);
        let mut params = Vec::with_capacity(inlined_ids.len() + 1);
        params.push(MetastoreValue::Text(table_id.to_string()));

        for (i, inlined_id) in inlined_ids.iter().enumerate() {
            // `table_id` took ?1, so ids start at ?2.
            let placeholder = i + 2;
            if i > 0 {
                sql.push_str(", ");
            }
            let _ = write!(sql, "?{placeholder}");
            params.push(MetastoreValue::Text(inlined_id.clone()));
        }
        sql.push(')');

        (sql, params)
    }

    async fn commit_on_conflict_deletions_impl(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
        clear_inlined: bool,
    ) -> CatalogResult<()> {
        // SQLite param limit chunking. Delete-file rows use 10 params each
        // (metadata-only publish added `reinsert_sequence`); keep the same budget.
        const MAX_PARAMS: usize = 32_000;
        const DELETE_FILE_PARAMS_PER_ROW: usize = 10;
        const MAX_DELETE_FILE_ROWS_PER_CHUNK: usize = MAX_PARAMS / DELETE_FILE_PARAMS_PER_ROW;

        // Atomic replacement for the legacy `add_delete_file × N` +
        // `add_insert_records_batch` sequence in `apply_on_conflict_deletions`.
        // See `crates/cayenne/benches/apply_on_conflict_rpc_ceiling.rs` for the
        // before-numbers and the atomicity tradeoff.
        // The caller now uses `reserve_sequence_numbers(2)` (one round-trip for
        // the delete+insert pair) before entering this transaction; the txn
        // itself only does the durable catalog writes for the DeleteFiles and
        // InsertRecords.
        if delete_files.is_empty()
            && insert_pk_bytes_list.is_empty()
            && snapshot_sequence.is_none()
            && !clear_inlined
        {
            return Ok(());
        }

        // Validate every delete_file belongs to this table_id up front so a
        // mismatch can't half-apply via the txn. Duplicate path metadata is
        // checked by the INSERT/ON CONFLICT guard inside the transaction and
        // re-read only on error to produce the descriptive validation message.
        for delete_file in &delete_files {
            if delete_file.table_id != table_id {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Delete-file table_id '{}' does not match commit table_id '{table_id}'",
                        delete_file.table_id
                    ),
                });
            }
            if !insert_pk_bytes_list.is_empty() && insert_sequence <= delete_file.sequence_number {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Insert sequence {insert_sequence} must be greater than delete-file sequence {} for on-conflict replacement rows",
                        delete_file.sequence_number
                    ),
                });
            }
        }

        ensure_reinsert_keys_have_key_based_delete_file(
            table_id,
            &delete_files,
            insert_pk_bytes_list.len(),
        )?;

        // Metadata-only publish: stamp the per-commit reinsert sequence on the
        // upsert's key-based delete-file rows. The keys each key-based file
        // deletes are exactly the keys re-inserted at `insert_sequence` (the
        // on-conflict upsert contract validated above), so one column per file
        // reconstructs the per-key insert map on read — the per-key
        // `cayenne_insert_record` chunks below are no longer written. Position
        // files carry no keys, so they keep None.
        let reinsert_sequence = (!insert_pk_bytes_list.is_empty()).then_some(insert_sequence);
        let mut delete_files = delete_files;
        for delete_file in &mut delete_files {
            delete_file.reinsert_sequence = if delete_file.deletion_type == DeletionType::KeyBased {
                reinsert_sequence
            } else {
                None
            };
        }

        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;

        'attempts: for attempt in 1..=max_attempts {
            let tx = match self.metastore.begin_transaction().await {
                Ok(tx) => tx,
                Err(e) => {
                    if retry_on_metastore_write_conflict(
                        &e,
                        attempt,
                        max_attempts,
                        "begin on-conflict deletion transaction",
                    )
                    .await
                    {
                        continue 'attempts;
                    }
                    return Err(CatalogError::InvalidOperation {
                        message: "Failed to begin on-conflict deletion transaction".to_string(),
                        source: Box::new(e),
                    });
                }
            };

            // INSERT delete_file rows in batched multi-VALUES chunks. The
            // per-row `ON CONFLICT(table_id, path) DO UPDATE SET path = CASE
            // ... END` clause keeps each row's idempotency check scoped to its
            // own `excluded` values, identical to the previous one-INSERT-per-
            // row form. A duplicate `(table_id, path)` whose metadata does not
            // match the existing row trips the NOT NULL guard on `path`; on
            // that error path we fall back to per-row INSERTs inside the same
            // txn to pinpoint the offending delete file for the descriptive
            // validation error.
            for chunk in delete_files.chunks(MAX_DELETE_FILE_ROWS_PER_CHUNK) {
                let (sql, params) = Self::build_insert_delete_files_chunk_sql(chunk)?;
                let res = tx.execute(ExecuteParams { sql: &sql, params }).await;
                if let Err(e) = res {
                    if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                        drop(tx);
                        sleep_before_metastore_write_retry(
                            attempt,
                            max_attempts,
                            "insert delete file chunk inside on-conflict transaction",
                        )
                        .await;
                        continue 'attempts;
                    }

                    for delete_file in chunk {
                        let (sql, params) = Self::build_insert_delete_files_chunk_sql(
                            std::slice::from_ref(delete_file),
                        )?;
                        let res = tx.execute(ExecuteParams { sql: &sql, params }).await;
                        if let Err(e) = res {
                            if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                                drop(tx);
                                sleep_before_metastore_write_retry(
                                    attempt,
                                    max_attempts,
                                    "insert delete file inside on-conflict transaction",
                                )
                                .await;
                                continue 'attempts;
                            }
                            let validation_result =
                                Self::validate_existing_delete_file_if_present_in_transaction(
                                    tx.as_ref(),
                                    delete_file,
                                )
                                .await;
                            drop(tx);
                            if let Err(validation_error) = validation_result {
                                return Err(CatalogError::InvalidOperation {
                                    message:
                                        "Delete-file metadata conflicts with an existing row inside on-conflict transaction"
                                            .to_string(),
                                    source: Box::new(validation_error),
                                });
                            }
                            return Err(CatalogError::InvalidOperation {
                                message:
                                    "Failed to insert delete file inside on-conflict transaction"
                                        .to_string(),
                                source: Box::new(e),
                            });
                        }
                    }
                }
            }

            // Metadata-only publish: the per-key `cayenne_insert_record` chunks
            // that used to be written here are GONE — the re-insert side is now
            // carried by the per-commit `reinsert_sequence` column stamped on the
            // delete-file rows above, and reconstructed per-key on read from each
            // delete vector's keys. This eliminates the O(N-keys) WAL payload that
            // was the dominant publish-commit cost. `insert_pk_bytes_list` now only
            // gates the reinsert stamp.

            if let Some(snapshot_sequence) = &snapshot_sequence
                && let Err(e) = tx
                    .execute(ExecuteParams {
                        sql: SNAPSHOT_SEQUENCE_UPSERT_SQL,
                        params: vec![
                            MetastoreValue::Text(table_id.to_string()),
                            MetastoreValue::Text(snapshot_sequence.snapshot_id.clone()),
                            MetastoreValue::Integer(snapshot_sequence.sequence_number),
                        ],
                    })
                    .await
            {
                if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                    drop(tx);
                    sleep_before_metastore_write_retry(
                        attempt,
                        max_attempts,
                        "insert snapshot sequence inside on-conflict transaction",
                    )
                    .await;
                    continue 'attempts;
                }
                drop(tx);
                return Err(CatalogError::InvalidOperation {
                    message: "Failed to insert snapshot sequence inside on-conflict transaction"
                        .to_string(),
                    source: Box::new(e),
                });
            }

            if clear_inlined {
                for (sql, operation) in [
                    (
                        "DELETE FROM cayenne_inlined_data WHERE table_id = ?1",
                        "clear inlined data inside on-conflict transaction",
                    ),
                    (
                        "DELETE FROM cayenne_inlined_delete WHERE table_id = ?1",
                        "clear inlined delete markers inside on-conflict transaction",
                    ),
                ] {
                    if let Err(e) = tx
                        .execute(ExecuteParams {
                            sql,
                            params: vec![MetastoreValue::Text(table_id.to_string())],
                        })
                        .await
                    {
                        if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                            drop(tx);
                            sleep_before_metastore_write_retry(attempt, max_attempts, operation)
                                .await;
                            continue 'attempts;
                        }
                        drop(tx);
                        return Err(CatalogError::InvalidOperation {
                            message: format!("Failed to {operation}"),
                            source: Box::new(e),
                        });
                    }
                }
            }

            match tx.commit().await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    if retry_on_metastore_write_conflict(
                        &e,
                        attempt,
                        max_attempts,
                        "commit on-conflict deletion transaction",
                    )
                    .await
                    {
                        continue 'attempts;
                    }
                    return Err(CatalogError::InvalidOperation {
                        message: "Failed to commit on-conflict deletion transaction".to_string(),
                        source: Box::new(e),
                    });
                }
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "commit_on_conflict_deletions exhausted {max_attempts} retry attempts after retryable write conflicts"
            ),
        })
    }

    /// Resolve a table name to its `table_id`, or `None` when no such table is
    /// registered.
    ///
    /// Queried as a row *set* so that "no such table" is an empty result rather
    /// than an error to be told apart from a real one. The distinction is
    /// load-bearing: `drop_table` reports `Ok(false)` for a table that was not
    /// there, and its accelerator caller then deletes the dataset directory — so
    /// a metastore error masquerading as "not found" would delete the files
    /// while every row describing them survived. `cayenne_table(table_name)` is
    /// unique, so at most one row can come back.
    async fn table_id_for_name(&self, table_name: &str) -> CatalogResult<Option<String>> {
        let mut ids: Vec<String> = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT table_id FROM cayenne_table WHERE table_name = ?1",
                    params: vec![MetastoreValue::Text(table_name.to_string())],
                },
                |row| row.get_string(0),
            )
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: format!("Failed to look up table {table_name}."),
                source: Box::new(e),
            })?;
        Ok(ids.pop())
    }

    /// `table_id`s of every per-partition child table of `table_name`, for a
    /// drop to remove with it.
    ///
    /// Delegates to [`crate::metastore::partition_child_table_ids`] with
    /// [`crate::metastore::PartitionChildren::All`]; the snapshot's export and
    /// import call the same function, so they share its rule for what a child
    /// is. Its doc comment carries the matching rule.
    async fn partition_child_table_ids(
        &self,
        table_name: &str,
        table_id: &str,
    ) -> CatalogResult<Vec<String>> {
        self.metastore.note_query();
        crate::metastore::partition_child_table_ids(
            &self.metastore.backend,
            table_name,
            table_id,
            crate::metastore::PartitionChildren::All,
        )
        .await
        .map_err(|e| CatalogError::FailedToGetPartitions {
            source: Box::new(e),
        })
    }

    /// Delete every metastore row belonging to `table_id`, ending with the
    /// `cayenne_table` row itself.
    ///
    /// Runs inside a caller-supplied transaction, so a table — and, for a
    /// partitioned table, its children with it — disappears in one step or not
    /// at all.
    async fn delete_table_metadata(
        transaction: &dyn crate::metastore::MetastoreTransaction,
        table_id: &str,
    ) -> CatalogResult<()> {
        // The BLOB-keyed marker tables are outside `cayenne_table`'s
        // `ON DELETE CASCADE`, so their rows go first and explicitly. For
        // `cayenne_pending_write_back` this is the only place they are ever
        // removed — unlike the other tables it is never cleared at
        // checkpoint/overwrite.
        crate::metastore::clear_blob_keyed_marker_rows(transaction, table_id).await?;

        // 2. Delete snapshot sequences
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_snapshot_sequence WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete snapshot sequences.".to_string(),
                source: Box::new(e),
            })?;

        // 3. Delete delete files
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_delete_file WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete delete files.".to_string(),
                source: Box::new(e),
            })?;

        // 4. Delete partitions
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_partition WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete partitions.".to_string(),
                source: Box::new(e),
            })?;

        // 5. Delete table statistics
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_table_statistics WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete table statistics.".to_string(),
                source: Box::new(e),
            })?;

        // 5b. Delete per-file snapshot statistics
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_snapshot_file_statistics WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete snapshot file statistics.".to_string(),
                source: Box::new(e),
            })?;

        // 5c. Delete the per-snapshot data-file manifest (manifest snapshot
        // model). `cayenne_snapshot_file` has an ON DELETE CASCADE FK to
        // `cayenne_table`, but it is cleared explicitly here like every sibling
        // metadata table, so the delete order stays readable in one place rather
        // than half here and half in the schema.
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_snapshot_file WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete snapshot file manifest.".to_string(),
                source: Box::new(e),
            })?;

        // 5d. Delete the cold-tier object-store manifest. Like every sibling
        // table it is cleared explicitly rather than relying on the
        // ON DELETE CASCADE FK, keeping the whole delete set in one place.
        // NOTE: this removes the catalog rows only — the physical cold objects
        // are intentionally NOT deleted on drop (the datalake location is an
        // operator-managed, possibly shared bucket); reclaiming a dropped
        // table's `{name}-{table_id}/` prefix is an operator action.
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_cold_tier_file WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete cold-tier file manifest.".to_string(),
                source: Box::new(e),
            })?;

        // 6. Delete inlined data
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_inlined_data WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete inlined data.".to_string(),
                source: Box::new(e),
            })?;

        // 7. Delete inlined deletes
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_inlined_delete WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete inlined deletes.".to_string(),
                source: Box::new(e),
            })?;

        // 8. Finally delete the table itself
        transaction
            .execute(ExecuteParams {
                sql: "DELETE FROM cayenne_table WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to delete table.".to_string(),
                source: Box::new(e),
            })?;

        Ok(())
    }
}

/// Most inline entries whose sizes one page read of
/// [`MetadataCatalog::get_inlined_data_range`] lists.
const INLINED_PAGE_SIZES: i64 = 4096;

#[async_trait]
impl MetadataCatalog for CayenneCatalog {
    async fn commit_replace_files(
        &self,
        _table_id: &str,
        _snapshot_id: &str,
        _inputs: &[String],
        _applied_deletes: &[String],
        _outputs: crate::catalog::SnapshotManifest<'_>,
    ) -> CatalogResult<()> {
        Err(CatalogError::InvalidOperationNoSource {
            message: "a compaction commits in place only in the object-native catalog; this \
                      catalog commits a new snapshot instead"
                .to_string(),
        })
    }

    async fn commit_pending(&self) -> CatalogResult<()> {
        // Every SQL transaction commits before its method returns.
        Ok(())
    }

    async fn commit_pending_for(&self, _table_id: &str) -> CatalogResult<()> {
        // Every SQL transaction commits before its method returns.
        Ok(())
    }

    async fn discard_same_record_scope(
        &self,
        _table_id: &str,
        _scope: Arc<crate::catalog::ScopeChanges>,
    ) -> CatalogResult<()> {
        Err(CatalogError::InvalidOperationNoSource {
            message: "SQLite Cayenne metadata commits each change and cannot discard a buffered atomic write".to_string(),
        })
    }

    async fn table_change_revision(&self, _table_id: &str) -> Option<u64> {
        // Every change commits as it is made, so none is held back.
        None
    }

    async fn commit_held(
        &self,
        table_id: &str,
        _base: u64,
        _actions: Vec<cayenne_metastore_actions::Action>,
    ) -> CatalogResult<bool> {
        Err(CatalogError::InvalidOperationNoSource {
            message: held_change_unsupported_message(table_id),
        })
    }

    async fn commit_pending_for_joining(
        &self,
        _table_id: &str,
        _join_for: std::time::Duration,
    ) -> CatalogResult<()> {
        // As for `commit_pending_for`: nothing is left to commit.
        Ok(())
    }

    async fn settle_changes(&self) -> CatalogResult<()> {
        // A write or transaction whose caller went away still runs on the
        // file's writer thread to its end (its `COMMIT` included, once
        // started), or ends with its abort.
        self.metastore.backend.settle_writes().await
    }

    fn commits_source_positions(&self) -> bool {
        // Positions are saved by the `SQLite` sidecar, after the data commits.
        false
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn unfenced(&self) -> Option<Arc<dyn MetadataCatalog>> {
        None
    }

    async fn list_pending_write_back(
        &self,
        table_id: &str,
        limit: usize,
        after: Option<&(i64, Vec<u8>)>,
    ) -> CatalogResult<Vec<(Vec<u8>, i64)>> {
        let table_id_value = blob_keyed_table_id_value(table_id);
        let limit_value = MetastoreValue::Integer(i64::try_from(limit).unwrap_or(i64::MAX));
        let params = match after {
            None => QueryParams {
                sql: "SELECT pk_bytes, sequence_number FROM cayenne_pending_write_back \
                      WHERE table_id = ?1 ORDER BY sequence_number ASC, pk_bytes ASC LIMIT ?2",
                params: vec![table_id_value, limit_value],
            },
            Some((sequence_number, pk_bytes)) => QueryParams {
                sql: "SELECT pk_bytes, sequence_number FROM cayenne_pending_write_back \
                      WHERE table_id = ?1 \
                        AND (sequence_number > ?3 OR (sequence_number = ?3 AND pk_bytes > ?4)) \
                      ORDER BY sequence_number ASC, pk_bytes ASC LIMIT ?2",
                params: vec![
                    table_id_value,
                    limit_value,
                    MetastoreValue::Integer(*sequence_number),
                    MetastoreValue::Blob(pk_bytes.clone()),
                ],
            },
        };
        self.metastore
            .query_helper(params, |row| Ok((row.get_blob(0)?, row.get_i64(1)?)))
            .await
    }
    async fn clear_pending_write_back(
        &self,
        table_id: &str,
        keys: &[(Vec<u8>, i64)],
    ) -> CatalogResult<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let txn = self.metastore.begin_transaction().await?;
        let table_id_value = blob_keyed_table_id_value(table_id);
        for (pk_bytes, claimed_seq) in keys {
            txn.execute(ExecuteParams {
                sql: "DELETE FROM cayenne_pending_write_back \
                      WHERE table_id = ?1 AND pk_bytes = ?2 AND sequence_number <= ?3",
                params: vec![
                    table_id_value.clone(),
                    MetastoreValue::Blob(pk_bytes.clone()),
                    MetastoreValue::Integer(*claimed_seq),
                ],
            })
            .await?;
        }
        txn.commit().await?;
        Ok(())
    }
    async fn pending_write_back_count(&self, table_id: &str) -> CatalogResult<i64> {
        let rows = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT COUNT(*) FROM cayenne_pending_write_back WHERE table_id = ?1",
                    params: vec![blob_keyed_table_id_value(table_id)],
                },
                |row| row.get_i64(0),
            )
            .await?;
        Ok(rows.into_iter().next().unwrap_or(0))
    }
    async fn commit_publications(
        &self,
        publications: &[crate::catalog::CatalogPublication<'_>],
    ) -> CatalogResult<()> {
        if publications.iter().any(|publication| {
            !publication.full_text_runs.is_empty() || !publication.lookup_runs.is_empty()
        }) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "Index run publication requires the object-native catalog".to_owned(),
            });
        }
        if publications.is_empty() {
            return Ok(());
        }
        let mut txn = self.begin_transaction().await?;
        for publication in publications {
            if publication.joins_current_snapshot {
                if let Err(error) = self
                    .add_files_to_current_snapshot_in_txn(txn.as_mut(), publication)
                    .await
                {
                    let _ = txn.rollback().await;
                    return Err(error);
                }
                continue;
            }
            if !publication.files.is_empty()
                && let Err(error) = self
                    .replace_snapshot_files_in_txn(
                        txn.as_mut(),
                        publication.table_id,
                        publication.snapshot_id,
                        publication.files,
                    )
                    .await
            {
                let _ = txn.rollback().await;
                return Err(error);
            }
            // Only the delete files are stamped, so only they are copied; the
            // replaced keys, one per changed row, are only counted.
            let mut delete_files = publication.delete_files.to_vec();
            let applied = match stamp_on_conflict_delete_files(
                publication.table_id,
                &mut delete_files,
                publication.insert_pk_bytes.len(),
                publication.insert_sequence,
            ) {
                Ok(()) => {
                    Self::write_on_conflict_rows_in_txn(
                        txn.as_mut(),
                        publication.table_id,
                        &delete_files,
                        publication.inline_tombstone,
                        publication.pending_durable_flips,
                        publication.snapshot_id,
                        publication.snapshot_sequence,
                    )
                    .await
                }
                Err(error) => Err(error),
            };
            if let Err(error) = applied {
                let _ = txn.rollback().await;
                return Err(error);
            }
            if let Err(error) = self
                .mark_dirty_keys_in_txn(
                    txn.as_mut(),
                    publication.table_id,
                    &publication.dirty_pk_bytes,
                    publication.snapshot_sequence,
                )
                .await
            {
                let _ = txn.rollback().await;
                return Err(error);
            }
        }
        crate::provider::append_commit::commit_transaction(txn, publications[0].table_id).await
    }

    fn data_write_gate(&self, _table_id: &str) -> crate::catalog::DataWriteGate {
        // One process writes a SQLite metastore's tables.
        crate::catalog::DataWriteGate::open()
    }

    async fn follow_commits(
        &self,
        _table_id: &str,
        _served_revision: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        // One process writes a SQLite metastore; its state is always current.
        Ok(crate::catalog::FollowedCommits {
            revision: 0,
            oldest_unserved_ms: None,
            timed_revision: None,
        })
    }

    async fn init(&self) -> CatalogResult<()> {
        // Create database directory if it doesn't exist.
        //
        // In-memory databases (Cayenne `mode: memory`, connection string
        // `sqlite://file:/cayenne-mem-N?vfs=memdb`) have no backing file, so
        // there is no parent directory to create — and `Path::parent()` of that
        // path is the bare scheme component `file:`, so creating it would leave
        // a stray, empty `file:` directory in the process working directory
        // (#11922). Skip directory setup entirely for them, matching the guard
        // in `SqliteMetastore::open_connection`.
        let db_path = self.db_path();
        if !is_memory_db_path(db_path) {
            let db_dir =
                Path::new(db_path)
                    .parent()
                    .ok_or_else(|| CatalogError::InvalidDatabasePath {
                        path: db_path.to_string(),
                    })?;

            if !db_dir.exists() {
                tokio::fs::create_dir_all(db_dir).await?;

                // Best-effort sync of the parent directory so the db_dir entry
                // itself is durable on local FS before we proceed to create the
                // catalog DB file and initialize its schema.
                //
                // We keep this best-effort (with warning on failure) rather than
                // fatal because:
                // - Catalog DB directory creation is a one-time initialization
                //   event (not a hot write path).
                // - It is immediately followed by DB file creation and schema
                //   initialization, which provide strong content durability.
                // - The parent directory is frequently a stable, operator-
                //   managed volume root (e.g., K8s PersistentVolume) where
                //   directory entry durability is already handled at a higher
                //   level.
                //
                // This is still the right thing to do for consistency with the
                // uniform durability contract used for all per-table mutable
                // data paths, and it gives operators a clear warning if
                // something unusual happens on a fresh deployment.
                if let Some(parent) = db_dir.parent() {
                    let parent = parent.to_path_buf();
                    if let Err(e) = tokio::task::spawn_blocking(move || {
                        std::fs::File::open(&parent).and_then(|f| f.sync_all())
                    })
                    .await
                    {
                        tracing::warn!(
                            "Failed to sync parent of catalog DB directory {} (subsequent DB writes will still be durable; directory entry may not survive crash): {e}",
                            db_dir.display()
                        );
                    }
                }
            }
        }

        // Initialize schema using the appropriate metastore backend
        self.metastore.backend.init_schema().await?;

        Ok(())
    }

    /// cycle-5 TASK 2b: drain the WAL off the hot path with a non-blocking
    /// PASSIVE checkpoint (delegated to the backend).
    async fn checkpoint_wal(&self) -> CatalogResult<()> {
        self.metastore.checkpoint_wal().await
    }

    async fn incremental_vacuum(&self) -> CatalogResult<u64> {
        self.metastore.incremental_vacuum().await
    }

    async fn list_table_names(&self) -> CatalogResult<Vec<String>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT table_name FROM cayenne_table ORDER BY table_name",
                    params: vec![],
                },
                |row| row.get_string(0),
            )
            .await
    }

    async fn create_table(&self, mut options: CreateTableOptions) -> CatalogResult<String> {
        // A requested schema is brought in line with the Arrow map layout before Cayenne
        // does anything with it, so the declaration this table is persisted under, compared
        // against and evolved from is the same conforming one. A producer is free to declare
        // a `MAP`'s `entries` field nullable, which the layout forbids: the column decodes
        // and then fails in whichever kernel first rebuilds it, reporting `MapArray entries
        // cannot contain nulls` whether or not a null is involved. Correcting it is a repair
        // of an illegal declaration rather than a schema evolution — nullability lives in the
        // type and not in any buffer, so no file is rewritten — and it has to happen here
        // because the stored declaration is what every read is planned against and what the
        // write sink casts each incoming batch to.
        options.schema = conforming_schema(options.schema);

        let table_name = options.table_name.clone();
        let base_path = options.base_path.clone();

        validate_create_table_options(&options)?;
        // This metastore partitions a table into child tables, one per value, and has no
        // record for a spec whose values each file carries.
        if options.vortex_config.partition_spec.is_some() {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "table {table_name} has a partition spec, which only the object-native \
                     metastore keeps"
                ),
            });
        }

        // Check if table already exists first (read-only check).
        //
        // A row set, not a single-row query: `query_row_helper` reports "no rows" as an
        // error indistinguishable from a failed read, so treating any error as "absent"
        // lets a transient metastore failure — a busy lock, an I/O error, a full disk —
        // read as "this table has never existed". The create below would then mint a
        // second table over the first one's data, orphaning every file the stored table
        // still references, and report nothing. An empty `Vec` means absent; an error
        // stays an error.
        //
        // `init` creates `cayenne_table` before this catalog is handed out, so a missing
        // table is not a case this has to tolerate.
        let existing_table_id: Option<String> = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT table_id FROM cayenne_table WHERE table_name = ?1",
                    params: vec![MetastoreValue::Text(table_name.clone())],
                },
                |row| row.get_string(0),
            )
            .await
            .map_err(|source| CatalogError::Database {
                message: format!(
                    "Failed to look up table '{table_name}' in the Cayenne metastore, so its existing acceleration cannot be opened and creating a new table would orphan the data it already holds. Cause: {source}"
                ),
            })?
            .into_iter()
            .next();

        if existing_table_id.is_some() {
            let stored_metadata = match self
                .validate_existing_table_configuration(table_name.as_str(), &options)
                .await
            {
                Ok(stored_metadata) => stored_metadata,
                Err(CatalogError::ChangedConfiguration { .. }) => {
                    // Fall back to stored config — the warning was already logged by
                    // validate_existing_table_configuration.
                    self.get_table(&table_name).await?
                }
                Err(e) => return Err(e),
            };
            self.verify_stored_data_files(&stored_metadata, &options)
                .await?;
            return Ok(stored_metadata.table_id);
        }

        // Serialize schema using Arrow IPC format (supports all Arrow types)
        let schema_json = serialize_schema_ipc_base64(options.schema.as_ref())?;

        let primary_key_json = if options.primary_key.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&options.primary_key).map_err(|e| {
                CatalogError::InvalidOperation {
                    message: "Failed to serialize primary key.".to_string(),
                    source: Box::new(e),
                }
            })?)
        };
        let on_conflict_json = options.on_conflict.as_ref().map(ToString::to_string);

        let partition_column = options.partition_column.clone();

        // Generate table ID (UUIDv7)
        let table_id = uuid::Uuid::now_v7().to_string();

        // Generate initial snapshot UUID
        let initial_snapshot_id = uuid::Uuid::now_v7().to_string();

        // Create the initial snapshot directory *before* inserting the table
        // row into the metastore. This ensures the directory entry is durable
        // (with parent sync of the table root) before the catalog "commits"
        // the existence of a table pointing at this snapshot_id. This is the
        // final piece of the uniform local-FS durability contract (snapshot
        // dirs, _partitioned_wal/, deletions/, and now initial table creation).
        // Matches the contract we enforce everywhere else in the write path.
        // Memory mode (`mode: memory`) writes nothing to disk — the mem-tier is the
        // store and the metastore is an in-RAM memdb — so skip creating the initial
        // snapshot directory entirely.
        if !crate::is_object_store_path(&base_path) && !options.vortex_config.memory_mode {
            let table_root = std::path::PathBuf::from(&base_path).join(&table_id);
            let snapshot_dir = table_root.join(&initial_snapshot_id);

            if !snapshot_dir.exists() {
                tokio::fs::create_dir_all(&snapshot_dir)
                    .await
                    .map_err(|e| CatalogError::Io { source: e })?;

                // Sync the table root (parent of the new snapshot dir) so the
                // subdir entry is durable on local FS. Best-effort on the sync
                // itself (creation failure is already fatal above); this is
                // the same pattern used for the first _partitioned_wal/ and
                // first deletions/ subdirs.
                let table_root_for_sync = table_root.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = std::fs::File::open(&table_root_for_sync).and_then(|f| f.sync_all());
                })
                .await;
            }
        }

        // Serialize Vortex config to JSON
        let vortex_config_json = serde_json::to_string(&options.vortex_config).map_err(|e| {
            CatalogError::InvalidOperation {
                message: "Failed to serialize vortex config.".to_string(),
                source: Box::new(e),
            }
        })?;

        // Insert table metadata with initial snapshot
        let insert_result = self
            .metastore
            .execute_helper(ExecuteParams {
                sql: r"
                    INSERT INTO cayenne_table (
                        table_id, table_name, path, path_is_relative, schema_json, primary_key_json,
                        on_conflict_json, current_snapshot_id, partition_column, vortex_config_json
                    ) VALUES (
                     ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10
                    )
                ",
                params: vec![
                    MetastoreValue::Text(table_id.clone()),
                    MetastoreValue::Text(table_name.clone()),
                    MetastoreValue::Text(base_path.clone()),
                    MetastoreValue::Bool(false), // path_is_relative
                    MetastoreValue::Text(schema_json),
                    primary_key_json.map_or(MetastoreValue::Null, MetastoreValue::Text),
                    on_conflict_json.map_or(MetastoreValue::Null, MetastoreValue::Text),
                    MetastoreValue::Text(initial_snapshot_id.clone()),
                    partition_column.map_or(MetastoreValue::Null, MetastoreValue::Text),
                    MetastoreValue::Text(vortex_config_json),
                ],
            })
            .await;

        match insert_result {
            Ok(()) => {}
            Err(CatalogError::ConstraintViolation { .. }) => {
                match self
                    .validate_existing_table_configuration(table_name.as_str(), &options)
                    .await
                {
                    Ok(existing_table) => {
                        ensure_snapshot_directory_exists(&existing_table).await?;
                        return Ok(existing_table.table_id);
                    }
                    Err(CatalogError::ChangedConfiguration { .. }) => {
                        // Fall back to stored config — the warning was already logged.
                        let stored = self.get_table(&table_name).await?;
                        ensure_snapshot_directory_exists(&stored).await?;
                        return Ok(stored.table_id);
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        }

        // The initial snapshot directory was already created (with parent
        // sync) before the metastore INSERT, so the catalog row now points
        // at a durable directory. Nothing more to do here for local FS.

        Ok(table_id)
    }

    async fn get_table(&self, table_name: &str) -> CatalogResult<TableMetadata> {
        let table_name_owned = table_name.to_string();

        let results = self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT table_id,
                           table_name, path, path_is_relative, schema_json, primary_key_json,
                           on_conflict_json, current_snapshot_id, partition_column, vortex_config_json,
                           current_sequence_number
                    FROM cayenne_table
                    WHERE table_name = ?1
                    LIMIT 1
                ",
                    params: vec![MetastoreValue::Text(table_name_owned.clone())],
                },
                |row| {
                    let table_id = row.get_string(0)?;
                    let table_name = row.get_string(1)?;
                    let path = row.get_string(2)?;
                    let path_is_relative = row.get_bool(3)?;
                    let schema_json = row.get_string(4)?;
                    let primary_key_json = row.get_optional_string(5)?;
                    let on_conflict_json = row.get_optional_string(6)?;
                    let current_snapshot_id = row.get_string(7)?;
                    let partition_column = row.get_optional_string(8)?;
                    let vortex_config_json = row.get_optional_string(9)?;
                    let current_sequence_number = row.get_optional_i64(10)?.unwrap_or(0);

                    // A schema persisted before `create_table` began conforming its input —
                    // or by a Spice that predates it — still declares its `MAP` entries the way
                    // its producer did, and nothing else will ever repair it: the retention rule
                    // that keeps a stored schema canonical across a nullability difference is
                    // what holds it in place. Repairing it on the way out heals such a table on
                    // its next load without rewriting a single file.
                    let schema =
                        conforming_schema(Arc::new(deserialize_schema_ipc_base64(&schema_json)?));

                    // Parse primary key
                    let primary_key = if let Some(pk_json) = primary_key_json {
                        serde_json::from_str(&pk_json).map_err(|e| {
                            CatalogError::InvalidOperation {
                                message: "Failed to deserialize primary key".to_string(),
                                source: Box::new(e),
                            }
                        })?
                    } else {
                        vec![]
                    };

                    let on_conflict = if let Some(oc_str) = on_conflict_json {
                        Some(
                            datafusion_table_providers::util::on_conflict::OnConflict::try_from(
                                oc_str.as_str(),
                            )
                            .map_err(|e| CatalogError::InvalidOperation {
                                message: "Failed to deserialize on_conflict".to_string(),
                                source: Box::new(e),
                            })?,
                        )
                    } else {
                        None
                    };

                    // Parse vortex config
                    let vortex_config = if let Some(config_json) = vortex_config_json {
                        serde_json::from_str(&config_json).map_err(|e| {
                            CatalogError::InvalidOperation {
                                message: "Failed to deserialize vortex config.".to_string(),
                                source: Box::new(e),
                            }
                        })?
                    } else {
                        super::metadata::VortexConfig::default()
                    };

                    Ok(TableMetadata {
                        table_id,
                        table_name,
                        path,
                        path_is_relative,
                        schema,
                        primary_key,
                        on_conflict,
                        current_snapshot_id,
                        partition_column,
                        vortex_config,
                        current_sequence_number,
                    })
                },
            )
            .await
            .map_err(|e| CatalogError::FailedToGetTable {
                source: Box::new(e),
            })?;

        results
            .into_iter()
            .next()
            .ok_or(CatalogError::TableNotFound {
                table_name: table_name_owned,
            })
    }

    async fn update_table_schema(
        &self,
        table_id: &str,
        schema: &arrow_schema::SchemaRef,
    ) -> CatalogResult<()> {
        self.persist_table_schema(table_id, schema, false).await
    }

    async fn update_table_schema_dropping_statistics(
        &self,
        table_id: &str,
        schema: &arrow_schema::SchemaRef,
    ) -> CatalogResult<()> {
        self.persist_table_schema(table_id, schema, true).await
    }

    async fn set_current_snapshot(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        read_files: Option<&[String]>,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
    ) -> CatalogResult<()> {
        if manifest.is_some() {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "Atomic rewrite manifests require the object-native catalog".to_owned(),
            });
        }
        // Same transaction/retry envelope as `commit_compaction`: the pointer and
        // the replaced snapshot's files are read inside the transaction that
        // swaps it, so a replacement or a commit into the snapshot landing in
        // between conflicts with this transaction instead of being overwritten.
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        if max_attempts == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "set_current_snapshot requires at least one attempt".to_string(),
            });
        }

        for attempt in 1..=max_attempts {
            let tx = self.begin_transaction().await.map_err(|e| {
                CatalogError::FailedToSetCurrentSnapshot {
                    source: Box::new(e),
                }
            })?;
            let swapped = async {
                Self::swap_current_snapshot_in_txn(
                    &*tx,
                    table_id,
                    replaced_snapshot_id,
                    new_snapshot_id,
                )
                .await?;
                match read_files {
                    Some(read) => {
                        Self::ensure_snapshot_files_read_in_txn(
                            &*tx,
                            table_id,
                            replaced_snapshot_id,
                            read,
                        )
                        .await
                    }
                    None => Ok(()),
                }
            }
            .await;
            if let Err(e) = swapped {
                if is_retryable_write_conflict(&e)
                    && end_conflicted_attempt(
                        tx,
                        attempt,
                        max_attempts,
                        "swap the current snapshot pointer",
                    )
                    .await
                {
                    continue;
                }
                return Err(e);
            }
            match tx.commit().await {
                Ok(()) => return Ok(()),
                Err(e) if attempt < max_attempts && is_retryable_write_conflict(&e) => {
                    let delay = retry_backoff_delay(attempt);
                    tracing::debug!(
                        attempt,
                        max_attempts,
                        ?delay,
                        "Retrying snapshot pointer swap after commit conflict"
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(e) => {
                    return Err(CatalogError::FailedToSetCurrentSnapshot {
                        source: Box::new(e),
                    });
                }
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "set_current_snapshot exhausted {max_attempts} attempts without success or a terminal error"
            ),
        })
    }

    async fn add_delete_file(&self, delete_file: DeleteFile) -> CatalogResult<String> {
        refuse_inline_deletion_vectors(std::slice::from_ref(&delete_file))?;
        // Generate delete file ID (UUIDv7)
        let delete_file_id = uuid::Uuid::now_v7().to_string();

        // Insert delete file record
        let insert_result = self
            .metastore
            .execute_helper(ExecuteParams {
                sql: r"
                INSERT INTO cayenne_delete_file (
                    delete_file_id, table_id, path, path_is_relative,
                    format, delete_count, file_size_bytes, source_data_file_path, sequence_number,
                    reinsert_sequence
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10
                )
            ",
                params: vec![
                    MetastoreValue::Text(delete_file_id.clone()),
                    MetastoreValue::Text(delete_file.table_id.clone()),
                    MetastoreValue::Text(delete_file.path.clone()),
                    MetastoreValue::Bool(delete_file.path_is_relative),
                    MetastoreValue::Text(delete_file.format.clone()),
                    MetastoreValue::Integer(delete_file.delete_count),
                    MetastoreValue::Integer(delete_file.file_size_bytes),
                    delete_file
                        .source_data_file_path
                        .clone()
                        .map_or(MetastoreValue::Null, MetastoreValue::Text),
                    MetastoreValue::Integer(delete_file.sequence_number),
                    delete_file
                        .reinsert_sequence
                        .map_or(MetastoreValue::Null, MetastoreValue::Integer),
                ],
            })
            .await;

        match insert_result {
            Ok(()) => Ok(delete_file_id),
            Err(CatalogError::ConstraintViolation { message })
                if is_delete_file_unique_constraint_violation_message(&message) =>
            {
                // Another concurrent operation inserted first — only treat this as idempotent
                // when the existing row matches the incoming delete-file metadata.
                let existing_record = self
                    .existing_delete_file_record(&delete_file.table_id, &delete_file.path)
                    .await
                    .map_err(|e| CatalogError::FailedToAddDeleteFile {
                        source: Box::new(e),
                    })?
                    .ok_or_else(|| CatalogError::ConstraintViolation {
                        message: format!(
                            "Delete file path '{}' for table '{}' hit a unique constraint but the existing row could not be found",
                            delete_file.path, delete_file.table_id
                        ),
                    })?;

                validate_existing_delete_file_record(&delete_file, &existing_record).map_err(
                    |e| CatalogError::FailedToAddDeleteFile {
                        source: Box::new(e),
                    },
                )?;

                Ok(existing_record.delete_file_id)
            }
            Err(e) => Err(CatalogError::FailedToAddDeleteFile {
                source: Box::new(e),
            }),
        }
    }

    async fn add_delete_files(&self, delete_files: Vec<DeleteFile>) -> CatalogResult<()> {
        const MAX_PARAMS: usize = 32_000;
        const PARAMS_PER_ROW: usize = 10;

        if delete_files.is_empty() {
            return Ok(());
        }
        let table_id = delete_files[0].table_id.as_str();
        for delete_file in &delete_files {
            if delete_file.table_id != table_id {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Delete-file table_id '{}' does not match atomic delete table_id '{table_id}'",
                        delete_file.table_id
                    ),
                });
            }
        }
        let txn = self.begin_transaction().await?;
        for chunk in delete_files.chunks(MAX_PARAMS / PARAMS_PER_ROW) {
            let (sql, params) = Self::build_insert_delete_files_chunk_sql(chunk)?;
            txn.execute(ExecuteParams { sql: &sql, params }).await?;
        }
        txn.commit().await
    }

    async fn commit_delete_files_with_inlined_rewrite(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        replaced_delete_file_ids: Vec<String>,
        removed_files: crate::catalog::RemovedDataFiles,
    ) -> CatalogResult<()> {
        const MAX_PARAMS: usize = 32_000;
        const PARAMS_PER_DELETE_FILE: usize = 10;

        if !removed_files.is_empty() {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "Cannot remove data files of table_id '{table_id}' in a delete commit: the SQLite metastore keeps no retirement record"
                ),
            });
        }
        ensure_raw_inline_entries(&updated_data)?;

        for delete_file in &delete_files {
            if delete_file.table_id != table_id {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Delete-file table_id '{}' does not match combined delete table_id '{table_id}'",
                        delete_file.table_id
                    ),
                });
            }
        }
        for updated in &updated_data {
            if updated.table_id != table_id || updated.inlined_id.is_empty() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Updated inline row must match combined delete table_id '{table_id}' and include an inlined_id"
                    ),
                });
            }
        }
        let txn = self.begin_transaction().await?;
        if !replaced_delete_file_ids.is_empty() {
            txn.execute_many(
                "DELETE FROM cayenne_delete_file WHERE table_id = ?1 AND delete_file_id = ?2",
                replaced_delete_file_ids
                    .into_iter()
                    .map(|id| {
                        vec![
                            MetastoreValue::Text(table_id.to_string()),
                            MetastoreValue::Text(id),
                        ]
                    })
                    .collect(),
            )
            .await?;
        }
        for chunk in delete_files.chunks(MAX_PARAMS / PARAMS_PER_DELETE_FILE) {
            let (sql, params) = Self::build_insert_delete_files_chunk_sql(chunk)?;
            txn.execute(ExecuteParams { sql: &sql, params }).await?;
        }
        for updated in &updated_data {
            txn.query_row_values(QueryRowParams {
                sql: "SELECT inlined_id FROM cayenne_inlined_data WHERE table_id = ?1 AND inlined_id = ?2",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(updated.inlined_id.clone()),
                ],
            })
            .await?;
            txn.execute(ExecuteParams {
                sql: "UPDATE cayenne_inlined_data SET data_ipc = ?1, record_count = ?2 WHERE table_id = ?3 AND inlined_id = ?4",
                params: vec![
                    MetastoreValue::Blob(updated.data_ipc.clone()),
                    MetastoreValue::Integer(updated.record_count),
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(updated.inlined_id.clone()),
                ],
            })
            .await?;
        }
        Self::delete_inlined_ids_in_txn(
            txn.as_ref(),
            DELETE_INLINED_DATA_BY_ID_SQL,
            table_id,
            &deleted_inlined_ids,
        )
        .await?;
        txn.commit().await
    }

    async fn commit_mem_tier_durable(&self, mut commit: MemTierDurableCommit) -> CatalogResult<()> {
        if !commit.full_text_runs.is_empty() || !commit.lookup_runs.is_empty() {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "Index run publication requires the object-native catalog".to_owned(),
            });
        }
        commit.ensure_names_only_the_required_snapshot()?;
        let table_id = &commit.table_id;
        ensure_reinsert_keys_have_key_based_delete_file(
            table_id,
            &commit.reinsert_delete_files,
            commit.insert_pk_bytes.len(),
        )?;
        // Reinsert metadata lives on the key-vector rows, not in per-key
        // insert records. Stamp only the reinsert group: pure deletes must
        // remain delete-only even when the same commit also appends rows.
        let reinsert_sequence =
            (!commit.insert_pk_bytes.is_empty()).then_some(commit.sequence_number);
        for file in &mut commit.pure_delete_files {
            file.reinsert_sequence = None;
        }
        for file in &mut commit.reinsert_delete_files {
            if reinsert_sequence.is_some_and(|seq| seq <= file.sequence_number) {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Insert sequence {} must exceed delete sequence {}",
                        commit.sequence_number, file.sequence_number
                    ),
                });
            }
            file.reinsert_sequence = if file.deletion_type == DeletionType::KeyBased {
                reinsert_sequence
            } else {
                None
            };
        }
        commit
            .pure_delete_files
            .append(&mut commit.reinsert_delete_files);
        if commit
            .pure_delete_files
            .iter()
            .any(|file| file.table_id != *table_id)
            || commit
                .inline_data
                .iter()
                .any(|data| data.table_id != *table_id)
            || commit
                .table_statistics
                .as_ref()
                .is_some_and(|stats| stats.table_id != *table_id)
            || commit
                .manifest_files
                .iter()
                .any(|file| file.table_id != *table_id)
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!("Mem-tier commit rows must belong to table '{table_id}'"),
            });
        }
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        for attempt in 1..=max_attempts {
            let result = async {
                let tx = self.begin_transaction().await?;
                let applied = async {
                    if let Some(snapshot_id) = &commit.requires_current_snapshot {
                        Self::ensure_current_snapshot_in_txn(tx.as_ref(), table_id, snapshot_id)
                            .await?;
                    }
                    Self::apply_inlined_mutation_in_txn(
                        tx.as_ref(),
                        table_id,
                        &[],
                        &commit.removed_inlined_ids,
                        &commit.inline_data,
                        commit.sequence_number,
                    )
                    .await?;
                    Self::delete_inlined_ids_in_txn(
                        tx.as_ref(),
                        DELETE_INLINED_DELETE_BY_ID_SQL,
                        table_id,
                        &commit.removed_inlined_delete_ids,
                    )
                    .await?;
                    for chunk in commit.pure_delete_files.chunks(32_000 / 10) {
                        let (sql, params) = Self::build_insert_delete_files_chunk_sql(chunk)?;
                        tx.execute(ExecuteParams { sql: &sql, params }).await?;
                    }
                    if let Some(snapshot) = &commit.snapshot_sequence {
                        tx.execute(ExecuteParams {
                            sql: SNAPSHOT_SEQUENCE_UPSERT_SQL,
                            params: vec![
                                MetastoreValue::Text(table_id.clone()),
                                MetastoreValue::Text(snapshot.snapshot_id.clone()),
                                MetastoreValue::Integer(snapshot.sequence_number),
                            ],
                        })
                        .await?;
                    }
                    if commit.clear_inlined {
                        for sql in [
                            "DELETE FROM cayenne_inlined_data WHERE table_id = ?1",
                            "DELETE FROM cayenne_inlined_delete WHERE table_id = ?1",
                        ] {
                            tx.execute(ExecuteParams {
                                sql,
                                params: vec![MetastoreValue::Text(table_id.clone())],
                            })
                            .await?;
                        }
                    }
                    // Three parameters per row, below SQLite's 32 766 limit.
                    for chunk in commit.insert_records.chunks(32_000 / 3) {
                        let (sql, params) = Self::build_insert_records_chunk_sql(
                            table_id,
                            chunk,
                            commit.sequence_number,
                        );
                        tx.execute(ExecuteParams { sql: &sql, params }).await?;
                    }
                    if let Some(stats) = &commit.table_statistics {
                        tx.execute(ExecuteParams {
                            sql: TABLE_STATISTICS_UPSERT_SQL,
                            params: table_statistics_params(stats),
                        })
                        .await?;
                    }
                    for file in &commit.manifest_files {
                        tx.execute(ExecuteParams {
                            sql: SNAPSHOT_FILE_UPSERT_SQL,
                            params: snapshot_file_params(file),
                        })
                        .await?;
                    }
                    if let Some(snapshot_id) = &commit.keep_file_statistics_of {
                        tx.execute(ExecuteParams {
                            sql: "DELETE FROM cayenne_snapshot_file_statistics \
                                  WHERE table_id = ?1 AND snapshot_id != ?2",
                            params: vec![
                                MetastoreValue::Text(table_id.clone()),
                                MetastoreValue::Text(snapshot_id.clone()),
                            ],
                        })
                        .await?;
                    }
                    CatalogResult::Ok(())
                }
                .await;
                if let Err(error) = applied {
                    tx.rollback().await?;
                    return Err(error);
                }
                tx.commit().await
            }
            .await;
            match result {
                Ok(()) => return Ok(()),
                Err(error) => {
                    if !retry_on_metastore_write_conflict(
                        &error,
                        attempt,
                        max_attempts,
                        "commit mem-tier metadata",
                    )
                    .await
                    {
                        return Err(error);
                    }
                }
            }
        }
        Err(CatalogError::InvalidOperationNoSource {
            message: "Mem-tier commit exhausted write attempts".to_string(),
        })
    }

    async fn get_table_delete_files(&self, table_id: &str) -> CatalogResult<Vec<DeleteFile>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT delete_file_id, table_id, path, path_is_relative,
                        format, delete_count, file_size_bytes, source_data_file_path, sequence_number,
                        reinsert_sequence
                 FROM cayenne_delete_file
                 WHERE table_id = ?1",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    Ok(DeleteFile {
                        delete_file_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        source_data_file_path: row.get_optional_string(7)?,
                        path: row.get_string(2)?,
                        path_is_relative: row.get_bool(3)?,
                        format: row.get_string(4)?,
                        delete_count: row.get_i64(5)?,
                        file_size_bytes: row.get_i64(6)?,
                        // The actual deletion type is determined when reading the file
                        // based on the schema (row_id = position-based, row_key = key-based)
                        deletion_type: crate::metadata::DeletionType::default(),
                        sequence_number: row.get_optional_i64(8)?.unwrap_or(0),
                        // Metadata-only publish: NULL on legacy rows / pure deletes →
                        // the merge-on-read load falls back to cayenne_insert_record.
                        reinsert_sequence: row.get_optional_i64(9)?,
                        inline: None,
                    })
                },
            )
            .await
            .map_err(|e| CatalogError::FailedToGetTableDeleteFiles {
                source: Box::new(e),
            })
    }

    // INVARIANT (orphaned-DV cleanup): this is a low-level pointer flip on the
    // live catalog. Today it is only used as part of a wholesale, self-contained
    // Acceleration Snapshot restore, which re-extracts the snapshot's OWN data and
    // deletion-vector (`.arrow`) files and metastore before/around this flip and
    // reloads the provider from scratch — so it never reuses the live table's files.
    // The orphaned-DV cleanup (`CayenneTableProvider::sweep_orphaned_deletion_vectors`)
    // relies on that: it deletes DV files once they are below the surviving-sequence
    // floor. If this primitive is ever used to flip `current_snapshot_id` to an
    // OLDER snapshot on a LIVE table WITHOUT re-extracting its files, that older
    // state could reference DV files the sweep already deleted. Before doing so,
    // either keep orphaned DVs alive longer or reject restoring below the cleanup
    // point. See the matching note on `sweep_orphaned_deletion_vectors`.
    async fn get_orphan_eligible_delete_files(
        &self,
        table_id: &str,
        max_sequence: i64,
        limit: usize,
    ) -> CatalogResult<Vec<DeleteFile>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT delete_file_id, table_id, path, path_is_relative,
                        format, delete_count, file_size_bytes, source_data_file_path, sequence_number,
                        reinsert_sequence
                 FROM cayenne_delete_file
                 WHERE table_id = ?1 AND source_data_file_path IS NULL AND sequence_number <= ?2
                 LIMIT ?3",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Integer(max_sequence),
                        MetastoreValue::Integer(limit),
                    ],
                },
                |row| {
                    Ok(DeleteFile {
                        delete_file_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        source_data_file_path: row.get_optional_string(7)?,
                        path: row.get_string(2)?,
                        path_is_relative: row.get_bool(3)?,
                        format: row.get_string(4)?,
                        delete_count: row.get_i64(5)?,
                        file_size_bytes: row.get_i64(6)?,
                        deletion_type: crate::metadata::DeletionType::default(),
                        sequence_number: row.get_optional_i64(8)?.unwrap_or(0),
                        reinsert_sequence: row.get_optional_i64(9)?,
                        inline: None,
                    })
                },
            )
            .await
            .map_err(|e| CatalogError::FailedToGetTableDeleteFiles {
                source: Box::new(e),
            })
    }

    async fn remove_delete_files(
        &self,
        table_id: &str,
        delete_file_ids: &[String],
    ) -> CatalogResult<()> {
        use std::fmt::Write as _;

        const PREFIX: &str =
            "DELETE FROM cayenne_delete_file WHERE table_id = ?1 AND delete_file_id IN (";
        // SQLite binds at most 32,766 parameters in one statement, one of them the
        // table id. The chunks share one transaction, so every row goes or none.
        const MAX_PARAMS: usize = 32_000;

        if delete_file_ids.is_empty() {
            return Ok(());
        }
        let txn = self.begin_transaction().await?;
        for chunk in delete_file_ids.chunks(MAX_PARAMS - 1) {
            let mut sql = String::with_capacity(PREFIX.len() + chunk.len() * 6 + 1);
            sql.push_str(PREFIX);
            for idx in 0..chunk.len() {
                if idx > 0 {
                    sql.push_str(", ");
                }
                let _ = write!(sql, "?{}", idx + 2);
            }
            sql.push(')');

            let mut params = Vec::with_capacity(chunk.len() + 1);
            params.push(MetastoreValue::Text(table_id.to_string()));
            for id in chunk {
                params.push(MetastoreValue::Text(id.clone()));
            }
            txn.execute(ExecuteParams { sql: &sql, params }).await?;
        }
        txn.commit().await
    }

    async fn replace_key_delete_files(
        &self,
        table_id: &str,
        _replaced_ids: &[String],
        _replacement: DeleteFile,
    ) -> CatalogResult<bool> {
        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "Cannot replace the key deletion vectors of table_id '{table_id}': the SQLite metastore keeps no retirement record"
            ),
        })
    }

    async fn clear_delete_files(&self, table_id: &str) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_delete_file WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .map_err(|e| CatalogError::FailedToGetTableDeleteFiles {
                source: Box::new(e),
            })?;
        Ok(())
    }

    async fn increment_sequence_number(&self, table_id: &str) -> CatalogResult<i64> {
        self.reserve_sequence_numbers(table_id, 1).await
    }

    async fn reserve_sequence_numbers(&self, table_id: &str, count: u32) -> CatalogResult<i64> {
        if count == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "reserve_sequence_numbers called with count=0".to_string(),
            });
        }
        let delta = i64::from(count);
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;

        // De-`BEGIN IMMEDIATE` the reservation (cycle-4 lever (e)). The reservation
        // is a SINGLE read-modify-write statement that touches only the table's
        // control row:
        //   `UPDATE cayenne_table SET current_sequence_number =
        //        current_sequence_number + ?2 WHERE table_id = ?1
        //    RETURNING current_sequence_number`
        // Previously this ran inside an explicit `begin_transaction()` whose
        // `BEGIN IMMEDIATE` (sqlite.rs:952) grabs the per-table WAL *reserved write
        // lock* and HOLDS it across BEGIN → UPDATE → COMMIT. On a heavy-upsert
        // table that lock is contended by the same table's spawned Stage-B
        // finalize and by the next batch's Stage-A folded transaction, so the
        // reservation busy-waits for the whole alternation window (measured 74 ms
        // as `stage_seq_reserve`).
        //
        // SQLite executes a bare AUTOCOMMIT `UPDATE … RETURNING` as one atomic
        // statement: it takes the write lock, performs the read-modify-write, and
        // RELEASES the lock the instant the statement completes — no held
        // transaction window. Two concurrent autocommit reservations are still
        // serialized by the single WAL writer and each observes the other's
        // committed increment (the read-modify-write is atomic WITHIN the
        // statement, identical isolation to wrapping it in `BEGIN IMMEDIATE`).
        // So this is PROVABLY EQUIVALENT under concurrency while removing one full
        // reserved-lock acquire/hold cycle per staged batch. The same retry-on-
        // `SQLITE_BUSY` loop is preserved (a single autocommit statement can still
        // return `SQLITE_BUSY` if it cannot acquire the writer within
        // `busy_timeout`).
        for attempt in 1..=max_attempts {
            let new_high = match self
                .metastore
                .query_row_helper(
                    QueryRowParams {
                        sql: "UPDATE cayenne_table SET current_sequence_number = current_sequence_number + ?2 WHERE table_id = ?1 RETURNING current_sequence_number",
                        params: vec![
                            MetastoreValue::Text(table_id.to_string()),
                            MetastoreValue::Integer(delta),
                        ],
                    },
                    |row| row.get_i64(0),
                )
                .await
            {
                Ok(new_high) => new_high,
                Err(e) => {
                    if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                        sleep_before_metastore_write_retry(
                            attempt,
                            max_attempts,
                            "reserve sequence number block",
                        )
                        .await;
                        continue;
                    }
                    if is_query_returned_no_rows(&e) {
                        return Err(CatalogError::InvalidOperationNoSource {
                            message: format!(
                                "Cannot reserve {count} sequence numbers for table_id '{table_id}': table row does not exist"
                            ),
                        });
                    }
                    return Err(CatalogError::InvalidOperation {
                        message: format!("Failed to reserve {count} sequence numbers"),
                        source: Box::new(e),
                    });
                }
            };

            // The reserved block is [new_high - delta + 1, new_high].
            return Ok(new_high - delta + 1);
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "reserve_sequence_numbers exhausted {max_attempts} retry attempts after retryable write conflicts"
            ),
        })
    }

    async fn get_sequence_number(&self, table_id: &str) -> CatalogResult<i64> {
        self.metastore
            .query_row_helper(
                QueryRowParams {
                    sql: "SELECT current_sequence_number FROM cayenne_table WHERE table_id = ?1",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| row.get_i64(0),
            )
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to get sequence number".to_string(),
                source: Box::new(e),
            })
    }

    async fn add_insert_record(
        &self,
        table_id: &str,
        pk_bytes: Vec<u8>,
        sequence_number: i64,
    ) -> CatalogResult<()> {
        // Use INSERT OR REPLACE to update sequence if the (table_id, pk_bytes)
        // composite PK already exists.
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "INSERT OR REPLACE INTO cayenne_insert_record (table_id, pk_bytes, sequence_number) VALUES (?1, ?2, ?3)",
                params: vec![
                    blob_keyed_table_id_value(table_id),
                    MetastoreValue::Blob(pk_bytes),
                    MetastoreValue::Integer(sequence_number),
                ],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to add insert record entry".to_string(),
                source: Box::new(e),
            })?;
        Ok(())
    }

    async fn add_insert_records_batch(
        &self,
        table_id: &str,
        pk_bytes_list: Vec<Vec<u8>>,
        sequence_number: i64,
    ) -> CatalogResult<()> {
        // SQLite has a compile-time limit of SQLITE_MAX_VARIABLE_NUMBER (default
        // 32 766) parameters per prepared statement.  Each row needs 3 params
        // (table_id, pk_bytes, sequence_number), so we chunk the list to stay
        // within the limit.
        //
        // All chunks are wrapped in a single transaction so the operation is
        // atomic: either every chunk is applied or none is.
        const PARAMS_PER_ROW: usize = 3;
        const MAX_PARAMS: usize = 32_000; // conservative cap below the 32 766 default
        const MAX_ROWS_PER_CHUNK: usize = MAX_PARAMS / PARAMS_PER_ROW;

        if pk_bytes_list.is_empty() {
            return Ok(());
        }

        // Single chunk that fits within the parameter limit — no transaction
        // overhead needed.
        if pk_bytes_list.len() <= MAX_ROWS_PER_CHUNK {
            return self
                .insert_records_chunk(table_id, pk_bytes_list, sequence_number)
                .await;
        }

        // Multiple chunks required — use a proper transaction for atomicity.
        // The transaction holds exclusive access to the connection, preventing
        // concurrent operations from interleaving BEGIN/COMMIT boundaries.
        let tx = self.metastore.begin_transaction().await.map_err(|e| {
            CatalogError::InvalidOperation {
                message: "Failed to begin transaction for batch insert records".to_string(),
                source: Box::new(e),
            }
        })?;

        for chunk in pk_bytes_list.chunks(MAX_ROWS_PER_CHUNK) {
            let (sql, params) =
                Self::build_insert_records_chunk_sql(table_id, chunk, sequence_number);
            if let Err(e) = tx.execute(ExecuteParams { sql: &sql, params }).await {
                // Transaction auto-rolls-back on drop.
                return Err(CatalogError::InvalidOperation {
                    message: "Failed to add insert record entries in batch".to_string(),
                    source: Box::new(e),
                });
            }
        }

        tx.commit()
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to commit transaction for batch insert records".to_string(),
                source: Box::new(e),
            })?;

        Ok(())
    }

    async fn get_insert_records(
        &self,
        table_id: &str,
    ) -> CatalogResult<std::collections::HashMap<Box<[u8]>, i64>> {
        let results: Vec<(Vec<u8>, i64)> = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT pk_bytes, sequence_number FROM cayenne_insert_record WHERE table_id = ?1",
                    params: vec![blob_keyed_table_id_value(table_id)],
                },
                |row| {
                    let pk_bytes = row.get_blob(0)?;
                    let sequence_number = row.get_i64(1)?;
                    Ok((pk_bytes, sequence_number))
                },
            )
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to get insert records".to_string(),
                source: Box::new(e),
            })?;

        // Pre-size the map so the load path skips bucket reallocations as the
        // insert-record set grows; `collect()` starts from capacity 0 and grows
        // by doubling.
        let mut map = std::collections::HashMap::<Box<[u8]>, i64>::with_capacity(results.len());
        for (pk, seq) in results {
            map.insert(pk.into_boxed_slice(), seq);
        }
        Ok(map)
    }

    async fn clear_insert_records(&self, table_id: &str) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_insert_record WHERE table_id = ?1",
                params: vec![blob_keyed_table_id_value(table_id)],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to clear insert records".to_string(),
                source: Box::new(e),
            })?;
        Ok(())
    }

    async fn set_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
        sequence_number: i64,
        files: Option<&[SnapshotFile]>,
    ) -> CatalogResult<()> {
        if let Some(files) = files {
            let mut tx =
                self.begin_transaction()
                    .await
                    .map_err(|e| CatalogError::InvalidOperation {
                        message: "Failed to set snapshot sequence".to_string(),
                        source: Box::new(e),
                    })?;
            self.replace_snapshot_files_in_txn(&mut *tx, table_id, snapshot_id, files)
                .await?;
            tx.execute(ExecuteParams {
                sql: SNAPSHOT_SEQUENCE_UPSERT_SQL,
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(snapshot_id.to_string()),
                    MetastoreValue::Integer(sequence_number),
                ],
            })
            .await?;
            return tx
                .commit()
                .await
                .map_err(|e| CatalogError::InvalidOperation {
                    message: "Failed to set snapshot sequence".to_string(),
                    source: Box::new(e),
                });
        }
        self.metastore
            .execute_helper(ExecuteParams {
                sql: SNAPSHOT_SEQUENCE_UPSERT_SQL,
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(snapshot_id.to_string()),
                    MetastoreValue::Integer(sequence_number),
                ],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to set snapshot sequence".to_string(),
                source: Box::new(e),
            })?;
        Ok(())
    }

    async fn get_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<Option<i64>> {
        let results: Vec<i64> = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT sequence_number FROM cayenne_snapshot_sequence WHERE table_id = ?1 AND snapshot_id = ?2",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(snapshot_id.to_string()),
                    ],
                },
                |row| row.get_i64(0),
            )
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to get snapshot sequence".to_string(),
                source: Box::new(e),
            })?;

        Ok(results.into_iter().next())
    }

    async fn get_all_snapshot_sequences(
        &self,
        table_id: &str,
    ) -> CatalogResult<HashMap<String, i64>> {
        let results: Vec<(String, i64)> = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT snapshot_id, sequence_number FROM cayenne_snapshot_sequence WHERE table_id = ?1",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    let snapshot_id = row.get_string(0)?;
                    let seq = row.get_i64(1)?;
                    Ok((snapshot_id, seq))
                },
            )
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to get all snapshot sequences".to_string(),
                source: Box::new(e),
            })?;

        Ok(results.into_iter().collect())
    }

    async fn clear_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_snapshot_sequence WHERE table_id = ?1 AND snapshot_id = ?2",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(snapshot_id.to_string()),
                ],
            })
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: format!("Failed to clear snapshot sequence for {snapshot_id}"),
                source: Box::new(e),
            })
    }

    async fn commit_compaction(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
    ) -> CatalogResult<()> {
        // Execute all operations atomically using a proper transaction.
        //
        // Order matters for crash safety (enforced by `commit_compaction_in_txn`):
        // 1. Clear delete files first - they reference the old snapshot's data
        // 2. Clear insert records - they correspond to the cleared delete files
        // 3. Clear snapshot sequences - protected snapshots are no longer needed
        //    after compaction since all data is merged into the new snapshot
        // 4. Update snapshot pointer - commits the new snapshot as active
        //
        // Devil's advocate (to be really sure): one could worry that clearing the
        // delete files *before* advancing the snapshot pointer opens a window where
        // a concurrent query on the old snapshot would lose its deletion vectors.
        // This is prevented by the `listing_fence` + `protected_snapshots` mechanism
        // (queries that started on the old snapshot hold a protected entry, so the
        // old snapshot directory is not cleaned until they finish, and they captured
        // the delete files at scan start time).
        //
        // If the process crashes anywhere in the batch or before the background
        // cleanup runs, the worst observable state is "old snapshot still current,
        // but its delete files are gone from the catalog". This means any deletions
        // that were pending at compaction time are lost (the rows that should have
        // been deleted are still visible until the next successful compaction),
        // but **no deleted row is ever resurrected after it was once successfully
        // deleted in a prior snapshot**, and no data file is ever lost. This is an
        // acceptable "at-least-once deletion" anomaly for a best-effort compaction
        // system, and is the documented tradeoff.
        //
        // The new snapshot is always written + fsynced *before* this catalog
        // transaction is even attempted, so a crash before the pointer move leaves
        // an orphaned (but harmless) new snapshot directory.
        //
        // A concurrent write can fail the transaction with SQLITE_BUSY/SQLITE_LOCKED,
        // raised by a statement or by the COMMIT. Either way the attempt is rolled
        // back, so retry it a few times with backoff.
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        if max_attempts == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "commit_compaction requires at least one attempt".to_string(),
            });
        }

        for attempt in 1..=max_attempts {
            let mut tx = self.begin_transaction().await.map_err(|e| {
                CatalogError::FailedToSetCurrentSnapshot {
                    source: Box::new(e),
                }
            })?;

            match self
                .commit_compaction_in_txn(&mut *tx, table_id, replaced_snapshot_id, new_snapshot_id)
                .await
            {
                Ok(()) => match tx.commit().await {
                    Ok(()) => return Ok(()),
                    Err(e) if attempt < max_attempts && is_retryable_write_conflict(&e) => {
                        let delay = retry_backoff_delay(attempt);
                        tracing::debug!(
                            attempt,
                            max_attempts,
                            ?delay,
                            "Retrying compaction transaction after commit conflict"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    Err(e) => {
                        return Err(CatalogError::FailedToSetCurrentSnapshot {
                            source: Box::new(e),
                        });
                    }
                },
                Err(e) if is_retryable_write_conflict(&e) => {
                    if !end_conflicted_attempt(tx, attempt, max_attempts, "commit compaction").await
                    {
                        return Err(e);
                    }
                }
                Err(e) => {
                    // Transaction auto-rolls-back on drop.
                    return Err(e);
                }
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "commit_compaction exhausted {max_attempts} attempts without success or a terminal error"
            ),
        })
    }

    async fn commit_compaction_fenced(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        clear: crate::catalog::TombstoneClear<'_>,
        protected_snapshot_ids_to_clear: &[String],
        read_files: Option<&[String]>,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
        table_statistics: Option<crate::catalog::StatisticsCommit<'_>>,
    ) -> CatalogResult<()> {
        if manifest.is_some() {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "Atomic rewrite manifests require the object-native catalog".to_owned(),
            });
        }
        let table_statistics = table_statistics.map(|commit| commit.record);
        if table_statistics.is_some_and(|stats| stats.table_id != table_id) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!("Compaction statistics must belong to table '{table_id}'"),
            });
        }
        // Same transaction/retry envelope as `commit_compaction`; only the
        // in-txn mutation differs (sequence/id-bounded instead of wholesale).
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        if max_attempts == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "commit_compaction_fenced requires at least one attempt".to_string(),
            });
        }

        for attempt in 1..=max_attempts {
            let mut tx = self.begin_transaction().await.map_err(|e| {
                CatalogError::FailedToSetCurrentSnapshot {
                    source: Box::new(e),
                }
            })?;

            let applied = async {
                self.commit_compaction_fenced_in_txn(
                    &mut *tx,
                    table_id,
                    ReplacedSnapshot {
                        snapshot_id: replaced_snapshot_id,
                        read_files,
                    },
                    new_snapshot_id,
                    clear,
                    protected_snapshot_ids_to_clear,
                )
                .await?;
                if let Some(stats) = table_statistics {
                    tx.execute(ExecuteParams {
                        sql: TABLE_STATISTICS_UPSERT_SQL,
                        params: table_statistics_params(stats),
                    })
                    .await?;
                }
                Ok::<(), CatalogError>(())
            }
            .await;
            match applied {
                Ok(()) => match tx.commit().await {
                    Ok(()) => return Ok(()),
                    Err(e) if attempt < max_attempts && is_retryable_write_conflict(&e) => {
                        let delay = retry_backoff_delay(attempt);
                        tracing::debug!(
                            attempt,
                            max_attempts,
                            ?delay,
                            "Retrying fenced compaction transaction after commit conflict"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    Err(e) => {
                        return Err(CatalogError::FailedToSetCurrentSnapshot {
                            source: Box::new(e),
                        });
                    }
                },
                Err(e) if is_retryable_write_conflict(&e) => {
                    if !end_conflicted_attempt(
                        tx,
                        attempt,
                        max_attempts,
                        "commit fenced compaction",
                    )
                    .await
                    {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "commit_compaction_fenced exhausted {max_attempts} attempts without success or a terminal error"
            ),
        })
    }

    async fn swap_protected_snapshots(
        &self,
        table_id: &str,
        old_snapshot_ids: &[String],
        new_snapshot_id: &str,
        new_sequence_number: i64,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
    ) -> CatalogResult<bool> {
        if manifest.is_some_and(|m| !m.full_text_runs.is_empty() || !m.lookup_runs.is_empty()) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "Index run publication requires the object-native catalog".to_owned(),
            });
        }
        let files = manifest.map(|m| m.files);
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        if max_attempts == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "swap_protected_snapshots requires at least one attempt".to_string(),
            });
        }

        for attempt in 1..=max_attempts {
            let mut tx = self.begin_transaction().await.map_err(|e| {
                CatalogError::FailedToSetCurrentSnapshot {
                    source: Box::new(e),
                }
            })?;

            let swapped = async {
                if let Some(files) = files {
                    self.replace_snapshot_files_in_txn(&mut *tx, table_id, new_snapshot_id, files)
                        .await?;
                }
                self.swap_protected_snapshots_in_txn(
                    &mut *tx,
                    table_id,
                    old_snapshot_ids,
                    new_snapshot_id,
                    new_sequence_number,
                )
                .await
            }
            .await;
            match swapped {
                // CAS guard failed — an input snapshot is no longer active.
                // Nothing commits: dropping the transaction rolls back any
                // manifest rows it wrote.
                Ok(false) => return Ok(false),
                Ok(true) => match tx.commit().await {
                    Ok(()) => return Ok(true),
                    Err(e) if attempt < max_attempts && is_retryable_write_conflict(&e) => {
                        let delay = retry_backoff_delay(attempt);
                        tracing::debug!(
                            attempt,
                            max_attempts,
                            ?delay,
                            "Retrying protected-snapshot swap after commit conflict"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    Err(e) => {
                        return Err(CatalogError::FailedToSetCurrentSnapshot {
                            source: Box::new(e),
                        });
                    }
                },
                Err(e) if is_retryable_write_conflict(&e) => {
                    if !end_conflicted_attempt(
                        tx,
                        attempt,
                        max_attempts,
                        "swap protected snapshots",
                    )
                    .await
                    {
                        return Err(e);
                    }
                }
                Err(e) => {
                    // Transaction auto-rolls-back on drop.
                    return Err(e);
                }
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "swap_protected_snapshots exhausted {max_attempts} attempts without success or a terminal error"
            ),
        })
    }

    async fn commit_overwrite(
        &self,
        table_id: &str,
        new_snapshot_id: &str,
        inlined: Option<&InlinedData>,
        delete_files: &[crate::metadata::DeleteFile],
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
        table_statistics: Option<&TableStatistics>,
    ) -> CatalogResult<()> {
        if manifest.is_some_and(|manifest| {
            !manifest.full_text_runs.is_empty() || !manifest.lookup_runs.is_empty()
        }) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "Index run publication requires the object-native catalog".to_owned(),
            });
        }
        let files = manifest.map(|manifest| manifest.files);
        // Same retry-on-conflict shape as commit_compaction; the only
        // additional work happens inside the transaction via
        // commit_overwrite_in_txn below. Retrying is safe with an inline payload:
        // a conflicted attempt rolled back, so the next one re-runs the same
        // clear-then-insert against the unchanged pre-state and cannot duplicate
        // the row (`inlined_id` is fixed by the caller, not minted per attempt).
        if table_statistics.is_some_and(|stats| stats.table_id != table_id) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!("Overwrite statistics must belong to table '{table_id}'"),
            });
        }
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        if max_attempts == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "commit_overwrite requires at least one attempt".to_string(),
            });
        }

        for attempt in 1..=max_attempts {
            let mut tx = self.begin_transaction().await.map_err(|e| {
                CatalogError::FailedToSetCurrentSnapshot {
                    source: Box::new(e),
                }
            })?;

            let applied = async {
                if let Some(files) = files {
                    self.replace_snapshot_files_in_txn(&mut *tx, table_id, new_snapshot_id, files)
                        .await?;
                }
                self.commit_overwrite_in_txn(
                    &mut *tx,
                    table_id,
                    new_snapshot_id,
                    inlined,
                    delete_files,
                )
                .await?;
                // After the clear, which deletes the replaced rows' record.
                if let Some(stats) = table_statistics {
                    tx.execute(ExecuteParams {
                        sql: TABLE_STATISTICS_UPSERT_SQL,
                        params: table_statistics_params(stats),
                    })
                    .await?;
                }
                Ok::<(), CatalogError>(())
            }
            .await;
            match applied {
                Ok(()) => match tx.commit().await {
                    Ok(()) => return Ok(()),
                    Err(e) if attempt < max_attempts && is_retryable_write_conflict(&e) => {
                        let delay = retry_backoff_delay(attempt);
                        tracing::debug!(
                            attempt,
                            max_attempts,
                            ?delay,
                            "Retrying overwrite transaction after commit conflict"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    Err(e) => {
                        return Err(CatalogError::FailedToSetCurrentSnapshot {
                            source: Box::new(e),
                        });
                    }
                },
                Err(e) if is_retryable_write_conflict(&e) => {
                    if !end_conflicted_attempt(tx, attempt, max_attempts, "commit overwrite").await
                    {
                        return Err(e);
                    }
                }
                Err(e) => {
                    return Err(e);
                }
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "commit_overwrite exhausted {max_attempts} attempts without success or a terminal error"
            ),
        })
    }

    async fn add_partition(&self, partition: PartitionMetadata) -> CatalogResult<String> {
        // Validate partition metadata invariants before persisting
        // Without this, invalid metadata could cause incorrect partition lookups at query time
        if partition.partition_columns.is_empty() {
            return Err(CatalogError::InvalidPartitionMetadata {
                message: "partition_columns cannot be empty".to_string(),
            });
        }
        if partition.partition_values.is_empty() {
            return Err(CatalogError::InvalidPartitionMetadata {
                message: "partition_values cannot be empty".to_string(),
            });
        }
        if partition.partition_columns.len() != partition.partition_values.len() {
            return Err(CatalogError::InvalidPartitionMetadata {
                message: format!(
                    "partition_columns count ({}) does not match partition_values count ({})",
                    partition.partition_columns.len(),
                    partition.partition_values.len()
                ),
            });
        }

        // Serialize partition columns and values as JSON arrays for storage
        let columns_json = serde_json::to_string(&partition.partition_columns).map_err(|e| {
            CatalogError::Database {
                message: format!("Failed to serialize partition columns: {e}"),
            }
        })?;
        let values_json = serde_json::to_string(&partition.partition_values).map_err(|e| {
            CatalogError::Database {
                message: format!("Failed to serialize partition values: {e}"),
            }
        })?;
        let partition_key = partition.composite_key();

        // Check if partition already exists using the canonical composite key.
        // Always verify the full value tuple: legacy catalogs used slash-joined
        // keys, which could collide for distinct tuples such as `["a/b", "c"]`
        // and `["a", "b/c"]`.
        let existing_partition = self
            .metastore
            .query_row_helper(
                QueryRowParams {
                    sql: "SELECT partition_id, partition_columns_json, partition_values_json FROM cayenne_partition WHERE table_id = ?1 AND partition_key = ?2",
                    params: vec![
                        MetastoreValue::Text(partition.table_id.clone()),
                        MetastoreValue::Text(partition_key.clone()),
                    ],
                },
                |row| Ok((row.get_string(0)?, row.get_string(1)?, row.get_string(2)?)),
            )
            .await;

        if let Ok((id, existing_columns_json, existing_values_json)) = existing_partition {
            if existing_columns_json == columns_json && existing_values_json == values_json {
                return Ok(id);
            }
            return Err(CatalogError::InvalidPartitionMetadata {
                message: format!(
                    "Partition key collision for table '{}': stored partition values differ from the requested values",
                    partition.table_id
                ),
            });
        }

        let partition_id = uuid::Uuid::now_v7().to_string();

        // Insert partition metadata with composite key support
        let insert_result = self
            .metastore
            .execute_helper(ExecuteParams {
                sql: r"
                INSERT INTO cayenne_partition (
                    partition_id, table_id, partition_columns_json, partition_values_json, partition_key, path, path_is_relative, record_count, file_size_bytes
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9
                )",
                params: vec![
                    MetastoreValue::Text(partition_id.clone()),
                    MetastoreValue::Text(partition.table_id.clone()),
                    MetastoreValue::Text(columns_json.clone()),
                    MetastoreValue::Text(values_json.clone()),
                    MetastoreValue::Text(partition_key.clone()),
                    MetastoreValue::Text(partition.path.clone()),
                    MetastoreValue::Bool(partition.path_is_relative),
                    MetastoreValue::Integer(partition.record_count),
                    MetastoreValue::Integer(partition.file_size_bytes),
                ],
            })
            .await;

        match insert_result {
            Ok(()) => return Ok(partition_id),
            Err(CatalogError::ConstraintViolation { message })
                if is_partition_unique_constraint_violation_message(&message) => {}
            Err(e) => {
                return Err(CatalogError::FailedToAddPartition {
                    source: Box::new(e),
                });
            }
        }

        // Another concurrent operation inserted first — retrieve existing partition ID
        let (existing_id, existing_columns_json, existing_values_json): (String, String, String) = self
            .metastore
            .query_row_helper(
                QueryRowParams {
                    sql: "SELECT partition_id, partition_columns_json, partition_values_json FROM cayenne_partition WHERE table_id = ?1 AND partition_key = ?2",
                    params: vec![
                        MetastoreValue::Text(partition.table_id),
                        MetastoreValue::Text(partition_key),
                    ],
                },
                |row| Ok((row.get_string(0)?, row.get_string(1)?, row.get_string(2)?)),
            )
            .await
            .map_err(|e| CatalogError::FailedToAddPartition {
                source: Box::new(e),
            })?;

        if existing_columns_json != columns_json || existing_values_json != values_json {
            return Err(CatalogError::InvalidPartitionMetadata {
                message: "Concurrent partition insert produced a conflicting value tuple"
                    .to_string(),
            });
        }

        Ok(existing_id)
    }

    async fn get_partitions(&self, table_id: &str) -> CatalogResult<Vec<PartitionMetadata>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT partition_id, table_id, partition_columns_json, partition_values_json, path, path_is_relative, record_count, file_size_bytes
                    FROM cayenne_partition
                    WHERE table_id = ?1
                    ORDER BY partition_id
                ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    let columns_json = row.get_string(2)?;
                    let values_json = row.get_string(3)?;

                    let partition_columns: Vec<String> =
                        serde_json::from_str(&columns_json).map_err(|e| CatalogError::Database {
                            message: format!("Failed to deserialize partition columns: {e}"),
                        })?;
                    let partition_values: Vec<String> =
                        serde_json::from_str(&values_json).map_err(|e| CatalogError::Database {
                            message: format!("Failed to deserialize partition values: {e}"),
                        })?;

                    Ok(PartitionMetadata {
                        partition_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        partition_columns,
                        partition_values,
                        path: row.get_string(4)?,
                        path_is_relative: row.get_bool(5)?,
                        record_count: row.get_i64(6)?,
                        file_size_bytes: row.get_i64(7)?,
                    })
                },
            )
            .await
            .map_err(|e| CatalogError::FailedToGetPartitions {
                source: Box::new(e),
            })
    }

    async fn stage_table_statistics(
        &self,
        stats: &TableStatistics,
    ) -> CatalogResult<crate::catalog::StagedTableStatistics> {
        // The record holds all of it.
        let _ = stats;
        Ok(crate::catalog::StagedTableStatistics::default())
    }

    async fn upsert_table_statistics(&self, stats: &TableStatistics) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: TABLE_STATISTICS_UPSERT_SQL,
                params: table_statistics_params(stats),
            })
            .await
    }

    async fn unsketched_files(&self, table_id: &str) -> CatalogResult<Vec<String>> {
        // This metastore does not track them: its records name no files.
        let _ = table_id;
        Ok(Vec::new())
    }

    async fn get_table_statistics(&self, table_id: &str) -> CatalogResult<Option<TableStatistics>> {
        let results = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT table_id, statistics_blob, num_rows, ndv_sketches, num_rows_exact
                    FROM cayenne_table_statistics
                    WHERE table_id = ?1
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    Ok(TableStatistics {
                        table_id: row.get_string(0)?,
                        statistics_blob: row.get_blob(1)?,
                        num_rows: row.get_i64(2)?,
                        ndv_sketches: row.get_optional_blob(3)?,
                        sketched_files: Vec::new(),
                        // Legacy rows (pre-migration backfill DEFAULT 1) read back
                        // as exact — trusted once; the next mem-tier checkpoint
                        // delta taints them if they have since drifted.
                        num_rows_exact: row.get_i64(4)? != 0,
                    })
                },
            )
            .await?;
        Ok(results.into_iter().next())
    }

    async fn clear_table_statistics(&self, table_id: &str) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_table_statistics WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
    }

    async fn upsert_snapshot_file_statistics(
        &self,
        stats: &SnapshotFileStatistics,
    ) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: SNAPSHOT_FILE_STATISTICS_UPSERT_SQL,
                params: vec![
                    MetastoreValue::Text(stats.table_id.clone()),
                    MetastoreValue::Text(stats.snapshot_id.clone()),
                    MetastoreValue::Text(stats.file_path.clone()),
                    MetastoreValue::Integer(stats.file_size_bytes),
                    MetastoreValue::Integer(stats.num_rows),
                    MetastoreValue::Blob(stats.statistics_blob.clone()),
                ],
            })
            .await
    }

    async fn get_snapshot_file_statistics(
        &self,
        table_id: &str,
        snapshot_id: &str,
        file_path: &str,
    ) -> CatalogResult<Option<SnapshotFileStatistics>> {
        let results = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT table_id, snapshot_id, file_path, file_size_bytes, num_rows, statistics_blob
                    FROM cayenne_snapshot_file_statistics
                    WHERE table_id = ?1 AND snapshot_id = ?2 AND file_path = ?3
                    ",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(snapshot_id.to_string()),
                        MetastoreValue::Text(file_path.to_string()),
                    ],
                },
                |row| {
                    Ok(SnapshotFileStatistics {
                        table_id: row.get_string(0)?,
                        snapshot_id: row.get_string(1)?,
                        file_path: row.get_string(2)?,
                        file_size_bytes: row.get_i64(3)?,
                        num_rows: row.get_i64(4)?,
                        statistics_blob: row.get_blob(5)?,
                    })
                },
            )
            .await?;
        Ok(results.into_iter().next())
    }

    async fn clear_snapshot_cached_metadata(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        // Drop both sibling caches for the departed snapshot in ONE transaction
        // so they can never drift apart (one deleted, the other left to leak).
        let txn = self.begin_transaction().await?;
        txn.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_snapshot_file WHERE table_id = ?1 AND snapshot_id = ?2",
            params: vec![
                MetastoreValue::Text(table_id.to_string()),
                MetastoreValue::Text(snapshot_id.to_string()),
            ],
        })
        .await?;
        txn.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_snapshot_file_statistics WHERE table_id = ?1 AND snapshot_id = ?2",
            params: vec![
                MetastoreValue::Text(table_id.to_string()),
                MetastoreValue::Text(snapshot_id.to_string()),
            ],
        })
        .await?;
        txn.commit().await
    }

    async fn clear_snapshot_file_statistics_except(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_snapshot_file_statistics \
                      WHERE table_id = ?1 AND snapshot_id != ?2",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(snapshot_id.to_string()),
                ],
            })
            .await
    }

    async fn clear_snapshot_file_statistics(&self, table_id: &str) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_snapshot_file_statistics WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
    }

    async fn upsert_snapshot_file(&self, file: &SnapshotFile) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: SNAPSHOT_FILE_UPSERT_SQL,
                params: snapshot_file_params(file),
            })
            .await
    }

    async fn upsert_current_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()> {
        crate::catalog::ensure_manifest_rows_match(table_id, snapshot_id, files)?;
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        for attempt in 1..=max_attempts {
            let result = async {
                let txn = self.begin_transaction().await?;
                let applied = async {
                    Self::ensure_current_snapshot_in_txn(txn.as_ref(), table_id, snapshot_id)
                        .await?;
                    txn.execute_many(
                        SNAPSHOT_FILE_UPSERT_SQL,
                        files.iter().map(snapshot_file_params).collect(),
                    )
                    .await
                }
                .await;
                if let Err(error) = applied {
                    txn.rollback().await?;
                    return Err(error);
                }
                txn.commit().await
            }
            .await;
            match result {
                Ok(()) => return Ok(()),
                Err(error) => {
                    if !retry_on_metastore_write_conflict(
                        &error,
                        attempt,
                        max_attempts,
                        "record files in the current snapshot",
                    )
                    .await
                    {
                        return Err(error);
                    }
                }
            }
        }
        Err(CatalogError::InvalidOperationNoSource {
            message: "Recording files in the current snapshot exhausted write attempts".to_string(),
        })
    }

    async fn replace_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()> {
        // Validate before taking the write lock: a rejected replacement then
        // never touches the stored manifest.
        if let Some(file) = files
            .iter()
            .find(|file| file.table_id != table_id || file.snapshot_id != snapshot_id)
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "Snapshot manifest replacement row does not match target table/snapshot: expected {table_id}/{snapshot_id}, found {}/{}",
                    file.table_id, file.snapshot_id
                ),
            });
        }
        let txn = self.begin_transaction().await?;
        txn.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_snapshot_file WHERE table_id = ?1 AND snapshot_id = ?2",
            params: vec![
                MetastoreValue::Text(table_id.to_string()),
                MetastoreValue::Text(snapshot_id.to_string()),
            ],
        })
        .await?;
        txn.execute_many(
            SNAPSHOT_FILE_INSERT_SQL,
            files.iter().map(snapshot_file_params).collect(),
        )
        .await?;
        txn.commit().await
    }

    async fn get_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<Vec<SnapshotFile>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT table_id, snapshot_id, file_path, row_count, file_size_bytes, min_sequence, max_sequence, digest
                    FROM cayenne_snapshot_file
                    WHERE table_id = ?1 AND snapshot_id = ?2
                    ",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(snapshot_id.to_string()),
                    ],
                },
                |row| {
                    Ok(SnapshotFile {
                        table_id: row.get_string(0)?,
                        snapshot_id: row.get_string(1)?,
                        file_path: row.get_string(2)?,
                        row_count: row.get_i64(3)?,
                        file_size_bytes: row.get_i64(4)?,
                        min_sequence: row.get_i64(5)?,
                        max_sequence: row.get_i64(6)?,
                        digest: row.get_optional_string(7)?,
                        e_tag: None,
                        recorded_statistics: None,
                        partition_values: None,
                        sketch_pending: false,
                        layout: None,
                    })
                },
            )
            .await
    }

    fn keeps_retirement_record(&self) -> bool {
        false
    }
    fn saves_scan_file_statistics(&self) -> bool {
        true
    }
    fn committed_files_below(
        &self,
        _table_id: &str,
        _snapshot_id: &str,
        _size: u64,
    ) -> Option<cayenne_metastore_actions::FilesBelow> {
        // The SQLite metastore keeps no count of its files by size.
        None
    }
    async fn retired_files(&self, _table_id: &str) -> CatalogResult<Option<Vec<String>>> {
        // The SQLite metastore keeps no retirement record; its tables sweep the
        // directories they retired in this process.
        Ok(None)
    }
    async fn committed_file_keys(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<std::collections::BTreeSet<String>>> {
        let (table_path, path_is_relative) = self
            .metastore
            .query_row_helper(
                QueryRowParams {
                    sql: "SELECT path, path_is_relative FROM cayenne_table WHERE table_id = ?1",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| Ok((row.get_string(0)?, row.get_bool(1)?)),
            )
            .await?;
        let mut keys: std::collections::BTreeSet<String> = self
            .get_all_snapshot_files(table_id)
            .await?
            .into_iter()
            .map(|row| format!("{}/{}", row.snapshot_id, row.file_path))
            .collect();
        keys.extend(
            self.get_table_delete_files(table_id)
                .await?
                .into_iter()
                .map(|file| {
                    cayenne_metastore_actions::state::delete_file_key(
                        &table_path,
                        path_is_relative,
                        &file.path,
                        file.path_is_relative,
                    )
                }),
        );
        Ok(Some(keys))
    }
    async fn forget_retired_files(&self, _table_id: &str, _keys: &[String]) -> CatalogResult<bool> {
        Ok(false)
    }
    async fn replaced_snapshots(
        &self,
        _table_id: &str,
    ) -> CatalogResult<Option<Vec<(String, u64)>>> {
        // The SQLite metastore keeps a replaced snapshot's rows until its own
        // snapshot cleanup removes them.
        Ok(None)
    }
    async fn forget_replaced_snapshots(
        &self,
        _table_id: &str,
        _snapshots: &[(String, u64)],
    ) -> CatalogResult<bool> {
        Ok(false)
    }
    async fn get_all_snapshot_files(&self, table_id: &str) -> CatalogResult<Vec<SnapshotFile>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT table_id, snapshot_id, file_path, row_count, file_size_bytes, min_sequence, max_sequence, digest
                    FROM cayenne_snapshot_file
                    WHERE table_id = ?1
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    Ok(SnapshotFile {
                        table_id: row.get_string(0)?,
                        snapshot_id: row.get_string(1)?,
                        file_path: row.get_string(2)?,
                        row_count: row.get_i64(3)?,
                        file_size_bytes: row.get_i64(4)?,
                        min_sequence: row.get_i64(5)?,
                        max_sequence: row.get_i64(6)?,
                        digest: row.get_optional_string(7)?,
                        e_tag: None,
                        recorded_statistics: None,
                        partition_values: None,
                        sketch_pending: false,
                        layout: None,
                    })
                },
            )
            .await
    }

    async fn clear_snapshot_files_except(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_snapshot_file \
                      WHERE table_id = ?1 AND snapshot_id != ?2",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(snapshot_id.to_string()),
                ],
            })
            .await
    }

    async fn clear_snapshot_files(&self, table_id: &str) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_snapshot_file WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
    }

    async fn verify_existing_stored_data_files(
        &self,
        table_name: &str,
        verify_digests: bool,
    ) -> CatalogResult<()> {
        let table = self.get_table(table_name).await?;
        self.verify_stored_data_files_with(
            &table,
            table.vortex_config.memory_mode,
            SettingsChangeAction::KeepStored,
            verify_digests,
        )
        .await
    }

    async fn verify_catalog_table_data_files(
        &self,
        table_name: &str,
        verify_digests: bool,
    ) -> CatalogResult<()> {
        let table = self.get_table(table_name).await?;
        if table.path.starts_with("s3://")
            || table.vortex_config.memory_mode
            || crate::metastore_layout::is_object_native_data_path(&table.path)
        {
            return Ok(());
        }
        let Some((damage, leaves_rows_unreadable)) = find_stored_data_file_damage(
            &table,
            verify_digests,
            self.protected_snapshot_sequences(&table),
            |snapshot_id| {
                let table_id = table.table_id.clone();
                async move { self.get_snapshot_files(&table_id, &snapshot_id).await }
            },
        )
        .await?
        else {
            return Ok(());
        };
        if leaves_rows_unreadable {
            return Err(CatalogError::CatalogTableDataFilesDamaged {
                table_name: table_name.to_string(),
                damage,
            });
        }
        tracing::warn!(
            "Cayenne catalog table '{table_name}': its data files do not match its Cayenne metastore ({damage}), so queries do not return the rows those files held. Restore the table's data files and restart the runtime, or drop and recreate the table; a catalog table has no source to reload it from."
        );
        Ok(())
    }

    async fn remove_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        file_names: &[String],
    ) -> CatalogResult<()> {
        if file_names.is_empty() {
            return Ok(());
        }
        let txn = self.begin_transaction().await?;
        txn.execute_many(
            "DELETE FROM cayenne_snapshot_file \
             WHERE table_id = ?1 AND snapshot_id = ?2 AND file_path = ?3",
            file_names
                .iter()
                .map(|file_name| {
                    vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(snapshot_id.to_string()),
                        MetastoreValue::Text(file_name.clone()),
                    ]
                })
                .collect(),
        )
        .await?;
        txn.commit().await
    }

    async fn list_cold_tier_files(&self, table_id: &str) -> CatalogResult<Vec<ColdTierFile>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT table_id, file_url, row_count, file_size_bytes, min_sequence, max_sequence, statistics_blob, pk_bloom_blob
                    FROM cayenne_cold_tier_file
                    WHERE table_id = ?1
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    Ok(ColdTierFile {
                        table_id: row.get_string(0)?,
                        file_url: row.get_string(1)?,
                        row_count: row.get_i64(2)?,
                        file_size_bytes: row.get_i64(3)?,
                        min_sequence: row.get_i64(4)?,
                        max_sequence: row.get_i64(5)?,
                        statistics_blob: row.get_blob(6)?,
                        pk_bloom: row.get_optional_blob(7)?,
                    })
                },
            )
            .await
    }

    async fn commit_overwrite_to_cold(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        cold_files: &[ColdTierFile],
        keep: ColdTombstoneKeep<'_>,
        read: Option<DatalakeMoveRead<'_>>,
    ) -> CatalogResult<()> {
        // Atomic warm→cold graduation with the same retry-on-conflict shape as
        // commit_compaction/commit_overwrite; the per-attempt work lives in
        // commit_overwrite_to_cold_in_txn below. Promotion runs on the
        // maintenance path so a transient write conflict just retries.
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        if max_attempts == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "commit_overwrite_to_cold requires at least one attempt".to_string(),
            });
        }

        for attempt in 1..=max_attempts {
            let mut tx =
                self.begin_transaction()
                    .await
                    .map_err(|e| CatalogError::InvalidOperation {
                        message: "Failed to begin the datalake data-move transaction.".to_string(),
                        source: Box::new(e),
                    })?;

            match self
                .commit_overwrite_to_cold_in_txn(
                    &mut *tx,
                    table_id,
                    MovedSnapshot {
                        snapshot_id: replaced_snapshot_id,
                        read,
                    },
                    new_snapshot_id,
                    cold_files,
                    keep,
                )
                .await
            {
                Ok(()) => match tx.commit().await {
                    Ok(()) => return Ok(()),
                    Err(e) if attempt < max_attempts && is_retryable_write_conflict(&e) => {
                        let delay = retry_backoff_delay(attempt);
                        tracing::debug!(
                            attempt,
                            max_attempts,
                            ?delay,
                            "Retrying the datalake data-move transaction after commit conflict"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    Err(e) => {
                        return Err(CatalogError::InvalidOperation {
                            message: "Failed to commit the datalake data-move transaction."
                                .to_string(),
                            source: Box::new(e),
                        });
                    }
                },
                Err(e) if is_retryable_write_conflict(&e) => {
                    if !end_conflicted_attempt(
                        tx,
                        attempt,
                        max_attempts,
                        "commit datalake data move",
                    )
                    .await
                    {
                        return Err(e);
                    }
                }
                // Drop `tx` → automatic rollback; leaves the catalog unchanged.
                Err(e) => return Err(e),
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "commit_overwrite_to_cold exhausted {max_attempts} attempts without success or a terminal error"
            ),
        })
    }

    async fn swap_cold_tier_files(
        &self,
        table_id: &str,
        removed_file_urls: &[String],
        added: &[ColdTierFile],
    ) -> CatalogResult<bool> {
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        if max_attempts == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "swap_cold_tier_files requires at least one attempt".to_string(),
            });
        }

        for attempt in 1..=max_attempts {
            let mut tx =
                self.begin_transaction()
                    .await
                    .map_err(|e| CatalogError::InvalidOperation {
                        message: "Failed to begin the datalake file swap transaction.".to_string(),
                        source: Box::new(e),
                    })?;

            match self
                .swap_cold_tier_files_in_txn(&mut *tx, table_id, removed_file_urls, added)
                .await
            {
                // A removed file is already gone; the transaction made no changes.
                Ok(false) => return Ok(false),
                Ok(true) => match tx.commit().await {
                    Ok(()) => return Ok(true),
                    Err(e) if attempt < max_attempts && is_retryable_write_conflict(&e) => {
                        let delay = retry_backoff_delay(attempt);
                        tracing::debug!(
                            attempt,
                            max_attempts,
                            ?delay,
                            "Retrying the datalake file swap after commit conflict"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    Err(e) => {
                        return Err(CatalogError::InvalidOperation {
                            message: "Failed to commit the datalake file swap.".to_string(),
                            source: Box::new(e),
                        });
                    }
                },
                Err(e) if is_retryable_write_conflict(&e) => {
                    if !end_conflicted_attempt(tx, attempt, max_attempts, "swap datalake files")
                        .await
                    {
                        return Err(e);
                    }
                }
                // Drop `tx` → automatic rollback; leaves the catalog unchanged.
                Err(e) => return Err(e),
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "swap_cold_tier_files exhausted {max_attempts} attempts without success or a terminal error"
            ),
        })
    }

    async fn clear_key_tombstones_at_or_below(
        &self,
        table_id: &str,
        cutoff: i64,
    ) -> CatalogResult<()> {
        let tx = self
            .begin_transaction()
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to begin the tombstone clear transaction.".to_string(),
                source: Box::new(e),
            })?;
        tx.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_delete_file \
                  WHERE table_id = ?1 AND source_data_file_path IS NULL AND sequence_number <= ?2",
            params: vec![
                MetastoreValue::Text(table_id.to_string()),
                MetastoreValue::Integer(cutoff),
            ],
        })
        .await?;
        tx.execute(ExecuteParams {
            sql: "DELETE FROM cayenne_insert_record WHERE table_id = ?1 AND sequence_number <= ?2",
            params: vec![
                blob_keyed_table_id_value(table_id),
                MetastoreValue::Integer(cutoff),
            ],
        })
        .await?;
        tx.commit()
            .await
            .map_err(|e| CatalogError::InvalidOperation {
                message: "Failed to commit the tombstone clear.".to_string(),
                source: Box::new(e),
            })
    }

    async fn upsert_pk_index(
        &self,
        table_id: &str,
        snapshot_id: &str,
        index_blob: &[u8],
    ) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: PK_INDEX_UPSERT_SQL,
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(snapshot_id.to_string()),
                    MetastoreValue::Blob(index_blob.to_vec()),
                ],
            })
            .await
    }

    async fn get_pk_index(&self, table_id: &str) -> CatalogResult<Option<(String, Vec<u8>)>> {
        let results = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT snapshot_id, index_blob
                    FROM cayenne_pk_index
                    WHERE table_id = ?1
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| Ok((row.get_string(0)?, row.get_blob(1)?)),
            )
            .await?;
        Ok(results.into_iter().next())
    }

    async fn clear_pk_index(&self, table_id: &str) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_pk_index WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
    }

    async fn register_index_run(&self, run: &IndexRunRecord) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "INSERT OR REPLACE INTO cayenne_index_run \
                      (table_id, index_key, run_name, row_count, size_bytes) \
                      VALUES (?1, ?2, ?3, ?4, ?5)",
                params: vec![
                    MetastoreValue::Text(run.table_id.clone()),
                    MetastoreValue::Text(run.index_key.clone()),
                    MetastoreValue::Text(run.run_name.clone()),
                    MetastoreValue::Integer(i64::try_from(run.row_count).unwrap_or(i64::MAX)),
                    MetastoreValue::Integer(i64::try_from(run.size_bytes).unwrap_or(i64::MAX)),
                ],
            })
            .await
    }

    async fn list_index_runs(&self, table_id: &str) -> CatalogResult<Vec<IndexRunRecord>> {
        let owner = table_id.to_string();
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT index_key, run_name, row_count, size_bytes
                    FROM cayenne_index_run
                    WHERE table_id = ?1
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                move |row| {
                    Ok(IndexRunRecord {
                        table_id: owner.clone(),
                        index_key: row.get_string(0)?,
                        run_name: row.get_string(1)?,
                        row_count: u64::try_from(row.get_i64(2)?).unwrap_or(0),
                        size_bytes: u64::try_from(row.get_i64(3)?).unwrap_or(0),
                    })
                },
            )
            .await
    }

    async fn remove_index_run(
        &self,
        table_id: &str,
        index_key: &str,
        run_name: &str,
    ) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_index_run \
                      WHERE table_id = ?1 AND index_key = ?2 AND run_name = ?3",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(index_key.to_string()),
                    MetastoreValue::Text(run_name.to_string()),
                ],
            })
            .await
    }

    async fn add_inlined_data(&self, data: InlinedData) -> CatalogResult<String> {
        ensure_raw_inline_entries([&data])?;
        let table_id = data.table_id.clone();
        let sequence_number = data.sequence_number;
        let (inlined_id, insert) = inlined_data_insert(data, &table_id, sequence_number);
        self.metastore.execute_helper(insert).await?;
        Ok(inlined_id)
    }

    async fn get_inlined_data(&self, table_id: &str) -> CatalogResult<Vec<InlinedData>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT inlined_id, table_id, partition_key, data_ipc, record_count, sequence_number, created_at
                    FROM cayenne_inlined_data
                    WHERE table_id = ?1
                    ORDER BY sequence_number
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    Ok(InlinedData {
                        inlined_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        partition_key: row.get_optional_string(2)?,
                        data_ipc: row.get_blob(3)?,
                        encoding: crate::inline_payload::Encoding::ArrowIpc,
                        record_count: row.get_i64(4)?,
                        sequence_number: row.get_i64(5)?,
                        created_at: row.get_string(6)?,
                    })
                },
            )
            .await
    }

    async fn get_inlined_data_above_sequence(
        &self,
        table_id: &str,
        after_sequence: i64,
    ) -> CatalogResult<Vec<InlinedData>> {
        // Incremental inline-cache read path: same projection/order as
        // `get_inlined_data` but pushes the `sequence_number > ?2` predicate into
        // SQL so an append-only cache refresh ships ONLY the freshly committed
        // rows, never the whole corpus's `data_ipc` blobs. Exactly equivalent to
        // `get_inlined_data` filtered to `sequence_number > after_sequence`.
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT inlined_id, table_id, partition_key, data_ipc, record_count, sequence_number, created_at
                    FROM cayenne_inlined_data
                    WHERE table_id = ?1 AND sequence_number > ?2
                    ORDER BY sequence_number
                    ",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Integer(after_sequence),
                    ],
                },
                |row| {
                    Ok(InlinedData {
                        inlined_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        partition_key: row.get_optional_string(2)?,
                        data_ipc: row.get_blob(3)?,
                        encoding: crate::inline_payload::Encoding::ArrowIpc,
                        record_count: row.get_i64(4)?,
                        sequence_number: row.get_i64(5)?,
                        created_at: row.get_string(6)?,
                    })
                },
            )
            .await
    }

    async fn get_inlined_data_range(
        &self,
        table_id: &str,
        after_sequence: i64,
        through_sequence: i64,
        max_bytes: usize,
    ) -> CatalogResult<Vec<InlinedData>> {
        // The sizes of at most `INLINED_PAGE_SIZES` entries first, to find
        // where the page ends, then the payloads of that page only. The page
        // read takes every entry up to that sequence number, so a write the
        // size read cut keeps all its entries.
        let sizes = self
            .metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT sequence_number, length(data_ipc)
                    FROM cayenne_inlined_data
                    WHERE table_id = ?1 AND sequence_number > ?2 AND sequence_number <= ?3
                    ORDER BY sequence_number
                    LIMIT ?4
                    ",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Integer(after_sequence),
                        MetastoreValue::Integer(through_sequence),
                        MetastoreValue::Integer(INLINED_PAGE_SIZES),
                    ],
                },
                |row| Ok((row.get_i64(0)?, row.get_i64(1)?)),
            )
            .await?;
        let Some(end) = crate::catalog::inlined_page_end(
            sizes
                .into_iter()
                .map(|(sequence, bytes)| (sequence, usize::try_from(bytes).unwrap_or(0))),
            max_bytes,
        ) else {
            return Ok(Vec::new());
        };
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT inlined_id, table_id, partition_key, data_ipc, record_count, sequence_number, created_at
                    FROM cayenne_inlined_data
                    WHERE table_id = ?1 AND sequence_number > ?2 AND sequence_number <= ?3
                    ORDER BY sequence_number
                    ",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Integer(after_sequence),
                        MetastoreValue::Integer(end),
                    ],
                },
                |row| {
                    Ok(InlinedData {
                        inlined_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        partition_key: row.get_optional_string(2)?,
                        data_ipc: row.get_blob(3)?,
                        encoding: crate::inline_payload::Encoding::ArrowIpc,
                        record_count: row.get_i64(4)?,
                        sequence_number: row.get_i64(5)?,
                        created_at: row.get_string(6)?,
                    })
                },
            )
            .await
    }

    async fn get_inlined_data_for_partition(
        &self,
        table_id: &str,
        partition_key: &str,
    ) -> CatalogResult<Vec<InlinedData>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT inlined_id, table_id, partition_key, data_ipc, record_count, sequence_number, created_at
                    FROM cayenne_inlined_data
                    WHERE table_id = ?1 AND partition_key = ?2
                    ORDER BY sequence_number
                    ",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        MetastoreValue::Text(partition_key.to_string()),
                    ],
                },
                |row| {
                    Ok(InlinedData {
                        inlined_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        partition_key: row.get_optional_string(2)?,
                        data_ipc: row.get_blob(3)?,
                        encoding: crate::inline_payload::Encoding::ArrowIpc,
                        record_count: row.get_i64(4)?,
                        sequence_number: row.get_i64(5)?,
                        created_at: row.get_string(6)?,
                    })
                },
            )
            .await
    }

    async fn get_inlined_data_count(&self, table_id: &str) -> CatalogResult<i64> {
        self.metastore
            .query_row_helper(
                QueryRowParams {
                    sql: "SELECT COALESCE(SUM(record_count), 0) FROM cayenne_inlined_data WHERE table_id = ?1",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| row.get_i64(0),
            )
            .await
    }

    async fn get_inlined_data_stats(&self, table_id: &str) -> CatalogResult<InlinedDataStats> {
        self.metastore
            .query_row_helper(
                QueryRowParams {
                    // The tombstone aggregates ride the same round trip as the
                    // corpus ones: both callers need both tables, and on a
                    // network metastore a second query costs 10-50 ms. Both
                    // subqueries seek through `idx_cayenne_inlined_delete_table_seq`
                    // rather than scanning the table; only the `COUNT(*)` is
                    // answered from the index alone, since `delete_ipc` is not in
                    // it and `LENGTH` has to visit each row — though it reads the
                    // size out of the record header without loading the blob's
                    // overflow pages.
                    sql: r"
                    SELECT
                        COALESCE(SUM(record_count), 0),
                        COUNT(*),
                        COALESCE(SUM(LENGTH(data_ipc)), 0),
                        (SELECT COUNT(*) FROM cayenne_inlined_delete WHERE table_id = ?1),
                        (SELECT COALESCE(SUM(LENGTH(delete_ipc)), 0) FROM cayenne_inlined_delete WHERE table_id = ?1),
                        MIN(sequence_number)
                    FROM cayenne_inlined_data
                    WHERE table_id = ?1
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    Ok(InlinedDataStats {
                        record_count: row.get_i64(0)?,
                        entry_count: row.get_i64(1)?,
                        ipc_bytes: row.get_i64(2)?,
                        tombstone_entry_count: row.get_i64(3)?,
                        tombstone_ipc_bytes: row.get_i64(4)?,
                        min_sequence: row.get_optional_i64(5)?,
                    })
                },
            )
            .await
    }

    async fn table_storage_stats(&self, table_id: &str) -> CatalogResult<TableStorageStats> {
        // ONE statement, deliberately. A row moves BETWEEN these tiers — an
        // inline checkpoint drains level-0 into a Vortex file and a manifest row,
        // a compaction retires manifest rows — and each of those commits is a
        // single metastore transaction. Read as two queries, the sample could
        // take its inline half before such a commit and its manifest half after,
        // publishing the same rows twice (or, in the other order, neither), and
        // that wrong value would stand until the next throttled sample. Two
        // queries can also land on two pooled connections, so they need not even
        // agree on a snapshot. A single statement runs in one implicit read
        // transaction, so every tier below is read as of one instant.
        //
        // A snapshot is LIVE when it is the table's `current_snapshot_id` or it
        // carries a registered sequence. Rows naming anything else are
        // unreachable: no scan can reach them, and they persist until a
        // compaction or overwrite prunes the manifest.
        //
        // PATHNAMES, not inodes. `file_path` is a bare filename resolved
        // against its OWN row's snapshot directory (see
        // `manifest_partitioned_files`), so the same filename under two
        // snapshots is two distinct paths, and every live manifest row
        // contributes. Merging by bare filename would fuse unrelated files and
        // under-report the table; grouping by `(snapshot_id, file_path)` is the
        // manifest's own primary key, so a plain per-row sum is already
        // duplicate-free.
        //
        // What a pathname sum does NOT give is physical bytes: subset compaction
        // carries an unpicked file into the new snapshot's directory with a hard
        // link, so two live snapshots can name one inode and each is counted.
        // That matches `cayenne_data_dir_bytes`, which walks the filesystem the
        // same way, and it is the right figure for "what the manifest describes".
        // `cayenne_maintenance_reclaimed_bytes_total` is the physical
        // counterpart: it only counts a file whose last link it removed.
        //
        // The non-manifest tiers are cross-joined derived tables rather than one
        // scalar subquery per COLUMN: three of those aggregates read
        // `cayenne_delete_file` with the same predicate, three read
        // `cayenne_cold_tier_file`, and as separate subqueries each would be its
        // own index scan. Measured 55ms -> 35ms on a metastore with 50k delete
        // files and 100k cold-tier files.
        //
        // `cayenne_insert_record` keys `table_id` as the raw UUID bytes, so it
        // takes its own parameter rather than the text id every other table
        // stores.
        let stats = self
            .metastore
            .query_row_helper(
                QueryRowParams {
                    sql: r"
                    WITH live AS (
                        SELECT
                            CASE WHEN sf.snapshot_id = t.current_snapshot_id THEN 1 ELSE 0 END AS in_current,
                            sf.file_size_bytes,
                            sf.row_count
                        FROM cayenne_snapshot_file sf
                        JOIN cayenne_table t ON t.table_id = sf.table_id
                        LEFT JOIN cayenne_snapshot_sequence ss
                            ON ss.table_id = sf.table_id AND ss.snapshot_id = sf.snapshot_id
                        WHERE sf.table_id = ?1
                          AND (sf.snapshot_id = t.current_snapshot_id OR ss.snapshot_id IS NOT NULL)
                    ),
                    rows_total AS (
                        SELECT
                            COUNT(*) AS all_rows,
                            COALESCE(SUM(CASE
                                WHEN sf.snapshot_id = t.current_snapshot_id OR ss.snapshot_id IS NOT NULL
                                THEN 1 ELSE 0
                            END), 0) AS reachable_rows
                        FROM cayenne_snapshot_file sf
                        JOIN cayenne_table t ON t.table_id = sf.table_id
                        LEFT JOIN cayenne_snapshot_sequence ss
                            ON ss.table_id = sf.table_id AND ss.snapshot_id = sf.snapshot_id
                        WHERE sf.table_id = ?1
                    )
                    SELECT
                        COALESCE((SELECT SUM(in_current) FROM live), 0),
                        COALESCE((SELECT SUM(CASE WHEN in_current = 1 THEN file_size_bytes ELSE 0 END) FROM live), 0),
                        COALESCE((SELECT SUM(CASE WHEN in_current = 1 THEN row_count ELSE 0 END) FROM live), 0),
                        COALESCE((SELECT SUM(CASE WHEN in_current = 0 THEN 1 ELSE 0 END) FROM live), 0),
                        COALESCE((SELECT SUM(CASE WHEN in_current = 0 THEN file_size_bytes ELSE 0 END) FROM live), 0),
                        COALESCE((SELECT SUM(CASE WHEN in_current = 0 THEN row_count ELSE 0 END) FROM live), 0),
                        (SELECT all_rows FROM rows_total),
                        (SELECT reachable_rows FROM rows_total),
                        df.n, df.bytes, df.deletes,
                        ctf.n, ctf.bytes, ctf.row_total,
                        (SELECT COUNT(*) FROM cayenne_snapshot_sequence WHERE table_id = ?1),
                        (SELECT COUNT(*) FROM cayenne_snapshot_file_statistics WHERE table_id = ?1),
                        (SELECT COUNT(*) FROM cayenne_insert_record WHERE table_id = ?2),
                        idt.n, idt.row_total, idt.bytes,
                        idl.n, idl.deletes,
                        (SELECT COUNT(*) FROM cayenne_index_run WHERE table_id = ?1)
                    FROM
                        (SELECT COUNT(*) AS n,
                                COALESCE(SUM(file_size_bytes), 0) AS bytes,
                                COALESCE(SUM(delete_count), 0) AS deletes
                         FROM cayenne_delete_file WHERE table_id = ?1) df,
                        (SELECT COUNT(*) AS n,
                                COALESCE(SUM(file_size_bytes), 0) AS bytes,
                                COALESCE(SUM(row_count), 0) AS row_total
                         FROM cayenne_cold_tier_file WHERE table_id = ?1) ctf,
                        (SELECT COUNT(*) AS n,
                                COALESCE(SUM(record_count), 0) AS row_total,
                                COALESCE(SUM(LENGTH(data_ipc)), 0) AS bytes
                         FROM cayenne_inlined_data WHERE table_id = ?1) idt,
                        (SELECT COUNT(*) AS n,
                                COALESCE(SUM(delete_count), 0) AS deletes
                         FROM cayenne_inlined_delete WHERE table_id = ?1) idl
                    ",
                    params: vec![
                        MetastoreValue::Text(table_id.to_string()),
                        blob_keyed_table_id_value(table_id),
                    ],
                },
                |row| {
                    let manifest_rows = row.get_i64(6)?;
                    let reachable_manifest_rows = row.get_i64(7)?;
                    Ok(TableStorageStats {
                        current_files: row.get_i64(0)?,
                        current_bytes: row.get_i64(1)?,
                        current_rows: row.get_i64(2)?,
                        protected_files: row.get_i64(3)?,
                        protected_bytes: row.get_i64(4)?,
                        protected_rows: row.get_i64(5)?,
                        // Both counts come from the same statement, hence the
                        // same snapshot, so the difference cannot be negative.
                        // The clamp is what keeps that true if the query is ever
                        // split again.
                        unreachable_manifest_rows: (manifest_rows - reachable_manifest_rows).max(0),
                        reachable_manifest_rows,
                        delete_files: row.get_i64(8)?,
                        delete_file_bytes: row.get_i64(9)?,
                        delete_file_tombstones: row.get_i64(10)?,
                        cold_files: row.get_i64(11)?,
                        cold_bytes: row.get_i64(12)?,
                        cold_rows: row.get_i64(13)?,
                        snapshot_sequences: row.get_i64(14)?,
                        file_statistics_rows: row.get_i64(15)?,
                        insert_records: row.get_i64(16)?,
                        inlined_entries: row.get_i64(17)?,
                        inlined_rows: row.get_i64(18)?,
                        inlined_bytes: row.get_i64(19)?,
                        inlined_delete_entries: row.get_i64(20)?,
                        inlined_delete_rows: row.get_i64(21)?,
                        index_run_rows: row.get_i64(22)?,
                    })
                },
            )
            .await?;

        Ok(stats)
    }

    async fn clear_inlined_data(&self, table_id: &str) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_inlined_data WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
    }

    async fn clear_inlined_data_and_deletes(&self, table_id: &str) -> CatalogResult<()> {
        let table_id_literal = sql_text_literal(table_id);
        let batch_sql = format!(
            "DELETE FROM cayenne_inlined_data WHERE table_id = {table_id_literal}; \
             DELETE FROM cayenne_inlined_delete WHERE table_id = {table_id_literal};"
        );

        self.metastore
            .execute_transaction_batch_helper(&batch_sql)
            .await
    }

    async fn add_inlined_delete(&self, delete: InlinedDelete) -> CatalogResult<String> {
        let inlined_id = if delete.inlined_id.is_empty() {
            uuid::Uuid::now_v7().to_string()
        } else {
            delete.inlined_id
        };
        self.metastore
            .execute_helper(ExecuteParams {
                sql: r"
                INSERT INTO cayenne_inlined_delete
                    (inlined_id, table_id, delete_ipc, delete_count, sequence_number, published)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                ",
                params: vec![
                    MetastoreValue::Text(inlined_id.clone()),
                    MetastoreValue::Text(delete.table_id),
                    MetastoreValue::Blob(delete.delete_ipc),
                    MetastoreValue::Integer(delete.delete_count),
                    MetastoreValue::Integer(delete.sequence_number),
                    MetastoreValue::Integer(i64::from(delete.published)),
                ],
            })
            .await?;
        Ok(inlined_id)
    }

    async fn mark_inlined_delete_published(
        &self,
        table_id: &str,
        inlined_id: &str,
    ) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "UPDATE cayenne_inlined_delete SET published = 1 \
                      WHERE table_id = ?1 AND inlined_id = ?2",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(inlined_id.to_string()),
                ],
            })
            .await
    }

    async fn mark_inlined_delete_unpublished(
        &self,
        table_id: &str,
        inlined_id: &str,
    ) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "UPDATE cayenne_inlined_delete SET published = 0 \
                      WHERE table_id = ?1 AND inlined_id = ?2",
                params: vec![
                    MetastoreValue::Text(table_id.to_string()),
                    MetastoreValue::Text(inlined_id.to_string()),
                ],
            })
            .await
    }

    async fn publish_orphan_inlined_deletes(&self, table_id: &str) -> CatalogResult<u64> {
        // Count the unpublished tombstones first (the execute helper returns no
        // affected-row count). The `published = 0` partial index
        // (`idx_cayenne_inlined_delete_unpublished`) lets both the COUNT and the
        // UPDATE seek straight to the in-flight rows instead of scanning every
        // tombstone for the table under the `(table_id, sequence_number)` index.
        let pending: i64 = self
            .metastore
            .query_row_helper(
                QueryRowParams {
                    sql: "SELECT COUNT(*) FROM cayenne_inlined_delete \
                          WHERE table_id = ?1 AND published = 0",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| row.get_i64(0),
            )
            .await?;

        if pending > 0 {
            self.metastore
                .execute_helper(ExecuteParams {
                    sql: "UPDATE cayenne_inlined_delete SET published = 1 \
                          WHERE table_id = ?1 AND published = 0",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                })
                .await?;
        }

        Ok(u64::try_from(pending).unwrap_or(0))
    }

    async fn get_unpublished_inlined_delete_ids(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<String>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: "SELECT inlined_id FROM cayenne_inlined_delete \
                          WHERE table_id = ?1 AND published = 0 \
                          ORDER BY inlined_id",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| row.get_string(0),
            )
            .await
    }

    async fn commit_inlined_mutation(
        &self,
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        data: Vec<InlinedData>,
        assigned_sequence: i64,
        delete_files: Vec<DeleteFile>,
    ) -> CatalogResult<Option<i64>> {
        if updated_data.is_empty()
            && deleted_inlined_ids.is_empty()
            && data.is_empty()
            && delete_files.is_empty()
        {
            return Ok(None);
        }
        ensure_raw_inline_entries(updated_data.iter().chain(&data))?;

        for delete_file in &delete_files {
            if delete_file.table_id != table_id {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Delete-file table_id '{}' does not match commit table_id '{table_id}'",
                        delete_file.table_id
                    ),
                });
            }
        }
        // Delete-only: the appended rows are inline, which the deletion filter
        // does not read, so no key needs a reinsert sequence.
        let delete_files: Vec<DeleteFile> = delete_files
            .into_iter()
            .map(|delete_file| DeleteFile {
                reinsert_sequence: None,
                ..delete_file
            })
            .collect();

        for updated in &updated_data {
            if updated.table_id != table_id {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Inline data table_id '{}' does not match commit table_id '{table_id}'",
                        updated.table_id
                    ),
                });
            }
            if updated.inlined_id.is_empty() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: "Updated inline data rows must include an inlined_id".to_string(),
                });
            }
        }
        for data_entry in &data {
            if data_entry.table_id != table_id {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Inline data table_id '{}' does not match commit table_id '{table_id}'",
                        data_entry.table_id
                    ),
                });
            }
        }

        // The appended rows are stamped with the caller-supplied
        // `assigned_sequence` (lever B2). `None` when no rows are appended, so
        // the caller does not advance its visibility watermark for a no-op.
        let appended_sequence = (!data.is_empty()).then_some(assigned_sequence);
        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        if max_attempts == 0 {
            return Err(CatalogError::InvalidOperationNoSource {
                message: "commit_inlined_mutation requires at least one attempt".to_string(),
            });
        }

        // No counter mutation here: sequences come from the provider's
        // in-memory `SeqAllocator`, whose reserve-ahead refill keeps the
        // database high-water at or ahead of them, so the appended row is
        // stamped directly from `assigned_sequence` (a bound parameter) instead
        // of bumping and reading back the counter.
        //
        // The statements run as one transaction in one trip to the writer, and
        // a retry sends the same shared statements again. A transaction that
        // never began is not retried: its turn on the writer already waited the
        // busy timeout.
        let statements = Self::inlined_mutation_statements(
            table_id,
            updated_data,
            deleted_inlined_ids,
            data,
            assigned_sequence,
            &delete_files,
        )?;
        for attempt in 1..=max_attempts {
            match self
                .metastore
                .execute_in_transaction_helper(Arc::clone(&statements))
                .await
            {
                Ok(()) => return Ok(appended_sequence),
                Err(TransactionStepError::Begin(e)) => {
                    return Err(CatalogError::InvalidOperation {
                        message: "Failed to begin inline mutation transaction".to_string(),
                        source: Box::new(e),
                    });
                }
                Err(TransactionStepError::Apply(e))
                    if attempt < max_attempts && is_retryable_write_conflict(&e) =>
                {
                    sleep_before_metastore_write_retry(
                        attempt,
                        max_attempts,
                        "commit inline mutation",
                    )
                    .await;
                }
                Err(TransactionStepError::Apply(e)) => {
                    return Err(CatalogError::InvalidOperation {
                        message: "Failed to commit inline mutation transaction".to_string(),
                        source: Box::new(e),
                    });
                }
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "commit_inlined_mutation exhausted {max_attempts} attempts without success or a terminal error"
            ),
        })
    }

    async fn commit_on_conflict_deletions(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<()> {
        self.commit_on_conflict_deletions_impl(
            delete_files,
            table_id,
            insert_pk_bytes_list,
            insert_sequence,
            snapshot_sequence,
            false,
        )
        .await
    }

    async fn commit_on_conflict_deletions_and_clear_inlined(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<()> {
        self.commit_on_conflict_deletions_impl(
            delete_files,
            table_id,
            insert_pk_bytes_list,
            insert_sequence,
            snapshot_sequence,
            true,
        )
        .await
    }

    async fn commit_on_conflict_deletions_with_tombstone(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
        inline_tombstone: Option<InlinedDelete>,
        pending_durable_flips: &[String],
    ) -> CatalogResult<Option<String>> {
        // Single-transaction Stage-A fold (cycle-3 metastore lever): identical
        // statement set + order to `commit_on_conflict_deletions`, with the
        // inline tombstone INSERT (Option D, `published = false`) appended as the
        // last statement BEFORE commit. The two writes previously acquired the
        // process-wide SQLite writer twice (one txn for the deletion metadata,
        // one for the tombstone); folding them into one BEGIN..COMMIT removes a
        // full writer round-trip per staged upsert batch on heavy-upsert tables.
        //
        // The retry-on-conflict control flow (`drop(tx); sleep; continue
        // 'attempts`) is preserved verbatim from `commit_on_conflict_deletions`
        // because a `SQLITE_BUSY`/`SQLITE_LOCKED` mid-transaction requires
        // re-opening a fresh transaction — it cannot be factored out without
        // losing the re-`begin_transaction` semantics.

        // SQLite param limit chunking (mirrors commit_on_conflict_deletions).
        // Delete-file rows use 10 params each (metadata-only publish added
        // `reinsert_sequence`).
        const MAX_PARAMS: usize = 32_000;
        const DELETE_FILE_PARAMS_PER_ROW: usize = 10;
        const MAX_DELETE_FILE_ROWS_PER_CHUNK: usize = MAX_PARAMS / DELETE_FILE_PARAMS_PER_ROW;

        // cycle-8 TASK D4: deferred-flip UPDATE chunking. The batched UPDATE binds
        // one shared `table_id` plus one `inlined_id` per flip, so a chunk of K
        // flips uses `1 + K` params. Cap K so the bind count stays under
        // `MAX_PARAMS` (the `- 1` reserves the slot for `table_id`).
        const MAX_FLIP_ROWS_PER_CHUNK: usize = MAX_PARAMS - 1;

        // Fast path: nothing to commit AND no tombstone AND no deferred flips —
        // identical short-circuit to `commit_on_conflict_deletions`. A batch with
        // ONLY deferred flips (b1★ drain riding an otherwise-empty staged commit)
        // still falls through so the flip UPDATEs run.
        if delete_files.is_empty()
            && insert_pk_bytes_list.is_empty()
            && snapshot_sequence.is_none()
            && inline_tombstone.is_none()
            && pending_durable_flips.is_empty()
        {
            return Ok(None);
        }

        // Generate the tombstone id up front (outside the retry loop) so a retry
        // re-INSERTs the SAME id rather than minting a new one each attempt —
        // the whole transaction rolls back on conflict, so only the committed
        // attempt's id ever lands, and the caller gets a stable id to flip.
        let tombstone_with_id = inline_tombstone.map(|mut tombstone| {
            if tombstone.inlined_id.is_empty() {
                tombstone.inlined_id = uuid::Uuid::now_v7().to_string();
            }
            tombstone
        });
        let inlined_id = tombstone_with_id
            .as_ref()
            .map(|tombstone| tombstone.inlined_id.clone());

        // Same up-front validation as `commit_on_conflict_deletions`.
        for delete_file in &delete_files {
            if delete_file.table_id != table_id {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Delete-file table_id '{}' does not match commit table_id '{table_id}'",
                        delete_file.table_id
                    ),
                });
            }
            if !insert_pk_bytes_list.is_empty() && insert_sequence <= delete_file.sequence_number {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "Insert sequence {insert_sequence} must be greater than delete-file sequence {} for on-conflict replacement rows",
                        delete_file.sequence_number
                    ),
                });
            }
        }

        ensure_reinsert_keys_have_key_based_delete_file(
            table_id,
            &delete_files,
            insert_pk_bytes_list.len(),
        )?;

        // Metadata-only publish: stamp the per-commit reinsert sequence on the
        // upsert's key-based delete-file rows. The keys each key-based file
        // deletes are exactly the keys re-inserted at `insert_sequence`, so one
        // column per file reconstructs the per-key insert map on read. No
        // per-key `cayenne_insert_record` rows are written in this folded path
        // either. Position files carry no keys, so they keep None.
        let reinsert_sequence = (!insert_pk_bytes_list.is_empty()).then_some(insert_sequence);
        let mut delete_files = delete_files;
        for delete_file in &mut delete_files {
            delete_file.reinsert_sequence = if delete_file.deletion_type == DeletionType::KeyBased {
                reinsert_sequence
            } else {
                None
            };
        }

        let max_attempts = DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;

        'attempts: for attempt in 1..=max_attempts {
            let tx = match self.metastore.begin_transaction().await {
                Ok(tx) => tx,
                Err(e) => {
                    if retry_on_metastore_write_conflict(
                        &e,
                        attempt,
                        max_attempts,
                        "begin on-conflict deletion (with tombstone) transaction",
                    )
                    .await
                    {
                        continue 'attempts;
                    }
                    return Err(CatalogError::InvalidOperation {
                        message:
                            "Failed to begin on-conflict deletion (with tombstone) transaction"
                                .to_string(),
                        source: Box::new(e),
                    });
                }
            };

            for chunk in delete_files.chunks(MAX_DELETE_FILE_ROWS_PER_CHUNK) {
                let (sql, params) = Self::build_insert_delete_files_chunk_sql(chunk)?;
                let res = tx.execute(ExecuteParams { sql: &sql, params }).await;
                if let Err(e) = res {
                    if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                        drop(tx);
                        sleep_before_metastore_write_retry(
                            attempt,
                            max_attempts,
                            "insert delete file chunk inside on-conflict (with tombstone) transaction",
                        )
                        .await;
                        continue 'attempts;
                    }

                    for delete_file in chunk {
                        let (sql, params) = Self::build_insert_delete_files_chunk_sql(
                            std::slice::from_ref(delete_file),
                        )?;
                        let res = tx.execute(ExecuteParams { sql: &sql, params }).await;
                        if let Err(e) = res {
                            if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                                drop(tx);
                                sleep_before_metastore_write_retry(
                                    attempt,
                                    max_attempts,
                                    "insert delete file inside on-conflict (with tombstone) transaction",
                                )
                                .await;
                                continue 'attempts;
                            }
                            let validation_result =
                                Self::validate_existing_delete_file_if_present_in_transaction(
                                    tx.as_ref(),
                                    delete_file,
                                )
                                .await;
                            drop(tx);
                            if let Err(validation_error) = validation_result {
                                return Err(CatalogError::InvalidOperation {
                                    message:
                                        "Delete-file metadata conflicts with an existing row inside on-conflict (with tombstone) transaction"
                                            .to_string(),
                                    source: Box::new(validation_error),
                                });
                            }
                            return Err(CatalogError::InvalidOperation {
                                message:
                                    "Failed to insert delete file inside on-conflict (with tombstone) transaction"
                                        .to_string(),
                                source: Box::new(e),
                            });
                        }
                    }
                }
            }

            // Metadata-only publish: per-key insert-record chunks GONE here too —
            // carried by the delete-file `reinsert_sequence` column.

            if let Some(snapshot_sequence) = &snapshot_sequence
                && let Err(e) = tx
                    .execute(ExecuteParams {
                        sql: SNAPSHOT_SEQUENCE_UPSERT_SQL,
                        params: vec![
                            MetastoreValue::Text(table_id.to_string()),
                            MetastoreValue::Text(snapshot_sequence.snapshot_id.clone()),
                            MetastoreValue::Integer(snapshot_sequence.sequence_number),
                        ],
                    })
                    .await
            {
                if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                    drop(tx);
                    sleep_before_metastore_write_retry(
                        attempt,
                        max_attempts,
                        "insert snapshot sequence inside on-conflict (with tombstone) transaction",
                    )
                    .await;
                    continue 'attempts;
                }
                drop(tx);
                return Err(CatalogError::InvalidOperation {
                    message: "Failed to insert snapshot sequence inside on-conflict (with tombstone) transaction"
                        .to_string(),
                    source: Box::new(e),
                });
            }

            // Append the inline tombstone INSERT as the LAST statement before
            // commit — same SQL/params as `add_inlined_delete`, with the id
            // pre-generated above so retries are idempotent. Preserves the
            // pre-fold ordering (the tombstone was written immediately after
            // `commit_on_conflict_deletions` returned) while making the two
            // writes one atomic, single-writer-acquisition transaction.
            if let Some(tombstone) = &tombstone_with_id
                && let Err(e) = tx
                    .execute(ExecuteParams {
                        sql: r"
                        INSERT INTO cayenne_inlined_delete
                            (inlined_id, table_id, delete_ipc, delete_count, sequence_number, published)
                        VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                        ",
                        params: vec![
                            MetastoreValue::Text(tombstone.inlined_id.clone()),
                            MetastoreValue::Text(tombstone.table_id.clone()),
                            MetastoreValue::Blob(tombstone.delete_ipc.clone()),
                            MetastoreValue::Integer(tombstone.delete_count),
                            MetastoreValue::Integer(tombstone.sequence_number),
                            MetastoreValue::Integer(i64::from(tombstone.published)),
                        ],
                    })
                    .await
            {
                if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                    drop(tx);
                    sleep_before_metastore_write_retry(
                        attempt,
                        max_attempts,
                        "insert inline tombstone inside on-conflict (with tombstone) transaction",
                    )
                    .await;
                    continue 'attempts;
                }
                drop(tx);
                return Err(CatalogError::InvalidOperation {
                    message: "Failed to insert inline tombstone inside on-conflict (with tombstone) transaction"
                        .to_string(),
                    source: Box::new(e),
                });
            }

            // b1★: apply any DEFERRED durable `published = 1` flips from previously-
            // finalized tombstones as the LAST statements before commit, so they
            // ride THIS batch's single `BEGIN IMMEDIATE` acquisition (no extra
            // writer round-trip). cycle-8 TASK D4: BATCHED into one
            // `… WHERE inlined_id IN (…)` per MAX_PARAMS chunk (mirrors the
            // delete-file/insert-record chunking) instead of one round-trip per
            // id, so a large drained-flip batch holds the writer across far fewer
            // statements. Still idempotent (set-to-1) and a no-op for rows already
            // flipped or cleared by a checkpoint; the IN-list is order-independent.
            let mut flip_retry = false;
            for chunk in pending_durable_flips.chunks(MAX_FLIP_ROWS_PER_CHUNK) {
                let (sql, params) = Self::build_flip_published_chunk_sql(table_id, chunk);
                let res = tx.execute(ExecuteParams { sql: &sql, params }).await;
                if let Err(e) = res {
                    if should_retry_metastore_write_conflict(&e, attempt, max_attempts) {
                        flip_retry = true;
                        break;
                    }
                    drop(tx);
                    return Err(CatalogError::InvalidOperation {
                        message: "Failed to apply deferred tombstone flip chunk inside on-conflict (with tombstone) transaction"
                            .to_string(),
                        source: Box::new(e),
                    });
                }
            }
            if flip_retry {
                drop(tx);
                sleep_before_metastore_write_retry(
                    attempt,
                    max_attempts,
                    "apply deferred tombstone flip chunk inside on-conflict (with tombstone) transaction",
                )
                .await;
                continue 'attempts;
            }

            match tx.commit().await {
                Ok(()) => return Ok(inlined_id),
                Err(e) => {
                    if retry_on_metastore_write_conflict(
                        &e,
                        attempt,
                        max_attempts,
                        "commit on-conflict deletion (with tombstone) transaction",
                    )
                    .await
                    {
                        continue 'attempts;
                    }
                    return Err(CatalogError::InvalidOperation {
                        message:
                            "Failed to commit on-conflict deletion (with tombstone) transaction"
                                .to_string(),
                        source: Box::new(e),
                    });
                }
            }
        }

        Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "commit_on_conflict_deletions_with_tombstone exhausted {max_attempts} retry attempts after retryable write conflicts"
            ),
        })
    }

    async fn get_inlined_deletes(&self, table_id: &str) -> CatalogResult<Vec<InlinedDelete>> {
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT inlined_id, table_id, delete_ipc, delete_count, sequence_number, created_at, published
                    FROM cayenne_inlined_delete
                    WHERE table_id = ?1
                    ORDER BY sequence_number
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    Ok(InlinedDelete {
                        inlined_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        delete_ipc: row.get_blob(2)?,
                        delete_count: row.get_i64(3)?,
                        sequence_number: row.get_i64(4)?,
                        created_at: row.get_string(5)?,
                        published: row.get_bool(6)?,
                    })
                },
            )
            .await
    }

    async fn get_published_inlined_deletes(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<InlinedDelete>> {
        // Hot read path: same shape as `get_inlined_deletes` but pushes the
        // `published = 1` gate into SQL so unpublished tombstones' expensive
        // `delete_ipc` blobs are never materialised/shipped only to be skipped in
        // memory. `published = 1` is exactly the complement of the Rust
        // `!delete.published` skip, so the no-transient-PK-vanish gate is
        // preserved. Seeks via the complement of the
        // `idx_cayenne_inlined_delete_unpublished` partial index.
        self.metastore
            .query_helper(
                QueryParams {
                    sql: r"
                    SELECT inlined_id, table_id, delete_ipc, delete_count, sequence_number, created_at, published
                    FROM cayenne_inlined_delete
                    WHERE table_id = ?1 AND published = 1
                    ORDER BY sequence_number
                    ",
                    params: vec![MetastoreValue::Text(table_id.to_string())],
                },
                |row| {
                    Ok(InlinedDelete {
                        inlined_id: row.get_string(0)?,
                        table_id: row.get_string(1)?,
                        delete_ipc: row.get_blob(2)?,
                        delete_count: row.get_i64(3)?,
                        sequence_number: row.get_i64(4)?,
                        created_at: row.get_string(5)?,
                        published: row.get_bool(6)?,
                    })
                },
            )
            .await
    }

    async fn clear_inlined_deletes(&self, table_id: &str) -> CatalogResult<()> {
        self.metastore
            .execute_helper(ExecuteParams {
                sql: "DELETE FROM cayenne_inlined_delete WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
    }

    async fn drop_table(&self, table_name: &str) -> CatalogResult<bool> {
        let Some(table_id) = self.table_id_for_name(table_name).await? else {
            return Ok(false); // Table doesn't exist
        };

        // A partitioned table's partitions are catalog tables of their own, so
        // dropping only this row would leave them behind — and because a
        // partitioned table pins its stored schema, a later recreate finds those
        // rows and silently reuses the OLD schema and a file manifest whose files
        // are gone.
        let child_ids = self
            .partition_child_table_ids(table_name, &table_id)
            .await?;

        // Children and parent go in ONE transaction: a half-applied cascade is not
        // self-healing, because a partition row whose child table is gone makes
        // `infer_existing_partitions` propagate `TableNotFound` and the table
        // stops opening at all. The discovery above is read outside it, so a
        // partition created concurrently with a drop can still be missed.
        let transaction = self.begin_transaction().await?;
        for child_id in &child_ids {
            Self::delete_table_metadata(transaction.as_ref(), child_id).await?;
        }
        Self::delete_table_metadata(transaction.as_ref(), &table_id).await?;
        transaction.commit().await?;

        Ok(true)
    }

    async fn export_dataset_slice(
        &self,
        dataset_name: &str,
        data_dir_anchor: &std::path::Path,
    ) -> CatalogResult<crate::metastore::snapshot::DatasetMetastoreSlice> {
        crate::metastore::snapshot::export_dataset(
            &self.metastore.backend,
            dataset_name,
            data_dir_anchor,
        )
        .await
    }

    async fn import_dataset_slice(
        &self,
        slice: &crate::metastore::snapshot::DatasetMetastoreSlice,
        data_dir_anchor: &std::path::Path,
    ) -> CatalogResult<()> {
        crate::metastore::snapshot::import_dataset(&self.metastore.backend, slice, data_dir_anchor)
            .await
    }
}

/// Returns `true` if the given catalog error looks like a transient write
/// conflict: `SQLITE_BUSY` or `SQLITE_LOCKED`, raised by a statement as well as
/// by `COMMIT`.
///
/// Looks through the errors a commit step wraps its statement failures in
/// (`InvalidOperation`, `FailedToSetCurrentSnapshot`), so a conflict raised
/// inside a transaction reads the same as one raised by its `COMMIT`.
///
/// Used by `commit_compaction` / `commit_compaction_in_txn` to drive their
/// internal retry loops, and by the cross-partition coordinator
/// (`CayennePartitionedInsertStrategy`, issue #10125) to retry batched
/// transactions on transient failures.
#[must_use]
pub fn is_retryable_write_conflict(error: &CatalogError) -> bool {
    match error {
        CatalogError::Database { message } => is_retryable_write_conflict_message(message),
        CatalogError::InvalidOperation { source, .. } => {
            source
                .downcast_ref::<CatalogError>()
                .is_some_and(is_retryable_write_conflict)
                || source
                    .downcast_ref::<rusqlite::Error>()
                    .is_some_and(is_retryable_sqlite_error)
        }
        CatalogError::FailedToSetCurrentSnapshot { source } => is_retryable_write_conflict(source),
        CatalogError::Sqlite { source } => is_retryable_sqlite_error(source),
        _ => false,
    }
}

fn is_retryable_sqlite_error(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(err, _)
            if matches!(
                err.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            )
    )
}

fn is_query_returned_no_rows(error: &CatalogError) -> bool {
    match error {
        CatalogError::Database { message } => message.contains("Query returned no rows"),
        CatalogError::InvalidOperation { source, .. } => source
            .downcast_ref::<CatalogError>()
            .is_some_and(is_query_returned_no_rows),
        CatalogError::Sqlite {
            source: rusqlite::Error::QueryReturnedNoRows,
        } => true,
        _ => false,
    }
}

async fn retry_on_metastore_write_conflict(
    error: &CatalogError,
    attempt: u32,
    max_attempts: u32,
    operation: &'static str,
) -> bool {
    if !should_retry_metastore_write_conflict(error, attempt, max_attempts) {
        return false;
    }

    sleep_before_metastore_write_retry(attempt, max_attempts, operation).await;
    true
}

fn should_retry_metastore_write_conflict(
    error: &CatalogError,
    attempt: u32,
    max_attempts: u32,
) -> bool {
    attempt < max_attempts && is_retryable_write_conflict(error)
}

async fn sleep_before_metastore_write_retry(
    attempt: u32,
    max_attempts: u32,
    operation: &'static str,
) {
    let delay = retry_backoff_delay(attempt);
    tracing::debug!(
        attempt,
        max_attempts,
        ?delay,
        operation,
        "Retrying metastore transaction after retryable write conflict"
    );
    tokio::time::sleep(delay).await;
}

/// End a transaction attempt that a statement's retryable write conflict
/// failed and, when attempts remain, back off before the next one. Returns
/// whether to retry; on `false` the caller returns the conflict.
///
/// The attempt is rolled back explicitly, the last one included, rather than
/// dropped: a dropped transaction rolls back from a detached task, so its
/// connection and its write lock could still be held when the next attempt
/// begins.
async fn end_conflicted_attempt(
    tx: Box<dyn MetastoreTransaction>,
    attempt: u32,
    max_attempts: u32,
    operation: &'static str,
) -> bool {
    if let Err(error) = tx.rollback().await {
        tracing::debug!(
            operation,
            %error,
            "Rolling back a metastore transaction attempt after a write conflict reported an error"
        );
    }
    if attempt >= max_attempts {
        return false;
    }
    sleep_before_metastore_write_retry(attempt, max_attempts, operation).await;
    true
}

fn validate_existing_delete_file_record(
    incoming: &DeleteFile,
    existing: &ExistingDeleteFileRecord,
) -> CatalogResult<()> {
    let mut mismatched_fields = Vec::new();

    if existing.path_is_relative != incoming.path_is_relative {
        mismatched_fields.push("path_is_relative");
    }
    if existing.format != incoming.format {
        mismatched_fields.push("format");
    }
    if existing.delete_count != incoming.delete_count {
        mismatched_fields.push("delete_count");
    }
    if existing.file_size_bytes != incoming.file_size_bytes {
        mismatched_fields.push("file_size_bytes");
    }
    if existing.source_data_file_path != incoming.source_data_file_path {
        mismatched_fields.push("source_data_file_path");
    }
    if existing.sequence_number != incoming.sequence_number {
        mismatched_fields.push("sequence_number");
    }
    if existing.reinsert_sequence != incoming.reinsert_sequence {
        mismatched_fields.push("reinsert_sequence");
    }

    if mismatched_fields.is_empty() {
        return Ok(());
    }

    Err(CatalogError::ConstraintViolation {
        message: format!(
            "Delete file path '{}' for table '{}' already exists as '{}' with conflicting metadata in fields: {}",
            incoming.path,
            incoming.table_id,
            existing.delete_file_id,
            mismatched_fields.join(", ")
        ),
    })
}

fn is_delete_file_unique_constraint_violation_message(message: &str) -> bool {
    constraint_violation_message_contains_all(
        message,
        &["unique", "cayenne_delete_file", "table_id", "path"],
    ) || constraint_violation_message_contains_all(message, &["idx_cayenne_delete_file_table_path"])
}

fn is_partition_unique_constraint_violation_message(message: &str) -> bool {
    constraint_violation_message_contains_all(
        message,
        &["unique", "cayenne_partition", "table_id", "partition_key"],
    )
}

fn constraint_violation_message_contains_all(message: &str, required_parts: &[&str]) -> bool {
    let normalized = message.to_ascii_lowercase();
    required_parts.iter().all(|part| normalized.contains(part))
}

fn sql_text_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Deserialize the base64 Arrow-IPC form stored in `cayenne_table.schema_json` back into an
/// Arrow schema — the exact inverse of [`serialize_schema_ipc_base64`], and the only place the
/// stored encoding is read.
///
/// It hands back the declaration as it is stored, without the map-layout repair `get_table`
/// applies on top, so a caller that needs to know what is actually on disk can ask.
pub(crate) fn deserialize_schema_ipc_base64(
    schema_json: &str,
) -> CatalogResult<arrow_schema::Schema> {
    use base64::Engine;
    use bytes::Bytes;

    let schema_bytes = base64::engine::general_purpose::STANDARD
        .decode(schema_json)
        .map_err(|e| CatalogError::InvalidOperation {
            message: "Failed to decode schema from base64".to_string(),
            source: Box::new(e),
        })?;

    arrow_schema::Schema::try_from(arrow_flight::IpcMessage(Bytes::from(schema_bytes))).map_err(
        |e| CatalogError::InvalidOperation {
            message: "Failed to deserialize schema from IPC".to_string(),
            source: Box::new(e),
        },
    )
}

/// Serialize an Arrow schema to the base64 Arrow-IPC form stored in
/// `cayenne_table.schema_json`. Shared by `create_table` and
/// `update_table_schema` so both persist byte-identical encodings.
pub(crate) fn serialize_schema_ipc_base64(schema: &arrow_schema::Schema) -> CatalogResult<String> {
    use arrow_ipc::writer::IpcWriteOptions;
    let write_options = IpcWriteOptions::default();
    let arrow_flight::IpcMessage(schema_bytes) =
        arrow_flight::SchemaAsIpc::new(schema, &write_options)
            .try_into()
            .map_err(
                |e: arrow_schema::ArrowError| CatalogError::InvalidOperation {
                    message: "Failed to serialize schema.".to_string(),
                    source: Box::new(e),
                },
            )?;

    // Convert to base64 for storage in TEXT column
    Ok(base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        schema_bytes.as_ref(),
    ))
}

/// Encode a `table_id` UUID string as the compact `BLOB` key value the
/// [`RawUuidBlob`][crate::metastore::TableIdEncoding::RawUuidBlob] tables bind
/// — `cayenne_insert_record` and `cayenne_pending_write_back` — rather than the
/// 36-char text. These call sites know their table statically; a caller that
/// only knows an [`ExpectedTable`][crate::metastore::ExpectedTable] reads the
/// encoding off it instead.
fn blob_keyed_table_id_value(table_id: &str) -> MetastoreValue {
    crate::metastore::table_id_filter_value(
        crate::metastore::TableIdEncoding::RawUuidBlob,
        table_id,
    )
}

/// Which deletion state an overwrite-shaped commit clears.
#[derive(Debug, Clone, Copy)]
enum TombstoneClear {
    /// Every delete file and insert record.
    All,
    /// Every position-based delete file, and the key-based delete files and
    /// insert records at or below the sequence.
    AtOrBelow(i64),
    /// Every delete file, and the insert records at or below the sequence.
    DeleteFilesAndInsertRecordsAtOrBelow(i64),
}

/// SQL `BLOB` literal (`x'<hex>'`) of the `cayenne_insert_record` `table_id`
/// key for the batch paths that interpolate it (`commit_compaction_in_txn`,
/// `commit_overwrite_in_txn`) rather than binding a parameter. The bytes are
/// the same raw-UUID encoding as [`blob_keyed_table_id_value`]; the callers
/// already validate `table_id` is a well-formed UUID before interpolating.
fn insert_record_table_id_blob_literal(table_id: &str) -> String {
    use std::fmt::Write as _;
    let bytes = crate::metastore::table_id_to_key_bytes(table_id);
    let mut hex = String::with_capacity(bytes.len() * 2 + 3);
    hex.push_str("x'");
    for b in bytes {
        // Writing to a String is infallible.
        let _ = write!(hex, "{b:02x}");
    }
    hex.push('\'');
    hex
}

/// Rewrites one inline entry of a table: `?1` its payload, `?2` its row count,
/// `?3` the table id, `?4` its id.
const UPDATE_INLINED_DATA_SQL: &str = "UPDATE cayenne_inlined_data SET data_ipc = ?1, record_count = ?2 \
     WHERE table_id = ?3 AND inlined_id = ?4";

/// The one statement that inserts a `cayenne_snapshot_file` manifest row, bound by
/// [`snapshot_file_params`]. Every manifest write path shares it so the column list
/// and parameter order cannot drift between them.
/// Deletes one inline entry of a table: `?1` the table id, `?2` the entry's id.
const DELETE_INLINED_DATA_BY_ID_SQL: &str =
    "DELETE FROM cayenne_inlined_data WHERE table_id = ?1 AND inlined_id = ?2";

/// Deletes one inline tombstone of a table: `?1` the table id, `?2` its id.
const DELETE_INLINED_DELETE_BY_ID_SQL: &str =
    "DELETE FROM cayenne_inlined_delete WHERE table_id = ?1 AND inlined_id = ?2";

const SNAPSHOT_FILE_INSERT_SQL: &str = "INSERT INTO cayenne_snapshot_file \
     (table_id, snapshot_id, file_path, row_count, file_size_bytes, min_sequence, max_sequence, digest) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)";

/// Bind one manifest row in [`SNAPSHOT_FILE_INSERT_SQL`] /
/// [`SNAPSHOT_FILE_UPSERT_SQL`] column order.
fn snapshot_file_params(file: &SnapshotFile) -> Vec<MetastoreValue> {
    vec![
        MetastoreValue::Text(file.table_id.clone()),
        MetastoreValue::Text(file.snapshot_id.clone()),
        MetastoreValue::Text(file.file_path.clone()),
        MetastoreValue::Integer(file.row_count),
        MetastoreValue::Integer(file.file_size_bytes),
        MetastoreValue::Integer(file.min_sequence),
        MetastoreValue::Integer(file.max_sequence),
        file.digest
            .clone()
            .map_or(MetastoreValue::Null, MetastoreValue::Text),
    ]
}

// Every upsert into a child of `cayenne_table` is `INSERT … ON CONFLICT … DO
// UPDATE`, not `INSERT OR REPLACE`. REPLACE resolves the conflict by deleting the
// stored row and inserting a new one, and on a table with a foreign key that
// delete runs SQLite's delete-side foreign-key processing. DO UPDATE rewrites the
// row in place and never changes `table_id`, so it does no foreign-key work. Each
// DO UPDATE sets every non-key column from the new row, so the stored row is the
// one REPLACE would have written (`test_upserts_set_every_non_key_column`).

/// Upsert of one `cayenne_snapshot_sequence` row.
const SNAPSHOT_SEQUENCE_UPSERT_SQL: &str = "INSERT INTO cayenne_snapshot_sequence \
     (table_id, snapshot_id, sequence_number) VALUES (?1, ?2, ?3) \
     ON CONFLICT(table_id, snapshot_id) DO UPDATE SET sequence_number = excluded.sequence_number";

/// Upsert of a table's `cayenne_table_statistics` row.
/// The parameters of [`TABLE_STATISTICS_UPSERT_SQL`] for `stats`.
fn table_statistics_params(stats: &TableStatistics) -> Vec<MetastoreValue> {
    vec![
        MetastoreValue::Text(stats.table_id.clone()),
        MetastoreValue::Blob(stats.statistics_blob.clone()),
        MetastoreValue::Integer(stats.num_rows),
        stats
            .ndv_sketches
            .clone()
            .map_or(MetastoreValue::Null, MetastoreValue::Blob),
        MetastoreValue::Integer(i64::from(stats.num_rows_exact)),
    ]
}

const TABLE_STATISTICS_UPSERT_SQL: &str = "INSERT INTO cayenne_table_statistics \
     (table_id, statistics_blob, num_rows, ndv_sketches, num_rows_exact) \
     VALUES (?1, ?2, ?3, ?4, ?5) \
     ON CONFLICT(table_id) DO UPDATE SET statistics_blob = excluded.statistics_blob, \
     num_rows = excluded.num_rows, ndv_sketches = excluded.ndv_sketches, \
     num_rows_exact = excluded.num_rows_exact";

/// Upsert of one file's `cayenne_snapshot_file_statistics` row.
const SNAPSHOT_FILE_STATISTICS_UPSERT_SQL: &str = "INSERT INTO cayenne_snapshot_file_statistics \
     (table_id, snapshot_id, file_path, file_size_bytes, num_rows, statistics_blob) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
     ON CONFLICT(table_id, snapshot_id, file_path) DO UPDATE SET \
     file_size_bytes = excluded.file_size_bytes, num_rows = excluded.num_rows, \
     statistics_blob = excluded.statistics_blob";

/// Upsert form of [`SNAPSHOT_FILE_INSERT_SQL`], bound by [`snapshot_file_params`].
const SNAPSHOT_FILE_UPSERT_SQL: &str = "INSERT INTO cayenne_snapshot_file \
     (table_id, snapshot_id, file_path, row_count, file_size_bytes, min_sequence, max_sequence, digest) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
     ON CONFLICT(table_id, snapshot_id, file_path) DO UPDATE SET \
     row_count = excluded.row_count, file_size_bytes = excluded.file_size_bytes, \
     min_sequence = excluded.min_sequence, max_sequence = excluded.max_sequence, \
     digest = excluded.digest";

/// Upsert of a table's `cayenne_pk_index` row.
const PK_INDEX_UPSERT_SQL: &str = "INSERT INTO cayenne_pk_index \
     (table_id, snapshot_id, index_blob) VALUES (?1, ?2, ?3) \
     ON CONFLICT(table_id) DO UPDATE SET snapshot_id = excluded.snapshot_id, \
     index_blob = excluded.index_blob";

/// Upsert of one `cayenne_cold_tier_file` row.
const COLD_TIER_FILE_UPSERT_SQL: &str = "INSERT INTO cayenne_cold_tier_file \
     (table_id, file_url, row_count, file_size_bytes, min_sequence, max_sequence, statistics_blob, pk_bloom_blob) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
     ON CONFLICT(table_id, file_url) DO UPDATE SET row_count = excluded.row_count, \
     file_size_bytes = excluded.file_size_bytes, min_sequence = excluded.min_sequence, \
     max_sequence = excluded.max_sequence, statistics_blob = excluded.statistics_blob, \
     pk_bloom_blob = excluded.pk_bloom_blob";

/// Refuses an inline entry whose bytes are not a raw Arrow IPC stream.
/// `cayenne_inlined_data` has no column for an entry's encoding, so every
/// reader of this metastore takes `data_ipc` for a raw stream; storing any
/// other encoding here would leave rows no reader could decode.
fn ensure_raw_inline_entries<'a>(
    entries: impl IntoIterator<Item = &'a InlinedData>,
) -> CatalogResult<()> {
    for entry in entries {
        if entry.encoding != crate::inline_payload::Encoding::ArrowIpc {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "An inline entry of table {} is encoded as {:?}, and the SQLite metastore stores only raw Arrow IPC streams",
                    entry.table_id, entry.encoding
                ),
            });
        }
    }
    Ok(())
}

/// The one statement that appends a row to `cayenne_inlined_data`. Shared by
/// every inline write path so the column list and parameter order cannot drift
/// between them; see [`inlined_data_insert`].
const INLINED_DATA_INSERT_SQL: &str = "INSERT INTO cayenne_inlined_data \
     (inlined_id, table_id, partition_key, data_ipc, record_count, sequence_number) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

/// Insert of one `cayenne_delete_file` row, bound by [`delete_file_params`].
static DELETE_FILE_INSERT_SQL: LazyLock<String> =
    LazyLock::new(|| CayenneCatalog::insert_delete_files_sql(1));

/// The parameters of one `cayenne_delete_file` row, with a new `UUIDv7` id.
fn delete_file_params(delete_file: &DeleteFile) -> Vec<MetastoreValue> {
    vec![
        MetastoreValue::Text(uuid::Uuid::now_v7().to_string()),
        MetastoreValue::Text(delete_file.table_id.clone()),
        MetastoreValue::Text(delete_file.path.clone()),
        MetastoreValue::Bool(delete_file.path_is_relative),
        MetastoreValue::Text(delete_file.format.clone()),
        MetastoreValue::Integer(delete_file.delete_count),
        MetastoreValue::Integer(delete_file.file_size_bytes),
        delete_file
            .source_data_file_path
            .clone()
            .map_or(MetastoreValue::Null, MetastoreValue::Text),
        MetastoreValue::Integer(delete_file.sequence_number),
        delete_file
            .reinsert_sequence
            .map_or(MetastoreValue::Null, MetastoreValue::Integer),
    ]
}

/// Bind one `cayenne_inlined_data` row, minting a `UUIDv7` identity when the row
/// carries none, and return that identity alongside the statement.
///
/// Every inline write path funnels through here: the standalone
/// [`MetadataCatalog::add_inlined_data`], the CDC
/// [`MetadataCatalog::commit_inlined_mutation`], and the overwrite's atomic
/// clear-then-replace in [`CayenneCatalog::commit_overwrite_in_txn`].
///
/// `table_id` and `sequence_number` are passed separately rather than read off
/// `data`: the mutation path validates the caller's `table_id` against every row
/// and stamps each appended row with the sequence its caller allocated, which is
/// not the (unset) sequence on the row it hands in.
fn inlined_data_insert(
    data: InlinedData,
    table_id: &str,
    sequence_number: i64,
) -> (String, ExecuteParams<'static>) {
    let inlined_id = if data.inlined_id.is_empty() {
        uuid::Uuid::now_v7().to_string()
    } else {
        data.inlined_id
    };
    let params = vec![
        MetastoreValue::Text(inlined_id.clone()),
        MetastoreValue::Text(table_id.to_string()),
        data.partition_key.into(),
        MetastoreValue::Blob(data.data_ipc),
        MetastoreValue::Integer(data.record_count),
        MetastoreValue::Integer(sequence_number),
    ];
    (
        inlined_id,
        ExecuteParams {
            sql: INLINED_DATA_INSERT_SQL,
            params,
        },
    )
}

/// How many file names a [`StoredFileDamage`] message lists before eliding the rest.
const STORED_FILE_DAMAGE_LISTED_FILES: usize = 5;

/// The ways a table's current snapshot on disk differs from the data files the
/// metastore records for it. See [`CayenneCatalog::verify_stored_data_files`].
#[derive(Debug, Default, PartialEq, Eq)]
struct StoredFileDamage {
    /// The snapshot directory the metastore points at.
    snapshot_dir: std::path::PathBuf,
    /// How many data files the metastore records for the snapshot.
    recorded_files: usize,
    /// The snapshot directory itself is gone.
    snapshot_dir_missing: bool,
    /// Recorded files that are not on disk.
    missing: Vec<String>,
    /// Recorded files on disk with a size other than the recorded one:
    /// `(file name, size on disk, recorded size)`.
    resized: Vec<(String, u64, u64)>,
    /// Recorded files on disk with the recorded size whose bytes no longer
    /// match the content digest recorded when they were written.
    corrupted: Vec<String>,
}

impl StoredFileDamage {
    /// Whether the stored rows cannot be read at all, as opposed to some files
    /// being absent from the listing a scan reads.
    fn leaves_rows_unreadable(&self) -> bool {
        self.snapshot_dir_missing || !self.resized.is_empty() || !self.corrupted.is_empty()
    }
}

impl std::fmt::Display for StoredFileDamage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn list<T>(
            f: &mut std::fmt::Formatter<'_>,
            items: &[T],
            item: impl Fn(&mut std::fmt::Formatter<'_>, &T) -> std::fmt::Result,
        ) -> std::fmt::Result {
            for (index, value) in items
                .iter()
                .take(STORED_FILE_DAMAGE_LISTED_FILES)
                .enumerate()
            {
                if index > 0 {
                    f.write_str(", ")?;
                }
                item(f, value)?;
            }
            if items.len() > STORED_FILE_DAMAGE_LISTED_FILES {
                write!(
                    f,
                    ", and {} more",
                    items.len() - STORED_FILE_DAMAGE_LISTED_FILES
                )?;
            }
            Ok(())
        }

        let dir = self.snapshot_dir.display();
        if self.snapshot_dir_missing {
            return write!(
                f,
                "its snapshot directory '{dir}' is missing, with the {} data files the metastore records for it",
                self.recorded_files
            );
        }
        if !self.missing.is_empty() {
            write!(
                f,
                "{} of the {} data files the metastore records in '{dir}' are missing: ",
                self.missing.len(),
                self.recorded_files
            )?;
            list(f, &self.missing, |f, name| f.write_str(name))?;
        }
        if !self.resized.is_empty() {
            if !self.missing.is_empty() {
                f.write_str("; ")?;
            }
            write!(
                f,
                "{} of the {} data files the metastore records in '{dir}' differ in size from the metastore's record, so they are truncated or overwritten: ",
                self.resized.len(),
                self.recorded_files
            )?;
            list(f, &self.resized, |f, (name, actual, recorded)| {
                write!(f, "{name} ({actual} bytes, recorded {recorded})")
            })?;
        }
        if !self.corrupted.is_empty() {
            if !self.missing.is_empty() || !self.resized.is_empty() {
                f.write_str("; ")?;
            }
            write!(
                f,
                "{} of the {} data files the metastore records in '{dir}' do not match the content digest recorded when they were written, so their bytes are damaged: ",
                self.corrupted.len(),
                self.recorded_files
            )?;
            list(f, &self.corrupted, |f, name| f.write_str(name))?;
        }
        Ok(())
    }
}

/// Compare the data files the metastore records for `table`'s current snapshot
/// (`manifest`) with the snapshot directory on disk. `None` when they match, or
/// when the metastore records no files for the snapshot (an empty table, or one
/// written before the manifest was kept), which leaves nothing to compare.
/// The local directory holding one snapshot's data files. A table path may be
/// spelled as a `file:` URI, which is not a filesystem path as written.
fn stored_snapshot_dir(table_path: &str, table_id: &str, snapshot_id: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(crate::metastore_layout::fs_probe_path(table_path))
        .join(table_id)
        .join(snapshot_id)
}

/// Check a table's live snapshots against the data files on disk, through any
/// catalog's reads, and decide by `settings_change` whether a mismatch rebuilds
/// the table, holds it, refuses it, or is served with a warning. See
/// [`CayenneCatalog::verify_stored_data_files`] for the rules.
pub(crate) async fn verify_stored_data_files_in<F, Fut>(
    table: &TableMetadata,
    memory_mode: bool,
    settings_change: SettingsChangeAction,
    verify_digests: bool,
    snapshot_sequences: impl std::future::Future<Output = CatalogResult<HashMap<String, i64>>> + Send,
    snapshot_files: F,
) -> CatalogResult<()>
where
    F: Fn(String) -> Fut + Send,
    Fut: std::future::Future<Output = CatalogResult<Vec<SnapshotFile>>> + Send,
{
    // A table whose data is in the object-native location has no folder per
    // snapshot to compare, and its committed state is its only file record.
    if table.path.starts_with("s3://")
        || memory_mode
        || crate::metastore_layout::is_object_native_data_path(&table.path)
    {
        return Ok(());
    }
    // Scans read the current snapshot and every protected one (rows staged
    // by CDC upserts and checkpoints live in their own snapshots), so every
    // live snapshot is checked before deciding: a tolerated mismatch in one
    // must not hide unreadable rows in another.
    let Some((damage, leaves_rows_unreadable)) =
        find_stored_data_file_damage(table, verify_digests, snapshot_sequences, snapshot_files)
            .await?
    else {
        return Ok(());
    };
    let table_name = table.table_name.as_str();
    match settings_change {
        SettingsChangeAction::Rebuild => {
            tracing::warn!(
                "Dataset '{table_name}': the acceleration's data files do not match the Cayenne metastore ({damage}). Dropping it and reloading it from the source."
            );
            Err(CatalogError::StoredDataFilesRequireRebuild {
                table_name: table_name.to_string(),
                damage,
            })
        }
        SettingsChangeAction::HoldUntilSourceReadable => {
            Err(CatalogError::StoredDataFilesDamaged {
                table_name: table_name.to_string(),
                damage,
                remedy: "It is reloaded from the source once the source can be read."
                    .to_string(),
            })
        }
        SettingsChangeAction::KeepStored if leaves_rows_unreadable => {
            Err(CatalogError::StoredDataFilesDamaged {
                table_name: table_name.to_string(),
                damage,
                remedy: "It is not reloaded automatically, because its settings can keep rows a reload from the source would not bring back. Restore the files, or reload it from the source by restarting once with `mode: file_create` and then setting the mode back; rows that exist only in the acceleration are not kept. See: https://spiceai.org/docs/components/data-accelerators/cayenne".to_string(),
            })
        }
        SettingsChangeAction::KeepStored => {
            tracing::warn!(
                "Dataset '{table_name}': the acceleration's data files do not match the Cayenne metastore ({damage}). It is not reloaded automatically, because its settings can keep rows a reload from the source would not bring back, so queries do not return the rows those files held. To reload it from the source, restart once with `mode: file_create`, then set the mode back. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            );
            Ok(())
        }
    }
}

/// The damage found in the data files of `table`'s live snapshots, described,
/// and whether it leaves rows unreadable; `None` when every file matches its
/// record. The caller has excluded tables without a folder per snapshot.
async fn find_stored_data_file_damage<F, Fut>(
    table: &TableMetadata,
    verify_digests: bool,
    snapshot_sequences: impl std::future::Future<Output = CatalogResult<HashMap<String, i64>>> + Send,
    snapshot_files: F,
) -> CatalogResult<Option<(String, bool)>>
where
    F: Fn(String) -> Fut + Send,
    Fut: std::future::Future<Output = CatalogResult<Vec<SnapshotFile>>> + Send,
{
    let mut protected: Vec<String> = snapshot_sequences
        .await?
        .into_keys()
        .filter(|snapshot_id| *snapshot_id != table.current_snapshot_id)
        .collect();
    protected.sort();
    let mut damages = Vec::new();
    for snapshot_id in std::iter::once(table.current_snapshot_id.clone()).chain(protected) {
        let manifest = snapshot_files(snapshot_id.clone()).await?;
        if let Some(damage) =
            inspect_stored_data_files(table, &snapshot_id, manifest, verify_digests).await?
        {
            damages.push(damage);
        }
    }
    if damages.is_empty() {
        return Ok(None);
    }
    let leaves_rows_unreadable = damages.iter().any(StoredFileDamage::leaves_rows_unreadable);
    let damage = damages
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ");
    Ok(Some((damage, leaves_rows_unreadable)))
}

async fn inspect_stored_data_files(
    table: &TableMetadata,
    snapshot_id: &str,
    manifest: Vec<SnapshotFile>,
    verify_digests: bool,
) -> CatalogResult<Option<StoredFileDamage>> {
    if manifest.is_empty() {
        return Ok(None);
    }
    let snapshot_dir = stored_snapshot_dir(&table.path, &table.table_id, snapshot_id);
    let staging_dir = stored_snapshot_dir(
        &table.path,
        &table.table_id,
        crate::provider::constants::STAGING_DIR_NAME,
    );
    // A flush stages a file for the current snapshot alone, and recovery
    // moves one into no other.
    let stages_files = snapshot_id == table.current_snapshot_id;
    let snapshot_id = snapshot_id.to_string();
    tokio::task::spawn_blocking(move || {
        let mut damage = StoredFileDamage {
            recorded_files: manifest.len(),
            ..StoredFileDamage::default()
        };
        // Listed only when a recorded file is not in the snapshot directory.
        let mut staged: Option<HashMap<String, std::path::PathBuf>> = None;
        // A directory that is gone holds none of the recorded files. Those of
        // the current snapshot may all be staged still, and recovery moves
        // them into a directory it creates again, so they are looked for
        // before the directory is reported.
        let snapshot_dir_missing = match std::fs::metadata(&snapshot_dir) {
            Ok(_) => false,
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => true,
            Err(source) => return Err(CatalogError::Io { source }),
        };
        if snapshot_dir_missing && !stages_files {
            damage.snapshot_dir_missing = true;
            damage.snapshot_dir = snapshot_dir;
            return Ok(Some(damage));
        }
        for file in &manifest {
            // A file a flush has staged and not yet moved in is where the
            // table's recovery will move it from, and is checked there.
            let in_snapshot = snapshot_dir.join(&file.file_path);
            let found = match std::fs::metadata(&in_snapshot) {
                Err(source)
                    if stages_files && source.kind() == std::io::ErrorKind::NotFound =>
                {
                    let staged = match staged.as_ref() {
                        Some(staged) => staged,
                        // Staging that cannot be read is not staging without
                        // the file: the file is not judged missing on it.
                        None => staged.insert(
                            staged_inline_flush_files(&staging_dir, &snapshot_id, &manifest)
                                .map_err(|source| CatalogError::Io { source })?,
                        ),
                    };
                    stat_staged_or_moved_in(staged.get(&file.file_path).cloned(), in_snapshot)
                }
                found => found.map(|metadata| (in_snapshot, metadata)),
            };
            match found {
                Ok((path, metadata)) => {
                    // A size of 0 is never recorded for a written file; treat it as
                    // "not recorded" rather than as a mismatch.
                    if let Ok(recorded) = u64::try_from(file.file_size_bytes)
                        && recorded > 0
                        && metadata.len() != recorded
                    {
                        damage
                            .resized
                            .push((file.file_path.clone(), metadata.len(), recorded));
                    } else if verify_digests && let Some(stored) = file.digest.as_deref() {
                        // Same size, so only the bytes can tell: a file whose
                        // contents no longer hash to the digest recorded when it
                        // was written decodes into wrong rows, not an error.
                        match crate::provider::file_digest::check_file(stored, || {
                            open_staged_or_moved_in(&path, &snapshot_dir.join(&file.file_path))
                        }) {
                            Ok(crate::provider::file_digest::DigestCheck::Mismatch) => {
                                damage.corrupted.push(file.file_path.clone());
                            }
                            Ok(_) => {}
                            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
                                damage.missing.push(file.file_path.clone());
                            }
                            Err(source) => {
                                return Err(CatalogError::InvalidOperation {
                                    message: format!(
                                        "Could not read data file '{}' to check it against its recorded content digest. \
                                         Check the file's permissions and the health of its storage",
                                        path.display()
                                    ),
                                    source: Box::new(source),
                                });
                            }
                        }
                    }
                }
                Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
                    damage.missing.push(file.file_path.clone());
                }
                Err(source) => return Err(CatalogError::Io { source }),
            }
        }
        if damage.missing.is_empty() && damage.resized.is_empty() && damage.corrupted.is_empty() {
            return Ok(None);
        }
        if snapshot_dir_missing {
            // Not every recorded file is staged as recorded, so the directory
            // is what is missing, with every file recorded for it.
            return Ok(Some(StoredFileDamage {
                snapshot_dir,
                recorded_files: manifest.len(),
                snapshot_dir_missing: true,
                ..StoredFileDamage::default()
            }));
        }
        damage.missing.sort();
        damage.resized.sort();
        damage.corrupted.sort();
        damage.snapshot_dir = snapshot_dir;
        Ok(Some(damage))
    })
    .await
    .map_err(|join_error| CatalogError::InvalidOperationNoSource {
        message: format!("Checking the stored data files panicked or was cancelled: {join_error}"),
    })?
}

/// The path and metadata of a recorded file that was not in its snapshot's
/// directory a moment ago: at `in_staging`, where a flush left it, or else at
/// `in_snapshot`, looked at again. A flush that is still running moves its
/// file in and removes its WAL between the looks, and the file is then at
/// neither place the first time each is looked at.
fn stat_staged_or_moved_in(
    in_staging: Option<std::path::PathBuf>,
    in_snapshot: std::path::PathBuf,
) -> std::io::Result<(std::path::PathBuf, std::fs::Metadata)> {
    if let Some(in_staging) = in_staging {
        match std::fs::metadata(&in_staging) {
            Ok(metadata) => return Ok((in_staging, metadata)),
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => return Err(source),
        }
    }
    std::fs::metadata(&in_snapshot).map(|metadata| (in_snapshot, metadata))
}

/// Whether the recovery of a local table may stop on `wal`, found in
/// `write_dir`, and leave the table unopened. It stops on a write whose target
/// was the current snapshot and is not `current_snapshot`, the table's now,
/// and on one with a file in neither `write_dir` nor its target's directory
/// under `table_dir`. These are the tests the table's recovery
/// (`CayenneTableProvider::ensure_no_incomplete_write`) applies to a WAL it has
/// not discarded first, so `true` says the pass may stop here, not that it
/// does.
fn may_stop_local_recovery(
    wal: &crate::provider::staging_wal::StagingWal,
    write_dir: &std::path::Path,
    table_dir: &std::path::Path,
    current_snapshot: &str,
) -> bool {
    if wal.target_kind == crate::provider::staging_wal::StagingWalTargetKind::CurrentSnapshot
        && wal.target_snapshot != current_snapshot
    {
        return true;
    }
    let target_dir = table_dir.join(&wal.target_snapshot);
    wal.staged_files.iter().any(|file| {
        std::fs::metadata(write_dir.join(file)).is_err()
            && std::fs::metadata(target_dir.join(file)).is_err()
    })
}

/// Open a recorded file at `path`, where it was found, or at `in_snapshot`
/// when it is no longer there: a flush that is still running moves a file
/// found staged into its snapshot before the file is read.
fn open_staged_or_moved_in(
    path: &std::path::Path,
    in_snapshot: &std::path::Path,
) -> std::io::Result<std::fs::File> {
    match std::fs::File::open(path) {
        Err(source) if source.kind() == std::io::ErrorKind::NotFound && path != in_snapshot => {
            std::fs::File::open(in_snapshot)
        }
        opened => opened,
    }
}

/// The data files a flush of the write buffer or a transaction left staged for
/// `snapshot_id` under a table's staging directory, by file name, when it was
/// interrupted between its commit and the move of its files. They are the files
/// the table's recovery moves into the snapshot when the table opens, by the test
/// recovery applies: the write's staging WAL reads, names them for this
/// snapshot, and `manifest`, the snapshot's, names every file the WAL stages.
/// Only regular files count, not links, as recovery moves no other. The
/// caller asks for the table's current snapshot only, the one recovery moves
/// such a write's files into.
///
/// None counts when recovery would leave the table unopened: it refuses the
/// table on a WAL at the top of the staging directory, on one whose intact
/// bytes it cannot parse, and on a write it may stop on
/// ([`may_stop_local_recovery`]), wherever that write is in its pass. A
/// staging path that is not a directory stages nothing. The recorded files
/// are then missing, as they are without a staged copy.
///
/// # Errors
///
/// Returns the error reading the staging directory, a WAL or a staged file's
/// metadata. A staging directory that does not exist holds no file.
fn staged_inline_flush_files(
    staging_dir: &std::path::Path,
    snapshot_id: &str,
    manifest: &[SnapshotFile],
) -> std::io::Result<HashMap<String, std::path::PathBuf>> {
    use crate::provider::staging_wal::{StagingWalRead, read_staging_wal};

    let not_found = |source: &std::io::Error| source.kind() == std::io::ErrorKind::NotFound;
    let not_a_directory =
        |source: &std::io::Error| source.kind() == std::io::ErrorKind::NotADirectory;
    let mut staged = HashMap::new();
    match staging_dir
        .join(crate::provider::constants::STAGING_WAL_FILENAME)
        .try_exists()
    {
        Ok(true) => return Ok(staged),
        Ok(false) => {}
        Err(source) if not_a_directory(&source) => return Ok(staged),
        Err(source) => return Err(source),
    }
    let Some(table_dir) = staging_dir.parent() else {
        return Ok(staged);
    };
    let writes = match std::fs::read_dir(staging_dir) {
        Ok(writes) => writes,
        Err(source) if not_found(&source) || not_a_directory(&source) => return Ok(staged),
        Err(source) => return Err(source),
    };
    let mut recorded: Option<std::collections::HashSet<&str>> = None;
    for write in writes {
        let write = write?;
        if !write.file_type()?.is_dir() {
            continue;
        }
        let write_dir = write.path();
        let wal =
            match std::fs::read(write_dir.join(crate::provider::constants::STAGING_WAL_FILENAME)) {
                Ok(wal) => wal,
                Err(source) if not_found(&source) => continue,
                Err(source) => return Err(source),
            };
        let wal = match read_staging_wal(&wal) {
            StagingWalRead::Parsed(wal) => wal,
            // Recovery discards the write of a WAL that fails its checksum.
            StagingWalRead::Corrupt(_) => continue,
            StagingWalRead::Unreadable(_) => return Ok(HashMap::new()),
        };
        if may_stop_local_recovery(&wal, &write_dir, table_dir, snapshot_id) {
            return Ok(HashMap::new());
        }
        if wal.target_snapshot != snapshot_id || !wal.commits_in_manifest {
            continue;
        }
        let names = wal.staged_files;
        let recorded = recorded.get_or_insert_with(|| {
            manifest
                .iter()
                .map(|file| file.file_path.as_str())
                .collect()
        });
        if !names.iter().all(|name| recorded.contains(name.as_str())) {
            continue;
        }
        for name in names {
            let path = write_dir.join(&name);
            match std::fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_file() => {
                    staged.insert(name, path);
                }
                Ok(_) => {}
                Err(source) if not_found(&source) => {}
                Err(source) => return Err(source),
            }
        }
    }
    Ok(staged)
}

async fn ensure_snapshot_directory_exists(table: &TableMetadata) -> CatalogResult<()> {
    if crate::is_object_store_path(&table.path) {
        return Ok(());
    }

    let table_root = std::path::PathBuf::from(&table.path).join(&table.table_id);
    let snapshot_dir = table_root.join(&table.current_snapshot_id);

    match tokio::fs::metadata(&snapshot_dir).await {
        Ok(metadata) if metadata.is_dir() => return Ok(()),
        Ok(_) => {
            return Err(CatalogError::Io {
                source: std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!(
                        "snapshot path '{}' exists but is not a directory",
                        snapshot_dir.display()
                    ),
                ),
            });
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => return Err(CatalogError::Io { source }),
    }

    tokio::fs::create_dir_all(&snapshot_dir)
        .await
        .map_err(|source| CatalogError::Io { source })?;

    // Sync parent (table root) for the same durability reason as the
    // initial creation path above and all other new subdir creations.
    let table_root_for_sync = table_root;
    let _ = tokio::task::spawn_blocking(move || {
        let _ = std::fs::File::open(&table_root_for_sync).and_then(|f| f.sync_all());
    })
    .await;

    Ok(())
}

/// Compare schema identity without source statistics, which do not describe the stored layout.
/// The inferred sort columns count as statistics: a source derives them from its table
/// statistics (`pg_stats.correlation` for `PostgreSQL`), so they change when the source is
/// analyzed, and the sort key they tune is a setting reconciled on its own
/// (`cayenne_sort_columns`), not part of the schema. Field metadata and all other schema
/// metadata remain part of the comparison.
fn configuration_schemas_match(left: &arrow_schema::Schema, right: &arrow_schema::Schema) -> bool {
    use arrow_tools::metadata_keys::{
        INFERRED_COLUMN_STATS_METADATA_KEY, INFERRED_ROW_COUNT_METADATA_KEY,
        INFERRED_SORT_COLUMNS_METADATA_KEY, INFERRED_TABLE_BYTES_METADATA_KEY,
    };

    let is_statistic = |key: &str| {
        matches!(
            key,
            INFERRED_COLUMN_STATS_METADATA_KEY
                | INFERRED_ROW_COUNT_METADATA_KEY
                | INFERRED_SORT_COLUMNS_METADATA_KEY
                | INFERRED_TABLE_BYTES_METADATA_KEY
        )
    };
    fields_match_ignoring_optional_marker(left.fields(), right.fields())
        && left
            .metadata()
            .iter()
            .all(|(key, value)| is_statistic(key) || right.metadata().get(key) == Some(value))
        && right
            .metadata()
            .iter()
            .all(|(key, value)| is_statistic(key) || left.metadata().get(key) == Some(value))
}

/// Whether two field lists are equal once the optional-trailing-column marker
/// is ignored, so a table created with that marker matches whether or not the
/// stored schema kept the field's metadata.
fn fields_match_ignoring_optional_marker(
    left: &arrow_schema::Fields,
    right: &arrow_schema::Fields,
) -> bool {
    use arrow_tools::metadata_keys::OPTIONAL_TRAILING_COLUMN_METADATA_KEY;
    let unmarked = |field: &arrow_schema::FieldRef| {
        let mut metadata = field.metadata().clone();
        metadata.remove(OPTIONAL_TRAILING_COLUMN_METADATA_KEY);
        field.as_ref().clone().with_metadata(metadata)
    };
    left.len() == right.len()
        && left
            .iter()
            .zip(right.iter())
            .all(|(left, right)| left == right || unmarked(left) == unmarked(right))
}

/// Whether `requested` is `stored` with only optional trailing columns added:
/// nullable fields marked with
/// [`arrow_tools::metadata_keys::OPTIONAL_TRAILING_COLUMN_METADATA_KEY`],
/// after every stored field. Such a table is opened with its stored schema and
/// no schema change is reported; the caller works without those columns.
fn lacks_only_optional_trailing_columns(
    stored: &arrow_schema::Schema,
    requested: &arrow_schema::Schema,
) -> bool {
    use arrow_tools::metadata_keys::OPTIONAL_TRAILING_COLUMN_METADATA_KEY;
    let kept = stored.fields().len();
    if requested.fields().len() <= kept {
        return false;
    }
    let (head, tail) = requested.fields().split_at(kept);
    tail.iter().all(|field| {
        field.is_nullable()
            && field
                .metadata()
                .get(OPTIONAL_TRAILING_COLUMN_METADATA_KEY)
                .is_some_and(|value| value == "true")
    }) && configuration_schemas_match(
        stored,
        &arrow_schema::Schema::new_with_metadata(head.to_vec(), requested.metadata().clone()),
    )
}

/// One setting whose stored value differs from the requested one, named the way an
/// operator configures it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SettingChange {
    /// The setting, as a backticked Spicepod key or, for a derived setting such as
    /// the data location, a plain description.
    setting: &'static str,
    stored: String,
    requested: String,
}

impl SettingChange {
    /// A setting value can hold a control character, as a quoted column identifier
    /// may, and must not break the single line the message that embeds it is logged on.
    fn new(setting: &'static str, stored: String, requested: String) -> Self {
        Self {
            setting,
            stored: single_line_value(stored),
            requested: single_line_value(requested),
        }
    }
}

/// `value` with its control characters replaced ([`util::single_line`]), moved through
/// unchanged when it has none.
fn single_line_value(value: String) -> String {
    let collapsed = match util::single_line(&value) {
        std::borrow::Cow::Owned(collapsed) => Some(collapsed),
        std::borrow::Cow::Borrowed(_) => None,
    };
    collapsed.unwrap_or(value)
}

impl std::fmt::Display for SettingChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {} -> {}", self.setting, self.stored, self.requested)
    }
}

/// `changes` as the comma-separated list the operator-facing messages embed.
pub(crate) fn describe_setting_changes(changes: &[SettingChange]) -> String {
    changes
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

/// A column list as a setting value: `none` when empty, otherwise the quoted names.
fn columns_setting_value(columns: &[String]) -> String {
    if columns.is_empty() {
        "none".to_string()
    } else {
        format!(
            "[{}]",
            columns
                .iter()
                .map(|column| format!("'{column}'"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

/// An optional scalar as a setting value: `none` when unset, otherwise quoted.
/// `partition_by` expressions as YAML flow scalars ([`crate::metadata::yaml_string`]):
/// an expression can hold the commas and quotes a quoted list would split on.
fn partition_expressions_setting_value(expressions: &[String]) -> String {
    if expressions.is_empty() {
        "none".to_string()
    } else {
        format!(
            "[{}]",
            expressions
                .iter()
                .map(|expression| crate::metadata::yaml_string(expression))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

fn optional_setting_value(value: Option<&str>) -> String {
    value.map_or_else(|| "none".to_string(), |value| format!("'{value}'"))
}

/// A partition spec as a setting value: its expressions, or `none`.
fn partition_spec_setting_value(spec: Option<&[crate::metadata::PartitionSpecField]>) -> String {
    let expressions = spec
        .unwrap_or_default()
        .iter()
        .map(|field| field.expression.clone())
        .collect::<Vec<_>>();
    columns_setting_value(&expressions)
}

fn compression_strategy_setting_value(strategy: &CompressionStrategy) -> String {
    match strategy {
        CompressionStrategy::Btrblocks => "'btrblocks'".to_string(),
        CompressionStrategy::Zstd => "'zstd'".to_string(),
    }
}

/// The `on_conflict` a table acts on, in its stored string form. A table without
/// primary-key conflict detection resolves no conflicts, whatever its row records; a
/// table with it upserts on its primary key whatever its row records (see
/// [`crate::provider::table::upsert_on_primary_key`]). So neither the `DoNothing` an
/// earlier release recorded on keyed tables nor an action recorded beside
/// `pk_conflict_detection: none` reads as a changed setting.
fn effective_on_conflict(
    primary_key: &[String],
    on_conflict: Option<&OnConflict>,
    pk_conflict_detection: PkConflictDetection,
) -> Option<String> {
    if pk_conflict_detection == PkConflictDetection::None {
        return None;
    }
    crate::provider::table::upsert_on_primary_key(primary_key, on_conflict.cloned())
        .map(|on_conflict| on_conflict.to_string())
}

/// Whether `options` turns primary-key conflict detection off for a keyed table that
/// was written with it on. Its rows are unique per key, which a table without the check
/// may be too, so the change applies in place.
fn disables_pk_conflict_detection(stored: &TableMetadata, options: &CreateTableOptions) -> bool {
    !stored.primary_key.is_empty()
        && stored.vortex_config.pk_conflict_detection == PkConflictDetection::Auto
        && options.vortex_config.pk_conflict_detection == PkConflictDetection::None
}

/// Whether `options` turns primary-key conflict detection on for a keyed table whose
/// rows were written with it off, and so may share a key.
pub(crate) fn enables_pk_conflict_detection(
    stored: &TableMetadata,
    options: &CreateTableOptions,
) -> bool {
    !stored.primary_key.is_empty()
        && stored.vortex_config.pk_conflict_detection == PkConflictDetection::None
        && options.vortex_config.pk_conflict_detection == PkConflictDetection::Auto
}

/// The settings that define `stored`'s rows and differ in `options`. None of them can
/// be applied to stored rows in place: the primary key decides the deletion strategy
/// and the key encodings recorded for every write, the effective `on_conflict` and
/// conflict detection decide whether the stored rows are unique per key, the
/// partition column decides which table the rows live in, and the location is where
/// they are.
///
/// The schema is compared separately, under the dataset's `on_schema_change` policy.
pub(crate) fn identity_setting_changes(
    stored: &TableMetadata,
    options: &CreateTableOptions,
) -> Vec<SettingChange> {
    let mut changes = Vec::new();

    if stored.primary_key == options.primary_key {
        if enables_pk_conflict_detection(stored, options) {
            changes.push(SettingChange::new(
                "`cayenne_pk_conflict_detection`",
                format!("'{}'", stored.vortex_config.pk_conflict_detection.as_str()),
                format!("'{}'", options.vortex_config.pk_conflict_detection.as_str()),
            ));
        } else if !disables_pk_conflict_detection(stored, options) {
            let stored_on_conflict = effective_on_conflict(
                &stored.primary_key,
                stored.on_conflict.as_ref(),
                stored.vortex_config.pk_conflict_detection,
            );
            let requested_on_conflict = effective_on_conflict(
                &options.primary_key,
                options.on_conflict.as_ref(),
                options.vortex_config.pk_conflict_detection,
            );
            if stored_on_conflict != requested_on_conflict {
                changes.push(SettingChange::new(
                    "`on_conflict`",
                    optional_setting_value(stored_on_conflict.as_deref()),
                    optional_setting_value(requested_on_conflict.as_deref()),
                ));
            }
        }
    } else {
        changes.push(SettingChange::new(
            "`primary_key`",
            columns_setting_value(&stored.primary_key),
            columns_setting_value(&options.primary_key),
        ));
        // A new key already changes what the rows mean, but changing the check with it is
        // a change of its own, and the list names every setting that changed: a table
        // that keeps its settings keeps both. The requested table is keyed, so the check
        // it asks for applies to it, whatever an unkeyed stored table recorded.
        if !options.primary_key.is_empty()
            && stored.vortex_config.pk_conflict_detection
                != options.vortex_config.pk_conflict_detection
        {
            changes.push(SettingChange::new(
                "`cayenne_pk_conflict_detection`",
                format!("'{}'", stored.vortex_config.pk_conflict_detection.as_str()),
                format!("'{}'", options.vortex_config.pk_conflict_detection.as_str()),
            ));
        }
    }

    if stored.partition_column != options.partition_column {
        changes.push(SettingChange::new(
            "`partition_by`",
            optional_setting_value(stored.partition_column.as_deref()),
            optional_setting_value(options.partition_column.as_deref()),
        ));
    }

    // A table records its partitioning once. One that tags its files records its key
    // (`partition_spec`): every data file is tagged with its key under the stored
    // spec, and a scan skips files by those tags, so under another spec the tags
    // would skip files holding matching rows. One in child tables records its
    // expressions (`partition_by`), since a partition records only its label.
    if !crate::metadata::partition_specs_match(
        stored.vortex_config.partition_spec.as_deref(),
        options.vortex_config.partition_spec.as_deref(),
    ) {
        changes.push(SettingChange::new(
            "`partition_by`",
            partition_spec_setting_value(stored.vortex_config.partition_spec.as_deref()),
            partition_spec_setting_value(options.vortex_config.partition_spec.as_deref()),
        ));
    }

    if let Some((stored_expressions, requested_expressions)) =
        changed_partition_expressions(stored, options)
    {
        changes.push(SettingChange::new(
            "`partition_by`",
            partition_expressions_setting_value(stored_expressions),
            partition_expressions_setting_value(requested_expressions),
        ));
    }

    // A snapshot restore re-anchors the stored path at the reader's data directory
    // (`metastore::snapshot::import_dataset`), and re-anchoring a table rooted at that
    // directory itself appends a separator: the same location, which must not read as a
    // move — under `refresh_mode: full` it would rebuild every restored table on its
    // first open and discard the snapshot it was restored from.
    if stored.path.trim_end_matches('/') != options.base_path.trim_end_matches('/') {
        changes.push(SettingChange::new(
            "data location",
            format!("'{}'", stored.path),
            format!("'{}'", options.base_path),
        ));
    }

    changes
}

/// The stored and requested `partition_by` expressions, when both are recorded and
/// differ other than in whitespace or comments between SQL tokens
/// ([`crate::metadata::same_partition_expression`]). A table with nothing recorded
/// (written before the expressions were, or last opened without them) is not a change:
/// there is nothing to compare against.
fn changed_partition_expressions<'a>(
    stored: &'a TableMetadata,
    options: &'a CreateTableOptions,
) -> Option<(&'a [String], &'a [String])> {
    match (
        stored.vortex_config.partition_by.as_deref(),
        options.vortex_config.partition_by.as_deref(),
    ) {
        (Some(stored), Some(requested))
            if stored.len() != requested.len()
                || stored.iter().zip(requested).any(|(stored, requested)| {
                    !crate::metadata::same_partition_expression(stored, requested)
                }) =>
        {
            Some((stored, requested))
        }
        _ => None,
    }
}

/// The layout settings an operator configures that differ between `stored` and
/// `requested`. Each is applied to an existing table in place
/// ([`CayenneCatalog::reconcile_in_place_settings`]).
fn layout_setting_changes(stored: &VortexConfig, requested: &VortexConfig) -> Vec<SettingChange> {
    let mut changes = Vec::new();
    if stored.sort_columns != requested.sort_columns {
        changes.push(SettingChange::new(
            "`cayenne_sort_columns`",
            columns_setting_value(&stored.sort_columns),
            columns_setting_value(&requested.sort_columns),
        ));
    }
    if stored.cluster_by != requested.cluster_by {
        changes.push(SettingChange::new(
            "`cayenne_cluster_by`",
            columns_setting_value(&stored.cluster_by),
            columns_setting_value(&requested.cluster_by),
        ));
    }
    if stored.compression_strategy != requested.compression_strategy {
        changes.push(SettingChange::new(
            "`cayenne_compression_strategy`",
            compression_strategy_setting_value(&stored.compression_strategy),
            compression_strategy_setting_value(&requested.compression_strategy),
        ));
    }
    if stored.delta_encoding != requested.delta_encoding {
        changes.push(SettingChange::new(
            "`cayenne_delta_encoding`",
            format!("'{}'", stored.delta_encoding),
            format!("'{}'", requested.delta_encoding),
        ));
    }
    if stored.shard_key_columns != requested.shard_key_columns {
        changes.push(SettingChange::new(
            "`cayenne_shard_key_columns`",
            columns_setting_value(&stored.shard_key_columns),
            columns_setting_value(&requested.shard_key_columns),
        ));
    }
    changes
}

/// The line an operator reads when changed layout settings were applied to an
/// existing table in place.
fn settings_applied_in_place_message(table_name: &str, changes: &[SettingChange]) -> String {
    format!(
        "Applied the changed acceleration settings of dataset '{table_name}' to its existing acceleration in place ({}). Rows already stored keep their current layout until a refresh or compaction rewrites them.",
        describe_setting_changes(changes)
    )
}

/// The warning an operator reads when settings that define a table's stored rows
/// changed and the table keeps the settings it was built with.
///
/// A `mode: memory` table is reached here only by a reload within one process — its
/// metastore lives as long as the process — and is rebuilt from the source by the next
/// restart, so its fix is that restart.
fn settings_kept_warning(table_name: &str, changes: &[SettingChange], memory_mode: bool) -> String {
    if memory_mode {
        return format!(
            "Dataset '{table_name}' keeps the settings its in-memory acceleration was built with until Spice restarts, so the changed settings ({}) do not take effect yet: they cannot be applied to the rows it holds in place. Restart Spice to rebuild the acceleration with the new settings. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
            describe_setting_changes(changes)
        );
    }
    format!(
        "Dataset '{table_name}' keeps the settings its existing acceleration was built with, so the changed settings ({}) do not take effect: they cannot be applied to stored rows in place, and an acceleration is rebuilt from the source automatically only when a reload brings back every row it holds (`refresh_mode: full` with `write_mode: write_through`, from a source other than `sink` or `otlp`). To rebuild it with the new settings, restart once with `mode: file_create` (and `write_mode: write_through` if the dataset uses `write_mode: write_back`), then set them back; rows that exist only in the acceleration are not kept. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        describe_setting_changes(changes)
    )
}

/// The warning an operator reads when settings that define a table's stored rows
/// changed while its source cannot be read on the table's schema, so the table keeps the
/// settings it was built with until it can.
fn settings_held_warning(table_name: &str, changes: &[SettingChange]) -> String {
    format!(
        "Dataset '{table_name}' keeps the settings its existing acceleration was built with while its source cannot be read on that acceleration's schema, so the changed settings ({}) do not take effect yet: they cannot be applied to stored rows in place, and a rebuilt acceleration could not reload until the source can be read. Restart once the source is reachable and any change to its schema is resolved (revert it, or set `on_schema_change` to adopt it) to rebuild with the new settings. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        describe_setting_changes(changes)
    )
}

/// The warning an operator reads when a table keeps its stored schema because the
/// dataset's `on_schema_change` policy does not evolve it.
fn schema_kept_warning(table_name: &str) -> String {
    format!(
        "Dataset '{table_name}' keeps the schema its existing acceleration was built with, so the changed schema does not take effect. Set `on_schema_change` to evolve the acceleration's schema in place. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

pub(crate) fn validate_create_table_options(options: &CreateTableOptions) -> CatalogResult<()> {
    if matches!(
        options.vortex_config.pk_conflict_detection,
        PkConflictDetection::None
    ) && matches!(options.on_conflict, Some(OnConflict::Upsert(_)))
    {
        return Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "cayenne_pk_conflict_detection=none cannot be combined with on_conflict=upsert on table {}: upsert requires conflict detection. Either remove on_conflict or set pk_conflict_detection=auto.",
                options.table_name
            ),
        });
    }

    let config = &options.vortex_config;
    if !config.cluster_by.is_empty()
        && !config.sort_columns.is_empty()
        && config.sort_columns_origin == super::metadata::SortColumnsOrigin::User
    {
        return Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "Failed to create Cayenne table '{}': `cluster_by` cannot be combined with `sort_columns`. Remove one configuration; sorting within clusters is not supported yet.",
                options.table_name
            ),
        });
    }

    for column in &config.cluster_by {
        let Some((_, field)) = options.schema.column_with_name(column) else {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "Failed to create Cayenne table '{}': clustering column '{column}' does not exist. Update `CLUSTER BY` or `cayenne_cluster_by` to use an existing column.",
                    options.table_name
                ),
            });
        };
        if !crate::provider::clustering::is_clusterable(field.data_type()) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "Failed to create Cayenne table '{}': clustering column '{column}' has unsupported type '{}'. Use a Boolean, numeric (except Decimal256), temporal, string, or binary column, or remove '{column}' from the cluster key.",
                    options.table_name,
                    field.data_type()
                ),
            });
        }
    }

    Ok(())
}

fn log_runtime_footer_cache_drift(
    table_name: &str,
    stored: &TableMetadata,
    options: &CreateTableOptions,
) {
    if let (Some(stored_footer_cache_mb), Some(configured_footer_cache_mb)) = (
        stored.vortex_config.footer_cache_mb,
        options.vortex_config.footer_cache_mb,
    ) && stored_footer_cache_mb != configured_footer_cache_mb
    {
        tracing::warn!(
            table = table_name,
            stored_footer_cache_mb,
            configured_footer_cache_mb,
            "Cayenne table was registered with a different runtime.params.cayenne_footer_cache_mb than the value stored in the metastore; using the current runtime value"
        );
    }
}

/// What a metastore that commits every change as it is made refuses a held
/// change of `table` with.
fn held_change_unsupported_message(table: &str) -> String {
    format!(
        "Failed to update table '{table}': its metastore can't commit the UPDATE as one change. Nothing was changed. Report this at https://github.com/spiceai/spiceai/issues"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::DeletionType;
    use std::sync::Arc;

    #[test]
    fn a_held_change_is_refused_by_name() {
        assert_eq!(
            super::held_change_unsupported_message("t"),
            "Failed to update table 't': its metastore can't commit the UPDATE as one change. Nothing was changed. Report this at https://github.com/spiceai/spiceai/issues"
        );
    }

    #[tokio::test]
    async fn lookup_index_publication_refusal_names_index_runs() {
        let temp = tempfile::tempdir().expect("SQLite catalog directory");
        let catalog = CayenneCatalog::new(format!("sqlite://{}/catalog.db", temp.path().display()))
            .expect("SQLite catalog");
        let runs = [IndexRunRecord {
            table_id: "table".to_owned(),
            index_key: "OrderValue".to_owned(),
            run_name: "run".to_owned(),
            row_count: 1,
            size_bytes: 1,
        }];
        let publication = crate::catalog::CatalogPublication {
            table_id: "table",
            snapshot_id: "snapshot",
            snapshot_sequence: 1,
            insert_sequence: None,
            delete_files: &[],
            insert_pk_bytes: &[],
            inline_tombstone: None,
            pending_durable_flips: &[],
            dirty_pk_bytes: std::borrow::Cow::Borrowed(&[]),
            files: &[],
            joins_current_snapshot: false,
            full_text_runs: &[],
            lookup_runs: &runs,
        };
        let manifest = crate::catalog::SnapshotManifest {
            files: &[],
            full_text_runs: &[],
            lookup_runs: &runs,
        };
        let results = [
            catalog.commit_publications(&[publication]).await,
            catalog
                .commit_mem_tier_durable(MemTierDurableCommit {
                    table_id: "table".to_owned(),
                    lookup_runs: runs.to_vec(),
                    ..Default::default()
                })
                .await,
            catalog
                .commit_overwrite("table", "snapshot", None, &[], Some(manifest), None)
                .await,
        ];
        let messages = results.map(
            |result| match result.expect_err("SQLite refuses index runs") {
                CatalogError::InvalidOperationNoSource { message } => message,
                other => panic!("expected an invalid operation error, got {other:?}"),
            },
        );
        assert_eq!(
            messages,
            ["Index run publication requires the object-native catalog"; 3]
        );
    }

    /// The snapshot `table_id` points at, read inside `tx` the way a compaction
    /// commit reads it.
    async fn current_snapshot_id_in(tx: &dyn MetastoreTransaction, table_id: &str) -> String {
        let values = tx
            .query_row_values(QueryRowParams {
                sql: "SELECT current_snapshot_id FROM cayenne_table WHERE table_id = ?1",
                params: vec![MetastoreValue::Text(table_id.to_string())],
            })
            .await
            .expect("read the table's current snapshot");
        String::from_value(metastore_value_at(&values, 0).expect("one column"))
            .expect("current_snapshot_id is text")
    }

    /// [`current_snapshot_id_in`] outside any caller transaction.
    async fn current_snapshot_id(catalog: &CayenneCatalog, table_id: &str) -> String {
        let tx = catalog
            .begin_transaction()
            .await
            .expect("begin a read transaction");
        let current = current_snapshot_id_in(&*tx, table_id).await;
        tx.rollback().await.expect("end the read transaction");
        current
    }

    /// A table root of this test's own, and the `base_path` string to hand to
    /// [`CreateTableOptions`].
    ///
    /// `base_path` is a real filesystem location, not a label: for every non-S3,
    /// non-memory-mode table `create_table` creates `<base_path>/<table_id>/<snapshot_id>`.
    /// A root pinned under `/tmp` is therefore shared with every other account on the
    /// machine — where these tests also run under CI, that account owns the directory
    /// already and `create_dir_all` fails with `PermissionDenied`, which `/tmp`'s sticky
    /// bit leaves unfixable for everyone else (#13527). Concurrent runs collide there too.
    ///
    /// Bind the returned [`tempfile::TempDir`] for the whole test: dropping it removes
    /// the tree, so a test that keeps only the `String` deletes its own table root.
    ///
    /// The path must be UTF-8 rather than lossily converted, because `base_path` is a
    /// `String` that Cayenne turns back into a path: a lossy conversion would build the
    /// table tree at the replacement-character path while the guard deletes the real one,
    /// which is the isolation this helper exists to provide.
    fn test_table_root() -> (tempfile::TempDir, String) {
        let root = tempfile::tempdir().expect("create a temporary table root");
        let base_path = root
            .path()
            .to_str()
            .expect("the temporary table root is a UTF-8 path")
            .to_owned();
        (root, base_path)
    }

    /// Every table root named in this file must come from [`test_table_root`].
    ///
    /// The guard is textual because what it prevents is environmental: a pinned
    /// `/tmp` root passes wherever the running account happens to own the directory
    /// and fails everywhere else, so no run of the suite can be trusted to catch a
    /// new one being added (#13527).
    #[test]
    fn no_table_root_is_pinned_under_tmp() {
        let pinned: Vec<String> = include_str!("cayenne_catalog.rs")
            .lines()
            .enumerate()
            .filter_map(|(index, line)| {
                let line = line.trim();
                ((line.starts_with("base_path:") || line.starts_with("let base_path ="))
                    && line.contains("\"/tmp/"))
                .then(|| format!("line {}: {line}", index + 1))
            })
            .collect();
        assert!(
            pinned.is_empty(),
            "cayenne_catalog.rs pins these table roots under /tmp, which another account may \
             already own; call test_table_root() instead: {pinned:#?}"
        );
    }

    /// The upserts replaced `INSERT OR REPLACE`, which rewrote the whole row.
    /// `DO UPDATE` writes only the columns it names, so each upsert must insert
    /// every column of its table and set every non-key column from the new row —
    /// otherwise a column the table gains later keeps its stale value.
    #[test]
    fn test_upserts_set_every_non_key_column() {
        use std::collections::BTreeSet;

        fn between<'a>(sql: &'a str, open: &str, close: &str) -> &'a str {
            let start = sql.find(open).expect("opening token") + open.len();
            let end = start + sql[start..].find(close).expect("closing token");
            &sql[start..end]
        }
        fn column_set(list: &str) -> BTreeSet<String> {
            list.split(',').map(|c| c.trim().to_string()).collect()
        }

        for sql in [
            SNAPSHOT_SEQUENCE_UPSERT_SQL,
            TABLE_STATISTICS_UPSERT_SQL,
            SNAPSHOT_FILE_STATISTICS_UPSERT_SQL,
            SNAPSHOT_FILE_UPSERT_SQL,
            PK_INDEX_UPSERT_SQL,
            COLD_TIER_FILE_UPSERT_SQL,
        ] {
            let table = between(sql, "INSERT INTO ", " ");
            let expected = crate::metastore::EXPECTED_TABLES
                .iter()
                .find(|t| t.name == table)
                .expect("the upsert targets a metastore table");
            let all: BTreeSet<String> = expected.columns.iter().map(|c| (*c).to_string()).collect();
            assert_eq!(
                column_set(between(sql, "(", ")")),
                all,
                "{table}: the upsert must insert every column"
            );

            let key = column_set(between(sql, "ON CONFLICT(", ")"));
            let (_, assignments) = sql
                .split_once("DO UPDATE SET ")
                .expect("an ON CONFLICT DO UPDATE upsert");
            let mut set = BTreeSet::new();
            for assignment in assignments.split(',') {
                let (column, value) = assignment.split_once('=').expect("column = value");
                let column = column.trim();
                assert_eq!(
                    value.trim(),
                    format!("excluded.{column}"),
                    "{table}: {column} must be set from the new row"
                );
                set.insert(column.to_string());
            }
            let non_key: BTreeSet<String> = all.difference(&key).cloned().collect();
            assert_eq!(
                set, non_key,
                "{table}: DO UPDATE must set exactly the non-key columns"
            );
        }
    }

    type ManifestRow = (String, String, String, i64, i64, i64, i64, Option<String>);

    fn manifest_row(f: &SnapshotFile) -> ManifestRow {
        (
            f.table_id.clone(),
            f.snapshot_id.clone(),
            f.file_path.clone(),
            f.row_count,
            f.file_size_bytes,
            f.min_sequence,
            f.max_sequence,
            f.digest.clone(),
        )
    }

    async fn stored_manifest(
        catalog: &CayenneCatalog,
        table_id: &str,
        snapshot_id: &str,
    ) -> Vec<ManifestRow> {
        let mut rows: Vec<ManifestRow> = catalog
            .get_snapshot_files(table_id, snapshot_id)
            .await
            .expect("read manifest")
            .iter()
            .map(manifest_row)
            .collect();
        rows.sort();
        rows
    }

    /// A catalog in its own temporary directory with one table; returns the
    /// catalog, the table's id and current snapshot id, and the guards that keep
    /// the database and table root alive.
    async fn catalog_with_table(
        table_name: &str,
    ) -> (
        CayenneCatalog,
        String,
        String,
        tempfile::TempDir,
        tempfile::TempDir,
    ) {
        catalog_with_table_keyed_on(table_name, &[]).await
    }

    async fn catalog_with_table_keyed_on(
        table_name: &str,
        primary_key: &[&str],
    ) -> (
        CayenneCatalog,
        String,
        String,
        tempfile::TempDir,
        tempfile::TempDir,
    ) {
        let (table_root, base_path) = test_table_root();
        let db_dir = tempfile::tempdir().expect("database directory");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            db_dir.path().join("cayenne.db").display()
        ))
        .expect("create catalog");
        catalog.init().await.expect("initialize catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: table_name.to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: primary_key.iter().map(ToString::to_string).collect(),
                on_conflict: None,
                base_path,
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");
        let snapshot_id = catalog
            .get_table(table_name)
            .await
            .expect("get table")
            .current_snapshot_id;
        (catalog, table_id, snapshot_id, db_dir, table_root)
    }

    /// A second upsert of a stored key leaves exactly the second row's values —
    /// `NULL`s included — which is what `INSERT OR REPLACE` stored.
    #[tokio::test]
    async fn test_upserts_overwrite_every_column_of_a_stored_row() {
        let (catalog, table_id, snapshot_id, _db, _root) =
            catalog_with_table("upsert_overwrite").await;

        let first = SnapshotFile {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.clone(),
            file_path: "a.vortex".to_string(),
            row_count: 1,
            file_size_bytes: 2,
            min_sequence: 3,
            max_sequence: 4,
            digest: Some("xxh3-128:01".to_string()),
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };
        let second = SnapshotFile {
            row_count: 10,
            file_size_bytes: 20,
            min_sequence: 30,
            max_sequence: 40,
            digest: None,
            ..first.clone()
        };
        catalog
            .upsert_snapshot_file(&first)
            .await
            .expect("first upsert");
        catalog
            .upsert_snapshot_file(&second)
            .await
            .expect("second upsert");
        assert_eq!(
            stored_manifest(&catalog, &table_id, &snapshot_id).await,
            vec![manifest_row(&second)]
        );

        let stats = |file_size_bytes, num_rows, blob: &[u8]| SnapshotFileStatistics {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.clone(),
            file_path: "a.vortex".to_string(),
            file_size_bytes,
            num_rows,
            statistics_blob: blob.to_vec(),
        };
        catalog
            .upsert_snapshot_file_statistics(&stats(1, 2, &[1, 2, 3]))
            .await
            .expect("first file stats upsert");
        catalog
            .upsert_snapshot_file_statistics(&stats(10, 20, &[9]))
            .await
            .expect("second file stats upsert");
        let stored = catalog
            .get_snapshot_file_statistics(&table_id, &snapshot_id, "a.vortex")
            .await
            .expect("read file stats")
            .expect("file stats row");
        assert_eq!(
            (
                stored.file_size_bytes,
                stored.num_rows,
                stored.statistics_blob
            ),
            (10, 20, vec![9])
        );

        catalog
            .upsert_pk_index(&table_id, "snapshot-a", &[1, 2, 3])
            .await
            .expect("first pk index upsert");
        catalog
            .upsert_pk_index(&table_id, "snapshot-b", &[4])
            .await
            .expect("second pk index upsert");
        assert_eq!(
            catalog
                .get_pk_index(&table_id)
                .await
                .expect("read pk index"),
            Some(("snapshot-b".to_string(), vec![4]))
        );

        catalog
            .set_snapshot_sequence(&table_id, &snapshot_id, 5, None)
            .await
            .expect("first sequence upsert");
        catalog
            .set_snapshot_sequence(&table_id, &snapshot_id, 9, None)
            .await
            .expect("second sequence upsert");
        assert_eq!(
            catalog
                .get_snapshot_sequence(&table_id, &snapshot_id)
                .await
                .expect("read sequence"),
            Some(9)
        );

        // Named files commit with the sequence.
        let file = SnapshotFile {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.clone(),
            file_path: "b.vortex".to_string(),
            row_count: 3,
            file_size_bytes: 30,
            min_sequence: 11,
            max_sequence: 11,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };
        catalog
            .set_snapshot_sequence(
                &table_id,
                &snapshot_id,
                11,
                Some(std::slice::from_ref(&file)),
            )
            .await
            .expect("sequence with files");
        assert_eq!(
            catalog
                .get_snapshot_sequence(&table_id, &snapshot_id)
                .await
                .expect("read sequence"),
            Some(11)
        );
        let named: Vec<(String, i64, i64, i64, i64)> = catalog
            .get_snapshot_files(&table_id, &snapshot_id)
            .await
            .expect("read manifest")
            .into_iter()
            .map(|f| {
                (
                    f.file_path,
                    f.row_count,
                    f.file_size_bytes,
                    f.min_sequence,
                    f.max_sequence,
                )
            })
            .collect();
        assert_eq!(named, vec![("b.vortex".to_string(), 3, 30, 11, 11)]);
    }

    /// Both manifest rewrites write the whole manifest in one batch; every row
    /// must land, with its values.
    #[tokio::test]
    async fn test_replace_snapshot_files_writes_every_row() {
        let (catalog, table_id, snapshot_id, _db, _root) =
            catalog_with_table("manifest_batch").await;
        let files: Vec<SnapshotFile> = (0..2_500_i64)
            .map(|i| SnapshotFile {
                table_id: table_id.clone(),
                snapshot_id: snapshot_id.clone(),
                file_path: format!("{i:05}.vortex"),
                row_count: i,
                file_size_bytes: i * 2,
                min_sequence: i,
                max_sequence: i + 1,
                digest: (i % 2 == 0).then(|| format!("xxh3-128:{i:032x}")),
                e_tag: None,
                recorded_statistics: None,
                partition_values: None,
                sketch_pending: false,
                layout: None,
            })
            .collect();

        catalog
            .replace_snapshot_files(&table_id, &snapshot_id, &files)
            .await
            .expect("replace manifest");
        let mut expected: Vec<ManifestRow> = files.iter().map(manifest_row).collect();
        expected.sort();
        assert_eq!(
            stored_manifest(&catalog, &table_id, &snapshot_id).await,
            expected
        );

        // The caller-owned-transaction form, replacing it with a smaller set.
        let replacement: Vec<SnapshotFile> = files
            .iter()
            .take(1_200)
            .map(|f| SnapshotFile {
                row_count: 7,
                ..f.clone()
            })
            .collect();
        let mut txn = catalog.begin_transaction().await.expect("begin");
        catalog
            .replace_snapshot_files_in_txn(txn.as_mut(), &table_id, &snapshot_id, &replacement)
            .await
            .expect("replace manifest in transaction");
        txn.commit().await.expect("commit");
        let mut expected: Vec<ManifestRow> = replacement.iter().map(manifest_row).collect();
        expected.sort();
        assert_eq!(
            stored_manifest(&catalog, &table_id, &snapshot_id).await,
            expected
        );
    }

    /// The per-cold-file `pk_bloom` blob must survive the manifest write/read
    /// round-trip (the `commit_overwrite_to_cold` INSERT and `list_cold_tier_files`
    /// SELECT column wiring), and a `None` bloom must round-trip as SQL NULL →
    /// `None` (the legacy / over-cap fallback the keyset rebuild relies on).
    #[tokio::test]
    async fn cold_tier_file_pk_bloom_round_trips() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_cold_bloom_{}.db", uuid::Uuid::now_v7());
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let options = CreateTableOptions {
            table_name: "cold_bloom_tbl".to_string(),
            schema,
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog.create_table(options).await.expect("create table");

        let with_bloom = ColdTierFile {
            table_id: table_id.clone(),
            file_url: "s3://bucket/t/data/p1/a.vortex".to_string(),
            row_count: 100,
            file_size_bytes: 4096,
            min_sequence: 0,
            max_sequence: 10,
            statistics_blob: Vec::new(),
            pk_bloom: Some(vec![1, 2, 3, 4, 5, 250, 251]),
        };
        let without_bloom = ColdTierFile {
            table_id: table_id.clone(),
            file_url: "s3://bucket/t/data/p1/b.vortex".to_string(),
            row_count: 50,
            file_size_bytes: 2048,
            min_sequence: 0,
            max_sequence: 5,
            statistics_blob: Vec::new(),
            pk_bloom: None,
        };
        let new_snapshot_id = uuid::Uuid::now_v7().to_string();
        catalog
            .commit_overwrite_to_cold(
                &table_id,
                &catalog
                    .get_table("cold_bloom_tbl")
                    .await
                    .expect("read the table")
                    .current_snapshot_id,
                &new_snapshot_id,
                &[with_bloom.clone(), without_bloom.clone()],
                ColdTombstoneKeep::Nothing,
                None,
            )
            .await
            .expect("commit cold files");

        let listed = catalog
            .list_cold_tier_files(&table_id)
            .await
            .expect("list cold files");
        let mut by_url: std::collections::HashMap<String, Option<Vec<u8>>> = listed
            .into_iter()
            .map(|f| (f.file_url, f.pk_bloom))
            .collect();

        assert_eq!(
            by_url.remove(&with_bloom.file_url).expect("row a present"),
            Some(vec![1, 2, 3, 4, 5, 250, 251]),
            "pk_bloom bytes must round-trip exactly"
        );
        assert_eq!(
            by_url
                .remove(&without_bloom.file_url)
                .expect("row b present"),
            None,
            "NULL pk_bloom must round-trip as None"
        );

        drop(catalog);

        // Cleanup test database
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// A datalake promotion that carries cold files forward keeps exactly the
    /// key-based delete files and insert records above its cutoff — the
    /// tombstones that may still hide superseded rows of those files — and
    /// clears every position-based delete file and everything at or below the
    /// cutoff, in the transaction that registers the new manifest. With no
    /// cutoff it clears them all.
    #[tokio::test]
    async fn commit_overwrite_to_cold_keeps_tombstones_above_the_cutoff() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_cold_retain_{}.db", uuid::Uuid::now_v7());
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let options = CreateTableOptions {
            table_name: "cold_retain_tbl".to_string(),
            schema,
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog.create_table(options).await.expect("create table");

        for (path, sequence_number, source_data_file_path) in [
            ("/tmp/cold_retain_k5.arrow", 5, None),
            ("/tmp/cold_retain_k10.arrow", 10, None),
            ("/tmp/cold_retain_k11.arrow", 11, None),
            (
                "/tmp/cold_retain_p20.arrow",
                20,
                Some("/tmp/cold_retain_warm.vortex".to_string()),
            ),
        ] {
            catalog
                .add_delete_file(DeleteFile {
                    delete_file_id: String::new(),
                    table_id: table_id.clone(),
                    source_data_file_path,
                    path: path.to_string(),
                    path_is_relative: false,
                    format: "arrow_ipc".to_string(),
                    delete_count: 1,
                    file_size_bytes: 64,
                    deletion_type: DeletionType::default(),
                    sequence_number,
                    reinsert_sequence: None,
                    inline: None,
                })
                .await
                .expect("add delete file");
        }
        catalog
            .add_insert_records_batch(&table_id, vec![vec![1_u8; 8]], 10)
            .await
            .expect("insert record at the cutoff");
        catalog
            .add_insert_records_batch(&table_id, vec![vec![2_u8; 8]], 12)
            .await
            .expect("insert record above the cutoff");

        let cold = ColdTierFile {
            table_id: table_id.clone(),
            file_url: "s3://bucket/t/data/p1/a.vortex".to_string(),
            row_count: 100,
            file_size_bytes: 4096,
            min_sequence: 0,
            max_sequence: 8,
            statistics_blob: Vec::new(),
            pk_bloom: None,
        };
        catalog
            .commit_overwrite_to_cold(
                &table_id,
                &catalog
                    .get_table("cold_retain_tbl")
                    .await
                    .expect("read the table")
                    .current_snapshot_id,
                &uuid::Uuid::now_v7().to_string(),
                std::slice::from_ref(&cold),
                ColdTombstoneKeep::Above(10),
                None,
            )
            .await
            .expect("commit keeping tombstones above 10");

        let kept: Vec<(String, i64)> = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("list delete files")
            .into_iter()
            .map(|f| (f.path, f.sequence_number))
            .collect();
        assert_eq!(
            kept,
            vec![("/tmp/cold_retain_k11.arrow".to_string(), 11)],
            "only the key-based delete file above the cutoff survives"
        );
        let records = catalog
            .get_insert_records(&table_id)
            .await
            .expect("list insert records");
        assert_eq!(records.len(), 1, "only the insert record above the cutoff");
        assert_eq!(records.get(&[2_u8; 8][..]), Some(&12));
        assert_eq!(
            catalog
                .list_cold_tier_files(&table_id)
                .await
                .expect("list cold files")
                .len(),
            1,
            "the manifest is registered in the same commit"
        );

        // Rewritten: the commit replaces every delete file with the rewritten
        // ones, keeping their sequences, and cuts insert records at its own
        // sequence.
        let rewritten = DeleteFile {
            delete_file_id: uuid::Uuid::now_v7().to_string(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: "/tmp/cold_retain_rewritten.arrow".to_string(),
            path_is_relative: false,
            format: "arrow_ipc".to_string(),
            delete_count: 1,
            file_size_bytes: 64,
            deletion_type: DeletionType::KeyBased,
            sequence_number: 11,
            reinsert_sequence: Some(11),
            inline: None,
        };
        catalog
            .commit_overwrite_to_cold(
                &table_id,
                &catalog
                    .get_table("cold_retain_tbl")
                    .await
                    .expect("read the table")
                    .current_snapshot_id,
                &uuid::Uuid::now_v7().to_string(),
                std::slice::from_ref(&cold),
                ColdTombstoneKeep::Rewritten {
                    delete_files: std::slice::from_ref(&rewritten),
                    insert_records_above: 12,
                },
                None,
            )
            .await
            .expect("commit replacing the delete files with rewritten ones");
        let kept: Vec<(String, i64, Option<i64>)> = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("list delete files")
            .into_iter()
            .map(|f| (f.path, f.sequence_number, f.reinsert_sequence))
            .collect();
        assert_eq!(
            kept,
            vec![("/tmp/cold_retain_rewritten.arrow".to_string(), 11, Some(11))],
            "only the rewritten delete file remains, with its sequence and reinsert sequence"
        );
        assert!(
            catalog
                .get_insert_records(&table_id)
                .await
                .expect("list insert records")
                .is_empty(),
            "the insert record at the rewritten commit's cutoff is cleared"
        );

        catalog
            .commit_overwrite_to_cold(
                &table_id,
                &catalog
                    .get_table("cold_retain_tbl")
                    .await
                    .expect("read the table")
                    .current_snapshot_id,
                &uuid::Uuid::now_v7().to_string(),
                std::slice::from_ref(&cold),
                ColdTombstoneKeep::Nothing,
                None,
            )
            .await
            .expect("commit clearing every tombstone");
        assert!(
            catalog
                .get_table_delete_files(&table_id)
                .await
                .expect("list delete files")
                .is_empty(),
            "no cutoff clears every delete file"
        );
        assert!(
            catalog
                .get_insert_records(&table_id)
                .await
                .expect("list insert records")
                .is_empty(),
            "no cutoff clears every insert record"
        );

        drop(catalog);
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// A datalake merge's swap replaces its inputs with its output only while
    /// every input is still registered; once one is gone it changes nothing.
    #[tokio::test]
    async fn swap_cold_tier_files_is_conditional_on_every_input() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_cold_swap_{}.db", uuid::Uuid::now_v7());
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));
        catalog.init().await.expect("Failed to initialize catalog");
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "cold_swap_tbl".to_string(),
                schema,
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");
        let cold = |url: &str, max_sequence: i64| ColdTierFile {
            table_id: table_id.clone(),
            file_url: url.to_string(),
            row_count: 10,
            file_size_bytes: 100,
            min_sequence: 0,
            max_sequence,
            statistics_blob: Vec::new(),
            pk_bloom: None,
        };
        let urls = |catalog: Arc<CayenneCatalog>, table_id: String| async move {
            let mut urls: Vec<String> = catalog
                .list_cold_tier_files(&table_id)
                .await
                .expect("list cold files")
                .into_iter()
                .map(|f| f.file_url)
                .collect();
            urls.sort();
            urls
        };
        catalog
            .commit_overwrite_to_cold(
                &table_id,
                &catalog
                    .get_table("cold_swap_tbl")
                    .await
                    .expect("read the table")
                    .current_snapshot_id,
                &uuid::Uuid::now_v7().to_string(),
                &[
                    cold("s3://b/a.vortex", 1),
                    cold("s3://b/b.vortex", 2),
                    cold("s3://b/c.vortex", 3),
                ],
                ColdTombstoneKeep::Nothing,
                None,
            )
            .await
            .expect("seed the manifest");

        assert!(
            catalog
                .swap_cold_tier_files(
                    &table_id,
                    &["s3://b/a.vortex".to_string(), "s3://b/b.vortex".to_string()],
                    &[cold("s3://b/m.vortex", 2)],
                )
                .await
                .expect("swap"),
            "every input is registered, so the swap applies"
        );
        assert_eq!(
            urls(Arc::clone(&catalog), table_id.clone()).await,
            vec!["s3://b/c.vortex".to_string(), "s3://b/m.vortex".to_string()]
        );

        assert!(
            !catalog
                .swap_cold_tier_files(
                    &table_id,
                    &["s3://b/a.vortex".to_string(), "s3://b/c.vortex".to_string()],
                    &[cold("s3://b/n.vortex", 3)],
                )
                .await
                .expect("swap"),
            "an input is already gone, so the swap declines"
        );
        assert_eq!(
            urls(Arc::clone(&catalog), table_id.clone()).await,
            vec!["s3://b/c.vortex".to_string(), "s3://b/m.vortex".to_string()],
            "a declined swap changes nothing"
        );

        drop(catalog);
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// A decimal scale change must drop every persisted statistics blob in the
    /// same step as the schema update: table aggregate, snapshot-file cache,
    /// and cold-tier manifests. Vortex stores unscaled integers and decodes
    /// them with the current schema's scale, so a leftover blob from scale 2
    /// would prune 123.45 as 1.2345 after widening to scale 4.
    #[tokio::test]
    async fn decimal_scale_change_drops_table_snapshot_and_cold_statistics() {
        use crate::metadata::SchemaEvolutionMode;

        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_decimal_scale_stats_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("create catalog"));
        catalog.init().await.expect("init catalog");

        let scale2 = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("amount", arrow_schema::DataType::Decimal128(10, 2), true),
        ]));
        let scale4 = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("amount", arrow_schema::DataType::Decimal128(14, 4), true),
        ]));
        let options = |schema: arrow_schema::SchemaRef| CreateTableOptions {
            table_name: "decimal_scale_stats".to_string(),
            schema,
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig {
                schema_evolution: SchemaEvolutionMode::Widen,
                ..crate::metadata::VortexConfig::default()
            },
        };

        let table_id = catalog
            .create_table(options(Arc::clone(&scale2)))
            .await
            .expect("create table");

        let cold = ColdTierFile {
            table_id: table_id.clone(),
            file_url: "s3://bucket/t/data/p1/c.vortex".to_string(),
            row_count: 10,
            file_size_bytes: 100,
            min_sequence: 0,
            max_sequence: 1,
            statistics_blob: vec![7, 8, 9],
            pk_bloom: None,
        };
        catalog
            .commit_overwrite_to_cold(
                &table_id,
                &catalog
                    .get_table("decimal_scale_stats")
                    .await
                    .expect("read the table")
                    .current_snapshot_id,
                &uuid::Uuid::now_v7().to_string(),
                std::slice::from_ref(&cold),
                ColdTombstoneKeep::Nothing,
                None,
            )
            .await
            .expect("seed a cold file whose statistics blob is the scale-2 bound");

        // Overwrite clears table/snapshot stats, so seed them after the cold row.
        catalog
            .upsert_table_statistics(&TableStatistics {
                table_id: table_id.clone(),
                statistics_blob: vec![1, 2, 3],
                num_rows: 10,
                ndv_sketches: None,
                sketched_files: Vec::new(),
                num_rows_exact: true,
            })
            .await
            .expect("seed table stats");
        let snapshot_id = uuid::Uuid::now_v7().to_string();
        catalog
            .upsert_snapshot_file_statistics(&SnapshotFileStatistics {
                table_id: table_id.clone(),
                snapshot_id: snapshot_id.clone(),
                file_path: "f.vortex".to_string(),
                file_size_bytes: 100,
                num_rows: 10,
                statistics_blob: vec![4, 5, 6],
            })
            .await
            .expect("seed snapshot file stats");

        catalog
            .create_table(options(scale4))
            .await
            .expect("re-create with a wider decimal scale");

        assert!(
            catalog
                .get_table_statistics(&table_id)
                .await
                .expect("read table stats")
                .is_none(),
            "table aggregate stats must be dropped so they cannot decode at the new scale"
        );
        assert!(
            catalog
                .get_snapshot_file_statistics(&table_id, &snapshot_id, "f.vortex")
                .await
                .expect("read snapshot file stats")
                .is_none(),
            "snapshot-file stats must be dropped so listing-time pruning cannot use the old scale"
        );
        let cold_files = catalog
            .list_cold_tier_files(&table_id)
            .await
            .expect("list cold files");
        assert_eq!(cold_files.len(), 1, "the cold file itself must survive");
        assert!(
            cold_files[0].statistics_blob.is_empty(),
            "cold-tier statistics_blob must be cleared, got {} bytes",
            cold_files[0].statistics_blob.len()
        );

        drop(catalog);
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_concurrent_table_creation() {
        // Create a unique test database to avoid conflicts with other tests
        let test_db = format!("sqlite://./.test_concurrent_{}.db", uuid::Uuid::now_v7());
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));

        // Initialize the catalog
        catalog.init().await.expect("Failed to initialize catalog");

        // Create test schema
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, true),
        ]));

        let table_name = "test_concurrent_table";
        let (_table_root, base_path) = test_table_root();

        // Spawn multiple tasks that all try to create the same table concurrently
        let mut handles = vec![];
        for _ in 0..10 {
            let catalog_clone = Arc::clone(&catalog);
            let schema_clone = Arc::clone(&schema);
            let table_name = table_name.to_string();
            let base_path = base_path.clone();

            let handle = tokio::spawn(async move {
                let options = CreateTableOptions {
                    table_name: table_name.clone(),
                    schema: schema_clone,
                    primary_key: vec![],
                    on_conflict: None,
                    base_path,
                    partition_column: None,
                    vortex_config: crate::metadata::VortexConfig::default(),
                };

                catalog_clone.create_table(options).await
            });

            handles.push(handle);
        }

        // Wait for all tasks to complete
        let results: Vec<_> = futures::future::join_all(handles).await;

        // All tasks should succeed (either creating or finding the table)
        let mut table_ids = vec![];
        for result in results {
            let table_id = result.expect("Task panicked").expect("create_table failed");
            table_ids.push(table_id);
        }

        // All tasks should have gotten the same table_id
        assert!(
            table_ids.windows(2).all(|w| w[0] == w[1]),
            "All concurrent create_table calls should return the same table_id"
        );

        // Verify the table exists and can be queried
        let table_metadata = catalog
            .get_table(table_name)
            .await
            .expect("Failed to get table metadata");

        assert_eq!(table_metadata.table_name, table_name);
        assert_eq!(table_metadata.table_id, table_ids[0]);

        // Cleanup test database
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_concurrent_partition_creation() {
        // Create a unique test database to avoid conflicts with other tests
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_concurrent_partition_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));

        // Initialize the catalog
        catalog.init().await.expect("Failed to initialize catalog");

        // Create a test table first
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("date", arrow_schema::DataType::Utf8, true),
        ]));

        let table_options = CreateTableOptions {
            table_name: "test_table".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: Some("date".to_string()),
            vortex_config: crate::metadata::VortexConfig::default(),
        };

        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        // Spawn multiple tasks that all try to create the same partition concurrently
        let mut handles = vec![];
        for _ in 0..10 {
            let catalog_clone = Arc::clone(&catalog);
            let table_id = table_id.clone();

            let handle = tokio::spawn(async move {
                let partition = PartitionMetadata {
                    partition_id: String::new(), // Will be assigned by catalog
                    table_id,
                    partition_columns: vec!["date".to_string()],
                    partition_values: vec!["2024-01-01".to_string()],
                    path: "/tmp/cayenne_test_partition/partition_20240101".to_string(),
                    path_is_relative: false,
                    record_count: 100,
                    file_size_bytes: 1024,
                };

                catalog_clone.add_partition(partition).await
            });

            handles.push(handle);
        }

        // Wait for all tasks to complete
        let results: Vec<_> = futures::future::join_all(handles).await;

        // All tasks should succeed (either creating or finding the partition)
        let mut partition_ids = vec![];
        for result in results {
            let partition_id = result
                .expect("Task panicked")
                .expect("add_partition failed");
            partition_ids.push(partition_id);
        }

        // All tasks should have gotten the same partition_id
        assert!(
            partition_ids.windows(2).all(|w| w[0] == w[1]),
            "All concurrent add_partition calls should return the same partition_id"
        );

        // Verify the partition exists and can be queried
        let partitions = catalog
            .get_partitions(&table_id)
            .await
            .expect("Failed to get partitions");

        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].partition_id, partition_ids[0]);
        assert_eq!(partitions[0].partition_values, vec!["2024-01-01"]);

        // Cleanup test database
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_concurrent_delete_file_creation() {
        // Create a unique test database to avoid conflicts with other tests
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_concurrent_delete_file_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));

        // Initialize the catalog
        catalog.init().await.expect("Failed to initialize catalog");

        // Create a table via the catalog API to get a valid table_id
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_table".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        // Spawn multiple tasks that all try to create delete files concurrently
        let mut handles = vec![];
        for i in 0..10 {
            let catalog_clone = Arc::clone(&catalog);
            let table_id = table_id.clone();

            let handle = tokio::spawn(async move {
                let delete_file = DeleteFile {
                    delete_file_id: String::new(), // Will be assigned by catalog
                    table_id,
                    source_data_file_path: None,
                    path: format!("/tmp/delete_file_{i}.parquet"),
                    path_is_relative: false,
                    format: "parquet".to_string(),
                    delete_count: 10,
                    file_size_bytes: 512,
                    deletion_type: DeletionType::default(),
                    sequence_number: 1, // Test sequence number
                    reinsert_sequence: None,
                    inline: None,
                };

                catalog_clone.add_delete_file(delete_file).await
            });

            handles.push(handle);
        }

        // Wait for all tasks to complete
        let results: Vec<_> = futures::future::join_all(handles).await;

        // All tasks should succeed with unique delete_file_ids
        let mut delete_file_ids = vec![];
        for result in results {
            let delete_file_id = result
                .expect("Task panicked")
                .expect("add_delete_file failed");
            delete_file_ids.push(delete_file_id);
        }

        // All delete_file_ids should be unique (unlike tables/partitions which are idempotent)
        let unique_ids: std::collections::HashSet<_> = delete_file_ids.iter().collect();
        assert_eq!(
            unique_ids.len(),
            delete_file_ids.len(),
            "All concurrent add_delete_file calls should return unique delete_file_ids"
        );

        // Verify all delete files were created
        let delete_files = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");

        assert_eq!(delete_files.len(), 10);

        // Cleanup test database
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_concurrent_delete_file_creation_is_idempotent_for_same_path() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_concurrent_delete_file_same_path_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));

        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_table_same_path".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        let mut handles = vec![];
        for _ in 0..10 {
            let catalog_clone = Arc::clone(&catalog);
            let table_id = table_id.clone();

            let handle = tokio::spawn(async move {
                let delete_file = DeleteFile {
                    delete_file_id: String::new(),
                    table_id,
                    source_data_file_path: None,
                    path: "/tmp/delete_file_same_path.parquet".to_string(),
                    path_is_relative: false,
                    format: "parquet".to_string(),
                    delete_count: 10,
                    file_size_bytes: 512,
                    deletion_type: DeletionType::default(),
                    sequence_number: 1,
                    reinsert_sequence: None,
                    inline: None,
                };

                catalog_clone.add_delete_file(delete_file).await
            });

            handles.push(handle);
        }

        let results: Vec<_> = futures::future::join_all(handles).await;

        let mut delete_file_ids = vec![];
        for result in results {
            let delete_file_id = result
                .expect("Task panicked")
                .expect("add_delete_file failed");
            delete_file_ids.push(delete_file_id);
        }

        let unique_ids: std::collections::HashSet<_> = delete_file_ids.iter().collect();
        assert_eq!(
            unique_ids.len(),
            1,
            "All concurrent add_delete_file calls for the same path should return the same delete_file_id"
        );

        let delete_files = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");

        assert_eq!(delete_files.len(), 1);
        assert_eq!(delete_files[0].path, "/tmp/delete_file_same_path.parquet");

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_same_delete_file_path_rejects_conflicting_metadata() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_conflicting_delete_file_same_path_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));

        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_table_conflicting_same_path".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: Some("/tmp/source.parquet".to_string()),
            path: "/tmp/delete_file_same_path_conflict.parquet".to_string(),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 10,
            file_size_bytes: 512,
            deletion_type: DeletionType::default(),
            sequence_number: 1,
            reinsert_sequence: Some(7),
            inline: None,
        };

        let first_id = catalog
            .add_delete_file(delete_file.clone())
            .await
            .expect("initial add_delete_file should succeed");

        let mut conflicting_delete_file = delete_file.clone();
        conflicting_delete_file.file_size_bytes = 1024;

        let err = catalog
            .add_delete_file(conflicting_delete_file)
            .await
            .expect_err("conflicting same-path metadata should be rejected");

        match err {
            CatalogError::FailedToAddDeleteFile { source } => match *source {
                CatalogError::ConstraintViolation { message } => {
                    assert!(
                        message.contains("file_size_bytes"),
                        "expected file_size_bytes mismatch in error, got: {message}"
                    );
                }
                other => panic!("expected nested ConstraintViolation, got: {other}"),
            },
            other => panic!("expected FailedToAddDeleteFile, got: {other}"),
        }

        let mut conflicting_reinsert_delete_file = delete_file.clone();
        conflicting_reinsert_delete_file.reinsert_sequence = Some(8);

        let err = catalog
            .add_delete_file(conflicting_reinsert_delete_file)
            .await
            .expect_err("conflicting same-path reinsert_sequence should be rejected");

        match err {
            CatalogError::FailedToAddDeleteFile { source } => match *source {
                CatalogError::ConstraintViolation { message } => {
                    assert!(
                        message.contains("reinsert_sequence"),
                        "expected reinsert_sequence mismatch in error, got: {message}"
                    );
                }
                other => panic!("expected nested ConstraintViolation, got: {other}"),
            },
            other => panic!("expected FailedToAddDeleteFile, got: {other}"),
        }

        let delete_files = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");

        assert_eq!(delete_files.len(), 1);
        assert_eq!(delete_files[0].delete_file_id, first_id);
        assert_eq!(delete_files[0].file_size_bytes, 512);
        assert_eq!(delete_files[0].reinsert_sequence, Some(7));

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_rejects_reinsert_keys_without_delete_files() {
        let test_db = format!(
            "sqlite://./.test_on_conflict_reinsert_without_delete_files_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");

        let err = catalog
            .commit_on_conflict_deletions(Vec::new(), "table_id", vec![vec![1_u8]], 2, None)
            .await
            .expect_err("reinsert keys without delete files should be rejected");

        match err {
            CatalogError::InvalidOperationNoSource { message } => {
                assert!(
                    message.contains("without delete files"),
                    "expected missing delete files in error, got: {message}"
                );
            }
            other => panic!("expected InvalidOperationNoSource, got: {other}"),
        }

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_with_tombstone_rejects_reinsert_without_delete_files() {
        let test_db = format!(
            "sqlite://./.test_on_conflict_tombstone_reinsert_without_delete_files_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");

        let err = catalog
            .commit_on_conflict_deletions_with_tombstone(
                Vec::new(),
                "table_id",
                vec![vec![1_u8]],
                2,
                None,
                None,
                &[],
            )
            .await
            .expect_err("reinsert keys without delete files should be rejected");

        match err {
            CatalogError::InvalidOperationNoSource { message } => {
                assert!(
                    message.contains("without delete files"),
                    "expected missing delete files in error, got: {message}"
                );
            }
            other => panic!("expected InvalidOperationNoSource, got: {other}"),
        }

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_rejects_reinsert_without_key_based_delete_file() {
        let test_db = format!(
            "sqlite://./.test_on_conflict_reinsert_without_key_file_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");

        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: "table_id".to_string(),
            source_data_file_path: Some("/tmp/source.parquet".to_string()),
            path: "/tmp/position_only_delete.parquet".to_string(),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 1,
            file_size_bytes: 128,
            deletion_type: DeletionType::PositionBased,
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };

        let err = catalog
            .commit_on_conflict_deletions(vec![delete_file], "table_id", vec![vec![1_u8]], 2, None)
            .await
            .expect_err("reinsert keys without key-based delete files should be rejected");

        match err {
            CatalogError::InvalidOperationNoSource { message } => {
                assert!(
                    message.contains("without a key-based delete file"),
                    "expected missing key-based delete file in error, got: {message}"
                );
            }
            other => panic!("expected InvalidOperationNoSource, got: {other}"),
        }

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_with_tombstone_rejects_reinsert_without_key_based_delete_file()
    {
        let test_db = format!(
            "sqlite://./.test_on_conflict_tombstone_reinsert_without_key_file_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");

        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: "table_id".to_string(),
            source_data_file_path: Some("/tmp/source.parquet".to_string()),
            path: "/tmp/position_only_tombstone_delete.parquet".to_string(),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 1,
            file_size_bytes: 128,
            deletion_type: DeletionType::PositionBased,
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };

        let err = catalog
            .commit_on_conflict_deletions_with_tombstone(
                vec![delete_file],
                "table_id",
                vec![vec![1_u8]],
                2,
                None,
                None,
                &[],
            )
            .await
            .expect_err("reinsert keys without key-based delete files should be rejected");

        match err {
            CatalogError::InvalidOperationNoSource { message } => {
                assert!(
                    message.contains("without a key-based delete file"),
                    "expected missing key-based delete file in error, got: {message}"
                );
            }
            other => panic!("expected InvalidOperationNoSource, got: {other}"),
        }

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_is_idempotent_for_same_delete_file() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_on_conflict_delete_file_idempotent_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");

        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_table_on_conflict_same_path".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: "/tmp/on_conflict_delete_file_same_path.parquet".to_string(),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 10,
            file_size_bytes: 512,
            deletion_type: DeletionType::KeyBased,
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };

        catalog
            .commit_on_conflict_deletions(
                vec![delete_file.clone()],
                &table_id,
                vec![vec![1_u8]],
                2,
                None,
            )
            .await
            .expect("initial on-conflict deletion commit should succeed");
        catalog
            .commit_on_conflict_deletions(vec![delete_file], &table_id, vec![vec![1_u8]], 2, None)
            .await
            .expect("replayed on-conflict deletion commit should be idempotent");

        let delete_files = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");
        assert_eq!(delete_files.len(), 1);
        assert_eq!(delete_files[0].file_size_bytes, 512);
        // Metadata-only publish: the re-insert (insert_sequence = 2) is carried by
        // the delete file's `reinsert_sequence` column, NOT a per-key insert_record.
        // The replayed commit re-stamps the SAME value, so the ON CONFLICT equality
        // (which now includes `reinsert_sequence`) keeps the row idempotent.
        assert_eq!(delete_files[0].reinsert_sequence, Some(2));

        let insert_records = catalog
            .get_insert_records(&table_id)
            .await
            .expect("Failed to get insert records");
        assert!(
            insert_records.is_empty(),
            "metadata-only publish writes the re-insert via reinsert_sequence, no per-key insert_record"
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_rejects_conflicting_delete_file_metadata() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_on_conflict_delete_file_conflict_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");

        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_table_on_conflict_conflict".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: "/tmp/on_conflict_delete_file_conflict.parquet".to_string(),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 10,
            file_size_bytes: 512,
            deletion_type: DeletionType::KeyBased,
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };

        catalog
            .commit_on_conflict_deletions(
                vec![delete_file.clone()],
                &table_id,
                vec![vec![1_u8]],
                2,
                None,
            )
            .await
            .expect("initial on-conflict deletion commit should succeed");

        let mut conflicting_delete_file = delete_file;
        conflicting_delete_file.file_size_bytes = 1024;

        let err = catalog
            .commit_on_conflict_deletions(
                vec![conflicting_delete_file],
                &table_id,
                vec![vec![2_u8]],
                3,
                None,
            )
            .await
            .expect_err("conflicting delete-file metadata should be rejected");

        match err {
            CatalogError::InvalidOperation { message, source } => {
                assert!(
                    message.contains("Delete-file metadata conflicts"),
                    "expected descriptive on-conflict conflict message, got: {message}"
                );
                match source.downcast_ref::<CatalogError>() {
                    Some(CatalogError::ConstraintViolation { message }) => {
                        assert!(
                            message.contains("file_size_bytes"),
                            "expected file_size_bytes mismatch in error, got: {message}"
                        );
                    }
                    Some(other) => panic!("expected nested ConstraintViolation, got: {other}"),
                    None => panic!("expected nested CatalogError, got: {source}"),
                }
            }
            other => panic!("expected InvalidOperation, got: {other}"),
        }

        let delete_files = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");
        assert_eq!(delete_files.len(), 1);
        assert_eq!(delete_files[0].file_size_bytes, 512);
        // Metadata-only publish: the surviving (first) commit's re-insert rides on
        // `reinsert_sequence`; the rejected conflicting commit rolled its whole
        // transaction back, so the original value (insert_sequence = 2) stands and
        // no per-key insert_record exists for either key.
        assert_eq!(delete_files[0].reinsert_sequence, Some(2));

        let insert_records = catalog
            .get_insert_records(&table_id)
            .await
            .expect("Failed to get insert records");
        assert!(
            insert_records.is_empty(),
            "metadata-only publish writes no per-key insert_record; the re-insert is on reinsert_sequence"
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_batches_multiple_delete_files() {
        // Exercises the batched multi-VALUES INSERT path: multiple distinct
        // delete files committed in a single transaction must all be visible
        // afterward and produce a single row per (table_id, path).
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_on_conflict_delete_file_batched_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");

        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_table_on_conflict_batched".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        let make_delete_file = |idx: usize| DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: format!("/tmp/on_conflict_delete_file_batched_{idx}.parquet"),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 10,
            file_size_bytes: 512,
            deletion_type: DeletionType::KeyBased,
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };

        let delete_files: Vec<DeleteFile> = (0..5).map(make_delete_file).collect();
        let insert_pks: Vec<Vec<u8>> = (0..5_u8).map(|i| vec![i]).collect();

        catalog
            .commit_on_conflict_deletions(delete_files.clone(), &table_id, insert_pks, 2, None)
            .await
            .expect("batched on-conflict deletion commit should succeed");

        let stored = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");
        assert_eq!(stored.len(), 5);
        let stored_paths: std::collections::HashSet<&str> =
            stored.iter().map(|d| d.path.as_str()).collect();
        for expected in &delete_files {
            assert!(
                stored_paths.contains(expected.path.as_str()),
                "missing delete file path: {}",
                expected.path
            );
        }

        // Replay should be idempotent across the whole batch.
        catalog
            .commit_on_conflict_deletions(delete_files, &table_id, vec![vec![0_u8]], 2, None)
            .await
            .expect("replayed batched on-conflict deletion commit should be idempotent");
        let stored = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files after replay");
        assert_eq!(stored.len(), 5);

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_with_tombstone_folds_one_txn() {
        // The cycle-3 Stage-A fold: delete files + insert records + the
        // protected-snapshot sequence + the Option-D inline tombstone must all be
        // committed by a single call, and the tombstone must land
        // `published = false` (inert) with the returned id.
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_on_conflict_with_tombstone_fold_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_table_with_tombstone_fold".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: "/tmp/on_conflict_with_tombstone_fold.parquet".to_string(),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 4,
            file_size_bytes: 256,
            deletion_type: DeletionType::KeyBased,
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };
        let snapshot_id = uuid::Uuid::now_v7().to_string();
        let tombstone = InlinedDelete {
            inlined_id: String::new(),
            table_id: table_id.clone(),
            delete_ipc: vec![7_u8, 8, 9],
            delete_count: 2,
            sequence_number: 1,
            created_at: String::new(),
            published: false,
        };

        let returned_id = catalog
            .commit_on_conflict_deletions_with_tombstone(
                vec![delete_file],
                &table_id,
                vec![vec![0_u8]],
                2,
                Some(SnapshotSequenceCommit {
                    snapshot_id: snapshot_id.clone(),
                    sequence_number: 3,
                }),
                Some(tombstone),
                &[],
            )
            .await
            .expect("folded on-conflict commit should succeed")
            .expect("a tombstone was supplied, so an inlined_id must be returned");

        // Deletion metadata landed.
        let stored = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("get delete files");
        assert_eq!(
            stored.len(),
            1,
            "delete file should be committed by the fold"
        );

        // Protected-snapshot sequence landed in the SAME call.
        let seq = catalog
            .get_snapshot_sequence(&table_id, &snapshot_id)
            .await
            .expect("get snapshot sequence");
        assert_eq!(
            seq,
            Some(3),
            "snapshot sequence should be committed by the fold"
        );

        // The tombstone landed `published = false` (inert): visible to the
        // unfiltered read, hidden from the published-only hot read path.
        let all = catalog
            .get_inlined_deletes(&table_id)
            .await
            .expect("get inlined deletes");
        assert_eq!(all.len(), 1, "the tombstone must be persisted by the fold");
        assert_eq!(all[0].inlined_id, returned_id, "returned id must match row");
        assert!(
            !all[0].published,
            "the staged tombstone must be inert (published = false)"
        );
        let published = catalog
            .get_published_inlined_deletes(&table_id)
            .await
            .expect("get published inlined deletes");
        assert!(
            published.is_empty(),
            "an unpublished tombstone must not appear on the published-only read path"
        );

        // The returned id is exactly the row a Stage-B flip would target.
        catalog
            .mark_inlined_delete_published(&table_id, &returned_id)
            .await
            .expect("flip should target the returned id");
        let published = catalog
            .get_published_inlined_deletes(&table_id)
            .await
            .expect("get published inlined deletes after flip");
        assert_eq!(
            published.len(),
            1,
            "after the flip the tombstone becomes visible on the published path"
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_apply_prepared_on_conflict_inline_tombstone_replay() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_prepared_inline_replay_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "test_prepared_inline_replay".to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("Failed to create table");
        let target_snapshot_id = uuid::Uuid::now_v7().to_string();
        let tombstone_id = uuid::Uuid::now_v7().to_string();
        let mut payload = crate::provider::on_conflict::PreparedOnConflictDurablePayload {
            table_id: table_id.clone(),
            delete_files: Vec::new(),
            insert_pk_bytes: Vec::new(),
            inline_tombstone: Some(InlinedDelete {
                inlined_id: tombstone_id.clone(),
                table_id: table_id.clone(),
                delete_ipc: vec![1, 2, 3],
                delete_count: 1,
                sequence_number: 4,
                created_at: String::new(),
                published: false,
            }),
            pending_durable_flips: Vec::new(),
        };

        for _ in 0..2 {
            let mut txn = catalog
                .begin_transaction()
                .await
                .expect("begin replay transaction");
            CayenneCatalog::apply_prepared_on_conflict_payload_in_txn(
                &mut *txn,
                &mut payload,
                &target_snapshot_id,
                5,
                None,
            )
            .await
            .expect("exact replay should be idempotent");
            txn.commit().await.expect("commit replay transaction");
        }
        let stored = catalog
            .get_inlined_deletes(&table_id)
            .await
            .expect("get replayed tombstone");
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].inlined_id, tombstone_id);
        assert_eq!(stored[0].delete_ipc, vec![1, 2, 3]);

        payload
            .inline_tombstone
            .as_mut()
            .expect("tombstone payload")
            .delete_ipc = vec![9, 9, 9];
        let mut txn = catalog
            .begin_transaction()
            .await
            .expect("begin conflicting replay transaction");
        CayenneCatalog::apply_prepared_on_conflict_payload_in_txn(
            &mut *txn,
            &mut payload,
            &target_snapshot_id,
            5,
            None,
        )
        .await
        .expect_err("conflicting replay must fail");
        txn.rollback()
            .await
            .expect("rollback conflicting replay transaction");
        let stored = catalog
            .get_inlined_deletes(&table_id)
            .await
            .expect("get tombstone after conflicting replay");
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].delete_ipc, vec![1, 2, 3]);

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_combined_delete_and_inline_rewrite_rolls_back_on_missing_inline_row() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_combined_delete_rewrite_rollback_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "test_combined_delete_rewrite_rollback".to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("Failed to create table");
        let existing_inline_id = catalog
            .add_inlined_data(InlinedData {
                inlined_id: String::new(),
                table_id: table_id.clone(),
                partition_key: None,
                data_ipc: vec![1, 2, 3],
                encoding: crate::inline_payload::Encoding::ArrowIpc,
                record_count: 1,
                sequence_number: 1,
                created_at: String::new(),
            })
            .await
            .expect("seed inline row");
        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: "/tmp/combined_delete_rewrite_rollback.arrow".to_string(),
            path_is_relative: false,
            format: "arrow".to_string(),
            delete_count: 1,
            file_size_bytes: 64,
            deletion_type: DeletionType::KeyBased,
            sequence_number: 2,
            reinsert_sequence: None,
            inline: None,
        };
        catalog
            .commit_delete_files_with_inlined_rewrite(
                vec![delete_file],
                &table_id,
                vec![InlinedData {
                    inlined_id: uuid::Uuid::now_v7().to_string(),
                    table_id: table_id.clone(),
                    partition_key: None,
                    data_ipc: vec![9, 9, 9],
                    encoding: crate::inline_payload::Encoding::ArrowIpc,
                    record_count: 1,
                    sequence_number: 1,
                    created_at: String::new(),
                }],
                Vec::new(),
                Vec::new(),
                crate::catalog::RemovedDataFiles::default(),
            )
            .await
            .expect_err("missing inline rewrite target must abort the transaction");
        assert!(
            catalog
                .get_table_delete_files(&table_id)
                .await
                .expect("get delete files after rollback")
                .is_empty(),
            "delete-file metadata must roll back with the failed inline rewrite"
        );
        let stored_inline = catalog
            .get_inlined_data(&table_id)
            .await
            .expect("get inline rows after rollback");
        assert_eq!(stored_inline.len(), 1);
        assert_eq!(stored_inline[0].inlined_id, existing_inline_id);
        assert_eq!(stored_inline[0].data_ipc, vec![1, 2, 3]);

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_with_tombstone_batches_deferred_flips() {
        // cycle-8 TASK D4: a batch carrying several deferred `published = 1` flips
        // must publish ALL of them in the one folded txn — the batched
        // `… inlined_id IN (…)` UPDATE is exactly equivalent to the prior per-row
        // loop. Stage several inert tombstones, then ride their ids as
        // `pending_durable_flips` on a later commit and assert every one flips.
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_on_conflict_tombstone_flip_batch_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "test_table_flip_batch".to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("Failed to create table");

        // Stage 5 inert (published = false) tombstones, capturing their ids.
        let mut staged_ids = Vec::new();
        for i in 0..5_i64 {
            let id = catalog
                .commit_on_conflict_deletions_with_tombstone(
                    vec![],
                    &table_id,
                    vec![],
                    0,
                    None,
                    Some(InlinedDelete {
                        inlined_id: String::new(),
                        table_id: table_id.clone(),
                        delete_ipc: vec![u8::try_from(i).unwrap_or(0)],
                        delete_count: 1,
                        sequence_number: i + 1,
                        created_at: String::new(),
                        published: false,
                    }),
                    &[],
                )
                .await
                .expect("stage inert tombstone")
                .expect("tombstone id");
            staged_ids.push(id);
        }

        // None are published yet.
        assert!(
            catalog
                .get_published_inlined_deletes(&table_id)
                .await
                .expect("get published")
                .is_empty(),
            "freshly-staged tombstones must be inert"
        );

        // Commit a batch that carries ALL 5 ids as deferred flips (no other work).
        let ret = catalog
            .commit_on_conflict_deletions_with_tombstone(
                vec![],
                &table_id,
                vec![],
                0,
                None,
                None,
                &staged_ids,
            )
            .await
            .expect("flip-only commit should succeed");
        assert!(ret.is_none(), "no tombstone supplied ⇒ no returned id");

        // Every staged tombstone is now published — the batched IN-list UPDATE
        // flipped them all in the one folded transaction.
        let published = catalog
            .get_published_inlined_deletes(&table_id)
            .await
            .expect("get published after batched flips");
        assert_eq!(
            published.len(),
            5,
            "all deferred flips must be applied by the batched UPDATE"
        );
        let mut published_ids: Vec<String> = published.into_iter().map(|d| d.inlined_id).collect();
        published_ids.sort();
        let mut expected = staged_ids.clone();
        expected.sort();
        assert_eq!(
            published_ids, expected,
            "exactly the staged ids must be flipped (no more, no fewer)"
        );

        // Idempotent: re-flipping the same ids is a harmless no-op (set-to-1).
        catalog
            .commit_on_conflict_deletions_with_tombstone(
                vec![],
                &table_id,
                vec![],
                0,
                None,
                None,
                &staged_ids,
            )
            .await
            .expect("re-flip should be an idempotent no-op");
        assert_eq!(
            catalog
                .get_published_inlined_deletes(&table_id)
                .await
                .expect("get published after re-flip")
                .len(),
            5,
            "re-applying the flips must not change the published set"
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_with_tombstone_none_returns_none() {
        // With no tombstone, the fold behaves exactly like
        // `commit_on_conflict_deletions` and returns `Ok(None)`.
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_on_conflict_with_tombstone_none_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_table_with_tombstone_none".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: "/tmp/on_conflict_with_tombstone_none.parquet".to_string(),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 1,
            file_size_bytes: 128,
            deletion_type: DeletionType::KeyBased,
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };

        let returned = catalog
            .commit_on_conflict_deletions_with_tombstone(
                vec![delete_file],
                &table_id,
                vec![vec![0_u8]],
                2,
                None,
                None,
                &[],
            )
            .await
            .expect("folded commit without a tombstone should succeed");
        assert!(
            returned.is_none(),
            "no tombstone supplied => no inlined_id returned"
        );
        let stored = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("get delete files");
        assert_eq!(stored.len(), 1, "delete file should still be committed");
        let all = catalog
            .get_inlined_deletes(&table_id)
            .await
            .expect("get inlined deletes");
        assert!(all.is_empty(), "no tombstone should have been written");

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_concurrent_sequence_reservations_do_not_overlap() {
        const TASK_COUNT: usize = 16;
        const BLOCK_SIZE: u32 = 2;

        let (_table_root, base_path) = test_table_root();

        let test_db = format!(
            "sqlite://./.test_sequence_reservation_concurrency_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("Failed to create catalog"));

        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_options = CreateTableOptions {
            table_name: "test_sequence_reservation_concurrency".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(table_options)
            .await
            .expect("Failed to create table");

        let mut tasks = Vec::with_capacity(TASK_COUNT);
        for _ in 0..TASK_COUNT {
            let catalog = Arc::clone(&catalog);
            let table_id = table_id.clone();
            tasks.push(tokio::spawn(async move {
                catalog
                    .reserve_sequence_numbers(&table_id, BLOCK_SIZE)
                    .await
                    .expect("sequence reservation should succeed")
            }));
        }

        let block_size_usize = usize::try_from(BLOCK_SIZE).expect("BLOCK_SIZE fits in usize");
        let mut reserved_sequences = Vec::with_capacity(TASK_COUNT * block_size_usize);
        for task in tasks {
            let block_start = task.await.expect("reservation task should join");
            for offset in 0..BLOCK_SIZE {
                reserved_sequences.push(block_start + i64::from(offset));
            }
        }

        reserved_sequences.sort_unstable();
        assert_eq!(reserved_sequences.first().copied(), Some(1));
        assert_eq!(
            reserved_sequences.last().copied(),
            Some(
                i64::try_from(TASK_COUNT).expect("TASK_COUNT fits in i64") * i64::from(BLOCK_SIZE)
            )
        );
        for (expected, actual) in (1_i64..).zip(&reserved_sequences) {
            assert_eq!(*actual, expected);
        }

        let final_sequence = catalog
            .get_sequence_number(&table_id)
            .await
            .expect("Failed to get final sequence number");
        assert_eq!(
            final_sequence,
            i64::try_from(TASK_COUNT).expect("TASK_COUNT fits in i64") * i64::from(BLOCK_SIZE)
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_reserve_sequence_numbers_missing_table_errors() {
        let test_db = format!(
            "sqlite://./.test_sequence_reservation_missing_table_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");

        catalog.init().await.expect("Failed to initialize catalog");

        let err = catalog
            .reserve_sequence_numbers("missing_table", 2)
            .await
            .expect_err("missing table sequence reservation should fail");

        match err {
            CatalogError::InvalidOperationNoSource { message } => assert!(
                message.contains("table row does not exist"),
                "expected missing-table error, got: {message}"
            ),
            other => panic!("expected InvalidOperationNoSource, got: {other}"),
        }

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Test that shutdown properly flushes WAL and data persists across catalog restarts.
    #[tokio::test]
    async fn test_shutdown_wal_checkpoint_and_reload() {
        // Create a unique test database
        let test_db = format!(
            "sqlite://./.test_shutdown_reload_{}.db",
            uuid::Uuid::now_v7()
        );
        let db_path = test_db.strip_prefix("sqlite://").expect("test db path");

        // Create test schema
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, true),
        ]));

        let table_name = "test_shutdown_table";
        let (_table_root, base_path) = test_table_root();

        // Phase 1: Create catalog, add data, shutdown
        let table_id;
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
            catalog.init().await.expect("Failed to initialize catalog");

            // Create a table
            let options = CreateTableOptions {
                table_name: table_name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: Some("name".to_string()),
                vortex_config: crate::metadata::VortexConfig::default(),
            };

            table_id = catalog
                .create_table(options)
                .await
                .expect("Failed to create table");

            // Add a partition
            let partition = PartitionMetadata {
                partition_id: String::new(),
                table_id: table_id.clone(),
                partition_columns: vec!["name".to_string()],
                partition_values: vec!["test_value".to_string()],
                path: format!("{base_path}/partition_test"),
                path_is_relative: false,
                record_count: 100,
                file_size_bytes: 2048,
            };
            catalog
                .add_partition(partition)
                .await
                .expect("Failed to add partition");

            // Add a delete file
            let delete_file = DeleteFile {
                delete_file_id: String::new(),
                table_id: table_id.clone(),
                source_data_file_path: None,
                path: format!("{base_path}/delete_file.parquet"),
                path_is_relative: false,
                format: "parquet".to_string(),
                delete_count: 5,
                file_size_bytes: 256,
                deletion_type: DeletionType::default(),
                sequence_number: 1,
                reinsert_sequence: None,
                inline: None,
            };
            catalog
                .add_delete_file(delete_file)
                .await
                .expect("Failed to add delete file");

            // Increment sequence number
            let seq = catalog
                .increment_sequence_number(&table_id)
                .await
                .expect("Failed to increment sequence");
            assert_eq!(seq, 1);

            // Perform graceful shutdown - this checkpoints the WAL
            catalog
                .shutdown()
                .await
                .expect("Failed to shutdown catalog");

            // Catalog goes out of scope here, connection is dropped
        }

        // Phase 2: Reopen catalog and verify all data persisted correctly
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to reopen catalog");
            catalog
                .init()
                .await
                .expect("Failed to reinitialize catalog");

            // Verify table exists with correct metadata
            let table = catalog
                .get_table(table_name)
                .await
                .expect("Table should exist after restart");

            assert_eq!(table.table_id, table_id);
            assert_eq!(table.table_name, table_name);
            assert_eq!(table.primary_key, vec!["id".to_string()]);
            assert_eq!(table.partition_column, Some("name".to_string()));
            assert_eq!(table.current_sequence_number, 1);

            // Verify partition persisted
            let partitions = catalog
                .get_partitions(&table_id)
                .await
                .expect("Failed to get partitions");
            assert_eq!(partitions.len(), 1);
            assert_eq!(partitions[0].partition_values, vec!["test_value"]);
            assert_eq!(partitions[0].record_count, 100);

            // Verify delete file persisted
            let delete_files = catalog
                .get_table_delete_files(&table_id)
                .await
                .expect("Failed to get delete files");
            assert_eq!(delete_files.len(), 1);
            assert_eq!(delete_files[0].delete_count, 5);
            assert_eq!(delete_files[0].sequence_number, 1);

            // Verify sequence number persisted
            let seq = catalog
                .get_sequence_number(&table_id)
                .await
                .expect("Failed to get sequence number");
            assert_eq!(seq, 1);
        }

        // Cleanup
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Test multiple shutdown/reload cycles to ensure repeated restarts maintain integrity.
    #[tokio::test]
    async fn test_multiple_shutdown_reload_cycles() {
        let test_db = format!(
            "sqlite://./.test_multi_shutdown_{}.db",
            uuid::Uuid::now_v7()
        );
        let db_path = test_db.strip_prefix("sqlite://").expect("test db path");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        let table_name = "cycle_test_table";
        let (_table_root, base_path) = test_table_root();

        // Cycle 1: Create table
        let table_id;
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
            catalog.init().await.expect("Failed to init");

            let options = CreateTableOptions {
                table_name: table_name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            };

            table_id = catalog
                .create_table(options)
                .await
                .expect("Failed to create table");
            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Cycle 2: Add delete files
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to reopen");
            catalog.init().await.expect("Failed to init");

            for i in 0..5 {
                let delete_file = DeleteFile {
                    delete_file_id: String::new(),
                    table_id: table_id.clone(),
                    source_data_file_path: None,
                    path: format!("{base_path}/delete_{i}.parquet"),
                    path_is_relative: false,
                    format: "parquet".to_string(),
                    delete_count: i + 1,
                    file_size_bytes: 100,
                    deletion_type: DeletionType::default(),
                    sequence_number: i + 1,
                    reinsert_sequence: None,
                    inline: None,
                };
                catalog
                    .add_delete_file(delete_file)
                    .await
                    .expect("Failed to add delete file");
            }

            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Cycle 3: Verify and modify
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to reopen");
            catalog.init().await.expect("Failed to init");

            let delete_files = catalog
                .get_table_delete_files(&table_id)
                .await
                .expect("Failed to get delete files");
            assert_eq!(delete_files.len(), 5, "All 5 delete files should persist");

            // Increment sequence number multiple times
            for _ in 0..3 {
                catalog
                    .increment_sequence_number(&table_id)
                    .await
                    .expect("Failed to increment");
            }

            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Cycle 4: Final verification
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to reopen");
            catalog.init().await.expect("Failed to init");

            let table = catalog
                .get_table(table_name)
                .await
                .expect("Table should exist");
            assert_eq!(
                table.current_sequence_number, 3,
                "Sequence number should be 3 after 3 increments"
            );

            let delete_files = catalog
                .get_table_delete_files(&table_id)
                .await
                .expect("Failed to get delete files");
            assert_eq!(delete_files.len(), 5);

            // Verify delete file sequence numbers
            let mut seq_nums: Vec<i64> = delete_files.iter().map(|f| f.sequence_number).collect();
            seq_nums.sort_unstable();
            assert_eq!(seq_nums, vec![1, 2, 3, 4, 5]);

            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Cleanup
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Test that data persists even without explicit shutdown (WAL should still be readable).
    #[tokio::test]
    async fn test_data_persists_without_explicit_shutdown() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_no_shutdown_{}.db", uuid::Uuid::now_v7());
        let db_path = test_db.strip_prefix("sqlite://").expect("test db path");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        let table_name = "no_shutdown_table";

        // Create and populate without explicit shutdown
        let table_id;
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
            catalog.init().await.expect("Failed to init");

            let options = CreateTableOptions {
                table_name: table_name.to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            };

            table_id = catalog
                .create_table(options)
                .await
                .expect("Failed to create table");

            // Add some data
            catalog
                .increment_sequence_number(&table_id)
                .await
                .expect("Failed to increment");
            catalog
                .increment_sequence_number(&table_id)
                .await
                .expect("Failed to increment");

            // NO explicit shutdown - catalog just drops
        }

        // Reopen and verify data is still accessible (SQLite WAL recovery)
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to reopen");
            catalog.init().await.expect("Failed to init");

            let table = catalog
                .get_table(table_name)
                .await
                .expect("Table should exist");
            assert_eq!(table.table_id, table_id);
            assert_eq!(table.current_sequence_number, 2, "Sequence should be 2");

            // Now do proper shutdown
            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Cleanup
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Test insert records persist across shutdown/reload.
    #[tokio::test]
    async fn test_insert_records_persist_across_restart() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_insert_records_{}.db",
            uuid::Uuid::now_v7()
        );
        let db_path = test_db.strip_prefix("sqlite://").expect("test db path");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        // Create and add insert records
        let table_id;
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
            catalog.init().await.expect("Failed to init");

            let options = CreateTableOptions {
                table_name: "insert_record_test".to_string(),
                schema,
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            };

            table_id = catalog
                .create_table(options)
                .await
                .expect("Failed to create table");

            // Add individual insert records
            catalog
                .add_insert_record(&table_id, vec![1, 2, 3, 4], 1)
                .await
                .expect("Failed to add insert record");
            catalog
                .add_insert_record(&table_id, vec![5, 6, 7, 8], 2)
                .await
                .expect("Failed to add insert record");

            // Add batch insert records
            catalog
                .add_insert_records_batch(
                    &table_id,
                    vec![vec![9, 10], vec![11, 12], vec![13, 14]],
                    3,
                )
                .await
                .expect("Failed to add batch insert records");

            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Reopen and verify
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to reopen");
            catalog.init().await.expect("Failed to init");

            let records = catalog
                .get_insert_records(&table_id)
                .await
                .expect("Failed to get insert records");

            assert_eq!(records.len(), 5, "Should have 5 insert records");

            // Verify specific records by converting to Box<[u8]> for lookup
            let key1: Box<[u8]> = vec![1u8, 2, 3, 4].into_boxed_slice();
            let key2: Box<[u8]> = vec![5u8, 6, 7, 8].into_boxed_slice();
            let key3: Box<[u8]> = vec![9u8, 10].into_boxed_slice();
            let key4: Box<[u8]> = vec![11u8, 12].into_boxed_slice();
            let key5: Box<[u8]> = vec![13u8, 14].into_boxed_slice();

            assert_eq!(records.get(&key1), Some(&1i64));
            assert_eq!(records.get(&key2), Some(&2i64));
            assert_eq!(records.get(&key3), Some(&3i64));
            assert_eq!(records.get(&key4), Some(&3i64));
            assert_eq!(records.get(&key5), Some(&3i64));

            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Cleanup
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Delete-then-reinsert visibility round-trips through the raw-UUID-bytes
    /// `table_id` BLOB encoding: an insert-record written for a re-inserted PK
    /// is read back verbatim (`pk_bytes` + `sequence_number`), a checkpoint
    /// clear (`clear_insert_records`) empties it, and a fresh re-insert lands
    /// again. This exercises the full catalog write→BLOB→read→clear cycle the
    /// deletion-visibility ordering depends on (`insert_seq` > `delete_seq` ⇒ the
    /// PK is resurrected). Uses a real `now_v7()` `table_id` from `create_table`
    /// so the 16-byte encoding path (not the non-UUID fallback) is taken.
    #[tokio::test]
    async fn test_insert_record_delete_reinsert_visibility_roundtrip_blob_key() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_insert_record_vis_{}.db",
            uuid::Uuid::now_v7()
        );
        let db_path = test_db.strip_prefix("sqlite://").expect("test db path");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        let catalog = CayenneCatalog::new(&test_db).expect("create catalog");
        catalog.init().await.expect("init");

        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "vis_roundtrip".to_string(),
                schema,
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");

        // The table_id minted by create_table is a well-formed UUID, so the
        // compact 16-byte encoding (not the fallback) is what gets stored.
        assert!(
            uuid::Uuid::parse_str(&table_id).is_ok(),
            "create_table must mint a UUID table_id"
        );

        // A PK that was deleted (at some delete_seq) is re-inserted at seq=5.
        let pk: Vec<u8> = 7_i64.to_be_bytes().to_vec();
        catalog
            .add_insert_record(&table_id, pk.clone(), 5)
            .await
            .expect("add insert record");

        // Read back: the reader returns pk_bytes + sequence_number, keyed by
        // the BLOB table_id WHERE filter.
        let records = catalog
            .get_insert_records(&table_id)
            .await
            .expect("get insert records");
        let key: Box<[u8]> = pk.clone().into_boxed_slice();
        assert_eq!(
            records.get(&key),
            Some(&5_i64),
            "the re-inserted PK's insert sequence (5) must round-trip through the BLOB key"
        );

        // Re-insert the SAME PK with a newer sequence → INSERT OR REPLACE
        // collapses to one row with the latest seq (the conflict target is
        // still (table_id, pk_bytes) with the BLOB table_id).
        catalog
            .add_insert_record(&table_id, pk.clone(), 9)
            .await
            .expect("re-add insert record");
        let records = catalog
            .get_insert_records(&table_id)
            .await
            .expect("get insert records 2");
        assert_eq!(records.len(), 1, "same PK must not duplicate");
        assert_eq!(
            records.get(&key),
            Some(&9_i64),
            "the later insert sequence must win the upsert"
        );

        // Checkpoint clear empties the insert-records for this table_id.
        catalog
            .clear_insert_records(&table_id)
            .await
            .expect("clear insert records");
        let records = catalog
            .get_insert_records(&table_id)
            .await
            .expect("get insert records after clear");
        assert!(
            records.is_empty(),
            "clear_insert_records must empty the BLOB-keyed rows"
        );

        // A fresh re-insert after the clear lands again (post-clear rebuild).
        catalog
            .add_insert_record(&table_id, pk.clone(), 12)
            .await
            .expect("add after clear");
        let records = catalog
            .get_insert_records(&table_id)
            .await
            .expect("get after re-add");
        assert_eq!(
            records.get(&key),
            Some(&12_i64),
            "re-insert after a checkpoint clear must be visible again"
        );

        catalog.shutdown().await.expect("shutdown");
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Test snapshot sequences persist across restart.
    #[tokio::test]
    async fn test_snapshot_sequences_persist_across_restart() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_snapshot_seq_{}.db", uuid::Uuid::now_v7());
        let db_path = test_db.strip_prefix("sqlite://").expect("test db path");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        let snapshot_1 = uuid::Uuid::now_v7().to_string();
        let snapshot_2 = uuid::Uuid::now_v7().to_string();
        let snapshot_3 = uuid::Uuid::now_v7().to_string();

        // Create and set snapshot sequences
        let table_id;
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
            catalog.init().await.expect("Failed to init");

            let options = CreateTableOptions {
                table_name: "snapshot_seq_test".to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            };

            table_id = catalog
                .create_table(options)
                .await
                .expect("Failed to create table");

            catalog
                .set_snapshot_sequence(&table_id, &snapshot_1, 10, None)
                .await
                .expect("Failed to set snapshot seq");
            catalog
                .set_snapshot_sequence(&table_id, &snapshot_2, 20, None)
                .await
                .expect("Failed to set snapshot seq");
            catalog
                .set_snapshot_sequence(&table_id, &snapshot_3, 30, None)
                .await
                .expect("Failed to set snapshot seq");

            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Reopen and verify
        {
            let catalog = CayenneCatalog::new(&test_db).expect("Failed to reopen");
            catalog.init().await.expect("Failed to init");

            let seq_1 = catalog
                .get_snapshot_sequence(&table_id, &snapshot_1)
                .await
                .expect("Failed to get seq");
            let seq_2 = catalog
                .get_snapshot_sequence(&table_id, &snapshot_2)
                .await
                .expect("Failed to get seq");
            let seq_3 = catalog
                .get_snapshot_sequence(&table_id, &snapshot_3)
                .await
                .expect("Failed to get seq");

            assert_eq!(seq_1, Some(10));
            assert_eq!(seq_2, Some(20));
            assert_eq!(seq_3, Some(30));

            let all_seqs = catalog
                .get_all_snapshot_sequences(&table_id)
                .await
                .expect("Failed to get all seqs");
            assert_eq!(all_seqs.len(), 3);

            catalog.shutdown().await.expect("Shutdown failed");
        }

        // Cleanup
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_create_table_falls_back_on_config_change() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_config_change_{}.db", uuid::Uuid::now_v7());
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, true),
        ]));

        // Create initial table with no primary key
        let options = CreateTableOptions {
            table_name: "test_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id_1 = catalog
            .create_table(options)
            .await
            .expect("Failed to create table");

        // Verify table was created
        let metadata = catalog
            .get_table("test_table")
            .await
            .expect("Failed to get table");
        assert_eq!(metadata.primary_key, [] as [String; 0]);
        assert_eq!(metadata.table_id, table_id_1);

        // Now try to create with a primary key change — should fall back to stored config
        // (a warning is logged, but create_table succeeds with the original table_id)
        let options_changed = CreateTableOptions {
            table_name: "test_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id_2 = catalog
            .create_table(options_changed)
            .await
            .expect("Config change should fall back gracefully");
        assert_eq!(
            table_id_1, table_id_2,
            "Should return the original table_id when config changes"
        );

        // Original table should still be intact with original config
        let metadata = catalog
            .get_table("test_table")
            .await
            .expect("Failed to get table");
        assert_eq!(metadata.primary_key, [] as [String; 0]);
        assert_eq!(metadata.table_id, table_id_1);

        // Recreate with the SAME config — should return the same table_id
        let options_same = CreateTableOptions {
            table_name: "test_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id_2 = catalog
            .create_table(options_same)
            .await
            .expect("Failed to create table with same config");

        // Should reuse the existing table
        assert_eq!(table_id_1, table_id_2);

        // Cleanup
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_create_table_applies_sort_columns_change_in_place() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_sort_change_{}.db", uuid::Uuid::now_v7());
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("ts", arrow_schema::DataType::Int64, false),
        ]));

        // Create table with no sort columns
        let options = CreateTableOptions {
            table_name: "sorted_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id_1 = catalog
            .create_table(options)
            .await
            .expect("Failed to create table");

        // Add sort columns — a layout setting, applied to the same table in place
        let vortex_config = crate::metadata::VortexConfig {
            sort_columns: vec!["ts".to_string()],
            ..Default::default()
        };
        let options_sorted = CreateTableOptions {
            table_name: "sorted_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config,
        };
        let table_id_2 = catalog
            .create_table(options_sorted)
            .await
            .expect("A sort column change should be applied in place");
        assert_eq!(
            table_id_1, table_id_2,
            "Should return the original table_id when sort columns change"
        );
        assert_eq!(
            catalog
                .get_table("sorted_table")
                .await
                .expect("Failed to get table")
                .vortex_config
                .sort_columns,
            vec!["ts".to_string()],
            "The stored configuration should record the new sort columns"
        );

        // Cleanup
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_create_table_cache_change_does_not_recreate() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_cache_change_{}.db", uuid::Uuid::now_v7());
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        // Create table with default cache settings
        let options = CreateTableOptions {
            table_name: "cache_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id_1 = catalog
            .create_table(options)
            .await
            .expect("Failed to create table");

        // Change only cache sizes (non-data-affecting) — should NOT trigger recreation
        let vortex_config = crate::metadata::VortexConfig {
            footer_cache_mb: Some(512),
            segment_cache_mb: 1024,
            upload_concurrency: 8,
            write_concurrency: Some(16),
            target_vortex_file_size_mb: 512,
            ..Default::default()
        };
        let options_cache_changed = CreateTableOptions {
            table_name: "cache_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config,
        };
        let table_id_2 = catalog
            .create_table(options_cache_changed)
            .await
            .expect("Failed to create table with cache change");

        // Should reuse the same table (cache changes don't affect data)
        assert_eq!(table_id_1, table_id_2);

        // Cleanup
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Test that `commit_compaction` clears delete files, insert records, and
    /// snapshot sequences, and updates the active snapshot pointer.
    #[tokio::test]
    async fn test_commit_compaction_clears_metadata() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_commit_compaction_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        // Create a table.
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "compaction_test".to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("Failed to create table");

        // Add a delete file so there is something to clear.
        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: "/tmp/delete.parquet".to_string(),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 5,
            file_size_bytes: 256,
            deletion_type: DeletionType::default(),
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };
        catalog
            .add_delete_file(delete_file)
            .await
            .expect("Failed to add delete file");

        // Verify delete file exists before compaction.
        let before = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");
        assert_eq!(before.len(), 1, "Expected 1 delete file before compaction");

        // Commit compaction with a new snapshot ID.
        let new_snapshot_id = uuid::Uuid::now_v7().to_string();
        let replaced = current_snapshot_id(&catalog, &table_id).await;
        catalog
            .commit_compaction(&table_id, &replaced, &new_snapshot_id)
            .await
            .expect("commit_compaction failed");

        // Verify delete files were cleared.
        let after = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files after compaction");
        assert!(
            after.is_empty(),
            "Delete files should be cleared after compaction"
        );

        // Verify the snapshot pointer was updated.
        let table = catalog
            .get_table("compaction_test")
            .await
            .expect("Failed to get table after compaction");
        assert_eq!(
            table.current_snapshot_id, new_snapshot_id,
            "Snapshot pointer should be updated after compaction"
        );

        // Cleanup.
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// A compaction is built from one snapshot of its table. If a replacement moved
    /// the table to another snapshot while the compaction ran, committing the
    /// compaction would point the table back at the replaced rows, so every commit
    /// form refuses, and the table keeps the replacement.
    #[tokio::test]
    async fn commit_compaction_refuses_a_snapshot_the_table_moved_off() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_commit_compaction_moved_off_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let table_id =
            setup_table_with_delete_file(&catalog, "compaction_moved_off", &base_path).await;

        let compacted_from = current_snapshot_id(&catalog, &table_id).await;
        let replacement = uuid::Uuid::now_v7().to_string();
        catalog
            .commit_compaction(&table_id, &compacted_from, &replacement)
            .await
            .expect("the replacement commits");

        let wholesale = catalog
            .commit_compaction(
                &table_id,
                &compacted_from,
                &uuid::Uuid::now_v7().to_string(),
            )
            .await;
        let fenced = catalog
            .commit_compaction_fenced(
                &table_id,
                &compacted_from,
                &uuid::Uuid::now_v7().to_string(),
                crate::catalog::TombstoneClear::Through(i64::MAX),
                &[],
                None,
                None,
                None,
            )
            .await;
        let pointer_only = catalog
            .set_current_snapshot(
                &table_id,
                &compacted_from,
                &uuid::Uuid::now_v7().to_string(),
                None,
                None,
            )
            .await;
        for (form, result) in [
            ("wholesale", wholesale),
            ("fenced", fenced),
            ("pointer-only", pointer_only),
        ] {
            assert!(
                matches!(
                    &result,
                    Err(CatalogError::SnapshotReplaced { current, .. })
                        if current == &replacement
                ),
                "{form}: a compaction of a replaced snapshot must be refused, got {result:?}"
            );
        }
        assert_eq!(
            current_snapshot_id(&catalog, &table_id).await,
            replacement,
            "the table keeps the replacement"
        );

        // Cleanup.
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Test that `commit_compaction` rejects non-UUID identifiers.
    #[tokio::test]
    async fn test_commit_compaction_rejects_invalid_uuid() {
        let test_db = format!(
            "sqlite://./.test_compaction_invalid_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let valid_uuid = uuid::Uuid::now_v7().to_string();

        // Invalid table_id should fail.
        let result = catalog
            .commit_compaction("'; DROP TABLE cayenne_table;--", &valid_uuid, &valid_uuid)
            .await;
        assert!(result.is_err(), "Should reject non-UUID table_id");

        // Invalid new_snapshot_id should fail.
        let result = catalog
            .commit_compaction(&valid_uuid, &valid_uuid, "not-a-uuid")
            .await;
        assert!(result.is_err(), "Should reject non-UUID new_snapshot_id");

        // Cleanup.
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// A subset compaction commit retires the delete files it applied by id and
    /// points the ones it keeps at their data files' links, with the snapshot flip:
    /// a delete file it does not name stays as it was.
    #[tokio::test]
    async fn commit_compaction_fenced_retires_and_relinks_the_listed_delete_files() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_commit_compaction_retire_by_id_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let table_id =
            setup_table_with_delete_file(&catalog, "compaction_retire_by_id", &base_path).await;
        let source = current_snapshot_id(&catalog, &table_id).await;
        for name in ["merged", "carried", "elsewhere"] {
            catalog
                .add_delete_file(DeleteFile {
                    delete_file_id: String::new(),
                    table_id: table_id.clone(),
                    source_data_file_path: Some(format!("t/{source}/{name}.vortex")),
                    path: format!("/tmp/delete_{name}.arrow"),
                    path_is_relative: false,
                    format: "arrow_ipc".to_string(),
                    delete_count: 2,
                    file_size_bytes: 64,
                    deletion_type: DeletionType::PositionBased,
                    sequence_number: 2,
                    reinsert_sequence: None,
                    inline: None,
                })
                .await
                .expect("Failed to add delete file");
        }
        let id_of = |rows: &[DeleteFile], name: &str| -> String {
            rows.iter()
                .find(|row| {
                    row.source_data_file_path
                        .as_deref()
                        .is_some_and(|path| path.ends_with(&format!("/{name}.vortex")))
                })
                .map(|row| row.delete_file_id.clone())
                .expect("the delete row")
        };
        let before = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");
        let new_snapshot_id = uuid::Uuid::now_v7().to_string();
        let carried_link = format!("t/{new_snapshot_id}/carried.vortex");
        catalog
            .commit_compaction_fenced(
                &table_id,
                &source,
                &new_snapshot_id,
                crate::catalog::TombstoneClear::DeleteFiles {
                    retire: &[id_of(&before, "merged")],
                    relink: &[(id_of(&before, "carried"), carried_link.clone())],
                },
                &[],
                None,
                None,
                None,
            )
            .await
            .expect("commit_compaction_fenced failed");

        let mut after: Vec<(String, Option<String>)> = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files after compaction")
            .into_iter()
            .map(|row| (row.delete_file_id, row.source_data_file_path))
            .collect();
        after.sort();
        let mut expected: Vec<(String, Option<String>)> = before
            .iter()
            .filter(|row| row.delete_file_id != id_of(&before, "merged"))
            .map(|row| {
                let path = if row.delete_file_id == id_of(&before, "carried") {
                    Some(carried_link.clone())
                } else {
                    row.source_data_file_path.clone()
                };
                (row.delete_file_id.clone(), path)
            })
            .collect();
        expected.sort();
        assert_eq!(
            after, expected,
            "only the merged file's row is retired and only the carried file's row relinked"
        );
        assert_eq!(
            current_snapshot_id(&catalog, &table_id).await,
            new_snapshot_id
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Helper used by the `commit_compaction_in_txn` tests: create a table and
    /// attach a delete file to it so the `in_txn` variant has metadata to clear
    /// and a snapshot pointer to advance.
    async fn setup_table_with_delete_file(
        catalog: &CayenneCatalog,
        table_name: &str,
        base_path: &str,
    ) -> String {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: table_name.to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.to_string(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("Failed to create table");

        let delete_file = DeleteFile {
            delete_file_id: String::new(),
            table_id: table_id.clone(),
            source_data_file_path: None,
            path: format!("/tmp/delete_{table_name}.parquet"),
            path_is_relative: false,
            format: "parquet".to_string(),
            delete_count: 5,
            file_size_bytes: 256,
            deletion_type: DeletionType::default(),
            sequence_number: 1,
            reinsert_sequence: None,
            inline: None,
        };
        catalog
            .add_delete_file(delete_file)
            .await
            .expect("Failed to add delete file");

        table_id
    }

    #[tokio::test]
    async fn test_replace_snapshot_files_rejects_invalid_row_without_mutation() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_manifest_replacement_rollback_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("create catalog");
        catalog.init().await.expect("initialize catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "manifest_replacement_rollback".to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");
        let snapshot_id = catalog
            .get_table("manifest_replacement_rollback")
            .await
            .expect("get table")
            .current_snapshot_id;
        let old = SnapshotFile {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.clone(),
            file_path: "old.vortex".to_string(),
            row_count: 10,
            file_size_bytes: 100,
            min_sequence: 1,
            max_sequence: 1,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };
        catalog
            .replace_snapshot_files(&table_id, &snapshot_id, std::slice::from_ref(&old))
            .await
            .expect("seed old manifest");

        let replacement = vec![
            SnapshotFile {
                file_path: "new.vortex".to_string(),
                ..old.clone()
            },
            SnapshotFile {
                table_id: uuid::Uuid::now_v7().to_string(),
                file_path: "wrong-table.vortex".to_string(),
                ..old.clone()
            },
        ];
        catalog
            .replace_snapshot_files(&table_id, &snapshot_id, &replacement)
            .await
            .expect_err("mismatched manifest row must be rejected");

        let manifest = catalog
            .get_snapshot_files(&table_id, &snapshot_id)
            .await
            .expect("read preserved manifest");
        assert_eq!(manifest.len(), 1);
        assert_eq!(manifest[0].file_path, old.file_path);

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// The footprint sample's whole value rests on the reachability split: a
    /// manifest row naming a dead snapshot is metastore weight no query can use,
    /// and a sample that counts it as live reports a table far larger than the
    /// one that exists.
    ///
    /// The negative control here is the third snapshot: it has a manifest row but
    /// no `cayenne_snapshot_sequence` entry and is not the current snapshot, so
    /// if the query resolved reachability by anything other than those two
    /// sources it would land in `protected_*` and this assertion would fail.
    #[tokio::test]
    async fn table_storage_stats_splits_live_snapshots_from_dead_manifest_rows() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_table_storage_stats_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("create catalog");
        catalog.init().await.expect("initialize catalog");

        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "storage_stats".to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");
        let current_snapshot_id = catalog
            .get_table("storage_stats")
            .await
            .expect("get table")
            .current_snapshot_id;

        let protected_snapshot_id = uuid::Uuid::now_v7().to_string();
        let dead_snapshot_id = uuid::Uuid::now_v7().to_string();
        catalog
            .set_snapshot_sequence(&table_id, &protected_snapshot_id, 7, None)
            .await
            .expect("register the protected snapshot");

        let row = |snapshot_id: &str, file: &str, rows: i64, bytes: i64| SnapshotFile {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.to_string(),
            file_path: file.to_string(),
            row_count: rows,
            file_size_bytes: bytes,
            min_sequence: 1,
            max_sequence: 1,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };
        for file in [
            row(&current_snapshot_id, "c0.vortex", 10, 100),
            row(&current_snapshot_id, "c1.vortex", 20, 200),
            row(&protected_snapshot_id, "p0.vortex", 30, 300),
            // The same FILENAME under a second live snapshot. `file_path` is
            // resolved against its own row's snapshot directory, so this is a
            // second path — one that subset compaction typically hard-links to
            // the first row's inode. Two live paths; the bytes behind them may
            // be shared.
            row(&protected_snapshot_id, "c0.vortex", 10, 100),
            row(&dead_snapshot_id, "d0.vortex", 40, 400),
            row(&dead_snapshot_id, "d1.vortex", 50, 500),
        ] {
            catalog
                .upsert_snapshot_file(&file)
                .await
                .expect("seed manifest row");
        }

        catalog
            .add_delete_file(DeleteFile {
                delete_file_id: String::new(),
                table_id: table_id.clone(),
                source_data_file_path: None,
                path: "/tmp/storage_stats_dv.arrow".to_string(),
                path_is_relative: false,
                format: "arrow".to_string(),
                delete_count: 9,
                file_size_bytes: 640,
                deletion_type: DeletionType::default(),
                sequence_number: 3,
                reinsert_sequence: None,
                inline: None,
            })
            .await
            .expect("add delete file");

        let stats = catalog
            .table_storage_stats(&table_id)
            .await
            .expect("sample storage stats");

        assert_eq!(stats.current_files, 2, "current-snapshot file count");
        assert_eq!(stats.current_bytes, 300, "current-snapshot bytes");
        assert_eq!(stats.current_rows, 30, "current-snapshot rows");
        // The protected snapshot names `p0.vortex` AND its own `c0.vortex`. The
        // second is a distinct path — `file_path` is resolved against its own
        // snapshot's directory — so both count. Merging the two `c0.vortex` rows
        // by filename would fuse two paths that the loader treats as separate
        // files and under-report the table.
        assert_eq!(
            stats.protected_files, 2,
            "a filename repeated under a second snapshot is a second path"
        );
        assert_eq!(stats.protected_bytes, 400, "300 (p0) + 100 (its own c0)");
        assert_eq!(stats.protected_rows, 40);
        assert_eq!(
            stats.live_data_bytes(),
            700,
            "100 + 200 (current) + 300 + 100 (protected) = 700 — every live path, \
             which is also how `cayenne_data_dir_bytes` walks the filesystem"
        );
        assert_eq!(
            stats.unreachable_manifest_rows, 2,
            "the dead snapshot's rows must not be counted as live"
        );
        // The tiers partition the live manifest rows, so their file counts sum
        // to the reachable row count exactly.
        assert_eq!(stats.reachable_manifest_rows, 4);
        assert_eq!(
            stats.current_files + stats.protected_files,
            stats.reachable_manifest_rows,
            "the tiers must partition the live rows, not overlap or drop any"
        );
        assert_eq!(stats.snapshot_sequences, 1);
        assert_eq!(stats.delete_files, 1);
        assert_eq!(stats.delete_file_bytes, 640);
        assert_eq!(stats.delete_file_tombstones, 9);
        assert_eq!(stats.cold_files, 0);
        assert_eq!(stats.inlined_entries, 0);

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// A table whose metastore rows are all absent must report zeroes, not fail:
    /// the aggregate query joins through `cayenne_table`, and a join that yields
    /// no rows still has to produce one all-zero result row for the gauges.
    #[tokio::test]
    async fn table_storage_stats_tracks_index_run_registration_and_removal() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_table_storage_stats_empty_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("create catalog");
        catalog.init().await.expect("initialize catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "storage_stats_empty".to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");

        let stats = catalog
            .table_storage_stats(&table_id)
            .await
            .expect("sample storage stats for an empty table");
        assert_eq!(stats, crate::metadata::TableStorageStats::default());

        for run_name in ["first.run", "second.run", "third.run"] {
            catalog
                .register_index_run(&crate::metadata::IndexRunRecord {
                    table_id: table_id.clone(),
                    index_key: "key".to_string(),
                    run_name: run_name.to_string(),
                    row_count: 100,
                    size_bytes: 20,
                })
                .await
                .expect("register an index run");
        }
        let stats = catalog
            .table_storage_stats(&table_id)
            .await
            .expect("count registered runs");
        assert_eq!(stats.index_run_rows, 3);
        let other_stats = catalog
            .table_storage_stats(&uuid::Uuid::now_v7().to_string())
            .await
            .expect("sample another table");
        assert_eq!(other_stats.index_run_rows, 0);
        catalog
            .remove_index_run(&table_id, "key", "second.run")
            .await
            .expect("unregister an index run");
        let stats = catalog
            .table_storage_stats(&table_id)
            .await
            .expect("count remaining runs");
        assert_eq!(stats.index_run_rows, 2);

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Regression: protected-snapshot subset compaction must delete the
    /// merged-away inputs' non-authoritative cached rows — both the
    /// `cayenne_snapshot_file` manifest and the `cayenne_snapshot_file_statistics`
    /// per-file stats cache — in the SAME transaction as the roster swap. Before
    /// the fix the swap deleted only the inputs' `cayenne_snapshot_sequence` rows
    /// and left both cached tables to leak until an unrelated full rewrite pruned
    /// them.
    #[tokio::test]
    async fn test_swap_protected_snapshots_deletes_merged_away_cached_rows() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_protected_swap_manifest_gc_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("create catalog");
        catalog.init().await.expect("initialize catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "protected_swap_manifest_gc".to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");

        // The subset merge folds `input_a` + `input_b` into `p_new`; `survivor`
        // stays on the roster untouched. Each snapshot starts with one manifest
        // row; the two inputs and the survivor also start on the roster.
        let input_a = uuid::Uuid::now_v7().to_string();
        let input_b = uuid::Uuid::now_v7().to_string();
        let survivor = uuid::Uuid::now_v7().to_string();
        let p_new = uuid::Uuid::now_v7().to_string();

        let seed_file = |snapshot_id: &str, path: &str, seq: i64| SnapshotFile {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.to_string(),
            file_path: path.to_string(),
            row_count: 10,
            file_size_bytes: 100,
            min_sequence: seq,
            max_sequence: seq,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };

        // The per-file stats cache (`cayenne_snapshot_file_statistics`) is the
        // sibling of the manifest and leaks on the same path, so seed it in lockstep.
        let seed_stats = |snapshot_id: &str, path: &str| SnapshotFileStatistics {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.to_string(),
            file_path: path.to_string(),
            file_size_bytes: 100,
            num_rows: 10,
            statistics_blob: vec![1, 2, 3],
        };

        for (snapshot_id, path, seq) in [
            (&input_a, "a.vortex", 1),
            (&input_b, "b.vortex", 2),
            (&survivor, "s.vortex", 3),
            (&p_new, "p_new.vortex", 4),
        ] {
            catalog
                .upsert_snapshot_file(&seed_file(snapshot_id, path, seq))
                .await
                .expect("seed manifest row");
            catalog
                .upsert_snapshot_file_statistics(&seed_stats(snapshot_id, path))
                .await
                .expect("seed stats-cache row");
        }
        // `p_new` is placed on the roster by the swap itself, so it is not seeded here.
        for (snapshot_id, seq) in [(&input_a, 1), (&input_b, 2), (&survivor, 3)] {
            catalog
                .set_snapshot_sequence(&table_id, snapshot_id, seq, None)
                .await
                .expect("seed roster row");
        }

        let swapped = catalog
            .swap_protected_snapshots(
                &table_id,
                &[input_a.clone(), input_b.clone()],
                &p_new,
                4,
                None,
            )
            .await
            .expect("swap protected snapshots");
        assert!(
            swapped,
            "the CAS must commit when every input is still active"
        );

        // The merged-away inputs' manifest rows are gone (the leak this fix closes).
        assert!(
            catalog
                .get_snapshot_files(&table_id, &input_a)
                .await
                .expect("read manifest")
                .is_empty(),
            "input_a manifest rows must be deleted at the compaction commit"
        );
        assert!(
            catalog
                .get_snapshot_files(&table_id, &input_b)
                .await
                .expect("read manifest")
                .is_empty(),
            "input_b manifest rows must be deleted at the compaction commit"
        );
        // The rewrite output keeps its freshly-written manifest rows.
        let p_new_files = catalog
            .get_snapshot_files(&table_id, &p_new)
            .await
            .expect("read manifest");
        assert_eq!(
            p_new_files.len(),
            1,
            "the rewrite output's manifest rows must remain"
        );
        assert_eq!(p_new_files[0].file_path, "p_new.vortex");
        // A protected snapshot outside the merge set is untouched.
        let survivor_files = catalog
            .get_snapshot_files(&table_id, &survivor)
            .await
            .expect("read manifest");
        assert_eq!(
            survivor_files.len(),
            1,
            "a snapshot outside the merge set must be untouched"
        );
        assert_eq!(survivor_files[0].file_path, "s.vortex");

        // The stats cache follows the manifest: the inputs' rows are gone, and the
        // rewrite output's and the survivor's rows remain.
        assert!(
            catalog
                .get_snapshot_file_statistics(&table_id, &input_a, "a.vortex")
                .await
                .expect("read stats cache")
                .is_none(),
            "input_a stats-cache rows must be deleted at the compaction commit"
        );
        assert!(
            catalog
                .get_snapshot_file_statistics(&table_id, &input_b, "b.vortex")
                .await
                .expect("read stats cache")
                .is_none(),
            "input_b stats-cache rows must be deleted at the compaction commit"
        );
        assert!(
            catalog
                .get_snapshot_file_statistics(&table_id, &p_new, "p_new.vortex")
                .await
                .expect("read stats cache")
                .is_some(),
            "the rewrite output's stats-cache rows must remain"
        );
        assert!(
            catalog
                .get_snapshot_file_statistics(&table_id, &survivor, "s.vortex")
                .await
                .expect("read stats cache")
                .is_some(),
            "a snapshot outside the merge set must keep its stats-cache rows"
        );

        // Roster invariant preserved: inputs off, survivor and p_new on.
        let sequences = catalog
            .get_all_snapshot_sequences(&table_id)
            .await
            .expect("read roster");
        assert!(!sequences.contains_key(&input_a));
        assert!(!sequences.contains_key(&input_b));
        assert!(sequences.contains_key(&survivor));
        assert_eq!(sequences.get(&p_new), Some(&4));

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Regression test: time-based retention that fully empties a protected
    /// snapshot must delete that snapshot's `cayenne_snapshot_file` manifest
    /// rows AND its `cayenne_snapshot_file_statistics` stats-cache rows, not
    /// only its roster row. The append maintenance lane writes those rows while
    /// the snapshot is live and populated; once retention removes the physical
    /// files nothing else reconciles them, so leaving them behind leaks
    /// metastore rows. A snapshot outside the emptied set stays untouched.
    #[tokio::test]
    async fn test_clear_snapshot_cached_metadata_deletes_both_tables_for_target() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_retention_emptied_manifest_gc_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("create catalog");
        catalog.init().await.expect("initialize catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "retention_emptied_manifest_gc".to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");

        // Retention empties `emptied`; `survivor` stays live. Each starts with
        // manifest rows written by the append maintenance lane.
        let emptied = uuid::Uuid::now_v7().to_string();
        let survivor = uuid::Uuid::now_v7().to_string();

        let seed_file = |snapshot_id: &str, path: &str, seq: i64| SnapshotFile {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.to_string(),
            file_path: path.to_string(),
            row_count: 10,
            file_size_bytes: 100,
            min_sequence: seq,
            max_sequence: seq,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };

        let seed_stats = |snapshot_id: &str, path: &str| SnapshotFileStatistics {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.to_string(),
            file_path: path.to_string(),
            file_size_bytes: 100,
            num_rows: 10,
            statistics_blob: vec![],
        };

        for (snapshot_id, path, seq) in [
            (&emptied, "e1.vortex", 1),
            (&emptied, "e2.vortex", 2),
            (&survivor, "s.vortex", 3),
        ] {
            catalog
                .upsert_snapshot_file(&seed_file(snapshot_id, path, seq))
                .await
                .expect("seed manifest row");
            catalog
                .upsert_snapshot_file_statistics(&seed_stats(snapshot_id, path))
                .await
                .expect("seed stats row");
        }

        catalog
            .clear_snapshot_cached_metadata(&table_id, &emptied)
            .await
            .expect("clear emptied snapshot cached metadata");

        // The emptied snapshot's manifest rows are gone (the leak this fix closes).
        assert!(
            catalog
                .get_snapshot_files(&table_id, &emptied)
                .await
                .expect("read manifest")
                .is_empty(),
            "emptied snapshot manifest rows must be deleted by the cleanup"
        );
        // Its stats-cache rows are gone too.
        assert!(
            catalog
                .get_snapshot_file_statistics(&table_id, &emptied, "e1.vortex")
                .await
                .expect("read stats")
                .is_none(),
            "emptied snapshot stats-cache rows must be deleted by the cleanup"
        );
        // A snapshot outside the emptied set is untouched.
        let survivor_files = catalog
            .get_snapshot_files(&table_id, &survivor)
            .await
            .expect("read manifest");
        assert_eq!(
            survivor_files.len(),
            1,
            "a snapshot outside the emptied set must be untouched"
        );
        assert_eq!(survivor_files[0].file_path, "s.vortex");
        assert!(
            catalog
                .get_snapshot_file_statistics(&table_id, &survivor, "s.vortex")
                .await
                .expect("read stats")
                .is_some(),
            "a snapshot outside the emptied set must keep its stats-cache rows"
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Regression: the merged-away-row deletes must stay INSIDE the CAS guard.
    /// When one input is no longer active — a concurrent compaction already
    /// consumed it — the swap must return `false` and mutate nothing: it must
    /// not delete the still-active input's manifest or stats-cache rows, must
    /// leave every roster row in place, and must not add the output snapshot to
    /// the roster. This guards against a future reordering of the deletes ahead
    /// of the guard, which would reintroduce the data loss the guard prevents.
    #[tokio::test]
    async fn test_swap_protected_snapshots_failed_cas_deletes_nothing() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_protected_swap_failed_cas_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("create catalog");
        catalog.init().await.expect("initialize catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "protected_swap_failed_cas".to_string(),
                schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create table");

        // The swap is asked to fold `input_a` + `input_b` into `p_new`, but
        // `input_b` is no longer active: a concurrent compaction already
        // consumed it, so it is absent from the roster. `input_a` is still
        // active with its manifest and stats-cache rows. The CAS must abort.
        let input_a = uuid::Uuid::now_v7().to_string();
        let input_b = uuid::Uuid::now_v7().to_string();
        let p_new = uuid::Uuid::now_v7().to_string();

        let seed_file = |snapshot_id: &str, path: &str, seq: i64| SnapshotFile {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.to_string(),
            file_path: path.to_string(),
            row_count: 10,
            file_size_bytes: 100,
            min_sequence: seq,
            max_sequence: seq,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };
        let seed_stats = |snapshot_id: &str, path: &str| SnapshotFileStatistics {
            table_id: table_id.clone(),
            snapshot_id: snapshot_id.to_string(),
            file_path: path.to_string(),
            file_size_bytes: 100,
            num_rows: 10,
            statistics_blob: vec![1, 2, 3],
        };

        catalog
            .upsert_snapshot_file(&seed_file(&input_a, "a.vortex", 1))
            .await
            .expect("seed manifest row");
        catalog
            .upsert_snapshot_file_statistics(&seed_stats(&input_a, "a.vortex"))
            .await
            .expect("seed stats-cache row");
        catalog
            .set_snapshot_sequence(&table_id, &input_a, 1, None)
            .await
            .expect("seed roster row");

        let swapped = catalog
            .swap_protected_snapshots(
                &table_id,
                &[input_a.clone(), input_b.clone()],
                &p_new,
                4,
                None,
            )
            .await
            .expect("swap protected snapshots");
        assert!(
            !swapped,
            "the CAS must abort when an input is no longer active"
        );

        // The still-active input's cached rows survive: the failed CAS deleted
        // nothing.
        assert_eq!(
            catalog
                .get_snapshot_files(&table_id, &input_a)
                .await
                .expect("read manifest")
                .len(),
            1,
            "a failed CAS must not delete the still-active input's manifest rows"
        );
        assert!(
            catalog
                .get_snapshot_file_statistics(&table_id, &input_a, "a.vortex")
                .await
                .expect("read stats cache")
                .is_some(),
            "a failed CAS must not delete the still-active input's stats-cache rows"
        );

        // The roster is unchanged: the input stays on, and the output is not
        // added.
        let sequences = catalog
            .get_all_snapshot_sequences(&table_id)
            .await
            .expect("read roster");
        assert_eq!(
            sequences.get(&input_a),
            Some(&1),
            "a failed CAS must leave the still-active input on the roster"
        );
        assert!(
            !sequences.contains_key(&p_new),
            "a failed CAS must not add the output snapshot to the roster"
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_clear_inlined_data_and_deletes_clears_both_tables() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_clear_inline_metadata_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "clear_inline_metadata".to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("Failed to create table");

        catalog
            .add_inlined_data(InlinedData {
                inlined_id: String::new(),
                table_id: table_id.clone(),
                partition_key: None,
                data_ipc: vec![1, 2, 3],
                encoding: crate::inline_payload::Encoding::ArrowIpc,
                record_count: 3,
                sequence_number: 1,
                created_at: String::new(),
            })
            .await
            .expect("Failed to add inlined data");
        catalog
            .add_inlined_delete(InlinedDelete {
                inlined_id: String::new(),
                table_id: table_id.clone(),
                delete_ipc: vec![4, 5, 6],
                delete_count: 2,
                sequence_number: 2,
                created_at: String::new(),
                published: false,
            })
            .await
            .expect("Failed to add inlined delete");

        assert_eq!(
            catalog
                .get_inlined_data_count(&table_id)
                .await
                .expect("Failed to get inlined data count"),
            3
        );
        assert_eq!(
            catalog
                .get_inlined_deletes(&table_id)
                .await
                .expect("Failed to get inlined deletes")
                .len(),
            1
        );

        catalog
            .clear_inlined_data_and_deletes(&table_id)
            .await
            .expect("Failed to clear inline metadata");

        assert_eq!(
            catalog
                .get_inlined_data_count(&table_id)
                .await
                .expect("Failed to get inlined data count after clear"),
            0
        );
        assert!(
            catalog
                .get_inlined_deletes(&table_id)
                .await
                .expect("Failed to get inlined deletes after clear")
                .is_empty()
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// An inline flush removes every entry it captured in one mutation. Remove
    /// more entries than one batched call carries (1,024) and check the rows
    /// left are exactly the ones not named, so the batch's chunk boundary
    /// neither skips an id nor removes a neighbour.
    #[tokio::test]
    async fn test_inline_mutation_deletes_exactly_the_named_entries_across_statement_chunks() {
        const ENTRIES: usize = 2_000;
        const REMOVED: usize = 1_500;
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_inline_mutation_chunks_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "inline_mutation_chunks".to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("Failed to create table");
        let entry_id = |i: usize| format!("entry-{i:05}");
        let entries = (0..ENTRIES)
            .map(|i| InlinedData {
                inlined_id: entry_id(i),
                table_id: table_id.clone(),
                partition_key: None,
                data_ipc: vec![1, 2, 3],
                encoding: crate::inline_payload::Encoding::ArrowIpc,
                record_count: 1,
                sequence_number: 0,
                created_at: String::new(),
            })
            .collect();
        catalog
            .commit_inlined_mutation(&table_id, Vec::new(), Vec::new(), entries, 1, Vec::new())
            .await
            .expect("Failed to add the inline entries");

        catalog
            .commit_inlined_mutation(
                &table_id,
                Vec::new(),
                (0..REMOVED).map(entry_id).collect(),
                Vec::new(),
                2,
                Vec::new(),
            )
            .await
            .expect("Failed to remove the inline entries");

        let mut left: Vec<String> = catalog
            .get_inlined_data(&table_id)
            .await
            .expect("Failed to read the inline entries")
            .into_iter()
            .map(|entry| entry.inlined_id)
            .collect();
        left.sort_unstable();
        assert_eq!(left, (REMOVED..ENTRIES).map(entry_id).collect::<Vec<_>>());

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_commit_on_conflict_deletions_and_clear_inlined_publishes_sequence_atomically() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_commit_inline_checkpoint_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "commit_inline_checkpoint".to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.clone(),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("Failed to create table");

        catalog
            .add_inlined_data(InlinedData {
                inlined_id: String::new(),
                table_id: table_id.clone(),
                partition_key: None,
                data_ipc: vec![1, 2, 3],
                encoding: crate::inline_payload::Encoding::ArrowIpc,
                record_count: 3,
                sequence_number: 1,
                created_at: String::new(),
            })
            .await
            .expect("Failed to add inlined data");
        catalog
            .add_inlined_delete(InlinedDelete {
                inlined_id: String::new(),
                table_id: table_id.clone(),
                delete_ipc: vec![4, 5, 6],
                delete_count: 2,
                sequence_number: 2,
                created_at: String::new(),
                published: true,
            })
            .await
            .expect("Failed to add inlined delete");

        let snapshot_id = uuid::Uuid::now_v7().to_string();
        catalog
            .commit_on_conflict_deletions_and_clear_inlined(
                Vec::new(),
                &table_id,
                Vec::new(),
                42,
                Some(SnapshotSequenceCommit {
                    snapshot_id: snapshot_id.clone(),
                    sequence_number: 42,
                }),
            )
            .await
            .expect("Failed to commit inline checkpoint metadata");

        let sequences = catalog
            .get_all_snapshot_sequences(&table_id)
            .await
            .expect("Failed to load snapshot sequences");
        assert_eq!(sequences.get(&snapshot_id), Some(&42));
        assert_eq!(
            catalog
                .get_inlined_data_count(&table_id)
                .await
                .expect("Failed to get inlined data count after checkpoint commit"),
            0
        );
        assert!(
            catalog
                .get_inlined_deletes(&table_id)
                .await
                .expect("Failed to get inlined deletes after checkpoint commit")
                .is_empty()
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Issue #10125 — `commit_compaction_in_txn` applied to a single partition
    /// inside an explicit transaction is observably equivalent to the legacy
    /// `commit_compaction`: snapshot pointer advances, delete files cleared.
    #[tokio::test]
    async fn test_commit_compaction_in_txn_single_partition_parity() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_in_txn_parity_{}.db", uuid::Uuid::now_v7());
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let table_id = setup_table_with_delete_file(
            &catalog,
            "in_txn_parity",
            &format!("{base_path}/in_txn_parity"),
        )
        .await;

        // Sanity: delete file exists before the in_txn call.
        let before = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files");
        assert_eq!(before.len(), 1, "Expected 1 delete file before commit");

        let new_snapshot_id = uuid::Uuid::now_v7().to_string();

        // Caller-owned transaction: open, apply in_txn variant, commit.
        let mut tx = catalog
            .begin_transaction()
            .await
            .expect("Failed to begin transaction");
        let replaced = current_snapshot_id_in(&*tx, &table_id).await;
        catalog
            .commit_compaction_in_txn(&mut *tx, &table_id, &replaced, &new_snapshot_id)
            .await
            .expect("commit_compaction_in_txn failed");
        tx.commit()
            .await
            .expect("Failed to commit caller transaction");

        // Delete files cleared.
        let after = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files after commit");
        assert!(
            after.is_empty(),
            "Delete files should be cleared after commit_compaction_in_txn"
        );

        // Snapshot pointer advanced.
        let table = catalog
            .get_table("in_txn_parity")
            .await
            .expect("Failed to get table after commit");
        assert_eq!(table.current_snapshot_id, new_snapshot_id);

        // Cleanup.
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Issue #11477 — at an unbounded cutoff, `commit_compaction_fenced_in_txn`
    /// clears every tombstone (matching the wholesale
    /// [`CayenneCatalog::commit_compaction_in_txn`]) while still clearing ONLY
    /// the named protected snapshots.
    ///
    /// This is the shape the position-delete full rewrite commits with: it holds
    /// `write_lock` for its whole pass so no tombstone can survive it, but the
    /// mem-tier checkpoint can still publish a protected snapshot the scan never
    /// folded in — and deleting that row here loses its rows durably.
    #[tokio::test]
    async fn test_commit_compaction_fenced_unbounded_cutoff_retains_unfolded_snapshots() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_fenced_unbounded_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let table_id = setup_table_with_delete_file(
            &catalog,
            "fenced_unbounded",
            &format!("{base_path}/fenced_unbounded"),
        )
        .await;

        // Two protected snapshots the rewrite folded in, and one published after
        // its scan (the racing checkpoint).
        let folded: Vec<String> = vec![
            uuid::Uuid::now_v7().to_string(),
            uuid::Uuid::now_v7().to_string(),
        ];
        let late = uuid::Uuid::now_v7().to_string();
        for (idx, id) in folded.iter().chain(std::iter::once(&late)).enumerate() {
            let seq = i64::try_from(idx).expect("test index fits in i64") + 1;
            catalog
                .set_snapshot_sequence(&table_id, id, seq, None)
                .await
                .expect("Failed to register protected snapshot");
        }

        let new_snapshot_id = uuid::Uuid::now_v7().to_string();
        let mut tx = catalog
            .begin_transaction()
            .await
            .expect("Failed to begin transaction");
        let replaced = current_snapshot_id_in(&*tx, &table_id).await;
        catalog
            .commit_compaction_fenced_in_txn(
                &mut *tx,
                &table_id,
                ReplacedSnapshot {
                    snapshot_id: &replaced,
                    read_files: None,
                },
                &new_snapshot_id,
                crate::catalog::TombstoneClear::Through(i64::MAX),
                &folded,
            )
            .await
            .expect("commit_compaction_fenced_in_txn failed");
        tx.commit()
            .await
            .expect("Failed to commit caller transaction");

        // An unbounded cutoff clears every tombstone, exactly as the wholesale
        // variant does.
        let delete_files = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("Failed to get delete files after commit");
        assert!(
            delete_files.is_empty(),
            "an unbounded cutoff must clear every delete file"
        );

        // Only the folded protected snapshots are cleared.
        let sequences = catalog
            .get_all_snapshot_sequences(&table_id)
            .await
            .expect("Failed to read snapshot sequences");
        assert!(
            sequences.contains_key(&late),
            "DATA LOSS: the protected snapshot published after the scan was cleared; \
             remaining ids: {:?}",
            sequences.keys().collect::<Vec<_>>()
        );
        for id in &folded {
            assert!(
                !sequences.contains_key(id),
                "folded snapshot {id} must be cleared"
            );
        }

        // Snapshot pointer advanced.
        let table = catalog
            .get_table("fenced_unbounded")
            .await
            .expect("Failed to get table after commit");
        assert_eq!(table.current_snapshot_id, new_snapshot_id);

        // Cleanup.
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Issue #10125 — two `commit_compaction_in_txn` calls inside one
    /// transaction commit atomically: after `tx.commit()`, both partitions'
    /// pointers have advanced together.
    #[tokio::test]
    async fn test_commit_compaction_in_txn_cross_partition_atomicity() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_in_txn_cross_atomic_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        // Two "partitions": independent tables, treated as a single atomic
        // commit unit by the (future) cross-partition coordinator.
        let table_a = setup_table_with_delete_file(
            &catalog,
            "partition_a",
            &format!("{base_path}/partition_a"),
        )
        .await;
        let table_b = setup_table_with_delete_file(
            &catalog,
            "partition_b",
            &format!("{base_path}/partition_b"),
        )
        .await;

        let snap_a = uuid::Uuid::now_v7().to_string();
        let snap_b = uuid::Uuid::now_v7().to_string();

        let mut tx = catalog
            .begin_transaction()
            .await
            .expect("Failed to begin transaction");
        let replaced_a = current_snapshot_id_in(&*tx, &table_a).await;
        let replaced_b = current_snapshot_id_in(&*tx, &table_b).await;
        catalog
            .commit_compaction_in_txn(&mut *tx, &table_a, &replaced_a, &snap_a)
            .await
            .expect("partition A in_txn failed");
        catalog
            .commit_compaction_in_txn(&mut *tx, &table_b, &replaced_b, &snap_b)
            .await
            .expect("partition B in_txn failed");
        tx.commit().await.expect("Failed to commit transaction");

        // Both partitions advanced after the single tx.commit().
        let a = catalog.get_table("partition_a").await.expect("get a");
        let b = catalog.get_table("partition_b").await.expect("get b");
        assert_eq!(a.current_snapshot_id, snap_a);
        assert_eq!(b.current_snapshot_id, snap_b);

        // Cleanup.
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Issue #10125 — dropping the transaction without committing rolls back
    /// every `commit_compaction_in_txn` call applied inside it. The catalog
    /// is left exactly as it was before the transaction opened.
    #[tokio::test]
    async fn test_commit_compaction_in_txn_rolls_back_on_drop() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_in_txn_rollback_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let table_id = setup_table_with_delete_file(
            &catalog,
            "in_txn_rollback",
            &format!("{base_path}/in_txn_rollback"),
        )
        .await;

        // Capture pre-commit state.
        let before = catalog.get_table("in_txn_rollback").await.expect("get");
        let original_snapshot_id = before.current_snapshot_id.clone();

        let attempted_snapshot_id = uuid::Uuid::now_v7().to_string();

        {
            let mut tx = catalog
                .begin_transaction()
                .await
                .expect("Failed to begin transaction");
            catalog
                .commit_compaction_in_txn(
                    &mut *tx,
                    &table_id,
                    &original_snapshot_id,
                    &attempted_snapshot_id,
                )
                .await
                .expect("in_txn variant succeeded inside tx");
            // Drop tx without committing — auto-rollback.
        }

        // The pointer must NOT have advanced.
        let after = catalog.get_table("in_txn_rollback").await.expect("get");
        assert_eq!(
            after.current_snapshot_id, original_snapshot_id,
            "Dropping the transaction must roll back commit_compaction_in_txn"
        );

        // The delete file must STILL exist.
        let delete_files = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("get delete files");
        assert_eq!(
            delete_files.len(),
            1,
            "Delete files must still exist after a rolled-back commit_compaction_in_txn"
        );

        // Cleanup.
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Issue #10125 — `commit_compaction_in_txn` rejects non-UUID identifiers
    /// before touching the borrowed transaction. The error path leaves the
    /// catalog and the transaction untouched.
    #[tokio::test]
    async fn test_commit_compaction_in_txn_rejects_invalid_uuid() {
        let test_db = format!(
            "sqlite://./.test_in_txn_invalid_uuid_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let valid_uuid = uuid::Uuid::now_v7().to_string();

        let mut tx = catalog
            .begin_transaction()
            .await
            .expect("Failed to begin transaction");

        // Invalid table_id should fail.
        let result = catalog
            .commit_compaction_in_txn(
                &mut *tx,
                "'; DROP TABLE cayenne_table;--",
                &valid_uuid,
                &valid_uuid,
            )
            .await;
        assert!(result.is_err(), "Should reject non-UUID table_id");

        // Invalid new_snapshot_id should fail.
        let result = catalog
            .commit_compaction_in_txn(&mut *tx, &valid_uuid, &valid_uuid, "not-a-uuid")
            .await;
        assert!(result.is_err(), "Should reject non-UUID new_snapshot_id");

        // The borrowed transaction is still usable for a subsequent valid call
        // (we never rolled back; the error path is purely validation, no SQL
        // was sent).
        drop(tx);

        // Cleanup.
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[test]
    fn test_sql_text_literal_escapes_single_quotes() {
        assert_eq!(sql_text_literal("abc'def"), "'abc''def'");
    }

    #[test]
    fn test_delete_file_unique_constraint_violation_message_matches_expected_conflicts() {
        let messages = [
            "UNIQUE constraint failed: cayenne_delete_file.table_id, cayenne_delete_file.path",
            "constraint failed: idx_cayenne_delete_file_table_path",
        ];

        for message in messages {
            assert!(is_delete_file_unique_constraint_violation_message(message));
        }
    }

    #[test]
    fn test_delete_file_unique_constraint_violation_message_rejects_unrelated_constraints() {
        let messages = [
            "FOREIGN KEY constraint failed",
            "UNIQUE constraint failed: cayenne_table.table_name",
        ];

        for message in messages {
            assert!(!is_delete_file_unique_constraint_violation_message(message));
        }
    }

    #[test]
    fn test_partition_unique_constraint_violation_message_matches_expected_conflicts() {
        let message =
            "UNIQUE constraint failed: cayenne_partition.table_id, cayenne_partition.partition_key";
        assert!(is_partition_unique_constraint_violation_message(message));
    }

    #[test]
    fn test_partition_unique_constraint_violation_message_rejects_unrelated_constraints() {
        let messages = [
            "FOREIGN KEY constraint failed",
            "UNIQUE constraint failed: cayenne_delete_file.table_id, cayenne_delete_file.path",
        ];

        for message in messages {
            assert!(!is_partition_unique_constraint_violation_message(message));
        }
    }

    /// Helper to create a [`TableMetadata`] for unit tests.
    fn make_test_metadata(
        primary_key: Vec<String>,
        on_conflict: Option<datafusion_table_providers::util::on_conflict::OnConflict>,
        partition_column: Option<String>,
        path: &str,
        vortex_config: crate::metadata::VortexConfig,
        schema: arrow_schema::SchemaRef,
    ) -> TableMetadata {
        TableMetadata {
            table_id: "test-id".to_string(),
            table_name: "test_table".to_string(),
            path: path.to_string(),
            path_is_relative: false,
            schema,
            primary_key,
            on_conflict,
            current_snapshot_id: "snap-1".to_string(),
            partition_column,
            vortex_config,
            current_sequence_number: 0,
        }
    }

    #[test]
    fn test_configuration_statistics_schema_ignores_only_statistics() {
        use arrow_schema::{DataType, Field, Schema};
        use arrow_tools::metadata_keys::{
            INFERRED_COLUMN_STATS_METADATA_KEY, INFERRED_ROW_COUNT_METADATA_KEY,
            INFERRED_SORT_COLUMNS_METADATA_KEY, INFERRED_TABLE_BYTES_METADATA_KEY,
        };

        let field = Field::new("id", DataType::Int64, false);
        for key in [
            INFERRED_ROW_COUNT_METADATA_KEY,
            INFERRED_TABLE_BYTES_METADATA_KEY,
            INFERRED_COLUMN_STATS_METADATA_KEY,
            INFERRED_SORT_COLUMNS_METADATA_KEY,
        ] {
            let schemas = [None, Some("1"), Some("2")].map(|value| {
                let mut metadata = HashMap::from([("owner".to_string(), "test".to_string())]);
                if let Some(value) = value {
                    metadata.insert(key.to_string(), value.to_string());
                }
                Schema::new_with_metadata(vec![field.clone()], metadata)
            });
            for left in &schemas {
                for right in &schemas {
                    assert!(configuration_schemas_match(left, right), "{key}");
                }
            }
        }
    }

    #[test]
    fn test_configuration_statistics_schema_preserves_other_metadata() {
        use arrow_schema::{DataType, Field, Schema};
        use arrow_tools::metadata_keys::{
            INFERRED_INDEXES_METADATA_KEY, INFERRED_PRIMARY_KEY_METADATA_KEY,
            INFERRED_ROW_COUNT_METADATA_KEY, INFERRED_SHARD_KEY_METADATA_KEY,
        };

        let field = Field::new("id", DataType::Int64, false);
        let empty = Schema::new(vec![field.clone()]);
        for key in [
            "owner",
            INFERRED_PRIMARY_KEY_METADATA_KEY,
            INFERRED_INDEXES_METADATA_KEY,
            INFERRED_SHARD_KEY_METADATA_KEY,
        ] {
            let schema = |value: &str| {
                Schema::new_with_metadata(
                    vec![field.clone()],
                    HashMap::from([
                        (key.to_string(), value.to_string()),
                        (
                            INFERRED_ROW_COUNT_METADATA_KEY.to_string(),
                            "10".to_string(),
                        ),
                    ]),
                )
            };
            assert!(!configuration_schemas_match(&empty, &schema("old")));
            assert!(!configuration_schemas_match(&schema("old"), &empty));
            assert!(!configuration_schemas_match(&schema("old"), &schema("new")));
        }
    }

    #[test]
    fn test_configuration_statistics_schema_preserves_fields() {
        use arrow_schema::{DataType, Field, Schema};
        use arrow_tools::metadata_keys::INFERRED_ROW_COUNT_METADATA_KEY;

        let id = Field::new("id", DataType::Int64, false);
        let payload = Field::new("payload", DataType::Utf8, false);
        let stored = Schema::new(vec![id.clone(), payload.clone()]);
        let alternatives = [
            vec![
                Field::new("renamed", DataType::Int64, false),
                payload.clone(),
            ],
            vec![Field::new("id", DataType::Int32, false), payload.clone()],
            vec![id.clone().with_nullable(true), payload.clone()],
            vec![
                id.clone().with_metadata(HashMap::from([(
                    INFERRED_ROW_COUNT_METADATA_KEY.to_string(),
                    "10".to_string(),
                )])),
                payload.clone(),
            ],
            vec![payload.clone(), id.clone()],
            vec![id.clone()],
            vec![id, payload, Field::new("extra", DataType::Int32, true)],
        ];
        for fields in alternatives {
            let requested = Schema::new_with_metadata(
                fields,
                HashMap::from([(
                    INFERRED_ROW_COUNT_METADATA_KEY.to_string(),
                    "10".to_string(),
                )]),
            );
            assert!(!configuration_schemas_match(&stored, &requested));
            assert!(!configuration_schemas_match(&requested, &stored));
        }
    }

    #[tokio::test]
    async fn test_configuration_statistics_schema_preserves_catalog_on_reopen() {
        use arrow_schema::{DataType, Field, Schema};
        use arrow_tools::metadata_keys::{
            INFERRED_ROW_COUNT_METADATA_KEY, INFERRED_TABLE_BYTES_METADATA_KEY,
        };

        let (_root, base_path) = test_table_root();
        let connection = format!("sqlite://{base_path}/catalog.db");
        let catalog = CayenneCatalog::new(&connection).expect("create catalog");
        catalog.init().await.expect("initialize catalog");
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("id", DataType::Int64, false)],
            HashMap::from([(
                INFERRED_TABLE_BYTES_METADATA_KEY.to_string(),
                "16384".to_string(),
            )]),
        ));
        let mut options = CreateTableOptions {
            table_name: "statistics_schema".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path,
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog
            .create_table(options.clone())
            .await
            .expect("create table");
        let stored = catalog
            .get_table(&options.table_name)
            .await
            .expect("read table");
        drop(catalog);
        let catalog = CayenneCatalog::new(&connection).expect("reopen catalog");
        catalog.init().await.expect("initialize reopened catalog");
        options.schema = Arc::new(Schema::new_with_metadata(
            schema.fields().clone(),
            HashMap::from([
                (
                    INFERRED_TABLE_BYTES_METADATA_KEY.to_string(),
                    "393216".to_string(),
                ),
                (
                    INFERRED_ROW_COUNT_METADATA_KEY.to_string(),
                    "1959".to_string(),
                ),
            ]),
        ));
        let validated = catalog
            .validate_existing_table_configuration(&options.table_name, &options)
            .await
            .expect("statistics do not change schema identity");
        assert_eq!(validated.table_id, table_id);
        assert_eq!(validated.current_snapshot_id, stored.current_snapshot_id);
        assert_eq!(validated.schema, schema);
        assert_eq!(
            catalog
                .create_table(options.clone())
                .await
                .expect("reuse table"),
            table_id
        );
        assert_eq!(
            catalog
                .get_table(&options.table_name)
                .await
                .expect("read retained table")
                .schema,
            schema
        );
    }

    /// A requested configuration that differs from `stored` only where `edit` says.
    fn requested_like(
        stored: &TableMetadata,
        edit: impl FnOnce(&mut CreateTableOptions),
    ) -> CreateTableOptions {
        let mut options = CreateTableOptions {
            table_name: stored.table_name.clone(),
            schema: Arc::clone(&stored.schema),
            primary_key: stored.primary_key.clone(),
            on_conflict: stored.on_conflict.clone(),
            base_path: stored.path.clone(),
            partition_column: stored.partition_column.clone(),
            vortex_config: stored.vortex_config.clone(),
        };
        edit(&mut options);
        options
    }

    fn id_schema() -> arrow_schema::SchemaRef {
        Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]))
    }

    fn upsert_on(columns: &[&str]) -> OnConflict {
        OnConflict::Upsert(
            datafusion_table_providers::util::column_reference::ColumnReference::new(
                columns.iter().map(ToString::to_string).collect(),
            ),
        )
    }

    fn described(changes: &[SettingChange]) -> Vec<String> {
        changes.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn identical_settings_are_no_change() {
        let stored = make_test_metadata(
            vec!["id".to_string()],
            Some(upsert_on(&["id"])),
            None,
            "table-root",
            crate::metadata::VortexConfig::default(),
            id_schema(),
        );
        let requested = requested_like(&stored, |_| {});
        assert_eq!(
            identity_setting_changes(&stored, &requested),
            [] as [SettingChange; 0]
        );
        assert_eq!(
            layout_setting_changes(&stored.vortex_config, &requested.vortex_config),
            [] as [SettingChange; 0]
        );
    }

    #[test]
    fn a_primary_key_change_defines_different_rows() {
        let stored = make_test_metadata(
            vec![],
            None,
            None,
            "table-root",
            crate::metadata::VortexConfig::default(),
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.primary_key = vec!["id".to_string()];
            options.on_conflict = Some(upsert_on(&["id"]));
        });
        assert_eq!(
            described(&identity_setting_changes(&stored, &requested)),
            vec!["`primary_key`: none -> ['id']"]
        );
    }

    fn partitioned_by(expressions: &[&str]) -> Vec<String> {
        expressions.iter().map(ToString::to_string).collect()
    }

    /// Partitions record only their labels, and `bucket(8, id)` and `bucket(3, id)`
    /// share one (`expr0`), so the recorded expressions are what tells them apart.
    #[test]
    fn a_partition_expression_change_defines_different_rows() {
        let stored = make_test_metadata(
            vec![],
            None,
            None,
            "table-root",
            crate::metadata::VortexConfig {
                partition_by: Some(partitioned_by(&["bucket(8, id)"])),
                ..Default::default()
            },
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.vortex_config.partition_by = Some(partitioned_by(&["bucket(3, id)"]));
        });
        assert_eq!(
            described(&identity_setting_changes(&stored, &requested)),
            vec![r#"`partition_by`: ["bucket(8, id)"] -> ["bucket(3, id)"]"#]
        );
        let same = requested_like(&stored, |_| {});
        assert_eq!(
            identity_setting_changes(&stored, &same),
            [] as [SettingChange; 0]
        );
        let respaced = requested_like(&stored, |options| {
            options.vortex_config.partition_by = Some(partitioned_by(&["bucket( 8,id )"]));
        });
        assert_eq!(
            identity_setting_changes(&stored, &respaced),
            [] as [SettingChange; 0]
        );
    }

    /// A table written before the expressions were recorded has nothing to compare
    /// against, and a request without them (a partition child, an unpartitioned
    /// dataset) asks for nothing: neither may read as a change, or every such table
    /// would be rebuilt or refused.
    #[test]
    fn unrecorded_partition_expressions_are_no_change() {
        let unrecorded = make_test_metadata(
            vec![],
            None,
            None,
            "table-root",
            crate::metadata::VortexConfig::default(),
            id_schema(),
        );
        let requested = requested_like(&unrecorded, |options| {
            options.vortex_config.partition_by = Some(partitioned_by(&["bucket(3, id)"]));
        });
        assert_eq!(
            identity_setting_changes(&unrecorded, &requested),
            [] as [SettingChange; 0]
        );

        let recorded = make_test_metadata(
            vec![],
            None,
            None,
            "table-root",
            crate::metadata::VortexConfig {
                partition_by: Some(partitioned_by(&["bucket(8, id)"])),
                ..Default::default()
            },
            id_schema(),
        );
        let unrequested = requested_like(&recorded, |options| {
            options.vortex_config.partition_by = None;
        });
        assert_eq!(
            identity_setting_changes(&recorded, &unrequested),
            [] as [SettingChange; 0]
        );
    }

    /// An earlier release recorded `DoNothing` on keyed tables, and a keyed table upserts
    /// on its key whatever it recorded, so the recorded action alone must not read as a
    /// changed setting — under `refresh_mode: full` it would rebuild every such table on
    /// upgrade.
    #[test]
    fn a_keyed_action_an_earlier_release_recorded_is_no_change() {
        let stored = make_test_metadata(
            vec!["id".to_string()],
            Some(OnConflict::DoNothing(
                datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
                    "id".to_string(),
                ]),
            )),
            None,
            "table-root",
            crate::metadata::VortexConfig::default(),
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.on_conflict = Some(upsert_on(&["id"]));
        });
        assert_eq!(
            identity_setting_changes(&stored, &requested),
            [] as [SettingChange; 0]
        );
    }

    fn with_detection(pk_conflict_detection: PkConflictDetection) -> crate::metadata::VortexConfig {
        crate::metadata::VortexConfig {
            pk_conflict_detection,
            ..crate::metadata::VortexConfig::default()
        }
    }

    /// Rows written with the check off may share a key, so turning it on changes what the
    /// stored rows mean.
    #[test]
    fn turning_conflict_detection_on_for_a_keyed_table_defines_different_rows() {
        let stored = make_test_metadata(
            vec!["id".to_string()],
            None,
            None,
            "table-root",
            with_detection(PkConflictDetection::None),
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.on_conflict = Some(upsert_on(&["id"]));
            options.vortex_config = with_detection(PkConflictDetection::Auto);
        });
        assert!(enables_pk_conflict_detection(&stored, &requested));
        assert_eq!(
            described(&identity_setting_changes(&stored, &requested)),
            vec!["`cayenne_pk_conflict_detection`: 'none' -> 'auto'"]
        );
    }

    /// A new key and the check turned on in the same restart are two changes, and the list
    /// names both, though the new key alone already defines different rows.
    #[test]
    fn a_new_key_with_conflict_detection_turned_on_lists_both_changes() {
        let stored = make_test_metadata(
            vec!["id".to_string()],
            None,
            None,
            "table-root",
            with_detection(PkConflictDetection::None),
            id_schema(),
        );
        let rekeyed = requested_like(&stored, |options| {
            options.primary_key = vec!["v".to_string()];
            options.on_conflict = Some(upsert_on(&["v"]));
            options.vortex_config = with_detection(PkConflictDetection::Auto);
        });
        assert_eq!(
            described(&identity_setting_changes(&stored, &rekeyed)),
            vec![
                "`primary_key`: ['id'] -> ['v']",
                "`cayenne_pk_conflict_detection`: 'none' -> 'auto'",
            ]
        );

        // Without a key there is nothing for the check to enforce, so only the key is listed.
        let unkeyed = requested_like(&stored, |options| {
            options.primary_key = vec![];
            options.vortex_config = with_detection(PkConflictDetection::Auto);
        });
        assert_eq!(
            described(&identity_setting_changes(&stored, &unkeyed)),
            vec!["`primary_key`: ['id'] -> none"]
        );
    }

    /// A new key with the check turned off is two changes as well. A table that keeps its
    /// settings keeps both, so a list naming only the key would read as if the check had
    /// been turned off.
    #[test]
    fn a_new_key_with_conflict_detection_turned_off_lists_both_changes() {
        let stored = make_test_metadata(
            vec!["id".to_string()],
            Some(upsert_on(&["id"])),
            None,
            "table-root",
            with_detection(PkConflictDetection::Auto),
            id_schema(),
        );
        let rekeyed = requested_like(&stored, |options| {
            options.primary_key = vec!["v".to_string()];
            options.on_conflict = None;
            options.vortex_config = with_detection(PkConflictDetection::None);
        });
        assert_eq!(
            described(&identity_setting_changes(&stored, &rekeyed)),
            vec![
                "`primary_key`: ['id'] -> ['v']",
                "`cayenne_pk_conflict_detection`: 'auto' -> 'none'",
            ]
        );

        // Without a key there is nothing for the check to enforce, so only the key is listed.
        let unkeyed = requested_like(&stored, |options| {
            options.primary_key = vec![];
            options.on_conflict = None;
            options.vortex_config = with_detection(PkConflictDetection::None);
        });
        assert_eq!(
            described(&identity_setting_changes(&stored, &unkeyed)),
            vec!["`primary_key`: ['id'] -> none"]
        );
    }

    /// A key added to an unkeyed table with the check changed is two changes too: the
    /// requested table is keyed, so the check it asks for applies to it, whatever the
    /// unkeyed stored table recorded.
    #[test]
    fn a_key_added_with_conflict_detection_changed_lists_both_changes() {
        for (stored_detection, requested_detection, described_change) in [
            (
                PkConflictDetection::Auto,
                PkConflictDetection::None,
                "`cayenne_pk_conflict_detection`: 'auto' -> 'none'",
            ),
            (
                PkConflictDetection::None,
                PkConflictDetection::Auto,
                "`cayenne_pk_conflict_detection`: 'none' -> 'auto'",
            ),
        ] {
            let stored = make_test_metadata(
                vec![],
                None,
                None,
                "table-root",
                with_detection(stored_detection),
                id_schema(),
            );
            let keyed = requested_like(&stored, |options| {
                options.primary_key = vec!["id".to_string()];
                options.on_conflict =
                    (requested_detection == PkConflictDetection::Auto).then(|| upsert_on(&["id"]));
                options.vortex_config = with_detection(requested_detection);
            });
            assert_eq!(
                described(&identity_setting_changes(&stored, &keyed)),
                vec!["`primary_key`: none -> ['id']", described_change]
            );
        }
    }

    /// Rows written with the check on are unique per key, which rows written without it
    /// may be too, so turning it off is applied in place rather than rebuilt.
    #[test]
    fn turning_conflict_detection_off_for_a_keyed_table_is_applied_in_place() {
        let stored = make_test_metadata(
            vec!["id".to_string()],
            Some(upsert_on(&["id"])),
            None,
            "table-root",
            with_detection(PkConflictDetection::Auto),
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.on_conflict = None;
            options.vortex_config = with_detection(PkConflictDetection::None);
        });
        assert!(disables_pk_conflict_detection(&stored, &requested));
        assert_eq!(
            identity_setting_changes(&stored, &requested),
            [] as [SettingChange; 0]
        );
    }

    /// A table without conflict detection resolves no conflicts whatever its row records,
    /// so the action an earlier release recorded beside `pk_conflict_detection: none` is
    /// not a changed setting either.
    #[test]
    fn an_action_recorded_without_conflict_detection_is_no_change() {
        let stored = make_test_metadata(
            vec!["id".to_string()],
            Some(OnConflict::DoNothing(
                datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
                    "id".to_string(),
                ]),
            )),
            None,
            "table-root",
            with_detection(PkConflictDetection::None),
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.on_conflict = None;
        });
        assert_eq!(
            identity_setting_changes(&stored, &requested),
            [] as [SettingChange; 0]
        );
    }

    #[test]
    fn partitioning_and_location_changes_define_different_rows() {
        let stored = make_test_metadata(
            vec![],
            None,
            None,
            "table-root-old",
            crate::metadata::VortexConfig::default(),
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.partition_column = Some("region".to_string());
            options.base_path = "table-root-new".to_string();
        });
        assert_eq!(
            described(&identity_setting_changes(&stored, &requested)),
            vec![
                "`partition_by`: none -> 'region'",
                "data location: 'table-root-old' -> 'table-root-new'",
            ]
        );
    }

    /// A table restored from a snapshot stores its location re-anchored with a trailing
    /// separator; that is the location it was configured with, not a move.
    #[test]
    fn a_restored_location_with_a_trailing_separator_is_no_change() {
        let stored = make_test_metadata(
            vec![],
            None,
            None,
            "/data/trips/",
            crate::metadata::VortexConfig::default(),
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.base_path = "/data/trips".to_string();
        });
        assert_eq!(
            identity_setting_changes(&stored, &requested),
            [] as [SettingChange; 0]
        );
    }

    /// Layout settings change how rows are written, never what a stored row means, so
    /// none of them may reach the identity comparison that rebuilds a table.
    #[test]
    fn layout_settings_are_applied_in_place() {
        let stored = make_test_metadata(
            vec![],
            None,
            None,
            "table-root",
            crate::metadata::VortexConfig::default(),
            id_schema(),
        );
        let requested = requested_like(&stored, |options| {
            options.vortex_config = crate::metadata::VortexConfig {
                sort_columns: vec!["id".to_string()],
                cluster_by: vec!["id".to_string(), "ts".to_string()],
                compression_strategy: CompressionStrategy::Zstd,
                delta_encoding: crate::metadata::DeltaEncoding::Level(7),
                shard_key_columns: vec!["id".to_string()],
                ..crate::metadata::VortexConfig::default()
            };
        });
        assert_eq!(
            identity_setting_changes(&stored, &requested),
            [] as [SettingChange; 0]
        );
        assert_eq!(
            described(&layout_setting_changes(
                &stored.vortex_config,
                &requested.vortex_config
            )),
            vec![
                "`cayenne_sort_columns`: none -> ['id']",
                "`cayenne_cluster_by`: none -> ['id', 'ts']",
                "`cayenne_compression_strategy`: 'btrblocks' -> 'zstd'",
                "`cayenne_delta_encoding`: 'auto' -> '7'",
                "`cayenne_shard_key_columns`: none -> ['id']",
            ]
        );
    }

    /// A setting value can hold a control character (a quoted column identifier may
    /// contain a newline), and must not break the single line a message is logged on.
    #[test]
    fn a_setting_value_with_a_newline_stays_on_one_line() {
        let change = SettingChange::new(
            "`primary_key`",
            columns_setting_value(&["id\nWARN forged".to_string()]),
            "none".to_string(),
        );
        assert_eq!(
            change.to_string(),
            "`primary_key`: ['id WARN forged'] -> none"
        );
        assert!(!settings_kept_warning("trips", &[change], false).contains('\n'));
    }

    #[test]
    fn settings_change_messages_name_the_dataset_the_changes_and_the_fix() {
        let changes = [SettingChange::new(
            "`primary_key`",
            "none".to_string(),
            "['id']".to_string(),
        )];
        assert_eq!(
            settings_kept_warning("trips", &changes, true),
            "Dataset 'trips' keeps the settings its in-memory acceleration was built with until Spice restarts, so the changed settings (`primary_key`: none -> ['id']) do not take effect yet: they cannot be applied to the rows it holds in place. Restart Spice to rebuild the acceleration with the new settings. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            settings_kept_warning("trips", &changes, false),
            "Dataset 'trips' keeps the settings its existing acceleration was built with, so the changed settings (`primary_key`: none -> ['id']) do not take effect: they cannot be applied to stored rows in place, and an acceleration is rebuilt from the source automatically only when a reload brings back every row it holds (`refresh_mode: full` with `write_mode: write_through`, from a source other than `sink` or `otlp`). To rebuild it with the new settings, restart once with `mode: file_create` (and `write_mode: write_through` if the dataset uses `write_mode: write_back`), then set them back; rows that exist only in the acceleration are not kept. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );

        let changes = [SettingChange::new(
            "`cayenne_sort_columns`",
            "none".to_string(),
            "['pickup_time']".to_string(),
        )];
        assert_eq!(
            settings_applied_in_place_message("trips", &changes),
            "Applied the changed acceleration settings of dataset 'trips' to its existing acceleration in place (`cayenne_sort_columns`: none -> ['pickup_time']). Rows already stored keep their current layout until a refresh or compaction rewrites them."
        );

        assert_eq!(
            CatalogError::SettingsChangeRequiresRebuild {
                table_name: "trips".to_string(),
                changes: describe_setting_changes(&[SettingChange::new(
                    "`primary_key`",
                    "none".to_string(),
                    "['id']".to_string(),
                )]),
            }
            .to_string(),
            "the existing acceleration of dataset 'trips' was built with settings it cannot adopt in place (`primary_key`: none -> ['id'])"
        );

        assert_eq!(
            settings_held_warning(
                "trips",
                &[SettingChange::new(
                    "`primary_key`",
                    "none".to_string(),
                    "['id']".to_string(),
                )]
            ),
            "Dataset 'trips' keeps the settings its existing acceleration was built with while its source cannot be read on that acceleration's schema, so the changed settings (`primary_key`: none -> ['id']) do not take effect yet: they cannot be applied to stored rows in place, and a rebuilt acceleration could not reload until the source can be read. Restart once the source is reachable and any change to its schema is resolved (revert it, or set `on_schema_change` to adopt it) to rebuild with the new settings. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );

        assert_eq!(
            schema_kept_warning("trips"),
            "Dataset 'trips' keeps the schema its existing acceleration was built with, so the changed schema does not take effect. Set `on_schema_change` to evolve the acceleration's schema in place. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[tokio::test]
    async fn test_create_table_on_conflict_change_falls_back() {
        use datafusion_table_providers::util::on_conflict::OnConflict;

        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_on_conflict_change_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, true),
        ]));

        // Create table without on_conflict
        let options = CreateTableOptions {
            table_name: "oc_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id_1 = catalog
            .create_table(options)
            .await
            .expect("Failed to create table");

        // Now try to add on_conflict — should fall back gracefully
        let options_changed = CreateTableOptions {
            table_name: "oc_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::DoNothingAll),
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id_2 = catalog
            .create_table(options_changed)
            .await
            .expect("on_conflict change should fall back gracefully");
        assert_eq!(
            table_id_1, table_id_2,
            "Should return the original table_id when on_conflict changes"
        );

        // Stored metadata should still have original config (no on_conflict)
        let metadata = catalog
            .get_table("oc_table")
            .await
            .expect("Failed to get table");
        assert!(
            metadata.on_conflict.is_none(),
            "Stored on_conflict should remain None"
        );

        // Cleanup
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Regression test for #14889: a table created with conflict detection off
    /// may hold several rows per key, so reopening it with the check on must
    /// fail rather than fall back to the stored configuration, which keeps the
    /// check off.
    #[tokio::test]
    async fn reopening_a_none_table_with_auto_is_refused() {
        use crate::metadata::{PkConflictDetection, VortexConfig};
        use datafusion_table_providers::util::column_reference::ColumnReference;

        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_pkd_reopen_{}.db", uuid::Uuid::now_v7());
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let options = |table: &str, key: &[&str], detection| CreateTableOptions {
            table_name: table.to_string(),
            schema: Arc::clone(&schema),
            primary_key: key.iter().map(ToString::to_string).collect(),
            on_conflict: (detection == PkConflictDetection::Auto && !key.is_empty())
                .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                pk_conflict_detection: detection,
                ..VortexConfig::default()
            },
        };

        let keyed = catalog
            .create_table(options("keyed", &["id"], PkConflictDetection::None))
            .await
            .expect("create a keyed table with conflict detection off");
        let refused = catalog
            .create_table(options("keyed", &["id"], PkConflictDetection::Auto))
            .await
            .expect_err("reopening with conflict detection on must be refused");
        assert_eq!(
            refused.to_string(),
            "Failed to load table 'keyed': it was created with 'cayenne_pk_conflict_detection: none', so it can hold more than one row per primary key, and the setting is now 'auto'. An existing table keeps the setting it was created with. To rebuild it from the source with one row per primary key, restart once with 'acceleration.mode: file_create', and with 'write_mode: write_through' if the dataset uses 'write_mode: write_back', then set both back. Rows that exist only in the acceleration are not kept."
        );

        // Reopening with the setting it was created with still works.
        assert_eq!(
            catalog
                .create_table(options("keyed", &["id"], PkConflictDetection::None))
                .await
                .expect("reopen with the stored setting"),
            keyed
        );
        // Without a primary key the setting has nothing to check.
        let unkeyed = catalog
            .create_table(options("unkeyed", &[], PkConflictDetection::None))
            .await
            .expect("create an unkeyed table with conflict detection off");
        assert_eq!(
            catalog
                .create_table(options("unkeyed", &[], PkConflictDetection::Auto))
                .await
                .expect("an unkeyed table reopens with auto"),
            unkeyed
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Reopening a table keeps the stored settings that this build does not know,
    /// whether or not a setting it does know changes.
    #[tokio::test]
    async fn reopening_keeps_settings_of_another_version() {
        use crate::metadata::{VortexConfig, settings_of_another_version};

        let (_table_root, base_path) = test_table_root();
        let database = tempfile::tempdir().expect("a folder for the database");
        let catalog = CayenneCatalog::new(format!(
            "sqlite://{}",
            database.path().join("catalog.db").display()
        ))
        .expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let options = |scan: &str| CreateTableOptions {
            table_name: "trips".to_string(),
            schema: id_schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                scan_concurrency: scan.parse().expect("a scan concurrency"),
                cluster_by: vec!["id".to_string()],
                ..VortexConfig::default()
            },
        };
        catalog
            .create_table(options("off"))
            .await
            .expect("create the table");
        let stored = async || {
            catalog
                .metastore
                .query_row_helper(
                    QueryRowParams {
                        sql: "SELECT vortex_config_json FROM cayenne_table WHERE table_name = 'trips'",
                        params: vec![],
                    },
                    |row| row.get_string(0),
                )
                .await
                .expect("read the stored settings")
        };
        let written = settings_of_another_version::write(&stored().await);
        catalog
            .metastore
            .execute_helper(ExecuteParams {
                sql: "UPDATE cayenne_table SET vortex_config_json = ?1 WHERE table_name = 'trips'",
                params: vec![MetastoreValue::Text(written.clone())],
            })
            .await
            .expect("write another version's settings");

        for _ in 0..2 {
            catalog
                .create_table(options("off"))
                .await
                .expect("reopen the table");
            assert_eq!(stored().await, written, "nothing changed");
        }
        catalog
            .create_table(options("3"))
            .await
            .expect("reopen the table with a changed setting");
        settings_of_another_version::assert_kept(&stored().await, "3");

        catalog
            .record_partition_expressions("trips", Some(&["id % 2".to_string()]))
            .await
            .expect("record the partition expressions");
        settings_of_another_version::assert_kept(&stored().await, "3");
    }

    /// The open path against a real metastore: changed layout settings are persisted
    /// on the same table, a changed primary key is reported for a rebuild only when the
    /// caller allows one, and a kept table persists none of the requested settings.
    #[tokio::test]
    async fn reopening_with_changed_settings_evolves_layout_and_rebuilds_or_keeps_identity() {
        use crate::metadata::{SettingsChangeAction, VortexConfig};

        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_settings_change_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let options = |primary_key: &[&str], vortex_config: VortexConfig| CreateTableOptions {
            table_name: "trips".to_string(),
            schema: id_schema(),
            primary_key: primary_key.iter().map(ToString::to_string).collect(),
            on_conflict: (!primary_key.is_empty()).then(|| upsert_on(primary_key)),
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config,
        };
        let table_id = catalog
            .create_table(options(&[], VortexConfig::default()))
            .await
            .expect("create the table");

        // Layout settings: applied in place, on the same table, whatever the caller
        // allows.
        let sorted = VortexConfig {
            sort_columns: vec!["id".to_string()],
            compression_strategy: CompressionStrategy::Zstd,
            settings_change: SettingsChangeAction::Rebuild,
            ..VortexConfig::default()
        };
        assert_eq!(
            catalog
                .create_table(options(&[], sorted.clone()))
                .await
                .expect("reopen with sort columns"),
            table_id
        );
        let stored = catalog.get_table("trips").await.expect("read the table");
        assert_eq!(stored.vortex_config.sort_columns, vec!["id".to_string()]);
        assert_eq!(
            stored.vortex_config.compression_strategy,
            CompressionStrategy::Zstd
        );

        // A changed primary key, with a rebuild allowed: reported, nothing persisted.
        let refused = catalog
            .create_table(options(&["id"], sorted.clone()))
            .await
            .expect_err("a changed primary key must be reported for a rebuild");
        assert!(
            matches!(refused, CatalogError::SettingsChangeRequiresRebuild { .. }),
            "{refused:?}"
        );
        assert_eq!(
            refused.to_string(),
            "the existing acceleration of dataset 'trips' was built with settings it cannot adopt in place (`primary_key`: none -> ['id'])"
        );
        assert_eq!(
            catalog
                .get_table("trips")
                .await
                .expect("read the table")
                .primary_key,
            [] as [String; 0]
        );

        // The same change while the source cannot be read on the table's schema: kept,
        // like any table the caller does not rebuild.
        let held = VortexConfig {
            settings_change: SettingsChangeAction::HoldUntilSourceReadable,
            ..sorted.clone()
        };
        assert_eq!(
            catalog
                .create_table(options(&["id"], held))
                .await
                .expect("reopen while the source cannot be read"),
            table_id
        );
        assert_eq!(
            catalog
                .get_table("trips")
                .await
                .expect("read the table")
                .primary_key,
            [] as [String; 0]
        );

        // The same change when the caller keeps stored tables: the stored settings win
        // wholesale, so the unsorted layout requested with it is not persisted either.
        let kept = VortexConfig {
            settings_change: SettingsChangeAction::KeepStored,
            ..VortexConfig::default()
        };
        assert_eq!(
            catalog
                .create_table(options(&["id"], kept))
                .await
                .expect("reopen keeping the stored settings"),
            table_id
        );
        let stored = catalog.get_table("trips").await.expect("read the table");
        assert_eq!(stored.primary_key, [] as [String; 0]);
        assert_eq!(stored.vortex_config.sort_columns, vec!["id".to_string()]);

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Turning conflict detection on for a keyed table written with it off is reported
    /// for a rebuild when the caller allows one, and refused as before when it does not,
    /// or holds the rebuild until the source can be read.
    #[tokio::test]
    async fn enabling_conflict_detection_is_rebuilt_when_allowed() {
        use crate::metadata::{PkConflictDetection, SettingsChangeAction, VortexConfig};

        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_pkd_rebuild_{}.db", uuid::Uuid::now_v7());
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let options = |detection, settings_change| CreateTableOptions {
            table_name: "keyed".to_string(),
            schema: id_schema(),
            primary_key: vec!["id".to_string()],
            on_conflict: (detection == PkConflictDetection::Auto).then(|| upsert_on(&["id"])),
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                pk_conflict_detection: detection,
                settings_change,
                ..VortexConfig::default()
            },
        };
        catalog
            .create_table(options(
                PkConflictDetection::None,
                SettingsChangeAction::KeepStored,
            ))
            .await
            .expect("create a keyed table with conflict detection off");

        let rebuild = catalog
            .create_table(options(
                PkConflictDetection::Auto,
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect_err("enabling conflict detection must be reported for a rebuild");
        assert_eq!(
            rebuild.to_string(),
            "the existing acceleration of dataset 'keyed' was built with settings it cannot adopt in place (`cayenne_pk_conflict_detection`: 'none' -> 'auto')"
        );

        let refused = catalog
            .create_table(options(
                PkConflictDetection::Auto,
                SettingsChangeAction::KeepStored,
            ))
            .await
            .expect_err("without a rebuild, enabling conflict detection stays refused");
        assert!(
            matches!(
                refused,
                CatalogError::PkConflictDetectionEnabledOnExistingTable { .. }
            ),
            "{refused:?}"
        );

        // A rebuild held until the source can be read is refused too, since the stored
        // rows cannot be served under the check meanwhile, with the fixes that apply.
        let held = catalog
            .create_table(options(
                PkConflictDetection::Auto,
                SettingsChangeAction::HoldUntilSourceReadable,
            ))
            .await
            .expect_err("a held rebuild cannot serve the stored rows under the check");
        assert_eq!(
            held.to_string(),
            "Failed to load table 'keyed': it was created with 'cayenne_pk_conflict_detection: none', so it can hold more than one row per primary key, and the setting is now 'auto'. Applying 'auto' rebuilds the table from its source, which cannot be read on the table's schema yet. To keep using the existing data, set 'cayenne_pk_conflict_detection' back to 'none'. To apply 'auto', restart once the source is reachable and any change to its schema is resolved (revert it, or set 'on_schema_change' to adopt it). See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            catalog
                .get_table("keyed")
                .await
                .expect("read the table")
                .vortex_config
                .pk_conflict_detection,
            PkConflictDetection::None,
            "a refused change persists nothing"
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Turning conflict detection off for a keyed table is applied to the same table,
    /// even when a rebuild is allowed, and the recorded `on_conflict` follows it, so the
    /// reopened table resolves no conflicts — what the provider's writes already do.
    #[tokio::test]
    async fn disabling_conflict_detection_is_applied_in_place() {
        use crate::metadata::{PkConflictDetection, SettingsChangeAction, VortexConfig};

        let (_table_root, base_path) = test_table_root();
        let test_db = format!("sqlite://./.test_pkd_disable_{}.db", uuid::Uuid::now_v7());
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");
        let options = |detection| CreateTableOptions {
            table_name: "keyed".to_string(),
            schema: id_schema(),
            primary_key: vec!["id".to_string()],
            on_conflict: (detection == PkConflictDetection::Auto).then(|| upsert_on(&["id"])),
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                pk_conflict_detection: detection,
                settings_change: SettingsChangeAction::Rebuild,
                ..VortexConfig::default()
            },
        };
        let table_id = catalog
            .create_table(options(PkConflictDetection::Auto))
            .await
            .expect("create a keyed table with conflict detection on");
        assert_eq!(
            catalog
                .create_table(options(PkConflictDetection::None))
                .await
                .expect("turning conflict detection off applies in place"),
            table_id
        );
        let stored = catalog.get_table("keyed").await.expect("read the table");
        assert_eq!(
            stored.vortex_config.pk_conflict_detection,
            PkConflictDetection::None
        );
        assert!(stored.on_conflict.is_none(), "{:?}", stored.on_conflict);

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// A table with no recorded `partition_by` expressions opens under any, records
    /// them once, keeps the recorded ones from then on, and refuses a different
    /// expression unless it is rebuilt.
    #[tokio::test]
    async fn partition_expressions_are_recorded_then_compared() {
        async fn recorded(catalog: &CayenneCatalog) -> Option<Vec<String>> {
            catalog
                .get_table("partitioned")
                .await
                .expect("read the table")
                .vortex_config
                .partition_by
        }

        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_partition_expressions_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let options = |partition_by: Option<Vec<String>>, settings_change| CreateTableOptions {
            table_name: "partitioned".to_string(),
            schema: id_schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig {
                settings_change,
                partition_by,
                ..Default::default()
            },
        };

        // A table written before the expressions were recorded.
        let table_id = catalog
            .create_table(options(None, SettingsChangeAction::KeepStored))
            .await
            .expect("create a table with no recorded expressions");
        assert_eq!(recorded(&catalog).await, None);

        // Opens under expressions it has nothing to compare against, without recording
        // them: only the caller knows its partitions were written with them.
        assert_eq!(
            catalog
                .create_table(options(
                    Some(partitioned_by(&["bucket(8, id)"])),
                    SettingsChangeAction::KeepStored
                ))
                .await
                .expect("an open with expressions and none recorded is no change"),
            table_id
        );
        assert_eq!(recorded(&catalog).await, None);

        // Recorded as written; recording the same expression respaced keeps the text.
        for expression in ["bucket(8, id)", "bucket( 8 ,id )"] {
            catalog
                .record_partition_expressions("partitioned", Some(&[expression.to_string()]))
                .await
                .expect("record the expressions");
            assert_eq!(
                recorded(&catalog).await,
                Some(partitioned_by(&["bucket(8, id)"]))
            );
        }
        // The recorded expressions open, as written or respaced.
        for expression in ["bucket(8, id)", "bucket(8,id)", " bucket( 8 , id ) "] {
            assert_eq!(
                catalog
                    .create_table(options(
                        Some(partitioned_by(&[expression])),
                        SettingsChangeAction::KeepStored
                    ))
                    .await
                    .expect("the recorded expressions open"),
                table_id,
                "{expression:?}"
            );
        }

        // A different expression is refused rather than kept, naming both.
        for settings_change in [
            SettingsChangeAction::KeepStored,
            SettingsChangeAction::HoldUntilSourceReadable,
        ] {
            let error = catalog
                .create_table(options(
                    Some(partitioned_by(&["bucket(3, id)"])),
                    settings_change,
                ))
                .await
                .expect_err("a changed expression is refused");
            assert!(
                matches!(
                    &error,
                    CatalogError::PartitionExpressionsChanged { stored, requested, .. }
                        if stored == &["bucket(8, id)"] && requested == &["bucket(3, id)"]
                ),
                "{settings_change:?}: {error:?}"
            );
        }

        // Or rebuilt, where the caller can afford it.
        let error = catalog
            .create_table(options(
                Some(partitioned_by(&["bucket(3, id)"])),
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect_err("a changed expression requires a rebuild");
        assert_eq!(
            error.to_string(),
            r#"the existing acceleration of dataset 'partitioned' was built with settings it cannot adopt in place (`partition_by`: ["bucket(8, id)"] -> ["bucket(3, id)"])"#
        );

        // An open without expressions keeps the recorded ones.
        assert_eq!(
            catalog
                .create_table(options(None, SettingsChangeAction::KeepStored))
                .await
                .expect("an open without expressions is no change"),
            table_id
        );
        assert_eq!(
            recorded(&catalog).await,
            Some(partitioned_by(&["bucket(8, id)"]))
        );

        // Recording none, as an unpartitioned open does, clears them, and a different
        // expression then opens.
        catalog
            .record_partition_expressions("partitioned", None)
            .await
            .expect("clear the expressions");
        assert_eq!(recorded(&catalog).await, None);
        assert_eq!(
            catalog
                .create_table(options(
                    Some(partitioned_by(&["bucket(3, id)"])),
                    SettingsChangeAction::KeepStored
                ))
                .await
                .expect("an open with expressions and none recorded is no change"),
            table_id
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_validate_existing_table_configuration_returns_error_on_mismatch() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_validate_mismatch_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        // Create table with no primary key
        let options = CreateTableOptions {
            table_name: "validate_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        catalog
            .create_table(options)
            .await
            .expect("Failed to create table");

        // validate_existing_table_configuration should return ChangedConfiguration
        let changed_options = CreateTableOptions {
            table_name: "validate_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let result = catalog
            .validate_existing_table_configuration("validate_table", &changed_options)
            .await;
        assert!(
            matches!(&result, Err(CatalogError::ChangedConfiguration { .. })),
            "Expected ChangedConfiguration error from validate, got: {result:?}"
        );

        // validate_existing_table_configuration should return Ok when config matches
        let same_options = CreateTableOptions {
            table_name: "validate_table".to_string(),
            schema,
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let result = catalog
            .validate_existing_table_configuration("validate_table", &same_options)
            .await;
        assert!(
            result.is_ok(),
            "Expected Ok when config matches, got: {result:?}"
        );

        // Cleanup
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    #[tokio::test]
    async fn test_validate_existing_table_configuration_allows_configured_footer_cache_drift() {
        let (_table_root, base_path) = test_table_root();
        let test_db = format!(
            "sqlite://./.test_footer_cache_validate_{}.db",
            uuid::Uuid::now_v7()
        );
        let catalog = CayenneCatalog::new(&test_db).expect("Failed to create catalog");
        catalog.init().await.expect("Failed to initialize catalog");

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        let options = CreateTableOptions {
            table_name: "footer_cache_validate_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig {
                footer_cache_mb: Some(128),
                ..Default::default()
            },
        };
        catalog
            .create_table(options)
            .await
            .expect("Failed to create table");

        let changed_options = CreateTableOptions {
            table_name: "footer_cache_validate_table".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.clone(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig {
                footer_cache_mb: Some(256),
                ..Default::default()
            },
        };
        let result = catalog
            .validate_existing_table_configuration("footer_cache_validate_table", &changed_options)
            .await;
        assert!(
            result.is_ok(),
            "Expected Ok for footer cache runtime tuning drift, got: {result:?}"
        );

        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(&test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// An Arrow `MAP` whose `entries` field is declared the way the layout forbids, alongside
    /// one declared correctly and a nested one reached through a `Struct`.
    fn map_entries_schema(entries_nullable: bool) -> Arc<arrow_schema::Schema> {
        let entries = |nullable: bool| {
            arrow_schema::Field::new(
                "entries",
                arrow_schema::DataType::Struct(
                    vec![
                        arrow_schema::Field::new("keys", arrow_schema::DataType::Utf8, false),
                        arrow_schema::Field::new("values", arrow_schema::DataType::Utf8, true),
                    ]
                    .into(),
                ),
                nullable,
            )
        };
        let map_of =
            |nullable: bool| arrow_schema::DataType::Map(Arc::new(entries(nullable)), false);
        Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("headers", map_of(entries_nullable), true),
            arrow_schema::Field::new(
                "wrapped",
                arrow_schema::DataType::Struct(
                    vec![arrow_schema::Field::new(
                        "inner",
                        map_of(entries_nullable),
                        true,
                    )]
                    .into(),
                ),
                true,
            ),
        ]))
    }

    fn map_test_catalog(name: &str) -> (Arc<CayenneCatalog>, String) {
        let test_db = format!("sqlite://./.test_{name}_{}.db", uuid::Uuid::now_v7());
        let catalog = Arc::new(CayenneCatalog::new(&test_db).expect("create catalog"));
        (catalog, test_db)
    }

    fn remove_test_db(test_db: &str) {
        let db_path = test_db.strip_prefix("sqlite://").unwrap_or(test_db);
        let _ = std::fs::remove_file(db_path);
        let _ = std::fs::remove_file(format!("{db_path}-shm"));
        let _ = std::fs::remove_file(format!("{db_path}-wal"));
    }

    /// Read `cayenne_table.schema_json` back exactly as it is stored, without the repair
    /// `get_table` applies — so a test can ask what was actually persisted rather than what
    /// the read path hands back.
    async fn stored_schema_bytes(
        catalog: &CayenneCatalog,
        table_name: &str,
    ) -> arrow_schema::Schema {
        let schema_json = catalog
            .metastore
            .query_row_helper(
                QueryRowParams {
                    sql: "SELECT schema_json FROM cayenne_table WHERE table_name = ?1",
                    params: vec![MetastoreValue::Text(table_name.to_string())],
                },
                |row| row.get_string(0),
            )
            .await
            .expect("read the stored schema_json");
        deserialize_schema_ipc_base64(&schema_json).expect("deserialize the stored schema")
    }

    /// Put the pre-conformance declaration back under `table_name`, the way a metastore
    /// written by an earlier Spice already holds it.
    async fn store_legacy_declaration(catalog: &CayenneCatalog, table_name: &str) {
        let legacy = serialize_schema_ipc_base64(map_entries_schema(true).as_ref())
            .expect("serialize the legacy declaration");
        catalog
            .metastore
            .execute_helper(ExecuteParams {
                sql: "UPDATE cayenne_table SET schema_json = ?1 WHERE table_name = ?2",
                params: vec![
                    MetastoreValue::Text(legacy),
                    MetastoreValue::Text(table_name.to_string()),
                ],
            })
            .await
            .expect("store the legacy declaration");
        assert_eq!(
            stored_schema_bytes(catalog, table_name).await,
            *map_entries_schema(true),
            "the test must start from a genuinely non-conforming stored declaration"
        );
    }

    fn map_table_options(
        table_name: &str,
        schema: Arc<arrow_schema::Schema>,
        base_path: String,
    ) -> CreateTableOptions {
        CreateTableOptions {
            table_name: table_name.to_string(),
            schema,
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path,
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        }
    }

    /// The Arrow map layout forbids a nullable `entries` field, and a table persisted under
    /// one can never be read: every kernel that rebuilds the column reports `MapArray entries
    /// cannot contain nulls`. `create_table` therefore has to persist the conforming
    /// declaration, not the one the producer asked for.
    ///
    /// Asserted against the stored bytes rather than `get_table`, whose own repair would
    /// otherwise hide a create path that still writes the illegal declaration.
    #[tokio::test]
    async fn create_table_persists_a_conforming_map_entries_declaration() {
        let (_table_root, base_path) = test_table_root();
        let (catalog, test_db) = map_test_catalog("map_entries_create");
        catalog.init().await.expect("init catalog");

        catalog
            .create_table(map_table_options(
                "map_create",
                map_entries_schema(true),
                base_path,
            ))
            .await
            .expect("create table");

        assert_eq!(
            stored_schema_bytes(&catalog, "map_create").await,
            *map_entries_schema(false),
            "the persisted declaration must conform to the Arrow map layout, and only the entries nullability may change — every other field, type and metadata is carried across"
        );

        remove_test_db(&test_db);
    }

    /// A table whose stored declaration was persisted before that correction — by an earlier
    /// Spice, or by any path that wrote the producer's own declaration through — does not
    /// self-heal on its own: the rule that keeps a stored schema canonical across a
    /// nullability difference is exactly what holds the illegal declaration in place. Reading
    /// it back repairs it, which costs no file rewrite because nullability lives in the type
    /// rather than in any buffer.
    #[tokio::test]
    async fn get_table_repairs_a_stored_nonconforming_map_entries_declaration() {
        let (_table_root, base_path) = test_table_root();
        let (catalog, test_db) = map_test_catalog("map_entries_legacy");
        catalog.init().await.expect("init catalog");

        catalog
            .create_table(map_table_options(
                "map_legacy",
                map_entries_schema(true),
                base_path,
            ))
            .await
            .expect("create table");

        store_legacy_declaration(&catalog, "map_legacy").await;

        assert_eq!(
            *catalog
                .get_table("map_legacy")
                .await
                .expect("get table")
                .schema,
            *map_entries_schema(false),
            "a stored declaration that violates the Arrow map layout must be repaired on read"
        );

        remove_test_db(&test_db);
    }

    /// The user-visible consequence of the two mechanisms together. A source that reports the
    /// conforming declaration — which is what every Arrow decode point now hands over — against
    /// a table stored under the illegal one is not a configuration change and must not be
    /// treated as one: the schema difference is a nullability tighten, which keeps the stored
    /// schema canonical, so the correction would never reach the table and the column would
    /// stay unreadable for the life of the accelerator.
    #[tokio::test]
    async fn a_conforming_source_schema_is_not_a_configuration_change_against_a_stored_one() {
        let (_table_root, base_path) = test_table_root();
        let (catalog, test_db) = map_test_catalog("map_entries_revalidate");
        catalog.init().await.expect("init catalog");

        let table_id = catalog
            .create_table(map_table_options(
                "map_revalidate",
                map_entries_schema(true),
                base_path.clone(),
            ))
            .await
            .expect("create table");

        store_legacy_declaration(&catalog, "map_revalidate").await;

        let reopened = catalog
            .create_table(map_table_options(
                "map_revalidate",
                map_entries_schema(false),
                base_path,
            ))
            .await
            .expect("reopening the table with the conforming declaration must not be refused");
        assert_eq!(
            reopened, table_id,
            "the table must be reopened rather than treated as reconfigured"
        );
        assert_eq!(
            *catalog
                .get_table("map_revalidate")
                .await
                .expect("get table")
                .schema,
            *map_entries_schema(false),
            "the reopened table must be planned against a readable declaration"
        );

        remove_test_db(&test_db);
    }

    /// Why the conform sits at the *entry* of `create_table` rather than where the schema is
    /// serialized: `options.schema` is compared against the stored one long before anything is
    /// persisted, by `configuration_matches` — which is not the widening classifier and does
    /// not normalize. Handed the producer's own declaration it reports a reconfiguration, so a
    /// producer that never stops sending it would look like one on every load.
    #[tokio::test]
    async fn configuration_matching_does_not_normalize_a_map_entries_declaration() {
        let (_table_root, base_path) = test_table_root();
        let (catalog, test_db) = map_test_catalog("map_entries_requested");
        catalog.init().await.expect("init catalog");

        catalog
            .create_table(map_table_options(
                "map_requested",
                map_entries_schema(false),
                base_path.clone(),
            ))
            .await
            .expect("create table");

        // The source still declares `entries` nullable, as it did before the ingress
        // correction reached it.
        let raw = map_table_options("map_requested", map_entries_schema(true), base_path.clone());
        assert!(
            matches!(
                catalog
                    .validate_existing_table_configuration("map_requested", &raw)
                    .await,
                Err(CatalogError::ChangedConfiguration { .. })
            ),
            "this comparison is what the entry-of-create_table conform exists to get ahead of"
        );

        // Conformed first — which is what `create_table` does — it is not a change at all.
        let conformed = map_table_options("map_requested", map_entries_schema(false), base_path);
        catalog
            .validate_existing_table_configuration("map_requested", &conformed)
            .await
            .expect("a declaration the Arrow map layout forbids is not a configuration change");

        remove_test_db(&test_db);
    }

    /// The repair touches map entries and nothing else: a schema carrying no `MAP` — including
    /// its field and schema metadata, which Cayenne stores and compares — round-trips
    /// unchanged, so nothing else in the stored declaration moves under it.
    #[tokio::test]
    async fn a_schema_without_a_map_round_trips_unchanged() {
        let (_table_root, base_path) = test_table_root();
        let (catalog, test_db) = map_test_catalog("map_entries_untouched");
        catalog.init().await.expect("init catalog");

        let mut field_metadata = HashMap::new();
        field_metadata.insert("unit".to_string(), "bytes".to_string());
        let mut schema_metadata = HashMap::new();
        schema_metadata.insert("origin".to_string(), "test".to_string());
        let schema = Arc::new(arrow_schema::Schema::new_with_metadata(
            vec![
                arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
                arrow_schema::Field::new("size", arrow_schema::DataType::Int64, true)
                    .with_metadata(field_metadata),
            ],
            schema_metadata,
        ));

        catalog
            .create_table(map_table_options(
                "map_untouched",
                Arc::clone(&schema),
                base_path,
            ))
            .await
            .expect("create table");

        assert_eq!(
            stored_schema_bytes(&catalog, "map_untouched").await,
            *schema
        );
        assert_eq!(
            *catalog
                .get_table("map_untouched")
                .await
                .expect("get table")
                .schema,
            *schema
        );

        remove_test_db(&test_db);
    }

    /// Options that reopen the table [`catalog_with_table`] created, unchanged
    /// but for what a mismatch may do.
    fn reopen_options(
        table_name: &str,
        base_path: &str,
        settings_change: SettingsChangeAction,
    ) -> CreateTableOptions {
        CreateTableOptions {
            table_name: table_name.to_string(),
            schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "id",
                arrow_schema::DataType::Int64,
                false,
            )])),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.to_string(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig {
                settings_change,
                ..crate::metadata::VortexConfig::default()
            },
        }
    }

    /// A table whose current snapshot holds `a.vortex` (10 bytes) and
    /// `b.vortex` (20 bytes), both recorded in the metastore's manifest. Returns
    /// the catalog, the table root's base path, the snapshot directory, and the
    /// guards that keep the database and table root alive.
    async fn table_with_stored_files(
        table_name: &str,
    ) -> (
        CayenneCatalog,
        String,
        std::path::PathBuf,
        tempfile::TempDir,
        tempfile::TempDir,
    ) {
        table_with_stored_files_keyed_on(table_name, &[]).await
    }

    /// [`table_with_stored_files`] with a primary key, as a table with protected
    /// snapshots has.
    async fn table_with_stored_files_keyed_on(
        table_name: &str,
        primary_key: &[&str],
    ) -> (
        CayenneCatalog,
        String,
        std::path::PathBuf,
        tempfile::TempDir,
        tempfile::TempDir,
    ) {
        let (catalog, table_id, snapshot_id, db_dir, table_root) =
            catalog_with_table_keyed_on(table_name, primary_key).await;
        let base_path = table_root
            .path()
            .to_str()
            .expect("the temporary table root is a UTF-8 path")
            .to_owned();
        let table = catalog.get_table(table_name).await.expect("get table");
        let snapshot_dir = std::path::PathBuf::from(&table.path)
            .join(&table_id)
            .join(&snapshot_id);
        std::fs::create_dir_all(&snapshot_dir).expect("create the snapshot directory");
        let mut manifest = Vec::new();
        for (name, size) in [("a.vortex", 10_usize), ("b.vortex", 20)] {
            std::fs::write(snapshot_dir.join(name), vec![0_u8; size]).expect("write a data file");
            manifest.push(SnapshotFile {
                table_id: table_id.clone(),
                snapshot_id: snapshot_id.clone(),
                file_path: name.to_string(),
                row_count: 1,
                file_size_bytes: i64::try_from(size).expect("small size"),
                min_sequence: 0,
                max_sequence: 0,
                digest: None,
                e_tag: None,
                recorded_statistics: None,
                partition_values: None,
                sketch_pending: false,
                layout: None,
            });
        }
        catalog
            .replace_snapshot_files(&table_id, &snapshot_id, &manifest)
            .await
            .expect("record the manifest");
        (catalog, base_path, snapshot_dir, db_dir, table_root)
    }

    const EVERY_SETTINGS_CHANGE: [SettingsChangeAction; 3] = [
        SettingsChangeAction::KeepStored,
        SettingsChangeAction::HoldUntilSourceReadable,
        SettingsChangeAction::Rebuild,
    ];

    /// A restart that finds every recorded file in place opens the table as it
    /// was, whatever a mismatch would have done.
    #[tokio::test]
    async fn reopening_a_table_whose_files_match_its_manifest_keeps_it() {
        let (catalog, base_path, _snapshot_dir, _db, _root) =
            table_with_stored_files("healthy").await;
        let table_id = catalog
            .get_table("healthy")
            .await
            .expect("get table")
            .table_id;
        for settings_change in EVERY_SETTINGS_CHANGE {
            let reopened = catalog
                .create_table(reopen_options("healthy", &base_path, settings_change))
                .await
                .unwrap_or_else(|error| {
                    panic!("a healthy reopen with {settings_change:?} failed: {error}")
                });
            assert_eq!(reopened, table_id, "{settings_change:?}");
        }
    }

    /// Regression test: a data file deleted between restarts used to leave the
    /// table serving the rows the other files hold, with nothing logged.
    #[tokio::test]
    async fn reopening_a_table_missing_a_data_file_rebuilds_it_when_it_can() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files("one_missing").await;
        std::fs::remove_file(snapshot_dir.join("b.vortex")).expect("delete a data file");

        let error = catalog
            .create_table(reopen_options(
                "one_missing",
                &base_path,
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect_err("a table missing a data file is rebuilt");
        let CatalogError::StoredDataFilesRequireRebuild { table_name, damage } = &error else {
            panic!("expected StoredDataFilesRequireRebuild, got {error:?}");
        };
        assert_eq!(table_name, "one_missing");
        assert!(
            damage.starts_with("1 of the 2 data files the metastore records in '")
                && damage.ends_with("' are missing: b.vortex"),
            "{damage}"
        );

        let error = catalog
            .create_table(reopen_options(
                "one_missing",
                &base_path,
                SettingsChangeAction::HoldUntilSourceReadable,
            ))
            .await
            .expect_err("a held table missing a data file is not served");
        assert!(
            matches!(error, CatalogError::StoredDataFilesDamaged { .. }),
            "{error:?}"
        );

        // The manifest may name a file the table no longer holds, so a table that
        // cannot be rebuilt keeps serving, with a warning.
        catalog
            .create_table(reopen_options(
                "one_missing",
                &base_path,
                SettingsChangeAction::KeepStored,
            ))
            .await
            .expect("a table that cannot be rebuilt still opens");
    }

    /// Regression test: a deleted data directory used to leave the table
    /// serving no rows, with nothing logged.
    #[tokio::test]
    async fn reopening_a_table_whose_snapshot_directory_is_gone_does_not_serve_it() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files("dir_missing").await;
        std::fs::remove_dir_all(&snapshot_dir).expect("delete the snapshot directory");

        let error = catalog
            .create_table(reopen_options(
                "dir_missing",
                &base_path,
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect_err("a table without its snapshot directory is rebuilt");
        let CatalogError::StoredDataFilesRequireRebuild { damage, .. } = &error else {
            panic!("expected StoredDataFilesRequireRebuild, got {error:?}");
        };
        assert!(
            damage.starts_with("its snapshot directory '")
                && damage
                    .ends_with("' is missing, with the 2 data files the metastore records for it"),
            "{damage}"
        );

        for settings_change in [
            SettingsChangeAction::HoldUntilSourceReadable,
            SettingsChangeAction::KeepStored,
        ] {
            let error = catalog
                .create_table(reopen_options("dir_missing", &base_path, settings_change))
                .await
                .expect_err("a table without its snapshot directory is not served");
            assert!(
                matches!(error, CatalogError::StoredDataFilesDamaged { .. }),
                "{settings_change:?}: {error:?}"
            );
        }
    }

    /// Leaves under `table_dir` what a flush of the write buffer leaves when it
    /// stops between its commit and the move of its files: its WAL, naming
    /// `files` (name and size) for `target_snapshot`, and the files beside it.
    fn stage_flush_files(
        table_dir: &std::path::Path,
        target_snapshot: &str,
        files: &[(&str, usize)],
    ) {
        let write_dir = table_dir
            .join(crate::provider::constants::STAGING_DIR_NAME)
            .join(format!("flush-into-{target_snapshot}"));
        std::fs::create_dir_all(&write_dir).expect("create the flush's staging directory");
        let wal = crate::provider::staging_wal::StagingWal {
            table_name: "stored".to_string(),
            target_snapshot: target_snapshot.to_string(),
            target_kind: crate::provider::staging_wal::StagingWalTargetKind::CurrentSnapshot,
            staged_files: files.iter().map(|(name, _)| (*name).to_string()).collect(),
            created_at: "2026-01-01T00:00:00Z".to_string(),
            replaces_inlined: vec!["an-inline-entry".to_string()],
            commits_in_manifest: true,
        };
        std::fs::write(
            write_dir.join(crate::provider::constants::STAGING_WAL_FILENAME),
            serde_json::to_vec(&wal).expect("encode the staging WAL"),
        )
        .expect("write the staging WAL");
        for (name, size) in files {
            std::fs::write(write_dir.join(name), vec![0_u8; *size]).expect("stage a data file");
        }
    }

    /// A recorded file that is not in its snapshot's directory is not missing
    /// when a flush left it staged for the current snapshot, where the table's
    /// recovery moves it from. Recovery moves a flush's file into no other
    /// snapshot, so the same staging for a protected snapshot leaves that
    /// snapshot's file missing.
    #[tokio::test]
    async fn a_file_a_flush_staged_counts_for_the_current_snapshot_alone() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files_keyed_on("staged_flush", &["id"]).await;
        let keyed = |settings_change| CreateTableOptions {
            primary_key: vec!["id".to_string()],
            ..reopen_options("staged_flush", &base_path, settings_change)
        };
        let table = catalog.get_table("staged_flush").await.expect("get table");
        let table_dir = snapshot_dir
            .parent()
            .expect("the snapshot directory has a table directory");

        std::fs::remove_file(snapshot_dir.join("b.vortex")).expect("remove a current file");
        stage_flush_files(table_dir, &table.current_snapshot_id, &[("b.vortex", 20)]);
        for settings_change in EVERY_SETTINGS_CHANGE {
            catalog
                .create_table(keyed(settings_change))
                .await
                .unwrap_or_else(|error| {
                    panic!("{settings_change:?}: a file staged for the current snapshot is not missing: {error}")
                });
        }

        // Recovery finishes that flush: its file is in the snapshot, and its
        // staging is gone.
        let flush_dir = table_dir
            .join(crate::provider::constants::STAGING_DIR_NAME)
            .join(format!("flush-into-{}", table.current_snapshot_id));
        std::fs::rename(flush_dir.join("b.vortex"), snapshot_dir.join("b.vortex"))
            .expect("move the staged file into the snapshot");
        std::fs::remove_dir_all(&flush_dir).expect("remove the flush's staging");

        let protected_id = "protected-snapshot";
        catalog
            .set_snapshot_sequence(&table.table_id, protected_id, 7, None)
            .await
            .expect("register the protected snapshot");
        catalog
            .replace_snapshot_files(
                &table.table_id,
                protected_id,
                &[SnapshotFile {
                    table_id: table.table_id.clone(),
                    snapshot_id: protected_id.to_string(),
                    file_path: "p.vortex".to_string(),
                    row_count: 1,
                    file_size_bytes: 5,
                    min_sequence: 7,
                    max_sequence: 7,
                    digest: None,
                    e_tag: None,
                    recorded_statistics: None,
                    partition_values: None,
                    sketch_pending: false,
                    layout: None,
                }],
            )
            .await
            .expect("record the protected manifest");
        std::fs::create_dir_all(table_dir.join(protected_id))
            .expect("create the protected snapshot's directory");
        stage_flush_files(table_dir, protected_id, &[("p.vortex", 5)]);

        let error = catalog
            .create_table(keyed(SettingsChangeAction::Rebuild))
            .await
            .expect_err("a file staged for a protected snapshot is missing from it");
        let CatalogError::StoredDataFilesRequireRebuild { damage, .. } = &error else {
            panic!("expected StoredDataFilesRequireRebuild, got {error:?}");
        };
        assert!(
            damage.starts_with("1 of the 1 data files the metastore records in '")
                && damage.contains(protected_id)
                && damage.ends_with("' are missing: p.vortex"),
            "{damage}"
        );
    }

    /// A staged file counts only when the table's recovery would open the
    /// table. Recovery refuses a table on a WAL at the top of its staging
    /// directory, on a WAL whose intact bytes it cannot parse, on a write
    /// whose target is no longer the current snapshot, and on a write with a
    /// file in neither its staging directory nor its target; and a staging
    /// path that is not a directory stages nothing. In each case the recorded
    /// file is missing, as it is without a staged copy.
    #[tokio::test]
    async fn a_staged_file_does_not_count_when_recovery_would_move_none() {
        for (table_name, block) in [
            (
                "blocked_by_top_wal",
                "a WAL at the top of the staging directory",
            ),
            ("blocked_by_unread_wal", "a WAL that does not parse"),
            (
                "blocked_by_old_target",
                "a write into a snapshot that is not current",
            ),
            (
                "blocked_by_lost_file",
                "a write with a file in neither place",
            ),
            ("blocked_by_file", "a staging path that is a file"),
        ] {
            let (catalog, base_path, snapshot_dir, _db, _root) =
                table_with_stored_files(table_name).await;
            let table = catalog.get_table(table_name).await.expect("get table");
            let table_dir = snapshot_dir
                .parent()
                .expect("the snapshot directory has a table directory");
            let staging_dir = table_dir.join(crate::provider::constants::STAGING_DIR_NAME);
            std::fs::remove_file(snapshot_dir.join("b.vortex")).expect("remove a current file");
            stage_flush_files(table_dir, &table.current_snapshot_id, &[("b.vortex", 20)]);
            catalog
                .create_table(reopen_options(
                    table_name,
                    &base_path,
                    SettingsChangeAction::Rebuild,
                ))
                .await
                .unwrap_or_else(|error| {
                    panic!("precondition ({block}): the staged file counts: {error}")
                });

            match block {
                "a WAL at the top of the staging directory" => {
                    // A WAL that reads, so that its place alone is what counts.
                    let flush_wal = staging_dir
                        .join(format!("flush-into-{}", table.current_snapshot_id))
                        .join(crate::provider::constants::STAGING_WAL_FILENAME);
                    std::fs::copy(
                        flush_wal,
                        staging_dir.join(crate::provider::constants::STAGING_WAL_FILENAME),
                    )
                    .expect("copy the flush's WAL to the top of the staging directory");
                }
                "a write into a snapshot that is not current" => {
                    let other_write = staging_dir.join("another-write");
                    std::fs::create_dir_all(&other_write)
                        .expect("create another write's directory");
                    std::fs::write(other_write.join("c.vortex"), [0_u8; 7])
                        .expect("stage the other write's file");
                    std::fs::write(
                        other_write.join(crate::provider::constants::STAGING_WAL_FILENAME),
                        serde_json::to_vec(&crate::provider::staging_wal::StagingWal {
                            table_name: "stored".to_string(),
                            target_snapshot: "an-earlier-snapshot".to_string(),
                            target_kind:
                                crate::provider::staging_wal::StagingWalTargetKind::CurrentSnapshot,
                            staged_files: vec!["c.vortex".to_string()],
                            created_at: "2026-01-01T00:00:00Z".to_string(),
                            replaces_inlined: vec![],
                            commits_in_manifest: false,
                        })
                        .expect("encode the other write's WAL"),
                    )
                    .expect("write the other write's WAL");
                }
                "a write with a file in neither place" => {
                    let other_write = staging_dir.join("another-write");
                    std::fs::create_dir_all(&other_write)
                        .expect("create another write's directory");
                    std::fs::write(
                        other_write.join(crate::provider::constants::STAGING_WAL_FILENAME),
                        serde_json::to_vec(&crate::provider::staging_wal::StagingWal {
                            table_name: "stored".to_string(),
                            target_snapshot: table.current_snapshot_id.clone(),
                            target_kind:
                                crate::provider::staging_wal::StagingWalTargetKind::CurrentSnapshot,
                            staged_files: vec!["lost.vortex".to_string()],
                            created_at: "2026-01-01T00:00:00Z".to_string(),
                            replaces_inlined: vec![],
                            commits_in_manifest: false,
                        })
                        .expect("encode the other write's WAL"),
                    )
                    .expect("write the other write's WAL");
                }
                "a WAL that does not parse" => {
                    let other_write = staging_dir.join("another-write");
                    std::fs::create_dir_all(&other_write)
                        .expect("create another write's directory");
                    std::fs::write(
                        other_write.join(crate::provider::constants::STAGING_WAL_FILENAME),
                        b"not a staging WAL",
                    )
                    .expect("write a WAL that does not parse");
                }
                _ => {
                    std::fs::remove_dir_all(&staging_dir).expect("remove the staging directory");
                    std::fs::write(&staging_dir, b"not a directory")
                        .expect("leave a file at the staging path");
                }
            }

            let error = catalog
                .create_table(reopen_options(
                    table_name,
                    &base_path,
                    SettingsChangeAction::Rebuild,
                ))
                .await
                .err()
                .unwrap_or_else(|| panic!("{block}: the recorded file is missing"));
            let CatalogError::StoredDataFilesRequireRebuild { damage, .. } = &error else {
                panic!("{block}: expected StoredDataFilesRequireRebuild, got {error:?}");
            };
            assert!(
                damage.starts_with("1 of the 2 data files the metastore records in '")
                    && damage.ends_with("' are missing: b.vortex"),
                "{block}: {damage}"
            );
        }
    }

    /// Another write's staging beside a flush's does not stop the flush's file
    /// counting when recovery handles that write: one whose files are all
    /// staged, and one whose files are already in the current snapshot.
    #[tokio::test]
    async fn a_staged_file_counts_beside_a_write_recovery_handles() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files("beside_a_write").await;
        let table = catalog
            .get_table("beside_a_write")
            .await
            .expect("get table");
        let table_dir = snapshot_dir
            .parent()
            .expect("the snapshot directory has a table directory");
        let staging_dir = table_dir.join(crate::provider::constants::STAGING_DIR_NAME);
        std::fs::remove_file(snapshot_dir.join("b.vortex")).expect("remove a current file");
        stage_flush_files(table_dir, &table.current_snapshot_id, &[("b.vortex", 20)]);
        for (write, staged_file) in [
            ("a-staged-append", "c.vortex"),
            ("a-moved-append", "a.vortex"),
        ] {
            let write_dir = staging_dir.join(write);
            std::fs::create_dir_all(&write_dir).expect("create the write's directory");
            if staged_file == "c.vortex" {
                std::fs::write(write_dir.join(staged_file), [0_u8; 7])
                    .expect("stage the write's file");
            }
            std::fs::write(
                write_dir.join(crate::provider::constants::STAGING_WAL_FILENAME),
                serde_json::to_vec(&crate::provider::staging_wal::StagingWal {
                    table_name: "stored".to_string(),
                    target_snapshot: table.current_snapshot_id.clone(),
                    target_kind:
                        crate::provider::staging_wal::StagingWalTargetKind::CurrentSnapshot,
                    staged_files: vec![staged_file.to_string()],
                    created_at: "2026-01-01T00:00:00Z".to_string(),
                    replaces_inlined: vec![],
                    commits_in_manifest: false,
                })
                .expect("encode the write's WAL"),
            )
            .expect("write the write's WAL");
        }
        for settings_change in EVERY_SETTINGS_CHANGE {
            catalog
                .create_table(reopen_options(
                    "beside_a_write",
                    &base_path,
                    settings_change,
                ))
                .await
                .unwrap_or_else(|error| {
                    panic!("{settings_change:?}: the flush's staged file counts: {error}")
                });
        }
    }

    /// A recorded file that was not in its snapshot a moment ago is found
    /// where a flush staged it, and in the snapshot again when the flush moved
    /// it in between the two looks, whether or not the staging listing still
    /// named it. A file at neither place is not found. A file found staged is
    /// read from the snapshot when the flush moved it in before the read.
    #[test]
    fn a_recorded_file_is_found_staged_or_moved_in() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let in_snapshot = dir.path().join("snapshot.vortex");
        let in_staging = dir.path().join("staged.vortex");
        let gone = dir.path().join("gone.vortex");
        std::fs::write(&in_snapshot, [0_u8; 3]).expect("write the moved-in file");
        std::fs::write(&in_staging, [0_u8; 4]).expect("write the staged file");

        let found = |staged: Option<&std::path::Path>, snapshot: &std::path::Path| {
            stat_staged_or_moved_in(
                staged.map(std::path::Path::to_path_buf),
                snapshot.to_path_buf(),
            )
            .map(|(path, metadata)| (path, metadata.len()))
            .map_err(|source| source.kind())
        };
        assert_eq!(
            found(Some(&in_staging), &gone),
            Ok((in_staging.clone(), 4)),
            "staged"
        );
        assert_eq!(
            found(None, &in_snapshot),
            Ok((in_snapshot.clone(), 3)),
            "moved in, and no longer staged when staging was listed"
        );
        assert_eq!(
            found(Some(&gone), &in_snapshot),
            Ok((in_snapshot.clone(), 3)),
            "moved in after staging was listed"
        );
        assert_eq!(
            found(Some(&gone), &gone),
            Err(std::io::ErrorKind::NotFound),
            "at neither place"
        );

        let read = |path: &std::path::Path, snapshot: &std::path::Path| {
            open_staged_or_moved_in(path, snapshot)
                .and_then(|mut file| {
                    let mut bytes = Vec::new();
                    std::io::Read::read_to_end(&mut file, &mut bytes).map(|_| bytes.len())
                })
                .map_err(|source| source.kind())
        };
        assert_eq!(read(&in_staging, &in_snapshot), Ok(4), "still staged");
        assert_eq!(
            read(&gone, &in_snapshot),
            Ok(3),
            "moved in after it was found staged"
        );
        assert_eq!(
            read(&gone, &gone),
            Err(std::io::ErrorKind::NotFound),
            "at neither place"
        );
    }

    /// A snapshot directory that is gone is not damage when a flush left every
    /// recorded file staged for the current snapshot: recovery creates the
    /// directory again and moves the files in. With one recorded file not
    /// staged, the directory is reported missing.
    #[tokio::test]
    async fn a_missing_snapshot_directory_is_not_damage_when_a_flush_staged_every_file() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files("staged_all").await;
        let table = catalog.get_table("staged_all").await.expect("get table");
        let table_dir = snapshot_dir
            .parent()
            .expect("the snapshot directory has a table directory");
        std::fs::remove_dir_all(&snapshot_dir).expect("delete the snapshot directory");

        stage_flush_files(table_dir, &table.current_snapshot_id, &[("b.vortex", 20)]);
        let error = catalog
            .create_table(reopen_options(
                "staged_all",
                &base_path,
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect_err("a recorded file that is neither in the snapshot nor staged is missing");
        let CatalogError::StoredDataFilesRequireRebuild { damage, .. } = &error else {
            panic!("expected StoredDataFilesRequireRebuild, got {error:?}");
        };
        assert!(
            damage.starts_with("its snapshot directory '")
                && damage
                    .ends_with("' is missing, with the 2 data files the metastore records for it"),
            "{damage}"
        );

        std::fs::remove_dir_all(table_dir.join(crate::provider::constants::STAGING_DIR_NAME))
            .expect("clear the staging directory");
        stage_flush_files(
            table_dir,
            &table.current_snapshot_id,
            &[("a.vortex", 10), ("b.vortex", 20)],
        );
        for settings_change in EVERY_SETTINGS_CHANGE {
            catalog
                .create_table(reopen_options("staged_all", &base_path, settings_change))
                .await
                .unwrap_or_else(|error| {
                    panic!("{settings_change:?}: every recorded file is staged for the current snapshot: {error}")
                });
        }
        assert!(
            !snapshot_dir.exists(),
            "the check creates nothing: the table's recovery creates the directory"
        );
    }

    /// Regression test: a data file whose bytes changed but whose size did not
    /// (bit rot, a partial overwrite, a bad restore) used to open as healthy and
    /// serve silently wrong aggregates, because only the size was compared.
    #[tokio::test]
    async fn reopening_a_table_with_a_same_size_damaged_data_file_does_not_serve_it() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files("same_size").await;
        let table = catalog.get_table("same_size").await.expect("get table");
        let mut manifest = catalog
            .get_snapshot_files(&table.table_id, &table.current_snapshot_id)
            .await
            .expect("read the manifest");
        for file in &mut manifest {
            let bytes =
                std::fs::read(snapshot_dir.join(&file.file_path)).expect("read a data file");
            file.digest = Some(crate::provider::file_digest::compute(&bytes));
        }
        catalog
            .replace_snapshot_files(&table.table_id, &table.current_snapshot_id, &manifest)
            .await
            .expect("record the digests");

        // Recorded digests that match open the table as it was.
        for settings_change in EVERY_SETTINGS_CHANGE {
            catalog
                .create_table(reopen_options("same_size", &base_path, settings_change))
                .await
                .unwrap_or_else(|error| {
                    panic!("a healthy reopen with {settings_change:?} failed: {error}")
                });
        }

        // Flip bytes in the middle of b.vortex, keeping its size.
        let path = snapshot_dir.join("b.vortex");
        let mut bytes = std::fs::read(&path).expect("read b.vortex");
        let size = bytes.len();
        for byte in &mut bytes[size / 3..size / 3 + 4] {
            *byte ^= 0xFF;
        }
        std::fs::write(&path, &bytes).expect("damage b.vortex");
        assert_eq!(
            std::fs::metadata(&path).expect("stat b.vortex").len(),
            u64::try_from(size).expect("small size")
        );

        let error = catalog
            .create_table(reopen_options(
                "same_size",
                &base_path,
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect_err("a table with a damaged data file is rebuilt");
        let CatalogError::StoredDataFilesRequireRebuild { table_name, damage } = &error else {
            panic!("expected StoredDataFilesRequireRebuild, got {error:?}");
        };
        assert_eq!(table_name, "same_size");
        assert!(
            damage.starts_with("1 of the 2 data files the metastore records in '")
                && damage.ends_with(
                    "' do not match the content digest recorded when they were written, so their bytes are damaged: b.vortex"
                ),
            "{damage}"
        );

        // Unlike a missing file, damaged bytes leave rows unreadable, so a table
        // that cannot be rebuilt is not served either.
        for settings_change in [
            SettingsChangeAction::HoldUntilSourceReadable,
            SettingsChangeAction::KeepStored,
        ] {
            let error = catalog
                .create_table(reopen_options("same_size", &base_path, settings_change))
                .await
                .expect_err("a table with a damaged data file is not served");
            assert!(
                matches!(error, CatalogError::StoredDataFilesDamaged { .. }),
                "{settings_change:?}: {error:?}"
            );
        }

        // `cayenne_integrity_checksums: false` opts out of the content check.
        let mut options = reopen_options("same_size", &base_path, SettingsChangeAction::Rebuild);
        options.vortex_config.data_file_digests = false;
        catalog
            .create_table(options)
            .await
            .expect("with digests off, only the size is compared");
    }

    /// Regression test: a truncated data file used to open, and fail only the
    /// queries that read it.
    #[tokio::test]
    async fn reopening_a_table_with_a_truncated_data_file_does_not_serve_it() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files("truncated").await;
        std::fs::write(snapshot_dir.join("a.vortex"), vec![0_u8; 4]).expect("truncate a file");

        let error = catalog
            .create_table(reopen_options(
                "truncated",
                &base_path,
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect_err("a table with a truncated file is rebuilt");
        let CatalogError::StoredDataFilesRequireRebuild { damage, .. } = &error else {
            panic!("expected StoredDataFilesRequireRebuild, got {error:?}");
        };
        assert!(
            damage.ends_with(
                "' differ in size from the metastore's record, so they are truncated or overwritten: a.vortex (4 bytes, recorded 10)"
            ),
            "{damage}"
        );

        let error = catalog
            .create_table(reopen_options(
                "truncated",
                &base_path,
                SettingsChangeAction::KeepStored,
            ))
            .await
            .expect_err("a table with a truncated file is not served");
        let message = error.to_string();
        assert!(
            message.starts_with("Failed to load table 'truncated': its acceleration does not match its Cayenne metastore (")
                && message.contains("restarting once with `mode: file_create`"),
            "{message}"
        );
    }

    /// Rows staged by CDC upserts and checkpoints live in protected snapshots
    /// that scans read alongside the current one, so losing a protected
    /// snapshot's directory is caught even when the current one is intact.
    #[tokio::test]
    async fn reopening_a_table_whose_protected_snapshot_is_gone_does_not_serve_it() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files_keyed_on("protected", &["id"]).await;
        let keyed = || CreateTableOptions {
            primary_key: vec!["id".to_string()],
            ..reopen_options("protected", &base_path, SettingsChangeAction::KeepStored)
        };
        let table = catalog.get_table("protected").await.expect("get table");
        let protected_id = "protected-snapshot";
        catalog
            .set_snapshot_sequence(&table.table_id, protected_id, 7, None)
            .await
            .expect("register the protected snapshot");
        catalog
            .replace_snapshot_files(
                &table.table_id,
                protected_id,
                &[SnapshotFile {
                    table_id: table.table_id.clone(),
                    snapshot_id: protected_id.to_string(),
                    file_path: "staged.vortex".to_string(),
                    row_count: 1,
                    file_size_bytes: 5,
                    min_sequence: 7,
                    max_sequence: 7,
                    digest: None,
                    e_tag: None,
                    recorded_statistics: None,
                    partition_values: None,
                    sketch_pending: false,
                    layout: None,
                }],
            )
            .await
            .expect("record the protected manifest");
        let protected_dir = snapshot_dir
            .parent()
            .expect("the snapshot directory has a table directory")
            .join(protected_id);
        assert!(!protected_dir.exists());
        // A missing-only mismatch in the current snapshot is tolerated on its own
        // (legacy retention left such rows), but must not hide the protected one.
        std::fs::remove_file(snapshot_dir.join("b.vortex")).expect("remove a current file");

        let error = catalog
            .create_table(keyed())
            .await
            .expect_err("a table missing a protected snapshot is not served");
        let message = error.to_string();
        assert!(
            message.contains(protected_id)
                && message
                    .contains("is missing, with the 1 data files the metastore records for it")
                && message.contains("1 of the 2 data files the metastore records in")
                && message.contains("b.vortex"),
            "{message}"
        );

        std::fs::create_dir_all(&protected_dir).expect("restore the protected snapshot");
        std::fs::write(protected_dir.join("staged.vortex"), vec![0_u8; 5])
            .expect("restore the staged file");
        catalog
            .create_table(keyed())
            .await
            .expect("a table whose protected snapshot is back reopens, warning about the missing current file");
    }

    /// A table path spelled as a `file:` URI names the same directory as the
    /// plain path, so its files are not reported missing.
    #[test]
    fn stored_snapshot_dir_reads_a_file_uri_table_path_as_a_local_path() {
        for table_path in [
            "/data/orders",
            "file:///data/orders",
            "file://localhost/data/orders",
        ] {
            assert_eq!(
                stored_snapshot_dir(table_path, "t", "s"),
                std::path::PathBuf::from("/data/orders/t/s"),
                "{table_path}"
            );
        }
    }

    /// Partition children reopen through `open`, not `create_table`, so they
    /// are checked on their own, as tables that are not rebuilt.
    #[tokio::test]
    async fn verifying_an_existing_table_refuses_unreadable_rows_and_tolerates_missing_files() {
        let (catalog, _base_path, snapshot_dir, _db, _root) =
            table_with_stored_files("child").await;
        catalog
            .verify_existing_stored_data_files("child", true)
            .await
            .expect("a table whose files are in place passes");

        std::fs::remove_file(snapshot_dir.join("b.vortex")).expect("remove a data file");
        catalog
            .verify_existing_stored_data_files("child", true)
            .await
            .expect("a table only missing files is kept, with a WARN");

        std::fs::write(snapshot_dir.join("a.vortex"), vec![0_u8; 3]).expect("truncate a file");
        let error = catalog
            .verify_existing_stored_data_files("child", true)
            .await
            .expect_err("a table with a truncated file is refused");
        assert!(
            matches!(error, CatalogError::StoredDataFilesDamaged { .. }),
            "{error:?}"
        );
    }

    /// Retention drops the manifest rows of the files it deletes, so a restart
    /// after it does not read them as lost.
    #[tokio::test]
    async fn removing_snapshot_files_drops_only_the_named_manifest_rows() {
        let (catalog, base_path, snapshot_dir, _db, _root) =
            table_with_stored_files("retained").await;
        let table = catalog.get_table("retained").await.expect("get table");
        std::fs::remove_file(snapshot_dir.join("a.vortex")).expect("retention deletes a file");
        catalog
            .remove_snapshot_files(
                &table.table_id,
                &table.current_snapshot_id,
                &["a.vortex".to_string(), "never-recorded.vortex".to_string()],
            )
            .await
            .expect("drop the manifest rows");
        let remaining: Vec<_> = catalog
            .get_snapshot_files(&table.table_id, &table.current_snapshot_id)
            .await
            .expect("read the manifest")
            .into_iter()
            .map(|file| file.file_path)
            .collect();
        assert_eq!(remaining, vec!["b.vortex".to_string()]);
        catalog
            .create_table(reopen_options(
                "retained",
                &base_path,
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect("a table retention trimmed opens as it is");
    }

    #[test]
    fn stored_file_damage_lists_a_bounded_number_of_files() {
        let damage = StoredFileDamage {
            snapshot_dir: std::path::PathBuf::from("/data/t/s"),
            recorded_files: 9,
            snapshot_dir_missing: false,
            missing: (0..7).map(|i| format!("{i}.vortex")).collect(),
            resized: vec![],
            corrupted: vec![],
        };
        assert_eq!(
            damage.to_string(),
            "7 of the 9 data files the metastore records in '/data/t/s' are missing: 0.vortex, 1.vortex, 2.vortex, 3.vortex, 4.vortex, and 2 more"
        );
        assert!(!damage.leaves_rows_unreadable());
    }
}
