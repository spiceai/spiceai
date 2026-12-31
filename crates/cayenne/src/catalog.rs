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

//! Trait abstraction for metadata catalog operations.
//!
//! This trait defines the interface for managing table metadata
//! and file references. `CayenneCatalog` implements it over the `SQLite`
//! metastore.

use super::metadata::{
    ColdTierFile, CreateTableOptions, DeleteFile, IndexRunRecord, InlinedData, InlinedDataStats,
    InlinedDelete, PartitionMetadata, SnapshotFile, SnapshotFileStatistics, TableMetadata,
    TableStatistics, TableStorageStats,
};
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use snafu::Snafu;
use std::collections::HashMap;
use std::sync::Arc;

fn catalog_not_arrived_message(location: &str) -> String {
    format!(
        "The accelerated datasets have not arrived in '{location}' yet. Check that replication into this location is running; the instance retries."
    )
}

/// Error type for catalog operations.
#[expect(missing_docs)]
#[derive(Debug, Snafu)]
pub enum CatalogError {
    /// The state location did not answer a read: a transport failure or a
    /// server error, as opposed to an answer that cannot be applied.
    #[snafu(display("{message}"))]
    LocationUnreachable {
        /// What the store reported.
        message: String,
        /// The failed request, kept so a caller can tell an unreachable
        /// location from one that refused the request.
        source: object_store::Error,
    },

    /// The copy has received the location's format record but no catalog head.
    #[snafu(display("{}", catalog_not_arrived_message(location)))]
    CatalogNotArrived { location: Arc<str> },

    /// The copy does not hold a complete version of this dataset yet: its
    /// log head or some of its files have not arrived.
    #[snafu(display(
        "Dataset '{dataset}' (cayenne) has no complete version in '{location}' yet. Check that replication into this location is running; the instance retries."
    ))]
    DatasetNotArrived { dataset: String, location: Arc<str> },

    /// Database error
    #[snafu(display("Database error: {message}"))]
    Database {
        /// Error message
        message: String,
    },

    /// Table not found
    #[snafu(display("Table not found: {table_name}"))]
    TableNotFound {
        /// Name of the table that was not found
        table_name: String,
    },

    /// Table already exists
    #[snafu(display("Table already exists: {table_name}"))]
    TableAlreadyExists {
        /// Name of the table that already exists
        table_name: String,
    },

    /// An instance could not read or renew a writer lease in the state location. Displays
    /// what the instance cannot do meanwhile, with the cause.
    #[snafu(display("{message}"))]
    WriterLeaseUnavailable {
        message: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Invalid operation
    #[snafu(display("Invalid operation: {message} {source}"))]
    InvalidOperation {
        /// Description of the invalid operation
        message: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Invalid operation (without underlying source error)
    #[snafu(display("Invalid operation: {message}"))]
    InvalidOperationNoSource {
        /// Description of the invalid operation
        message: String,
    },

    /// A read must wait for background reconciliation of an unknown commit.
    #[snafu(display("Invalid operation: {source}"))]
    StateRecoveryPending {
        source: util::retry_strategy::StateRecoveryError,
    },

    /// A compaction's commit found the table on a snapshot other than the one
    /// the compaction was built from.
    #[snafu(display(
        "Table {table_id} moved from snapshot {replaced} to {current} while it was compacted, so the compacted snapshot was not committed"
    ))]
    SnapshotReplaced {
        /// The table the compaction ran on
        table_id: String,
        /// The snapshot the compaction was built from
        replaced: String,
        /// The snapshot the table points at instead
        current: String,
    },

    /// A compaction's commit found that protected snapshots it folded into its
    /// output are no longer registered: another writer merged or removed them
    /// while it ran, so committing would register the folded rows twice.
    #[snafu(display(
        "Table {table_id} no longer registers {missing} of the {folded} protected snapshots it compacted, so the compacted snapshot was not committed"
    ))]
    ProtectedSnapshotsReplaced {
        /// The table the compaction ran on
        table_id: String,
        /// How many protected snapshots the compaction folded
        folded: usize,
        /// How many of them the catalog no longer registers
        missing: usize,
    },

    /// A rewrite's commit found that the snapshot it replaces names a file the
    /// rewrite did not read: a writer committed it into the snapshot after the
    /// rewrite read the snapshot's files, so the rewrite's output lacks its rows.
    #[snafu(display(
        "Snapshot {snapshot_id} of table {table_id} names file {file}, which its rewrite did not read, so the rewritten snapshot was not committed"
    ))]
    SnapshotFilesChanged {
        /// The table the rewrite ran on
        table_id: String,
        /// The snapshot the rewrite replaces
        snapshot_id: String,
        /// A file the snapshot names that the rewrite did not read
        file: String,
    },

    /// A change built from the table's earlier state lost to a change committed
    /// or buffered since: a compaction committed in place whose inputs or their
    /// deletes changed, or a position delete that names a data file such a
    /// compaction retired. Nothing was changed: a compaction picks again, and
    /// a write fails with this error, so its caller can retry it.
    #[snafu(display(
        "Failed to change {table}: another change to it landed first, so nothing was changed; retry the change. Cause: {guard}"
    ))]
    ChangeOvertaken {
        /// The table the change was for
        table_id: String,
        /// How the message names the table: its name in single quotes, or,
        /// once the catalog no longer names it, its id in backticks
        table: String,
        /// What the other change altered
        guard: String,
    },

    /// A datalake move's commit found a protected snapshot or an inline entry
    /// of the table that the move did not read: a writer committed it after the
    /// move read the table, so the move's output lacks its rows, and the commit
    /// would clear them.
    #[snafu(display(
        "Table {table_id} holds {state} {id}, which its datalake move did not read, so the move was not committed"
    ))]
    UnreadTableState {
        /// The table the move ran on
        table_id: String,
        /// What the move did not read
        state: ClearedTableState,
        /// Its id
        id: String,
    },

    /// A provider instance of the table that a reload has replaced asked for a
    /// change outside any write it admitted, after the writes it admitted had
    /// ended: the replacement has loaded the table's state, so the change
    /// would land beside it, unseen.
    #[snafu(display(
        "Table '{table_name}' was reloaded while this change ran, so the change was not committed"
    ))]
    TableReloaded {
        /// The table the change was for
        table_name: String,
    },

    /// IO error
    #[snafu(display("IO error: {source}"))]
    Io {
        /// The underlying IO error
        source: std::io::Error,
    },

    /// `SQLite` error
    #[snafu(transparent)]
    Sqlite {
        /// The underlying `SQLite` error
        source: rusqlite::Error,
    },

    /// Task join error
    #[snafu(transparent)]
    TaskJoin {
        /// The underlying task join error
        source: tokio::task::JoinError,
    },

    /// IO error (from `std::io::Error`)
    #[snafu(transparent)]
    IoError {
        /// The underlying IO error  
        source: std::io::Error,
    },

    /// An invalid operation caused by `source`, which stays reachable through
    /// [`std::error::Error::source`], so a caller can tell a store that could not be
    /// reached from a metastore that is invalid.
    #[snafu(display("Invalid operation: {source}"))]
    InvalidOperationCausedBy {
        /// The underlying error
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A request to the object store holding an object-native metastore failed:
    /// the store was unreachable, refused the request, or reported an error.
    #[snafu(display("{source}"))]
    ObjectStore {
        /// The underlying object store error
        source: object_store::Error,
    },

    /// Lock poisoning error
    #[snafu(display(
        "Lock poisoned during {operation}: a thread panicked while holding this lock. This indicates an internal error that requires restarting the runtime."
    ))]
    LockPoisoned {
        /// The operation that failed due to lock poisoning
        operation: String,
    },

    #[snafu(display("Invalid database path: {path}"))]
    InvalidDatabasePath { path: String },

    #[snafu(display("The function '{function}' is not implemented"))]
    NotImplemented { function: String },

    #[snafu(display(
        "Cayenne metadata schema mismatch for table '{table}'. The metadata database format has changed and is incompatible with this version. To continue, clear your acceleration data (delete the Cayenne metadata directory) so it can be recreated. Existing accelerated data will be re-synced from the source. A `sink` or `otlp` dataset has no source, so clearing deletes its rows: run the version of Spice that wrote them instead, or restore a backup."
    ))]
    SchemaMismatch { table: String },

    #[snafu(display(
        "Cayenne acceleration metadata was written by a newer version of Spice (metadata schema version {found}, this build supports up to {supported}). Opening it with this build could silently drop rows from query results. Upgrade Spice to a build that supports metadata schema version {found} or newer, or clear the Cayenne acceleration data (delete the Cayenne metadata directory) so it can be recreated from the source. A `sink` or `otlp` dataset has no source, so clearing deletes its rows: upgrade Spice instead, or restore a backup. See: https://spiceai.org/docs/components/data-accelerators"
    ))]
    IncompatibleSchemaVersion { found: i64, supported: i64 },

    #[snafu(display(
        "Deletion vectors require non-negative row IDs, found negative values: {row_ids}"
    ))]
    NegativeRowId { row_ids: String },

    #[snafu(display("Failed to get catalog table. {source}"))]
    FailedToGetTable { source: Box<CatalogError> },

    #[snafu(display("Failed to get current snapshot. {source}"))]
    FailedToGetCurrentSnapshot { source: Box<CatalogError> },

    #[snafu(display("Failed to set current snapshot. {source}"))]
    FailedToSetCurrentSnapshot { source: Box<CatalogError> },

    #[snafu(display("Failed to create catalog table. {source}"))]
    FailedToCreateTable { source: Box<CatalogError> },

    #[snafu(display("Failed to add delete file. {source}"))]
    FailedToAddDeleteFile { source: Box<CatalogError> },

    #[snafu(display("Failed to get delete files for table. {source}"))]
    FailedToGetTableDeleteFiles { source: Box<CatalogError> },

    #[snafu(display("Failed to add partition. {source}"))]
    FailedToAddPartition { source: Box<CatalogError> },

    #[snafu(display("Failed to get partitions. {source}"))]
    FailedToGetPartitions { source: Box<CatalogError> },

    #[snafu(display("Failed to get partition. {source}"))]
    FailedToGetPartition { source: Box<CatalogError> },

    #[snafu(display(
        "Multiple partitions found for table ID {table_id} and partition value '{partition_value}'"
    ))]
    InvalidPartitionCount {
        table_id: i64,
        partition_value: String,
    },

    #[snafu(display("Failed to update partition stats. {source}"))]
    FailedToUpdatePartitionStats { source: Box<CatalogError> },

    #[snafu(display("Failed to get partition stats. {source}"))]
    FailedToGetPartitionStats { source: Box<CatalogError> },

    #[snafu(display("Failed to get partition data files. {source}"))]
    FailedToGetPartitionDataFiles { source: Box<CatalogError> },

    /// The connection string names a scheme the metastore does not open. Only
    /// `sqlite://` (or a bare path) is accepted, so a stray scheme fails here
    /// rather than becoming part of a relative file path.
    #[snafu(display(
        "Cayenne metastore connection strings must use 'sqlite://' or a bare path, but found '{scheme}://'"
    ))]
    UnsupportedMetastoreScheme { scheme: String },

    /// Constraint violation (e.g., unique constraint, foreign key constraint)
    /// Used for handling concurrent insert conflicts.
    #[snafu(display("Constraint violation: {message}"))]
    ConstraintViolation {
        /// Details about the constraint that was violated
        message: String,
    },

    /// Invalid partition metadata (e.g., mismatched columns/values count, empty partition)
    /// This prevents persisting malformed partition data that could cause incorrect query results.
    #[snafu(display("Invalid partition metadata: {message}"))]
    InvalidPartitionMetadata {
        /// Description of why the partition metadata is invalid
        message: String,
    },

    #[snafu(display(
        "Table '{table_name}' already exists with different configuration. Delete the acceleration, and try again."
    ))]
    ChangedConfiguration { table_name: String },

    /// The table's stored rows were written under settings the requested ones change
    /// the meaning of (see [`crate::metadata::SettingsChangeAction`]), and the caller
    /// asked for such a table to be rebuilt rather than kept. Worded as the cause clause
    /// the caller's message embeds.
    #[snafu(display(
        "the existing acceleration of dataset '{table_name}' was built with settings it cannot adopt in place ({changes})"
    ))]
    SettingsChangeRequiresRebuild { table_name: String, changes: String },

    /// The data files of the table's current snapshot do not match the files the
    /// metastore records for it (a file is missing, has a different size, or the
    /// snapshot directory is gone), and the caller asked for such a table to be
    /// rebuilt from the source ([`crate::metadata::SettingsChangeAction::Rebuild`]).
    /// Worded as the cause clause the caller's message embeds.
    #[snafu(display(
        "the existing acceleration of dataset '{table_name}' does not match its Cayenne metastore ({damage})"
    ))]
    StoredDataFilesRequireRebuild { table_name: String, damage: String },

    /// The data files of the table's current snapshot do not match the files the
    /// metastore records for it, and the table cannot be rebuilt from the source
    /// now, so serving it would answer queries with missing rows or fail them.
    #[snafu(display(
        "Failed to load table '{table_name}': its acceleration does not match its Cayenne metastore ({damage}), so it cannot be served. {remedy}"
    ))]
    StoredDataFilesDamaged {
        table_name: String,
        damage: String,
        remedy: String,
    },

    /// A table a Cayenne catalog reloads has data files that do not match the
    /// files the metastore records for it, so serving it would answer queries
    /// with wrong or missing rows. A catalog table has no source to reload from.
    #[snafu(display(
        "Cayenne catalog table '{table_name}' is not loaded: its data files do not match its Cayenne metastore ({damage}). Restore the table's data files and restart the runtime, or drop and recreate the table; a catalog table has no source to reload it from."
    ))]
    CatalogTableDataFilesDamaged { table_name: String, damage: String },

    #[snafu(display(
        "Failed to load table {table_name}: the datalake location changed from '{stored}' to '{configured}' while published datalake files exist. Revert 'cayenne_datalake_location' to '{stored}', or delete the acceleration and re-register the dataset to publish to the new location."
    ))]
    ColdTierLocationChanged {
        table_name: String,
        stored: String,
        configured: String,
    },

    #[snafu(display(
        "Failed to load table '{table_name}': it was created with 'cayenne_pk_conflict_detection: none', so it can hold more than one row per primary key, and the setting is now 'auto'. An existing table keeps the setting it was created with. To rebuild it from the source with one row per primary key, restart once with 'acceleration.mode: file_create', and with 'write_mode: write_through' if the dataset uses 'write_mode: write_back', then set both back. Rows that exist only in the acceleration are not kept."
    ))]
    PkConflictDetectionEnabledOnExistingTable { table_name: String },

    /// The dataset's copy in a shared state location was built from a different
    /// definition than the one requested (see [`crate::DatasetDefinition`]): opening it
    /// would serve, and then write, one definition's rows in another's copy.
    #[snafu(display(
        "Failed to load dataset '{table_name}' (cayenne): its copy in the state location '{location}' was built from a different definition ({changes}), so this instance neither serves nor writes it rather than mix rows from two definitions in one copy. Revert the change. To replace the copy, restart once with `acceleration.mode: file_create` while no other Spice instance serves the dataset, which rebuilds it from the source for every instance on the location; to keep both copies, give this Spicepod its own `runtime.state.location`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    DefinitionChanged {
        table_name: String,
        location: String,
        changes: String,
    },

    /// [`Self::PkConflictDetectionEnabledOnExistingTable`] for a table the caller would
    /// rebuild, but holds until its source can be read
    /// (`SettingsChangeAction::HoldUntilSourceReadable`): the stored rows cannot be
    /// served under the check meanwhile.
    #[snafu(display(
        "Failed to load table '{table_name}': it was created with 'cayenne_pk_conflict_detection: none', so it can hold more than one row per primary key, and the setting is now 'auto'. Applying 'auto' rebuilds the table from its source, which cannot be read on the table's schema yet. To keep using the existing data, set 'cayenne_pk_conflict_detection' back to 'none'. To apply 'auto', restart once the source is reachable and any change to its schema is resolved (revert it, or set 'on_schema_change' to adopt it). See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    PkConflictDetectionChangeHeld { table_name: String },

    /// The table's partitions were written under different `partition_by` expressions
    /// than the requested ones, and the caller keeps such a table rather than rebuilding
    /// it. Its partitions cannot be served under the requested expressions, whose pruning
    /// would skip rows, so the open is refused. The Cayenne accelerator reports this as
    /// its own partitioning error, which names the data directories to rebuild from.
    #[snafu(display(
        "Failed to load table '{table_name}': its acceleration data was written partitioned by [{}], but `partition_by` is now [{}], and Cayenne does not re-partition existing acceleration data. Restore the `partition_by` it was written with, or rebuild the acceleration from its source. See: https://spiceai.org/docs/features/data-acceleration/partitioning",
        crate::metadata::stored_partition_by_entries(stored, stored_labels).join(", "),
        requested.iter().map(|expression| crate::metadata::yaml_string(expression)).collect::<Vec<_>>().join(", ")
    ))]
    PartitionExpressionsChanged {
        table_name: String,
        /// The expressions the stored partitions were written with.
        stored: Vec<String>,
        /// The labels the stored partitions record, one per expression in `stored`;
        /// empty when they are not known one to one (the table has no partitions).
        stored_labels: Vec<String>,
        /// The requested `partition_by` expressions.
        requested: Vec<String>,
    },

    #[snafu(display(
        "Table '{table_name}' metadata is invalid or corrupted. Delete the acceleration, and try again. {source}"
    ))]
    InvalidMetadata {
        table_name: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// Result type for catalog operations.
pub type CatalogResult<T> = std::result::Result<T, CatalogError>;

/// The durable deletion state a warm-to-datalake promotion keeps; see
/// [`MetadataCatalog::commit_overwrite_to_cold`].
#[derive(Debug, Clone, Copy)]
pub enum ColdTombstoneKeep<'a> {
    /// Clear all of it: no tombstone can hide a row of any datalake file.
    Nothing,
    /// Keep every key-based delete file and insert record whose sequence is
    /// above this one, and clear the rest.
    Above(i64),
    /// Replace every key-based delete file with `delete_files` — the tombstones
    /// that may still hide a datalake row, rewritten into files of their own —
    /// and keep the insert records whose sequence is above
    /// `insert_records_above`.
    Rewritten {
        /// The rewritten key-based delete files to register.
        delete_files: &'a [DeleteFile],
        /// Insert records at or below this sequence are cleared.
        insert_records_above: i64,
    },
}

/// The data files a delete takes out of a snapshot whole, because it deletes
/// every row they hold. Each path is a row of the snapshot's manifest, as
/// [`MetadataCatalog::get_snapshot_files`] returns it.
#[derive(Debug, Clone, Default)]
pub struct RemovedDataFiles {
    /// The snapshot the files leave, which must still be the table's current one.
    pub snapshot_id: String,
    /// The manifest paths of the files.
    pub paths: Vec<String>,
}

impl RemovedDataFiles {
    /// Whether no file is removed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }
}

/// Snapshot sequence metadata to commit atomically with a related catalog mutation.
#[derive(Debug, Clone)]
pub struct SnapshotSequenceCommit {
    /// Snapshot id whose sequence should be recorded.
    pub snapshot_id: String,
    /// Sequence number assigned to the snapshot.
    pub sequence_number: i64,
}

/// Where a table's [`DataWriteGate`] stands after a suspension
/// ([`DataWriteGate::after_suspension`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterSuspension {
    /// Writes are still suspended for a late lease renewal.
    Suspended,
    /// The renewal landed: the table writes again.
    Resumed,
    /// The table never writes again.
    Ended,
}

/// Whether an instance may write a table's data files; shared by the table and
/// the metastore log that decides it, so the table sees a change of writer at
/// once. See [`MetadataCatalog::data_write_gate`].
///
/// Under a writer lease the gate closes a twelfth of the lease early on a
/// clock that counts through host suspend ([`Self::hold_until_boot_ns`]): an
/// instance that cannot renew its lease sends no data write once another
/// instance could judge the lease lapsed and
/// take over, even if it never learns it was replaced.
///
/// Each time the instance becomes the writer again the gate's generation
/// rises. A table binds the generation it opened at ([`Self::for_table`]), so
/// a table whose state was seeded before another instance wrote the dataset
/// refuses writes until it is opened again from the committed state: its
/// sequence numbers and key sets would otherwise be stale.
#[derive(Clone, Debug)]
pub struct DataWriteGate {
    state: std::sync::Arc<GateState>,
    /// The generation a table's gate was bound at; `None` for the log's own.
    bound: Option<u64>,
    /// How many suspensions the gate had begun when this table's gate was
    /// bound ([`Self::suspended_since_bound`]).
    bound_suspensions: u64,
    read_only: bool,
}

#[derive(Debug)]
struct GateState {
    /// [`GATE_OPEN`], [`GATE_SUSPENDED`] or [`GATE_CLOSED`], one value, so a
    /// single read tells whether writes are allowed and whether a refusal is
    /// a suspension.
    phase: std::sync::atomic::AtomicU8,
    /// How many times writes stopped for a late lease renewal: suspensions
    /// [`DataWriteGate::suspend`] began, and writes an open gate refused
    /// because its deadline had passed before the suspension began.
    suspensions: std::sync::atomic::AtomicU64,
    generation: std::sync::atomic::AtomicU64,
    /// Writes are refused from this boot-clock deadline on, a twelfth of the
    /// lease early; the clock counts through host suspend on Linux and macOS.
    /// `u64::MAX` means no deadline.
    valid_until_ns: std::sync::atomic::AtomicU64,
    /// Whether this instance writes the table, for whoever waits for a change
    /// of writer. A suspension shows here only once it is published.
    changes: tokio::sync::watch::Sender<bool>,
    /// Which instance writes the table and which this one is, for a leased
    /// log ([`DataWriteGate::name_writers`]), so a refusal can name the writer.
    names: std::sync::OnceLock<WriterNames>,
}

/// The gate allows writes.
const GATE_OPEN: u8 = 0;
/// Writes were refused by [`DataWriteGate::suspend`], not by a change of
/// writer: allowing them again keeps the generation.
const GATE_SUSPENDED: u8 = 1;
/// Writes are refused until the gate opens at a new generation.
const GATE_CLOSED: u8 = 2;

#[derive(Debug)]
struct WriterNames {
    /// The instance the lease names as the writer; `None` while not known.
    writer: tokio::sync::watch::Receiver<Option<std::sync::Arc<str>>>,
    /// This instance's identity in the lease.
    own: std::sync::Arc<str>,
}

impl DataWriteGate {
    fn with(allowed: bool) -> Self {
        Self {
            state: std::sync::Arc::new(GateState {
                phase: std::sync::atomic::AtomicU8::new(if allowed {
                    GATE_OPEN
                } else {
                    GATE_CLOSED
                }),
                suspensions: std::sync::atomic::AtomicU64::new(0),
                generation: std::sync::atomic::AtomicU64::new(0),
                valid_until_ns: std::sync::atomic::AtomicU64::new(u64::MAX),
                changes: tokio::sync::watch::Sender::new(allowed),
                names: std::sync::OnceLock::new(),
            }),
            bound: None,
            bound_suspensions: 0,
            read_only: false,
        }
    }

    /// A gate that allows writes: the instance writes the table.
    #[must_use]
    pub fn open() -> Self {
        Self::with(true)
    }

    /// A gate that refuses writes: another instance writes the table.
    #[must_use]
    pub fn closed() -> Self {
        Self::with(false)
    }

    pub(crate) fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// This instance never writes the table. A closed gate can open when
    /// the instance becomes the writer.
    pub(crate) fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// This gate for a table opening now: it allows writes only while the
    /// instance stays the writer it is at this generation.
    #[must_use]
    pub fn for_table(&self) -> Self {
        Self {
            state: std::sync::Arc::clone(&self.state),
            bound: Some(
                self.state
                    .generation
                    .load(std::sync::atomic::Ordering::Acquire),
            ),
            bound_suspensions: self.suspensions_before_now(),
            read_only: self.read_only,
        }
    }

    /// The suspension count a table bound now starts from: one fewer while a
    /// suspension is under way, so the table counts that suspension as its
    /// own. The count is read before the phase, which [`Self::suspend`] sets
    /// before it counts, so a suspension that begins meanwhile is counted.
    fn suspensions_before_now(&self) -> u64 {
        use std::sync::atomic::Ordering;
        let suspensions = self.state.suspensions.load(Ordering::Acquire);
        if self.state.phase.load(Ordering::Acquire) == GATE_SUSPENDED {
            suspensions.wrapping_sub(1)
        } else {
            suspensions
        }
    }

    /// Follow whether this instance writes the table: `true` while it does.
    /// Changes when another instance takes it over, this one does, or a
    /// suspension is published ([`Self::publish_suspension`]).
    #[must_use]
    pub fn watch(&self) -> tokio::sync::watch::Receiver<bool> {
        self.state.changes.subscribe()
    }

    /// Whether a write may be sent now. Fails closed if the boot clock cannot be read.
    ///
    /// A refusal past the deadline is counted as a suspension
    /// ([`Self::suspended_since_bound`]): a renewal may land before the
    /// suspension begins, and the refused write still failed for a late lease.
    #[must_use]
    pub fn allows(&self) -> bool {
        use std::sync::atomic::Ordering;
        // The generation is read after the phase, which `set` publishes after
        // raising it, so an allowed read never pairs with an older generation.
        let allowed = self.state.phase.load(Ordering::Acquire) == GATE_OPEN
            && self
                .bound
                .is_none_or(|bound| bound == self.state.generation.load(Ordering::Acquire));
        if !allowed {
            return false;
        }
        let in_time = crate::boot_clock::now_ns()
            .is_some_and(|now| now < self.state.valid_until_ns.load(Ordering::Acquire));
        if !in_time {
            self.state.suspensions.fetch_add(1, Ordering::AcqRel);
        }
        in_time
    }

    /// Follow which instance writes the table (`writer`, by the identity its
    /// lease names) and which identity is this instance's (`own`), so a
    /// refusal names where to send the write. Set once, when the log opens.
    pub fn name_writers(
        &self,
        writer: tokio::sync::watch::Receiver<Option<std::sync::Arc<str>>>,
        own: std::sync::Arc<str>,
    ) {
        let named = self.state.names.set(WriterNames { writer, own });
        debug_assert!(
            named.is_ok(),
            "a gate's writers are named once, as its log opens"
        );
    }

    /// The error for a write this gate does not allow now, to `dataset`,
    /// refused before any of it ran.
    ///
    /// While another instance writes the dataset, it names that instance: the
    /// write never runs here, so the caller sends it there. Otherwise this
    /// instance is the writer but may not write from this table now: its lease
    /// could have lapsed and it has not renewed it yet, or it took the dataset
    /// over after the table opened. A retry then succeeds once the lease renews
    /// or the table reloads.
    #[must_use]
    pub fn refusal(&self, dataset: &str) -> String {
        if self.lease_late() {
            return crate::metastore::object_native::late_renewal_message(dataset);
        }
        self.refusal_with(
            dataset,
            runtime_status::write_refused_off_writer_message,
            crate::metastore::object_native::not_writer_message,
        )
    }

    /// Whether writes stop only because the lease could have lapsed before a
    /// renewal landed: suspended, or past the deadline before the suspension.
    /// A table opened before a takeover is not: it must reload whatever lands.
    fn lease_late(&self) -> bool {
        use std::sync::atomic::Ordering;
        if self
            .bound
            .is_some_and(|bound| bound != self.state.generation.load(Ordering::Acquire))
        {
            return false;
        }
        match self.state.phase.load(Ordering::Acquire) {
            GATE_SUSPENDED => return true,
            GATE_OPEN => {}
            _ => return false,
        }
        crate::boot_clock::now_ns()
            .is_none_or(|now| now >= self.state.valid_until_ns.load(Ordering::Acquire))
    }

    /// The error for a write this gate stopped while it ran, to `dataset`: a
    /// check after planning, such as a sequence reservation, a data upload, or
    /// an UPDATE's reread under the table's write lock. Unlike
    /// [`Self::refusal`] it neither says that nothing changed nor asks for a
    /// retry, because the write may already have changed something: a write
    /// that commits in parts (a segmented streaming insert) may have committed
    /// some of them, and a dual-write changes its source first.
    #[must_use]
    pub fn refusal_during_write(&self, dataset: &str) -> String {
        self.refusal_with(
            dataset,
            runtime_status::write_stopped_off_writer_message,
            runtime_status::write_stopped_unconfirmed_writer_message,
        )
    }

    /// `off_writer` words the refusal while another instance writes `dataset`
    /// (named when known), and `unconfirmed` while this instance is still
    /// named its writer but may not write now.
    fn refusal_with(
        &self,
        dataset: &str,
        off_writer: fn(&str, Option<&str>) -> String,
        unconfirmed: fn(&str) -> String,
    ) -> String {
        use std::sync::atomic::Ordering;
        let another_writes = self.state.phase.load(Ordering::Acquire) == GATE_CLOSED;
        if !another_writes {
            return unconfirmed(dataset);
        }
        // A log with no lease that refuses writes is a replica.
        let Some(names) = self.state.names.get() else {
            return off_writer(dataset, None);
        };
        let writer = names.writer.borrow().clone();
        match writer {
            // This instance took the dataset over and opens its writes once
            // every log of its write unit is ready.
            Some(writer) if writer == names.own => unconfirmed(dataset),
            writer => off_writer(dataset, writer.as_deref()),
        }
    }

    /// Refuse writes from `deadline` on, in [`crate::boot_clock::now_ns`]
    /// nanoseconds, until a later call moves it. A writer lease closes the gate
    /// a twelfth early to cover clock rate differences, counting host suspend.
    /// `u64::MAX` means no deadline.
    pub fn hold_until_boot_ns(&self, deadline: u64) {
        self.state
            .valid_until_ns
            .store(deadline, std::sync::atomic::Ordering::Release);
    }

    /// Allow or refuse writes from now on. Allowing them again after a refusal
    /// starts a new generation, unless the refusal was a [`Self::suspend`].
    pub fn set(&self, allows: bool) {
        use std::sync::atomic::Ordering;
        // Every transition runs under the watch's lock, so a suspension that
        // read the gate open cannot land after a close and turn it resumable.
        self.state.changes.send_if_modified(|published| {
            // One store moves the phase, so a reader never sees half a
            // transition ([`Self::after_suspension`]).
            if allows {
                if self.state.phase.load(Ordering::Acquire) == GATE_CLOSED {
                    self.state.generation.fetch_add(1, Ordering::AcqRel);
                }
                self.state.phase.store(GATE_OPEN, Ordering::Release);
            } else {
                self.state.phase.store(GATE_CLOSED, Ordering::Release);
            }
            std::mem::replace(published, allows) != allows
        });
    }

    /// Refuse writes until [`Self::set`] allows them again, without ending
    /// the current writer's generation: for a writer whose lease could have
    /// lapsed but that may yet renew it, which proves no other instance wrote
    /// meanwhile, so the tables it opened may write on. A refusal that ends
    /// the writer's generation ([`Self::set`]`(false)`) overrides it, in
    /// whichever order the two run.
    ///
    /// The watch keeps showing this instance as the writer: a renewal that
    /// lands soon is no change of writer. [`Self::publish_suspension`] shows it.
    /// Returns whether this call suspended an open gate.
    #[must_use]
    pub fn suspend(&self) -> bool {
        use std::sync::atomic::Ordering;
        let mut suspended = false;
        self.state.changes.send_if_modified(|_| {
            if self.state.phase.load(Ordering::Acquire) != GATE_OPEN {
                return false;
            }
            #[cfg(test)]
            gate_tests::run_suspend_hook();
            // The phase before the count: see `suspensions_before_now`.
            self.state.phase.store(GATE_SUSPENDED, Ordering::Release);
            #[cfg(test)]
            gate_tests::run_count_hook();
            self.state.suspensions.fetch_add(1, Ordering::AcqRel);
            suspended = true;
            false
        });
        suspended
    }

    /// Show a suspension on the watch, if the gate is still suspended, for a
    /// writer whose renewal stayed late long enough that the instance should
    /// stop what writes for it, such as a change stream.
    pub fn publish_suspension(&self) {
        use std::sync::atomic::Ordering;
        self.state.changes.send_if_modified(|published| {
            if self.state.phase.load(Ordering::Acquire) != GATE_SUSPENDED {
                return false;
            }
            std::mem::replace(published, false)
        });
    }

    /// Where this table gate stands after a [`Self::suspend`], read as one
    /// state: still suspended, resumed by a renewal, or ended because the
    /// instance stopped writing after the table opened (another instance took
    /// the dataset over, or this one lost its lease), whether or not it writes
    /// again since, at a new generation.
    #[must_use]
    pub fn after_suspension(&self) -> AfterSuspension {
        use std::sync::atomic::Ordering;
        // One read of the phase decides, so a transition that lands while
        // this reads is either seen whole or not at all. The generation is
        // read after it: `set` raises it before it publishes the phase, and
        // it only grows, so a superseded table never writes again.
        let phase = self.state.phase.load(Ordering::Acquire);
        if phase == GATE_SUSPENDED {
            return AfterSuspension::Suspended;
        }
        #[cfg(test)]
        gate_tests::run_read_hook();
        let superseded = self
            .bound
            .is_some_and(|bound| bound != self.state.generation.load(Ordering::Acquire));
        if superseded || phase == GATE_CLOSED {
            return AfterSuspension::Ended;
        }
        // Open, but past the deadline a renewal would have moved: the gate
        // refuses writes as a suspension does, and is about to suspend.
        if crate::boot_clock::now_ns()
            .is_none_or(|now| now >= self.state.valid_until_ns.load(Ordering::Acquire))
        {
            return AfterSuspension::Suspended;
        }
        AfterSuspension::Resumed
    }

    /// Whether this table never writes again: the instance does not write, or
    /// only at a newer generation, even while that generation is suspended.
    pub(crate) fn ended(&self) -> bool {
        use std::sync::atomic::Ordering;
        // The phase before the generation, as in `after_suspension`.
        self.state.phase.load(Ordering::Acquire) == GATE_CLOSED || self.opened_before_takeover()
    }

    /// Whether this table's writes were suspended for a late lease renewal
    /// since its gate was bound, or are refused for one now: a write the gate
    /// stopped meanwhile failed because this instance could not confirm its
    /// lease, not because of the write itself.
    #[must_use]
    pub fn suspended_since_bound(&self) -> bool {
        self.state
            .suspensions
            .load(std::sync::atomic::Ordering::Acquire)
            != self.bound_suspensions
            || self.lease_late()
    }

    /// Whether writes are suspended ([`Self::suspend`]) and not resumed or closed since.
    #[must_use]
    pub fn is_suspended(&self) -> bool {
        self.state.phase.load(std::sync::atomic::Ordering::Acquire) == GATE_SUSPENDED
    }

    /// Whether this instance became the writer again after this table's gate
    /// was bound: the table refuses every write until it is opened again.
    #[must_use]
    pub fn opened_before_takeover(&self) -> bool {
        self.bound.is_some_and(|bound| {
            bound
                != self
                    .state
                    .generation
                    .load(std::sync::atomic::Ordering::Acquire)
        })
    }
}

/// The durable effects of one mem-tier seal or checkpoint, or of one inline
/// flush: everything one of them changes in the metastore, committed as one
/// transaction (one record on the object-native metastore).
#[derive(Debug, Default)]
pub struct MemTierDurableCommit {
    /// Table receiving the mutation.
    pub table_id: String,
    /// Delete-only vectors, without a reinsert stamp.
    pub pure_delete_files: Vec<DeleteFile>,
    /// Vectors whose keys are reinserted at `sequence_number`.
    pub reinsert_delete_files: Vec<DeleteFile>,
    /// Reinsert keys (used to gate the per-vector reinsert stamp).
    pub insert_pk_bytes: Vec<Vec<u8>>,
    /// Reserved shadow/reinsert sequence, above every tombstone sequence.
    pub sequence_number: i64,
    /// Protected snapshot registration for a data-bearing checkpoint.
    pub snapshot_sequence: Option<SnapshotSequenceCommit>,
    /// Unpublished seal shadow rows, stamped with `sequence_number`.
    pub inline_data: Vec<InlinedData>,
    /// Clear the superseded inline corpus AND its deletion markers.
    pub clear_inlined: bool,
    /// Inline entries to remove, by id: an inline flush removes exactly the
    /// entries whose rows its data file holds, never one written after it
    /// read the corpus.
    pub removed_inlined_ids: Vec<String>,
    /// Inline deletion markers to remove, by id.
    pub removed_inlined_delete_ids: Vec<String>,
    /// Keys re-inserted at `sequence_number` that a delete-only vector from an
    /// earlier commit may still hide, recorded as per-key insert records.
    pub insert_records: Vec<Vec<u8>>,
    /// The table's statistics including this commit's rows.
    pub table_statistics: Option<TableStatistics>,
    /// Drop the per-file statistics of every snapshot except this one.
    pub keep_file_statistics_of: Option<String>,
    /// Manifest rows of the data files this commit's rows landed in, upserted
    /// with it: a table whose data is in the object-native location scans only
    /// its manifest, so its files and the clear of the rows they hold commit
    /// together.
    pub manifest_files: Vec<SnapshotFile>,
    /// Full-text runs for the Vortex files written by this checkpoint.
    pub full_text_runs: Vec<IndexRunRecord>,
    /// Lookup runs uploaded for the manifest files in this commit.
    pub lookup_runs: Vec<IndexRunRecord>,
    /// The snapshot the table must still serve as current for the commit to
    /// land, when it names files in that snapshot's manifest: the commit fails
    /// with [`CatalogError::SnapshotReplaced`], changing nothing, once another
    /// writer has replaced it. Every snapshot the commit names, in its manifest
    /// rows, `snapshot_sequence` and `keep_file_statistics_of`, must be this
    /// one, or the commit fails as invalid.
    pub requires_current_snapshot: Option<String>,
}

impl MemTierDurableCommit {
    /// Fails unless a commit that requires a current snapshot names no other
    /// snapshot: its manifest rows, the snapshot it registers as protected and
    /// the one whose per-file statistics it keeps are all the one it is
    /// checked against, so that check covers every snapshot the commit
    /// changes.
    pub(crate) fn ensure_names_only_the_required_snapshot(&self) -> CatalogResult<()> {
        let Some(snapshot_id) = &self.requires_current_snapshot else {
            return Ok(());
        };
        ensure_manifest_rows_match(&self.table_id, snapshot_id, &self.manifest_files)?;
        if let Some(other) = self
            .snapshot_sequence
            .as_ref()
            .map(|sequence| sequence.snapshot_id.as_str())
            .into_iter()
            .chain(self.keep_file_statistics_of.as_deref())
            .find(|named| named != snapshot_id)
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "A commit that requires {}/{snapshot_id} to be current also names snapshot {other}",
                    self.table_id
                ),
            });
        }
        Ok(())
    }
}

/// One table's durable append publication. A slice is one atomic transaction.
///
/// It borrows from the prepared write it publishes: a commit runs once per CDC
/// batch, and the replaced keys alone are one entry per changed row.
#[derive(Clone, Debug)]
pub struct CatalogPublication<'a> {
    /// Table whose state changes.
    pub table_id: &'a str,
    /// Replacement files registered as a protected snapshot.
    pub snapshot_id: &'a str,
    /// Visibility sequence of the protected snapshot.
    pub snapshot_sequence: i64,
    /// Sequence of replacement primary keys, if present.
    pub insert_sequence: Option<i64>,
    /// Durable deletion vectors.
    pub delete_files: &'a [DeleteFile],
    /// Primary keys replaced by the publication.
    pub insert_pk_bytes: &'a [Vec<u8>],
    /// Inline deletion marker committed with the replacement snapshot.
    pub inline_tombstone: Option<&'a InlinedDelete>,
    /// Existing inline deletion markers to activate.
    pub pending_durable_flips: &'a [String],
    /// Primary keys requiring federated write-back.
    pub dirty_pk_bytes: std::borrow::Cow<'a, [Vec<u8>]>,
    /// The protected snapshot's data files, named in the same commit that makes
    /// it live. Empty when the writer names them in a commit of its own.
    pub files: &'a [SnapshotFile],
    /// Whether `snapshot_id` is the table's current snapshot, which `files` join
    /// at the commit; no protected snapshot is recorded then, and the
    /// publication carries nothing but its files.
    pub joins_current_snapshot: bool,
    /// Full-text runs covering the newly published data files.
    pub full_text_runs: &'a [IndexRunRecord],
    /// Lookup runs uploaded for the manifest files in this commit.
    pub lookup_runs: &'a [IndexRunRecord],
}

/// Fails with [`CatalogError::SnapshotFilesChanged`] when `manifest`, the
/// `(path, size)` of every file `snapshot_id`'s manifest names, names a file
/// outside `read`, the files a rewrite of the snapshot read. A file of zero
/// bytes is not counted: it holds no rows, and a scan of the snapshot never
/// reads it.
pub(crate) fn ensure_snapshot_files_read<'a>(
    table_id: &str,
    snapshot_id: &str,
    manifest: impl IntoIterator<Item = (&'a str, i64)>,
    read: &[String],
) -> CatalogResult<()> {
    let read: std::collections::HashSet<&str> = read.iter().map(String::as_str).collect();
    if let Some((file, _)) = manifest
        .into_iter()
        .find(|(path, size)| *size > 0 && !read.contains(path))
    {
        return Err(CatalogError::SnapshotFilesChanged {
            table_id: table_id.to_string(),
            snapshot_id: snapshot_id.to_string(),
            file: file.to_string(),
        });
    }
    Ok(())
}

/// What a datalake move read of the table, besides the snapshot it replaces,
/// as [`MetadataCatalog::commit_overwrite_to_cold`] checks it: the commit
/// retires the snapshot and clears every protected snapshot and inline entry
/// of the table, so a row any of them holds that the move did not read would
/// be in neither tier once it lands.
#[derive(Clone, Copy, Debug)]
pub struct DatalakeMoveRead<'a> {
    /// The replaced snapshot's files the move read, as its manifest names them.
    pub files: &'a [String],
    /// The protected snapshots the move read.
    pub protected_snapshots: &'a [String],
    /// The inline entries (`inlined_id`) the move read.
    pub inlined: &'a [String],
}

/// State of a table that a commit clears besides the snapshot it replaces,
/// named in [`CatalogError::UnreadTableState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClearedTableState {
    /// A protected snapshot, which holds the files of an append of its own.
    ProtectedSnapshot,
    /// An inline entry, which holds rows in the metastore.
    InlineEntry,
}

impl std::fmt::Display for ClearedTableState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ProtectedSnapshot => "protected snapshot",
            Self::InlineEntry => "inline entry",
        })
    }
}

/// Fails with [`CatalogError::UnreadTableState`] when `held`, the ids of the
/// table's `state` a commit clears, names one outside `read`, the ones the
/// pass behind the commit read.
pub(crate) fn ensure_table_state_read<'a>(
    table_id: &str,
    state: ClearedTableState,
    held: impl IntoIterator<Item = &'a str>,
    read: &[String],
) -> CatalogResult<()> {
    let read: std::collections::HashSet<&str> = read.iter().map(String::as_str).collect();
    if let Some(id) = held.into_iter().find(|id| !read.contains(id)) {
        return Err(CatalogError::UnreadTableState {
            table_id: table_id.to_string(),
            state,
            id: id.to_string(),
        });
    }
    Ok(())
}

/// The last sequence number of a page of inline entries, given each entry's
/// sequence number and stored bytes in sequence order: that of the first entry
/// that brings the page to `max_bytes`, or of the last entry. An entry with the
/// same sequence number as the last one taken is always taken too, since the
/// entries of one write share its sequence number. `None` when there is none.
pub(crate) fn inlined_page_end(
    entries: impl IntoIterator<Item = (i64, usize)>,
    max_bytes: usize,
) -> Option<i64> {
    let mut bytes = 0_usize;
    let mut end = None;
    for (sequence, size) in entries {
        if bytes >= max_bytes && end.is_some_and(|end| end != sequence) {
            break;
        }
        bytes = bytes.saturating_add(size);
        end = Some(sequence);
    }
    end
}

/// Fails unless every row of `files` belongs to `table_id` and `snapshot_id`,
/// for a commit that names files in one snapshot's manifest.
pub(crate) fn ensure_manifest_rows_match(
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
                "A manifest row does not match the snapshot it is recorded in: expected {table_id}/{snapshot_id}, found {}/{}",
                file.table_id, file.snapshot_id
            ),
        });
    }
    Ok(())
}

/// How the metastore changes of the current task commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommitScope {
    /// Buffered until the scope's owner calls [`MetadataCatalog::commit_pending`].
    Deferred,
    /// As `Deferred`, and a write path's own acknowledgement point
    /// ([`commit_at_acknowledgement`]) also waits for the owner, so the whole
    /// scope, including what the owner adds last, commits as one record.
    SameRecord,
}

tokio::task_local! {
    static DEFERRED_COMMITS: CommitScope;
    static SCOPE_CHANGES: Arc<ScopeChanges>;
    static AFTER_COMMIT: Arc<AfterCommit>;
    static EXCLUSIVE_COMMIT_OWNERS: Arc<Vec<Arc<ScopeChanges>>>;
    static EXCLUSIVE_WRITE_SCOPE: Arc<ScopeChanges>;
    static READS_BUFFERED: ();
    static GROUPED_INLINE: Arc<GroupedInline>;
}

/// A check a commit makes of a snapshot, inside the transaction or state
/// lease that records the commit's change.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SnapshotCheck {
    /// The table still points at the snapshot the commit names.
    Current,
    /// The snapshot's manifest names no file its rewrite did not read.
    FilesRead,
    /// The table holds no protected snapshot or inline entry its datalake move
    /// did not read.
    TableStateRead,
}

/// A step a test runs right after a commit's [`SnapshotCheck`] passes.
#[cfg(test)]
pub(crate) type SnapshotCheckHook =
    Arc<dyn Fn(SnapshotCheck) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

#[cfg(test)]
tokio::task_local! {
    /// Run by each snapshot check right after it passes, from inside the check
    /// itself: wherever a commit makes the check, the hook runs there, still
    /// holding the transaction or state lease the check ran in when the
    /// commit made it inside them. A test starts a competing commit from it.
    pub(crate) static AFTER_SNAPSHOT_CHECK: SnapshotCheckHook;
}

/// Runs the [`AFTER_SNAPSHOT_CHECK`] hook of the current task, if any.
#[cfg(test)]
pub(crate) async fn run_after_snapshot_check_hook(check: SnapshotCheck) {
    let hook = AFTER_SNAPSHOT_CHECK.try_with(Arc::clone).ok();
    if let Some(hook) = hook {
        hook(check).await;
    }
}

/// The changes a deferred scope buffered, as the catalogs that buffered them
/// report on them ([`with_deferred_commits`], [`with_same_record_commits`]).
///
/// - Each change a log buffered for the scope and has not yet seen
///   committed, under the log that buffered it, named by that log's outcome
///   notifier. A flush in the scope waits for them as well as for what is
///   buffered when it starts: a change the log dropped before the flush
///   began, say by reopening from what committed, is then answered with its
///   recorded failure, never taken as committed because nothing is left to
///   wait for.
/// - Whether a catalog dropped some of them without committing them. A
///   scope's buffered changes commit with any change to the same table made
///   outside a scope, and a commit that does not land drops them all once the
///   catalog reads its state back. The scope's later changes and its
///   acknowledgement points are then refused with the error of that commit,
///   so it never acknowledges what depends on the dropped changes, nor
///   commits the rest of its changes without them.
///
/// A scope nested in another shares the outer scope's.
#[derive(Debug, Default)]
pub struct ScopeChanges {
    changes: parking_lot::Mutex<Vec<ScopeChange>>,
    dropped: std::sync::OnceLock<String>,
    exclusive_owner: std::sync::OnceLock<u64>,
}

#[derive(Debug)]
struct ScopeChange {
    log: Arc<tokio::sync::Notify>,
    id: u64,
    tables: std::collections::BTreeSet<String>,
}

impl ScopeChanges {
    /// Record that changes buffered for this scope were dropped by a commit
    /// that failed with `message`. The first message is kept.
    pub(crate) fn dropped_by(&self, message: &str) {
        let _ = self.dropped.set(message.to_string());
    }

    /// Refuse a change or an acknowledgement point of a scope whose buffered
    /// changes were dropped, with the error of the commit that dropped them.
    pub(crate) fn ensure_kept(&self) -> CatalogResult<()> {
        match self.dropped.get() {
            Some(message) => Err(CatalogError::InvalidOperationNoSource {
                message: message.clone(),
            }),
            None => Ok(()),
        }
    }

    /// Take over `other`'s changes and whether they were dropped, when a
    /// scope's steps join another's ([`AfterCommit::extend`]).
    fn absorb(&self, other: &Self) {
        let mut changes = std::mem::take(&mut *other.changes.lock());
        self.changes.lock().append(&mut changes);
        if let Some(message) = other.dropped.get() {
            self.dropped_by(message);
        }
    }
}

/// The changes of the deferred scope the current task is in, if any.
pub(crate) fn scope_changes() -> Option<Arc<ScopeChanges>> {
    SCOPE_CHANGES.try_with(Arc::clone).ok()
}

/// Note, in the current deferred scope, that the log named by `log` buffered
/// change `id` for `tables`. Nothing outside a deferred scope.
pub(crate) fn note_scope_change(
    log: &Arc<tokio::sync::Notify>,
    id: u64,
    tables: &std::collections::BTreeSet<String>,
) {
    let _not_in_scope = SCOPE_CHANGES.try_with(|changes| {
        changes.changes.lock().push(ScopeChange {
            log: Arc::clone(log),
            id,
            tables: tables.clone(),
        });
    });
}

/// The ids of the current scope's changes on the log named by `log` that a
/// flush for `table` commits (every one when `None`): each of the table's,
/// and each no table owns.
pub(crate) fn scope_changes_due(log: &Arc<tokio::sync::Notify>, table: Option<&str>) -> Vec<u64> {
    SCOPE_CHANGES
        .try_with(|changes| {
            changes
                .changes
                .lock()
                .iter()
                .filter(|change| Arc::ptr_eq(&change.log, log))
                .filter(|change| {
                    table.is_none_or(|table| {
                        change.tables.contains(table) || change.tables.contains("")
                    })
                })
                .map(|change| change.id)
                .collect()
        })
        .unwrap_or_default()
}

/// Forget the current scope's changes `ids` on the log named by `log`, once
/// a flush saw them committed.
pub(crate) fn forget_scope_changes(
    log: &Arc<tokio::sync::Notify>,
    ids: &std::collections::BTreeSet<u64>,
) {
    let _not_in_scope = SCOPE_CHANGES.try_with(|changes| {
        changes
            .changes
            .lock()
            .retain(|change| !(Arc::ptr_eq(&change.log, log) && ids.contains(&change.id)));
    });
}

/// The current task's [`ScopeChanges`], or a new one when it has none: a
/// nested scope's changes are its enclosing scope's too.
fn current_scope_changes() -> Arc<ScopeChanges> {
    SCOPE_CHANGES.try_with(Arc::clone).unwrap_or_default()
}

/// `work` inside the current task's [`ScopeChanges`], or a new one.
async fn with_scope_changes<F: std::future::Future>(work: F) -> F::Output {
    CommitReceipts::default().within(work).await
}

/// The changes deferred scopes run [`within`](Self::within) these receipts
/// buffered, for a commit run within them to answer for: one the catalog
/// dropped before that commit began fails it, though nothing of the scopes is
/// left to commit. For a deferred scope ([`with_deferred_commits`]) whose
/// commit runs after the scope returns. A new value joins the current task's
/// receipts, when it has any.
#[derive(Clone)]
pub struct CommitReceipts(Arc<ScopeChanges>);

impl Default for CommitReceipts {
    fn default() -> Self {
        Self(current_scope_changes())
    }
}

impl CommitReceipts {
    /// Receipts of their own, which join no enclosing scope's. For a change let
    /// to join another commit ([`MetadataCatalog::commit_pending_for_joining`]):
    /// a flush may leave such a change out of what it waits for, which must
    /// never happen to a change the enclosing scope buffered.
    #[must_use]
    pub fn separate() -> Self {
        Self(Arc::new(ScopeChanges::default()))
    }

    /// Run `work` within these receipts.
    pub async fn within<F: std::future::Future>(&self, work: F) -> F::Output {
        SCOPE_CHANGES.scope(Arc::clone(&self.0), work).await
    }
}

/// Run `work`, which defers changes ([`with_deferred_commits`]) and commits
/// them after the deferred scope returns, within one [`CommitReceipts`].
pub async fn with_commit_receipts<F: std::future::Future>(work: F) -> F::Output {
    with_scope_changes(work).await
}

/// Run `work` with its catalog reads served from the writer's buffered state,
/// which holds changes not yet committed, instead of the committed state
/// readers see. Only a write's own view of the rows it rewrites reads it: a
/// cache readers share must never be built inside `work`.
pub(crate) async fn read_buffered<F: std::future::Future>(work: F) -> F::Output {
    READS_BUFFERED.scope((), work).await
}

/// Whether the current task reads the buffered state: inside
/// [`read_buffered`], or inside a scope whose changes are buffered for its
/// owner to commit ([`with_deferred_commits`], [`with_same_record_commits`]).
/// A later write of such a scope decides what it writes from what the
/// scope's earlier writes changed, which only the buffered state holds: an
/// upsert that read the committed state would not find the row an earlier
/// write of its batch stored for the same key, and store a second one.
pub(crate) fn reads_buffered() -> bool {
    READS_BUFFERED.try_with(|()| ()).is_ok() || commits_deferred()
}

/// What an inline write inside [`with_grouped_inline`] left for its caller:
/// its changes are buffered, and the caller commits them, then publishes them.
#[derive(Default)]
pub(crate) struct GroupedInline {
    after_commit: parking_lot::Mutex<Option<AfterCommit>>,
}

impl GroupedInline {
    /// The steps left by the inline write, if it buffered one.
    pub(crate) fn take(&self) -> Option<AfterCommit> {
        self.after_commit.lock().take()
    }

    pub(crate) fn leave(&self, after_commit: AfterCommit) {
        let mut slot = self.after_commit.lock();
        match slot.as_ref() {
            Some(earlier) => earlier.extend(after_commit),
            None => *slot = Some(after_commit),
        }
    }
}

/// Run `work`, a write that may go inline, so an inline write inside it
/// buffers its catalog change rather than committing it under the table's
/// write lock, and leaves its publish in `grouped` for the caller to run after
/// committing. Writes that do not go inline commit as they would outside it.
pub(crate) async fn with_grouped_inline<F: std::future::Future>(
    grouped: Arc<GroupedInline>,
    work: F,
) -> F::Output {
    GROUPED_INLINE.scope(grouped, work).await
}

/// The [`with_grouped_inline`] an inline write is inside, unless it is in a
/// deferred scope already, whose owner commits.
pub(crate) fn grouped_inline() -> Option<Arc<GroupedInline>> {
    if commits_deferred() {
        return None;
    }
    GROUPED_INLINE.try_with(Arc::clone).ok()
}

/// One step a write inside [`with_same_record_commits`] left for the scope's
/// owner to take once the record holding its changes commits.
struct LeftForCommit<T> {
    /// Take the step.
    run: futures::future::BoxFuture<'static, T>,
    /// Called instead of `run` when the step is not taken: the record did not
    /// commit, an earlier delete failed, or the owner dropped the steps.
    abandon: Box<dyn FnOnce() + Send>,
    /// The held change of the [`with_one_change_commits`] scope that left the
    /// step, if any.
    held: Option<Arc<HeldChanges>>,
}

impl<T> LeftForCommit<T> {
    /// A step for the enclosing scope, which is held if the task is in a
    /// [`with_one_change_commits`] scope.
    fn new(run: futures::future::BoxFuture<'static, T>, abandon: Box<dyn FnOnce() + Send>) -> Self {
        Self {
            run,
            abandon,
            held: held_changes(),
        }
    }

    /// Call the step's `abandon`, then drop its `run` and what it owns. While
    /// the scope's held change has not reached the log, both happen as one
    /// abandon of that change ([`Abandoning::current`]), so a mark of an
    /// unknown outcome either asks for, the drop of `run` included, waits for
    /// [`AfterCommit`]'s drop to settle it ([`defer_outcome_mark`]). The
    /// change never committed then; the mark is still made if a hold of the
    /// scope ([`HeldChanges::count_hold`]) is still outstanding, since that
    /// hold keeps the table's in-memory view from matching its catalog.
    fn abandon(self) {
        let Self { run, abandon, held } = self;
        let abandon = move || {
            abandon();
            drop(run);
        };
        match held {
            Some(held) if !held.reached_log() => {
                let set = |current: Option<Arc<HeldChanges>>| {
                    ABANDONING
                        .try_with(|abandoning| abandoning.borrow_mut().current = current)
                        .is_ok()
                };
                if set(Some(held)) {
                    abandon();
                    set(None);
                } else {
                    abandon();
                }
            }
            _ => abandon(),
        }
    }
}

/// Source of [`AfterCommit::scope`] ids.
static NEXT_SAME_RECORD_SCOPE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// What a write inside [`with_same_record_commits`] must not do before the
/// record holding its changes commits:
///
/// - make its rows visible to queries: a crash or a failed commit would then
///   take back rows a query has already read;
/// - delete objects that recovery would need without that record: the staged
///   copy of a file, or the staging WAL that lets recovery finish the write.
///
/// The owner runs them after its `commit_pending` succeeds; dropped unrun, each
/// is abandoned, which leaves its objects for recovery and its rows unpublished.
///
/// A later write of the same scope that must read what an earlier one changed
/// reads it from the table's writer view (the catalog's buffered state and the
/// table's unpublished changes), never from what readers see, so nothing is
/// published before the record commits.
pub struct AfterCommit {
    /// Identifies the scope to the tables it writes, which tell its own
    /// unpublished changes from those of other scopes.
    scope: u64,
    /// What the catalog reports about the changes it buffered for the scope.
    changes: Arc<ScopeChanges>,
    /// Receipts of every write joined into this owner's one commit.
    owned_scopes: parking_lot::Mutex<Vec<Arc<ScopeChanges>>>,
    publishes: parking_lot::Mutex<Vec<LeftForCommit<()>>>,
    deletes: parking_lot::Mutex<Vec<LeftForCommit<Result<(), String>>>>,
}

impl Default for AfterCommit {
    fn default() -> Self {
        Self::in_scope(
            NEXT_SAME_RECORD_SCOPE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            current_scope_changes(),
        )
    }
}

impl std::fmt::Debug for AfterCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let owned_scopes = self.owned_scopes.lock().len();
        let publishes = self.publishes.lock().len();
        let deletes = self.deletes.lock().len();
        f.debug_struct("AfterCommit")
            .field("scope", &self.scope)
            .field("changes", &self.changes)
            .field("owned_scopes", &owned_scopes)
            .field("publishes", &publishes)
            .field("deletes", &deletes)
            .finish()
    }
}

impl AfterCommit {
    fn in_scope(scope: u64, changes: Arc<ScopeChanges>) -> Self {
        Self {
            scope,
            owned_scopes: parking_lot::Mutex::new(vec![Arc::clone(&changes)]),
            changes,
            publishes: parking_lot::Mutex::new(Vec::new()),
            deletes: parking_lot::Mutex::new(Vec::new()),
        }
    }

    /// Commit the changes pending for `table_id` on `catalog`, as
    /// [`MetadataCatalog::commit_pending_for`] does, answering for every
    /// change this scope buffered: one the catalog dropped before this commit
    /// began fails it, though nothing of the scope is left to commit. The
    /// owner of a [`with_same_record_commits`] scope commits through this.
    ///
    /// # Errors
    ///
    /// The catalog's error when the commit is not accepted, or when a change
    /// of this scope will never commit.
    pub async fn commit_pending_for(
        &self,
        catalog: &dyn MetadataCatalog,
        table_id: &str,
    ) -> CatalogResult<()> {
        if self
            .changes
            .exclusive_owner
            .get()
            .is_some_and(|owner| *owner != self.scope)
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!(
                    "Failed to commit table `{table_id}`: a nested write cannot publish its enclosing atomic write"
                ),
            });
        }
        let owners = Arc::new(self.owned_scopes.lock().clone());
        SCOPE_CHANGES
            .scope(
                Arc::clone(&self.changes),
                EXCLUSIVE_COMMIT_OWNERS.scope(owners, catalog.commit_pending_for(table_id)),
            )
            .await
    }

    /// Discard this scope's buffered changes after a write failed before its
    /// record could be committed. The catalog must leave the prior committed
    /// state readable; dropping the publication steps alone is insufficient.
    ///
    /// # Errors
    ///
    /// Returns an error if the catalog cannot establish that the buffered
    /// changes were discarded without a commit.
    pub async fn discard_pending_for(
        &self,
        catalog: &dyn MetadataCatalog,
        table_id: &str,
    ) -> CatalogResult<()> {
        catalog
            .discard_same_record_scope(table_id, Arc::clone(&self.changes))
            .await
    }

    /// Hand `held`, the change a [`with_one_change_commits`] scope held back,
    /// to `catalog` as one change of `table_id`'s log ([`MetadataCatalog::commit_held`])
    /// and commit it, answering for the scope's changes as
    /// [`Self::commit_pending_for`] does. `Ok(false)`, with nothing applied or
    /// committed, when the table's state changed since `base`, the
    /// [`MetadataCatalog::table_change_revision`] the scope's writes read it
    /// at: the held change was built on a state the table no longer has.
    ///
    /// # Errors
    ///
    /// The catalog's error when the change is refused or its commit is not
    /// accepted.
    pub async fn commit_held(
        &self,
        catalog: &dyn MetadataCatalog,
        table_id: &str,
        base: u64,
        held: &Arc<HeldChanges>,
    ) -> CatalogResult<bool> {
        // Inside the scope, so the commit can check it against what the
        // scope read.
        let commit = HELD_CHANGES.scope(Arc::clone(held), async {
            match held.take() {
                Some((_, actions)) => {
                    // Before the hand-over: applying the change buffers it,
                    // and a buffer may start the record's upload and head
                    // write before `commit_held` returns. Only a stale base,
                    // refused before anything applies, leaves it unsent.
                    held.reached_log
                        .store(true, std::sync::atomic::Ordering::Release);
                    let applied = catalog.commit_held(table_id, base, actions).await;
                    if matches!(applied, Ok(false)) {
                        held.reached_log
                            .store(false, std::sync::atomic::Ordering::Release);
                    }
                    applied
                }
                None => Ok(true),
            }
        });
        SCOPE_CHANGES
            .scope(Arc::clone(&self.changes), async {
                if held.is_stale() || !commit.await? {
                    return Ok(false);
                }
                catalog.commit_pending_for(table_id).await?;
                Ok(true)
            })
            .await
    }

    /// Publish the writes' rows, in the order the writes left them. Call only
    /// once the record holding the writes' changes has committed.
    pub async fn publish(&self) {
        let publishes = std::mem::take(&mut *self.publishes.lock());
        for publish in publishes {
            publish.run.await;
        }
    }

    /// [`Self::publish`] what is not published yet, then send
    /// the deletes in the order they were left, stopping at the first that
    /// fails: a later delete may depend on an earlier one (a staging WAL goes
    /// only after the staged files it describes). Call only once the record
    /// holding the writes' changes has committed.
    pub async fn run(self) {
        self.publish().await;
        let mut pending = std::mem::take(&mut *self.deletes.lock()).into_iter();
        while let Some(LeftForCommit { run, abandon, .. }) = pending.next() {
            if let Err(error) = run.await {
                tracing::debug!(
                    "Cayenne could not delete the staging objects of a committed write; the next write's recovery removes them: {error}"
                );
                abandon();
                for rest in pending.by_ref() {
                    rest.abandon();
                }
                return;
            }
        }
    }

    /// Append the steps of `other`, to run after these.
    pub fn extend(&self, other: Self) {
        let mut publishes = std::mem::take(&mut *other.publishes.lock());
        self.publishes.lock().append(&mut publishes);
        let mut deletes = std::mem::take(&mut *other.deletes.lock());
        self.deletes.lock().append(&mut deletes);
        let mut owned = self.owned_scopes.lock();
        for scope in std::mem::take(&mut *other.owned_scopes.lock()) {
            if !owned.iter().any(|current| Arc::ptr_eq(current, &scope)) {
                owned.push(scope);
            }
        }
        if !Arc::ptr_eq(&self.changes, &other.changes) {
            self.changes.absorb(&other.changes);
        }
        // Empty now, so dropping it abandons nothing.
        drop(other);
    }

    /// Run `work` as [`with_same_record_commits`] does, as part of this scope:
    /// a table tells the changes `work` leaves unpublished from other scopes'
    /// as it tells this scope's own. Use it for a later step of the write
    /// whose record this scope's changes go into.
    pub async fn continue_scope<F: std::future::Future>(
        &self,
        work: F,
    ) -> (F::Output, AfterCommit) {
        same_record_scope(
            Arc::new(Self::in_scope(self.scope, Arc::clone(&self.changes))),
            work,
        )
        .await
    }

    /// The scope's id, as the tables it writes know it.
    pub(crate) fn scope(&self) -> u64 {
        self.scope
    }

    fn take(&self) -> Self {
        Self {
            scope: self.scope,
            changes: Arc::clone(&self.changes),
            owned_scopes: parking_lot::Mutex::new(std::mem::take(&mut *self.owned_scopes.lock())),
            publishes: parking_lot::Mutex::new(std::mem::take(&mut *self.publishes.lock())),
            deletes: parking_lot::Mutex::new(std::mem::take(&mut *self.deletes.lock())),
        }
    }
}

impl Drop for AfterCommit {
    fn drop(&mut self) {
        let publishes = std::mem::take(&mut *self.publishes.lock());
        let deletes = std::mem::take(&mut *self.deletes.lock());
        // Each step's `run`, and whatever its `abandon` owns, is dropped by
        // the time the abandons return, so the holds they kept are released
        // before the deferred marks are settled.
        let deferred = ABANDONING.sync_scope(std::cell::RefCell::default(), || {
            for publish in publishes {
                publish.abandon();
            }
            for delete in deletes {
                delete.abandon();
            }
            ABANDONING.with(|abandoning| std::mem::take(&mut abandoning.borrow_mut().deferred))
        });
        for (held, mark) in deferred {
            if held.reached_log() || held.outstanding_holds() > 0 {
                mark();
            }
        }
    }
}

/// What the abandons of one dropped [`AfterCommit`] are doing.
#[derive(Default)]
struct Abandoning {
    /// The held change whose step is being abandoned, while its change has
    /// not reached the log.
    current: Option<Arc<HeldChanges>>,
    /// Marks of an unknown outcome the abandons asked for, each with the held
    /// change it is about, settled once every abandon has run.
    deferred: Vec<DeferredMark>,
}

/// A mark of an unknown outcome, with the held change it is about.
type DeferredMark = (Arc<HeldChanges>, Box<dyn FnOnce() + Send>);

tokio::task_local! {
    static ABANDONING: std::cell::RefCell<Abandoning>;
}

/// Leave `mark`, a mark of an unknown outcome, for the dropped
/// [`AfterCommit`] whose held change is being abandoned before it reached the
/// log ([`LeftForCommit::abandon`]); `false`, with `mark` not made, outside
/// such an abandon, where the caller marks now.
pub(crate) fn defer_outcome_mark(mark: impl FnOnce() -> Box<dyn FnOnce() + Send>) -> bool {
    ABANDONING
        .try_with(|abandoning| {
            let mut abandoning = abandoning.borrow_mut();
            let Some(held) = abandoning.current.clone() else {
                return false;
            };
            abandoning.deferred.push((held, mark()));
            true
        })
        .unwrap_or(false)
}

/// Whether the current task is inside [`with_same_record_commits`], whose owner
/// sends the object deletes left with [`delete_after_commit`].
pub(crate) fn deletes_wait_for_commit() -> bool {
    AFTER_COMMIT.try_with(|_| ()).is_ok()
}

/// The id of the [`with_same_record_commits`] scope the current task is in.
pub(crate) fn same_record_scope_id() -> Option<u64> {
    AFTER_COMMIT.try_with(|after| after.scope).ok()
}

/// Leave `run` for the owner of the enclosing [`with_same_record_commits`] to
/// send once its record commits, or return it to send now when the task is in
/// no such scope. `abandon` is called if the owner never sends it.
pub(crate) fn delete_after_commit(
    run: futures::future::BoxFuture<'static, Result<(), String>>,
    abandon: Box<dyn FnOnce() + Send>,
) -> Option<futures::future::BoxFuture<'static, Result<(), String>>> {
    match AFTER_COMMIT.try_with(Arc::clone) {
        Ok(after) => {
            after.deletes.lock().push(LeftForCommit::new(run, abandon));
            None
        }
        Err(_) => Some(run),
    }
}

/// Leave `run`, which makes a write's rows visible to queries, for the owner of
/// the enclosing [`with_same_record_commits`] to run once its record commits,
/// or return it to run now when the task is in no such scope. `abandon` is
/// called if the owner never runs it.
pub(crate) fn publish_after_commit(
    run: futures::future::BoxFuture<'static, ()>,
    abandon: Box<dyn FnOnce() + Send>,
) -> Option<futures::future::BoxFuture<'static, ()>> {
    match AFTER_COMMIT.try_with(Arc::clone) {
        Ok(after) => {
            after
                .publishes
                .lock()
                .push(LeftForCommit::new(run, abandon));
            None
        }
        Err(_) => Some(run),
    }
}

/// Whether the current task is inside [`with_same_record_commits`]: its owner,
/// not the write, commits the write's metastore changes, and the write leaves
/// its in-memory publish for after that commit ([`publish_after_commit`]).
pub(crate) fn commit_left_to_scope_owner() -> bool {
    DEFERRED_COMMITS.try_with(|scope| *scope) == Ok(CommitScope::SameRecord)
}

/// Whether the current owner is publishing the record that includes `scope`.
pub(crate) fn scope_may_publish(scope: &Arc<ScopeChanges>) -> bool {
    EXCLUSIVE_COMMIT_OWNERS
        .try_with(|owners| owners.iter().any(|owner| Arc::ptr_eq(owner, scope)))
        .unwrap_or(false)
}

/// The buffered change that this write alone may commit or discard.
pub(crate) fn exclusive_write_scope() -> Option<Arc<ScopeChanges>> {
    EXCLUSIVE_WRITE_SCOPE.try_with(Arc::clone).ok()
}

/// Run `work` with its metastore changes deferred: a catalog that buffers may
/// commit them as one record at the next [`MetadataCatalog::commit_pending`],
/// instead of one commit per change. The caller must call `commit_pending`
/// before acknowledging anything that depends on them.
pub async fn with_deferred_commits<F: std::future::Future>(work: F) -> F::Output {
    DEFERRED_COMMITS
        .scope(CommitScope::Deferred, with_scope_changes(work))
        .await
}

/// [`with_deferred_commits`], where a write path inside `work` that would commit
/// at its own acknowledgement point leaves that to the caller, so everything
/// `work` changes commits in the caller's one record. Use it only where the
/// caller acknowledges nothing until its `commit_pending` returns. What `work`
/// would do after one of its own commits (publish its rows, delete staging
/// objects) comes back undone: run it with [`AfterCommit::run`] only after that
/// `commit_pending` succeeds.
pub async fn with_same_record_commits<F: std::future::Future>(work: F) -> (F::Output, AfterCommit) {
    same_record_scope(Arc::new(AfterCommit::default()), work).await
}

/// As [`with_same_record_commits`], with publication reserved for this scope's
/// owner. Other commits may keep working, but must not carry its buffered
/// first leg before the owner has staged the whole write.
#[cfg(test)]
pub(crate) async fn with_exclusive_same_record_commits<F: std::future::Future>(
    work: F,
) -> (F::Output, AfterCommit) {
    let scope = NEXT_SAME_RECORD_SCOPE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let after = Arc::new(AfterCommit::in_scope(
        scope,
        Arc::new(ScopeChanges::default()),
    ));
    let _ = after.changes.exclusive_owner.get_or_init(|| scope);
    EXCLUSIVE_WRITE_SCOPE
        .scope(Arc::clone(&after.changes), same_record_scope(after, work))
        .await
}

tokio::task_local! {
    static HELD_CHANGES: Arc<HeldChanges>;
}

/// The metastore changes of a [`with_one_change_commits`] scope, which its
/// writes hand to this instead of the dataset's log, so none of them is
/// buffered or committed until the scope's owner hands them over together
/// ([`MetadataCatalog::commit_held`]). Dropped unhanded, they never reach the
/// log. The scope's own reads see them: the catalog keeps here the state with
/// them applied ([`Self::view`]), which only the scope's tasks are served.
#[derive(Debug, Default)]
pub struct HeldChanges {
    held: parking_lot::Mutex<Option<(String, Vec<cayenne_metastore_actions::Action>)>>,
    view: parking_lot::Mutex<Option<HeldView>>,
    stale: std::sync::atomic::AtomicBool,
    /// Set when the held change is handed to the log, after which its outcome
    /// is not known here until the commit answers.
    reached_log: std::sync::atomic::AtomicBool,
    /// In-memory holds the scope's writes took and have not released
    /// ([`Self::count_hold`]).
    outstanding_holds: std::sync::atomic::AtomicUsize,
    /// Set by an owner that takes the table's delete-publish fences before it
    /// hands the change over and runs the scope's publishes under them
    /// ([`Self::publish_under_owner_fences`]).
    owner_fences: std::sync::atomic::AtomicBool,
}

/// One in-memory hold of a [`with_one_change_commits`] scope, counted in its
/// [`HeldChanges`] until this drops. The hold carrying it releases itself on
/// drop too, so a count left above zero means a hold leaked.
#[derive(Debug)]
pub(crate) struct CountedHold(Arc<HeldChanges>);

impl Drop for CountedHold {
    fn drop(&mut self) {
        self.0
            .outstanding_holds
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// A catalog's state before and after the held changes apply, kept opaque so
/// each catalog keeps its own state type.
#[derive(Clone)]
pub(crate) struct HeldView {
    pub(crate) base: Arc<dyn std::any::Any + Send + Sync>,
    pub(crate) overlay: Arc<dyn std::any::Any + Send + Sync>,
}

impl std::fmt::Debug for HeldView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldView").finish_non_exhaustive()
    }
}

impl HeldChanges {
    /// Hold `actions`, a change to `dataset`'s log.
    ///
    /// # Errors
    ///
    /// When the scope already holds a change to another dataset: one change
    /// cannot span two logs.
    pub(crate) fn hold(
        &self,
        dataset: &str,
        actions: Vec<cayenne_metastore_actions::Action>,
    ) -> CatalogResult<()> {
        let mut held = self.held.lock();
        match held.as_mut() {
            Some((held_dataset, _)) if held_dataset != dataset => {
                Err(CatalogError::InvalidOperationNoSource {
                    message: second_dataset_message(held_dataset, dataset),
                })
            }
            Some((_, held_actions)) => {
                held_actions.extend(actions);
                Ok(())
            }
            None => {
                *held = Some((dataset.to_string(), actions));
                Ok(())
            }
        }
    }

    /// The actions held for `dataset`, oldest first, or `None` when the scope
    /// holds no change to it.
    pub(crate) fn actions_for(
        &self,
        dataset: &str,
    ) -> Option<Vec<cayenne_metastore_actions::Action>> {
        self.held
            .lock()
            .as_ref()
            .filter(|(held_dataset, _)| held_dataset == dataset)
            .map(|(_, actions)| actions.clone())
    }

    /// Whether the scope holds a change to `dataset`.
    pub(crate) fn holds_for(&self, dataset: &str) -> bool {
        self.held
            .lock()
            .as_ref()
            .is_some_and(|(held_dataset, _)| held_dataset == dataset)
    }

    /// Take the held change: its dataset and its actions, oldest first. The
    /// view the scope read stays, for its commit to check.
    pub(crate) fn take(&self) -> Option<(String, Vec<cayenne_metastore_actions::Action>)> {
        self.held.lock().take()
    }

    pub(crate) fn view(&self) -> Option<HeldView> {
        self.view.lock().clone()
    }

    pub(crate) fn set_view(&self, view: Option<HeldView>) {
        *self.view.lock() = view;
    }

    /// The held change no longer applies to the catalog's state, so it
    /// cannot commit: the owner reports a write conflict.
    pub(crate) fn mark_stale(&self) {
        self.stale.store(true, std::sync::atomic::Ordering::Release);
    }

    fn is_stale(&self) -> bool {
        self.stale.load(std::sync::atomic::Ordering::Acquire)
    }

    fn reached_log(&self) -> bool {
        self.reached_log.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Declare that the scope's owner takes the table's delete-publish fences
    /// before it hands the change over ([`AfterCommit::commit_held`]), holds
    /// them through the commit and runs the scope's publishes under them. A
    /// delete in the scope may then take whole files out of the snapshot in
    /// the held record: no scan lists the snapshot between that record's
    /// commit and the publish of the delete's vectors.
    pub(crate) fn publish_under_owner_fences(&self) {
        self.owner_fences
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Whether the owner declared [`Self::publish_under_owner_fences`].
    pub(crate) fn publishes_under_owner_fences(&self) -> bool {
        self.owner_fences.load(std::sync::atomic::Ordering::Acquire)
    }

    fn outstanding_holds(&self) -> usize {
        self.outstanding_holds
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Count an in-memory hold a write of the current task's
    /// [`with_one_change_commits`] scope takes, until the returned token
    /// drops; `None` outside such a scope.
    pub(crate) fn count_hold() -> Option<CountedHold> {
        let held = held_changes()?;
        held.outstanding_holds
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Some(CountedHold(held))
    }
}

/// The [`HeldChanges`] of the [`with_one_change_commits`] scope the current
/// task is in.
pub(crate) fn held_changes() -> Option<Arc<HeldChanges>> {
    HELD_CHANGES.try_with(Arc::clone).ok()
}

/// [`with_same_record_commits`], where the metastore changes of `work` are
/// held back from the dataset's log entirely ([`HeldChanges`]) instead of
/// being applied and buffered as they are made. The owner hands them over as
/// one change with [`AfterCommit::commit_held`], so no other writer's flush
/// can commit part of them, and dropping the scope's result unhanded drops
/// them without anything reaching the log. The scope's own reads see them.
pub async fn with_one_change_commits<F: std::future::Future>(
    work: F,
) -> (F::Output, AfterCommit, Arc<HeldChanges>) {
    let held = Arc::new(HeldChanges::default());
    let (output, after) = same_record_scope(
        Arc::new(AfterCommit::default()),
        HELD_CHANGES.scope(Arc::clone(&held), work),
    )
    .await;
    (output, after, held)
}

/// The commit scope of the current task, to run a task it spawns in
/// ([`Self::enter`]): a task-local does not cross `tokio::spawn`, so without
/// it the spawned part of a write would commit on its own.
#[derive(Clone)]
pub(crate) struct CommitScopeHandle {
    deferred: Option<CommitScope>,
    changes: Option<Arc<ScopeChanges>>,
    after: Option<Arc<AfterCommit>>,
    held: Option<Arc<HeldChanges>>,
}

impl CommitScopeHandle {
    /// The current task's commit scope, if any.
    pub(crate) fn current() -> Self {
        Self {
            deferred: DEFERRED_COMMITS.try_with(|scope| *scope).ok(),
            changes: SCOPE_CHANGES.try_with(Arc::clone).ok(),
            after: AFTER_COMMIT.try_with(Arc::clone).ok(),
            held: HELD_CHANGES.try_with(Arc::clone).ok(),
        }
    }

    /// Run `work` in this scope.
    pub(crate) fn enter<'a, F>(self, work: F) -> futures::future::BoxFuture<'a, F::Output>
    where
        F: std::future::Future + Send + 'a,
        F::Output: Send + 'a,
    {
        use futures::FutureExt;
        let work = match self.held {
            Some(held) => HELD_CHANGES.scope(held, work).boxed(),
            None => work.boxed(),
        };
        let work = match self.after {
            Some(after) => AFTER_COMMIT.scope(after, work).boxed(),
            None => work,
        };
        let work = match self.changes {
            Some(changes) => SCOPE_CHANGES.scope(changes, work).boxed(),
            None => work,
        };
        match self.deferred {
            Some(deferred) => DEFERRED_COMMITS.scope(deferred, work).boxed(),
            None => work,
        }
    }
}

async fn same_record_scope<F: std::future::Future>(
    after: Arc<AfterCommit>,
    work: F,
) -> (F::Output, AfterCommit) {
    let changes = Arc::clone(&after.changes);
    let output = DEFERRED_COMMITS
        .scope(
            CommitScope::SameRecord,
            AFTER_COMMIT.scope(Arc::clone(&after), SCOPE_CHANGES.scope(changes, work)),
        )
        .await;
    (output, after.take())
}

/// Whether the current task is inside [`with_deferred_commits`] or
/// [`with_same_record_commits`].
#[must_use]
pub fn commits_deferred() -> bool {
    DEFERRED_COMMITS.try_with(|_| ()).is_ok()
}

/// Commit a write path's metastore changes at its acknowledgement point, unless
/// the task is inside [`with_same_record_commits`], whose owner commits them.
///
/// # Errors
///
/// Returns the catalog's error when the commit is not accepted.
pub async fn commit_at_acknowledgement(catalog: &dyn MetadataCatalog) -> CatalogResult<()> {
    if DEFERRED_COMMITS.try_with(|scope| *scope) == Ok(CommitScope::SameRecord) {
        return Ok(());
    }
    catalog.commit_pending().await
}

/// [`commit_at_acknowledgement`] for a write to one table: other tables'
/// pending changes stay pending, so they still commit with their own
/// acknowledgement points.
///
/// # Errors
///
/// Returns the catalog's error when the commit is not accepted.
pub async fn commit_at_acknowledgement_for(
    catalog: &dyn MetadataCatalog,
    table_id: &str,
) -> CatalogResult<()> {
    if DEFERRED_COMMITS.try_with(|scope| *scope) == Ok(CommitScope::SameRecord) {
        return Ok(());
    }
    catalog.commit_pending_for(table_id).await
}

/// What [`MetadataCatalog::follow_commits`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FollowedCommits {
    /// The catalog's revision. The commit of a change buffered earlier keeps it.
    pub revision: u64,
    /// When the writer prepared the oldest commit after the caller's
    /// `served_revision`, as Unix milliseconds on the writer's clock; `None`
    /// when the caller serves every commit read (or this instance alone
    /// writes the metastore).
    pub oldest_unserved_ms: Option<u64>,
    /// The latest served revision with a recorded commit time, and that time.
    pub timed_revision: Option<(u64, u64)>,
}

/// The tombstones a fenced compaction commit clears
/// ([`MetadataCatalog::commit_compaction_fenced`]).
#[derive(Debug, Clone, Copy)]
pub enum TombstoneClear<'a> {
    /// Every delete file and insert record whose sequence number is at or below
    /// this cutoff.
    Through(i64),
    /// Exactly the delete files `retire` lists, by id, and no insert record: the
    /// position deletes a rewrite of some of a table's files applied. Each
    /// `relink` pair names a delete file that stays, by id, and the path of the
    /// data file it now applies to: the rewrite's link of the file it named in
    /// the new snapshot's folder. Only a catalog whose data files live in
    /// per-snapshot folders takes a relink.
    DeleteFiles {
        /// The ids of the delete files the commit removes.
        retire: &'a [String],
        /// Delete files the commit keeps, by id, each with the data file path it
        /// now applies to.
        relink: &'a [(String, String)],
    },
}

/// A snapshot's data files and the index runs uploaded for them.
#[derive(Clone, Copy)]
pub struct SnapshotManifest<'a> {
    /// Physical files in the new snapshot.
    pub files: &'a [SnapshotFile],
    /// The uploaded full-text runs, when the table indexes text.
    pub full_text_runs: &'a [IndexRunRecord],
    /// Lookup runs uploaded for the manifest files in this commit.
    pub lookup_runs: &'a [IndexRunRecord],
}

impl<'a> From<&'a [SnapshotFile]> for SnapshotManifest<'a> {
    fn from(files: &'a [SnapshotFile]) -> Self {
        Self {
            files,
            full_text_runs: &[],
            lookup_runs: &[],
        }
    }
}

/// What [`MetadataCatalog::stage_table_statistics`] stored, for the commit that
/// records the statistics. Empty for a metastore that keeps them in its record.
#[derive(Default)]
pub struct StagedTableStatistics {
    pub(crate) parts: Option<Box<dyn std::any::Any + Send + Sync>>,
}

/// The statistics record a commit writes with its other changes.
#[derive(Clone, Copy)]
pub struct StatisticsCommit<'a> {
    /// The record.
    pub record: &'a TableStatistics,
    /// What was stored for the record beforehand. A part of the record that is
    /// not among it is stored by the commit.
    pub staged: Option<&'a StagedTableStatistics>,
}

/// Trait for metadata catalog operations.
///
/// This trait provides the core operations needed to manage a Cayenne catalog,
/// including table creation and file tracking.
///
/// A catalog may defer committing a change only inside [`with_deferred_commits`];
/// everywhere else, a change is durable when its method returns.
#[async_trait]
pub trait MetadataCatalog: Send + Sync {
    /// Access backend-specific operations through a concrete catalog reference.
    fn as_any(&self) -> &dyn std::any::Any;

    /// The catalog a provider instance's hand-over fence forwards to, when
    /// this is one, and otherwise `None`. A provider opened over the catalog
    /// handle another instance returned fences its changes against its own
    /// admission only, and not also against the instance it may replace.
    fn unfenced(&self) -> Option<Arc<dyn MetadataCatalog>>;

    /// Commit every table publication together, or leave all tables unchanged.
    async fn commit_publications(
        &self,
        publications: &[CatalogPublication<'_>],
    ) -> CatalogResult<()>;

    /// Make every change accepted so far durable, before something that depends
    /// on it is acknowledged: a source position, a returned write. A catalog that
    /// makes each change durable as it is accepted returns at once. No default, so
    /// every implementation (and every wrapper) answers it explicitly.
    async fn commit_pending(&self) -> CatalogResult<()>;

    /// As [`Self::commit_pending`], for the changes to one table: what a
    /// single dataset's acknowledgement depends on. Changes to other tables may
    /// stay pending, and so may a change of the table that another caller lets
    /// join a commit ([`Self::commit_pending_for_joining`]), which nothing this
    /// caller acknowledges depends on. No default, as for
    /// [`Self::commit_pending`].
    async fn commit_pending_for(&self, table_id: &str) -> CatalogResult<()>;

    /// Discard the uncommitted changes of a failed same-record scope before a
    /// reload or another write can publish them without their replacement.
    /// Implementations that cannot defer a record return a structured error.
    async fn discard_same_record_scope(
        &self,
        table_id: &str,
        scope: Arc<ScopeChanges>,
    ) -> CatalogResult<()>;
    /// A number that changes whenever `table_id`'s state in this catalog
    /// changes, including a change applied and not committed yet. `None` when
    /// the catalog commits every change as it is made, so it holds no change
    /// back for [`Self::commit_held`]. No default, as for
    /// [`Self::commit_pending`].
    async fn table_change_revision(&self, table_id: &str) -> Option<u64>;

    /// Apply `actions`, which a [`with_one_change_commits`] scope held back,
    /// as one change of `table_id`'s log, unless the table's state changed
    /// since `base` ([`Self::table_change_revision`]): then nothing is applied
    /// and this returns `Ok(false)`. A change the log refuses is an error for
    /// this caller alone; it does not stop the log. Commit it with
    /// [`Self::commit_pending_for`]. No default, as for [`Self::commit_pending`].
    async fn commit_held(
        &self,
        table_id: &str,
        base: u64,
        actions: Vec<cayenne_metastore_actions::Action>,
    ) -> CatalogResult<bool>;

    /// As [`Self::commit_pending_for`], for a change nobody waits on, such as a
    /// compaction's: for up to `join_for`, a commit another change begins may
    /// carry it, and only then does it begin a commit of its own. A catalog that
    /// commits one record at a time would otherwise make a write that arrives
    /// meanwhile wait for that commit before its own. Call it in the deferred
    /// scope that buffered the change ([`with_deferred_commits`]), which is how
    /// the catalog tells it from other callers' changes, and holding nothing a
    /// write needs, or no such commit can begin. No default, as for
    /// [`Self::commit_pending`].
    async fn commit_pending_for_joining(
        &self,
        table_id: &str,
        join_for: std::time::Duration,
    ) -> CatalogResult<()>;

    /// Wait until every change this catalog has begun has finished or been
    /// abandoned, a change whose caller stopped waiting for it included, so a
    /// read that starts after this returns sees each such change's outcome. A
    /// table opened over another table's pins calls it once the other's writes
    /// have ended and before it reads the table (`crate::provider::hand_over`).
    /// No default, as for [`Self::commit_pending`].
    ///
    /// # Errors
    ///
    /// Returns the catalog's error when it cannot tell.
    async fn settle_changes(&self) -> CatalogResult<()>;

    /// Whether this catalog commits a dataset's source position in the same
    /// record as the data it covers. When it does, a CDC write stages its
    /// position with its changes, and a checkpoint records the position before
    /// [`Self::commit_pending_for`], so the source is acknowledged only once both
    /// are durable together. Otherwise the source's own checkpoint store saves
    /// the position after the data commits. No default, as for
    /// [`Self::commit_pending`].
    fn commits_source_positions(&self) -> bool;

    /// Page undelivered write-back markers by sequence and primary key.
    async fn list_pending_write_back(
        &self,
        table_id: &str,
        limit: usize,
        after: Option<&(i64, Vec<u8>)>,
    ) -> CatalogResult<Vec<(Vec<u8>, i64)>>;

    /// Clear delivered markers only when no newer sequence has replaced them.
    async fn clear_pending_write_back(
        &self,
        table_id: &str,
        keys: &[(Vec<u8>, i64)],
    ) -> CatalogResult<()>;

    /// Count undelivered write-back markers.
    async fn pending_write_back_count(&self, table_id: &str) -> CatalogResult<i64>;

    /// Initialize the catalog, creating necessary tables if they don't exist.
    async fn init(&self) -> CatalogResult<()>;

    /// Bring this instance's view of `table_id` up to the commits another
    /// instance made to it: on a replica of an object-native location, one
    /// conditional read of the dataset head, and the records after it when it
    /// moved. Returns the catalog's revision afterwards: a table reloads what
    /// it caches from the catalog when the revision differs from the one it
    /// last loaded at, so a reload that failed, or another table's follow, is
    /// caught up by the next call. The commit of a change buffered earlier does
    /// not change the revision, so a table also compares the committed state
    /// where it has one. A metastore this instance alone writes is always
    /// current and returns a constant.
    ///
    /// No default: a wrapper must forward it, or its replica never sees new
    /// commits.
    ///
    /// # Errors
    ///
    /// [`CatalogError::LocationUnreachable`] when the location did not answer
    /// the read; any other error when what it answered cannot be applied.
    async fn follow_commits(
        &self,
        table_id: &str,
        served_revision: u64,
    ) -> CatalogResult<FollowedCommits>;

    /// Whether this instance may write `table_id`'s data to its location: open
    /// while it writes the table, closed while another instance does. Every
    /// data-file write and delete of a table checks it first, so an instance
    /// that does not write a table leaves no object behind.
    ///
    /// No default: a wrapper must forward it, or a replica writes data files.
    fn data_write_gate(&self, table_id: &str) -> DataWriteGate;

    /// List all table names in the catalog.
    async fn list_table_names(&self) -> CatalogResult<Vec<String>>;

    /// Create a new table.
    async fn create_table(&self, options: CreateTableOptions) -> CatalogResult<String>;

    /// Get table metadata by name.
    async fn get_table(&self, table_name: &str) -> CatalogResult<TableMetadata>;

    /// Replace the stored Arrow schema for an existing table (widening schema
    /// evolution).
    ///
    /// Overwrites `cayenne_table.schema_json` for `table_id` with the
    /// IPC-serialized `schema` (the same serialization `create_table` uses).
    /// Callers are responsible for ensuring the new schema is a lossless
    /// widening of the stored one (added nullable columns / widened types) —
    /// existing data files are NOT rewritten; scans adapt old files to the
    /// evolved schema at read time. Idempotent: re-applying the same schema is
    /// a plain single-row UPDATE to the same value.
    async fn update_table_schema(&self, table_id: &str, schema: &SchemaRef) -> CatalogResult<()>;

    /// Persist `schema` and drop every persisted statistics blob for this table
    /// in the same transaction: the table aggregate, the snapshot-file cache,
    /// and `cayenne_cold_tier_file.statistics_blob`.
    ///
    /// Also used when schema evolution has an outstanding row-count delta,
    /// whose process-local reservation cannot protect the count after reopening.
    /// Used when a widening changes a decimal column's scale. Vortex stores
    /// unscaled integers and decodes them with the current schema's scale, so
    /// publishing the new schema while leaving those blobs in place would
    /// prune matching rows (123.45 at scale 2 becomes 1.2345 at scale 4).
    async fn update_table_schema_dropping_statistics(
        &self,
        table_id: &str,
        schema: &SchemaRef,
    ) -> CatalogResult<()>;

    /// Point `table_id` at `new_snapshot_id` (`UUIDv7` string) if it still points
    /// at `replaced_snapshot_id`. Only the pointer changes: unlike
    /// [`Self::commit_compaction`], delete files, insert records and protected
    /// snapshots are left as they are.
    ///
    /// Changes nothing and returns [`CatalogError::SnapshotReplaced`] when the
    /// table no longer points at `replaced_snapshot_id`, as
    /// [`Self::commit_compaction`] does.
    ///
    /// `read_files` is `Some` for a replacement that keeps the replaced
    /// snapshot's rows: the names, as its manifest records them, of the files
    /// it read of that snapshot. The commit then also changes nothing and
    /// returns [`CatalogError::SnapshotFilesChanged`] when the replaced
    /// snapshot's manifest names a file with rows outside them, one another
    /// writer committed after the replacement read the snapshot. Checked in
    /// the same transaction or state lease as the pointer.
    async fn set_current_snapshot(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        read_files: Option<&[String]>,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
    ) -> CatalogResult<()>;

    /// Increment the table's sequence number and return the new value.
    ///
    /// Sequence numbers are used to order operations (inserts and deletes).
    /// This method atomically increments and returns the new sequence.
    async fn increment_sequence_number(&self, table_id: &str) -> CatalogResult<i64>;

    /// Get the current sequence number for a table.
    async fn get_sequence_number(&self, table_id: &str) -> CatalogResult<i64>;

    /// Reserve `count` consecutive sequence numbers for this table in one atomic
    /// operation and return the *first* number of the reserved block.
    /// `count` must be at least 1.
    ///
    /// The caller may then use `[result, result + count)` locally (e.g. `result`,
    /// `result+1`) without any further catalog round-trips. This is the
    /// recommended way for writers that need more than one sequence number for a
    /// logical operation (most notably the on-conflict/upsert path, which needs a
    /// delete sequence and a higher insert sequence for the replacement rows).
    ///
    /// On serialized backends such as the embedded `SQLite` metastore, this
    /// significantly reduces writer-lock acquisitions and RPC latency compared
    /// with calling `increment_sequence_number` multiple times.
    ///
    /// The returned value is guaranteed to be unique and strictly increasing
    /// across all calls for the table (modulo crashes that lose in-flight
    /// reservations — gaps are acceptable for the sequence ordering contract).
    async fn reserve_sequence_numbers(&self, table_id: &str, count: u32) -> CatalogResult<i64>;

    /// Add a delete file (deletion vector) for a data file.
    ///
    /// Tracks a deletion vector file that marks rows as deleted in a specific
    /// virtual file (`ListingTable`).
    async fn add_delete_file(&self, delete_file: DeleteFile) -> CatalogResult<String>;

    /// Atomically add every deletion-vector file produced by one logical delete.
    /// If any row fails validation or insertion, none become visible.
    async fn add_delete_files(&self, delete_files: Vec<DeleteFile>) -> CatalogResult<()>;

    /// Atomically commit deletion-vector rows and an inline-data rewrite for
    /// one logical delete. A failure leaves both catalog areas unchanged.
    ///
    /// `replaced_delete_file_ids` names delete-file rows that `delete_files`
    /// supersede: a position deletion vector that holds every position deleted
    /// from its data file replaces the earlier ones for that file. They are
    /// removed in the same transaction, so no reader sees a file's deletions
    /// missing or counted from two rows.
    ///
    /// `removed_files` names data files the delete takes out of the current
    /// snapshot whole, in the same commit; their earlier vectors must be among
    /// `replaced_delete_file_ids`. The commit fails, changing nothing, with
    /// [`CatalogError::SnapshotReplaced`] once the snapshot is no longer current
    /// and with [`CatalogError::InvalidOperationCausedBy`] when it does not name
    /// one of the files. Only a catalog that keeps the retirement record
    /// ([`Self::keeps_retirement_record`]) removes files; any other refuses a
    /// non-empty `removed_files`.
    async fn commit_delete_files_with_inlined_rewrite(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        replaced_delete_file_ids: Vec<String>,
        removed_files: RemovedDataFiles,
    ) -> CatalogResult<()>;

    /// Atomically persist all metadata effects of one mem-tier seal or checkpoint.
    /// Failure leaves the catalog unchanged; visibility publication remains the caller's job.
    async fn commit_mem_tier_durable(&self, commit: MemTierDurableCommit) -> CatalogResult<()>;

    /// Get all active delete files for a table (across all virtual files).
    async fn get_table_delete_files(&self, table_id: &str) -> CatalogResult<Vec<DeleteFile>>;

    /// Get orphan-eligible key-based delete files for a table, bounded by `limit`.
    ///
    /// Returns rows that are both key-based (`source_data_file_path IS NULL` — the
    /// reliable discriminator, since the catalog does not persist `deletion_type`)
    /// and at or below `max_sequence` (`sequence_number <= max_sequence`). The
    /// caller passes the surviving-sequence floor as `max_sequence`: a key DV with
    /// delete sequence `D` only shadows data with sequence `< D`, so once the floor
    /// is `>= D` it shadows nothing and is safe to remove.
    ///
    /// This is the bounded query the orphaned-DV cleanup sweep uses instead of
    /// fetching every delete-file row and filtering in memory; `limit` caps the
    /// per-sweep working set (the sweep requeues if more remain).
    async fn get_orphan_eligible_delete_files(
        &self,
        table_id: &str,
        max_sequence: i64,
        limit: usize,
    ) -> CatalogResult<Vec<DeleteFile>>;

    /// Remove delete files (deletion vectors) by ID for a table.
    async fn remove_delete_files(
        &self,
        table_id: &str,
        delete_file_ids: &[String],
    ) -> CatalogResult<()>;

    /// Atomically replace the key deletion vectors `replaced_ids` of a table with
    /// `replacement`, one vector that holds each of their keys at that key's
    /// highest delete sequence: remove them and add it in one commit.
    ///
    /// Conditional: returns `Ok(false)` and changes nothing when any of
    /// `replaced_ids` is no longer live (an overwrite, a rewrite or a sweep
    /// removed it after the caller read it), so a replacement built from a stale
    /// list never brings back a delete that another commit removed.
    ///
    /// Only a catalog that keeps the retirement record
    /// ([`Self::keeps_retirement_record`]) replaces vectors, as only it retires
    /// the replaced files instead of deleting them at once; any other returns an
    /// error.
    async fn replace_key_delete_files(
        &self,
        table_id: &str,
        replaced_ids: &[String],
        replacement: DeleteFile,
    ) -> CatalogResult<bool>;

    /// Clear all delete files for a table.
    ///
    /// This is called after compaction to remove deletion vectors that have been
    /// applied to the data files.
    async fn clear_delete_files(&self, table_id: &str) -> CatalogResult<()>;

    /// Add an insert record for a primary key with its sequence number.
    ///
    /// Insert records track PKs that were re-inserted after being deleted.
    /// The sequence number determines ordering: if `insert_sequence` > `delete_sequence`
    /// for a PK, the row is visible; otherwise it's filtered out.
    ///
    /// Uses INSERT OR REPLACE to update the sequence if the PK already exists.
    ///
    /// # Arguments
    ///
    /// * `table_id` - The table to add the insert record to
    /// * `pk_bytes` - The primary key bytes (from `RowConverter` or Int64 encoding)
    /// * `sequence_number` - The sequence at which this insert occurred
    async fn add_insert_record(
        &self,
        table_id: &str,
        pk_bytes: Vec<u8>,
        sequence_number: i64,
    ) -> CatalogResult<()>;

    /// Add multiple insert records in a batch.
    ///
    /// More efficient than calling `add_insert_record` multiple times.
    async fn add_insert_records_batch(
        &self,
        table_id: &str,
        pk_bytes_list: Vec<Vec<u8>>,
        sequence_number: i64,
    ) -> CatalogResult<()>;

    /// Atomically commit the catalog side of an on-conflict (upsert)
    /// deletion.
    ///
    /// Implementations MUST commit every delete-file row and its corresponding
    /// reinsert metadata in one durable transaction. The caller allocates
    /// the needed sequence numbers (via `reserve_sequence_numbers` or
    /// `increment_sequence_number`) before this call, so a failed transaction
    /// may leave a sequence-number gap, but it must not leave a partially
    /// committed delete-file / reinsert-metadata pair. A non-atomic implementation
    /// reintroduces the crash window this method exists to close.
    /// When reinsert keys are provided, `delete_files` must include at least one
    /// key-based delete file so the reinsert sequence has delete-vector keys to
    /// stamp, and `insert_sequence` must be greater than each delete file's
    /// sequence number so replacement rows remain visible.
    ///
    /// This replaces the legacy 3-call sequence on the on-conflict path
    /// (`add_delete_file` per file → `add_insert_records_batch`), which
    /// left a crash window where the catalog could persist deletion
    /// records without their corresponding insert sequences. After
    /// restart, the new row (already in the data files) would then be
    /// permanently hidden by the deletion filter — see
    /// [`crate::provider::table::CayenneTableProvider::apply_on_conflict_deletions`]
    /// for the original sequence.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction cannot be opened, any insert
    /// fails, or the commit fails. Failures roll back the entire txn —
    /// the catalog is unchanged.
    async fn commit_on_conflict_deletions(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<()>;

    /// Stage-A fold for a pipelined CDC upsert: commit the on-conflict deletion
    /// metadata (delete files + reinsert metadata + protected-snapshot sequence)
    /// AND INSERT the inline tombstone (Option D, `published = false`) for any
    /// inlined rows the upsert replaces. Backends that override this method fold
    /// both into the SAME backend transaction (one writer acquisition); the
    /// trait's DEFAULT implementation below preserves the equivalent
    /// two-transaction behavior (`commit_on_conflict_deletions` then
    /// `add_inlined_delete`).
    ///
    /// This is the single-transaction equivalent of calling
    /// [`Self::commit_on_conflict_deletions`] immediately followed by
    /// [`Self::add_inlined_delete`] with `published = false`: it preserves the
    /// exact statement order (delete files → reinsert metadata → snapshot sequence →
    /// tombstone INSERT) but acquires the process-wide metastore writer **once**
    /// instead of twice. On a serialized backend (the embedded `SQLite` metastore
    /// WAL-serializes every writer across all tables) this halves the writer
    /// round-trips a heavy-upsert table's staged batch pays, which is the
    /// dominant per-batch metastore-queueing term under sustained CDC load.
    ///
    /// `inline_tombstone` carries the already-serialized deletion IPC and key
    /// count; its `inlined_id` (if empty) is generated inside the transaction and
    /// returned so the owning snapshot's finalize can flip exactly that tombstone
    /// to `published = true` via [`Self::mark_inlined_delete_published`]. Returns
    /// `None` when no inline tombstone was supplied.
    ///
    /// Durability ordering is unchanged versus the two-call form: the staging WAL
    /// (which lists the replacement files) is written by the caller BEFORE this
    /// method runs, and the Stage-B `published` flip runs strictly AFTER, so the
    /// Option-D exactly-once crash matrix holds. Folding the two writes into one
    /// transaction is strictly safer than the prior two-transaction form — it
    /// removes the intermediate crash state where the snapshot sequence was
    /// durable but the tombstone was not.
    ///
    /// `pending_durable_flips` carries `inlined_id`s of PREVIOUSLY-finalized
    /// tombstones (cycle-4 lever b1★) whose owning Stage-B activated them in
    /// memory but deferred their durable `published = 1` flip. They are applied as
    /// extra `UPDATE … SET published = 1` statements inside this SAME transaction,
    /// so the deferred flips cost NO additional metastore-writer acquisition —
    /// they ride this batch's commit. Idempotent: an id whose row was already
    /// flipped or cleared by a checkpoint is a no-op UPDATE. They are applied
    /// LAST (after the tombstone INSERT) and only durably take effect on commit,
    /// so a rollback leaves them un-flipped — and the caller only removes them
    /// from its in-memory pending queue on commit success, so a failed commit
    /// re-defers them to the next batch (or the maintenance drain). Their durable
    /// `published = 0` state is independently crash-healed by
    /// `publish_orphan_inlined_deletes` on reopen, so a never-committed flip never
    /// resurfaces a row.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction cannot be opened, any statement fails,
    /// or the commit fails. In the single-transaction override (`CayenneCatalog`)
    /// a failure rolls back the whole transaction, leaving the catalog unchanged
    /// (no partial delete-file / reinsert-metadata / snapshot-sequence / tombstone /
    /// pending-flip state). The trait DEFAULT implementation below is NOT atomic
    /// across its steps — it runs `commit_on_conflict_deletions`, then the
    /// deferred `published = 1` flips, then the tombstone INSERT as separate
    /// calls, so a failure in a later step can leave earlier writes already
    /// committed. Exactly-once still holds: the caller only clears its in-memory
    /// pending-flip queue on overall success, and any orphaned `published = 0`
    /// tombstone is crash-healed on reopen by `publish_orphan_inlined_deletes`.
    #[expect(clippy::too_many_arguments)]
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
        // Default: preserve the previous two-transaction behavior for any
        // implementor without a single-transaction primitive. `CayenneCatalog`
        // overrides this to fold all writes into one transaction.
        self.commit_on_conflict_deletions(
            delete_files,
            table_id,
            insert_pk_bytes_list,
            insert_sequence,
            snapshot_sequence,
        )
        .await?;
        // Apply the deferred durable flips (b1★). Not transactional in the default
        // path, but each is an idempotent single-row UPDATE and the caller only
        // clears its in-memory queue on overall success.
        for inlined_id in pending_durable_flips {
            self.mark_inlined_delete_published(table_id, inlined_id)
                .await?;
        }
        match inline_tombstone {
            Some(tombstone) => Ok(Some(self.add_inlined_delete(tombstone).await?)),
            None => Ok(None),
        }
    }

    /// Get all insert records for a table.
    ///
    /// Returns a map of PK bytes to their sequence numbers.
    async fn get_insert_records(&self, table_id: &str) -> CatalogResult<HashMap<Box<[u8]>, i64>>;

    /// Clear all insert records for a table.
    ///
    /// Called after compaction when deletions and insert records have been merged.
    async fn clear_insert_records(&self, table_id: &str) -> CatalogResult<()>;

    /// Set the sequence number for a snapshot.
    ///
    /// This records when the snapshot was created relative to deletions.
    /// Used for Iceberg-style sequence ordering: deletions only apply to
    /// snapshots with sequence <= `delete_sequence`.
    ///
    /// `files` names the files of a new protected snapshot, which has no
    /// manifest rows yet, in the same commit that makes it live, so that no
    /// crash leaves the files of a snapshot that never became live named, where
    /// no sweep reclaims them. `None` when there is no manifest to record.
    async fn set_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
        sequence_number: i64,
        files: Option<&[SnapshotFile]>,
    ) -> CatalogResult<()>;

    /// Get the sequence number for a snapshot.
    ///
    /// Returns `None` if the snapshot has no sequence (created before sequence tracking).
    async fn get_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<Option<i64>>;

    /// Get all snapshot sequences for a table.
    ///
    /// Returns a map of `snapshot_id` -> `sequence_number` for all snapshots
    /// that have sequence tracking enabled.
    async fn get_all_snapshot_sequences(
        &self,
        table_id: &str,
    ) -> CatalogResult<HashMap<String, i64>>;

    /// Clear the sequence record for a specific snapshot.
    ///
    /// This is used when a protected snapshot is superseded by a newer one.
    /// The old sequence record becomes orphaned and can be cleaned up.
    async fn clear_snapshot_sequence(&self, table_id: &str, snapshot_id: &str)
    -> CatalogResult<()>;

    /// Atomically update snapshot and clear delete files in a single transaction.
    ///
    /// Clears ALL delete files / insert records / protected-snapshot sequence
    /// rows for the table. This is only correct when the rewrite excluded
    /// concurrent writers (it held `write_lock` throughout). For the concurrent
    /// key-delete path use [`Self::commit_compaction_fenced`] instead.
    ///
    /// `replaced_snapshot_id` is the snapshot the compaction was built from. The
    /// commit changes nothing and returns [`CatalogError::SnapshotReplaced`] when
    /// the table no longer points at it: a replacement committed while the
    /// compaction ran, and committing over it would bring the replaced rows back.
    async fn commit_compaction(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
    ) -> CatalogResult<()>;

    /// Sequence-fenced variant of [`Self::commit_compaction`] for compactions
    /// that ran concurrently with writers.
    ///
    /// In one transaction, in this order (matching `commit_compaction`'s
    /// crash-safety ordering), with `clear` as [`TombstoneClear::Through`] a
    /// `cutoff`:
    /// 1. `DELETE FROM cayenne_delete_file       WHERE table_id = ? AND sequence_number <= cutoff`
    /// 2. `DELETE FROM cayenne_insert_record     WHERE table_id = ? AND sequence_number <= cutoff`
    /// 3. `DELETE FROM cayenne_snapshot_sequence WHERE table_id = ? AND snapshot_id IN (protected_snapshot_ids_to_clear)`
    /// 4. `UPDATE cayenne_table SET current_snapshot_id = ? WHERE table_id = ?`
    ///
    /// Delete files / insert records with `sequence_number > cutoff` (deletes or
    /// upserts that committed after the rewrite captured its cutoff) are
    /// preserved, as are protected snapshots not named in
    /// `protected_snapshot_ids_to_clear` (created during the rewrite window).
    /// Protected snapshots are cleared by explicit id rather than by sequence
    /// because their `sequence_number` column records the delete-fence at
    /// creation, not the snapshot's own creation sequence.
    ///
    /// `replaced_snapshot_id` is checked as in [`Self::commit_compaction`]. Every
    /// id in `protected_snapshot_ids_to_clear` must also still be registered: the
    /// commit changes nothing and returns
    /// [`CatalogError::ProtectedSnapshotsReplaced`] when one is not, because a
    /// writer that merged or removed it since the rewrite folded it would
    /// otherwise leave the rewritten rows registered twice. `read_files` is
    /// checked as in [`Self::set_current_snapshot`].
    ///
    /// With [`TombstoneClear::DeleteFiles`], steps 1 and 2 instead delete exactly
    /// the listed delete files and no insert record, and point each relinked
    /// delete file at its new data file path.
    ///
    /// `table_statistics` replaces the table's statistics record in the same
    /// commit, so no stop leaves the new snapshot with the statistics of the rows
    /// it replaced; `None` leaves the record as it is.
    #[expect(
        clippy::too_many_arguments,
        reason = "The replacement manifest and statistics are optional and independent of the snapshot and sequence guards"
    )]
    async fn commit_compaction_fenced(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        clear: TombstoneClear<'_>,
        protected_snapshot_ids_to_clear: &[String],
        read_files: Option<&[String]>,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
        table_statistics: Option<StatisticsCommit<'_>>,
    ) -> CatalogResult<()>;

    /// Commit a compaction in place on `snapshot_id`, the table's current
    /// snapshot: `inputs` (paths as its manifest names them) leave it,
    /// `outputs.files` join it under `snapshot_id` whatever snapshot they were
    /// written for, and `applied_deletes`, the ids of the position deletes the
    /// outputs already apply, retire with the inputs. Every other file of the
    /// snapshot keeps its entry, so files appended while the compaction ran
    /// need no carrying, and the snapshot id does not change.
    ///
    /// Returns [`CatalogError::ChangeOvertaken`], having changed nothing, when
    /// `snapshot_id` is no longer current, an input is no longer in it, or the
    /// position deletes on the inputs are not exactly `applied_deletes`. A
    /// catalog without the object-native log returns
    /// [`CatalogError::InvalidOperationNoSource`]: its compactions commit a new
    /// snapshot instead.
    async fn commit_replace_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        inputs: &[String],
        applied_deletes: &[String],
        outputs: crate::catalog::SnapshotManifest<'_>,
    ) -> CatalogResult<()>;

    /// Atomically swap a subset of protected snapshots for a single merged
    /// snapshot (fast protected-snapshot compaction, "Step 1").
    ///
    /// Runs in one transaction:
    /// 1. CAS guard: verifies every `old_snapshot_id` still has a sequence row.
    /// 2. Deletes those sequence rows.
    /// 3. Inserts the new merged snapshot's sequence row.
    ///
    /// Unlike [`commit_compaction`], this does NOT touch `current_snapshot_id`,
    /// delete files, or insert records — the current snapshot is unchanged, so
    /// its deletion vectors must remain intact (the merged inputs only had
    /// deletions with `seq > max_delete_seq_at_creation` applied during the
    /// rewrite, while `current` still relies on the full delete-file set).
    ///
    /// Returns `Ok(false)` if any input snapshot is no longer active (the
    /// caller should discard the rewritten output and retry on a later trigger).
    ///
    /// `files` names the files of the merged snapshot, which has no manifest
    /// rows yet, in the same commit as the swap, so that no crash leaves the
    /// files of a snapshot that never became live named, where no sweep
    /// reclaims them. `None` when the caller recorded the manifest already.
    async fn swap_protected_snapshots(
        &self,
        table_id: &str,
        old_snapshot_ids: &[String],
        new_snapshot_id: &str,
        new_sequence_number: i64,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
    ) -> CatalogResult<bool>;

    /// Atomically commit an overwrite: update the snapshot pointer, clear all
    /// per-snapshot delete tracking, AND drop inlined data, inlined deletes,
    /// and table statistics — everything that belonged to the old snapshot
    /// and no longer applies once the user has replaced the table's contents.
    ///
    /// Differs from [`commit_compaction`] in that compaction PRESERVES inlined
    /// data (the inlined memtable is still valid for the new snapshot — the
    /// rewrite only consolidates Vortex files). Overwrite REPLACES everything,
    /// so anything keyed on the old snapshot must be dropped atomically with
    /// the pointer flip; otherwise a crash between the pointer flip and the
    /// (separate) inlined-data clear would leave stale inlined rows that scan
    /// would union into the new snapshot's results.
    ///
    /// `inlined` carries the overwrite's own replacement rows when the whole
    /// refresh was small enough to live in the metastore instead of in Vortex
    /// files. It is inserted AFTER the clear, inside the same transaction, so
    /// clear-then-replace is atomic exactly as clear-then-flip is: a crash
    /// mid-commit leaves the old snapshot and its old inline rows fully intact.
    /// `None` for a file-backed (or empty) overwrite.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction cannot be committed.
    ///
    /// `delete_files` are position deletion vectors on the new snapshot, hiding
    /// the copies of keys its incoming data repeated across record batches.
    ///
    /// `files` is the new snapshot's complete manifest, possibly empty, recorded
    /// in the same commit as the flip so that no crash leaves the files of a
    /// snapshot that never became current named, where no sweep reclaims them.
    /// `None` when the caller recorded the manifest already.
    ///
    /// `table_statistics` describes the new rows and is recorded after the
    /// clear, in the same commit, so no statistics record of the replaced rows
    /// can follow the flip; `None` leaves the table with no record.
    async fn commit_overwrite(
        &self,
        table_id: &str,
        new_snapshot_id: &str,
        inlined: Option<&InlinedData>,
        delete_files: &[crate::metadata::DeleteFile],
        manifest: Option<SnapshotManifest<'_>>,
        table_statistics: Option<&TableStatistics>,
    ) -> CatalogResult<()>;

    /// Add a partition to a table.
    async fn add_partition(&self, partition: PartitionMetadata) -> CatalogResult<String>;

    /// Get all partitions for a table.
    async fn get_partitions(&self, table_id: &str) -> CatalogResult<Vec<PartitionMetadata>>;

    /// Upsert table-level aggregate statistics.
    ///
    /// Replaces existing stats for the given table. The statistics blob contains
    /// a serialized Vortex `FileStatistics` flatbuffer with per-column stats.
    async fn upsert_table_statistics(&self, stats: &TableStatistics) -> CatalogResult<()>;

    /// Store now the parts of `stats` that a commit of them would store outside
    /// its record, for a caller that then commits while others wait. Pass the
    /// result to that commit ([`StatisticsCommit::staged`]) and keep it until the
    /// commit ends: dropping it gives up what no commit named. A wrapper must
    /// forward this.
    async fn stage_table_statistics(
        &self,
        stats: &TableStatistics,
    ) -> CatalogResult<StagedTableStatistics>;

    /// Get table-level aggregate statistics for a table.
    async fn get_table_statistics(&self, table_id: &str) -> CatalogResult<Option<TableStatistics>>;

    /// Clear table-level aggregate statistics for a table.
    async fn clear_table_statistics(&self, table_id: &str) -> CatalogResult<()>;

    /// The table's data files whose rows are in no published NDV sketch,
    /// which a writer opening the table sketches again (see
    /// [`TableStatistics::sketched_files`]). Empty for a metastore that does
    /// not track them.
    async fn unsketched_files(&self, table_id: &str) -> CatalogResult<Vec<String>>;

    /// Whether the table's statistics record claims an exact row count that the
    /// rows of its files, cold files and inlined entries contradict. A table
    /// without a record claims 0 rows, since its first record counts on from
    /// there. `false` when the two cannot be compared: while deletions hide
    /// rows the entries still list, when a file's unknown row count may be the
    /// difference, and for a metastore that does not compare them.
    async fn row_count_misses_rows(&self, table_id: &str) -> CatalogResult<bool> {
        let _ = table_id;
        Ok(false)
    }

    /// Upsert per-file footer statistics for listing-time pruning.
    async fn upsert_snapshot_file_statistics(
        &self,
        stats: &SnapshotFileStatistics,
    ) -> CatalogResult<()>;

    /// Get persisted per-file statistics for one object in a snapshot.
    async fn get_snapshot_file_statistics(
        &self,
        table_id: &str,
        snapshot_id: &str,
        file_path: &str,
    ) -> CatalogResult<Option<SnapshotFileStatistics>>;

    /// Drop per-file statistics rows for snapshots other than the current one.
    async fn clear_snapshot_file_statistics_except(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()>;

    /// Clear all per-file statistics rows for a table.
    async fn clear_snapshot_file_statistics(&self, table_id: &str) -> CatalogResult<()>;

    /// Upsert one row of the authoritative per-snapshot data-file manifest
    /// (`cayenne_snapshot_file`) — the complete file set for a snapshot.
    async fn upsert_snapshot_file(&self, file: &SnapshotFile) -> CatalogResult<()>;

    /// Upsert several rows of one snapshot's manifest, in one commit where the
    /// metastore can make it one. A table whose scans read only the manifest (its
    /// data is in the object-native location) records each write's files here
    /// before the write returns. Wrappers must forward this, not inherit the
    /// row-at-a-time default.
    async fn upsert_snapshot_files(&self, files: &[SnapshotFile]) -> CatalogResult<()> {
        for file in files {
            self.upsert_snapshot_file(file).await?;
        }
        Ok(())
    }

    /// Upsert rows of the manifest of `snapshot_id`, the snapshot `table_id`
    /// serves as current, in one commit that lands only while it is still the
    /// current one. An append into the current snapshot commits here: named in a
    /// snapshot another writer has since replaced, its rows would be in no
    /// snapshot a reader of the catalog scans, so it fails instead and may be
    /// retried. Every row must belong to `table_id` and `snapshot_id`.
    ///
    /// # Errors
    ///
    /// [`CatalogError::SnapshotReplaced`], changing nothing, when `table_id`
    /// points at another snapshot; [`CatalogError::InvalidOperationNoSource`]
    /// when a row names another table or snapshot.
    async fn upsert_current_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()>;

    /// Atomically replace the complete manifest for one snapshot. Readers see
    /// either the old complete set or the new complete set, never a partial
    /// prefix if an insert fails.
    async fn replace_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()>;

    /// Get the complete manifest file set for a snapshot. In the manifest
    /// snapshot model this is the scan's authoritative file source (rather than
    /// directory listing).
    async fn get_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<Vec<SnapshotFile>>;

    /// Get every manifest row for a table, across all snapshots. Drives
    /// physical-file GC: a snapshot can reference a data file that physically
    /// lives in another snapshot's directory (compaction references files in
    /// place), so a file is only safe to delete when NO live-or-protected
    /// snapshot's manifest references it. The caller filters these rows down to
    /// the live set and reconstructs the referenced physical paths.
    async fn get_all_snapshot_files(&self, table_id: &str) -> CatalogResult<Vec<SnapshotFile>>;

    /// The keys of the files of `table_id` that durably left the live set and
    /// are not yet deleted, or `None` when this catalog keeps no such record (the
    /// `SQLite` metastore) or cannot answer from committed state alone right now:
    /// a change to the table is applied here but not yet committed, its log's
    /// last commit has an unknown outcome, or an unresolved transaction reserves
    /// it. A key is the file's path relative to the table: `<snapshot>/<file>`
    /// for a data file, `<snapshot>/deletions/<file>` for a deletion vector,
    /// beside the table's directory. A sweep deletes only what this returns, so
    /// it never deletes a file that a commit which may not have landed took out
    /// of the live set.
    async fn retired_files(&self, table_id: &str) -> CatalogResult<Option<Vec<String>>>;

    /// Committed live and retired file keys; `None` when state cannot license cleanup.
    /// Wrappers must forward this read to the same authoritative state as retirement.
    async fn committed_file_keys(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<std::collections::BTreeSet<String>>>;

    /// Whether this catalog keeps the durable retirement record that
    /// [`Self::retired_files`] reads.
    fn keeps_retirement_record(&self) -> bool;

    /// Whether [`Self::upsert_snapshot_file_statistics`] saves the statistics
    /// a scan read from a data file's footer. A catalog that records a file's
    /// statistics only in the commit that adds it does not, and a scan does
    /// not offer them.
    fn saves_scan_file_statistics(&self) -> bool;

    /// How many committed files of snapshot `snapshot_id` of `table_id` are below
    /// `size` bytes, with a stamp of that snapshot's file set, as the catalog's
    /// state keeps them while records apply
    /// ([`cayenne_metastore_actions::DataFiles`]). `None` when the catalog keeps
    /// no such count, cannot read its committed state without waiting, holds no
    /// table `table_id`, or is a replica of a log another instance writes.
    ///
    /// Reads without waiting: a compaction trigger asks it on every write.
    /// Wrappers must forward it to the state their commits apply to.
    fn committed_files_below(
        &self,
        table_id: &str,
        snapshot_id: &str,
        size: u64,
    ) -> Option<cayenne_metastore_actions::FilesBelow>;

    /// Forget retired files of `table_id` that are deleted, by key, with their
    /// manifest rows and file statistics, in one commit. Returns `false` and
    /// commits nothing when the catalog keeps no retirement record, an
    /// unresolved transaction reserves the table, or a change to the table is
    /// not committed yet; a later sweep forgets them.
    async fn forget_retired_files(&self, table_id: &str, keys: &[String]) -> CatalogResult<bool>;

    /// The snapshots of `table_id` a committed record took out of the live set
    /// and the state still keeps, so a query that captured one before can
    /// resolve its files, each with the generation it was kept under (a
    /// snapshot made live again and replaced again has a new one); `None` when
    /// this catalog keeps no such record (the `SQLite` metastore) or cannot
    /// answer from committed state alone right now, as for
    /// [`Self::retired_files`]. Wrappers must forward this read.
    async fn replaced_snapshots(&self, table_id: &str)
    -> CatalogResult<Option<Vec<(String, u64)>>>;

    /// Forget replaced snapshots of `table_id` that no query reads any more,
    /// each only while it is still kept under the generation given, with every
    /// replaced snapshot that resolves through one, in one commit. Returns
    /// `false` and commits nothing when the catalog keeps no such record or an
    /// unresolved transaction reserves the table; a later sweep forgets them.
    /// Wrappers must forward this change.
    async fn forget_replaced_snapshots(
        &self,
        table_id: &str,
        snapshots: &[(String, u64)],
    ) -> CatalogResult<bool>;

    /// Drop all non-authoritative cached metadata rows for one snapshot that has
    /// left the live set — both its `cayenne_snapshot_file` manifest rows and its
    /// `cayenne_snapshot_file_statistics` stats-cache rows. Coupling the two
    /// deletions in one method keeps the sibling caches from drifting: a caller
    /// can never delete the manifest rows and forget the stats rows, or the reverse.
    async fn clear_snapshot_cached_metadata(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()>;

    /// Drop manifest rows for snapshots other than the given one (snapshot GC).
    async fn clear_snapshot_files_except(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()>;

    /// Clear all manifest rows for a table.
    async fn clear_snapshot_files(&self, table_id: &str) -> CatalogResult<()>;

    /// Drop the manifest rows of `file_names` (snapshot-relative file names) from
    /// one snapshot's manifest, for files removed from the snapshot in place (for
    /// example by file-based retention), so the manifest keeps naming only files
    /// the snapshot still holds.
    async fn remove_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        file_names: &[String],
    ) -> CatalogResult<()>;

    /// Check, when reopening an existing table outside `create_table` (as
    /// partition children are), that the data files its live snapshots record
    /// are still on disk, with the non-rebuildable (`KeepStored`) handling:
    /// a missing snapshot directory or a resized file is an error, and files
    /// that are only missing are logged at WARN.
    async fn verify_existing_stored_data_files(
        &self,
        table_name: &str,
        verify_digests: bool,
    ) -> CatalogResult<()>;

    /// [`Self::verify_existing_stored_data_files`] for a table a Cayenne catalog
    /// loads, worded for a table that has no source: damage that leaves rows
    /// unreadable is [`CatalogError::CatalogTableDataFilesDamaged`], and files
    /// that are only missing are logged at WARN.
    async fn verify_catalog_table_data_files(
        &self,
        table_name: &str,
        verify_digests: bool,
    ) -> CatalogResult<()> {
        self.verify_existing_stored_data_files(table_name, verify_digests)
            .await
    }

    /// Publish a protected snapshot, its files and its uploaded index runs.
    ///
    /// Catalog wrappers must forward this method through their write fence.
    async fn publish_protected_with_index_runs(
        &self,
        _snapshot_id: &str,
        _sequence: i64,
        _table_id: &str,
        _manifest: SnapshotManifest<'_>,
    ) -> CatalogResult<()> {
        Err(CatalogError::InvalidOperationNoSource {
            message: "Index run publication requires the object-native catalog".to_owned(),
        })
    }

    /// Name the appended files and their uploaded run in the same mutation.
    ///
    /// Catalog wrappers must forward this method through their write fence.
    async fn append_with_index_runs(
        &self,
        _snapshot_id: &str,
        _table_id: &str,
        _manifest: SnapshotManifest<'_>,
        _requires_current: bool,
    ) -> CatalogResult<()> {
        Err(CatalogError::InvalidOperationNoSource {
            message: "Index run publication requires the object-native catalog".to_owned(),
        })
    }

    /// List every cold-tier file for a table (the cold scan's file source).
    /// Read under the scan's listing fence so the cold file set is captured
    /// consistently with the warm snapshot and deletion snapshot.
    async fn list_cold_tier_files(&self, table_id: &str) -> CatalogResult<Vec<ColdTierFile>>;

    /// Atomically graduate the table's durable content to the cold tier. In ONE
    /// transaction: insert the cold-file rows AND perform the overwrite clear
    /// (drop the warm `cayenne_snapshot_file` manifest, delete files, insert
    /// records, inline data, snapshot sequences, per-file/table stats, pk index)
    /// + repoint `current_snapshot_id` to `new_snapshot_id` (a fresh empty warm
    /// snapshot). All-or-nothing, so a crash mid-promotion never leaves rows in
    /// BOTH tiers (double-count) or NEITHER (loss). `cold_files` is the whole
    /// new manifest: the files this promotion wrote plus every existing cold
    /// file it carries forward.
    ///
    /// `keep` decides what happens to the deletion state (see
    /// [`ColdTombstoneKeep`]): the tombstones that still hide superseded rows of
    /// carried-forward cold files survive, the rest are cleared. Every
    /// position-based delete file is cleared regardless — those name warm files
    /// the overwrite clear retires.
    ///
    /// `replaced_snapshot_id` is the warm snapshot the move read, and `read`
    /// what the move read of the table: the commit changes nothing and returns
    /// [`CatalogError::SnapshotReplaced`] when the table no longer points at the
    /// snapshot, [`CatalogError::SnapshotFilesChanged`] when its manifest names
    /// a file with rows outside `read.files` (as in
    /// [`Self::set_current_snapshot`]), or [`CatalogError::UnreadTableState`]
    /// when the table holds a protected snapshot or an inline entry outside
    /// `read`, all checked in the commit's transaction or state lease. Any of
    /// them means another writer's rows would be in neither tier once the
    /// overwrite clear retired them. With no `read`, only the snapshot is
    /// checked.
    async fn commit_overwrite_to_cold(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        cold_files: &[ColdTierFile],
        keep: ColdTombstoneKeep<'_>,
        read: Option<DatalakeMoveRead<'_>>,
    ) -> CatalogResult<()>;

    /// Atomically replace datalake (cold) files: remove the manifest rows of
    /// `removed_file_urls` and register `added`, in one transaction.
    ///
    /// Conditional, like [`Self::swap_protected_snapshots`]: returns `Ok(false)`
    /// and changes nothing when any of `removed_file_urls` is no longer in the
    /// manifest (an overwrite or another swap consumed it), so a merge built from
    /// a stale manifest can never re-register rows twice or drop rows another
    /// commit placed. Never touches warm data, delete files, or insert records.
    async fn swap_cold_tier_files(
        &self,
        table_id: &str,
        removed_file_urls: &[String],
        added: &[ColdTierFile],
    ) -> CatalogResult<bool>;

    /// Clear every key-based delete file and insert record at or below
    /// `cutoff`, in one transaction. Position-based delete files are untouched.
    ///
    /// The caller must have established that no tombstone at or below `cutoff`
    /// can hide a live row anywhere in the table.
    async fn clear_key_tombstones_at_or_below(
        &self,
        table_id: &str,
        cutoff: i64,
    ) -> CatalogResult<()>;

    /// Upsert the persisted primary-key existence index (a bloom checkpoint),
    /// tagged with the snapshot id it covers. Stored in the metastore so it is
    /// captured by metastore snapshots — letting both a restart and a new node
    /// bootstrapped from a snapshot skip the O(total-rows) full keyset rebuild.
    async fn upsert_pk_index(
        &self,
        table_id: &str,
        snapshot_id: &str,
        index_blob: &[u8],
    ) -> CatalogResult<()>;

    /// Get the persisted PK existence index for a table as `(snapshot_id, blob)`,
    /// or `None` if absent. Callers must treat the blob as an optimization hint
    /// and fall back to a full rebuild on any mismatch/corruption.
    async fn get_pk_index(&self, table_id: &str) -> CatalogResult<Option<(String, Vec<u8>)>>;

    /// Clear the persisted PK existence index for a table.
    async fn clear_pk_index(&self, table_id: &str) -> CatalogResult<()>;

    /// Record a persisted secondary index run, after its file is written.
    async fn register_index_run(&self, run: &IndexRunRecord) -> CatalogResult<()>;

    /// Every persisted secondary index run of a table.
    async fn list_index_runs(&self, table_id: &str) -> CatalogResult<Vec<IndexRunRecord>>;

    /// Forget a persisted secondary index run, before its file is deleted.
    async fn remove_index_run(
        &self,
        table_id: &str,
        index_key: &str,
        run_name: &str,
    ) -> CatalogResult<()>;

    // ── Inlined data (data inlining for small writes) ──────────────────

    /// Add a small batch of insert data inlined in the metastore.
    ///
    /// The `data_ipc` field contains an Arrow IPC serialized `RecordBatch`.
    async fn add_inlined_data(&self, data: InlinedData) -> CatalogResult<String>;

    /// Get all inlined data entries for a table.
    async fn get_inlined_data(&self, table_id: &str) -> CatalogResult<Vec<InlinedData>>;

    /// Get the inlined data entries for a table whose `sequence_number` is
    /// strictly greater than `after_sequence`, ordered by `sequence_number`.
    ///
    /// This is the incremental read path's variant of [`get_inlined_data`]: the
    /// inline-memtable cache (`CayenneTableProvider::populate_inlined_cache`)
    /// uses it to fetch ONLY the rows appended since the last materialized view
    /// instead of re-reading and re-decoding the entire `cayenne_inlined_data`
    /// corpus on every cache miss under sustained CDC. Callers only route the
    /// query here when they have proven (via a structural-epoch check) that the
    /// generation delta was an append-only mutation — no rewrite, removal, or
    /// newly published tombstone — so the previously materialized entries remain
    /// byte-for-byte valid and the appended rows can simply be merged on top.
    ///
    /// The default implementation reads the full corpus and filters in memory so
    /// every [`MetadataCatalog`] impl keeps compiling; production implementors
    /// SHOULD override it to push the `sequence_number > ?` predicate into SQL
    /// so the expensive `data_ipc` blobs of older entries are never shipped.
    async fn get_inlined_data_above_sequence(
        &self,
        table_id: &str,
        after_sequence: i64,
    ) -> CatalogResult<Vec<InlinedData>> {
        let mut all = self.get_inlined_data(table_id).await?;
        all.retain(|entry| entry.sequence_number > after_sequence);
        Ok(all)
    }

    /// A page of a table's inlined data entries, ordered by
    /// `sequence_number`: the oldest whose `sequence_number` is above
    /// `after_sequence` and at most `through_sequence`, up to about `max_bytes`
    /// of stored payload ([`inlined_page_end`]). The page ends at a sequence
    /// number boundary, so it holds every entry of each write it holds.
    ///
    /// An inline flush that cannot use the decoded inline view reads the corpus
    /// in these pages, so it never holds every entry's payload at once. The
    /// default implementation reads the full corpus; implementors override it
    /// to read only the page.
    async fn get_inlined_data_range(
        &self,
        table_id: &str,
        after_sequence: i64,
        through_sequence: i64,
        max_bytes: usize,
    ) -> CatalogResult<Vec<InlinedData>> {
        let mut all = self.get_inlined_data(table_id).await?;
        all.retain(|entry| {
            entry.sequence_number > after_sequence && entry.sequence_number <= through_sequence
        });
        let end = inlined_page_end(
            all.iter()
                .map(|entry| (entry.sequence_number, entry.data_ipc.len())),
            max_bytes,
        );
        all.retain(|entry| end.is_some_and(|end| entry.sequence_number <= end));
        Ok(all)
    }

    /// Get inlined data entries for a specific partition of a table.
    async fn get_inlined_data_for_partition(
        &self,
        table_id: &str,
        partition_key: &str,
    ) -> CatalogResult<Vec<InlinedData>>;

    /// Get the total number of inlined rows for a table.
    async fn get_inlined_data_count(&self, table_id: &str) -> CatalogResult<i64>;

    /// Get aggregate size information for a table's inline corpus AND its inline
    /// tombstones, in one round trip. See [`InlinedDataStats`] for why the
    /// checkpoint needs both.
    async fn get_inlined_data_stats(&self, table_id: &str) -> CatalogResult<InlinedDataStats>;

    /// Aggregate the table's disk and metastore footprint from the metastore's
    /// own file accounting.
    ///
    /// Answers "how large is this dataset, and which layer is growing" — the
    /// live data files, the deletion vectors shadowing them, the cold tier, the
    /// inline tier, and the metastore rows each of those costs — without
    /// listing a single directory.
    ///
    /// Read-only aggregates intended for the background maintenance tick, never
    /// a write path: a table with thousands of files scans thousands of index
    /// rows here.
    async fn table_storage_stats(&self, table_id: &str) -> CatalogResult<TableStorageStats>;

    /// Remove all inlined data for a table (called after checkpoint flushes to Vortex).
    async fn clear_inlined_data(&self, table_id: &str) -> CatalogResult<()>;

    /// Remove all inlined data and inlined deletes for a table atomically.
    ///
    /// Implementations may override this to use a single backend transaction or
    /// batch call. The default preserves the existing behavior for implementors
    /// that do not have a combined primitive.
    async fn clear_inlined_data_and_deletes(&self, table_id: &str) -> CatalogResult<()> {
        self.clear_inlined_data(table_id).await?;
        self.clear_inlined_deletes(table_id).await
    }

    /// Commit on-conflict deletion metadata and clear inline data/delete rows
    /// for the same table.
    ///
    /// Production implementations should override this as a single backend
    /// transaction. The default keeps trait implementors source-compatible, but
    /// is not atomic across the metadata commit and inline clear.
    async fn commit_on_conflict_deletions_and_clear_inlined(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<()> {
        self.commit_on_conflict_deletions(
            delete_files,
            table_id,
            insert_pk_bytes_list,
            insert_sequence,
            snapshot_sequence,
        )
        .await?;
        self.clear_inlined_data_and_deletes(table_id).await
    }

    /// Add a small batch of delete identifiers inlined in the metastore.
    ///
    /// Returns the `inlined_id` of the written row so the caller can later flip
    /// its activation flag with [`Self::mark_inlined_delete_published`]. A
    /// staged inline-conflict tombstone is written with [`InlinedDelete::published`]
    /// = `false` and stays inert (the read filter skips it) until its owning
    /// snapshot publishes.
    async fn add_inlined_delete(&self, delete: InlinedDelete) -> CatalogResult<String>;

    /// Durably flip a single inline tombstone's activation flag to `published =
    /// true`, identified by `(table_id, inlined_id)`.
    ///
    /// Called from the staged on-conflict finalize (under the listing fence,
    /// before the replacement files are moved into the target snapshot) so the
    /// tombstone becomes active exactly when — and never before — its
    /// replacement rows become discoverable. Idempotent: flipping an
    /// already-published row is a no-op.
    async fn mark_inlined_delete_published(
        &self,
        table_id: &str,
        inlined_id: &str,
    ) -> CatalogResult<()>;

    /// Durably revert a single inline tombstone's activation flag back to
    /// `published = false`, identified by `(table_id, inlined_id)`. The exact
    /// inverse of [`Self::mark_inlined_delete_published`].
    ///
    /// Called from the staged on-conflict finalize ERROR path: if the file move
    /// / publish fails AFTER the flag was flipped, the tombstone would otherwise
    /// be left active (`published = true`) with its replacement still absent from
    /// the listing, so a concurrent inline insert (which bumps
    /// `inlined_generation` and rebuilds the cache) would apply the tombstone and
    /// hide the old row while the replacement is unlisted — a transient vanish
    /// that heals only on reopen. Reverting restores self-consistency
    /// immediately. Re-published exactly-once on the next open by
    /// [`Self::publish_orphan_inlined_deletes`] after the interrupted move is
    /// recovered. Idempotent: reverting an already-unpublished row is a no-op.
    async fn mark_inlined_delete_unpublished(
        &self,
        table_id: &str,
        inlined_id: &str,
    ) -> CatalogResult<()>;

    /// Durably flip EVERY currently-unpublished inline tombstone for a table to
    /// `published = true`, returning how many rows were flipped.
    ///
    /// Called once at table open, AFTER `ensure_no_incomplete_write` has
    /// recovered any interrupted staged append (which moves the replacement files
    /// into their snapshot — completing the upsert without data loss). At that
    /// point every `published = false` tombstone corresponds to staged work whose
    /// replacement is now durable, so activating them makes the upsert apply
    /// exactly once across the crash (replacement visible, old inline copy
    /// hidden) rather than leaving a duplicate. There are no in-flight runtime
    /// writers at open time, so this never races a live stage.
    async fn publish_orphan_inlined_deletes(&self, table_id: &str) -> CatalogResult<u64>;

    /// Return exact IDs of currently-unpublished inline tombstones without
    /// changing their durable activation state.
    async fn get_unpublished_inlined_delete_ids(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<String>>;

    /// Atomically rewrite existing inline data rows, remove emptied inline data rows,
    /// and append new inline data rows.
    ///
    /// Inline mutations rewrite row-store metadata entries in place instead of adding
    /// delete-marker side records. Newly appended inline data rows are stamped with
    /// the caller-supplied `assigned_sequence` (all appended rows in one call share
    /// that sequence); rewritten rows retain their original sequence.
    ///
    /// `assigned_sequence` is reserved by the caller from the per-table in-memory
    /// sequence allocator (lever B2) — strictly above any other sequence the
    /// caller allocated for the same logical operation (e.g. a paired file
    /// `delete_seq`). This call performs NO counter mutation: the allocator owns
    /// allocation and keeps `cayenne_table.current_sequence_number` at-or-ahead
    /// via its reserve-ahead refill, so stamping the row from a bound parameter
    /// (instead of bumping + reading back the DB counter) keeps the inlined-row
    /// sequence strictly above every value the allocator has handed out.
    ///
    /// `delete_files` are delete-only key deletion vectors that hide the
    /// file-backed copies of keys the appended rows replace. They commit in the
    /// same transaction as the rows: committed apart, a crash between the two
    /// leaves both copies of each replaced key, and the source's replay finds
    /// the key inline and never deletes the file's copy.
    ///
    /// Returns `Some(assigned_sequence)` when new `data` rows were appended (so
    /// the caller can advance its published-visibility watermark), or `None` when
    /// no new data rows were appended.
    async fn commit_inlined_mutation(
        &self,
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        data: Vec<InlinedData>,
        assigned_sequence: i64,
        delete_files: Vec<DeleteFile>,
    ) -> CatalogResult<Option<i64>>;

    /// Get all inlined delete entries for a table.
    async fn get_inlined_deletes(&self, table_id: &str) -> CatalogResult<Vec<InlinedDelete>>;

    /// Get only the *published* inlined delete entries for a table.
    ///
    /// This is the hot read path's variant of [`get_inlined_deletes`]: it pushes
    /// the `published = 1` predicate into SQL so the expensive `delete_ipc` blobs
    /// of in-flight (`published = 0`) tombstones are never materialised or
    /// shipped only to be discarded in memory. The `published = 1` SQL filter is
    /// exactly equivalent to skipping `!delete.published` rows in Rust, so it
    /// preserves the per-tombstone activation gate that
    /// `load_inlined_deletion_maps` relies on for the no-transient-PK-vanish
    /// invariant — it returns every published tombstone and no unpublished one.
    ///
    /// Diagnostic/test callers that must inspect unpublished rows continue to use
    /// [`get_inlined_deletes`].
    async fn get_published_inlined_deletes(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<InlinedDelete>>;

    /// Remove all inlined deletes for a table (called after checkpoint).
    async fn clear_inlined_deletes(&self, table_id: &str) -> CatalogResult<()>;

    /// Shutdown the catalog, performing any necessary cleanup (e.g., WAL checkpoint, optimize).
    /// Default implementation does nothing.
    async fn shutdown(&self) -> CatalogResult<()> {
        Ok(())
    }

    /// Run a NON-BLOCKING WAL checkpoint off the hot commit path (cycle-5 TASK
    /// 2b). Called from the background maintenance tick so the WAL is drained on
    /// a timer instead of relying on the inline `wal_autocheckpoint` firing a
    /// passive checkpoint on a CDC commit/UPDATE — which lands an fsync inside
    /// the WAL-write-locked Stage-A/Stage-B window. The checkpoint must NOT block
    /// writers or wait for readers (`SQLite` `PASSIVE`), so a failure or a busy WAL
    /// is a no-op the next tick retries. Default implementation does nothing.
    async fn checkpoint_wal(&self) -> CatalogResult<()> {
        Ok(())
    }

    /// Reclaim a bounded slice of the metastore freelist off the hot path,
    /// returning the pages reclaimed. Called from the same background
    /// maintenance tick as [`Self::checkpoint_wal`] and immediately before it,
    /// because the relocation lands in the WAL and the file only shrinks once a
    /// checkpoint copies it back. A no-op unless the metastore was created in an
    /// incremental auto-vacuum mode. Default implementation does nothing.
    async fn incremental_vacuum(&self) -> CatalogResult<u64> {
        Ok(0)
    }

    /// Drop a table and all its associated metadata (delete files, insert records,
    /// snapshot sequences, partitions).
    ///
    /// This is used for `file_create` mode to clean up existing table metadata
    /// before recreating the table fresh.
    ///
    /// # Arguments
    ///
    /// * `table_name` - The name of the table to drop
    ///
    /// # Returns
    ///
    /// Returns `Ok(true)` if the table was dropped, `Ok(false)` if the table didn't exist.
    async fn drop_table(&self, table_name: &str) -> CatalogResult<bool>;

    /// Export the metastore rows for `dataset_name` as a portable, versioned
    /// slice with path columns rewritten relative to `data_dir_anchor`.
    ///
    /// Default implementation returns [`CatalogError::InvalidOperation`].
    /// `CayenneCatalog` overrides this with a real implementation.
    ///
    /// # Errors
    ///
    /// Returns an error if the dataset is not present or the underlying metastore
    /// query fails.
    async fn export_dataset_slice(
        &self,
        dataset_name: &str,
        data_dir_anchor: &std::path::Path,
    ) -> CatalogResult<crate::metastore::snapshot::DatasetMetastoreSlice> {
        let _ = (dataset_name, data_dir_anchor);
        Err(CatalogError::InvalidOperationNoSource {
            message: "export_dataset_slice is not supported by this catalog".to_string(),
        })
    }

    /// Atomically import a dataset slice into the metastore, replacing any
    /// prior rows for the same `dataset_name`. Path columns are re-anchored
    /// at `data_dir_anchor`.
    ///
    /// Default implementation returns [`CatalogError::InvalidOperation`].
    /// `CayenneCatalog` overrides this with a real implementation.
    ///
    /// # Errors
    ///
    /// Returns an error if the slice format is unsupported, the engine identifier
    /// mismatches, or any DML in the underlying transaction fails.
    async fn import_dataset_slice(
        &self,
        slice: &crate::metastore::snapshot::DatasetMetastoreSlice,
        data_dir_anchor: &std::path::Path,
    ) -> CatalogResult<()> {
        let _ = (slice, data_dir_anchor);
        Err(CatalogError::InvalidOperationNoSource {
            message: "import_dataset_slice is not supported by this catalog".to_string(),
        })
    }
}

/// Factory trait for creating catalog instances.
pub trait CatalogFactory: Send + Sync {
    /// Create a new catalog instance.
    ///
    /// # Errors
    ///
    /// Returns an error if the catalog cannot be created.
    fn create(&self, connection_string: &str) -> CatalogResult<Arc<dyn MetadataCatalog>>;
}

/// What a held change refuses a change to `dataset` with while it holds one
/// to `held_dataset`.
fn second_dataset_message(held_dataset: &str, dataset: &str) -> String {
    format!(
        "Failed to update dataset '{held_dataset}': the statement also changed dataset '{dataset}', and an UPDATE can change only one dataset at a time. Nothing was changed. Report this at https://github.com/spiceai/spiceai/issues"
    )
}

#[cfg(test)]
mod current_snapshot_fence_tests;

#[cfg(test)]
mod after_commit_tests {
    use super::*;

    #[test]
    fn a_change_to_a_second_dataset_names_both() {
        assert_eq!(
            second_dataset_message("a", "b"),
            "Failed to update dataset 'a': the statement also changed dataset 'b', and an UPDATE can change only one dataset at a time. Nothing was changed. Report this at https://github.com/spiceai/spiceai/issues"
        );
    }

    /// Two publishes left by writes of one scope, the second by a later step
    /// of the same write ([`AfterCommit::continue_scope`]): what each step saw
    /// as its scope, and the events once the steps are run after a commit
    /// (`committed`) or dropped because it failed.
    async fn left_publishes_then(committed: bool) -> ((Option<u64>, Option<u64>), Vec<String>) {
        let events = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let leave = |name: &'static str| {
            let ran = Arc::clone(&events);
            let abandoned = Arc::clone(&events);
            let left = publish_after_commit(
                Box::pin(async move { ran.lock().push(format!("published {name}")) }),
                Box::new(move || abandoned.lock().push(format!("abandoned {name}"))),
            );
            assert!(left.is_none(), "inside a scope the publish is left");
        };
        let (first_scope, after) = with_same_record_commits(async {
            leave("first");
            events.lock().push("first written".to_string());
            same_record_scope_id()
        })
        .await;
        let (second_scope, later) = after
            .continue_scope(async {
                leave("second");
                events.lock().push("second written".to_string());
                same_record_scope_id()
            })
            .await;
        after.extend(later);
        events.lock().push("record committed or failed".to_string());
        if committed {
            after.run().await;
        } else {
            drop(after);
        }
        let events = events.lock().clone();
        ((first_scope, second_scope), events)
    }

    #[tokio::test]
    async fn a_scope_publishes_its_writes_in_order_only_after_its_record_commits() {
        let (committed_scopes, committed) = left_publishes_then(true).await;
        let (failed_scopes, failed) = left_publishes_then(false).await;
        assert!(committed_scopes.0.is_some(), "a scope has an id");
        assert_eq!(
            (
                committed_scopes.0 == committed_scopes.1,
                failed_scopes.0 == failed_scopes.1,
                committed_scopes.0 == failed_scopes.0,
                same_record_scope_id(),
            ),
            (true, true, false, None),
            "a continued scope keeps its id, another scope has its own, and no task outside one has any"
        );
        assert_eq!(
            (committed, failed),
            (
                vec![
                    "first written".to_string(),
                    "second written".to_string(),
                    "record committed or failed".to_string(),
                    "published first".to_string(),
                    "published second".to_string(),
                ],
                vec![
                    "first written".to_string(),
                    "second written".to_string(),
                    "record committed or failed".to_string(),
                    "abandoned first".to_string(),
                    "abandoned second".to_string(),
                ],
            ),
            "(committed, not committed): nothing is published before the record commits"
        );
    }

    #[tokio::test]
    async fn a_nested_scope_cannot_publish_an_exclusive_writes_first_change() {
        use crate::metadata::{CreateTableOptions, VortexConfig};
        use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
        use object_store::{ObjectStore, memory::InMemory, path::Path};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("v1/catalog");
        let catalog = ObjectNativeCatalog::create(Arc::clone(&store), path.clone())
            .await
            .expect("create the object-native catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(arrow::datatypes::Schema::new(vec![
                    arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
                ])),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: format!(
                    "s3://bucket/{}/{}/data",
                    catalog.datasets_prefix(),
                    new_dataset_folder("orders")
                ),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("create the orders table");
        let key = "spice_sys_applied_lsn/orders";
        catalog
            .set_sidecar_value(key, Some(b"old".to_vec()))
            .await
            .expect("commit the previously acknowledged value");

        let ((deferred, nested), after) = with_exclusive_same_record_commits(async {
            catalog
                .set_sidecar_value(key, Some(b"delete".to_vec()))
                .await
                .expect("buffer the first leg");
            let deferred = with_deferred_commits(catalog.commit_pending_for(&table_id)).await;
            let (written, nested_after) = with_same_record_commits(
                catalog.set_sidecar_value(key, Some(b"replacement".to_vec())),
            )
            .await;
            written.expect("buffer a nested leg");
            let nested = nested_after.commit_pending_for(&catalog, &table_id).await;
            (deferred, nested)
        })
        .await;

        assert!(
            deferred
                .expect_err("a nested deferred commit must be refused")
                .to_string()
                .contains("an atomic write owns its buffered changes"),
            "the nested deferred commit cannot publish the first leg"
        );
        assert!(
            nested
                .expect_err("a nested same-record owner must be refused")
                .to_string()
                .contains("a nested write cannot publish its enclosing atomic write"),
            "the nested owner cannot publish the first leg"
        );
        assert_eq!(
            catalog
                .sidecar_value(key)
                .await
                .expect("read committed value"),
            Some(b"old".to_vec()),
            "readers still see the previously acknowledged value"
        );
        after
            .discard_pending_for(&catalog, &table_id)
            .await
            .expect("discard the incomplete exclusive write");
        drop(after);
        drop(catalog);

        let reopened = ObjectNativeCatalog::open(store, path)
            .await
            .expect("reopen the catalog from durable state");
        assert_eq!(
            reopened
                .sidecar_value(key)
                .await
                .expect("read recovered value"),
            Some(b"old".to_vec()),
            "recovery keeps the previously acknowledged value"
        );
    }

    #[tokio::test]
    async fn a_nested_deferred_first_change_stays_with_its_exclusive_owner() {
        use crate::metadata::{CreateTableOptions, VortexConfig};
        use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
        use object_store::{ObjectStore, memory::InMemory, path::Path};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("v1/catalog");
        let catalog = ObjectNativeCatalog::create(Arc::clone(&store), path.clone())
            .await
            .expect("create the object-native catalog");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: "orders".to_string(),
                schema: Arc::new(arrow::datatypes::Schema::new(vec![
                    arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
                ])),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: format!(
                    "s3://bucket/{}/{}/data",
                    catalog.datasets_prefix(),
                    new_dataset_folder("orders")
                ),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("create the orders table");
        let key = "spice_sys_applied_lsn/orders";
        catalog
            .set_sidecar_value(key, Some(b"old".to_vec()))
            .await
            .expect("commit the previously acknowledged value");

        let (nested, after) = with_exclusive_same_record_commits(async {
            with_deferred_commits(async {
                catalog
                    .set_sidecar_value(key, Some(b"delete".to_vec()))
                    .await
                    .expect("buffer the first leg inside a nested deferred scope");
                catalog.commit_pending_for(&table_id).await
            })
            .await
        })
        .await;
        assert!(
            nested
                .expect_err("a nested deferred scope cannot publish its first change")
                .to_string()
                .contains("an atomic write owns its buffered changes"),
            "the outer atomic write owns its first buffered change"
        );
        assert_eq!(
            catalog
                .sidecar_value(key)
                .await
                .expect("read committed value"),
            Some(b"old".to_vec()),
            "readers still see the previously acknowledged value"
        );
        after
            .discard_pending_for(&catalog, &table_id)
            .await
            .expect("discard the incomplete exclusive write");
        drop(after);
        drop(catalog);
        let reopened = ObjectNativeCatalog::open(store, path)
            .await
            .expect("reopen the catalog from durable state");
        assert_eq!(
            reopened
                .sidecar_value(key)
                .await
                .expect("read recovered value"),
            Some(b"old".to_vec()),
            "recovery keeps the previously acknowledged value"
        );
    }
}

#[cfg(test)]
mod gate_tests {
    use super::DataWriteGate;
    use std::cell::RefCell;
    use std::sync::mpsc;
    use std::time::Duration;

    thread_local! {
        /// Runs once inside [`DataWriteGate::suspend`], after it has seen the
        /// gate allow writes, to force an interleaving with another transition.
        static SUSPEND_HOOK: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    thread_local! {
        /// Runs once inside [`DataWriteGate::after_suspension`], after its
        /// first read, so the gate changes while it reads.
        static READ_HOOK: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    pub(super) fn run_read_hook() {
        if let Some(hook) = READ_HOOK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }

    /// A table opened before a change of writer never writes again, also while
    /// the instance, the writer again, waits for its lease renewal.
    #[test]
    fn a_superseded_table_has_ended_through_every_later_phase() {
        let gate = DataWriteGate::open();
        let (table, unbound) = (gate.for_table(), gate.clone());
        assert!(!table.ended(), "the instance writes");
        assert!(gate.suspend(), "an open gate is suspended");
        assert!(!table.ended(), "the renewal may still land");
        gate.set(false);
        assert!(
            table.ended() && unbound.ended(),
            "the instance stopped writing"
        );
        gate.set(true);
        assert!(
            table.ended() && !unbound.ended(),
            "a newer generation writes"
        );
        assert!(gate.suspend(), "an open gate is suspended");
        assert!(
            table.ended() && !unbound.ended(),
            "and waits for its renewal"
        );
    }

    /// Only a takeover after the table opened outdates it: a renewal that lands
    /// after a suspension lets it write on, and a handover alone leaves it the
    /// view it serves as a replica.
    #[test]
    fn only_a_takeover_outdates_a_table_opened_before_it() {
        let gate = DataWriteGate::open();
        let table = gate.for_table();
        assert!(gate.suspend(), "an open gate is suspended");
        gate.publish_suspension();
        gate.set(true);
        assert!(!table.opened_before_takeover(), "a late renewal");
        gate.set(false);
        assert!(!table.opened_before_takeover(), "a handover");
        gate.set(true);
        assert!(table.opened_before_takeover(), "a takeover");
        assert!(!table.allows(), "it refuses every write");
        assert!(!gate.for_table().opened_before_takeover(), "a new table");
    }

    /// A gate that resumed and is suspended again while a reader reads it
    /// reads as resumed or suspended, never as the end of the table's writes:
    /// a reopen waiting on it would otherwise stop for good while the lease
    /// renews at the same generation.
    #[test]
    fn a_suspension_that_starts_mid_read_never_reads_as_the_end() {
        use super::AfterSuspension;
        let gate = DataWriteGate::open();
        let table = gate.for_table();
        assert!(gate.suspend(), "an open gate is suspended");
        gate.set(true);
        assert_eq!(table.after_suspension(), AfterSuspension::Resumed);
        let writer = gate;
        READ_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                assert!(writer.suspend(), "the resumed gate is suspended again");
            }));
        });
        let read = table.after_suspension();
        assert!(
            READ_HOOK.with(|hook| hook.borrow().is_none()),
            "the suspension started mid-read"
        );
        assert_eq!(
            read,
            AfterSuspension::Resumed,
            "a suspension that started after the phase was read"
        );
        assert_eq!(table.after_suspension(), AfterSuspension::Suspended);
    }

    /// An open gate past the deadline a renewal would have moved refuses
    /// writes as a suspension does, so a reopen waiting on it keeps waiting
    /// rather than reopen a table whose first write is refused; a renewal
    /// that moves the deadline resumes it.
    #[test]
    fn an_open_gate_past_its_deadline_reads_as_suspended() {
        use super::AfterSuspension;
        let gate = DataWriteGate::open();
        let table = gate.for_table();
        assert!(
            !table.suspended_since_bound(),
            "precondition: no late lease"
        );
        gate.hold_until_boot_ns(0);
        assert_eq!(table.after_suspension(), AfterSuspension::Suspended);
        assert!(table.suspended_since_bound(), "a late lease counts");
        gate.hold_until_boot_ns(u64::MAX);
        assert_eq!(table.after_suspension(), AfterSuspension::Resumed);
        assert!(
            !table.suspended_since_bound(),
            "the renewal landed before any suspension"
        );
        assert!(gate.suspend(), "the gate is suspended");
        gate.set(true);
        assert!(
            table.suspended_since_bound(),
            "a suspension since the table was bound counts after it ends"
        );
        assert!(
            !gate.for_table().suspended_since_bound(),
            "a table bound after the suspension does not count it"
        );
    }

    /// A write refused for a late lease is evidence the table keeps after a
    /// renewal lands, even when the renewal lands before any suspension
    /// begins; so is a suspension under way when the table is bound, or one
    /// that begins while it is bound.
    #[test]
    fn a_write_refused_for_a_late_lease_counts_after_the_renewal() {
        let gate = DataWriteGate::open();
        let table = gate.for_table();
        gate.hold_until_boot_ns(0);
        assert!(!table.allows(), "a write past the deadline is refused");
        gate.hold_until_boot_ns(u64::MAX);
        assert!(table.allows(), "precondition: the renewal resumed writes");
        assert!(
            table.suspended_since_bound(),
            "the refused write failed for a late lease"
        );

        let gate = DataWriteGate::open();
        assert!(gate.suspend(), "the gate is suspended");
        let bound_while_suspended = gate.for_table();
        gate.set(true);
        assert!(
            bound_while_suspended.suspended_since_bound(),
            "a table bound during a suspension counts it"
        );

        let gate = DataWriteGate::open();
        let writer = gate.clone();
        COUNT_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                // Bound once the gate reads as suspended, before the
                // suspension is counted.
                let bound = writer.for_table();
                BOUND_MID_SUSPEND.with(|slot| *slot.borrow_mut() = Some(bound));
            }));
        });
        assert!(gate.suspend(), "the gate is suspended");
        gate.set(true);
        let bound = BOUND_MID_SUSPEND
            .with(|slot| slot.borrow_mut().take())
            .expect("the hook bound a table");
        assert!(
            bound.suspended_since_bound(),
            "a table bound as a suspension begins counts it"
        );
    }

    thread_local! {
        static BOUND_MID_SUSPEND: RefCell<Option<DataWriteGate>> = const { RefCell::new(None) };
        /// Runs once inside [`DataWriteGate::suspend`], between its phase
        /// store and its count.
        static COUNT_HOOK: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    pub(super) fn run_count_hook() {
        if let Some(hook) = COUNT_HOOK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }

    pub(super) fn run_suspend_hook() {
        if let Some(hook) = SUSPEND_HOOK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }

    /// A terminal close that lands while a suspension is in flight still ends
    /// the writer's generation: once the instance writes again, a table bound
    /// before the close refuses writes, whatever order the two ran in.
    #[test]
    fn a_close_racing_a_suspension_still_ends_the_generation() {
        let gate = DataWriteGate::open();
        let old_table = gate.for_table();
        assert!(old_table.allows(), "the table writes before the close");

        let closer = gate.clone();
        let (closed_tx, closed_rx) = mpsc::channel();
        let (start_tx, start_rx) = mpsc::channel::<()>();
        let close = std::thread::spawn(move || {
            start_rx.recv().expect("the suspension reaches its hook");
            closer.set(false);
            // The hook stops listening once it times out.
            let _ = closed_tx.send(());
        });
        SUSPEND_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                start_tx.send(()).expect("the closer waits for the hook");
                // A gate that serializes its transitions holds the close back
                // until the suspension is done, so this wait times out; one
                // that does not lets the close land between the suspension's
                // read and its store.
                let _ = closed_rx.recv_timeout(Duration::from_millis(500));
            }));
        });
        let _ = gate.suspend();
        close.join().expect("the close finishes");

        gate.set(true);
        assert!(gate.allows(), "the instance writes again");
        assert!(
            !old_table.allows(),
            "a table bound before the terminal close must not write again"
        );
        assert!(
            gate.for_table().allows(),
            "a table opened after the instance writes again may write"
        );
    }

    /// A suspension keeps the generation: a renewal that lands resumes the
    /// tables opened before it.
    #[test]
    fn a_suspension_keeps_the_generation() {
        let gate = DataWriteGate::open();
        let table = gate.for_table();
        let mut watch = gate.watch();
        assert!(gate.suspend(), "an open gate is suspended");
        assert!(!table.allows(), "a suspended gate refuses writes");
        assert!(
            *watch.borrow_and_update(),
            "a suspension is not a change of writer"
        );
        gate.set(true);
        assert!(table.allows(), "the table writes on after the renewal");
        assert!(
            !watch.has_changed().expect("the gate is alive"),
            "a resumed suspension was never published"
        );
    }

    /// A published suspension shows on the watch, and a renewal that lands
    /// after it still resumes the tables opened before it.
    #[test]
    fn publish_suspension_is_seen_and_resumption_keeps_the_generation() {
        let gate = DataWriteGate::open();
        let table = gate.for_table();
        assert!(gate.suspend(), "an open gate is suspended");
        gate.publish_suspension();
        assert!(!*gate.watch().borrow(), "the suspension is published");
        gate.set(true);
        assert!(table.allows(), "the table writes on after the renewal");
        assert!(*gate.watch().borrow(), "the resumption is published");
    }

    /// A suspension of a closed gate is no-op: it does not turn the close into
    /// a resumable suspension.
    #[test]
    fn a_suspension_after_a_close_does_not_resume_the_generation() {
        let gate = DataWriteGate::open();
        let table = gate.for_table();
        gate.set(false);
        assert!(!gate.suspend(), "a closed gate is not suspended");
        gate.set(true);
        assert!(!table.allows(), "the close ended the generation");
    }
}
