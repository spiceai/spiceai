// Copyright 2024-2026 The Spice.ai OSS Authors
/*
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

//! SQL-free catalog backed by conditional-write head logs: one for the name
//! registry, one per dataset, and optionally one per partition.

use super::state_reader::DatasetStateReader;
use crate::catalog::{CatalogError, CatalogResult};
use cayenne_metastore_actions::{Action, DatasetState, Kind, Record, proto};
use domain::replay_state;
use object_store_occ::headlog::{Collector, HeadLogConfig, Reader, Writer};
use slot::StateSlot;
use std::sync::Arc;

mod catalog;
mod domain;
mod domain_catalog;
#[doc(hidden)]
pub mod grouping_bench;
#[cfg(test)]
mod grouping_tests;
mod publish;
mod registry;
mod slot;
mod transactions;
mod unit;
mod views;
pub use cayenne_metastore_actions::proto::LogShape;
pub use domain_catalog::OverwriteCommit;
pub use registry::{ObjectNativeCatalog, TableDeletionHolds, dataset_log_at, new_dataset_folder};
pub use unit::WriteUnits;

/// A lookup-index run file to retire once a data file it covers is gone
/// ([`ObjectNativeCatalog::retire_index_runs`]).
#[derive(Clone, Copy, Debug)]
pub struct IndexRunFile<'a> {
    /// The index the run belongs to.
    pub index_key: &'a str,
    /// The run's name, its file's name.
    pub run_name: &'a str,
    /// The names of the data files the run covers.
    pub files: &'a [String],
    /// The run file's key, relative to the table's directory.
    pub run_key: &'a str,
}

/// One head log: a serial writer and its last acknowledged state. The catalog
/// keeps one for its name registry and one per dataset. No database is used.
struct Domain {
    inner: Arc<StateSlot>,
    opened: OpenSummary,
    /// The dataset folder this log is in; empty for the name registry.
    folder: String,
    /// Open while this instance writes the log, so its tables' stores accept
    /// data writes; closed on a replica.
    data_writes: crate::catalog::DataWriteGate,
    /// The writer lease of the unit the log belongs to, which decides whether
    /// this instance writes it, under [`Access::Leased`].
    unit: Option<Arc<unit::UnitLease>>,
    /// The dataset this log holds; empty for the name registry.
    name: Arc<str>,
    /// The partition a partition log holds, as [`partition_label`] names it.
    partition: Option<Arc<str>>,
    /// The instance that writes the log, by the identity its unit's lease
    /// names, as this instance last read the lease: its own while it writes
    /// the log. `None` until the lease has been read, while it names no
    /// holder, and once this instance stops writing a log whose unit it
    /// declined. Only reported for a log with a lease.
    writer: tokio::sync::watch::Sender<Option<Arc<str>>>,
    /// Set while this instance's Spicepod defines the dataset differently from
    /// its copy: the instance then writes no member of the log's unit, so it
    /// never becomes the writer of a copy it does not serve.
    declined: std::sync::atomic::AtomicBool,
}

/// What opening the catalog found, for the startup log.
#[derive(Clone, Copy, Debug)]
struct OpenSummary {
    replayed: usize,
    lease: u64,
}

/// How this instance holds a log's head.
enum Head {
    /// It took the head over, and commits under its lease generation.
    Writer(Box<Writer>),
    /// It reads the head another instance writes, and follows its commits.
    Replica(Box<Reader>),
}

/// How a catalog opens its logs. Internal; which instance writes a dataset is
/// decided for the user, never configured.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Access {
    /// Take each log over, fencing any previous writer.
    #[default]
    Writer,
    /// Read each log without taking it over: write nothing to the location,
    /// and follow the commits of the instance that writes it.
    Replica,
    /// A writer lease on each log decides: the instance holding it writes, the
    /// others follow as replicas, and one of them takes over once the holder's
    /// lease lapses or it hands the lease back.
    Leased(LeaseSettings),
}

/// The writer lease of [`Access::Leased`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseSettings {
    /// How long a lease lasts without renewal. Renewed every third of it.
    pub duration: std::time::Duration,
    /// The instance identity the lease names; `None` for this process's
    /// [`util::instance_id::instance_id`]. Tests give each instance its own.
    pub identity: Option<&'static str>,
}

impl Default for LeaseSettings {
    fn default() -> Self {
        Self {
            duration: std::time::Duration::from_secs(30),
            identity: None,
        }
    }
}

struct Inner {
    /// Shared with the state published for reads until the next change, which
    /// copies it first if it is still shared: a copy shares the state's
    /// collections, so it costs what the change touches, not the state's size.
    reader: Arc<DatasetStateReader>,
    head: Head,
    /// Rises each time the committed state changes: a commit, records
    /// followed from the writer, or the state read again. A table reloads
    /// what it caches from the catalog when the revision differs from the one
    /// it last loaded at (see [`crate::catalog::MetadataCatalog::follow_commits`]).
    revision: u64,
    /// For the latest revisions a replica reached by following the writer,
    /// oldest first: the revision, and when the writer prepared the oldest
    /// commit that revision added (Unix milliseconds on its clock). Bounded by
    /// [`FOLLOWED_REVISIONS_KEPT`].
    followed_revisions: std::collections::VecDeque<(u64, u64)>,
    /// A batch of followed records failed to apply, and the reader's cursor
    /// already covers it: the next follow reads the log again rather than
    /// resume from there.
    reread: bool,
    /// The log's [`Domain::data_writes`], closed the moment this instance
    /// stops writing the log.
    data_writes: crate::catalog::DataWriteGate,
    /// Why this log accepts no change, when it does not.
    stop: Option<Stop>,
    /// A background task is resolving [`Stop::Unresolved`] or reloading after
    /// [`Stop::Fenced`].
    recovering: bool,
    /// How the log is taken over again after a commit whose outcome is unknown.
    retake: Retake,
    /// The dataset this log holds, for what it reports; empty for the registry.
    dataset: Arc<str>,
    config: NativeCatalogConfig,
    /// The state with every record up to the last checkpoint this catalog
    /// attempted (or opened from) applied, and the records committed after it,
    /// from which the next checkpoint root is built.
    floor_state: DatasetState,
    since_floor: Vec<(u64, Vec<Record>)>,
    /// The commit of the last checkpoint staged; its floor publishes with the next commit.
    staged_checkpoint: u64,
    /// Changes accepted and visible on this node but not yet committed, one
    /// buffer per set of tables they touch, oldest first. A buffer commits as one
    /// record at an acknowledgement point for one of its tables, or with the
    /// next change to one of them made outside a deferred scope; another table's
    /// commit never publishes it.
    pending: Vec<Pending>,
    /// Commit every change when it is made, even inside a deferred scope.
    immediate: bool,
    /// Deletes the log's objects below its floor, off the commit path: at
    /// most one collection runs at a time, started after a checkpoint.
    collector: Arc<tokio::sync::Mutex<Collector>>,
    /// On a replica, the transactions across logs whose decision committed and
    /// whose prepared actions this log serves before its own `Resolve` is
    /// followed; that `Resolve` then changes nothing.
    served_ahead: std::collections::BTreeSet<String>,
    /// What following this replica changed in the transactions across logs it
    /// shows, since the catalog last took it ([`Inner::take_shown`]).
    shown: Shown,
}

/// The transactions across logs a replica's follow started to show.
#[derive(Default)]
struct Shown {
    /// A committing `Resolve` was followed for a transaction not served ahead.
    resolved: bool,
    /// The state was read again from the head, so any transaction may show now.
    reread: bool,
}

/// Buffered changes for a set of tables. Actions on different tables commute,
/// so buffers can commit in any order and the log still replays to the state
/// this node applied. A record that touches several tables keeps them in one
/// buffer, so it still commits whole.
struct Pending {
    /// Table ids, and `""` for changes no table owns.
    tables: std::collections::BTreeSet<String>,
    actions: Vec<Action>,
}

/// Head-log tuning for a native catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NativeCatalogConfig {
    /// The log's budgets; every writer of one log must use the same values.
    pub log: HeadLogConfig,
    /// Whether this catalog writes its logs or follows another instance's.
    pub access: Access,
    /// Whether leases may balance between instances instead of following cluster assignments.
    pub balance_writers: bool,
    /// Open partition logs for data reads; schedulers inspect only dataset entries.
    pub load_partition_logs: bool,
    /// Sealed batches listed in the head before the catalog checkpoints at the
    /// newest one.
    pub checkpoint_after_batches: usize,
    /// How long checkpoints keep the evidence that resolves an uncertain commit.
    pub attempt_horizon: std::time::Duration,
    /// How long a log's batches, spilled records and checkpoints stay after a
    /// newer checkpoint's floor passes them, so a reader of an older head can
    /// finish; a reader that takes longer opens again from the newer head.
    pub retain_below_floor: std::time::Duration,
    /// How long a transaction's records, a dataset log no name refers to, or a
    /// dropped dataset's log are kept before a catalog that opens may remove
    /// them: anything newer may belong to a process still writing it.
    pub reclaim_after: std::time::Duration,
    /// How long after a dataset is dropped the instance that dropped it waits
    /// before it deletes the dataset's folder, once no restore point or export
    /// holds its tables' deletions: as long as a retired file waits
    /// ([`crate::metastore_layout::data_file_reclaim_after`]), so a replica
    /// query that reads until the retention, on a clock that may run slower,
    /// never meets a deleted file. Running scans do not extend this retention.
    pub dropped_grace: std::time::Duration,
    /// How long the coordinator of a transaction across datasets tries to
    /// commit it before it aborts it instead, so its client gets an answer and
    /// its datasets accept other changes again.
    pub transaction_deadline: std::time::Duration,
    /// How many times a commit whose outcome is not known is resolved and
    /// retried before the log reopens in the background instead.
    pub publish_attempts: u32,
    /// The first wait between those retries, and between background reopen
    /// attempts; each later wait doubles, up to 64 times this.
    pub retry_delay: std::time::Duration,
    /// Commit each change to a dataset's log as its own record when it is
    /// staged, even inside a deferred scope, instead of at the scope's
    /// acknowledgement point. Then every staging call is one record, so a test
    /// can count how many calls an operation stages its changes in. `false` in
    /// production: a CDC apply's changes and its source position share a record.
    pub commit_each_change: bool,
}

impl Default for NativeCatalogConfig {
    fn default() -> Self {
        Self {
            log: HeadLogConfig::default(),
            access: Access::Writer,
            balance_writers: true,
            load_partition_logs: true,
            // Small for the prototype, so short CDC runs checkpoint.
            checkpoint_after_batches: 1,
            attempt_horizon: object_store_occ::headlog::DEFAULT_ATTEMPT_HORIZON,
            retain_below_floor: object_store_occ::headlog::DEFAULT_RETENTION,
            reclaim_after: std::time::Duration::from_hours(1),
            dropped_grace: crate::metastore_layout::data_file_reclaim_after(),
            transaction_deadline: std::time::Duration::from_secs(60),
            publish_attempts: 8,
            retry_delay: std::time::Duration::from_millis(100),
            commit_each_change: false,
        }
    }
}
/// What a sidecar write does to the value under its key.
enum ValueChange {
    Keep,
    Set(Vec<u8>),
    Remove,
}

/// Set (`Some`) or remove (`None`) the value under `(source, partition)`.
fn position(source: &str, partition: &str, value: Option<Vec<u8>>) -> Action {
    Action::new(Kind::AdvanceSourcePosition(proto::AdvanceSourcePosition {
        source: source.to_string(),
        partition: partition.to_string(),
        clear: value.is_none(),
        position: value.unwrap_or_default(),
    }))
}
/// How many followed revisions a log remembers the commit times of (see
/// `Inner::followed_revisions`). A table more revisions behind than this reports
/// the oldest one remembered.
const FOLLOWED_REVISIONS_KEPT: usize = 256;

fn invalid(error: impl std::fmt::Display) -> CatalogError {
    CatalogError::InvalidOperationNoSource {
        message: error.to_string(),
    }
}
/// A failed read of a log: [`CatalogError::LocationUnreachable`] when the
/// store did not answer (a transport failure or a server error, after the
/// store's own retries), any other error when its answer cannot be used.
fn read_failure(error: object_store_occ::headlog::Error) -> CatalogError {
    match &error {
        object_store_occ::headlog::Error::Storage {
            source: object_store::Error::Generic { .. } | object_store::Error::JoinError { .. },
        } => CatalogError::LocationUnreachable {
            message: error.to_string(),
        },
        _ => invalid(error),
    }
}
fn validate_uuid(name: &str, value: &str) -> CatalogResult<()> {
    uuid::Uuid::parse_str(value)
        .map_err(|_| invalid(format!("{name} is not a valid UUID: {value}")))?;
    Ok(())
}

/// How a writer takes its log over again after a commit whose outcome is
/// unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Retake {
    /// It reopens the log itself, at the head's next generation.
    Reopen,
    /// Its unit's writer lease takes every member over again, at a new lease
    /// generation; the log follows what committed until then.
    ByLease,
}

/// Why a log accepts no change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    /// A commit's outcome is not known after its retries. Its changes are
    /// applied here but may not be in the log, so neither changes nor reads are
    /// served until a background task reopens the log and resumes from what
    /// committed.
    Unresolved,
    /// Another instance took the log over and the committed state could not
    /// be read back yet. Neither changes nor reads are served until it is.
    Fenced,
    /// The state refused a change this catalog made, which is a bug: the state
    /// no longer matches the log, so the log stops until the process restarts.
    Refused,
    /// This instance reads the log as a replica: it serves the committed state
    /// and follows the writer's commits, and accepts no change itself.
    Replica,
}

/// How a log's owner is named in what it reports.
fn subject(dataset: &str) -> String {
    if dataset.is_empty() {
        "The Cayenne object-native metastore".to_string()
    } else {
        format!("Dataset '{dataset}' (cayenne)")
    }
}

/// Logged when a commit's outcome is still unknown after its retries.
pub(crate) fn unresolved_commit_message(dataset: &str, cause: &str) -> String {
    format!(
        "{} could not confirm whether its last change was saved, so it accepts no change, and acknowledges none to its source, until it has read its state back; it retries in the background and resumes on its own once the state location is reachable. Cause: {cause}",
        subject(dataset)
    )
}

/// What the writer whose commit's outcome is unknown is told: not that the
/// change failed, but that it may have been saved.
pub(crate) fn unknown_outcome_message(dataset: &str, cause: &str) -> String {
    let (target, owner) = if dataset.is_empty() {
        (
            "the Cayenne object-native metastore".to_string(),
            "metastore",
        )
    } else {
        (format!("dataset '{dataset}' (cayenne)"), "dataset")
    };
    format!(
        "The outcome of this change to {target} is unknown: Spice could not confirm whether it was saved, so check whether its rows are visible before retrying it. The {owner} accepts no change until it has read its state back, which it retries in the background. Cause: {cause}"
    )
}

/// Logged when the state refused a change: a bug that stops the log.
pub(crate) fn refused_change_message(dataset: &str, cause: &str) -> String {
    format!(
        "{} stopped accepting changes until Spice restarts, because its state refused a change, which is a bug; queries return an error until then. Restart Spice to reload the dataset from its saved state, and report the issue at https://github.com/spiceai/spiceai/issues. Cause: {cause}",
        subject(dataset)
    )
}

/// Logged when another instance took the log over: *Handed over writing*
/// (#16245). `holder` names that instance when its lease does.
pub(crate) fn fenced_message(dataset: &str) -> String {
    handed_over_message(dataset, None)
}

/// The refusal of a write by a table that may not write now: another instance
/// writes the dataset, or this one took it over after the table opened.
pub(crate) fn not_writer_message(dataset: &str) -> String {
    format!(
        "{} accepts no change from this table: either another Spice instance writes the dataset, or this instance took it over after the table opened and reloads it before writing. Retry the change.",
        subject(dataset)
    )
}

/// *Handed over writing* (#16245).
pub(crate) fn handed_over_message(dataset: &str, holder: Option<&str>) -> String {
    let writer = holder.map_or_else(
        || "another instance".to_string(),
        |holder| format!("instance '{holder}'"),
    );
    format!(
        "{} is now written by {writer}. This instance keeps serving queries, and takes over again if that instance stops.",
        subject(dataset)
    )
}

/// *Took over writing* (#16245).
pub(crate) fn took_over_message(dataset: &str, location: &str) -> String {
    format!(
        "{} is now written by this instance, resuming its source from the last commit at '{location}'.",
        subject(dataset)
    )
}

/// How a partition is named in what Spice reports: each partition column with
/// its value, `region='us'`, or `(region='us', day='2024-01-01')` for several.
pub(crate) fn partition_label(columns: &[String], values: &[String]) -> String {
    let pairs: Vec<String> = columns
        .iter()
        .zip(values)
        .map(|(column, value)| format!("{column}='{value}'"))
        .collect();
    match pairs.as_slice() {
        [one] => one.clone(),
        _ => format!("({})", pairs.join(", ")),
    }
}

/// *Took over writing* (#16245), for one partition of a dataset written by
/// several executors, one partition each.
pub(crate) fn partition_took_over_message(
    dataset: &str,
    partition: &str,
    location: &str,
) -> String {
    format!(
        "{} partition {partition} is now written by this executor, resuming its source from the last commit at '{location}'.",
        subject(dataset)
    )
}

/// *Handed over writing* (#16245), for one partition: another executor, named
/// when its lease does, was assigned the partition and took it over.
pub(crate) fn partition_handed_over_message(
    dataset: &str,
    partition: &str,
    holder: Option<&str>,
) -> String {
    let writer = holder.map_or_else(
        || "another executor".to_string(),
        |holder| format!("executor '{holder}'"),
    );
    format!(
        "{} partition {partition} is now written by {writer}; this executor stops writing it.",
        subject(dataset)
    )
}

/// Logged when this executor hands a partition back because it is no longer
/// assigned to it, or because it shuts down.
pub(crate) fn partition_handed_back_message(dataset: &str, partition: &str) -> String {
    format!(
        "{} partition {partition} is no longer written by this executor, which saved its accepted changes first; the executor it is assigned to takes it over.",
        subject(dataset)
    )
}

/// The refusal to create a partition's log or table on an instance it is not
/// assigned to.
pub(crate) fn partition_not_held_message(dataset: &str, partition: &str) -> String {
    format!(
        "{} partition {partition} is not assigned to this executor, so this executor does not write it; the executor it is assigned to creates and writes it.",
        subject(dataset)
    )
}

/// The refusal of a partition's registration by the guard on its writer
/// generation or its log folder: another executor took the partition over and
/// registered it since, or it is registered with another log.
pub(crate) fn partition_registration_refused_message(
    dataset: &str,
    partition: &str,
    cause: &str,
) -> String {
    format!(
        "{} partition {partition} was not registered, so this executor does not write it: another executor was assigned the partition and registered it since, or it is registered with another log. Cause: {cause}",
        subject(dataset)
    )
}

/// The error of a write that adds a partition whose registration kept losing
/// its race to other changes of the dataset's log.
pub(crate) fn partition_registration_exhausted_message(
    dataset: &str,
    partition: &str,
    attempts: usize,
    cause: &str,
) -> String {
    format!(
        "{} partition {partition} could not be registered in the dataset's log after {attempts} attempts, so the write that adds it fails; retry the write. Cause: {cause}",
        subject(dataset)
    )
}

/// The error a dataset gets when the table name one of its partitions takes
/// is already another dataset's in the same location.
pub(crate) fn partition_name_taken_message(dataset: &str, child: &str) -> String {
    format!(
        "{} cannot load, because the table name '{child}' of one of its partitions is already used by another dataset in the same state location, so its partitions would not be found. Drop the dataset '{child}', then restart Spice.",
        subject(dataset)
    )
}

/// A dataset's partition history cannot be loaded, independently of other datasets.
fn partition_read_failed_message(dataset: &str, cause: &str) -> String {
    format!(
        "{} failed to read its partition data, so this dataset cannot load; other datasets in this state location remain available. Check access to the dataset's storage and restore any missing or damaged files, then restart Spice. See: https://spiceai.org/docs/components/data-accelerators/cayenne. Cause: {cause}",
        subject(dataset)
    )
}

/// Logged when a dataset's copy was last served by an app of another name. A
/// renamed app keeps its copies: only the definition decides which copy it serves.
pub(crate) fn app_changed_message(
    dataset: &str,
    previous_app: &str,
    location: &str,
    app: &str,
) -> String {
    format!(
        "{} is shared with app '{previous_app}', which last used '{location}'. This Spicepod is app '{app}'; datasets whose definitions match keep their copies.",
        subject(dataset)
    )
}

/// The refusal a replica gives a change: another instance writes the dataset.
pub(crate) fn replica_change_message(dataset: &str) -> String {
    format!(
        "{} is written by another Spice instance; this instance serves its queries from the saved state and accepts no change.",
        subject(dataset)
    )
}

/// Logged when a replica takes up a schema change its writer applied.
pub(crate) fn replica_schema_adopted_message(dataset: &str, change: &str) -> String {
    format!(
        "{} now serves the schema change its writer applied ({change}), without a restart.",
        subject(dataset)
    )
}

/// The refusal a replica gives a query when the writer stored a schema the
/// replica's live schema cannot widen to.
pub(crate) fn replica_schema_unservable_message(dataset: &str, reason: &str) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): its writer stored a schema this instance cannot widen to ({reason}), so the query fails rather than return columns that do not match it. Restart this instance to load the dataset with the stored schema. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

#[cfg(test)]
mod dropped_grace_tests {
    /// A dropped or replaced dataset's folder holds files a replica's query
    /// may still read until the retention after its last head read, on a clock
    /// that may run slower than the writer's. The folder is deleted only after
    /// the same margin a retired file waits for, never at the retention itself.
    #[test]
    fn a_dropped_folder_waits_as_long_as_a_retired_file() {
        let grace = super::NativeCatalogConfig::default().dropped_grace;
        assert_eq!(grace, crate::metastore_layout::data_file_reclaim_after());
        assert!(
            grace > crate::metastore_layout::data_file_retention(),
            "a dropped folder is deleted at the retention a replica's query reads until: {grace:?}"
        );
    }
}

#[cfg(test)]
mod replica_schema_message_tests {
    #[test]
    fn an_adopted_schema_names_the_dataset_and_the_change() {
        assert_eq!(
            super::replica_schema_adopted_message("orders", "1 added column (extra)"),
            "Dataset 'orders' (cayenne) now serves the schema change its writer applied (1 added column (extra)), without a restart."
        );
    }

    #[test]
    fn an_unservable_schema_names_the_dataset_the_reason_and_the_fix() {
        assert_eq!(
            super::replica_schema_unservable_message(
                "orders",
                "The type of `v` changed from `Int64` to `Int32`, which is not a lossless widening"
            ),
            "Failed to query dataset 'orders' (cayenne): its writer stored a schema this instance cannot widen to (The type of `v` changed from `Int64` to `Int32`, which is not a lossless widening), so the query fails rather than return columns that do not match it. Restart this instance to load the dataset with the stored schema. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }
}

#[cfg(test)]
mod partition_message_tests {
    use super::{
        partition_handed_back_message, partition_handed_over_message, partition_label,
        partition_name_taken_message, partition_not_held_message,
        partition_registration_exhausted_message, partition_registration_refused_message,
        partition_took_over_message,
    };

    #[test]
    fn each_partition_message_names_the_dataset_and_the_partition() {
        let one = partition_label(&["region".into()], &["us".into()]);
        assert_eq!(one, "region='us'");
        assert_eq!(
            partition_label(
                &["region".into(), "day".into()],
                &["us".into(), "2024-01-01".into()]
            ),
            "(region='us', day='2024-01-01')"
        );
        assert_eq!(
            partition_took_over_message("orders", &one, "s3://bucket/state"),
            "Dataset 'orders' (cayenne) partition region='us' is now written by this executor, resuming its source from the last commit at 's3://bucket/state'."
        );
        assert_eq!(
            partition_handed_over_message("orders", &one, Some("executor-2")),
            "Dataset 'orders' (cayenne) partition region='us' is now written by executor 'executor-2'; this executor stops writing it."
        );
        assert_eq!(
            partition_handed_over_message("orders", &one, None),
            "Dataset 'orders' (cayenne) partition region='us' is now written by another executor; this executor stops writing it."
        );
        assert_eq!(
            partition_handed_back_message("orders", &one),
            "Dataset 'orders' (cayenne) partition region='us' is no longer written by this executor, which saved its accepted changes first; the executor it is assigned to takes it over."
        );
        assert_eq!(
            partition_not_held_message("orders", &one),
            "Dataset 'orders' (cayenne) partition region='us' is not assigned to this executor, so this executor does not write it; the executor it is assigned to creates and writes it."
        );
        assert_eq!(
            partition_registration_refused_message("orders", &one, "guard failed"),
            "Dataset 'orders' (cayenne) partition region='us' was not registered, so this executor does not write it: another executor was assigned the partition and registered it since, or it is registered with another log. Cause: guard failed"
        );
        assert_eq!(
            partition_registration_exhausted_message("orders", &one, 32, "connection reset"),
            "Dataset 'orders' (cayenne) partition region='us' could not be registered in the dataset's log after 32 attempts, so the write that adds it fails; retry the write. Cause: connection reset"
        );
        assert_eq!(
            partition_name_taken_message("orders", "orders_p6561737"),
            "Dataset 'orders' (cayenne) cannot load, because the table name 'orders_p6561737' of one of its partitions is already used by another dataset in the same state location, so its partitions would not be found. Drop the dataset 'orders_p6561737', then restart Spice."
        );
    }
}

#[cfg(test)]
mod commit_outcome_message_tests {
    use super::{
        fenced_message, handed_over_message, refused_change_message, took_over_message,
        unknown_outcome_message, unresolved_commit_message,
    };

    #[test]
    fn an_app_change_names_both_apps_and_the_location() {
        assert_eq!(
            super::app_changed_message("orders", "shop", "s3://bucket/state", "store"),
            "Dataset 'orders' (cayenne) is shared with app 'shop', which last used 's3://bucket/state'. This Spicepod is app 'store'; datasets whose definitions match keep their copies."
        );
    }

    #[test]
    fn each_stop_names_the_dataset_what_happens_and_the_fix() {
        assert_eq!(
            unresolved_commit_message("orders", "connection reset"),
            "Dataset 'orders' (cayenne) could not confirm whether its last change was saved, so it accepts no change, and acknowledges none to its source, until it has read its state back; it retries in the background and resumes on its own once the state location is reachable. Cause: connection reset"
        );
        assert_eq!(
            refused_change_message("orders", "guard failed"),
            "Dataset 'orders' (cayenne) stopped accepting changes until Spice restarts, because its state refused a change, which is a bug; queries return an error until then. Restart Spice to reload the dataset from its saved state, and report the issue at https://github.com/spiceai/spiceai/issues. Cause: guard failed"
        );
        assert_eq!(
            fenced_message("orders"),
            "Dataset 'orders' (cayenne) is now written by another instance. This instance keeps serving queries, and takes over again if that instance stops."
        );
        assert_eq!(
            handed_over_message("orders", Some("pod-b")),
            "Dataset 'orders' (cayenne) is now written by instance 'pod-b'. This instance keeps serving queries, and takes over again if that instance stops."
        );
        assert_eq!(
            took_over_message("orders", "s3://bucket/state"),
            "Dataset 'orders' (cayenne) is now written by this instance, resuming its source from the last commit at 's3://bucket/state'."
        );
        assert!(
            fenced_message("").starts_with("The Cayenne object-native metastore is now written by")
        );
        assert_eq!(
            unknown_outcome_message("orders", "connection reset"),
            "The outcome of this change to dataset 'orders' (cayenne) is unknown: Spice could not confirm whether it was saved, so check whether its rows are visible before retrying it. The dataset accepts no change until it has read its state back, which it retries in the background. Cause: connection reset"
        );
    }
}

/// Explain why a dataset cannot be opened using the requested storage shape.
fn log_shape_mismatch_message(dataset: &str, stored: proto::LogShape) -> String {
    match stored {
        proto::LogShape::Partition => format!(
            "Dataset '{dataset}' (cayenne) was written by a Spice cluster, which keeps one log per partition, so a single Spice instance cannot open it. Run it in the cluster, or start it once with `acceleration.mode: file_create` to reload it from its source."
        ),
        proto::LogShape::Dataset => format!(
            "Dataset '{dataset}' (cayenne) was written by a single Spice instance, which keeps every partition in one log, so a cluster's executors cannot each write their partitions. Run it outside the cluster, or start it once with `acceleration.mode: file_create` to reload it from its source."
        ),
    }
}

#[cfg(test)]
mod shape_message_tests {
    use super::*;
    #[test]
    fn object_native_shape_messages() {
        assert_eq!(
            log_shape_mismatch_message("orders", proto::LogShape::Partition),
            "Dataset 'orders' (cayenne) was written by a Spice cluster, which keeps one log per partition, so a single Spice instance cannot open it. Run it in the cluster, or start it once with `acceleration.mode: file_create` to reload it from its source."
        );
        assert_eq!(
            log_shape_mismatch_message("orders", proto::LogShape::Dataset),
            "Dataset 'orders' (cayenne) was written by a single Spice instance, which keeps every partition in one log, so a cluster's executors cannot each write their partitions. Run it outside the cluster, or start it once with `acceleration.mode: file_create` to reload it from its source."
        );
    }
}

/// A participant's changes, built while its transaction reservation is held.
pub(super) enum TransactionChanges<'a> {
    Publications(Vec<crate::catalog::CatalogPublication<'a>>),
    Overwrites(Vec<&'a OverwriteCommit<'a>>),
}
