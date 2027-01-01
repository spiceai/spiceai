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
//! registry and one per dataset.

use super::state_reader::DatasetStateReader;
use crate::catalog::{CatalogError, CatalogResult};
use cayenne_metastore_actions::{Action, DatasetState, Kind, Record, proto};
use domain::replay_state;
use object_store_occ::headlog::{Collector, HeadLogConfig, Reader, Writer};
use slot::StateSlot;
use std::sync::Arc;

mod catalog;
mod domain;
pub(crate) use domain::ReplicaCatalogView;
mod domain_catalog;
mod group_commit;
mod late_arrival;
mod publish;
mod registry;
mod slot;
mod transactions;
mod unit;
#[cfg(test)]
pub(crate) use registry::replayed_dataset_at;
pub use registry::{
    CacheableFiles, CommittedFile, ObjectNativeCatalog, TableDeletionHolds, dataset_log_at,
    new_dataset_folder,
};
pub(crate) use registry::{dataset_data_key, under_dataset_data};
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
    /// The run file's size in bytes, for its retirement record when the run
    /// is not registered; 0 when the caller does not know it.
    pub size: u64,
}

/// One head log: a serial writer and its last acknowledged state. The catalog
/// keeps one for its name registry and one per dataset. No database is used.
struct Domain {
    inner: Arc<StateSlot>,
    late_arrival_follower: Option<Box<late_arrival::LateArrivalFollower>>,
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
    /// The instance that writes the log, by the identity its unit's lease
    /// names, as this instance last read the lease: its own while it writes
    /// the log. `None` until the lease has been read, while it names no
    /// holder, and once this instance stops writing a log whose unit it
    /// declined. Only reported for a log with a lease.
    writer: tokio::sync::watch::Sender<Option<Arc<str>>>,
    /// Rises each time a table of this log asks to be reopened from what
    /// committed with its writer unchanged, after a write whose outcome it
    /// could not learn left its in-memory view possibly different from its
    /// state ([`ObjectNativeCatalog::reopen_watch`]).
    reopens: tokio::sync::watch::Sender<u64>,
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
    /// It reads a replicated copy of the head, in another location, and never
    /// writes it. The late-arrival follower owns the reader and publishes its
    /// completed versions.
    ReplicatedCopy,
    /// It writes the log, and its head writer is lent to the commit in flight
    /// ([`group_commit`]): changes buffer meanwhile, and nothing else that
    /// needs the writer runs until the commit returns it.
    Lent,
}

/// How a catalog opens its logs. Internal; which instance writes a dataset is
/// decided for the user, never configured.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Access {
    /// Take each log over, fencing any previous writer.
    #[default]
    Writer,
    /// Follow each log's committed state without taking it over.
    Replica,
    /// A writer lease on each log decides: the instance holding it writes, the
    /// others follow as replicas, and one of them takes over once the holder's
    /// lease lapses or it hands the lease back.
    Leased(LeaseSettings),
}

/// A read-only copy of a different state location.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicatedLocation {
    /// The address recorded by the writer in the source location.
    pub recorded_address: Arc<str>,
    /// The configured address of this copy.
    pub configured_address: Arc<str>,
}

/// The writer lease of [`Access::Leased`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseSettings {
    /// How long a lease lasts without renewal. Renewed every third of it.
    pub duration: std::time::Duration,
    /// The instance identity the lease names; `None` for this process's
    /// [`util::instance_id::instance_id`]. Tests give each instance its own.
    pub identity: Option<&'static str>,
    /// The process the lease names; `None` for this process's
    /// [`util::instance_id::process_id`]. Tests that simulate two OS processes
    /// of one identity give each its own, unique in the test binary: whether a
    /// process has seen a lease before is recorded per process name for the
    /// whole binary.
    pub process: Option<&'static str>,
}

impl Default for LeaseSettings {
    fn default() -> Self {
        Self {
            duration: writer_lease_duration(),
            identity: None,
            process: None,
        }
    }
}

/// How long a writer lease lasts without renewal, unless an end-to-end test
/// shortens it.
pub const WRITER_LEASE_DURATION: std::time::Duration = std::time::Duration::from_secs(30);

/// Replaces [`WRITER_LEASE_DURATION`], in seconds, for end-to-end tests that
/// wait for writing to move between instances; it only shortens the lease.
/// Every timing of the lease derives from it: renewal, the writer's gate, the
/// lapse, balancing and the wait for another instance's registration. Not a
/// setting: the lease is fixed.
const TEST_WRITER_LEASE_ENV: &str = "SPICE_TEST_CAYENNE_WRITER_LEASE_SECS";

/// The writer lease duration: [`WRITER_LEASE_DURATION`], unless an end-to-end
/// test shortens it. Every instance on one location should use the same value:
/// another instance judges the lease lapsed after the duration its holder
/// wrote into it, so a mismatch changes only how soon writing moves.
#[must_use]
pub fn writer_lease_duration() -> std::time::Duration {
    static DURATION: std::sync::LazyLock<std::time::Duration> = std::sync::LazyLock::new(|| {
        std::env::var(TEST_WRITER_LEASE_ENV)
            .ok()
            .and_then(|secs| secs.parse::<u64>().ok())
            .filter(|secs| *secs > 0 && *secs < WRITER_LEASE_DURATION.as_secs())
            .map_or(WRITER_LEASE_DURATION, std::time::Duration::from_secs)
    });
    *DURATION
}

/// A commit whose outcome is unknown: the prepared attempt, whose bytes and
/// condition a resend repeats exactly, and the record it carries, applied to
/// the state already.
struct UnresolvedAttempt {
    attempt: object_store_occ::headlog::PreparedAttempt,
    record: Record,
}

/// The deferred scopes whose buffered changes a commit that has not landed
/// carried, and the error that commit's caller got. If the log goes on without
/// the commit (it reopens or reloads from what committed), those changes are
/// dropped, and each scope learns it ([`crate::catalog::ScopeChanges`]).
struct Unconfirmed {
    scopes: Vec<Arc<crate::catalog::ScopeChanges>>,
    message: String,
    /// The commit's prepared attempt, whose outcome the history the log reads
    /// back tells without sending it again; `None` before it is prepared and
    /// once it is known not to have landed.
    attempt: Option<object_store_occ::headlog::PreparedAttempt>,
}

/// Source of [`Inner::table_change_revision`] numbers: unique in this process,
/// so a table's number never repeats across reads back or reopens.
static NEXT_TABLE_CHANGE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn next_table_change() -> u64 {
    NEXT_TABLE_CHANGE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

struct Inner {
    /// Shared with the state published for reads until the next change, which
    /// copies it first if it is still shared: a copy shares the state's
    /// collections, so it costs what the change touches, not the state's size.
    reader: Arc<DatasetStateReader>,
    head: Head,
    /// The head features asked to be listed or not ([`Domain::set_head_feature`]): the writer
    /// is told before each commit it sends, as it may be lent out when one is asked for.
    head_features: Vec<(&'static str, bool)>,
    /// Rises when a change is buffered, records are followed from the writer, or
    /// the state is read again. The commit of a buffered change does not raise it
    /// again, so equal revisions can be of different committed states. A table
    /// reloads what it caches from the catalog when the revision differs from the
    /// one it last loaded at (see [`crate::catalog::MetadataCatalog::follow_commits`]).
    revision: u64,
    /// For the latest revisions a replica reached by following the writer,
    /// oldest first: the revision, and when the writer prepared the oldest
    /// commit that revision added (Unix milliseconds on its clock). Bounded by
    /// [`FOLLOWED_REVISIONS_KEPT`].
    followed_revisions: std::collections::VecDeque<(u64, u64)>,
    timed_followed_revision: Option<(u64, u64)>,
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
    /// What moves the head past a commit whose outcome is unknown.
    settles: Settles,
    /// The commit whose outcome left the log [`Stop::Unresolved`], when its
    /// prepared attempt is known: recovery resolves it from the head, which
    /// takes one read once the store answers, before reopening the log.
    unresolved_attempt: Option<UnresolvedAttempt>,
    /// The scopes a commit that has not landed carried changes for, from the
    /// moment it is sent until it lands or the log goes on without it.
    unconfirmed: Option<Unconfirmed>,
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
    /// Encodes each checkpoint's pages from the pages of the last one, so only
    /// the content that changed is encoded and uploaded again; reset whenever
    /// an upload fails or the floor state is replaced.
    page_encoder: Arc<parking_lot::Mutex<cayenne_metastore_actions::PageEncoder>>,
    /// The checkpoint uploading beside the commits, and its commit. Its floor
    /// is recorded at the first commit after the upload finishes. A commit
    /// waits for the upload only once the head lists as many batches above its
    /// floor as `upload_backlog_bound` allows, which may be right after staging.
    checkpoint_upload: Option<(
        u64,
        tokio::task::JoinHandle<object_store_occ::headlog::Result<()>>,
    )>,
    /// Changes accepted and visible on this node but not yet committed, one
    /// buffer per set of tables they touch, oldest first. A buffer commits as one
    /// record at an acknowledgement point for one of its tables, or with the
    /// next change to one of them made outside a deferred scope; another table's
    /// commit never publishes it.
    pending: Vec<Pending>,
    /// The changes the commit in flight carries, while the head writer is lent to it.
    in_flight: Option<group_commit::InFlight>,
    /// The buffered changes whose scope lets them join a commit another flush
    /// begins, by id, and until when ([`group_commit::Flush::Joining`]).
    joining: std::collections::BTreeMap<u64, tokio::time::Instant>,
    /// The committed state, while [`Self::reader`] holds changes that have not
    /// committed yet; `None` when it holds none. Reads that readers share are
    /// served from it, so no reader sees a change before its commit.
    committed: Option<Arc<DatasetStateReader>>,
    /// Whether each buffered change committed, for the writes waiting on it.
    outcomes: group_commit::BufferOutcomes,
    /// Commit every change when it is made, even inside a deferred scope.
    immediate: bool,
    /// For each table, a number drawn from [`NEXT_TABLE_CHANGE`] when a change
    /// to its rows, files or deletes last applied here
    /// ([`Inner::table_change_revision`]).
    table_changes: std::collections::HashMap<String, u64>,
    /// Drawn when the state was last read back, so a table with no change
    /// since then gets a number no earlier state had.
    table_changes_base: u64,
    /// While a one-change scope's task holds the state, the state without the
    /// scope's held change, which [`Self::reader`] serves the scope instead;
    /// put back when the lease drops, by a cancelled or panicking holder too.
    held_base: Option<Arc<DatasetStateReader>>,
    /// Deletes the log's objects below its floor, off the commit path: at
    /// most one collection runs at a time, started after a checkpoint.
    collector: Arc<tokio::sync::Mutex<Collector>>,
}

/// Buffered changes for a set of tables. Actions on different tables commute,
/// so buffers can commit in any order and the log still replays to the state
/// this node applied. A record that touches several tables keeps them in one
/// buffer, so it still commits whole.
struct Pending {
    /// Table ids, and `""` for changes no table owns.
    tables: std::collections::BTreeSet<String>,
    actions: Vec<Action>,
    /// The [`group_commit::BufferOutcomes`] ids of the changes merged into it.
    ids: Vec<u64>,
    /// The deferred scopes that buffered these changes, each once.
    scopes: Vec<Arc<crate::catalog::ScopeChanges>>,
}

impl Pending {
    /// Add `scope`, unless the buffer already holds changes of it.
    fn add_scope(&mut self, scope: Arc<crate::catalog::ScopeChanges>) {
        if !self.scopes.iter().any(|held| Arc::ptr_eq(held, &scope)) {
            self.scopes.push(scope);
        }
    }
}

/// Sealed batches a catalog lets the head list before it checkpoints.
///
/// A checkpoint uploads every page of the state that changed since the last
/// one, and a table's write buffer is part of that state: its entries hold the
/// rows of the appends not yet moved to data files, and a flush replaces them
/// all every few dozen commits. A checkpoint after each batch therefore writes
/// most buffered rows a second time, megabytes every 64 commits, beside the
/// commits that wait on the same store. Eight batches is one such upload per
/// 512 commits at the batch record limit. A log that opens replays the batches
/// above its floor: eight in the steady state, up to the 32 a commit lets an
/// upload fall behind, and every record of a short run that sealed fewer.
///
/// A catalog whose head can list fewer than twice this many batches
/// checkpoints at half of what it can list instead, so its batch index never
/// fills first.
pub const CHECKPOINT_AFTER_BATCHES: usize = 8;

/// Head-log tuning for a native catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NativeCatalogConfig {
    /// The log's budgets; every writer of one log must use the same values.
    pub log: HeadLogConfig,
    /// Whether this catalog writes its logs or follows another instance's.
    pub access: Access,
    /// Sealed batches listed in the head before the catalog checkpoints at the
    /// newest one; at most half of what the head can list
    /// (`HeadLogConfig::max_listed_batches`).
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
    /// How many times a commit is retried: the upload of what its head names,
    /// after which the change is reported as not saved and the log goes on
    /// without it, and then the head write, whose outcome is not known once
    /// its answer is lost, so it is resolved and retried before the log
    /// reopens in the background instead.
    pub publish_attempts: u32,
    /// The first wait between those retries, and between background reopen
    /// attempts; each later wait doubles, up to 64 times this.
    pub retry_delay: std::time::Duration,
    /// How long a read of a log that is reading its state back waits for it
    /// before it fails as the stopped log does ([`READ_BACK_WAIT`]).
    pub read_back_wait: std::time::Duration,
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
            checkpoint_after_batches: CHECKPOINT_AFTER_BATCHES,
            attempt_horizon: object_store_occ::headlog::DEFAULT_ATTEMPT_HORIZON,
            retain_below_floor: object_store_occ::headlog::DEFAULT_RETENTION,
            reclaim_after: std::time::Duration::from_hours(1),
            dropped_grace: crate::metastore_layout::data_file_reclaim_after(),
            transaction_deadline: std::time::Duration::from_secs(60),
            publish_attempts: 8,
            retry_delay: std::time::Duration::from_millis(100),
            read_back_wait: READ_BACK_WAIT,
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

/// A failed request to the store holding the metastore, kept as the error's source
/// so a caller can tell an unreachable store from an invalid metastore.
fn store_error(source: object_store::Error) -> CatalogError {
    CatalogError::ObjectStore { source }
}
/// An invalid operation caused by `error`, kept as the error's source.
fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> CatalogError {
    CatalogError::InvalidOperationCausedBy {
        source: error.into(),
    }
}
/// A failed read of a log: [`CatalogError::LocationUnreachable`] when the
/// store did not answer (a transport failure or a server error, after the
/// store's own retries), any other error when its answer cannot be used.
fn read_failure(error: object_store_occ::headlog::Error) -> CatalogError {
    match error {
        object_store_occ::headlog::Error::Storage {
            source:
                source @ (object_store::Error::Generic { .. } | object_store::Error::JoinError { .. }),
        } => CatalogError::LocationUnreachable {
            // The text `headlog::Error::Storage` displays.
            message: format!("Head log storage error: {source}"),
            source,
        },
        error => invalid(error),
    }
}
fn validate_uuid(name: &str, value: &str) -> CatalogResult<()> {
    uuid::Uuid::parse_str(value)
        .map_err(|_| invalid(format!("{name} is not a valid UUID: {value}")))?;
    Ok(())
}

/// How long a caller that needs what committed waits for a dataset to read its
/// state back after a commit whose outcome is unknown: a read, or a write
/// learning whether its own commit landed. The background read-back retries
/// until it succeeds; a caller that waits longer gets the stopped log's error.
pub(crate) const READ_BACK_WAIT: std::time::Duration = std::time::Duration::from_mins(1);

/// How a writer takes its log over again after a commit whose outcome is
/// unknown.
#[derive(Clone, Debug)]
enum Retake {
    /// It reopens the log itself, at the head's next generation.
    Reopen,
    /// Its unit's writer lease takes every member over again, at a new lease
    /// generation. Notifying this makes the unit renew, and take over, at once.
    /// The log keeps reading its state back until then: before the takeover
    /// moves the head, the unknown commit can still land.
    ByLease(Arc<tokio::sync::Notify>),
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

/// What moves the head past a commit whose outcome is unknown, after which the
/// commit can no longer land and the history tells whether it did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Settles {
    /// The background recovery, or whichever instance took the log over.
    Recovery,
    /// The takeover this log asked its writer lease for, which replaces its
    /// state.
    Takeover,
    /// The log, unless another instance has moved its head: no renewal takes it
    /// over here, because this instance handed it over or writes it for one
    /// operation while its unit is declined, and no other instance may be there
    /// to.
    Itself,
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

/// What a writer whose change is known not to have committed is told, and
/// what is logged.
pub(crate) fn not_saved_message(dataset: &str, cause: &str) -> String {
    format!(
        "{} did not save this change, so queries do not show it: it could not be written to the state location. Check that the state location is reachable, then make the change again. Cause: {cause}",
        subject(dataset)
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

/// The refusal of a write while the renewal of this instance's writer lease
/// has not landed before the lease could lapse.
pub(crate) fn late_renewal_message(dataset: &str) -> String {
    format!(
        "{} accepts no change for now: the renewal of this instance's writer lease is late (the state location answered slowly or not at all), so this instance stops writing until the renewal lands. Retry the change.",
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

/// Logged once when a graceful shutdown hands back what this instance wrote.
pub(crate) fn shutdown_release_message(datasets: &[String]) -> String {
    format!(
        "Released writing of {} for shutdown, so another instance sharing the state location can take over.",
        describe_datasets(datasets)
    )
}

/// Logged when a graceful shutdown could not hand back a writer lease.
pub(crate) fn shutdown_release_failed_message(datasets: &[String], cause: &str) -> String {
    format!(
        "Failed to hand back writing of {} for shutdown, so another instance sharing the state location takes over only once this instance's lease expires. Cause: {cause}",
        describe_datasets(datasets)
    )
}

/// The refusal of a change to a dataset whose instance is shutting down.
pub(crate) fn shutting_down_message(dataset: &str) -> String {
    format!(
        "{} accepts no change because this instance is shutting down.",
        subject(dataset)
    )
}

fn describe_datasets(datasets: &[String]) -> String {
    let count = datasets.len();
    let noun = if count == 1 { "dataset" } else { "datasets" };
    let names = datasets
        .iter()
        .map(|name| format!("'{name}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("{count} Cayenne {noun} ({names})")
}

/// *Took over writing* (#16245).
pub(crate) fn took_over_message(dataset: &str, location: &str) -> String {
    format!(
        "{} is now written by this instance, resuming its source from the last commit at '{location}'.",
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
mod held_view_tests;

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
        let datasets = ["orders".to_owned(), "customers".to_owned()];
        assert_eq!(
            super::shutdown_release_message(&datasets[..1]),
            "Released writing of 1 Cayenne dataset ('orders') for shutdown, so another instance sharing the state location can take over."
        );
        assert_eq!(
            super::shutdown_release_message(&datasets),
            "Released writing of 2 Cayenne datasets ('orders', 'customers') for shutdown, so another instance sharing the state location can take over."
        );
        assert_eq!(
            super::shutdown_release_failed_message(&datasets, "timed out"),
            "Failed to hand back writing of 2 Cayenne datasets ('orders', 'customers') for shutdown, so another instance sharing the state location takes over only once this instance's lease expires. Cause: timed out"
        );
        assert_eq!(
            super::shutting_down_message("orders"),
            "Dataset 'orders' (cayenne) accepts no change because this instance is shutting down."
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
