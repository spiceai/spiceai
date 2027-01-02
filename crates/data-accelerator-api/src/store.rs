/*
Copyright 2024-2026 The Spice.ai OSS Authors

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

//! Engine-owned handles to an accelerated table, so the runtime can drive the
//! engine's write path (staged appends, durable write-back, snapshot holds)
//! without naming the engine's concrete table type.

use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use arrow_tools::batch_bytes::RetainedBatches;
use arrow_tools::schema_evolution::WideningPlan;
use async_trait::async_trait;
use datafusion::catalog::TableProvider;
use datafusion::common::Statistics;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::runtime_env::RuntimeEnv;
use runtime_acceleration::AccelerationSource;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A write in progress against one accelerated table: staged rows that are
/// published by [`StagedAppend::commit`] or discarded by [`StagedAppend::rollback`].
#[async_trait]
pub trait StagedAppend: Send + Sync {
    /// Rows to be published on commit.
    fn row_count(&self) -> u64;

    /// Publishes the staged rows, returning how many were published.
    ///
    /// # Errors
    /// Returns an error if the engine cannot publish the staged rows.
    async fn commit(self: Box<Self>) -> datafusion::error::Result<u64>;

    /// Discards the staged rows.
    ///
    /// # Errors
    /// Returns an error if the engine cannot discard the staged rows.
    async fn rollback(self: Box<Self>) -> datafusion::error::Result<()>;

    fn as_any(&self) -> &dyn Any;
}

/// What the dataset's publisher did with a staged batch
/// ([`AcceleratedStore::publish_staged_batch`]). Each is definite: the batch
/// is committed now, was committed before, or was not committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishOutcome {
    /// The batch committed now, adding `rows`.
    Committed { rows: u64 },
    /// The dataset already holds the batch: its slice has committed through
    /// batch `position`. Nothing was added.
    AlreadyCommitted { position: u64 },
    /// The batch was not committed, for `reason`; sending it again as it is
    /// does not commit it.
    Refused { reason: String },
    /// The batch was not committed, as its slice has committed only through
    /// batch `position`, short of the batch before it; sent again once its
    /// predecessors have committed, it commits.
    OutOfOrder { position: u64, reason: String },
    /// This instance does not write the dataset, or the table the batch
    /// reached has handed the dataset over to the one replacing it, so it
    /// committed nothing: the batch is for the instance, and the table, that
    /// does. Sent again as it is, it commits there.
    NotPublisher,
    /// The batch was not committed, for `reason`: the dataset changed after
    /// the batch was staged (its schema, or the files the batch was staged
    /// against) in a way the batch does not fit. Staged again from its rows
    /// against the dataset as it is now, it may commit.
    Conflict { reason: String },
}

/// What an instance can merge now for the instance that writes a dataset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MergeRoom {
    /// `None` when nothing bounds the bytes it reads.
    pub max_bytes: Option<u64>,
    pub can_bake: bool,
    /// Whether it merges small files of a dataset without a primary key, which an
    /// instance on an earlier version does not.
    pub current_files: bool,
}

/// What a merge takes of the [`MergeRoom`] of the instance that runs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MergeNeeds {
    /// How long the writer waits for it.
    pub claimed_for: Duration,
    pub bytes: u64,
    pub bake: bool,
}

/// What the dataset's writer did with files another instance merged for it
/// ([`AcceleratedStore::commit_handed_out_merge`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeCommitOutcome {
    Committed,
    AlreadyCommitted,
    /// Not committed: the dataset changed one of the files it merged since.
    Overtaken,
    /// Not committed, for what the merge is.
    Refused {
        reason: String,
    },
    /// This instance does not write the dataset.
    NotWriter,
}

/// The form of a staged batch ([`AcceleratedStore::stage_batch`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedBatchForm {
    /// The batch carries its rows: nothing was written to the dataset's
    /// location for it, and its publisher commits the rows it carries.
    Rows,
    /// The batch's rows are data files in the dataset's location, which the
    /// batch declares. A batch of no rows is of this form, and declares none.
    Files,
}

impl StagedBatchForm {
    /// The form's name: `rows` or `files`.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Rows => "rows",
            Self::Files => "files",
        }
    }
}

/// Which form [`AcceleratedStore::stage_batch`] stages a batch in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StageBatchAs {
    /// The form the engine picks: a small batch carries its rows where the
    /// table takes such a batch, and any other is written as data files.
    #[default]
    EngineChoice,
    /// [`StagedBatchForm::Rows`]; staging fails for a batch that cannot
    /// carry its rows.
    Rows,
    /// [`StagedBatchForm::Files`].
    Files,
}

/// The largest batch a table stages carrying its rows
/// ([`AcceleratedStore::staged_rows_bound`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StagedRowsBound {
    /// The most rows.
    pub max_rows: usize,
    /// The most bytes of rows in memory.
    pub max_bytes: usize,
}

/// Where a table keeps the log of the writes it acknowledges before it commits
/// them. A stager appends a write to a log in `dir`, holds its rows in `held`
/// by its position in the log, and acknowledges it; it then stages the write
/// with a [`StagedCheckpoint`] named `checkpoint` that covers that position.
#[derive(Debug, Clone)]
pub struct IngestLogHome {
    /// The committed head names a log whose segment must be present.
    pub recovery_required: bool,
    /// On a follower only, the position already in its committed listing.
    /// It may inspect later records at registration, never open a writer.
    pub follow_after: Option<u64>,
    /// The log's local directory.
    pub dir: std::path::PathBuf,
    /// The name of the checkpoint the log's writes commit with.
    pub checkpoint: String,
    /// The rows of the writes acknowledged and not committed.
    pub held: Arc<dyn HeldRows>,
}

/// The rows of the writes a table's stager acknowledged before the table
/// committed them: a query reads them beside the table's committed rows, each
/// row once, until a staged batch whose checkpoint covers them commits.
pub trait HeldRows: std::fmt::Debug + Send + Sync {
    /// Check the writer generation of the table the log was opened for. A
    /// replacement table can have permission to write while this one has lost it.
    ///
    /// # Errors
    ///
    /// Returns the table's refusal when it may no longer accept an export.
    fn ensure_writes_allowed(&self) -> Result<(), String>;

    /// A failed log inspection or replay, when one has completed. A table
    /// awaiting its first replay has no inspection error yet.
    fn inspection_error(&self) -> Option<String>;

    /// One permit covers an append through its durable acknowledgement and
    /// held-row publication. An UPDATE reserves all permits before draining
    /// acknowledged rows and keeps them until its write completes.
    fn acknowledgement_permits(&self) -> Arc<tokio::sync::Semaphore>;

    /// Holds `rows`, acknowledged at `position` of the log.
    fn hold(&self, position: u64, rows: Vec<RecordBatch>);

    /// Holds an export decoded directly from its IPC log record. Its columns
    /// can share the same allocation. Wrappers must forward this distinction.
    fn hold_replayed(&self, position: u64, rows: RetainedBatches);

    /// The table committed every write through `position` and reads it from
    /// its own rows: the held rows give them up, if they have not already.
    fn release_through(&self, position: u64);

    /// The dataset's ingest log is open, and its writes are acknowledged there from now on:
    /// the dataset reports how long the oldest held write has waited for its commit.
    fn log_attached(&self);

    /// Complete a replica inspection or report an unsuccessful writer
    /// open. A failure here affects only the provider being installed.
    fn finish_inspection(&self, error: Option<String>);

    /// Publish the result of replay while holding the exclusive log lock.
    /// Damage found by the writer prevents every provider serving partial rows.
    /// `verified_through` bounds the readable prefix that the log owner may
    /// commit before reopening a damaged file, starting at its checkpoint.
    /// `replay_slice` is the prefix shared by that owner's staged batches; no other
    /// writer may commit while replay reports damage.
    fn finish_replay(
        &self,
        error: Option<String>,
        verified_through: u64,
        replay_slice: Option<&str>,
    );
}

/// The part of a source that a staged batch holds
/// ([`AcceleratedStore::stage_batch`]): the rows of the source named `name`
/// past position `after`, through `position`. The dataset keeps the position
/// it has committed for each name, `0` before any, and moves it to `position`
/// in the commit that adds the batch's rows. A batch commits only while the
/// dataset is at `after`, so a source's rows commit once each and in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedCheckpoint {
    pub name: String,
    pub after: u64,
    pub position: u64,
}

/// A batch [`AcceleratedStore::stage_batch`] staged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedBatch {
    /// The batch, encoded for [`AcceleratedStore::publish_staged_batch`].
    pub bytes: Vec<u8>,
    /// The form it was staged in.
    pub form: StagedBatchForm,
}

/// The engine operations the runtime needs on one accelerated table.
#[async_trait]
pub trait AcceleratedStore: Send + Sync + std::fmt::Debug {
    /// The engine table this handle drives, as a `TableProvider`.
    fn table_provider(&self) -> Arc<dyn TableProvider>;

    /// A handle for an independent write against the same table.
    fn clone_for_write(&self) -> Arc<dyn AcceleratedStore>;

    /// Waits for the table's background maintenance to settle.
    async fn quiesce(&self);

    /// Whether the table refuses every write and query until it is reloaded
    /// from what its catalog committed: a write could not learn whether its
    /// change committed, so nothing it had not saved can be saved any more.
    fn refuses_work_until_reload(&self) -> bool;

    /// Whether this instance became the writer of the table's shared location
    /// after the table opened: the table refuses every write until it is opened
    /// again. No default, so every wrapper forwards it.
    fn opened_before_takeover(&self) -> bool;

    /// Asks for the table's dataset to be reloaded from what its catalog
    /// committed, once that can be read, after a change the table could not
    /// store stopped the dataset's change stream; the reloaded table resumes
    /// the stream from the last change it committed. The table keeps serving
    /// what committed until then. Returns whether a reload was asked for:
    /// `false` where the engine cannot reload a dataset on its own, and for a
    /// change that failed for a reason a reload would not change (the table
    /// could still confirm it writes the dataset), which then stays stopped
    /// until a restart. No default, so every wrapper forwards it.
    fn reload_after_failed_change(&self) -> bool;

    /// Settles every change of the table that is buffered or still in flight,
    /// committed or failed, and reads back what its catalog committed, waiting
    /// a bounded time while it cannot be read: afterwards nothing of this
    /// table can still land, and a table that replaces it holds every change
    /// that committed. Returns whether it did: `false` where the engine
    /// cannot, where the table's failures come neither from its catalog being
    /// out of reach nor from a takeover ([`Self::opened_before_takeover`]), or
    /// once the catalog stays unreadable, so a failure to drain the table must
    /// keep its dataset fenced. No default, so every wrapper forwards it.
    async fn settle_before_replacement(&self) -> bool;

    /// Stages `data` for an atomic append.
    ///
    /// # Errors
    /// Returns an error if the table cannot take a staged append.
    async fn begin_staged_append(
        &self,
        data: SendableRecordBatchStream,
        target_partitions: usize,
    ) -> datafusion::error::Result<Box<dyn StagedAppend>>;

    /// Whether the table takes [`Self::stage_batch`] and
    /// [`Self::publish_staged_batch`]; a table that does not is written
    /// directly. No default, so every implementation answers for itself.
    fn stages_batches(&self) -> bool;

    /// The largest batch [`Self::stage_batch`] stages carrying its rows when
    /// the engine picks the form; `None` when it stages every batch as data
    /// files. A batch within the bound may still be written as files. No
    /// default, so every implementation answers for itself.
    fn staged_rows_bound(&self) -> Option<StagedRowsBound>;

    /// Stages `data` for the dataset's publisher to commit, as batch `number`
    /// (from 1) of the stager's `slice`, and returns the batch, encoded for
    /// [`Self::publish_staged_batch`] on whichever instance publishes the
    /// dataset. Nothing is visible until it commits. Any instance may stage.
    ///
    /// The batch is staged in the form `stage_as` names: its rows written as
    /// data files in the dataset's location, or, for a small batch, carried
    /// in the returned bytes. A batch carries its rows only when they are at
    /// most `max_rows_bytes` as carried, the most its sender can send to the
    /// publisher in one message.
    ///
    /// With `checkpoint`, the batch holds that part of a source: it commits
    /// only while the dataset is at the position the part follows, and is
    /// [`PublishOutcome::Refused`] otherwise. Its stager then reads the
    /// dataset's position back ([`Self::staged_checkpoints`]) and stages
    /// what lies past it.
    ///
    /// # Errors
    /// Returns an error if the table cannot stage appends, the write fails,
    /// or the batch cannot be staged in the form asked for.
    async fn stage_batch(
        &self,
        data: SendableRecordBatchStream,
        slice: &str,
        number: u64,
        stage_as: StageBatchAs,
        max_rows_bytes: usize,
        checkpoint: Option<StagedCheckpoint>,
    ) -> Result<StagedBatch, BoxError>;

    /// The table's ingest write-ahead log, when the table can keep one
    /// ([`IngestLogHome`]). `None` when it keeps none (its data is not in a
    /// local directory or it takes no staged batches). Followers only inspect
    /// an inactive log and acknowledge at the dataset commit. No default,
    /// so every implementation answers for itself.
    async fn ingest_log(&self) -> Result<Option<IngestLogHome>, BoxError>;

    /// Records in the table's location whether its ingest log may hold writes the table has
    /// not committed, durably before this returns. While it may, a build that keeps no ingest
    /// log refuses the location, and so does not serve the dataset without those writes. A
    /// stager records `true` before its log takes a write, and `false` once the log holds
    /// none. No default, so every implementation answers for itself.
    ///
    /// # Errors
    ///
    /// Returns an error when the table keeps no ingest log, or the record is not stored.
    async fn set_ingest_log_open(&self, open: bool) -> Result<(), BoxError>;

    /// The position the dataset has committed for each source its staged
    /// batches named ([`StagedCheckpoint`]); a source no batch has committed
    /// is absent. No default, so every implementation answers for itself.
    ///
    /// # Errors
    /// Returns an error if the table keeps no such positions, or they cannot
    /// be read.
    async fn staged_checkpoints(&self) -> Result<Vec<(String, u64)>, BoxError>;

    /// Commits the staged batch `batch` ([`Self::stage_batch`]) exactly once:
    /// a resent batch is [`PublishOutcome::AlreadyCommitted`].
    ///
    /// # Errors
    /// Returns an error when the commit failed in a way that may or may not
    /// have committed the batch; sending it again is safe.
    async fn publish_staged_batch(&self, batch: &[u8]) -> Result<PublishOutcome, BoxError>;

    /// Whether another instance that shares the table's acceleration can merge
    /// its files. No default, so every implementation answers for itself.
    fn merges_on_other_instances(&self) -> bool;

    /// On the dataset's writer: files that are due to be merged, encoded for
    /// [`Self::run_handed_out_merge`] on another instance, which has a bounded
    /// time to return them. `None` when no merge that fits `room` is due.
    ///
    /// # Errors
    /// Returns an error if the state the merge reads cannot be committed.
    async fn hand_out_merge(&self, room: MergeRoom) -> Result<Option<Vec<u8>>, BoxError>;

    /// On another instance: the most bytes of files that the merges it runs at
    /// once may read together. `None` when nothing bounds them.
    fn merge_budget_bytes(&self) -> Option<u64>;

    /// On another instance: what a merge that [`Self::hand_out_merge`] returned
    /// takes to run.
    ///
    /// # Errors
    /// Returns an error if this instance cannot read `merge`.
    fn merge_needs(&self, merge: &[u8]) -> Result<MergeNeeds, BoxError>;

    /// On another instance: merges what [`Self::hand_out_merge`] returned into
    /// new files nothing reads yet, encoded for
    /// [`Self::commit_handed_out_merge`]. `None` when the dataset changed so
    /// that the merge could not commit.
    ///
    /// # Errors
    /// Returns an error if the merge cannot be read, run or uploaded.
    async fn run_handed_out_merge(&self, merge: &[u8]) -> Result<Option<Vec<u8>>, BoxError>;

    /// On the dataset's writer: makes the dataset read the files
    /// [`Self::run_handed_out_merge`] returned in place of those it merged.
    /// Runs to its end once started: call it from a task that is not dropped.
    ///
    /// # Errors
    /// Returns an error if the merge may or may not have committed.
    async fn commit_handed_out_merge(&self, merged: &[u8]) -> Result<MergeCommitOutcome, BoxError>;

    fn is_durable_write_back(&self) -> bool;

    /// Refuses a write this table may not take now (another instance writes
    /// its shared acceleration), before any of the write runs. A write path
    /// calls it before it reads its input or writes a source.
    ///
    /// # Errors
    /// The refusal, naming the instance that writes the dataset when known.
    fn ensure_writes_allowed(&self) -> datafusion::error::Result<()>;

    /// Whether `error` is this table's refusal of a write while the renewal of
    /// this instance's writer lease is late: the write changed nothing, and
    /// succeeds if sent again once the renewal lands.
    fn refused_until_renewal(&self, error: &datafusion::error::DataFusionError) -> bool;

    async fn takes_versioned_append(&self) -> bool;

    async fn prepare_scan_view_for_reads(&self);

    /// Makes every scan that starts after this call read at least the writes
    /// visible now, even where the store lets a scan reuse a slightly older
    /// view of the table.
    fn retire_scan_views(&self);

    /// Confirms the table's committed head and returns the catalog revision the
    /// table now holds. A replica calls it to learn when the writer committed, so
    /// it can rebuild search indexes kept outside the table.
    ///
    /// # Errors
    /// Returns an error if the head cannot be read or the table state cannot be
    /// reloaded.
    async fn follow_committed_revision(&self) -> Result<u64, BoxError>;

    /// Whether a snapshot must call [`Self::checkpoint_in_memory_changes`] first: CDC
    /// changes wait in an in-memory tier until a checkpoint writes them to data files,
    /// and a snapshot archives only files. False when the table keeps no files.
    fn snapshot_needs_in_memory_checkpoint(&self) -> bool;

    /// Writes the changes held in memory to data files, so a snapshot taken after it
    /// includes them.
    async fn checkpoint_in_memory_changes(&self) -> Result<(), BoxError>;

    /// Keeps the table's files from being deleted while the returned guard lives.
    async fn hold_file_deletions(&self) -> Box<dyn Any + Send>;

    /// Persists the lookup index for a snapshot; the returned guard keeps it valid.
    async fn persist_lookup_index_for_snapshot(&self) -> Box<dyn Any + Send>;

    fn pk_column_names(&self) -> Vec<String>;

    fn table_schema(&self) -> SchemaRef;

    /// Widens the table's schema in place to `plan`'s evolved schema while the table
    /// keeps serving: the rows already stored read with the widened types, and later
    /// writes carry them. Each new type is stored as the engine stores it when it
    /// creates the table for `source`. The caller holds the dataset's write lock.
    ///
    /// # Errors
    /// Returns an error if the plan is not a widening of the table's current schema, the
    /// engine refuses a new type, or the table cannot change its schema in place.
    async fn evolve_schema(
        &self,
        plan: &WideningPlan,
        source: &dyn AccelerationSource,
    ) -> Result<(), BoxError>;

    fn runtime_env(&self) -> Arc<RuntimeEnv>;

    /// Signalled each time a committed transaction leaves new undelivered
    /// write-back markers, so the backlog gauge can be re-counted at commit time
    /// rather than after the next delivery attempt returns.
    ///
    /// The signal carries no count; read it with [`Self::dirty_key_count`]. It is
    /// signalled with `notify_one`, so a commit that lands while the watcher is
    /// busy is never missed.
    fn write_back_commit_signal(&self) -> Arc<tokio::sync::Notify>;

    /// # Errors
    /// Returns an error if the undelivered-marker backlog cannot be read.
    async fn dirty_key_count(&self) -> Result<i64, BoxError>;

    /// # Errors
    /// Returns an error if the undelivered markers cannot be read.
    async fn list_dirty_keys(
        &self,
        limit: usize,
        after: Option<&(i64, Vec<u8>)>,
    ) -> Result<Vec<(Vec<u8>, i64)>, BoxError>;

    /// # Errors
    /// Returns an error if the encoded keys cannot be decoded.
    fn decode_pk_keys(&self, pk_bytes: &[Vec<u8>]) -> Result<Vec<ArrayRef>, BoxError>;

    /// # Errors
    /// Returns an error if the delivered markers cannot be cleared.
    async fn clear_dirty_keys(&self, keys: &[(Vec<u8>, i64)]) -> Result<(), BoxError>;

    fn optimizer_table_statistics(&self) -> Option<Statistics>;

    fn as_any(&self) -> &dyn Any;

    fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
}

/// Why a transaction failed to commit.
#[derive(Debug)]
pub enum TransactionCommitError {
    /// Another writer changed `table` after this transaction read or staged it.
    WriteConflict { table: String },
    /// The engine could not publish the transaction.
    Publish(String),
}

/// A multi-statement transaction over engine tables.
#[async_trait]
pub trait EngineTransaction: Send + Sync {
    /// Takes `store`'s begin token and registers it as a participant, returning
    /// its table id.
    ///
    /// # Errors
    /// Returns an error when `store` is not one of this engine's tables, so the
    /// transaction cannot cover it.
    async fn register(&self, store: Arc<dyn AcceleratedStore>)
    -> datafusion::error::Result<String>;

    /// Registers `store` as a read participant unless it already is one.
    ///
    /// # Errors
    /// Returns an error when `store` is not one of this engine's tables.
    async fn register_read(
        &self,
        store: Arc<dyn AcceleratedStore>,
    ) -> datafusion::error::Result<()>;

    /// Makes this transaction the current request's, so the engine's write path
    /// stages against it.
    fn install(&self, request_context: &runtime_request_context::RequestContext);

    /// # Errors
    /// Returns [`TransactionCommitError::WriteConflict`] when a participant
    /// changed underneath the transaction, or `Publish` when publishing failed.
    async fn commit(&self) -> Result<(), TransactionCommitError>;

    /// Discards every staged write and drops the transaction state.
    async fn abort(&self);
}
