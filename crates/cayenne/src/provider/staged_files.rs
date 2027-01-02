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

//! A keyless append split into staging and commit, so one instance can write
//! the data files and the table's single publisher can commit them.
//!
//! [`CayenneTableProvider::stage_append_files`] writes the rows once, at their
//! final keys in the current snapshot's directory, as a plain append on a
//! table that writes at final keys does, and returns the [`StagedBatch`] that
//! declares its files. It takes no lock, draws no sequence and validates
//! nothing: a table without a primary key has no key to check.
//!
//! [`CayenneTableProvider::commit_staged_files`] commits a declared batch under
//! the table's write lock. Other stagers write into the same directory, so no
//! listing can tell this batch's files from theirs: the commit reads each
//! declared file's size from the store by name, and refuses the batch unless
//! every one is there at its declared size (a sweep or a partial upload leaves
//! the batch incomplete). The sizes are read when the batch arrives, before it
//! queues for the write lock, and trusted under the lock only while no request
//! of this process that removes objects has been sent or ended since; otherwise
//! they are read again under the lock (`ArrivalSizes`). It then draws one
//! sequence and names the files in
//! the manifest of the snapshot current at the commit, each tagged
//! `[sequence, sequence]`, in one commit, as a final-key append commits
//! ([`CayenneTableProvider::commit_final_key_write`]), with the same read-back
//! when the commit reports a failure. Batches are therefore ordered by when
//! they commit, not by when they were staged.
//!
//! A table in the object-native location is flat: every snapshot's files are
//! directly under the table's directory, and a snapshot carries a file by
//! naming it. So a batch does not depend on the snapshot current when it was
//! staged: a compaction or an overwrite that replaces the current snapshot
//! before the batch commits leaves its files where they are, and the commit
//! names them in whichever snapshot is current then, as an append made after
//! that replacement.
//!
//! The stager holds a batch's files as its own uncommitted files, so its
//! orphan sweep keeps them, only until it hands the batch off: when the batch
//! is encoded for the publisher ([`StagedBatch::encode`]), passed to another
//! table's commit, or dropped uncommitted. From then on the publisher holds
//! them while it commits, and a batch that never commits is left to the
//! orphan sweep. A batch crosses the wire as its declaration alone: its files
//! with their sizes and recorded footer statistics, and the rows' serialized
//! NDV sketches. The publisher rebuilds the batch's column statistics from
//! those, so a batch decoded from bytes commits exactly as one handed over in
//! process.
//!
//! Each batch commits exactly once. A stager numbers the batches of each of
//! its slices (a source partition or key range) 1, 2, ..., and the commit
//! records the batch's number as its slice's position, an
//! `AdvanceSourcePosition` counter in the dataset's log, in the same record
//! that names its files. Under the write lock, before it checks or names
//! anything, the commit reads the slice's committed position from the log: a
//! batch at or below it is already committed and adds nothing
//! ([`StagedCommit::AlreadyCommitted`]); a batch more than one past it is
//! refused until its predecessors commit ([`Error::StagedBatchOutOfOrder`]).
//! The positions are read from the log, so a publisher that takes over, or
//! restarts, knows every batch committed before it, as the
//! `cayenne-metastore-model` `publisher` family requires (its
//! `no-dedup-read` and `position-apart` controls lose or duplicate rows).
//!
//! Slices are ephemeral (a stager names a new one per process, per failure,
//! and after half an hour idle), so the writer retires them rather than keep
//! a position per slice the dataset ever saw. With each batch with files it
//! records, in the same commit as the batch's position, its slice's file
//! time: the batch's stamp, a time on the store's clock no later than the
//! store wrote its files, which its stager takes from the store's times on
//! those files, or on files it staged moments before, and every copy of the
//! batch carries
//! ([`StagedBatch::written_not_before_ms`]); for a batch without one, when
//! the store wrote its newest file, as the publisher reads it. Every few
//! minutes after a round it retires
//! the slices it has not committed for an hour by its own monotonic clock:
//! it drops their positions and file times and raises the dataset's mark
//! past the newest of those file times, in one record
//! ([`CayenneTableProvider::retire_idle_staged_slices`]). A batch whose file
//! time is before the mark is refused, before its position is trusted: its
//! slice may be retired, so the position cannot tell whether it committed.
//! Every committed batch of a retired slice has a file time before the mark,
//! and a late copy carries the same time, so it never commits twice, whatever
//! the time's value, as the `cayenne-metastore-model`
//! `publisher-retirement` family requires (its `expire-without-mark` and
//! `mark-apart` controls commit a batch twice, and so does `stamp-at-arrival`,
//! a time taken when a copy arrives rather than carried; its `no-roll`
//! control, a stager that keeps an idle slice, leaves a batch unanswered; its
//! `any-stamp` mode holds with stamps of any value).
//!
//! A stamped batch's files are not read: the publisher trusts its stager's
//! declaration of them, as it trusts their declared statistics. What reading
//! them would also catch, files an orphan sweep removed while the batch was
//! on its way, the stamp rules out instead. A sweep removes only files no
//! commit names that are older than its age floor on the store's clock, and
//! only in the writer's process; the publisher refuses a batch whose stamp is
//! more than [`STAMP_MAX_AGE`] (ten minutes under that floor, and as much
//! under a shorter configured one) behind the newest time a
//! sweep of its writer measured ages against, checked once the batch's files
//! are held, after which no sweep removes them. The stamp is no later than
//! the store wrote the files, so a batch that passes has files no sweep could
//! yet remove. A stager reads the store's time on a file it wrote at least
//! every [`STAMP_REFRESH`], so stamps trail the store's time by little,
//! however long the dataset was idle, and a batch sent within its deadlines
//! passes.
//!
//! A table that writes its dataset also reads the store's time from its
//! log's head after a round it committed
//! ([`CayenneTableProvider::keep_store_time_of_commit`]): the commit that
//! carried the round's record wrote the head after the round began that
//! record, so the time on the head is the store's from that instant or
//! later, and no later than the store's present when it is read. It dates
//! the batches staged next exactly as a file's time does, kept by the same
//! rule, so a writer that keeps committing stages no batch as data files
//! only to read a time. The head's time is used only after a commit of this
//! process: on a dataset no one has committed to for a while it is as old as
//! that, and a stamp that old could fall before the retirement mark.
//!
//! Idleness is timed by one process, the writer, so neither another
//! instance's clock nor a jump of the wall clock shortens it; a writer that
//! takes over counts a slice's idleness from its own first look. Store times
//! are compared only with store times. A slice whose file time is ahead of
//! the store's time on the writer's own latest commit (the time on its log's
//! head) is kept until the store's time passes it, so the mark does not pass
//! the store's present; a slice whose files carry times far ahead keeps its
//! position that much longer. A batch is refused by the mark only if its
//! files are older than the newest file of a slice idle for an hour, which a
//! stager that stages and sends a batch within its deadlines does not send.
//!
//! Limit: where the store's times come from the writer's own clock (local
//! files, whose times are the host's), that clock stepping back after the
//! writer retired slices under it leaves the mark ahead of the store's
//! present, and every new batch is refused, as retryable, until the store's
//! time passes the mark again: for as long as the step back. A late copy is
//! still never committed twice.
//!
//! Batches commit in groups. A batch queues for the write lock, and whichever
//! commit takes the lock next records every batch queued by then in one record
//! of the dataset's log, one conditional write of its head, so batches sent
//! while a commit is in flight share the next commit instead of each taking
//! one. A group that holds batches of data files and batches that carry their
//! rows takes one record for each run of one kind, so that no record makes
//! files and inline rows visible at different times
//! ([`CayenneTableProvider::record_staged_round`]). Each batch of a group is
//! checked against the log and against the
//! batches recorded ahead of it in the same record (a slice's next batch
//! commits behind its predecessor; a resent batch is already committed by its
//! first copy), as the `cayenne-metastore-model` `publisher-conflicts` family
//! requires (its `no-buffered-check` control, which checks a batch against the
//! committed log alone, commits a batch over a change one ahead of it in the
//! same record made). Each answer is sent only once the record's outcome is
//! known: when it does not commit, no batch in it is answered as committed
//! unless reading it back finds its files committed. A second copy of a batch
//! is answered as already committed only when its first copy committed, and
//! a batch that is not recorded (refused when the record is built, as naming
//! a file a batch ahead of it names) stops its slice in that record: the
//! slice's later batches are left out of it, so a slice's position never
//! passes a batch that did not commit.
//!
//! A batch may carry its rows in place of files ([`StagedRows`]): the payload
//! one entry of the dataset's inline tier stores, as an append that small
//! stores its rows when it is written where it commits.
//! [`CayenneTableProvider::stage_append`] stages a batch that way when the
//! dataset would keep an append of it inline and this process holds a recent
//! time of the store to stamp it with, and as files otherwise; staging rows
//! writes nothing to the store. It is a batch of its
//! slice like any other: numbered with the slice's batches, committed in that
//! order, at most once, in a record with the batches sent with it. Its commit
//! adds the rows as an inline entry at a sequence of its own, in the record
//! that advances its slice's position and file time, then makes the entry
//! visible as an inline append's publish does. It names no file, so no store
//! read tells when it was staged: it commits only with a stamp, which is
//! recorded as its slice's file time and checked against the retirement mark
//! as a file batch's is, so a late copy of a batch of a retired slice is
//! refused. Its publisher decodes the rows before the batch queues, and takes
//! them only for the dataset's current schema and within the limits its own
//! inline tier puts on an append.
//!
//! The rows are encoded once, where the batch is staged. A table that writes
//! its dataset keeps what it staged ([`OwnStagedRows`]): the batches the
//! entry decodes to, their column statistics and the payload. When the batch
//! commits on that table, the commit takes those, so nothing is decoded, no
//! row is read again, and the record takes the stager's payload as it is. A
//! batch another process staged, or one this table no longer keeps, is
//! decoded once, when it arrives. The checks of what the dataset is when the
//! batch commits (its schema, its limits, whether it keeps appends inline)
//! run under the write lock either way.
//!
//! The commit publishes the entry as an inline append publishes its own:
//! the readers' view of the entry is built from those batches while the
//! record commits, and the publish adds it to the inline cache when the
//! cache is current, so the scan and the flush that follow read nothing back
//! from the catalog and decode nothing; and the rows are fed to the
//! maintained aggregates, unless the record also holds a batch of files,
//! whose rows are not fed and leave them stale.

pub(crate) mod merged_snapshot;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use object_store::ObjectStoreExt;
use prost::Message;
use snafu::ensure;

use super::column_stats::ColumnStatsAccumulator;
use super::delta_encoding::WritePolicy;
use super::held_rows::{INGEST_LOG_CHECKPOINT, TableHeldRows};
use super::table::{
    CayenneTableProvider, EncodeFanOut, RecordedInlineAppend, record_cayenne_write_phase,
};
use super::uncommitted_files::UncommittedFiles;
use super::{
    Error, Result, StagedAppendUnsupportedSnafu, StagedBatchConflictSnafu,
    StagedBatchNotPublisherSnafu, StagedBatchOutOfOrderSnafu, StagedBatchRefusedSnafu,
    StagedCommitStoppedSnafu, StagedRowsUnsupportedSnafu,
};
use crate::metadata::{DictionaryColumn, InlinedData, PartitionSpecField, RecordedFileStatistics};
use crate::metastore::object_native::ObjectNativeCatalog;

/// The bookkeeping key, before `/<dataset>`, under which a dataset's log keeps
/// each stager slice's position: the number of the slice's last committed
/// batch, one counter per slice.
const STAGED_BATCHES_KEY: &str = "spice_sys_staged_batches";

/// The bookkeeping key, before `/<dataset>`, under which a dataset's log keeps
/// each stager slice's file time: when the store wrote the newest file of its
/// last batch with files (milliseconds since the epoch), one counter per
/// slice, committed with that batch.
const STAGED_SLICE_ACTIVITY_KEY: &str = "spice_sys_staged_slice_activity";

/// The bookkeeping key, before `/<dataset>`, under which a dataset's log keeps
/// its checkpoints ([`StagedCheckpoint`]): the furthest position committed
/// for each name, one counter per name.
const STAGED_CHECKPOINTS_KEY: &str = "spice_sys_staged_checkpoints";
/// The bookkeeping key whose counter a change of the features the dataset's head lists moves.
pub(super) const HEAD_FEATURES_KEY: &str = "spice_sys_head_features";

/// The directory of a dataset's ingest write-ahead log, in the dataset's
/// folder ([`CayenneTableProvider::ingest_log_dir`]).
const INGEST_LOG_DIR: &str = "ingest-wal";

/// The bookkeeping key, before `/<dataset>`, under which a dataset's log keeps
/// its retirement mark ([`RETIRED_BEFORE`]).
const STAGED_SLICES_RETIRED_KEY: &str = "spice_sys_staged_slices_retired";

/// The counter, under [`STAGED_SLICES_RETIRED_KEY`], holding the mark: a
/// store time (milliseconds since the epoch) past the newest file of every
/// retired slice. A batch with a file the store wrote before it is refused.
const RETIRED_BEFORE: &str = "before";

/// How long, by the writer's own clock, a stager slice goes without a commit
/// before its writer retires it, dropping its position. Longer than a stager
/// keeps an idle slice before it opens a new one plus the longest it stages
/// and sends a batch (45 minutes in all), so no batch of a slice is still
/// sent once it is retired.
const SLICE_RETIREMENT_DELAY: std::time::Duration = std::time::Duration::from_hours(1);

/// How long after a batch began writing a stager stamps later batches with the
/// newest time the store wrote that batch's files, before it reads the times
/// of a batch's own files again
/// ([`CayenneTableProvider::stamp_staged_files`]).
const STAMP_REFRESH: std::time::Duration = std::time::Duration::from_secs(15);

/// The oldest stamp ([`StagedBatch::written_not_before_ms`]) a publisher
/// commits, behind the newest log-head time an orphan sweep of its writer
/// measured object ages against. Under the sweep's age floor, so no sweep has
/// removed a file the store wrote at or after the stamp; over the longest a
/// stager stages and sends a batch (45 minutes) plus the stamp's own lag, so
/// a batch sent within its deadlines is not refused for its age.
const STAMP_MAX_AGE: std::time::Duration = std::time::Duration::from_mins(50);
const _: () = assert!(STAMP_MAX_AGE.as_secs() < super::orphan_sweep::ORPHAN_AGE_FLOOR.as_secs());
const _: () = assert!(STAMP_MAX_AGE.as_secs() > 45 * 60 + STAMP_REFRESH.as_secs());
// A retirement raises the mark past its slices' stamps. A batch of another
// slice, stamped up to STAMP_REFRESH before its files were written, is
// still sent for up to 45 minutes: the delay covers both, so the mark never
// passes a batch that may still be committed and resent.
const _: () = assert!(SLICE_RETIREMENT_DELAY.as_secs() > 45 * 60 + STAMP_REFRESH.as_secs());

/// For end-to-end tests that kill the publisher in the middle of a commit:
/// `<point>:<number>:<secs>` holds the commit of every staged batch numbered
/// `<number>` for `<secs>` seconds at `<point>`, `before_publish` (its files
/// checked and held, or the rows it carries checked, its record not yet
/// published) or `before_reply` (its record published, its outcome not yet
/// returned), still holding the write lock. Not a setting: it acts only with [`TEST_HOOK_ENV`] `enabled` too;
/// unset, or not of that form, nothing is held.
const TEST_PAUSE_ENV: &str = "SPICE_TEST_STAGED_BATCH_PAUSE";

/// The switch of the staged-ingest test hook, which [`TEST_PAUSE_ENV`] needs
/// as well, so that a pause set by mistake on a process that is not under
/// test holds nothing.
const TEST_HOOK_ENV: &str = "SPICE_TEST_STAGED_INGEST_HOOK";

/// [`TEST_PAUSE_ENV`], read once; logs once when it is set but ignored.
static TEST_PAUSE: std::sync::LazyLock<Option<(TestPausePoint, u64, std::time::Duration)>> =
    std::sync::LazyLock::new(|| {
        let value = std::env::var(TEST_PAUSE_ENV).ok()?;
        if !std::env::var(TEST_HOOK_ENV).is_ok_and(|hook| hook == "enabled") {
            tracing::warn!(
                "Ignoring `{TEST_PAUSE_ENV}`, so no staged commit is held: it is for tests only and acts only with `{TEST_HOOK_ENV}=enabled`. Unset `{TEST_PAUSE_ENV}`."
            );
            return None;
        }
        parse_test_pause(&value)
    });

/// Read and log test-only settings at startup, before any write or compaction.
pub fn check_test_settings() {
    std::sync::LazyLock::force(&TEST_PAUSE);
    std::sync::LazyLock::force(&super::table::TEST_SPLIT_UNDER_LOAD);
}

/// Where [`TEST_PAUSE_ENV`] holds a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TestPausePoint {
    BeforePublish,
    BeforeReply,
}

impl TestPausePoint {
    fn name(self) -> &'static str {
        match self {
            Self::BeforePublish => "before_publish",
            Self::BeforeReply => "before_reply",
        }
    }
}

/// [`TEST_PAUSE_ENV`], parsed: the point, the batch number and how long.
fn parse_test_pause(value: &str) -> Option<(TestPausePoint, u64, std::time::Duration)> {
    let mut parts = value.split(':');
    let point = match parts.next()? {
        "before_publish" => TestPausePoint::BeforePublish,
        "before_reply" => TestPausePoint::BeforeReply,
        _ => return None,
    };
    let number = parts.next()?.parse().ok()?;
    let secs = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((point, number, std::time::Duration::from_secs(secs)))
}

/// Hold the commit of batch `id` of `table` at `point` when
/// [`TEST_PAUSE_ENV`] asks for it; return at once otherwise.
async fn test_pause(point: TestPausePoint, table: &str, id: &StagedBatchId) {
    let Some((at, number, hold)) = *TEST_PAUSE else {
        return;
    };
    if at != point || number != id.number {
        return;
    }
    tracing::warn!(
        "Holding the commit of batch {} of staged slice '{}' to dataset '{table}' at {} for {}s, for a test ({TEST_PAUSE_ENV})",
        id.number,
        id.slice,
        point.name(),
        hold.as_secs()
    );
    tokio::time::sleep(hold).await;
}

/// Which batch a [`StagedBatch`] is: its stager's slice and its number in
/// that slice, from 1. A slice's batches commit in number order, each once.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StagedBatchId {
    /// The stager's slice, unique among the dataset's stagers; not empty.
    pub slice: String,
    /// The batch's number in its slice, from 1.
    pub number: u64,
}

/// What [`CayenneTableProvider::commit_staged_files`] did with a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedCommit {
    /// The batch committed now.
    Committed {
        /// The rows it added.
        rows: u64,
    },
    /// The dataset already holds the batch: its slice's position is
    /// `position`, at or past the batch's number. Nothing was added, and the
    /// batch's files are left as they are: a resent batch names the files of
    /// the commit that holds it.
    AlreadyCommitted {
        /// The number of the slice's last committed batch.
        position: u64,
    },
}

/// A slice's position, advanced in the record that names its batch's files.
pub(crate) struct SlicePosition<'a> {
    key: String,
    slice: &'a str,
    number: i64,
    /// The rows of the batch, for its refusal.
    rows: u64,
    /// When the store wrote the batch's newest file, or the stamp of a batch
    /// that carries its rows, recorded as its slice's file time in the same
    /// commit; `None` for a batch of no rows.
    written_ms: Option<i64>,
    /// The batch's checkpoint, when it carries one, advanced in the same
    /// commit.
    checkpoint: Option<&'a CheckpointStep>,
}

/// A batch's checkpoint ([`StagedCheckpoint`]) as its commit applies it: the
/// position the dataset must be at for the batch to commit, and the counter
/// the commit moves.
struct CheckpointStep {
    after: i64,
    counter: [(String, i64); 1],
}

impl CheckpointStep {
    fn name(&self) -> &str {
        let [(name, _)] = &self.counter;
        name
    }

    /// The writes of the dataset's ingest log the step commits: those past
    /// the first position through the second. `None` for another source's.
    fn ingest_log_writes(&self) -> Option<(u64, u64)> {
        let [(name, position)] = &self.counter;
        (name == INGEST_LOG_CHECKPOINT).then(|| {
            (
                u64::try_from(self.after).unwrap_or(0),
                u64::try_from(*position).unwrap_or(0),
            )
        })
    }
}

impl SlicePosition<'_> {
    /// The counters the batch's commit advances, by the key each is kept
    /// under: its slice's position (`number`), its slice's file time
    /// (`written`) and, when it carries one, its checkpoint.
    fn counters<'k>(
        &'k self,
        activity_key: &'k str,
        written: &'k [(String, i64)],
        number: &'k [(String, i64)],
        checkpoints_key: &'k str,
    ) -> Vec<(&'k str, &'k [(String, i64)])> {
        let mut groups = vec![(self.key.as_str(), number), (activity_key, written)];
        if let Some(step) = self.checkpoint {
            groups.push((checkpoints_key, step.counter.as_slice()));
        }
        groups
    }
}

/// The part of a source that a [`StagedBatch`] holds: the rows of the source
/// named `name` past position `after`, through `position`. The dataset's log
/// keeps the position committed for each name, `0` before any, and moves it to
/// `position` in the commit that adds the batch's rows: neither commits
/// without the other. A batch commits only while the dataset is at `after`,
/// and is refused otherwise, so a source's rows commit once each and in
/// order, whatever stopped their stager between a commit and its answer. A
/// stager whose batch was not committed reads the position back
/// ([`CayenneTableProvider::staged_checkpoints`]) and stages what lies past
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedCheckpoint {
    /// The source, by a name that is the same each time it is read.
    pub name: String,
    /// The position the batch's rows follow.
    pub after: u64,
    /// The position the batch's rows reach, past `after`.
    pub position: u64,
}

/// One data file of a [`StagedBatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedFile {
    /// The publisher must use the version the stager wrote.
    pub e_tag: Option<String>,
    /// The file's name in the batch's directory.
    pub name: String,
    /// The file's size in bytes, as its writer closed it.
    pub size: u64,
    /// The footer statistics its writer computed, recorded with the file so no
    /// scan reads its footer to learn them. A batch commits only when every
    /// file has them.
    pub statistics: Option<RecordedFileStatistics>,
    /// The partition key of the file's rows, one encoded value per field of
    /// [`StagedBatch::partition_spec`], as its writer recorded it. `None` for
    /// an untagged file, which every scan reads whatever its filter.
    pub partition_values: Option<Vec<String>>,
}

/// The form [`CayenneTableProvider::stage_append`] stages a batch in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StageAs {
    /// Its rows ([`StagedRows`]) when the dataset would keep an append of
    /// them in its inline tier and they can be dated, data files otherwise.
    #[default]
    RowsWhenSmall,
    /// Its rows; staging fails for a batch that cannot carry them.
    Rows,
    /// Data files.
    Files,
}

/// The largest batch a table stages carrying its rows
/// ([`CayenneTableProvider::staged_rows_bound`]). A batch within it may
/// still be staged as data files, when nothing dates its rows or they do not
/// fit a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StagedRowsBound {
    /// The most rows.
    pub max_rows: usize,
    /// The most bytes of rows in memory.
    pub max_bytes: usize,
}

/// A batch [`CayenneTableProvider::stage_rows`] did not stage as rows: its
/// stream, with the batches read from it ahead of the rest, and why.
struct NotStagedAsRows {
    data: SendableRecordBatchStream,
    reason: &'static str,
}

/// The rows of a small [`StagedBatch`], carried in place of data files: what
/// one entry of the dataset's inline tier stores
/// ([`crate::inline_payload`]). The batch's commit adds them as that entry.
#[derive(Clone, PartialEq, Eq)]
pub struct StagedRows {
    /// The id of the inline entry the rows commit as, unique to the batch.
    pub entry_id: String,
    /// The rows as the entry stores them: an Arrow IPC stream in the form
    /// [`Self::encoding`] names.
    pub payload: Vec<u8>,
    /// How [`Self::payload`] is encoded.
    pub encoding: crate::inline_payload::Encoding,
    /// The length of the Arrow IPC stream the payload holds, which the inline
    /// tier's limit on an entry's bytes judges.
    pub ipc_len: u64,
    /// The identity of the schema the rows were encoded under
    /// ([`crate::stats::schema_identity`]). The rows commit only into a
    /// dataset whose schema has the same identity.
    pub schema: u64,
}

impl std::fmt::Debug for StagedRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedRows")
            .field("entry_id", &self.entry_id)
            .field("payload_bytes", &self.payload.len())
            .field("encoding", &self.encoding)
            .field("ipc_len", &self.ipc_len)
            .field("schema", &self.schema)
            .finish()
    }
}

/// One full-text run of a [`StagedBatch`], as
/// [`crate::metadata::IndexRunRecord`] records it, without the table id:
/// the publisher commits it under its own table's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedTextRun {
    /// The index the run belongs to: its column and analyzer.
    pub index_key: String,
    /// The run's object name, the hash of its bytes.
    pub run_name: String,
    /// The rows of the batch's files the run covers.
    pub row_count: u64,
    /// The size of the run's object in bytes.
    pub size_bytes: u64,
    /// The data files the run covers, in the run's order.
    pub files: Vec<StagedTextRunFile>,
}

/// One data file a [`StagedTextRun`] covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedTextRunFile {
    /// The file's name in the batch's directory.
    pub name: String,
    /// The file's physical rows the run covers.
    pub rows: u64,
}

impl From<super::table::StagedFullTextRun> for StagedTextRun {
    fn from(run: super::table::StagedFullTextRun) -> Self {
        Self {
            index_key: run.record.index_key,
            run_name: run.record.run_name,
            row_count: run.record.row_count,
            size_bytes: run.record.size_bytes,
            files: run
                .files
                .into_iter()
                .map(|(name, rows)| StagedTextRunFile { name, rows })
                .collect(),
        }
    }
}

/// Runs the publisher checked against a batch's files, to commit with them.
/// Empty for a batch that adds no file, or one of a table that indexes no
/// column.
#[derive(Debug, Default)]
struct CheckedTextRuns(Vec<crate::metadata::IndexRunRecord>);

/// The rows of a keyless append, written and not yet committed: as data
/// files, or, for a small batch, as the rows themselves ([`StagedRows`]).
/// Only [`CayenneTableProvider::commit_staged_files`] makes its rows part of
/// the table.
pub struct StagedBatch {
    /// Which batch of which slice this is.
    pub id: StagedBatchId,
    /// The key the files are held under until they commit, unique to the batch.
    pub write_key: String,
    /// Every file of the batch, sorted by name.
    pub files: Vec<StagedFile>,
    /// The rows the files hold, or [`Self::inline`] does.
    pub rows: u64,
    /// The rows' NDV sketches, serialized as
    /// [`crate::hll::NdvSketches::serialize`] writes them; `None` when no
    /// column has one.
    pub ndv_sketches: Option<bytes::Bytes>,
    /// The partition key the files' values were computed under; empty for an
    /// unpartitioned table. A batch whose files are tagged commits only into a
    /// table with the same key, so no scan skips a file by a tag computed
    /// another way.
    pub partition_spec: Vec<PartitionSpecField>,
    /// A time on the store's clock no later than the store wrote any of the
    /// files (milliseconds since the epoch), and at most about
    /// [`STAMP_REFRESH`] earlier: when the store wrote the oldest of them, or
    /// a file this process wrote less than [`STAMP_REFRESH`] before the batch
    /// began ([`CayenneTableProvider::stamp_staged_files`]). Taken once
    /// and carried by every copy of the batch, so the publisher commits it,
    /// records it as its slice's file time and checks it against the
    /// retirement mark and the orphan sweep's age floor without reading the
    /// files. `None` from a build that does not stamp, or a stager that could
    /// not read the time: its publisher reads the files instead.
    ///
    /// For a batch that carries its rows ([`Self::inline`]): a time on the
    /// store's clock no later than the store's time when the batch was
    /// staged, and at most about [`STAMP_REFRESH`] earlier. Such a batch
    /// commits only with one: no file dates it.
    pub written_not_before_ms: Option<i64>,
    /// The batch's rows, when it carries them in place of files: it then
    /// declares no file.
    pub inline: Option<StagedRows>,
    /// The part of its source the batch holds, when its stager tracks one.
    /// Only a batch with rows carries one.
    pub checkpoint: Option<StagedCheckpoint>,
    /// The full-text runs the stager built over [`Self::files`]; empty for a
    /// batch that adds no file, or one of a table that indexes no column.
    pub text_runs: Vec<StagedTextRun>,
    /// The stager's hold on the files, until the batch is handed off.
    hold: Option<StagedHold>,
}

impl std::fmt::Debug for StagedBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedBatch")
            .field("id", &self.id)
            .field("write_key", &self.write_key)
            .field("files", &self.files.len())
            .field("rows", &self.rows)
            .field("written_not_before_ms", &self.written_not_before_ms)
            .field("inline", &self.inline)
            .field("checkpoint", &self.checkpoint)
            .field("text_runs", &self.text_runs)
            .field("held", &self.hold.is_some())
            .finish_non_exhaustive()
    }
}

/// The stager's hold on a staged batch's files: while it lasts the stager's
/// orphan sweep keeps them. Dropping it ends the hold without deleting
/// anything.
struct StagedHold {
    /// The stager's uncommitted files; `None` once a commit of the stager's
    /// own table has taken the hold over.
    files: Option<Arc<UncommittedFiles>>,
    write_key: String,
}

impl StagedHold {
    /// Hand the batch to the commit, under `write_key`, of the table whose
    /// uncommitted files are `publisher`: when that is the stager's own table
    /// and its own key, the table keeps holding the files under the commit,
    /// which ends the hold itself; otherwise the stager's hold ends now, as
    /// the commit holds the files under another key or in another process.
    fn hand_to(mut self, publisher: &Arc<UncommittedFiles>, write_key: &str) {
        if self.write_key == write_key
            && self
                .files
                .as_ref()
                .is_some_and(|files| Arc::ptr_eq(files, publisher))
        {
            self.files = None;
        }
    }
}

/// The publisher's hold on a batch's files under its write key, from the
/// moment its commit takes them over: dropped when the commit ends, however
/// it ends (committed, refused, failed, or its task panicked), it ends the
/// hold and deletes nothing, so a resend of the batch finds the key free and
/// files never named by a commit are left to the orphan sweep.
struct CommitHold {
    files: Arc<UncommittedFiles>,
    write_key: String,
}

impl Drop for CommitHold {
    fn drop(&mut self) {
        self.files.end_final_key_write(&self.write_key);
    }
}

/// A round's obligation to publish the inline entries its record adds, from
/// the record's commit until the entries are visible: dropped armed (the
/// round's task stopped in between), it marks the table as one whose view may
/// differ from its catalog, so the table is reloaded from what committed
/// rather than serve an inline tier that misses a committed entry.
struct InlinePublishGuard<'a> {
    table: &'a CayenneTableProvider,
    armed: bool,
}

impl<'a> InlinePublishGuard<'a> {
    fn arm(table: &'a CayenneTableProvider, armed: bool) -> Self {
        Self { table, armed }
    }

    /// The entries are published, or none committed.
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for InlinePublishGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.table.mark_publication_outcome_unknown();
        }
    }
}

/// Where a batch's answer is sent once its commit ends.
type Reply = tokio::sync::oneshot::Sender<Result<StagedCommit>>;

/// A round drains the entire queue, so one generation identifies all its
/// waiting tasks, even when a batch is resent with the same id.
#[derive(Default)]
struct PendingRound {
    generation: u64,
    batches: Vec<QueuedBatch>,
}

/// Staged batches waiting for their table's write lock: the next commit
/// carries every batch queued by then in one record
/// ([`CayenneTableProvider::commit_staged_files`]).
pub(crate) struct StagedCommitQueue {
    waiting: parking_lot::Mutex<PendingRound>,
    retirement: SliceRetirement,
    store_time: StoreTime,
    own_rows: OwnStagedRows,
    /// [`EARLIER_WRITES_WAIT`], other than in tests that set it.
    earlier_writes_wait: parking_lot::Mutex<std::time::Duration>,
}

impl Default for StagedCommitQueue {
    fn default() -> Self {
        Self {
            waiting: parking_lot::Mutex::default(),
            retirement: SliceRetirement::new(SLICE_RETIREMENT_DELAY),
            store_time: StoreTime::default(),
            own_rows: OwnStagedRows::default(),
            earlier_writes_wait: parking_lot::Mutex::new(EARLIER_WRITES_WAIT),
        }
    }
}

/// How long a round with a batch that carries its rows gives the write lock
/// up, in all, for inline writes before it that may need the lock to publish
/// ([`CayenneTableProvider::commit_staged_files`]), from when it first gives
/// it up. Past it the round commits without those batches.
const EARLIER_WRITES_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// The most batches' rows a table keeps for its own commits
/// ([`OwnStagedRows`]).
const OWN_ROWS_MAX: usize = 16;

/// The most bytes of rows and payloads a table keeps for its own commits
/// ([`OwnStagedRows`]).
const OWN_ROWS_MAX_BYTES: usize = 128 * 1024 * 1024;

/// What a table that writes its dataset staged as one batch's rows
/// ([`CayenneTableProvider::stage_append`]), kept for the batch's commit on
/// the same table.
struct OwnRows {
    /// The id of the inline entry the rows commit as.
    entry_id: String,
    /// What the entry stores, as the stager encoded it.
    payload: Vec<u8>,
    encoding: crate::inline_payload::Encoding,
    /// The length of the Arrow IPC stream the payload holds.
    ipc_len: usize,
    /// The identity of the rows' schema.
    schema: u64,
    rows: u64,
    /// What the payload decodes to: the batches it was encoded from.
    batches: Vec<arrow::record_batch::RecordBatch>,
    /// The rows' column statistics, as a decode of the payload computes them.
    stats: Arc<ColumnStatsAccumulator>,
    /// What the batches and the payload hold in memory.
    bytes: usize,
}

/// The rows of the batches a table staged for itself and has not committed
/// yet, oldest first, each under the id of its inline entry.
///
/// An id is minted when its batch is staged and names that batch alone, and
/// the batch's bytes are made from exactly what is kept here, so a batch
/// that arrives under a kept id and declares the same rows is that batch:
/// its commit takes the kept payload in place of the copy the bytes carry,
/// and the kept batches in place of a decode. Taking them removes them, so a
/// second copy of the batch is decoded like any other.
///
/// Bounded by [`OWN_ROWS_MAX`] and [`OWN_ROWS_MAX_BYTES`]: a batch that never
/// commits here (its writer changed before it was sent) is dropped once newer
/// ones need its place, and a batch dropped before its commit is decoded.
#[derive(Default)]
struct OwnStagedRows {
    kept: parking_lot::Mutex<std::collections::VecDeque<OwnRows>>,
    /// For tests: how many batches' rows were decoded from their payload at
    /// their commit, in place of being taken from here.
    #[cfg(test)]
    decoded: std::sync::atomic::AtomicU64,
}

impl OwnStagedRows {
    /// Keep `rows`, dropping the oldest kept past the bounds. Rows past the
    /// byte bound on their own are not kept.
    fn keep(&self, rows: OwnRows) {
        if rows.bytes > OWN_ROWS_MAX_BYTES {
            return;
        }
        let mut kept = self.kept.lock();
        kept.push_back(rows);
        let mut bytes: usize = kept.iter().map(|rows| rows.bytes).sum();
        while kept.len() > OWN_ROWS_MAX || bytes > OWN_ROWS_MAX_BYTES {
            let Some(dropped) = kept.pop_front() else {
                break;
            };
            bytes = bytes.saturating_sub(dropped.bytes);
        }
    }

    /// The rows kept under `entry_id`, which are no longer kept, when they
    /// are what a batch declares: `rows` rows of the schema `schema`, as a
    /// stream of `ipc_len` bytes in `encoding`. Rows kept under the id that
    /// are not are dropped.
    fn take(
        &self,
        entry_id: &str,
        encoding: crate::inline_payload::Encoding,
        ipc_len: usize,
        schema: u64,
        rows: u64,
    ) -> Option<OwnRows> {
        let mut kept = self.kept.lock();
        let at = kept.iter().position(|own| own.entry_id == entry_id)?;
        kept.remove(at).filter(|own| {
            own.encoding == encoding
                && own.ipc_len == ipc_len
                && own.schema == schema
                && own.rows == rows
        })
    }
}

/// What this process knows of the store's clock for one dataset: times the
/// store stamped on objects, as this process read them. Each is no later than
/// the store's present when it was read, so no later than any file the store
/// writes after it.
#[derive(Default)]
struct StoreTime {
    /// The newest time the store wrote a file a stager of this process
    /// staged, and when, by this process's clock, the batch it belongs to
    /// began writing: the store wrote the file no earlier than its present
    /// at that instant, so a stamp taken from it trails the store's present
    /// by no more than the time since then. Or the time on the dataset's log
    /// head read after a round of this process committed, and when the round
    /// began its record: the commit that carried the record wrote the head
    /// after that, so no earlier than the store's present at that instant
    /// ([`CayenneTableProvider::keep_store_time_of_commit`]).
    read: parking_lot::Mutex<Option<(i64, Instant)>>,
    /// The newest log-head time an orphan sweep of this process measured
    /// object ages against, or this writer read for its age check, with the
    /// writer generation it was taken at. A sweep records it before it looks
    /// at which files are held, and a publisher reads it after it holds a
    /// batch's files, so a sweep that could remove those files is one whose
    /// time the publisher sees. Kept only within one writer generation: a
    /// sweep of another writer is of a time no later than this writer's own
    /// first read after it took the dataset over.
    swept: parking_lot::Mutex<Option<(i64, u64)>>,
    /// For tests: how far this process's clock is moved ahead for judging
    /// whether a file time read is fresh.
    ahead_ms: std::sync::atomic::AtomicU64,
}

impl StoreTime {
    /// This process's clock, as the stamp cache times file reads.
    fn now(&self) -> Instant {
        Instant::now()
            + std::time::Duration::from_millis(
                self.ahead_ms.load(std::sync::atomic::Ordering::Relaxed),
            )
    }
}

/// The store times a stager holds before it writes a batch's files
/// ([`CayenneTableProvider::store_time_known`]).
#[derive(Clone, Copy)]
struct KnownStoreTime {
    /// [`StoreTime::read`] as it was before the batch began writing.
    read: Option<(i64, Instant)>,
    /// The writer's latest sweep time.
    swept: Option<i64>,
    /// When the batch began writing, by this process's clock.
    began: Instant,
}

impl KnownStoreTime {
    /// The file time read, when the batch it came from began writing less
    /// than [`STAMP_REFRESH`] ago. Judged when the stamp is taken, after the
    /// batch's own files are written, so a slow write or a slow read of an
    /// earlier batch's file times never stamps a batch with an older time
    /// than that.
    fn fresh(&self, now: Instant) -> Option<i64> {
        self.read
            .and_then(|(ms, at)| (now.duration_since(at) < STAMP_REFRESH).then_some(ms))
    }
}

/// What a dataset's writer keeps in its memory to retire idle stager slices
/// ([`CayenneTableProvider::retire_idle_staged_slices`]).
///
/// Idleness is timed by this process's monotonic clock: one process times
/// every slice, so no other instance's clock, and no jump of the wall clock,
/// shortens it. A slice this writer has not committed since it began writing
/// counts from the writer's first look, so a writer that takes over retires
/// nothing until the delay has passed on its own clock. The store's time is
/// used only to compare the store's times: the mark and the files' times.
struct SliceRetirement {
    /// How long a slice goes without a commit before it is retired.
    delay: parking_lot::Mutex<std::time::Duration>,
    /// When this writer last committed a batch of each slice, or first saw
    /// its position, for the slices whose position the log holds.
    touched: parking_lot::Mutex<std::collections::HashMap<String, Instant>>,
    /// When idle slices were last looked for.
    looked: parking_lot::Mutex<Option<Instant>>,
    /// How far this writer's clock is ahead of the process's, in
    /// milliseconds: moved only by tests, `0` otherwise.
    ahead_ms: std::sync::atomic::AtomicU64,
}

impl SliceRetirement {
    fn new(delay: std::time::Duration) -> Self {
        Self {
            delay: parking_lot::Mutex::new(delay),
            touched: parking_lot::Mutex::default(),
            looked: parking_lot::Mutex::default(),
            ahead_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn now(&self) -> Instant {
        Instant::now()
            + std::time::Duration::from_millis(
                self.ahead_ms.load(std::sync::atomic::Ordering::Relaxed),
            )
    }

    fn delay(&self) -> std::time::Duration {
        *self.delay.lock()
    }

    /// The batches of `slices` committed now.
    fn committed<'a>(&self, slices: impl IntoIterator<Item = &'a str>) {
        let now = self.now();
        let mut touched = self.touched.lock();
        for slice in slices {
            touched.insert(slice.to_string(), now);
        }
    }

    /// Whether it is time to look for idle slices again (a twelfth of the
    /// delay since the last look), recording the look.
    fn due(&self) -> bool {
        let now = self.now();
        let mut looked = self.looked.lock();
        if looked.is_some_and(|last| now.duration_since(last) < self.delay() / 12) {
            return false;
        }
        *looked = Some(now);
        true
    }

    /// Of `slices`, every slice whose position the log holds, those this
    /// writer has not committed for the delay. A slice it has not seen is
    /// noted as seen now; one no longer in `slices` is forgotten.
    fn idle(&self, slices: &[String]) -> Vec<String> {
        let now = self.now();
        let delay = self.delay();
        let mut touched = self.touched.lock();
        touched.retain(|slice, _| slices.contains(slice));
        slices
            .iter()
            .filter(|slice| {
                let last = *touched.entry((*slice).clone()).or_insert(now);
                now.duration_since(last) >= delay
            })
            .cloned()
            .collect()
    }

    /// `slices` were retired.
    fn forget(&self, slices: &[String]) {
        let mut touched = self.touched.lock();
        for slice in slices {
            touched.remove(slice);
        }
    }
}

impl StagedCommitQueue {
    /// For tests: retire a slice after `delay` without a commit, instead of
    /// [`SLICE_RETIREMENT_DELAY`].
    #[cfg(test)]
    pub(crate) fn set_slice_retirement_delay(&self, delay: std::time::Duration) {
        *self.retirement.delay.lock() = delay;
    }

    /// For tests: give the write lock up for earlier inline writes for `wait`
    /// in all, instead of [`EARLIER_WRITES_WAIT`].
    #[cfg(test)]
    pub(crate) fn set_earlier_writes_wait(&self, wait: std::time::Duration) {
        *self.earlier_writes_wait.lock() = wait;
    }

    /// For tests: move the clock that judges whether a file time a stager
    /// read is still fresh ([`STAMP_REFRESH`]) `by` ahead.
    #[cfg(test)]
    pub(crate) fn advance_stamp_clock(&self, by: std::time::Duration) {
        self.store_time.ahead_ms.fetch_add(
            u64::try_from(by.as_millis()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// For tests: how many batches' rows a commit decoded from their
    /// payload, in place of taking what the table kept when it staged them.
    #[cfg(test)]
    pub(crate) fn rows_decoded(&self) -> u64 {
        self.own_rows
            .decoded
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// For tests: how many batches' rows the table keeps for their commit.
    #[cfg(test)]
    pub(crate) fn own_rows_kept(&self) -> usize {
        self.own_rows.kept.lock().len()
    }

    /// For tests: move this writer's clock `by` ahead.
    #[cfg(test)]
    pub(crate) fn advance_slice_retirement_clock(&self, by: std::time::Duration) {
        self.retirement.ahead_ms.fetch_add(
            u64::try_from(by.as_millis()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    fn push(&self, batch: QueuedBatch) -> u64 {
        let mut waiting = self.waiting.lock();
        waiting.batches.push(batch);
        waiting.generation
    }

    /// For tests: how many batches wait for the round that takes them.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        self.waiting.lock().batches.len()
    }

    /// How long a round gives the write lock up for earlier inline writes.
    fn earlier_writes_wait(&self) -> std::time::Duration {
        *self.earlier_writes_wait.lock()
    }

    /// Whether a batch that carries its rows waits.
    pub(crate) fn holds_rows(&self) -> bool {
        self.waiting
            .lock()
            .batches
            .iter()
            .any(|batch| batch.inline.is_some())
    }

    fn take(&self) -> Vec<QueuedBatch> {
        let mut waiting = self.waiting.lock();
        waiting.generation = waiting.generation.wrapping_add(1);
        std::mem::take(&mut waiting.batches)
    }
}

/// A batch waiting for its commit, with where its answer goes.
struct QueuedBatch {
    id: StagedBatchId,
    number: u64,
    write_key: String,
    files: Vec<StagedFile>,
    rows: u64,
    ndv_sketches: Option<bytes::Bytes>,
    partition_spec: Vec<PartitionSpecField>,
    hold: Option<StagedHold>,
    staged_here: bool,
    /// Its files' sizes as read when it arrived, outside the write lock
    /// ([`CayenneTableProvider::read_arrival_sizes`]).
    sizes: Option<ArrivalSizes>,
    /// [`StagedBatch::written_not_before_ms`].
    written_not_before_ms: Option<i64>,
    /// For a batch that carries its rows: the rows as checked when it
    /// arrived, outside the write lock, or why they were refused
    /// ([`CayenneTableProvider::check_staged_rows`]).
    inline: Option<Result<CheckedRows>>,
    /// Its checkpoint, as the counter its commit advances.
    checkpoint: Option<CheckpointStep>,
    /// Its full-text runs as checked when it arrived
    /// ([`CayenneTableProvider::check_staged_text_runs`]), or why they were
    /// refused.
    text_runs: Result<CheckedTextRuns>,
    /// The batch's admission as a write of the table
    /// ([`CayenneTableProvider::admit_write`]), which the round that commits
    /// it takes and holds until it has answered every batch.
    admitted: Option<super::hand_over::WritePermit>,
    reply: Reply,
}

/// A batch's rows ([`StagedRows`]), checked when the batch arrived, before
/// it queued for the write lock: decoded then, unless the table kept them
/// from staging the batch ([`OwnStagedRows`]).
struct CheckedRows {
    /// The inline entry the rows commit as, under the id the batch carries.
    entry: InlinedData,
    /// The identity of the schema the rows decode to, which is the one the
    /// batch declares.
    schema: u64,
    /// The length of the Arrow IPC stream the entry holds.
    ipc_len: usize,
    /// The rows' column statistics, for the maintenance their commit
    /// schedules.
    stats: Arc<ColumnStatsAccumulator>,
    /// The batches the entry decodes to, which its publish hands the inline
    /// cache and the maintained aggregates.
    batches: Vec<arrow::record_batch::RecordBatch>,
}

/// The rows of a batch accepted for a round's record.
struct AcceptedRows {
    /// The id of the inline entry the rows commit as.
    entry_id: String,
    /// The entry, until it is recorded.
    entry: Option<InlinedData>,
    /// The batches the entry decodes to, until it is recorded.
    batches: Vec<arrow::record_batch::RecordBatch>,
    /// Once recorded: the entry at its sequence, in flight until its
    /// publish.
    recorded: Option<RecordedInlineAppend>,
}

/// How many of one batch's file sizes are read at once.
const SIZE_READS_IN_FLIGHT: usize = 16;

/// The sizes of a batch's files as the store held them when the batch
/// arrived, read before it queued for the write lock, so its round does not
/// wait on them: `None` for a file the store did not hold. A file whose read
/// failed is absent, and its round reads it again.
///
/// The round trusts them only while the dataset's
/// [`crate::dataset_storage::DatasetStorage::removal_generation`] still reads
/// `generation`, taken before the first read was sent: no request of this
/// process that can remove or replace an object of the dataset was sent or
/// ended since, so none of this process's discards of a refused or failed
/// batch's files, orphan or retirement sweeps, or any other delete removed a
/// file after it was seen. Otherwise the round reads the sizes again, under
/// the lock, as it always did.
///
/// Nothing else changes a size once read. A data file is created once, under
/// a name no other write uses (each staged write mints a fresh write key), and
/// is never rewritten in place; a resend declares the same files and uploads
/// nothing. A stager never deletes a file once it hands its batch off (its
/// hold ends without a delete); an instance that does not write the dataset
/// deletes nothing (its store refuses); and an instance's sweeps delete only
/// files a commit retired, which the record refuses to name while they are
/// retired. What another process deletes outside those rules (an operator, a
/// bucket lifecycle rule, a former writer's delete still in flight) is no
/// more caught than before, when it landed between the read under the lock
/// and the record; the read is now earlier, so that gap is the batch's wait
/// for its round as well.
struct ArrivalSizes {
    generation: u64,
    sizes: std::collections::HashMap<String, Option<StoredFile>>,
}

/// A data file as the store holds it: its size, and when the store wrote it
/// (`Last-Modified`, in milliseconds since the epoch), by the store's clock,
/// which every instance shares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StoredFile {
    size: u64,
    written_ms: i64,
}

/// When a batch's files were written, by the store's clock: the oldest and
/// the newest, in milliseconds since the epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WrittenSpan {
    oldest_ms: i64,
    newest_ms: i64,
}

/// What checking one batch of a round found.
enum Checked {
    /// Its answer, known before anything is recorded.
    Answered(Result<StagedCommit>),
    /// A copy of it accepted ahead of it in the round commits it, through
    /// `position`, when that copy commits.
    InRound { position: u64 },
    /// It commits in the round's record.
    Accepted(AcceptedBatch),
}

/// A batch whose files are held for its commit in the round's record.
struct AcceptedBatch {
    id: StagedBatchId,
    /// The slice's position the log held when the batch was checked.
    committed_position: u64,
    position_number: i64,
    write_key: String,
    /// Its files, `(name, size)`, sorted.
    files: Vec<(String, u64)>,
    rows: u64,
    stats: Arc<ColumnStatsAccumulator>,
    /// When the store wrote its files, or the stamp of a batch that carries
    /// its rows; `None` for a batch of no rows.
    written: Option<WrittenSpan>,
    /// Whether its files are deleted when it does not commit
    /// ([`discards_on_failure`]).
    discard_on_failure: bool,
    /// Its rows, when it carries them in place of files.
    inline: Option<Box<AcceptedRows>>,
    /// Its checkpoint, as the counter its commit advances.
    checkpoint: Option<CheckpointStep>,
    /// The full-text runs that commit with its files.
    text_runs: CheckedTextRuns,
    /// `None` for a batch that carries its rows: it holds no file.
    _commit_hold: Option<CommitHold>,
}

/// Whether a batch staged in this process, `stamped` or not, has its files
/// deleted when its commit fails or is refused. A stamped batch's files are
/// kept for the orphan sweep: a copy of its declaration sent later is
/// committed without its files being read, so they must still be there, and
/// the sweep's age check refuses a copy older than the files it may have
/// removed. An unstamped copy has its files read, and is refused once they
/// are gone.
const fn discards_on_failure(staged_here: bool, stamped: bool) -> bool {
    staged_here && !stamped
}

/// What recording one record of a round did.
#[derive(Default)]
struct RecordedRound {
    /// The batches that committed, with their rows.
    committed: Vec<(Reply, StagedBatchId, u64)>,
    /// The other accepted batches' answers.
    answers: Vec<(Reply, Result<StagedCommit>)>,
    /// The error of the record when it did not commit, or when the sequences
    /// for it could not be reserved.
    failed: Option<String>,
    /// When the record's commit returned, for the `staged_round_publish`
    /// phase; `None` when nothing was sent to commit.
    answer_started: Option<Instant>,
    /// When the round began its record, by the clock that dates the store
    /// times kept for stamps ([`StoreTime::now`]), once the record
    /// committed: the store wrote the log's head after that, whichever
    /// commit of the table carried the record.
    head_written: Option<Instant>,
}

/// What a round did, once the batches of each of its records are answered.
#[derive(Default)]
struct RoundOutcome {
    /// The batches that committed.
    committed: Vec<StagedBatchId>,
    /// The error of the round's first record that did not commit.
    failed: Option<String>,
    /// [`RecordedRound::head_written`] of the round's last record that
    /// committed.
    head_written: Option<Instant>,
}

/// What a batch with rows adds to a record of its round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecordKind {
    /// Data files, named in the manifest of the current snapshot.
    Files,
    /// Its rows, as an inline entry.
    Rows,
}

impl AcceptedBatch {
    /// What the batch adds to a record; `None` for a batch of no rows, which
    /// only moves its slice's position.
    /// The writes of the dataset's ingest log the batch commits
    /// ([`CheckpointStep::ingest_log_writes`]).
    fn ingest_log_writes(&self) -> Option<(u64, u64)> {
        self.checkpoint
            .as_ref()
            .and_then(CheckpointStep::ingest_log_writes)
    }

    fn record_kind(&self) -> Option<RecordKind> {
        if self.rows == 0 {
            None
        } else if self.inline.is_some() {
            Some(RecordKind::Rows)
        } else {
            Some(RecordKind::Files)
        }
    }
}

/// Split a round's batches, in the order they are recorded, into the runs
/// that each commit as one record: the batches with rows of a run are all of
/// one [`RecordKind`], and a slice's batches keep their order across the runs.
///
/// A run takes the kind of the first batch with rows that is left, and of
/// every slice the batches ahead of its first batch of the other kind: that
/// batch and the slice's later ones wait for a later run. A round of one
/// kind, the usual one, is one run.
fn split_by_record_kind<T>(
    batches: Vec<T>,
    slice_of: impl Fn(&T) -> &str,
    kind_of: impl Fn(&T) -> Option<RecordKind>,
) -> Vec<Vec<T>> {
    let mut runs = Vec::new();
    let mut left = batches;
    while !left.is_empty() {
        let mut kinds = left.iter().filter_map(&kind_of);
        let kind = kinds.next();
        if kinds.all(|other| Some(other) == kind) {
            runs.push(left);
            break;
        }
        let mut waiting = std::collections::BTreeSet::new();
        let (mut run, mut later) = (Vec::new(), Vec::new());
        for batch in left {
            let slice = slice_of(&batch);
            if waiting.contains(slice) {
                later.push(batch);
            } else if kind_of(&batch).is_some_and(|other| Some(other) != kind) {
                waiting.insert(slice.to_string());
                later.push(batch);
            } else {
                run.push(batch);
            }
        }
        runs.push(run);
        left = later;
    }
    runs
}

/// Why a batch is not staged as its rows when this process holds no time of
/// the store read less than [`STAMP_REFRESH`] ago: nothing would date it.
const NO_FRESH_STORE_TIME: &str = "this instance read no time of the dataset's store in the last 15 seconds to date the rows by; staging a batch as data files reads one, and so does a commit this instance writes";
const _: () = assert!(STAMP_REFRESH.as_secs() == 15);

/// Why a batch that carries its rows conflicts with a dataset that does not
/// keep an append of their size as rows: its inline tier's limits are lower
/// than the batch's stager judged it by, or it now writes every append as
/// data files.
const ROWS_OVER_LIMITS: &str =
    "its rows were staged without data files under the dataset's write-buffer limits";

/// Why a batch does not carry its rows into a dataset whose write buffer is
/// behind its flushes
/// ([`CayenneTableProvider::inline_backlog_stops_staged_rows`]).
const ROWS_BUFFER_BEHIND: &str =
    "the dataset's write buffer holds more rows than its flushes have moved into data files";

/// Why a batch that carries its rows conflicts with a dataset whose schema is
/// not the one the rows were encoded under.
const ROWS_OF_ANOTHER_SCHEMA: &str = "its rows are not for the dataset's current schema";

/// Decode the rows `entry` stores, as a reader of the inline tier decodes an
/// entry, and check that they are `rows` rows in batches of the schema whose
/// identity is `declared`, which is `schema`'s. Returns them with their
/// column statistics: bounds and null counts, without distinct-value
/// sketches, as an inline append's. The reason the batch is refused
/// otherwise.
///
/// CPU-bound: call it off the async runtime.
fn decode_staged_rows(
    entry: &InlinedData,
    schema: &arrow_schema::Schema,
    declared: u64,
    rows: u64,
) -> std::result::Result<
    (
        Vec<arrow::record_batch::RecordBatch>,
        ColumnStatsAccumulator,
    ),
    String,
> {
    let batches = super::table::deserialize_inlined_entry(entry)
        .map_err(|error| format!("its rows cannot be read: {error}"))?;
    let mut held = 0_u64;
    for batch in &batches {
        if crate::stats::schema_identity(batch.schema_ref()) != Some(declared) {
            return Err("its rows are not of the schema it declares".to_string());
        }
        held = held.saturating_add(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX));
    }
    if held != rows {
        return Err(format!(
            "it carries {held} row(s), not the {rows} it declares"
        ));
    }
    let stats = staged_rows_stats(&batches, schema)?;
    Ok((batches, stats))
}

/// The column statistics of a staged batch's rows, `batches` of `schema`:
/// bounds and null counts, without distinct-value sketches, as an inline
/// append's. The reason they cannot be computed otherwise.
///
/// CPU-bound: call it off the async runtime.
fn staged_rows_stats(
    batches: &[arrow::record_batch::RecordBatch],
    schema: &arrow_schema::Schema,
) -> std::result::Result<ColumnStatsAccumulator, String> {
    let stats = ColumnStatsAccumulator::new_with_ndv(schema, false)
        .map_err(|error| format!("the statistics of its rows cannot be computed: {error}"))?;
    for batch in batches {
        stats.update(batch);
    }
    Ok(stats)
}

/// What staging a batch's rows encoded
/// ([`CayenneTableProvider::encode_staged_rows`]).
struct EncodedRows {
    /// What one inline entry stores for the rows.
    stored: crate::inline_payload::Stored,
    /// The length of the Arrow IPC stream it holds.
    ipc_len: usize,
    /// For a table that keeps what it stages ([`OwnStagedRows`]): the
    /// batches the entry decodes to, and their column statistics.
    own: Option<(
        Vec<arrow::record_batch::RecordBatch>,
        ColumnStatsAccumulator,
    )>,
}

/// A commit's catalog error, for each batch it answers.
fn catalog_error(message: &str) -> Error {
    Error::Catalog {
        source: crate::catalog::CatalogError::InvalidOperationNoSource {
            message: message.to_string(),
        },
    }
}

impl Drop for StagedHold {
    fn drop(&mut self) {
        if let Some(files) = self.files.take() {
            files.end_final_key_write(&self.write_key);
        }
    }
}

/// The publisher's hold on the files a batch staged elsewhere declares, while
/// it checks them: dropped before [`Self::keep`], it ends the hold and
/// deletes nothing, as the publisher did not write the files.
struct DeclaredHold<'a> {
    files: &'a UncommittedFiles,
    write_key: &'a str,
    kept: bool,
}

impl<'a> DeclaredHold<'a> {
    fn begin(files: &'a UncommittedFiles, write_key: &'a str, directory: &str) -> Self {
        // The commit names the current snapshot itself, so the hold never asks
        // to follow a rewrite: it keeps no lineage.
        files.begin_final_key_write(write_key, directory, None);
        Self {
            files,
            write_key,
            kept: false,
        }
    }

    /// Keep holding the files for the commit, which ends the hold itself.
    fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for DeclaredHold<'_> {
    fn drop(&mut self) {
        if !self.kept {
            self.files.end_final_key_write(self.write_key);
        }
    }
}

/// The format of an encoded [`StagedBatch`] this build writes and reads.
const STAGED_BATCH_FORMAT: u32 = 1;

/// The format of an encoded [`StagedBatch`] that carries a checkpoint
/// ([`StagedCheckpoint`]).
const STAGED_BATCH_FORMAT_LEGACY_CHECKPOINT: u32 = 2;
const STAGED_BATCH_FORMAT_CHECKPOINT: u32 = 3;

/// A [`StagedBatch`] on the wire. Numbered fields are a contract between
/// instances of a cluster. Tag 2 once named the snapshot the batch was staged
/// into; a commit no longer depends on it, so a record that carries it still
/// decodes, and the tag is never reused. Tags 7 and 8 carry the batch's
/// [`StagedBatchId`]; a record without them decodes with no id, which a
/// commit refuses. Tag 9, and a file's tag 4, carry the partition key its
/// files are tagged under: a record without them commits its files untagged,
/// which every scan reads. Tag 10 carries
/// [`StagedBatch::written_not_before_ms`]: a record without it has its files
/// read by its publisher. Tag 11 carries [`StagedBatch::inline`], the rows of
/// a batch that declares no file. A build that does not know the tag skips
/// it, reads such a batch as rows declared without files, and refuses it,
/// committing nothing: the batch's rows are counted in tag 5 as any batch's.
/// Tag 12 carries [`StagedBatch::text_runs`] in formats 1 and 3. Unreleased
/// format 2 wrote its checkpoint there; decode that format by its version.
/// Tag 13 carries the checkpoint in format 3.
#[derive(Clone, PartialEq, Message)]
struct StagedBatchRecord {
    #[prost(uint32, tag = "1")]
    format: u32,
    #[prost(string, tag = "3")]
    write_key: String,
    #[prost(message, repeated, tag = "4")]
    files: Vec<StagedFileRecord>,
    #[prost(uint64, tag = "5")]
    rows: u64,
    #[prost(bytes = "bytes", optional, tag = "6")]
    ndv_sketches: Option<bytes::Bytes>,
    #[prost(string, tag = "7")]
    slice: String,
    #[prost(uint64, tag = "8")]
    number: u64,
    #[prost(message, repeated, tag = "9")]
    partition_spec: Vec<PartitionSpecFieldRecord>,
    #[prost(int64, optional, tag = "10")]
    written_not_before_ms: Option<i64>,
    #[prost(message, optional, tag = "11")]
    inline: Option<StagedRowsRecord>,
    #[prost(bytes = "vec", repeated, tag = "12")]
    text_runs_or_legacy_checkpoint: Vec<Vec<u8>>,
    /// Written only in [`STAGED_BATCH_FORMAT_CHECKPOINT`], which a build that
    /// does not know the format refuses rather than committing rows without
    /// their checkpoint.
    #[prost(message, optional, tag = "13")]
    checkpoint: Option<StagedCheckpointRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct StagedCheckpointRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    after: u64,
    #[prost(uint64, tag = "3")]
    position: u64,
}

/// [`StagedTextRun`] on the wire.
#[derive(Clone, PartialEq, Message)]
struct StagedTextRunRecord {
    #[prost(string, tag = "1")]
    index_key: String,
    #[prost(string, tag = "2")]
    run_name: String,
    #[prost(uint64, tag = "3")]
    row_count: u64,
    #[prost(uint64, tag = "4")]
    size_bytes: u64,
    #[prost(message, repeated, tag = "5")]
    files: Vec<StagedTextRunFileRecord>,
}

/// [`StagedTextRunFile`] on the wire.
#[derive(Clone, PartialEq, Message)]
struct StagedTextRunFileRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    rows: u64,
}

/// [`StagedRows`] on the wire. `encoding` is the entry's recorded
/// `InlineEncoding` value ([`crate::inline_payload::Encoding::to_recorded`]).
#[derive(Clone, PartialEq, Message)]
struct StagedRowsRecord {
    #[prost(string, tag = "1")]
    entry_id: String,
    #[prost(bytes = "vec", tag = "2")]
    payload: Vec<u8>,
    #[prost(int32, tag = "3")]
    encoding: i32,
    #[prost(uint64, tag = "4")]
    ipc_len: u64,
    #[prost(uint64, tag = "5")]
    schema: u64,
}

#[derive(Clone, PartialEq, Message)]
struct PartitionSpecFieldRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    expression: String,
    #[prost(string, tag = "3")]
    column: String,
}

#[derive(Clone, PartialEq, Message)]
struct PartitionValuesRecord {
    #[prost(string, repeated, tag = "1")]
    values: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
struct StagedFileRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    size: u64,
    #[prost(message, optional, tag = "3")]
    statistics: Option<RecordedStatisticsRecord>,
    #[prost(message, optional, tag = "4")]
    partition_values: Option<PartitionValuesRecord>,
    #[prost(string, optional, tag = "5")]
    e_tag: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct RecordedStatisticsRecord {
    #[prost(int64, tag = "1")]
    rows: i64,
    #[prost(bytes = "bytes", tag = "2")]
    blob: bytes::Bytes,
    #[prost(uint64, tag = "3")]
    schema: u64,
    /// Absent when the writer recorded none.
    #[prost(message, optional, tag = "4")]
    dictionary_columns: Option<DictionaryColumnsRecord>,
    #[prost(message, optional, tag = "5")]
    key_value_list: Option<cayenne_metastore_actions::proto::KeyValueList>,
}

#[derive(Clone, PartialEq, Message)]
struct DictionaryColumnsRecord {
    #[prost(message, repeated, tag = "1")]
    columns: Vec<DictionaryColumnRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct DictionaryColumnRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    max_values: u64,
}

impl From<StagedFile> for StagedFileRecord {
    fn from(file: StagedFile) -> Self {
        Self {
            name: file.name,
            size: file.size,
            e_tag: file.e_tag,
            statistics: file.statistics.map(|statistics| RecordedStatisticsRecord {
                rows: statistics.rows,
                blob: statistics.blob,
                schema: statistics.schema,
                key_value_list: statistics.key_value_list,
                dictionary_columns: statistics.dictionary_columns.map(|columns| {
                    DictionaryColumnsRecord {
                        columns: columns
                            .into_iter()
                            .map(|column| DictionaryColumnRecord {
                                name: column.name,
                                max_values: column.max_values,
                            })
                            .collect(),
                    }
                }),
            }),
            partition_values: file
                .partition_values
                .map(|values| PartitionValuesRecord { values }),
        }
    }
}

impl From<StagedFileRecord> for StagedFile {
    fn from(file: StagedFileRecord) -> Self {
        Self {
            name: file.name,
            size: file.size,
            e_tag: file.e_tag,
            statistics: file.statistics.map(|statistics| RecordedFileStatistics {
                rows: statistics.rows,
                blob: statistics.blob,
                schema: statistics.schema,
                key_value_list: statistics.key_value_list,
                dictionary_columns: statistics.dictionary_columns.map(|record| {
                    record
                        .columns
                        .into_iter()
                        .map(|column| DictionaryColumn {
                            name: column.name,
                            max_values: column.max_values,
                        })
                        .collect()
                }),
            }),
            partition_values: file.partition_values.map(|record| record.values),
        }
    }
}

impl From<PartitionSpecField> for PartitionSpecFieldRecord {
    fn from(field: PartitionSpecField) -> Self {
        Self {
            name: field.name,
            expression: field.expression,
            column: field.column,
        }
    }
}

impl From<PartitionSpecFieldRecord> for PartitionSpecField {
    fn from(field: PartitionSpecFieldRecord) -> Self {
        Self {
            name: field.name,
            expression: field.expression,
            column: field.column,
        }
    }
}

impl StagedBatch {
    /// The batch as bytes for the publisher, which reads it back with
    /// [`Self::decode`]. Encoding hands the batch off: the stager no longer
    /// holds its files.
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        let Self {
            id,
            write_key,
            files,
            rows,
            ndv_sketches,
            partition_spec,
            written_not_before_ms,
            inline,
            checkpoint,
            text_runs,
            hold,
        } = self;
        drop(hold);
        StagedBatchRecord {
            format: if checkpoint.is_some() {
                STAGED_BATCH_FORMAT_CHECKPOINT
            } else {
                STAGED_BATCH_FORMAT
            },
            write_key,
            files: files.into_iter().map(StagedFileRecord::from).collect(),
            rows,
            ndv_sketches,
            slice: id.slice,
            number: id.number,
            partition_spec: partition_spec
                .into_iter()
                .map(PartitionSpecFieldRecord::from)
                .collect(),
            written_not_before_ms,
            inline: inline.map(|rows| StagedRowsRecord {
                entry_id: rows.entry_id,
                payload: rows.payload,
                encoding: rows.encoding.to_recorded(),
                ipc_len: rows.ipc_len,
                schema: rows.schema,
            }),
            checkpoint: checkpoint.map(|checkpoint| StagedCheckpointRecord {
                name: checkpoint.name,
                after: checkpoint.after,
                position: checkpoint.position,
            }),
            text_runs_or_legacy_checkpoint: text_runs
                .into_iter()
                .map(|run| {
                    StagedTextRunRecord {
                        index_key: run.index_key,
                        run_name: run.run_name,
                        row_count: run.row_count,
                        size_bytes: run.size_bytes,
                        files: run
                            .files
                            .into_iter()
                            .map(|file| StagedTextRunFileRecord {
                                name: file.name,
                                rows: file.rows,
                            })
                            .collect(),
                    }
                    .encode_to_vec()
                })
                .collect(),
        }
        .encode_to_vec()
    }

    /// Read a batch [`Self::encode`] wrote, for this instance to commit.
    ///
    /// # Errors
    ///
    /// [`Error::StagedBatchUndecodable`] for bytes that are not an encoded
    /// batch, or one of a format this build cannot read.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let record =
            StagedBatchRecord::decode(bytes).map_err(|error| Error::StagedBatchUndecodable {
                reason: format!("it is not an encoded batch: {error}"),
            })?;
        ensure!(
            matches!(
                record.format,
                STAGED_BATCH_FORMAT
                    | STAGED_BATCH_FORMAT_LEGACY_CHECKPOINT
                    | STAGED_BATCH_FORMAT_CHECKPOINT
            ),
            super::StagedBatchUndecodableSnafu {
                reason: format!(
                    "it has format {}, which this version of Spice cannot read",
                    record.format
                ),
            }
        );
        let checkpoint_record = if record.format == STAGED_BATCH_FORMAT_LEGACY_CHECKPOINT {
            ensure!(
                record.checkpoint.is_none() && record.text_runs_or_legacy_checkpoint.len() == 1,
                super::StagedBatchUndecodableSnafu {
                    reason: "its legacy checkpoint field is missing or repeated".to_owned()
                }
            );
            let raw = record
                .text_runs_or_legacy_checkpoint
                .first()
                .ok_or_else(|| Error::StagedBatchUndecodable {
                    reason: "its legacy checkpoint field is missing".to_owned(),
                })?;
            Some(
                StagedCheckpointRecord::decode(raw.as_slice()).map_err(|error| {
                    Error::StagedBatchUndecodable {
                        reason: format!("its legacy checkpoint cannot be read: {error}"),
                    }
                })?,
            )
        } else {
            ensure!(
                (record.format == STAGED_BATCH_FORMAT_CHECKPOINT) == record.checkpoint.is_some(),
                super::StagedBatchUndecodableSnafu {
                    reason: "its checkpoint does not match its batch format".to_owned()
                }
            );
            record.checkpoint
        };
        let text_runs = if record.format == STAGED_BATCH_FORMAT_LEGACY_CHECKPOINT {
            Vec::new()
        } else {
            record
                .text_runs_or_legacy_checkpoint
                .into_iter()
                .map(|raw| {
                    StagedTextRunRecord::decode(raw.as_slice())
                        .map_err(|error| Error::StagedBatchUndecodable {
                            reason: format!("its full-text run cannot be read: {error}"),
                        })
                        .map(|run| StagedTextRun {
                            index_key: run.index_key,
                            run_name: run.run_name,
                            row_count: run.row_count,
                            size_bytes: run.size_bytes,
                            files: run
                                .files
                                .into_iter()
                                .map(|file| StagedTextRunFile {
                                    name: file.name,
                                    rows: file.rows,
                                })
                                .collect(),
                        })
                })
                .collect::<Result<Vec<_>>>()?
        };
        Ok(Self {
            id: StagedBatchId {
                slice: record.slice,
                number: record.number,
            },
            write_key: record.write_key,
            files: record.files.into_iter().map(StagedFile::from).collect(),
            rows: record.rows,
            ndv_sketches: record.ndv_sketches,
            partition_spec: record
                .partition_spec
                .into_iter()
                .map(PartitionSpecField::from)
                .collect(),
            written_not_before_ms: record.written_not_before_ms,
            inline: record.inline.map(|rows| StagedRows {
                entry_id: rows.entry_id,
                payload: rows.payload,
                encoding: crate::inline_payload::Encoding::from_recorded(rows.encoding),
                ipc_len: rows.ipc_len,
                schema: rows.schema,
            }),
            checkpoint: checkpoint_record.map(|checkpoint| StagedCheckpoint {
                name: checkpoint.name,
                after: checkpoint.after,
                position: checkpoint.position,
            }),
            text_runs,
            hold: None,
        })
    }
}

impl CayenneTableProvider {
    /// Stage `data` for [`Self::commit_staged_files`] to commit as batch `id`
    /// of its slice, in the form `stage_as` names. Nothing is visible until
    /// the commit.
    ///
    /// A batch is staged as its rows ([`StagedRows`]) when all of this holds:
    /// the dataset keeps an append's rows in its inline tier
    /// ([`Self::append_inline_policy`]); that tier is not behind its flushes
    /// ([`Self::inline_backlog_stops_staged_rows`]); the batch is within the
    /// limits that tier puts on an append, the ones an append written where it commits is
    /// judged by; its rows are in the dataset's schema; its stored payload is
    /// at most `max_rows_bytes`, what its sender can carry to the dataset's
    /// publisher in one message; and this process read a time of the store
    /// less than [`STAMP_REFRESH`] ago to stamp it with, on a file it staged
    /// or, after a commit of its own, on the dataset's log head
    /// ([`Self::keep_store_time_of_commit`]). Otherwise it is
    /// staged as data files ([`Self::stage_append_files`]), whose times the
    /// store tells, which gives the batches staged next a time to stamp
    /// theirs with. Staging rows writes nothing to the store.
    ///
    /// # Errors
    ///
    /// As [`Self::stage_append_files`]; and, for [`StageAs::Rows`],
    /// [`Error::StagedRowsUnsupported`] naming why the batch cannot carry
    /// its rows.
    pub async fn stage_append(
        &self,
        data: SendableRecordBatchStream,
        id: StagedBatchId,
        stage_as: StageAs,
        max_rows_bytes: usize,
    ) -> Result<StagedBatch> {
        if stage_as == StageAs::Files {
            return self.stage_append_files(data, id).await;
        }
        self.ensure_stages_files()?;
        match self.stage_rows(data, &id, max_rows_bytes).await? {
            Ok(batch) => Ok(batch),
            Err(NotStagedAsRows { reason, .. }) if stage_as == StageAs::Rows => {
                StagedRowsUnsupportedSnafu {
                    table: self.table_name(),
                    reason,
                }
                .fail()
            }
            Err(NotStagedAsRows { data, .. }) => self.stage_append_files(data, id).await,
        }
    }

    /// The largest batch [`Self::stage_append`] stages carrying its rows: the
    /// inline tier's limits on an append. `None` for a table none of whose
    /// batches carries its rows: one that stages no batch, keeps no rows
    /// inline, writes every append as data files
    /// ([`Self::append_inline_policy`]), or that writes the dataset while its
    /// write buffer is behind its flushes ([`Self::rows_buffer_is_behind`]).
    /// A stager that keeps several batches in flight reads it to tell the
    /// batches that are staged as files whatever happens, and the instance
    /// that writes the dataset answers each batch with whether it is `None`
    /// there, which is what a stager on another instance goes by.
    #[must_use]
    pub fn staged_rows_bound(&self) -> Option<StagedRowsBound> {
        if !self.stages_files()
            || !self.append_inline_policy().can_inline()
            || self.rows_buffer_is_behind()
        {
            return None;
        }
        self.inline_append_bound()
            .map(|(max_rows, max_bytes)| StagedRowsBound {
                max_rows,
                max_bytes,
            })
    }

    /// Whether this table writes its dataset and its write buffer is behind
    /// its flushes ([`Self::inline_backlog_stops_staged_rows`]), so it stages
    /// no batch carrying its rows. A table that does not write the dataset
    /// does not judge: its count of the buffer is as old as its last read of
    /// the catalog, so its stager goes by what the writer answers, and the
    /// writer refuses a batch that the buffer cannot take
    /// ([`Self::inline_backlog_refuses_staged_rows`]).
    fn rows_buffer_is_behind(&self) -> bool {
        self.writes_dataset() && self.inline_backlog_stops_staged_rows()
    }

    /// Stage `data` as batch `id` carrying its rows, when it can
    /// ([`Self::stage_append`]): the outer error is the stream's; the inner
    /// one hands the stream back, whole, with why the batch is not staged as
    /// rows.
    async fn stage_rows(
        &self,
        mut data: SendableRecordBatchStream,
        id: &StagedBatchId,
        max_rows_bytes: usize,
    ) -> Result<std::result::Result<StagedBatch, NotStagedAsRows>> {
        if !self.append_inline_policy().can_inline() {
            return Ok(Err(NotStagedAsRows {
                data,
                reason: "the dataset writes every append as data files",
            }));
        }
        // Rows carried into the buffer are encoded by its one flush, after
        // their exports were answered; as data files they are encoded here,
        // before the answer, which is the wait that lets the flush catch up.
        if self.rows_buffer_is_behind() {
            return Ok(Err(NotStagedAsRows {
                data,
                reason: ROWS_BUFFER_BEHIND,
            }));
        }
        // A batch that carries its rows names no file whose time the store
        // tells, so it is stamped only with a time this process read from the
        // store moments ago.
        let known = self.store_time_known();
        if known.fresh(self.staged_commits.store_time.now()).is_none() {
            return Ok(Err(NotStagedAsRows {
                data,
                reason: NO_FRESH_STORE_TIME,
            }));
        }
        let schema = data.schema();
        let identity = crate::stats::schema_identity(&self.table_schema());
        let Some(identity) =
            identity.filter(|identity| crate::stats::schema_identity(&schema) == Some(*identity))
        else {
            return Ok(Err(NotStagedAsRows {
                data,
                reason: "the rows are not in the dataset's schema",
            }));
        };
        let mut buffer = self.inline_admission_buffer(Arc::clone(&schema));
        while let Some(batch) = data.next().await {
            buffer.push(batch.map_err(|source| Error::DataFusion { source })?);
            if !buffer.should_continue_buffering() {
                break;
            }
        }
        let over_limits = "the batch is larger than the dataset keeps as rows";
        if !buffer.should_continue_buffering() {
            return Ok(Err(NotStagedAsRows {
                data: buffer.into_chained_stream(data),
                reason: over_limits,
            }));
        }
        let rows = buffer.total_rows();
        if rows == 0 {
            return Ok(Err(NotStagedAsRows {
                data: buffer.into_chained_stream(data),
                reason: "the batch has no rows",
            }));
        }
        // A table that writes its dataset commits the batch itself: it keeps
        // what the rows encode from for that commit.
        let keeps = self.writes_dataset();
        let EncodedRows {
            stored: payload,
            ipc_len,
            own,
        } = match self.encode_staged_rows(buffer.batches(), keeps).await {
            Ok(Some(encoded)) => encoded,
            Ok(None) => {
                return Ok(Err(NotStagedAsRows {
                    data: buffer.into_chained_stream(data),
                    reason: over_limits,
                }));
            }
            // Rows that do not encode as an inline entry are still written as
            // data files, as every batch was before a batch could carry rows.
            Err(error) => {
                tracing::debug!(
                    table = self.table_name(),
                    %error,
                    "Failed to encode a staged batch's rows to carry them; the batch is staged as data files"
                );
                return Ok(Err(NotStagedAsRows {
                    data: buffer.into_chained_stream(data),
                    reason: "the rows could not be encoded to be carried",
                }));
            }
        };
        if payload.bytes.len() > max_rows_bytes {
            return Ok(Err(NotStagedAsRows {
                data: buffer.into_chained_stream(data),
                reason: "the rows are more than one message to the dataset's writer carries",
            }));
        }
        // Judged once the rows are encoded, as a file batch's stamp is judged
        // once its files are written: a slow stream never stamps a batch with
        // an older time than that.
        let Some(fresh) = known.fresh(self.staged_commits.store_time.now()) else {
            return Ok(Err(NotStagedAsRows {
                data: buffer.into_chained_stream(data),
                reason: NO_FRESH_STORE_TIME,
            }));
        };
        let entry_id = uuid::Uuid::now_v7().to_string();
        if let Some((batches, stats)) = own {
            let bytes = batches
                .iter()
                .map(arrow::record_batch::RecordBatch::get_array_memory_size)
                .sum::<usize>()
                .saturating_add(payload.bytes.len());
            self.staged_commits.own_rows.keep(OwnRows {
                entry_id: entry_id.clone(),
                // The batch's bytes carry a copy for a writer in another
                // process; this one is what the commit here records.
                payload: payload.bytes.clone(),
                encoding: payload.encoding,
                ipc_len,
                schema: identity,
                rows: rows as u64,
                batches,
                stats: Arc::new(stats),
                bytes,
            });
        }
        Ok(Ok(StagedBatch {
            hold: None,
            checkpoint: None,
            id: id.clone(),
            write_key: Self::new_staging_snapshot_id(),
            files: Vec::new(),
            rows: rows as u64,
            ndv_sketches: None,
            partition_spec: Vec::new(),
            written_not_before_ms: Some(fresh.max(known.swept.unwrap_or(fresh))),
            inline: Some(StagedRows {
                entry_id,
                payload: payload.bytes,
                encoding: payload.encoding,
                ipc_len: ipc_len as u64,
                schema: identity,
            }),
            text_runs: Vec::new(),
        }))
    }

    /// What one inline entry stores for `batches`, with the length of its
    /// Arrow IPC stream, as an inline append encodes its rows
    /// ([`Self::try_inline_batches_with_inlined_deletions`]): one record
    /// batch, compressed where the table stores compressed entries. `None`
    /// when the inline tier does not take them as one entry: they are over
    /// its limits ([`Self::inline_tier_admits`]), or the dataset's partition
    /// key cannot be computed for one of them, which a flush of the tier
    /// needs.
    ///
    /// With `keeps`, also what the entry decodes to, the batches it was
    /// encoded from, with their column statistics, computed as a decode of
    /// the entry computes them ([`staged_rows_stats`]).
    async fn encode_staged_rows(
        &self,
        batches: &[arrow::record_batch::RecordBatch],
        keeps: bool,
    ) -> Result<Option<EncodedRows>> {
        let rows = batches
            .iter()
            .map(arrow::record_batch::RecordBatch::num_rows)
            .sum::<usize>();
        if !self.inline_tier_admits(rows, 0) || !self.partition_keys_compute(batches, rows).await {
            return Ok(None);
        }
        // Concatenating, encoding and compressing the rows is CPU-bound: on
        // rayon's pool, not on the async task.
        let compresses = self.writes_object_native_formats();
        let batches = batches.to_vec();
        let schema = self.table_schema();
        let (tx, rx) = tokio::sync::oneshot::channel();
        rayon::spawn(move || {
            let encoded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // One record batch, as the entry decodes to.
                let batches = match batches.as_slice() {
                    [] | [_] => batches,
                    [first, ..] => {
                        vec![arrow::compute::concat_batches(
                            first.schema_ref(),
                            &batches,
                        )?]
                    }
                };
                let stream = super::table::serialize_batches_to_ipc(&batches)?;
                let ipc_len = stream.len();
                let stored = if compresses {
                    crate::inline_payload::compress(stream)
                } else {
                    crate::inline_payload::Stored::raw(stream)
                };
                // Rows whose statistics cannot be computed are not kept:
                // their commit decodes them and says why.
                let own = keeps
                    .then(|| staged_rows_stats(&batches, &schema).ok())
                    .flatten()
                    .map(|stats| (batches, stats));
                Ok::<_, arrow::error::ArrowError>(EncodedRows {
                    stored,
                    ipc_len,
                    own,
                })
            }));
            let _ = tx.send(encoded);
        });
        let Ok(Ok(encoded)) = rx.await else {
            return Err(Error::Internal {
                table: self.table_name().to_string(),
                message: "Failed to encode the rows of a staged batch: the encode task stopped before it finished; stage the batch again".to_string(),
            });
        };
        let encoded = encoded.map_err(|source| Error::Arrow { source })?;
        Ok(self
            .inline_tier_admits(rows, encoded.ipc_len)
            .then_some(encoded))
    }

    /// Write `data` at its final keys in the table's directory, for
    /// [`Self::commit_staged_files`] to commit. Nothing is visible until then.
    ///
    /// Takes no lock and draws no sequence, so any number of batches stage at
    /// once. Each batch is one encode stream, and so one file unless it holds
    /// more than the table's target file size: the stager runs its batches
    /// side by side, so splitting each across encoders would only make its
    /// files smaller and more of them, each one for compaction to merge. `id`
    /// names the batch for its exactly-once commit.
    ///
    /// # Errors
    ///
    /// [`Error::StagedAppendUnsupported`] for a table outside the object-native
    /// location or not in a store, whose metastore cannot record a batch's
    /// position with its files, with a primary key, or with a partition
    /// column; the write's error otherwise, after the files written
    /// so far are deleted.
    pub async fn stage_append_files(
        &self,
        data: SendableRecordBatchStream,
        id: StagedBatchId,
    ) -> Result<StagedBatch> {
        self.ensure_stages_files()?;
        let write_key = Self::new_staging_snapshot_id();
        // Any snapshot's directory is the table's own (the table is flat), and
        // the batch commits into the snapshot current at its commit, so its
        // write follows rewrites rather than holding compaction off, and begins
        // without waiting on the listing fence.
        let target = self.staged_batch_write_target();
        // A test acts here, between the snapshot read and the begin.
        #[cfg(test)]
        self.run_test_append_target_chosen_hook().await;
        let Some((directory, lineage)) = target else {
            return StagedAppendUnsupportedSnafu {
                table: self.table_name(),
                reason: "it does not write its appends at their final keys",
            }
            .fail();
        };
        let write = self.begin_staged_batch_write(&write_key, (directory.clone(), lineage));
        // Taken before any file is written, so the store writes every file of
        // the batch after the times it holds.
        let known = self.store_time_known();
        // The guard ends the write on every path until the batch's hold owns
        // it, so a stage cancelled before then leaves no write behind (its
        // files are the orphan sweep's). A failure or an empty batch also
        // deletes its files (`discard_staged_files`).
        // A staged batch is rows its caller already holds in memory, so
        // measuring it reads ahead nothing new, and its sort reserves room for
        // all of it instead of spilling it to disk. The sort reserves twice
        // what it buffers, so a batch past half the cap goes unmeasured.
        let (data, sort_input_bytes) = super::table::measure_small_input(
            data,
            util::stream_utils::MAX_MEASURED_WRITE_SORT_BYTES / 2,
        )
        .await;
        let written = self
            .write_to_snapshot(
                data,
                self.target_file_size_bytes(),
                &write_key,
                1,
                None,
                WritePolicy {
                    fan_out: EncodeFanOut::PerCaller,
                    lookup_runs: super::delta_encoding::LookupRunCommit::AfterData,
                    sort_input_bytes,
                    ..WritePolicy::DELTA
                },
            )
            .await;
        let (rows, _, stats) = match written {
            Ok(written) => written,
            Err(error) => {
                self.discard_staged_files(&write_key).await;
                return Err(error);
            }
        };
        if rows == 0 {
            // A batch of no rows declares no files: its commit advances its
            // slice's position alone. The empty file the write closed is not
            // part of it.
            self.discard_staged_files(&write_key).await;
            return Ok(StagedBatch {
                hold: None,
                checkpoint: None,
                id,
                write_key,
                files: Vec::new(),
                rows: 0,
                ndv_sketches: None,
                partition_spec: Vec::new(),
                written_not_before_ms: known
                    .fresh(self.staged_commits.store_time.now())
                    .max(known.swept),
                inline: None,
                text_runs: Vec::new(),
            });
        }
        // The write's observer recorded each file it closed, with its size and
        // footer statistics, under the write's key.
        let files: Vec<StagedFile> = self
            .uncommitted_files()
            .files(&write_key)
            .into_iter()
            .map(|(name, size)| {
                let record = self
                    .uncommitted_files()
                    .written_record(&name)
                    .unwrap_or_default();
                StagedFile {
                    name,
                    size,
                    e_tag: record.e_tag,
                    statistics: record.statistics,
                    partition_values: record.partition_values,
                }
            })
            .collect();
        // The runs name each file by its key in the table's directory, which
        // is the same in every snapshot of a flat table, so they stay valid in
        // whatever snapshot the batch commits into.
        let held: Vec<(String, u64)> = files
            .iter()
            .map(|file| (file.name.clone(), file.size))
            .collect();
        let text_runs = match self
            .stage_covering_full_text_runs(&write_key, &directory, &held)
            .await
        {
            Ok(runs) => runs.into_iter().map(Into::into).collect(),
            Err(error) => {
                self.discard_staged_files(&write_key).await;
                return Err(error);
            }
        };
        let ndv_sketches = stats.to_ndv_sketches().serialize().map(bytes::Bytes::from);
        let written_not_before_ms = self.stamp_staged_files(known, &files).await;
        // The batch's hold ends the write from here.
        write.disarm();
        Ok(StagedBatch {
            checkpoint: None,
            hold: Some(StagedHold {
                files: Some(self.uncommitted_files_shared()),
                write_key: write_key.clone(),
            }),
            id,
            write_key,
            files,
            rows,
            ndv_sketches,
            partition_spec: self
                .partition_key()
                .map_or_default(super::partition_key::PartitionKey::spec),
            written_not_before_ms,
            inline: None,
            text_runs,
        })
    }

    /// Commit `batch`, staged by [`Self::stage_append_files`], at a sequence
    /// drawn now, in the snapshot current now, with its slice's position in
    /// the same record, unless the dataset already holds it.
    ///
    /// A batch whose number is at or below its slice's committed position is
    /// [`StagedCommit::AlreadyCommitted`]: nothing is added and nothing is
    /// deleted. A batch more than one past it is refused, its files left as
    /// they are for the stager to send it again after its predecessors.
    ///
    /// Refuses a batch that names anything but plain data files of the
    /// table's directory, whose files the store does not hold exactly as
    /// declared, that declares other files than this process wrote for it,
    /// whose files the table already names (committed, in any snapshot, or
    /// retired), or whose files' recorded statistics are missing, not for the
    /// table's schema or not of the batch's rows; the table's rows are then
    /// unchanged. A refused batch's files are deleted only when this table
    /// staged it, as this process wrote them, and it is unstamped; a
    /// declaration from elsewhere names files this process did not write,
    /// which may be another batch's, and a stamped batch's copy may still
    /// arrive and commit them unread, so those are left to the orphan sweep
    /// ([`discards_on_failure`]).
    /// The table's statistics take the batch's from its files' recorded
    /// statistics and its NDV sketches.
    ///
    /// The stager's hold on the files ends here, unless this table staged the
    /// batch under the write key it declares: then this commit takes the hold
    /// over. Once queued, the commit runs to its end, delete of a refused
    /// batch's files included, even when its caller stops waiting; its own
    /// hold on the files ends with it, even when its task panics
    /// ([`Error::StagedCommitStopped`]), so a resend of the batch resolves.
    ///
    /// Batches sent while another commit holds the write lock wait for it
    /// together, and the next commit records all of them in one record of
    /// the dataset's log (one for each run of data files or of rows, when it
    /// holds both), each checked against the batches ahead of it in that
    /// record as well as the log: a slice's next batch queued behind its
    /// predecessor commits in the same record. Each answer is sent only once
    /// the record's outcome is known; when it does not commit, every batch in
    /// it is answered with its error (never as committed), unless reading the
    /// batch back finds it committed.
    ///
    /// # Errors
    ///
    /// [`Error::StagedAppendUnsupported`] for a table that cannot stage
    /// appends ([`Self::stage_append_files`]),
    /// [`Error::StagedBatchRefused`] for an incomplete or inconsistent batch,
    /// one without a valid [`StagedBatchId`], or one whose full-text runs do
    /// not cover exactly its files ([`Self::check_staged_text_runs`]),
    /// [`Error::StagedBatchOutOfOrder`] for a batch whose slice predecessor
    /// has not committed, [`Error::StagedBatchConflict`], with nothing
    /// committed, for a batch whose files' statistics are for another schema,
    /// whose files are tagged under another partition key than the
    /// dataset's, or whose full-text runs are of another index than the
    /// dataset's (checked after a batch already committed is answered as
    /// such), and the commit's error otherwise.
    pub async fn commit_staged_files(&self, batch: StagedBatch) -> Result<StagedCommit> {
        let StagedBatch {
            id,
            write_key,
            files,
            rows,
            ndv_sketches,
            partition_spec,
            written_not_before_ms,
            inline,
            checkpoint,
            text_runs,
            hold,
        } = batch;
        // Until the batch is checked, a stager's hold ends whenever this
        // returns or is cancelled, leaving the files to the orphan sweep.
        self.ensure_stages_files()?;
        // Admitted before the batch is checked or queued, and held until its
        // round has answered it: a table opened over this one's pins waits
        // for that round, so the batch is in the state it loads, and a batch
        // sent here once it took the table over is refused before anything
        // changed, for its sender to send to the replacement.
        let admitted = self.admit_write()?;
        let number = self.staged_batch_number(&id, rows)?;
        let checkpoint = self.staged_checkpoint_counter(checkpoint, rows)?;
        // Staged by this table, under the key it declares, and still held by
        // its stager: the files are the ones this process wrote for it. Bound
        // to the hold's own key, so a declaration naming another write's key
        // takes none of that write's files.
        let staged_here = hold.as_ref().is_some_and(|hold| {
            hold.write_key == write_key
                && hold
                    .files
                    .as_ref()
                    .is_some_and(|files| Arc::ptr_eq(files, &self.uncommitted_files_shared()))
        });
        // Only this table's own write lock: a caller holding another table's
        // excludes none of this table's commits.
        let held = if super::write_lock_held::holds(&self.write_lock_arc()) {
            super::write_lock_held::held_guard()
        } else {
            None
        };
        // Read before the batch queues, outside the write lock, so the round
        // that commits it does not wait on the store for it. Not when the
        // caller holds the lock: the batch then commits alone, under it. Not
        // for a stamped batch, whose files are not read.
        let sizes = if held.is_none() && written_not_before_ms.is_none() && inline.is_none() {
            self.read_arrival_sizes(&files).await
        } else {
            None
        };
        // Decoded and checked before the batch queues, outside the write
        // lock, so the round that commits it does not wait on the decode. A
        // refusal is answered in its round, once the batch is known not to
        // have committed.
        let adds_files = inline.is_none() && rows > 0;
        let inline = match inline {
            Some(staged) => Some(self.check_staged_rows(staged, rows).await),
            None => None,
        };
        let text_runs = self.check_staged_text_runs(text_runs, &files, rows, adds_files);
        let (reply, answer) = tokio::sync::oneshot::channel();
        let queued = QueuedBatch {
            id,
            number,
            write_key,
            files,
            rows,
            ndv_sketches,
            partition_spec,
            hold,
            staged_here,
            sizes,
            written_not_before_ms,
            inline,
            checkpoint,
            text_runs,
            admitted: Some(admitted),
            reply,
        };
        // The commit runs to its end in a task of its own, holding the write
        // lock, even when the caller stops waiting: a refusal that deletes the
        // files this process wrote finishes the delete before another commit
        // can name them, and a commit whose outcome is unknown must still read
        // it back.
        let table = self.clone_for_write();
        if let Some(held) = held {
            // The caller holds the write lock, so no other commit takes it
            // before the caller is done: the batch commits alone, under the
            // caller's hold.
            tokio::spawn(async move {
                let _held = held;
                table.commit_staged_round(vec![queued]).await;
            });
        } else {
            let generation = self.staged_commits.push(queued);
            let write_lock = self.write_lock_arc();
            tokio::spawn(async move {
                let waited = Instant::now();
                // A round with a batch that carries its rows publishes after
                // the inline writes that drew their sequences before it. One
                // of a scope that has not sealed publishes only after the
                // scope has written the table again, under this lock, so the
                // round does not wait for it here: it gives the lock up until
                // that scope has published or sealed, then takes it again. The
                // bound counts from when it first gives the lock up: how long
                // it waited for the lock says nothing of the scope.
                let bound = table.staged_commits.earlier_writes_wait();
                let mut gave_up: Option<Instant> = None;
                let write_guard = loop {
                    let guard = write_lock.lock().await;
                    // Return early only when our batch is no longer queued, so
                    // every queued batch still has a task that will take the lock.
                    if table.staged_commits.waiting.lock().generation != generation {
                        return;
                    }
                    if !table.staged_commits.holds_rows()
                        || gave_up.is_some_and(|since| since.elapsed() >= bound)
                        || table.sealed_inline_writes_published().await
                    {
                        break guard;
                    }
                    let since = *gave_up.get_or_insert_with(Instant::now);
                    drop(guard);
                    table
                        .wait_for_unsealed_inline_writes(bound.saturating_sub(since.elapsed()))
                        .await;
                };
                let round = table.staged_commits.take();
                record_cayenne_write_phase(table.table_name(), "staged_round_lock_wait", waited);
                table.commit_staged_round(round).await;
                drop(write_guard);
            });
        }
        answer.await.map_err(|_| {
            StagedCommitStoppedSnafu {
                table: self.table_name(),
            }
            .build()
        })?
    }

    /// [`Self::commit_admitted_round`], holding the admission of each batch
    /// of `round` until every batch is answered, so a table opened over this
    /// one's pins reads the table only after the round's commit and its
    /// publish. The round runs within those admissions, so a write it starts
    /// on this table is part of them even once such a table closed this one
    /// to new writes.
    async fn commit_staged_round(&self, mut round: Vec<QueuedBatch>) {
        let admitted: Vec<super::hand_over::WritePermit> = round
            .iter_mut()
            .filter_map(|queued| queued.admitted.take())
            .collect();
        if let Some(permit) = admitted.first() {
            permit.within(self.commit_admitted_round(round)).await;
        } else {
            self.commit_admitted_round(round).await;
        }
    }

    /// Commit `round`, batches queued for the write lock this task holds, in
    /// one record, and answer each batch: its checks run one batch at a time,
    /// in slice and number order, against the positions the log has committed
    /// and the batches accepted ahead of it in the round, which commit with
    /// it or before it; every accepted batch is then recorded in that one
    /// record, or, when the round holds batches of data files and batches
    /// that carry their rows, in one record for each run of one kind
    /// ([`Self::record_staged_round`]), and each answer is sent only once its
    /// outcome is known. An answer that rests on a batch ahead of it in the
    /// round (already committed by it, or refused for naming its files)
    /// becomes the record's error when the record does not commit; a second
    /// copy of a batch is answered as already committed only when its first
    /// copy committed.
    async fn commit_admitted_round(&self, mut round: Vec<QueuedBatch>) {
        let round_started = Instant::now();
        let batches = round.len();
        round.sort_by(|a, b| (a.id.slice.as_str(), a.number).cmp(&(b.id.slice.as_str(), b.number)));
        let mut answers: Vec<(Reply, Result<StagedCommit>)> = Vec::with_capacity(round.len());
        let mut accepted: Vec<(Reply, AcceptedBatch)> = Vec::new();
        let mut in_round: Vec<(Reply, StagedBatchId, u64)> = Vec::new();
        let mut round_positions: BTreeMap<String, u64> = BTreeMap::new();
        let check_started = Instant::now();
        for queued in round {
            let reply = queued.reply;
            let id = queued.id.clone();
            let checkpoint = queued.checkpoint;
            let batch_started = Instant::now();
            let checked = self
                .check_staged_batch(
                    &mut round_positions,
                    queued.id,
                    queued.number,
                    checkpoint.as_ref(),
                    queued.write_key,
                    queued.files,
                    queued.rows,
                    queued.ndv_sketches,
                    &queued.partition_spec,
                    queued.hold,
                    queued.staged_here,
                    queued.sizes.as_ref(),
                    queued.written_not_before_ms,
                    queued.inline,
                    queued.text_runs,
                )
                .await;
            record_cayenne_write_phase(self.table_name(), "staged_batch_check", batch_started);
            match checked {
                Checked::Answered(answer) => answers.push((reply, answer)),
                Checked::InRound { position } => in_round.push((reply, id, position)),
                Checked::Accepted(mut batch) => {
                    batch.checkpoint = checkpoint;
                    accepted.push((reply, batch));
                }
            }
        }
        record_cayenne_write_phase(self.table_name(), "staged_round_check", check_started);
        let accepted_batches = accepted.len();
        for (_, batch) in &accepted {
            test_pause(TestPausePoint::BeforePublish, self.table_name(), &batch.id).await;
        }
        let RoundOutcome {
            committed,
            failed,
            head_written,
        } = self.record_staged_round(accepted).await;
        // A copy is already committed only when the copy accepted ahead of
        // it, the same batch of the same slice, committed: whatever else of
        // the round did.
        let committed: std::collections::HashSet<StagedBatchId> = committed.into_iter().collect();
        for (reply, id, position) in in_round {
            let _ = reply.send(if committed.contains(&id) {
                Ok(StagedCommit::AlreadyCommitted { position })
            } else {
                Err(catalog_error(&failed.clone().unwrap_or_else(|| {
                    format!(
                        "batch {} of staged slice '{}' to dataset '{}' was not committed, as the copy of it sent with it did not commit. Send the batch again",
                        id.number,
                        id.slice,
                        self.table_name()
                    )
                })))
            });
        }
        for (reply, answer) in answers {
            let _ = reply.send(answer);
        }
        // After the answers, still under the write lock.
        if let Some(began) = head_written {
            self.keep_store_time_of_commit(began).await;
        }
        self.retire_idle_staged_slices().await;
        record_cayenne_write_phase(self.table_name(), "staged_round", round_started);
        tracing::debug!(
            table = self.table_name(),
            batches,
            accepted = accepted_batches,
            duration_ms = round_started.elapsed().as_millis(),
            "Cayenne staged commit round completed"
        );
    }

    /// Check one batch of a round under the write lock, before anything of it
    /// is recorded: [`Checked::Answered`] when its answer is known now,
    /// [`Checked::InRound`] when a batch ahead of it in the round commits it,
    /// [`Checked::Accepted`] with its files held for its commit otherwise.
    #[expect(
        clippy::too_many_arguments,
        reason = "one batch's declaration, its stager's hold and its ownership, passed through from its caller"
    )]
    async fn check_staged_batch(
        &self,
        round_positions: &mut BTreeMap<String, u64>,
        id: StagedBatchId,
        number: u64,
        checkpoint: Option<&CheckpointStep>,
        write_key: String,
        files: Vec<StagedFile>,
        rows: u64,
        ndv_sketches: Option<bytes::Bytes>,
        partition_spec: &[PartitionSpecField],
        hold: Option<StagedHold>,
        staged_here: bool,
        sizes: Option<&ArrivalSizes>,
        written_not_before_ms: Option<i64>,
        inline: Option<Result<CheckedRows>>,
        text_runs: Result<CheckedTextRuns>,
    ) -> Checked {
        // Before anything is read or checked: a table that does not write the
        // dataset commits nothing, and its sender looks for the one that does.
        if !self.writes_dataset() {
            return Checked::Answered(
                StagedBatchNotPublisherSnafu {
                    table: self.table_name(),
                }
                .fail(),
            );
        }
        if let Err(error) = self.ensure_no_incomplete_write().await {
            return Checked::Answered(Err(error));
        }
        // Under the write lock, which every staged commit holds through its
        // record's commit, so no other commit of the slice lands between this
        // read and that record. Before any check that could delete the
        // batch's files: a resent batch names the files already committed.
        let committed = match self.staged_slice_position(&id.slice).await {
            Ok(position) => position,
            Err(error) => return Checked::Answered(Err(error)),
        };
        if number <= committed {
            return Checked::Answered(Ok(StagedCommit::AlreadyCommitted {
                position: committed,
            }));
        }
        let position = round_positions
            .get(&id.slice)
            .copied()
            .map_or(committed, |ahead| ahead.max(committed));
        if number <= position {
            return Checked::InRound { position };
        }
        // A follower can stage a batch before promotion and send it to
        // this table during recovery. Only the prefix the current writer
        // verified may commit while a later record is unreadable.
        if let Some(reason) = self.held_rows().and_then(|held| held.read_error())
            && !checkpoint
                .and_then(CheckpointStep::ingest_log_writes)
                .is_some_and(|(after, position)| {
                    self.held_rows()
                        .is_some_and(|held| held.verified_replay(&id.slice, after, position))
                })
        {
            return Checked::Answered(
                StagedBatchRefusedSnafu {
                    table: self.table_name(),
                    rows,
                    reason,
                }
                .fail(),
            );
        }
        if number != position + 1 {
            // Out of order whether or not the batches ahead of it in the round
            // commit: it is more than one past either position.
            return Checked::Answered(
                StagedBatchOutOfOrderSnafu {
                    table: self.table_name(),
                    slice: id.slice,
                    number,
                    position: committed,
                }
                .fail(),
            );
        }
        if let Some(checked_rows) = inline {
            // A batch that carries its rows names no file: nothing of it is
            // held, and nothing of it is deleted when it is refused.
            drop(hold);
            return match self
                .accept_staged_rows(
                    id,
                    number,
                    committed,
                    write_key,
                    &files,
                    rows,
                    written_not_before_ms,
                    checked_rows,
                )
                .await
            {
                Ok(batch) => {
                    round_positions.insert(batch.id.slice.clone(), number);
                    Checked::Accepted(batch)
                }
                Err(error) => Checked::Answered(Err(error)),
            };
        }
        // Its tags and runs are checked once it is known not to have
        // committed, so a resend of a committed batch is answered as one.
        let checked = match self
            .check_partition_tags(partition_spec, &files, rows)
            .and(text_runs)
        {
            Ok(text_runs) => match self.staged_slices_retired_before().await {
                Ok(retired_before) => self
                    .hold_staged_batch(
                        &write_key,
                        &files,
                        rows,
                        ndv_sketches.as_deref(),
                        staged_here,
                        sizes,
                        written_not_before_ms,
                        retired_before,
                    )
                    .await
                    .map(|(stats, written)| (stats, written, text_runs)),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        let (stats, written, text_runs) = match checked {
            Ok(result) => result,
            Err(error) => {
                if discards_on_failure(staged_here, written_not_before_ms.is_some()) {
                    // Under the write lock, before the stager's hold ends:
                    // the files this process wrote for the batch.
                    self.discard_staged_files(&write_key).await;
                }
                drop(hold);
                return Checked::Answered(Err(error));
            }
        };
        let mut declared: Vec<(String, u64)> = files
            .into_iter()
            .map(|file| (file.name, file.size))
            .collect();
        declared.sort_unstable();
        // This table now holds the files under the batch's key: from here
        // the batch's commit ends that hold, however it ends, even when its
        // task panics.
        let commit_hold = Some(CommitHold {
            files: self.uncommitted_files_shared(),
            write_key: write_key.clone(),
        });
        if let Some(hold) = hold {
            hold.hand_to(&self.uncommitted_files_shared(), &write_key);
        }
        // The commit names the files held under the batch's key, so it
        // refuses unless they are exactly those, rather than commit fewer
        // rows than it reports.
        if rows > 0 && self.uncommitted_files().files(&write_key) != declared {
            return Checked::Answered(
                StagedBatchRefusedSnafu {
                    table: self.table_name(),
                    rows,
                    reason: "its files are no longer held for its commit",
                }
                .fail(),
            );
        }
        let Ok(position_number) = i64::try_from(number) else {
            return Checked::Answered(
                StagedBatchRefusedSnafu {
                    table: self.table_name(),
                    rows,
                    reason: format!("its batch number {number} is out of range"),
                }
                .fail(),
            );
        };
        round_positions.insert(id.slice.clone(), number);
        Checked::Accepted(AcceptedBatch {
            id,
            position_number,
            write_key,
            files: declared,
            rows,
            stats,
            written,
            committed_position: committed,
            discard_on_failure: discards_on_failure(staged_here, written_not_before_ms.is_some()),
            checkpoint: None,
            inline: None,
            text_runs,
            _commit_hold: commit_hold,
        })
    }

    /// Check the full-text runs a batch declares against the batch's own
    /// declaration, and return them as this table commits them. Reads nothing
    /// from the store. A batch that `adds_files` to a table that indexes a
    /// column commits only with runs of that column and analyzer that
    /// together cover each of its files once, and no other file, with the
    /// file's rows, so no file commits without coverage. Any other batch
    /// declares no runs.
    ///
    /// # Errors
    ///
    /// [`Error::StagedBatchRefused`] for runs that do not cover exactly the
    /// batch's files, or runs where none belong; and
    /// [`Error::StagedBatchConflict`] for runs of another column or analyzer
    /// than the table's.
    fn check_staged_text_runs(
        &self,
        text_runs: Vec<StagedTextRun>,
        files: &[StagedFile],
        rows: u64,
        adds_files: bool,
    ) -> Result<CheckedTextRuns> {
        let table = self.table_name();
        let refused = |reason: String| {
            StagedBatchRefusedSnafu {
                table,
                rows,
                reason,
            }
            .build()
        };
        let Some(config) = self.full_text_write().filter(|_| adds_files) else {
            return if text_runs.is_empty() {
                Ok(CheckedTextRuns::default())
            } else {
                Err(refused(
                    "it declares full-text runs, and adds no data file to a dataset that indexes a column for full-text search".to_string(),
                ))
            };
        };
        let column = config.column();
        let index_key = column.index_key();
        let mut uncovered: std::collections::HashMap<&str, Option<i64>> = files
            .iter()
            .map(|file| {
                (
                    file.name.as_str(),
                    file.statistics.as_ref().map(|statistics| statistics.rows),
                )
            })
            .collect();
        let mut covered_rows = 0_u64;
        let mut checked = Vec::with_capacity(text_runs.len());
        for run in text_runs {
            if run.index_key != index_key {
                return Err(StagedBatchConflictSnafu {
                    table,
                    rows,
                    reason: format!(
                        "its full-text runs are for another analysis of column '{}' than the dataset's",
                        column.name
                    ),
                }
                .build());
            }
            if !is_text_run_name(&run.run_name) {
                return Err(refused(format!(
                    "'{}' is not the name of a full-text run",
                    run.run_name
                )));
            }
            let mut run_rows = 0_u64;
            for file in &run.files {
                let Some(file_rows) = uncovered.remove(file.name.as_str()) else {
                    return Err(refused(format!(
                        "its full-text run '{}' covers '{}', which is not one of its files or is covered by another of its runs",
                        run.run_name, file.name
                    )));
                };
                if file_rows.is_some_and(|file_rows| u64::try_from(file_rows) != Ok(file.rows)) {
                    return Err(refused(format!(
                        "its full-text run '{}' covers {} row(s) of '{}', which its statistics do not hold",
                        run.run_name, file.rows, file.name
                    )));
                }
                run_rows = run_rows.saturating_add(file.rows);
            }
            if run_rows != run.row_count {
                return Err(refused(format!(
                    "its full-text run '{}' declares {} row(s) and covers {run_rows}",
                    run.run_name, run.row_count
                )));
            }
            covered_rows = covered_rows.saturating_add(run_rows);
            checked.push(crate::metadata::IndexRunRecord {
                table_id: self.table_id().to_string(),
                index_key: run.index_key,
                run_name: run.run_name,
                row_count: run.row_count,
                size_bytes: run.size_bytes,
            });
        }
        if let Some(name) = uncovered.keys().min() {
            return Err(refused(format!(
                "its file '{name}' is covered by none of its full-text runs"
            )));
        }
        if covered_rows != rows {
            return Err(refused(format!(
                "its full-text runs cover {covered_rows} row(s)"
            )));
        }
        Ok(CheckedTextRuns(checked))
    }

    /// Decode the rows a batch carries ([`StagedRows`]) and check them, when
    /// the batch arrives and before it queues for the write lock: they are
    /// within the limits this dataset's inline tier puts on an append
    /// ([`Self::inline_tier_admits`]), judged from the batch's declaration
    /// before anything is decompressed; the payload holds a stream of the
    /// length declared; the dataset's schema is the one they were encoded
    /// under; they decode, as a reader of the inline tier decodes an entry, to
    /// the batch's rows in that schema; and this dataset's partition key
    /// computes for each of them, as a flush of the inline tier needs. Returns
    /// the inline entry they commit as, with their column statistics (bounds
    /// and null counts, as an inline append's).
    ///
    /// Rows this table staged and still keeps ([`OwnStagedRows`]) are taken
    /// as kept, with their payload and statistics: nothing is decoded.
    ///
    /// The checks that depend on what the dataset is when the batch commits
    /// (its schema and its limits) run again under the write lock
    /// ([`Self::accept_staged_rows`]).
    ///
    /// # Errors
    ///
    /// [`Error::StagedBatchConflict`] for rows over the dataset's limits or
    /// encoded under another schema than the dataset's, which staging them
    /// again resolves, and [`Error::StagedBatchRefused`] for rows that are
    /// not what the batch declares or cannot be kept inline.
    async fn check_staged_rows(&self, staged: StagedRows, rows: u64) -> Result<CheckedRows> {
        let table = self.table_name();
        let refused = |reason: String| {
            StagedBatchRefusedSnafu {
                table,
                rows,
                reason,
            }
            .build()
        };
        let StagedRows {
            entry_id,
            payload,
            encoding,
            ipc_len,
            schema: declared,
        } = staged;
        if entry_id.is_empty() {
            return Err(refused(
                "it carries rows without an id to commit them under".to_string(),
            ));
        }
        let (Ok(record_count), Ok(row_count), Ok(declared_len)) = (
            i64::try_from(rows),
            usize::try_from(rows),
            usize::try_from(ipc_len),
        ) else {
            return Err(refused(format!(
                "it declares {rows} row(s) in {ipc_len} bytes, which is out of range"
            )));
        };
        if rows == 0 {
            return Err(refused("it carries rows and declares none".to_string()));
        }
        ensure!(
            self.inline_tier_admits(row_count, declared_len),
            StagedBatchConflictSnafu {
                table,
                rows,
                reason: ROWS_OVER_LIMITS,
            }
        );
        // What this table kept when it staged the batch: its payload stands
        // in for the copy the batch carries, and its batches for a decode.
        let (payload, kept) = match self.staged_commits.own_rows.take(
            &entry_id,
            encoding,
            declared_len,
            declared,
            rows,
        ) {
            Some(own) => (own.payload, Some((own.batches, own.stats))),
            None => (payload, None),
        };
        // The length its header gives: a payload this table did not keep is
        // read in full when it is decoded below.
        let stream_len = crate::inline_payload::ipc_stream_len(encoding, &payload).ok_or_else(|| {
            refused(
                "its rows cannot be read: their encoding is not one this version reads, or their header is cut short"
                    .to_string(),
            )
        })?;
        if stream_len != declared_len {
            return Err(refused(format!(
                "its rows are a stream of {stream_len} bytes, not the {ipc_len} it declares"
            )));
        }
        let schema = self.table_schema();
        ensure!(
            crate::stats::schema_identity(&schema) == Some(declared),
            StagedBatchConflictSnafu {
                table,
                rows,
                reason: ROWS_OF_ANOTHER_SCHEMA,
            }
        );
        let entry = InlinedData {
            inlined_id: entry_id,
            table_id: self.table_id().to_string(),
            partition_key: None,
            data_ipc: payload,
            encoding,
            record_count,
            sequence_number: 0,
            created_at: String::new(),
        };
        let (entry, batches, stats) = if let Some((batches, stats)) = kept {
            (entry, batches, stats)
        } else {
            #[cfg(test)]
            self.staged_commits
                .own_rows
                .decoded
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // Decompressing, decoding and reading the rows for their
            // statistics is CPU-bound: on rayon's pool, not on the async
            // task.
            let (tx, rx) = tokio::sync::oneshot::channel();
            rayon::spawn(move || {
                let decoded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    decode_staged_rows(&entry, &schema, declared, rows)
                }));
                let _ = tx.send(decoded.map(|decoded| (entry, decoded)));
            });
            let Ok(Ok((entry, decoded))) = rx.await else {
                return Err(Error::Internal {
                    table: table.to_string(),
                    message: "Failed to decode the rows of a staged batch: the decode task stopped before it finished; send the batch again".to_string(),
                });
            };
            let (batches, stats) = decoded.map_err(refused)?;
            (entry, batches, Arc::new(stats))
        };
        if !self.partition_keys_compute(&batches, row_count).await {
            return Err(refused(
                "the dataset's partition key cannot be computed for one of its rows, so its rows cannot be kept without data files".to_string(),
            ));
        }
        Ok(CheckedRows {
            entry,
            schema: declared,
            ipc_len: declared_len,
            stats,
            batches,
        })
    }

    /// Accept a batch that carries its rows for its round's record, under the
    /// write lock, once its slice's position shows it has not committed:
    /// the rows passed their checks when the batch arrived
    /// ([`Self::check_staged_rows`]), the dataset still keeps an append of
    /// their size inline and still has the schema they were encoded under,
    /// and the batch carries a stamp no earlier than the dataset's retirement
    /// mark.
    ///
    /// The stamp is what dates the batch: it names no file whose time the
    /// store could tell. It is recorded as the slice's file time with the
    /// batch's position, and checked against the mark as a file batch's file
    /// time is ([`Self::check_written_after_retirement`]): the batch adds
    /// rows, so a late copy of it, sent after its slice was retired and its
    /// position dropped, must be refused, or it would add them twice.
    ///
    /// # Errors
    ///
    /// The refusal of [`Self::check_staged_rows`];
    /// [`Error::StagedBatchConflict`] when the dataset no longer keeps such
    /// an append inline, its write buffer is behind its flushes
    /// ([`Self::inline_backlog_refuses_staged_rows`]) or its schema changed;
    /// [`Error::StagedBatchRefused`]
    /// for a batch that declares files too, has no stamp, or is stamped
    /// before the retirement mark.
    #[expect(
        clippy::too_many_arguments,
        reason = "one batch's declaration and its checked rows, passed through from its caller"
    )]
    async fn accept_staged_rows(
        &self,
        id: StagedBatchId,
        number: u64,
        committed_position: u64,
        write_key: String,
        files: &[StagedFile],
        rows: u64,
        written_not_before_ms: Option<i64>,
        checked: Result<CheckedRows>,
    ) -> Result<AcceptedBatch> {
        let table = self.table_name();
        let refused = |reason: String| {
            StagedBatchRefusedSnafu {
                table,
                rows,
                reason,
            }
            .build()
        };
        if !files.is_empty() {
            return Err(refused(format!(
                "it carries its rows and declares {} file(s) too",
                files.len()
            )));
        }
        let CheckedRows {
            entry,
            schema,
            ipc_len,
            stats,
            batches,
        } = checked?;
        // As the dataset is now, under the write lock: a table whose appends
        // are written as data files takes none as rows.
        ensure!(
            self.append_inline_policy().can_inline()
                && self.inline_tier_admits(usize::try_from(rows).unwrap_or(usize::MAX), ipc_len),
            StagedBatchConflictSnafu {
                table,
                rows,
                reason: ROWS_OVER_LIMITS,
            }
        );
        // The stager of another instance does not see this table's buffer:
        // the conflict makes it stage the batch again as data files.
        ensure!(
            !self.inline_backlog_refuses_staged_rows(),
            StagedBatchConflictSnafu {
                table,
                rows,
                reason: ROWS_BUFFER_BEHIND,
            }
        );
        ensure!(
            crate::stats::schema_identity(&self.table_schema()) == Some(schema),
            StagedBatchConflictSnafu {
                table,
                rows,
                reason: ROWS_OF_ANOTHER_SCHEMA,
            }
        );
        let Some(stamp) = written_not_before_ms else {
            return Err(refused(
                "it carries its rows without the store time they were staged at, so whether its slice was retired since cannot be told".to_string(),
            ));
        };
        let written = Some(WrittenSpan {
            oldest_ms: stamp,
            newest_ms: stamp,
        });
        let retired_before = self.staged_slices_retired_before().await?;
        Self::check_written_after_retirement(written, retired_before, "its rows are", &refused)?;
        let Ok(position_number) = i64::try_from(number) else {
            return Err(refused(format!(
                "its batch number {number} is out of range"
            )));
        };
        self.count_inline_append(rows, ipc_len);
        Ok(AcceptedBatch {
            id,
            committed_position,
            position_number,
            write_key,
            files: Vec::new(),
            rows,
            stats,
            written,
            discard_on_failure: false,
            checkpoint: None,
            inline: Some(Box::new(AcceptedRows {
                entry_id: entry.inlined_id.clone(),
                entry: Some(entry),
                batches,
                recorded: None,
            })),
            text_runs: CheckedTextRuns::default(),
            _commit_hold: None,
        })
    }

    /// Record every batch of `accepted`, in order, make the rows of the
    /// batches that commit visible, and answer each batch. Runs under the
    /// write lock.
    ///
    /// A round whose batches with rows are all of one kind, data files or
    /// rows, commits in one record ([`Self::record_staged_run`]). A round
    /// that holds both commits one record for each run of one kind
    /// ([`split_by_record_kind`]), one after the other. A record's files are
    /// listed by scans once its commit is accepted, and its inline rows are
    /// read only once they are published: one record holding both would
    /// either show a scan its files without its rows, a state the log never
    /// held, or have to keep the listing fence through its commit, and with
    /// it every query that starts meanwhile waiting for the store. A run's
    /// rows are visible before the next run records anything, so a scan reads
    /// the log's state after one of the round's records, and a slice's
    /// batches become visible in number order.
    ///
    /// A run's batches are answered once its rows are visible, before the
    /// next run records anything: a batch waits for its own record's commit,
    /// not for the round's later ones.
    ///
    /// A slice stopped in one run stays stopped in the later ones. When a
    /// run's record does not commit, or the sequences for it cannot be
    /// reserved, no later run is recorded: its batches are answered with that
    /// error, as the batches left out of one record are.
    async fn record_staged_round(&self, accepted: Vec<(Reply, AcceptedBatch)>) -> RoundOutcome {
        let mut round = RoundOutcome::default();
        let mut stopped: BTreeMap<String, bool> = BTreeMap::new();
        let runs = split_by_record_kind(
            accepted,
            |(_, batch)| batch.id.slice.as_str(),
            |(_, batch)| batch.record_kind(),
        );
        for run in runs {
            let recorded = if let Some(failed) = &round.failed {
                let mut unrecorded = RecordedRound::default();
                let skipped = run
                    .into_iter()
                    .map(|(reply, batch)| (reply, batch, false))
                    .collect();
                self.answer_skipped(skipped, &[], Some(failed.as_str()), &mut unrecorded);
                unrecorded
            } else {
                self.record_staged_run(run, &mut stopped, &round.committed)
                    .await
            };
            for (_, id, _) in &recorded.committed {
                test_pause(TestPausePoint::BeforeReply, self.table_name(), id).await;
            }
            for (reply, id, rows) in recorded.committed {
                let _ = reply.send(Ok(StagedCommit::Committed { rows }));
                round.committed.push(id);
            }
            for (reply, answer) in recorded.answers {
                let _ = reply.send(answer);
            }
            if let Some(started) = recorded.answer_started {
                record_cayenne_write_phase(self.table_name(), "staged_round_publish", started);
            }
            if round.failed.is_none() {
                round.failed = recorded.failed;
            }
            round.head_written = recorded.head_written.or(round.head_written);
        }
        round
    }

    /// Record every batch of `accepted`, one run of a round
    /// ([`Self::record_staged_round`]), in order, in one record of the
    /// dataset's log: each batch's files in the manifest of the snapshot
    /// current now, or the rows it carries as an inline entry, at a sequence
    /// of its own, drawn now, with its slice's position advanced in the same
    /// record, then commit that record and make the rows of the batches it
    /// holds visible. Runs under the write lock.
    ///
    /// Each batch is checked against the state with the batches ahead of it
    /// recorded, so a batch naming a file one of them names is refused. A
    /// batch that is not recorded stops its slice: the slice's later batches
    /// are left out of the record ([`Self::answer_skipped`]), and of the
    /// round's later records, through `stopped`. `landed_before` are the
    /// batches the round's earlier records committed. When
    /// the record's commit fails, each batch with rows reads back whether its
    /// files or its inline entry committed ([`Self::staged_batch_landed`]);
    /// one that did is published as committed, so the table's rows never miss
    /// a commit its catalog holds.
    ///
    /// A run of batches that carry their rows publishes inline entries,
    /// so it takes its turn among the table's inline writes
    /// ([`CayenneTableProvider::inline_publish_turn_under_write_lock`])
    /// first: an inline write that drew a lower sequence and has not
    /// published yet publishes before the run records anything. The run
    /// waits here, under the write lock, only for writes that publish
    /// without that lock. When one that may still need it has not published
    /// (its scope writes the table again before its record commits), the
    /// run takes no turn and records none of its batches that carry rows:
    /// each is answered as not committed, to be sent again, and stops its
    /// slice. A round that is not under its caller's hold of
    /// the lock gives the lock up for such a write before it starts
    /// ([`Self::commit_staged_files`]), so it comes to this only past
    /// [`EARLIER_WRITES_WAIT`]. The run takes the visibility lock and
    /// the listing fence only after that wait, as that write's publish takes
    /// both, and publishes its own entries under them without taking them
    /// again ([`CayenneTableProvider::publish_inline_appends_under_held_fence`]).
    /// Each entry's view for the inline cache is built while the record
    /// commits, and the rows are fed to the maintained aggregates once both
    /// are released.
    ///
    /// A scan takes the fence to capture what it reads, so no run holds it
    /// across its commit: only to make the committed rows visible. What else
    /// a run holds follows from the kind of its batches:
    ///
    /// - Rows: no lock but the write lock until its record committed; then
    ///   the visibility lock and the fence, for the in-memory publish, as an
    ///   inline append does. No scan sees its rows before that publish: until
    ///   the record commits, the catalog serves readers the state without it,
    ///   and from then on a scan leaves out every inline entry above the
    ///   sequence published last. The write lock and the run's turn, both
    ///   held throughout, exclude what reads or replaces the inline tier
    ///   meanwhile: an inline flush, a delete, an overwrite, a reload, and a
    ///   compaction, which commits the snapshot of a table with no primary
    ///   key under the write lock too.
    /// - Files: the visibility lock from before it records anything, which
    ///   with the write lock excludes every other change to the table's
    ///   snapshot or files. A scan that lists the snapshot reads the
    ///   catalog's manifest, which holds the run's files once its commit is
    ///   accepted, before that publish: those rows are committed, and the run
    ///   withdraws the sorted-order claim and the maintained aggregates'
    ///   currency before it records anything, so no such scan reads them as
    ///   part of a sorted run or answers from an aggregate that lacks them.
    async fn record_staged_run(
        &self,
        accepted: Vec<(Reply, AcceptedBatch)>,
        stopped: &mut BTreeMap<String, bool>,
        landed_before: &[StagedBatchId],
    ) -> RecordedRound {
        let mut recorded = RecordedRound::default();
        if accepted.is_empty() {
            return recorded;
        }
        let record_started = Instant::now();
        // Before anything of the record is buffered: whichever commit
        // carries it writes the log's head after this.
        let record_began = self.staged_commits.store_time.now();
        let key = self.staged_batches_key();
        // Held until the round's inline entries are published, or it ends
        // without any. Without a turn, the round records no batch that
        // carries its rows.
        let carries_rows = accepted.iter().any(|(_, batch)| batch.inline.is_some());
        let turn = if carries_rows {
            self.inline_publish_turn_under_write_lock().await
        } else {
            None
        };
        let rows_wait = carries_rows && turn.is_none();
        let _turn = turn;
        let records_files = accepted
            .iter()
            .any(|(_, batch)| batch.record_kind() == Some(RecordKind::Files));
        debug_assert!(
            !records_files
                || accepted
                    .iter()
                    .all(|(_, batch)| batch.record_kind() != Some(RecordKind::Rows)),
            "a run of a staged round records files or rows, not both"
        );
        let visibility = if records_files {
            Some(self.visibility_lock_arc().lock_owned().await)
        } else {
            None
        };
        // Drawn before anything is recorded, and outside the deferred scope:
        // a block reserved for the round commits now if it must, so no
        // sequence is handed out that the log has not reserved.
        let with_rows = accepted
            .iter()
            .filter(|(_, batch)| batch.rows > 0 && !(rows_wait && batch.inline.is_some()))
            .count();
        let mut next_sequence = if with_rows == 0 {
            0
        } else {
            let count = u32::try_from(with_rows).unwrap_or(u32::MAX);
            match self.reserve_sequences_local(count).await {
                Ok(first) => first,
                Err(source) => {
                    let message = source.to_string();
                    for (reply, batch) in accepted {
                        if batch.discard_on_failure && batch.rows > 0 {
                            self.discard_staged_files(&batch.write_key).await;
                        }
                        recorded.answers.push((reply, Err(catalog_error(&message))));
                    }
                    // As a record that does not commit: the round records
                    // nothing after it.
                    recorded.failed = Some(message);
                    return recorded;
                }
            }
        };
        // Between the gate's check (the reservation above) and the first
        // change buffered below.
        #[cfg(test)]
        if with_rows > 0 {
            self.run_test_staged_round_checked_hook().await;
        }
        // Before the first file is recorded: once recorded, any commit of
        // the log may carry it, and a scan may then list it. A round that
        // records rows only adds no file, and feeds its rows to the
        // maintained aggregates once they are published.
        if records_files {
            self.withdraw_file_set_claims_before_files_added();
        }
        // Read under the write lock, so the snapshot named here stays current
        // until this record is published: an overwrite, a reload, and every
        // compaction of a keyless table replace it only under the write lock.
        // The batches' files are in this snapshot's directory as in every
        // other's: the table is flat.
        let current = self.get_current_snapshot_id();
        let mut buffered: Vec<(
            Reply,
            AcceptedBatch,
            super::maintenance::OutstandingLiveRowsDelta,
        )> = Vec::new();
        // Answers that rest on a batch buffered ahead of them in the record.
        let mut behind_buffered: Vec<(Reply, Error)> = Vec::new();
        // `stopped`: the slices one of whose batches was not buffered, and
        // whether it was refused, which adds nothing to the record: a slice's
        // later batches follow it in number order, so none of them is
        // recorded, or the slice's position would pass a batch that did not
        // commit.
        // Those later batches, answered once the record's outcome is known.
        let mut skipped: Vec<(Reply, AcceptedBatch, bool)> = Vec::new();
        // The round's commit, below, answers for every change its deferred
        // scope buffered.
        let receipts = crate::catalog::CommitReceipts::default();
        receipts
            .within(crate::catalog::with_deferred_commits(async {
                for (reply, mut batch) in accepted {
                    if let Some(refused) = stopped.get(&batch.id.slice) {
                        skipped.push((reply, batch, *refused));
                        continue;
                    }
                    let position = SlicePosition {
                        key: key.clone(),
                        slice: &batch.id.slice,
                        number: batch.position_number,
                        rows: batch.rows,
                        written_ms: batch.written.map(|written| written.newest_ms),
                        checkpoint: batch.checkpoint.as_ref(),
                    };
                    let reserved_delta = self.reserve_live_rows_delta();
                    let batch_started = Instant::now();
                    let added = if let Err(error) = self.staged_checkpoint_follows(&position).await
                    {
                        Err(error)
                    } else if batch.rows == 0 {
                        match self.native_catalog() {
                            Ok(catalog) => catalog
                                .advance_sidecar_counters(
                                    &position.key,
                                    &[(position.slice.to_string(), position.number)],
                                )
                                .await
                                .map_err(|source| Error::Catalog { source }),
                            Err(error) => Err(error),
                        }
                    } else if rows_wait && batch.inline.is_some() {
                        Err(catalog_error(&format!(
                            "batch {} of staged slice '{}' to dataset '{}' was not committed: a write to the dataset made before it has not been published yet, and the batch's rows are published after that write's. Send the batch again",
                            batch.id.number,
                            batch.id.slice,
                            self.table_name()
                        )))
                    } else if let Some(rows) = batch.inline.as_mut() {
                        let sequence = next_sequence;
                        next_sequence += 1;
                        match rows.entry.take() {
                            Some(entry) => {
                                // The entry as the catalog will hold it, for
                                // the readers' view of it: copied only when
                                // the inline cache may take that view.
                                let envelope = self.inline_cache_may_take_append().then(|| {
                                    let mut envelope = entry.clone();
                                    envelope.sequence_number = sequence;
                                    envelope
                                });
                                let stored_bytes = entry.data_ipc.len();
                                let added = self
                                    .commit_rows_at_slice_position(entry, sequence, &position)
                                    .await;
                                if added.is_ok() {
                                    // In flight from here until the round
                                    // publishes it; its view is built while
                                    // the record commits.
                                    rows.recorded = Some(self.recorded_inline_append(
                                        usize::try_from(batch.rows).unwrap_or(usize::MAX),
                                        sequence,
                                        stored_bytes,
                                        std::mem::take(&mut rows.batches),
                                        envelope,
                                    ));
                                }
                                added
                            }
                            None => Err(Error::Internal {
                                table: self.table_name().to_string(),
                                message: "a staged batch's rows were recorded twice".to_string(),
                            }),
                        }
                    } else {
                        let sequence = next_sequence;
                        next_sequence += 1;
                        self.commit_files_at_slice_position(
                            &current,
                            &batch.files,
                            Some(sequence),
                            &batch.text_runs.0,
                            &position,
                        )
                        .await
                    };
                    record_cayenne_write_phase(
                        self.table_name(),
                        "staged_batch_record",
                        batch_started,
                    );
                    match added {
                        Ok(()) => buffered.push((reply, batch, reserved_delta)),
                        Err(error) => {
                            let refused = matches!(error, Error::StagedBatchRefused { .. });
                            stopped.insert(batch.id.slice.clone(), refused);
                            if refused && !buffered.is_empty() {
                                behind_buffered.push((reply, error));
                            } else {
                                recorded.answers.push((reply, Err(error)));
                            }
                        }
                    }
                }
            }))
            .await;
        if buffered.is_empty() {
            for (reply, error) in behind_buffered {
                recorded.answers.push((reply, Err(error)));
            }
            let landed: Vec<&StagedBatchId> = landed_before.iter().collect();
            self.answer_skipped(skipped, &landed, None, &mut recorded);
            return recorded;
        }
        record_cayenne_write_phase(self.table_name(), "staged_round_record", record_started);
        // From the commit of a record that adds inline entries until they are
        // published: a round stopped in between would leave an entry the
        // catalog holds out of the table's inline tier.
        let inline_publish = InlinePublishGuard::arm(
            self,
            buffered.iter().any(|(_, batch, _)| batch.inline.is_some()),
        );
        // A scan lists a batch's data files once this commit is accepted,
        // ahead of their publish below: one that does reads the batch's
        // writes from them, not from the dataset's held rows.
        if let Some(held) = self.held_rows() {
            for (_, batch, _) in &buffered {
                if batch.inline.is_none()
                    && let Some((after, position)) = batch.ingest_log_writes()
                    && let Some((file, _)) = batch.files.first()
                {
                    held.committing(after, position, file.clone());
                }
            }
        }
        let commit_started = Instant::now();
        let flushed = receipts
            .within(self.catalog().commit_pending_for(self.table_id()))
            .await;
        record_cayenne_write_phase(self.table_name(), "staged_round_commit", commit_started);
        recorded.answer_started = Some(Instant::now());
        if flushed.is_ok() {
            recorded.head_written = Some(record_began);
        }
        // Each batch's outcome, read back from the catalog when the commit
        // failed, before the fence: scans need not wait for those reads.
        let mut outcomes = Vec::with_capacity(buffered.len());
        for (reply, batch, reserved_delta) in buffered {
            let landed = match &flushed {
                Ok(()) => Ok(()),
                Err(error) => self.staged_batch_landed(&current, &batch, error).await,
            };
            outcomes.push((reply, batch, reserved_delta, landed));
        }
        // A test scans here, after the commit and before the publish.
        #[cfg(test)]
        self.run_test_staged_round_committed_hook().await;
        // From here the committed batches become visible, as one step for
        // scans: under the visibility lock, then the listing fence, as every
        // write's rows do.
        let visibility = match visibility {
            Some(held) => held,
            None => self.visibility_lock_arc().lock_owned().await,
        };
        let fence = self.lock_listing_fence_write_owned().await;
        let mut published = Vec::new();
        for (reply, batch, reserved_delta, landed) in outcomes {
            match landed {
                Ok(()) => {
                    if batch.inline.is_none() {
                        self.uncommitted_files()
                            .mark_final_key_write_committed(&batch.write_key);
                        self.uncommitted_files()
                            .end_final_key_write(&batch.write_key);
                        self.record_current_snapshot_files_added(batch.files.len());
                    }
                    published.push((reply, batch, reserved_delta));
                }
                Err(error) => {
                    if let Some(held) = self.held_rows()
                        && let Some((_, position)) = batch.ingest_log_writes()
                    {
                        held.not_committed(position);
                    }
                    recorded.answers.push((reply, Err(error)));
                }
            }
        }
        match &flushed {
            Ok(()) => {
                for (reply, error) in behind_buffered {
                    recorded.answers.push((reply, Err(error)));
                }
            }
            Err(error) => {
                let message = error.to_string();
                for (reply, _) in behind_buffered {
                    recorded.answers.push((reply, Err(catalog_error(&message))));
                }
                recorded.failed = Some(message);
            }
        }
        let landed: Vec<&StagedBatchId> = landed_before
            .iter()
            .chain(published.iter().map(|(_, batch, _)| &batch.id))
            .collect();
        let failed = recorded.failed.clone();
        self.answer_skipped(skipped, &landed, failed.as_deref(), &mut recorded);
        self.staged_commits.retirement.committed(
            published
                .iter()
                .map(|(_, batch, _)| batch.id.slice.as_str()),
        );
        // The rows of a batch of files are not fed to the maintained
        // aggregates, so a record that holds one leaves them stale.
        let published_files = published
            .iter()
            .any(|(_, batch, _)| batch.rows > 0 && batch.inline.is_none());
        if published_files {
            self.publish_current_snapshot_files_changed_under_held_fence();
            self.mark_maintained_aggregates_stale();
        }
        // The inline entries the record added, in the order it added them,
        // which is the order of their sequences.
        let appended: Vec<RecordedInlineAppend> = published
            .iter_mut()
            .filter_map(|(_, batch, _)| batch.inline.as_mut()?.recorded.take())
            .collect();
        let inline_published = self
            .publish_inline_appends_under_held_fence(appended, !published_files)
            .await;
        if let Some(position) = published
            .iter()
            .filter_map(|(_, batch, _)| batch.ingest_log_writes())
            .map(|(_, position)| position)
            .max()
        {
            self.publish_held_rows_under_held_fence(position);
        }
        inline_publish.disarm();
        // As an inline append does: the feed may wait for the applier, so it
        // runs under the write lock alone.
        drop(fence);
        drop(visibility);
        self.feed_published_inline_appends(inline_published).await;
        let appended_rows = published.iter().any(|(_, batch, _)| batch.inline.is_some());
        let retention = self.has_retention_delete_filters();
        for (reply, batch, reserved_delta) in published {
            if batch.rows > 0 {
                let published = reserved_delta.published(self.statistics_epoch());
                self.schedule_post_write_maintenance(
                    Some(Arc::clone(&batch.stats)),
                    false,
                    retention,
                    i64::try_from(batch.rows).unwrap_or(i64::MAX),
                    published,
                );
            }
            recorded.committed.push((reply, batch.id, batch.rows));
        }
        if published_files {
            // A sync that finished while these files were held passed over their runs.
            self.schedule_lookup_index_persistence();
        }
        if retention {
            self.clear_cached_pk_keyset();
        }
        if appended_rows || self.inline_backlog_stops_staged_rows() {
            // As an inline append does once its rows are visible. A table
            // whose buffer is behind stages no rows, so no append would raise
            // the signal a flush that failed is retried on: its rounds of
            // file batches raise it.
            self.schedule_inline_checkpoint_if_memtable_pressure_exceeded();
        }
        recorded
    }

    /// Answer each batch of `skipped`, left out of the round's record because
    /// a batch of its slice ahead of it was not recorded (`true` when that
    /// one was refused), once the record's outcome is known: `landed` are the
    /// batches the record committed, and `failed` its error when its commit
    /// failed. None of them committed: one behind a refused batch is out of
    /// order, at the slice's position with the record's batches; one behind
    /// a batch whose recording failed otherwise is answered with an error
    /// whose outcome its sender resolves by sending it again.
    fn answer_skipped(
        &self,
        skipped: Vec<(Reply, AcceptedBatch, bool)>,
        landed: &[&StagedBatchId],
        failed: Option<&str>,
        recorded: &mut RecordedRound,
    ) {
        for (reply, batch, behind_refused) in skipped {
            let answer = if behind_refused && failed.is_none() {
                let position = landed
                    .iter()
                    .filter(|id| id.slice == batch.id.slice)
                    .map(|id| id.number)
                    .fold(batch.committed_position, u64::max);
                StagedBatchOutOfOrderSnafu {
                    table: self.table_name(),
                    slice: batch.id.slice,
                    number: batch.id.number,
                    position,
                }
                .fail()
            } else {
                Err(catalog_error(&failed.map_or_else(
                    || {
                        format!(
                            "batch {} of staged slice '{}' to dataset '{}' was not committed, as the batch before it sent with it did not commit. Send the slice's batches again from the first not acknowledged",
                            batch.id.number,
                            batch.id.slice,
                            self.table_name()
                        )
                    },
                    str::to_string,
                )))
            };
            recorded.answers.push((reply, answer));
        }
    }

    /// Whether `batch`, recorded in a record whose commit failed with
    /// `error`, committed: read back for a batch with rows, as a final-key
    /// append reads its commit back, from the manifest for a batch of files
    /// and from the inline entries for a batch that carries its rows
    /// ([`Self::inline_entry_committed`]). `Ok` when it did; the error to
    /// answer otherwise, which leaves the batch's outcome to a resend.
    async fn staged_batch_landed(
        &self,
        current: &str,
        batch: &AcceptedBatch,
        error: &crate::catalog::CatalogError,
    ) -> Result<()> {
        if batch.rows == 0 {
            return Err(catalog_error(&error.to_string()));
        }
        let landed = match &batch.inline {
            Some(rows) => {
                self.inline_entry_committed(
                    &rows.entry_id,
                    rows.recorded.as_ref().map(RecordedInlineAppend::sequence),
                )
                .await
            }
            None => {
                self.manifest_names_every_file(
                    current,
                    batch.files.iter().map(|(name, _)| name.as_str()),
                )
                .await
            }
        };
        match landed {
            Ok(true) => {
                tracing::warn!(
                    "Dataset '{}': the metastore reported that a write failed to commit, but it did commit, so it is published. Cause: {error}",
                    self.table_name()
                );
                Ok(())
            }
            Ok(false) => Err(catalog_error(&error.to_string())),
            Err(read_error) => {
                self.mark_publication_outcome_unknown();
                Err(super::table::unresolved_commit_error(
                    self.table_name().to_string(),
                    "a write",
                    error,
                    &read_error,
                    true,
                ))
            }
        }
    }

    /// Record `files` of `snapshot_id`'s directory in its manifest, tagged as
    /// [`Self::record_files_in_manifest`] tags them, and advance `position`'s
    /// slice to its number, in one commit: a slice's position never commits
    /// without the rows of its batch, nor the rows without the position.
    ///
    /// # Errors
    ///
    /// [`Error::StagedBatchRefused`], with nothing committed, when the table
    /// already names one of the files: in a snapshot's manifest, as a
    /// committed batch's are, or retired, as a compaction's inputs and the
    /// orphan sweep's finds are. The commit's error otherwise.
    pub(crate) async fn commit_files_at_slice_position(
        &self,
        snapshot_id: &str,
        files: &[(String, u64)],
        sequence: Option<i64>,
        full_text_runs: &[crate::metadata::IndexRunRecord],
        position: &SlicePosition<'_>,
    ) -> Result<()> {
        // The slice's file time commits with its files, so a retirement that
        // drops the slice raises the mark past them.
        let Some(written_ms) = position.written_ms else {
            return StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows: position.rows,
                reason: "the store reported no time for its files",
            }
            .fail();
        };
        let activity_key = self.staged_slice_activity_key();
        let checkpoints_key = self.staged_checkpoints_key();
        let written = [(position.slice.to_string(), written_ms)];
        let number = [(position.slice.to_string(), position.number)];
        let rows = self
            .snapshot_file_rows(snapshot_id, files, sequence)
            .await?;
        let named = self
            .native_catalog()?
            .add_new_snapshot_files_and_advance_counters_under(
                &rows,
                full_text_runs,
                &position.counters(&activity_key, &written, &number, &checkpoints_key),
                // The files' checks were made by this table: a takeover since
                // it opened, which its gate refuses, may have let another
                // instance's orphan sweep remove them.
                Some(&self.table_writes),
            )
            .await
            .map_err(|source| Error::Catalog { source })?;
        match named {
            None => Ok(()),
            Some(name) => StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows: position.rows,
                reason: format!("its file '{name}' is already part of the dataset"),
            }
            .fail(),
        }
    }

    /// Add `entry`, the rows a batch carries, to the table's inline entries
    /// at `sequence`, and advance `position`'s slice to its number and its
    /// file time to the batch's stamp, in one commit: a slice's position
    /// never commits without the rows of its batch, nor the rows without the
    /// position, as [`Self::commit_files_at_slice_position`] commits a batch
    /// of files.
    ///
    /// # Errors
    ///
    /// [`Error::StagedBatchRefused`], with nothing committed, for a batch
    /// without a stamp, or when the table already holds an inline entry under
    /// the batch's id: its rows are part of the dataset. The commit's error
    /// otherwise.
    async fn commit_rows_at_slice_position(
        &self,
        entry: InlinedData,
        sequence: i64,
        position: &SlicePosition<'_>,
    ) -> Result<()> {
        // The slice's file time commits with its rows, so a retirement that
        // drops the slice raises the mark past the batch's stamp.
        let Some(written_ms) = position.written_ms else {
            return StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows: position.rows,
                reason: "it carries its rows without the store time they were staged at",
            }
            .fail();
        };
        let activity_key = self.staged_slice_activity_key();
        let checkpoints_key = self.staged_checkpoints_key();
        let written = [(position.slice.to_string(), written_ms)];
        let number = [(position.slice.to_string(), position.number)];
        let held = self
            .native_catalog()?
            .add_inlined_data_and_advance_counters_under(
                vec![entry],
                sequence,
                &position.counters(&activity_key, &written, &number, &checkpoints_key),
                // The entry's checks were made by this table: after a takeover
                // since it opened, which its gate refuses, another instance
                // may have committed the batch and flushed its rows to a file.
                Some(&self.table_writes),
            )
            .await
            .map_err(|source| Error::Catalog { source })?;
        match held {
            None => Ok(()),
            Some(_) => StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows: position.rows,
                reason: "its rows are already part of the dataset",
            }
            .fail(),
        }
    }

    /// Whether the record that added the inline entry `entry_id` at
    /// `sequence` landed, read back from the catalog after its commit
    /// reported a failure: the record commits whole, so it landed exactly
    /// when the table holds the entry at that sequence. The read waits while
    /// the dataset reads its state back after a commit whose outcome is
    /// unknown, as [`Self::manifest_names_every_file`] does.
    ///
    /// # Errors
    ///
    /// The catalog's error when the outcome cannot be read within that time.
    async fn inline_entry_committed(
        &self,
        entry_id: &str,
        sequence: Option<i64>,
    ) -> std::result::Result<bool, crate::catalog::CatalogError> {
        let Some(sequence) = sequence else {
            return Ok(false);
        };
        let table_id = self.table_id();
        let committed = super::append_commit::once_readable(|| {
            self.catalog()
                .get_inlined_data_above_sequence(table_id, sequence.saturating_sub(1))
        })
        .await?;
        Ok(committed
            .iter()
            .any(|entry| entry.inlined_id == entry_id && entry.sequence_number == sequence))
    }

    /// The key under which the dataset's log keeps its slices' positions.
    fn staged_batches_key(&self) -> String {
        format!("{STAGED_BATCHES_KEY}/{}", self.table_name())
    }

    /// The key under which the dataset's log keeps when the store wrote the
    /// newest file of each slice's last batch with files.
    fn staged_slice_activity_key(&self) -> String {
        format!("{STAGED_SLICE_ACTIVITY_KEY}/{}", self.table_name())
    }

    /// The key under which the dataset's log keeps its checkpoints.
    pub(super) fn staged_checkpoints_key(&self) -> String {
        format!("{STAGED_CHECKPOINTS_KEY}/{}", self.table_name())
    }

    /// The position the dataset has committed for each checkpoint name
    /// ([`StagedCheckpoint`]), as its log holds it; a name no batch has
    /// committed is absent.
    /// # Errors
    /// Returns an error when the table's metastore keeps no checkpoints, or
    /// its log cannot be read.
    pub async fn staged_checkpoints(&self) -> Result<Vec<(String, u64)>> {
        let stored = self
            .native_catalog()?
            .sidecar_counters(&self.staged_checkpoints_key())
            .await
            .map_err(|source| Error::Catalog { source })?;
        // A checkpoint's position is taken from a `u64` no larger than
        // `i64::MAX`, so it is never negative.
        Ok(stored
            .into_iter()
            .map(|(name, position)| (name, u64::try_from(position).unwrap_or(0)))
            .collect())
    }

    /// `checkpoint` as its batch's commit applies it, once it is one this
    /// dataset can record.
    fn staged_checkpoint_counter(
        &self,
        checkpoint: Option<StagedCheckpoint>,
        rows: u64,
    ) -> Result<Option<CheckpointStep>> {
        let Some(StagedCheckpoint {
            name,
            after,
            position,
        }) = checkpoint
        else {
            return Ok(None);
        };
        let refused = |reason: String| {
            StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows,
                reason,
            }
            .build()
        };
        if rows == 0 {
            return Err(refused(
                "it carries a checkpoint and no rows for the checkpoint to commit with".to_string(),
            ));
        }
        if name.is_empty() {
            return Err(refused("its checkpoint names no source".to_string()));
        }
        let (Ok(after), Ok(position)) = (i64::try_from(after), i64::try_from(position)) else {
            return Err(refused(format!(
                "its checkpoint, from position {after} to {position}, is over {}",
                i64::MAX
            )));
        };
        if position <= after {
            return Err(refused(format!(
                "its checkpoint reaches position {position}, which is not past {after}, the position it follows"
            )));
        }
        Ok(Some(CheckpointStep {
            after,
            counter: [(name, position)],
        }))
    }

    /// Refuse a batch whose checkpoint does not follow the dataset's, read
    /// with the changes of the record being built: the batches recorded ahead
    /// of it in the round have moved it.
    async fn staged_checkpoint_follows(&self, position: &SlicePosition<'_>) -> Result<()> {
        let Some(step) = position.checkpoint else {
            return Ok(());
        };
        let committed = self
            .native_catalog()?
            .sidecar_counter(&self.staged_checkpoints_key(), step.name())
            .await
            .map_err(|source| Error::Catalog { source })?
            .unwrap_or(0);
        ensure!(
            committed == step.after,
            StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows: position.rows,
                reason: format!(
                    "its checkpoint follows position {} of '{}', and the dataset has committed that source through {committed}",
                    step.after,
                    step.name()
                ),
            }
        );
        Ok(())
    }

    /// The key under which the dataset's log keeps its retirement mark.
    fn staged_slices_retired_key(&self) -> String {
        format!("{STAGED_SLICES_RETIRED_KEY}/{}", self.table_name())
    }

    /// The dataset's retirement mark, in milliseconds of store time: `0`
    /// before any slice was retired.
    async fn staged_slices_retired_before(&self) -> Result<i64> {
        Ok(self
            .native_catalog()?
            .sidecar_counter(&self.staged_slices_retired_key(), RETIRED_BEFORE)
            .await
            .map_err(|source| Error::Catalog { source })?
            .unwrap_or(0))
    }

    /// Refuse a batch, through `refused`, when the store wrote one of its
    /// files (`written`) before `retired_before`, the dataset's retirement
    /// mark: its slice may have been retired, its position dropped, so the
    /// position cannot tell whether it committed. Its stager, if it still
    /// waits, stages its rows again in a new slice. A batch of no rows
    /// (`written` is `None`) is not refused: it adds none, so committing it
    /// again changes nothing read. A batch that carries its rows in place of
    /// files adds rows as a file batch does, so its caller passes its stamp
    /// as `written`. `subject` names what is dated: `its files are`, or
    /// `its rows are`.
    fn check_written_after_retirement(
        written: Option<WrittenSpan>,
        retired_before: i64,
        subject: &str,
        refused: &impl Fn(String) -> Error,
    ) -> Result<()> {
        let Some(written) = written else {
            return Ok(());
        };
        if written.oldest_ms < retired_before {
            return Err(refused(format!(
                "{subject} older than the newest file of a staged slice the dataset retired, so whether it committed is no longer known; stage its rows again in a new slice"
            )));
        }
        Ok(())
    }

    /// Retire the slices this writer has not committed for the retirement
    /// delay, by its own clock, when it is time to look again: drop each
    /// one's position and file time, and raise the dataset's mark past the
    /// latest file time among them, in one record, so a late copy of any
    /// batch they committed, whose files were all written before the mark, is
    /// refused instead of committing again. A slice whose file time is ahead
    /// of the store's time on this writer's latest commit is kept until the
    /// store's time passes it, so the mark does not pass the store's present
    /// (see the module documentation for a clock that steps back).
    /// Runs under the write lock, after a round; a failure is tried again at
    /// the next look.
    async fn retire_idle_staged_slices(&self) {
        if !self.staged_commits.retirement.due() {
            return;
        }
        if let Err(error) = self.retire_staged_slices().await {
            tracing::debug!(
                table = self.table_name(),
                %error,
                "Failed to retire idle staged slices; tried again later"
            );
        }
    }

    /// [`Self::retire_idle_staged_slices`], once it is time to look.
    async fn retire_staged_slices(&self) -> Result<()> {
        let retirement = &self.staged_commits.retirement;
        let catalog = self.native_catalog()?;
        let positions_key = self.staged_batches_key();
        let activity_key = self.staged_slice_activity_key();
        let retired_key = self.staged_slices_retired_key();
        let catalog_error = |source| Error::Catalog { source };
        let slices: Vec<String> = catalog
            .sidecar_counters(&positions_key)
            .await
            .map_err(catalog_error)?
            .into_iter()
            .map(|(slice, _)| slice)
            .collect();
        let idle = retirement.idle(&slices);
        if idle.is_empty() {
            return Ok(());
        }
        let written: std::collections::HashMap<String, i64> = catalog
            .sidecar_counters(&activity_key)
            .await
            .map_err(catalog_error)?
            .into_iter()
            .collect();
        // The store's time on this writer's latest commit (its log's head):
        // a time the store itself showed, which no stager's clock moves.
        let store_now = catalog
            .head_store_time(self.table_id())
            .await
            .map_err(catalog_error)?
            .timestamp_millis();
        let retired: Vec<String> = idle
            .into_iter()
            .filter(|slice| written.get(slice).is_none_or(|time| *time <= store_now))
            .collect();
        if retired.is_empty() {
            return Ok(());
        }
        // Past the newest file any retired slice committed; a slice of only
        // empty batches committed no file to refuse.
        let mark = retired
            .iter()
            .filter_map(|slice| written.get(slice))
            .max()
            .map(|time| time.saturating_add(1));
        let receipts = crate::catalog::CommitReceipts::default();
        let recorded: Result<()> = receipts
            .within(crate::catalog::with_deferred_commits(async {
                // The mark first, so whatever prefix of these changes the
                // record holds, no position is dropped without the mark
                // passing its slice's files.
                if let Some(mark) = mark {
                    catalog
                        .advance_sidecar_counters(
                            &retired_key,
                            &[(RETIRED_BEFORE.to_string(), mark)],
                        )
                        .await
                        .map_err(catalog_error)?;
                }
                catalog
                    .clear_sidecar_counters(&positions_key, &retired)
                    .await
                    .map_err(catalog_error)?;
                catalog
                    .clear_sidecar_counters(&activity_key, &retired)
                    .await
                    .map_err(catalog_error)?;
                Ok(())
            }))
            .await;
        // Committed whatever the scope buffered, even after an error in it:
        // the mark comes first, so any prefix of it is safe to commit.
        let flushed = receipts
            .within(self.catalog().commit_pending_for(self.table_id()))
            .await
            .map_err(catalog_error);
        recorded?;
        flushed?;
        retirement.forget(&retired);
        tracing::debug!(
            table = self.table_name(),
            retired = retired.len(),
            ?mark,
            "Retired idle staged slices"
        );
        Ok(())
    }

    /// The object-native catalog that keeps the dataset's log.
    fn native_catalog(&self) -> Result<&ObjectNativeCatalog> {
        self.catalog()
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .ok_or_else(|| {
                StagedAppendUnsupportedSnafu {
                    table: self.table_name(),
                    reason: "its metastore cannot record a batch's position with its files",
                }
                .build()
            })
    }

    /// The number of the last batch of `slice` the dataset committed, `0`
    /// for none, as its log holds it. Read by the slice's name alone, so its
    /// cost does not grow with the slices the dataset has seen.
    async fn staged_slice_position(&self, slice: &str) -> Result<u64> {
        let stored = self
            .native_catalog()?
            .sidecar_counter(&self.staged_batches_key(), slice)
            .await
            .map_err(|source| Error::Catalog { source })?
            .unwrap_or(0);
        // A slice's position is a batch number, which is never negative.
        Ok(u64::try_from(stored).unwrap_or(0))
    }

    /// Check a batch's partition tags before it queues: tagged files commit
    /// with their tags only under `spec`, and only when `spec` is the table's
    /// own key, so a scan never skips a file by a tag computed another way.
    /// Untagged files need no key: every scan reads them.
    ///
    /// A tag's values are the stager's, as are the footer statistics it
    /// declares: the writer checks their shape against the key, not that the
    /// file's rows hold them, which would read every file at commit. Stagers
    /// are instances of the same cluster (over cluster mTLS, its members only)
    /// that tag each file from the rows they wrote.
    ///
    /// # Errors
    ///
    /// [`Error::StagedBatchConflict`] when `spec` is not the table's key (the
    /// table was rebuilt with another key after the batch was staged), and
    /// [`Error::StagedBatchRefused`] for a tagged file without a key to read
    /// it by, or with a value count other than the key's field count.
    fn check_partition_tags(
        &self,
        spec: &[PartitionSpecField],
        files: &[StagedFile],
        rows: u64,
    ) -> Result<()> {
        let table = self.table_name();
        let mut tagged = files
            .iter()
            .filter_map(|file| Some((file, file.partition_values.as_ref()?)));
        if spec.is_empty() {
            if let Some((file, _)) = tagged.next() {
                return StagedBatchRefusedSnafu {
                    table,
                    rows,
                    reason: format!(
                        "its file '{}' is tagged with a partition key, and the batch names none",
                        file.name
                    ),
                }
                .fail();
            }
            return Ok(());
        }
        let matches = self
            .partition_key()
            .is_some_and(|key| key.matches_spec(spec));
        ensure!(
            matches,
            StagedBatchConflictSnafu {
                table,
                rows,
                reason: "its files are tagged under a partition key other than the dataset's",
            }
        );
        if let Some((file, values)) = tagged.find(|(_, values)| values.len() != spec.len()) {
            return StagedBatchRefusedSnafu {
                table,
                rows,
                reason: format!(
                    "its file '{}' is tagged with {} partition value(s), not one per key field ({})",
                    file.name,
                    values.len(),
                    spec.len()
                ),
            }
            .fail();
        }
        Ok(())
    }

    /// `id`'s number, once `id` names a slice and a number this dataset can
    /// record as its position.
    fn staged_batch_number(&self, id: &StagedBatchId, rows: u64) -> Result<u64> {
        let refused = |reason: String| {
            StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows,
                reason,
            }
            .build()
        };
        if id.slice.is_empty() {
            return Err(refused("it names no slice".to_string()));
        }
        if id.number == 0 || i64::try_from(id.number).is_err() {
            return Err(refused(format!(
                "its batch number {} is not between 1 and {}",
                id.number,
                i64::MAX
            )));
        }
        Ok(id.number)
    }

    /// Deletes the files of the staged batch `write_key` that never committed.
    async fn discard_staged_files(&self, write_key: &str) {
        if let Err(error) = self.clear_staging_snapshot_dir(write_key).await {
            tracing::debug!(
                table = self.table_name(),
                %error,
                "Failed to delete the files of a staged batch that did not commit; the orphan sweep reclaims them"
            );
        }
    }

    /// Whether the table takes staged batches
    /// ([`Self::stage_append_files`]): see [`Self::ensure_stages_files`].
    #[must_use]
    pub fn stages_files(&self) -> bool {
        self.ensure_stages_files().is_ok()
    }

    /// Where the dataset's ingest write-ahead log lies, for a table that can
    /// keep one: it takes staged batches, and the dataset's folder is a local
    /// directory, where the log lies beside the data path.
    pub(super) fn ingest_log_place(&self) -> Option<std::path::PathBuf> {
        if !self.stages_files() {
            return None;
        }
        let folder = self.dataset_storage()?.local_dataset_folder()?;
        Some(folder.join(INGEST_LOG_DIR))
    }

    /// The dataset's local ingest log and this table's view of its rows.
    /// The caller decides from a single observation of the write gate
    /// whether it may open the log or only inspect a follower snapshot.
    #[must_use]
    pub fn ingest_log(&self) -> Option<(std::path::PathBuf, Arc<TableHeldRows>)> {
        Some((self.ingest_log_place()?, Arc::clone(self.held_rows()?)))
    }

    /// Record in the dataset's location whether its ingest log may hold writes the dataset has
    /// not committed, durably before this returns. While it may, the head of the dataset's log
    /// lists the feature [`object_store_occ::headlog::INGEST_LOG`], and a build that keeps no
    /// ingest log refuses the location: it does not serve the dataset without those writes. A
    /// stager records `true` before its log takes a write, and `false` once the log holds none.
    /// # Errors
    /// Returns an error when the table's metastore lists no features, on an instance that does
    /// not write the dataset, and when the commit is not accepted.
    pub async fn set_ingest_log_open(&self, open: bool) -> Result<()> {
        self.native_catalog()?
            .set_head_feature(
                &format!("{HEAD_FEATURES_KEY}/{}", self.table_name()),
                object_store_occ::headlog::INGEST_LOG,
                open,
            )
            .await
            .map_err(|source| Error::Catalog { source })
    }

    /// Whether the dataset's location records that its ingest log may hold writes the dataset
    /// has not committed ([`Self::set_ingest_log_open`]).
    /// # Errors
    /// Returns an error when the table's metastore lists no features, and on an instance that
    /// does not write the dataset or whose writer is committing.
    pub async fn ingest_log_open(&self) -> Result<bool> {
        let features = self
            .native_catalog()?
            .head_features(&format!("{HEAD_FEATURES_KEY}/{}", self.table_name()))
            .await
            .map_err(|source| Error::Catalog { source })?;
        Ok(features
            .iter()
            .any(|feature| feature == object_store_occ::headlog::INGEST_LOG))
    }

    /// Refuse a table whose appends cannot be staged on one instance and
    /// committed on another: only a keyless table in the object-native
    /// location names its files from its writers' declarations, and only a
    /// keyless append needs no validation against the table's rows.
    fn ensure_stages_files(&self) -> Result<()> {
        let table = self.table_name();
        ensure!(
            self.data_in_object_native_location(),
            StagedAppendUnsupportedSnafu {
                table,
                reason: "its data is not in the object-native location",
            }
        );
        ensure!(
            self.data_in_store(),
            StagedAppendUnsupportedSnafu {
                table,
                reason: "its data files are not in a store other instances can read",
            }
        );
        ensure!(
            self.metadata().primary_key.is_empty(),
            StagedAppendUnsupportedSnafu {
                table,
                reason: "it has a primary key, so each append is checked against its rows",
            }
        );
        ensure!(
            self.metadata().partition_column.is_none(),
            StagedAppendUnsupportedSnafu {
                table,
                reason: "it has a partition column",
            }
        );
        self.native_catalog()?;
        Ok(())
    }

    /// Hold `files`, declared for the batch `write_key`, as this process's
    /// uncommitted files, once they are plain data files of the table's
    /// directory, carry statistics for the table's schema that account for
    /// `rows`, are exactly the batch's files this process holds when it staged
    /// the batch (`staged_here`), and either carry a stamp recent enough that no
    /// orphan sweep can have removed them ([`Self::check_staged_stamp`]) or,
    /// unstamped, are exactly what the store holds under their names. Returns
    /// the batch's column statistics, rebuilt from its files' and
    /// `ndv_sketches`, and when the store wrote its files, by its stamp when it
    /// has one (`None` for a batch of no files). A batch with a file the store wrote before
    /// `retired_before`, the dataset's retirement mark, is refused
    /// ([`Self::retire_idle_staged_slices`]).
    ///
    /// A refusal deletes nothing. A batch staged elsewhere is held from the
    /// declaration only after every check that needs no read, and a refusal
    /// after that ends the hold, leaving the files as they are.
    #[expect(
        clippy::too_many_arguments,
        reason = "one batch's declaration, its ownership, its arrival sizes and the dataset's mark, passed through from its caller"
    )]
    async fn hold_staged_batch(
        &self,
        write_key: &str,
        files: &[StagedFile],
        rows: u64,
        ndv_sketches: Option<&[u8]>,
        staged_here: bool,
        sizes: Option<&ArrivalSizes>,
        written_not_before_ms: Option<i64>,
        retired_before: i64,
    ) -> Result<(Arc<ColumnStatsAccumulator>, Option<WrittenSpan>)> {
        let table = self.table_name();
        let refused = |reason: String| {
            StagedBatchRefusedSnafu {
                table,
                rows,
                reason,
            }
            .build()
        };
        if let Some(file) = files.iter().find(|file| !is_data_file_name(&file.name)) {
            return Err(refused(format!(
                "its file '{}' is not a data file of the dataset's directory",
                file.name
            )));
        }
        let declared: BTreeMap<&str, u64> = files
            .iter()
            .map(|file| (file.name.as_str(), file.size))
            .collect();
        if declared.len() != files.len() {
            return Err(refused("it declares a file twice".to_string()));
        }
        if (rows == 0) != files.is_empty() {
            return Err(refused(format!(
                "it declares {} file(s) for {rows} row(s)",
                files.len()
            )));
        }
        let mut recorded = Vec::with_capacity(files.len());
        for file in files {
            let Some(statistics) = &file.statistics else {
                return Err(refused(format!(
                    "its file '{}' carries no statistics",
                    file.name
                )));
            };
            recorded.push(statistics);
        }
        let declared_rows = recorded.iter().fold(0_i64, |total, statistics| {
            total.saturating_add(statistics.rows)
        });
        if u64::try_from(declared_rows).ok() != Some(rows) {
            return Err(refused(format!(
                "its files hold {declared_rows} row(s), not the {rows} it declares"
            )));
        }
        let schema = self.table_schema();
        // Statistics recorded for another schema mean the dataset's schema
        // changed after the batch was staged: staged again, its rows may fit.
        if crate::stats::schema_identity(&schema)
            .is_some_and(|identity| recorded.iter().any(|file| file.schema != identity))
        {
            return Err(StagedBatchConflictSnafu {
                table,
                rows,
                reason: "its files' statistics are not for the dataset's current schema",
            }
            .build());
        }
        let Some(stats) =
            ColumnStatsAccumulator::from_recorded_files(&schema, recorded, ndv_sketches)
        else {
            return Err(refused(
                "its files' statistics cannot be read for the dataset's schema".to_string(),
            ));
        };
        // The commit records the batch's files unsketched, as every write
        // that defers its sketches does, and the statistics record that
        // publishes the batch's NDV sketches names them as sketched. A batch
        // that carries no sketches is named only when the dataset sketches no
        // column: otherwise its sender may have failed to serialize them, so
        // its files stay unsketched and the next open sketches them again.
        if ndv_sketches.is_some() || !stats.tracks_ndv() {
            stats.record_sketched_files(files.iter().map(|file| file.name.clone()));
        } else {
            stats.record_counted_unsketched_files(files.iter().map(|file| file.name.clone()));
        }
        let uncommitted = self.uncommitted_files();
        if staged_here {
            // The files its write closed are the batch.
            let held = uncommitted.files(write_key);
            if held.len() != declared.len()
                || held
                    .iter()
                    .any(|(name, size)| declared.get(name.as_str()) != Some(size))
            {
                return Err(refused(
                    "its declared files differ from the files written for it".to_string(),
                ));
            }
            let written = self
                .check_staged_files_written(&declared, sizes, written_not_before_ms, &refused)
                .await?;
            Self::check_written_after_retirement(
                written,
                retired_before,
                "its files are",
                &refused,
            )?;
            return Ok((Arc::new(stats), written));
        }
        // Staged elsewhere. A write of this process that holds the key holds
        // its own files under it: they are not this declaration's to take.
        if uncommitted.final_key_directory(write_key).is_some() {
            return Err(refused(
                "its write key is held by another write of this instance".to_string(),
            ));
        }
        // From now on this process holds its files, in the table's directory,
        // so this process's orphan sweep keeps them while they commit. The
        // hold ends if the check refuses the batch or fails, so a resend of
        // the batch finds the key free.
        let hold = DeclaredHold::begin(uncommitted, write_key, &self.get_current_snapshot_id());
        for file in files {
            uncommitted.note(
                write_key,
                &file.name,
                file.size,
                super::uncommitted_files::WrittenFileRecord {
                    e_tag: file.e_tag.clone(),
                    statistics: file.statistics.clone(),
                    partition_values: file.partition_values.clone(),
                    sketch_pending: true,
                    layout: None,
                },
            );
        }
        let written = self
            .check_staged_files_written(&declared, sizes, written_not_before_ms, &refused)
            .await?;
        Self::check_written_after_retirement(written, retired_before, "its files are", &refused)?;
        hold.keep();
        Ok((Arc::new(stats), written))
    }

    /// When the store wrote a batch's files, for its slice's file time and
    /// the retirement mark, and that they may still be in the store: by its
    /// stamp when it has one ([`Self::check_staged_stamp`]), by reading the
    /// files otherwise ([`Self::check_staged_file_sizes`]). Called once the
    /// batch's files are held, so no orphan sweep of this process removes
    /// them from then on.
    async fn check_staged_files_written(
        &self,
        declared: &BTreeMap<&str, u64>,
        arrival: Option<&ArrivalSizes>,
        written_not_before_ms: Option<i64>,
        refused: &impl Fn(String) -> Error,
    ) -> Result<Option<WrittenSpan>> {
        match written_not_before_ms {
            Some(stamp) => self.check_staged_stamp(declared, stamp, refused).await,
            None => {
                self.check_staged_file_sizes(declared, arrival, refused)
                    .await
            }
        }
    }

    /// A stamped batch's files are trusted as declared: their stager wrote
    /// them, at the sizes it declares, as it declares their statistics. What
    /// is checked is that no orphan sweep can have removed them before they
    /// were held: the stamp is no later than the store wrote them, so a stamp
    /// within [`Self::stamp_max_age`] of the newest time a sweep measured ages
    /// against ([`Self::swept_store_time`]) is of files younger than the
    /// sweep's age floor. An older one is refused, its rows to be staged
    /// again. The stamp is the batch's file time.
    async fn check_staged_stamp(
        &self,
        declared: &BTreeMap<&str, u64>,
        stamp: i64,
        refused: &impl Fn(String) -> Error,
    ) -> Result<Option<WrittenSpan>> {
        let swept = self.swept_store_time().await?;
        let max_age = self.stamp_max_age();
        let max_age_ms = i64::try_from(max_age.as_millis()).unwrap_or(i64::MAX);
        if stamp < swept.saturating_sub(max_age_ms) {
            return Err(refused(format!(
                "it was staged more than {} minutes before the dataset's latest cleanup of files no commit names, so some of its files may have been removed; stage its rows again in a new slice",
                max_age.as_secs() / 60
            )));
        }
        Ok((!declared.is_empty()).then_some(WrittenSpan {
            oldest_ms: stamp,
            newest_ms: stamp,
        }))
    }

    /// How far a stamp may trail the newest swept time: [`STAMP_MAX_AGE`]
    /// under the default orphan age floor, and as far under a shorter
    /// configured floor (zero when the floor is zero), so the margin to the
    /// floor holds whatever floor the sweep uses.
    fn stamp_max_age(&self) -> std::time::Duration {
        self.orphan_age_floor()
            .saturating_sub(super::orphan_sweep::ORPHAN_AGE_FLOOR.saturating_sub(STAMP_MAX_AGE))
    }

    /// The newest log-head time an orphan sweep of this writer measured
    /// object ages against in its current writer generation, read from the
    /// log head now when there is none: a read after this writer took the
    /// dataset over is no earlier than any time a sweep of an earlier writer
    /// measured against. Called after the batch's files are held
    /// ([`StoreTime::swept`]).
    pub(crate) async fn swept_store_time(&self) -> Result<i64> {
        let catalog = self.native_catalog()?;
        let generation = catalog.writer_generation_of(self.table_id()).await;
        let store_time = &self.staged_commits.store_time;
        if let (Some(generation), Some((ms, at))) = (generation, *store_time.swept.lock())
            && at == generation
        {
            return Ok(ms);
        }
        let ms = catalog
            .head_store_time(self.table_id())
            .await
            .map_err(|source| Error::Catalog { source })?
            .timestamp_millis();
        if let Some(generation) = generation {
            self.note_swept_store_time(ms, generation);
        }
        Ok(ms)
    }

    /// Record `ms`, a log-head time an orphan sweep of this writer measures
    /// object ages against (or this writer read for its age check), at writer
    /// `generation`. A sweep records it before it looks at which files are
    /// held ([`StoreTime::swept`]).
    pub(super) fn note_swept_store_time(&self, ms: i64, generation: u64) {
        let mut swept = self.staged_commits.store_time.swept.lock();
        *swept = Some(match *swept {
            Some((known, at)) if at == generation => (known.max(ms), generation),
            _ => (ms, generation),
        });
    }

    /// The store times this process holds before a batch's files are
    /// written ([`StoreTime`]): the newest file time a stager read, and the
    /// writer's latest sweep time.
    fn store_time_known(&self) -> KnownStoreTime {
        let store_time = &self.staged_commits.store_time;
        KnownStoreTime {
            read: *store_time.read.lock(),
            swept: store_time.swept.lock().map(|(ms, _)| ms),
            began: store_time.now(),
        }
    }

    /// Keep the store's time on the dataset's log head as a time to stamp
    /// the batches staged next with ([`StoreTime::read`]), after a round of
    /// this table whose record, begun at `began` (by [`StoreTime::now`]),
    /// committed. The head read here was written by the commit that carried
    /// that record, which may be another task's, or by a later one, so its
    /// time is the store's from `began` or later: a stamp taken from it
    /// trails the store's present by no more than the time since `began`, as
    /// one taken from a file's time trails it by no more than the time since
    /// the file's batch began. It was read before any batch it stamps is
    /// staged, so it is no later than the store's present then.
    ///
    /// Reads the head only when the time kept is at least half
    /// [`STAMP_REFRESH`] old by then, so a table that commits many times a
    /// second sends one read every few seconds. A read that fails keeps
    /// nothing: the next commit reads again, and until then a small batch is
    /// staged as data files once the time kept goes stale.
    async fn keep_store_time_of_commit(&self, began: Instant) {
        let kept = *self.staged_commits.store_time.read.lock();
        if kept.is_some_and(|(_, at)| began.saturating_duration_since(at) < STAMP_REFRESH / 2) {
            return;
        }
        let Ok(catalog) = self.native_catalog() else {
            return;
        };
        match catalog.head_store_time(self.table_id()).await {
            Ok(time) => {
                let mut read = self.staged_commits.store_time.read.lock();
                if read.is_none_or(|(_, at)| at <= began) {
                    *read = Some((time.timestamp_millis(), began));
                }
            }
            Err(error) => {
                tracing::debug!(
                    table = self.table_name(),
                    %error,
                    "Failed to read the store's time on the dataset's log head after a commit; the next commit reads it again"
                );
            }
        }
    }

    /// The stamp of a batch of `files`, written after `known` was taken
    /// ([`StagedBatch::written_not_before_ms`]). With no file time read
    /// within [`STAMP_REFRESH`], the store's times on the batch's own files
    /// are read: the oldest stamps it, the newest stamps the batches staged
    /// next. Every time used was the store's before the files were written,
    /// or is one of theirs, so none is later than the oldest. `None` when
    /// the files' times cannot be read: the batch's publisher reads them.
    async fn stamp_staged_files(&self, known: KnownStoreTime, files: &[StagedFile]) -> Option<i64> {
        if let Some(fresh) = known.fresh(self.staged_commits.store_time.now()) {
            return Some(fresh.max(known.swept.unwrap_or(fresh)));
        }
        let names = files.iter().map(|file| file.name.clone()).collect();
        let mut oldest: Option<i64> = None;
        let mut newest: Option<i64> = None;
        for (name, read) in self.staged_file_sizes(names).await {
            match read {
                Ok(Some(file)) => {
                    oldest = Some(oldest.map_or(file.written_ms, |ms| ms.min(file.written_ms)));
                    newest = Some(newest.map_or(file.written_ms, |ms| ms.max(file.written_ms)));
                }
                Ok(None) => {
                    tracing::debug!(
                        table = self.table_name(),
                        file = name,
                        "A staged file was not found when its write time was read; its batch's publisher reads its files instead"
                    );
                    return None;
                }
                Err(error) => {
                    tracing::debug!(
                        table = self.table_name(),
                        file = name,
                        %error,
                        "Failed to read when the store wrote a staged file; its batch's publisher reads its files instead"
                    );
                    return None;
                }
            }
        }
        if let Some(newest) = newest {
            // Kept from the batch that began writing last: a cached time is
            // dated from when its batch began, which bounds how far a stamp
            // taken from it trails the store, so the entry with the latest
            // beginning bounds it best, whatever the times read. It also
            // replaces a later time read for a batch that began earlier, as a
            // store clock that stepped back gives.
            let mut read = self.staged_commits.store_time.read.lock();
            if read.is_none_or(|(_, at)| at <= known.began) {
                *read = Some((newest, known.began));
            }
        }
        oldest.map(|oldest| oldest.max(known.swept.unwrap_or(oldest)))
    }

    /// Read the sizes of `files`, a batch's declaration, as the store holds
    /// them now, concurrently, before the batch queues for the write lock
    /// ([`ArrivalSizes`]). `None` when there is nothing to read early: a table
    /// whose data is not in a store (its files are read under the lock, as
    /// a local removal is not counted), no files, or a file the round refuses
    /// by its name alone, before any read.
    async fn read_arrival_sizes(&self, files: &[StagedFile]) -> Option<ArrivalSizes> {
        if !self.data_in_store()
            || files.is_empty()
            || files.iter().any(|file| !is_data_file_name(&file.name))
        {
            return None;
        }
        let started = Instant::now();
        // Taken before any read is sent: a removal sent or ended after this
        // moves it, and the round then reads again.
        let generation = self.dataset_storage()?.removal_generation();
        let mut names: Vec<String> = files.iter().map(|file| file.name.clone()).collect();
        names.sort_unstable();
        names.dedup();
        let sizes = self
            .staged_file_sizes(names)
            .await
            .into_iter()
            .filter_map(|(name, size)| Some((name, size.ok()?)))
            .collect();
        record_cayenne_write_phase(self.table_name(), "staged_batch_arrival_sizes", started);
        Some(ArrivalSizes { generation, sizes })
    }

    /// Refuse, through `refused`, unless the store holds every file of
    /// `declared` (name to size) at its declared size: as read when the batch
    /// arrived (`arrival`), when no removal could have changed that since
    /// ([`ArrivalSizes`]), and read now otherwise, concurrently. A file is
    /// judged in name order either way, so a batch is answered as when its
    /// sizes were read one by one under the lock.
    async fn check_staged_file_sizes(
        &self,
        declared: &BTreeMap<&str, u64>,
        arrival: Option<&ArrivalSizes>,
        refused: &impl Fn(String) -> Error,
    ) -> Result<Option<WrittenSpan>> {
        let started = Instant::now();
        let checked = self
            .check_staged_file_sizes_inner(declared, arrival, refused)
            .await;
        record_cayenne_write_phase(self.table_name(), "staged_batch_check_sizes", started);
        checked
    }

    /// [`Self::check_staged_file_sizes`], untimed.
    async fn check_staged_file_sizes_inner(
        &self,
        declared: &BTreeMap<&str, u64>,
        arrival: Option<&ArrivalSizes>,
        refused: &impl Fn(String) -> Error,
    ) -> Result<Option<WrittenSpan>> {
        // Read now, after the batch's hold began: from then on no sweep of
        // this process retires its files, and a removal since the arrival
        // read moved the generation.
        let generation = self
            .dataset_storage()
            .map(|storage| storage.removal_generation());
        let arrival = arrival.filter(|arrival| Some(arrival.generation) == generation);
        let known = |name: &str| arrival.and_then(|arrival| arrival.sizes.get(name).copied());
        let unknown: Vec<String> = declared
            .keys()
            .filter(|name| known(name).is_none())
            .map(|name| (*name).to_string())
            .collect();
        let mut read: BTreeMap<String, Result<Option<StoredFile>>> =
            self.staged_file_sizes(unknown).await.into_iter().collect();
        let mut span: Option<WrittenSpan> = None;
        for (name, size) in declared {
            let stored = match known(name) {
                Some(stored) => stored,
                None => match read.remove(*name) {
                    Some(stored) => stored?,
                    None => self.staged_file_size(name).await?,
                },
            };
            match stored {
                Some(stored) if stored.size == *size => {
                    span = Some(span.map_or(
                        WrittenSpan {
                            oldest_ms: stored.written_ms,
                            newest_ms: stored.written_ms,
                        },
                        |span| WrittenSpan {
                            oldest_ms: span.oldest_ms.min(stored.written_ms),
                            newest_ms: span.newest_ms.max(stored.written_ms),
                        },
                    ));
                }
                Some(stored) => {
                    return Err(refused(format!(
                        "its file '{name}' is {} bytes in storage, not the {size} declared",
                        stored.size
                    )));
                }
                None => {
                    return Err(refused(format!("its file '{name}' is not in storage")));
                }
            }
        }
        Ok(span)
    }

    /// The size of each data file of `names` in storage, as
    /// [`Self::staged_file_size`] reads it, [`SIZE_READS_IN_FLIGHT`] at a
    /// time, in the order of `names`.
    async fn staged_file_sizes(
        &self,
        names: Vec<String>,
    ) -> Vec<(String, Result<Option<StoredFile>>)> {
        futures::stream::iter(names)
            .map(|name| self.named_staged_file_size(name))
            .buffered(SIZE_READS_IN_FLIGHT)
            .collect()
            .await
    }

    /// [`Self::staged_file_size`] of `name`, with `name`.
    async fn named_staged_file_size(&self, name: String) -> (String, Result<Option<StoredFile>>) {
        let size = self.staged_file_size(&name).await;
        (name, size)
    }

    /// The size of the data file `name` in storage and when the store wrote
    /// it, or `None` when there is no such file. Only a table whose data is
    /// in a store stages files ([`Self::ensure_stages_files`]).
    async fn staged_file_size(&self, name: &str) -> Result<Option<StoredFile>> {
        let directory = self.get_current_snapshot_id();
        let Some(prefix) = self.data_files_prefix(&directory)? else {
            return StagedAppendUnsupportedSnafu {
                table: self.table_name(),
                reason: "its data files are not in a store other instances can read",
            }
            .fail();
        };
        let config = self.require_object_store()?;
        match config.store.head(&crate::object_child(&prefix, name)).await {
            Ok(meta) => Ok(Some(StoredFile {
                size: meta.size,
                written_ms: meta.last_modified.timestamp_millis(),
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(source) => Err(Error::ObjectStore {
                operation: "read the size of a staged data file",
                table: self.table_name().to_string(),
                source,
            }),
        }
    }
}

/// A full-text run's object name: the hex BLAKE3 hash of its bytes, then `.fts`.
fn is_text_run_name(name: &str) -> bool {
    name.strip_suffix(".fts")
        .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

/// Whether `name` is a plain data file directly in the table's directory, as
/// a staged write closes it: one path segment, not hidden or reserved (`.` or
/// `_` first), a `.vortex` file. Nothing else may be named by a staged batch:
/// a staging log, another directory's object, or a path outside the table.
fn is_data_file_name(name: &str) -> bool {
    matches!(
        super::orphan_sweep::placement(name),
        super::orphan_sweep::Placement::Flat { .. }
    ) && std::path::Path::new(name)
        .extension()
        .is_some_and(|extension| extension == "vortex")
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::{
        Error, PartitionValuesRecord, RecordKind, STAGED_BATCH_FORMAT,
        STAGED_BATCH_FORMAT_CHECKPOINT, STAGED_BATCH_FORMAT_LEGACY_CHECKPOINT, StagedBatch,
        StagedBatchId, StagedBatchRecord, StagedCheckpoint, StagedCheckpointRecord, StagedFile,
        StagedFileRecord, StagedTextRun, StagedTextRunFile, is_text_run_name, split_by_record_kind,
    };

    type Batch = (&'static str, u64, Option<RecordKind>);

    fn split(batches: Vec<Batch>) -> Vec<Vec<Batch>> {
        split_by_record_kind(batches, |batch| batch.0, |batch| batch.2)
    }

    /// A slice that alternates between files and rows takes a record for each
    /// run, and another slice's batches join the first run of their kind that
    /// their own slice's order allows.
    #[test]
    fn a_round_splits_into_runs_of_one_kind_in_each_slices_order() {
        const F: Option<RecordKind> = Some(RecordKind::Files);
        const R: Option<RecordKind> = Some(RecordKind::Rows);
        assert_eq!(
            split(vec![
                ("a", 1, F),
                ("a", 2, R),
                ("a", 3, None),
                ("a", 4, F),
                ("b", 1, R),
                ("b", 2, R),
                ("c", 1, None),
                ("c", 2, F),
            ]),
            vec![
                vec![("a", 1, F), ("c", 1, None), ("c", 2, F)],
                vec![("a", 2, R), ("a", 3, None), ("b", 1, R), ("b", 2, R)],
                vec![("a", 4, F)],
            ]
        );
        assert_eq!(
            split(vec![("a", 1, R), ("a", 2, R), ("b", 1, None), ("b", 2, R)]),
            vec![vec![("a", 1, R), ("a", 2, R), ("b", 1, None), ("b", 2, R)]],
            "a round of one kind is one run"
        );
        assert_eq!(
            split(vec![("a", 1, None), ("b", 1, None)]),
            vec![vec![("a", 1, None), ("b", 1, None)]],
            "a round of batches with no rows is one run"
        );
        assert_eq!(split(Vec::new()), Vec::<Vec<Batch>>::new());
    }

    /// Every round of up to six batches over two slices: the runs hold each
    /// batch once, no run is empty or holds both kinds, and a slice's batches
    /// keep their order from run to run.
    #[test]
    fn every_split_keeps_each_batch_once_one_kind_a_run_and_each_slices_order() {
        const KINDS: [Option<RecordKind>; 3] =
            [None, Some(RecordKind::Files), Some(RecordKind::Rows)];
        const SLICES: [&str; 2] = ["a", "b"];
        let mut rounds = 0_u32;
        for len in 0..=6_u32 {
            for code in 0..6_u32.pow(len) {
                let mut numbers = [0_u64; 2];
                let round: Vec<Batch> = (0..len)
                    .map(|at| {
                        let digit = (code / 6_u32.pow(at)) % 6;
                        let slice = usize::try_from(digit % 2).expect("0 or 1");
                        numbers[slice] += 1;
                        (
                            SLICES[slice],
                            numbers[slice],
                            KINDS[usize::try_from(digit / 2).expect("0 to 2")],
                        )
                    })
                    .collect();
                let runs = split(round.clone());
                for run in &runs {
                    let mut kinds = run.iter().filter_map(|batch| batch.2);
                    let first = kinds.next();
                    assert!(
                        !run.is_empty() && kinds.all(|kind| Some(kind) == first),
                        "{round:?} gave the run {run:?}"
                    );
                }
                let recorded: Vec<Batch> = runs.into_iter().flatten().collect();
                for slice in SLICES {
                    let of_slice = |batches: &[Batch]| -> Vec<Batch> {
                        batches
                            .iter()
                            .filter(|batch| batch.0 == slice)
                            .copied()
                            .collect()
                    };
                    assert_eq!(
                        of_slice(&recorded),
                        of_slice(&round),
                        "slice {slice} of {round:?} was recorded as {recorded:?}"
                    );
                }
                assert_eq!(recorded.len(), round.len(), "{round:?} gave {recorded:?}");
                rounds += 1;
            }
        }
        assert_eq!(rounds, 55_987, "every round of up to six batches was split");
    }

    #[test]
    fn an_earlier_staged_file_has_no_expected_etag() {
        #[derive(Clone, PartialEq, Message)]
        struct EarlierFile {
            #[prost(string, tag = "1")]
            name: String,
            #[prost(uint64, tag = "2")]
            size: u64,
            #[prost(message, optional, tag = "4")]
            partition_values: Option<PartitionValuesRecord>,
        }
        let earlier = EarlierFile {
            name: "a.vortex".into(),
            size: 42,
            partition_values: Some(PartitionValuesRecord {
                values: vec!["abc".into()],
            }),
        };
        let mut file = StagedFileRecord::decode(earlier.encode_to_vec().as_slice())
            .expect("earlier staged file");
        assert_eq!(file.e_tag, None);
        file.e_tag = Some("v1".into());
        let bytes = file.encode_to_vec();
        assert!(
            bytes.ends_with(&[0x2a, 2, b'v', b'1']),
            "optional string tag 5"
        );
        assert_eq!(
            EarlierFile::decode(bytes.as_slice()).expect("older reader"),
            earlier
        );
    }

    #[test]
    fn key_value_list_survives_staging_a_merge_output() {
        let file = StagedFile {
            name: "merged.vortex".into(),
            size: 42,
            e_tag: None,
            partition_values: None,
            statistics: Some(crate::metadata::RecordedFileStatistics {
                rows: 2,
                blob: bytes::Bytes::from_static(b"stats"),
                schema: 3,
                dictionary_columns: None,
                key_value_list: Some(cayenne_metastore_actions::proto::KeyValueList {
                    column: "ScopeName".into(),
                    hashes: vec![0, u64::MAX],
                }),
            }),
        };
        let bytes = StagedFileRecord::from(file.clone()).encode_to_vec();
        let decoded = StagedFileRecord::decode(bytes.as_slice()).expect("decode merged file");
        assert_eq!(StagedFile::from(decoded), file);
    }

    #[test]
    fn staged_batch_versions_preserve_text_runs_and_checkpoints() {
        #[derive(Clone, PartialEq, Message)]
        struct FormatOneTextRuns {
            #[prost(uint32, tag = "1")]
            format: u32,
            #[prost(message, repeated, tag = "12")]
            text_runs: Vec<super::StagedTextRunRecord>,
        }

        #[derive(Clone, PartialEq, Message)]
        struct FormatTwoCheckpoint {
            #[prost(uint32, tag = "1")]
            format: u32,
            #[prost(string, tag = "3")]
            write_key: String,
            #[prost(uint64, tag = "5")]
            rows: u64,
            #[prost(string, tag = "7")]
            slice: String,
            #[prost(uint64, tag = "8")]
            number: u64,
            #[prost(message, optional, tag = "12")]
            checkpoint: Option<StagedCheckpointRecord>,
        }

        let runs = vec![StagedTextRun {
            index_key: "fts-v1-key".into(),
            run_name: format!("{}.fts", "ab".repeat(32)),
            row_count: 3,
            size_bytes: 120,
            files: vec![StagedTextRunFile {
                name: "a.vortex".into(),
                rows: 3,
            }],
        }];
        let batch = StagedBatch {
            id: StagedBatchId {
                slice: "s".into(),
                number: 1,
            },
            write_key: "w".into(),
            files: vec![StagedFile {
                e_tag: None,
                name: "a.vortex".into(),
                size: 42,
                statistics: None,
                partition_values: None,
            }],
            rows: 3,
            ndv_sketches: None,
            partition_spec: Vec::new(),
            written_not_before_ms: Some(1),
            inline: None,
            checkpoint: None,
            text_runs: runs.clone(),
            hold: None,
        };
        let files = batch.files.clone();
        let bytes = batch.encode();
        let mut record = StagedBatchRecord::decode(bytes.as_slice()).expect("read format 1");
        assert_eq!(record.format, STAGED_BATCH_FORMAT);
        assert_eq!(record.text_runs_or_legacy_checkpoint.len(), 1);
        assert_eq!(record.checkpoint, None);
        let trunk = FormatOneTextRuns::decode(bytes.as_slice()).expect("read format 1 fields");
        assert_eq!(trunk.format, STAGED_BATCH_FORMAT);
        assert_eq!(trunk.text_runs.len(), 1);
        assert_eq!(trunk.text_runs[0].index_key, "fts-v1-key");
        assert_eq!(
            record.text_runs_or_legacy_checkpoint[0],
            trunk.text_runs[0].encode_to_vec()
        );
        let mut decoded = StagedBatch::decode(&bytes).expect("decode format 1");
        assert_eq!(decoded.text_runs, runs);
        assert_eq!(decoded.files, files);

        let checkpoint = StagedCheckpoint {
            name: "ingest-wal".to_owned(),
            after: 0,
            position: 3,
        };
        let legacy_bytes = FormatTwoCheckpoint {
            format: STAGED_BATCH_FORMAT_LEGACY_CHECKPOINT,
            write_key: "w".to_owned(),
            rows: 3,
            slice: "s".to_owned(),
            number: 1,
            checkpoint: Some(StagedCheckpointRecord {
                name: checkpoint.name.clone(),
                after: checkpoint.after,
                position: checkpoint.position,
            }),
        }
        .encode_to_vec();
        let legacy = StagedBatch::decode(&legacy_bytes).expect("decode format 2");
        assert_eq!(legacy.checkpoint, Some(checkpoint.clone()));
        assert_eq!(legacy.text_runs, Vec::<StagedTextRun>::new());
        assert_eq!(legacy.write_key, "w");
        assert_eq!(legacy.rows, 3);
        assert_eq!(legacy.id.slice, "s");
        assert_eq!(legacy.id.number, 1);

        decoded.checkpoint = Some(checkpoint.clone());
        let combined = decoded.encode();
        let combined_record =
            StagedBatchRecord::decode(combined.as_slice()).expect("read format 3");
        assert_eq!(combined_record.format, STAGED_BATCH_FORMAT_CHECKPOINT);
        assert_eq!(combined_record.text_runs_or_legacy_checkpoint.len(), 1);
        assert_eq!(
            combined_record.checkpoint,
            Some(StagedCheckpointRecord {
                name: checkpoint.name.clone(),
                after: checkpoint.after,
                position: checkpoint.position,
            })
        );
        let combined = StagedBatch::decode(&combined).expect("decode format 3");
        assert_eq!(combined.checkpoint, Some(checkpoint));
        assert_eq!(combined.text_runs, runs);
        assert_eq!(combined.files, files);

        let mut malformed = combined_record;
        malformed.format = STAGED_BATCH_FORMAT;
        assert!(matches!(
            StagedBatch::decode(&malformed.encode_to_vec()),
            Err(Error::StagedBatchUndecodable { .. })
        ));
        malformed.format = STAGED_BATCH_FORMAT_CHECKPOINT;
        malformed.checkpoint = None;
        assert!(matches!(
            StagedBatch::decode(&malformed.encode_to_vec()),
            Err(Error::StagedBatchUndecodable { .. })
        ));
        malformed.format = STAGED_BATCH_FORMAT_LEGACY_CHECKPOINT;
        malformed.checkpoint = Some(StagedCheckpointRecord {
            name: "ingest-wal".to_owned(),
            after: 0,
            position: 3,
        });
        assert!(matches!(
            StagedBatch::decode(&malformed.encode_to_vec()),
            Err(Error::StagedBatchUndecodable { .. })
        ));
        malformed.checkpoint = None;
        malformed.text_runs_or_legacy_checkpoint.push(Vec::new());
        assert!(matches!(
            StagedBatch::decode(&malformed.encode_to_vec()),
            Err(Error::StagedBatchUndecodable { .. })
        ));

        record.format = STAGED_BATCH_FORMAT_LEGACY_CHECKPOINT;
        record.text_runs_or_legacy_checkpoint.clear();
        assert!(matches!(
            StagedBatch::decode(&record.encode_to_vec()),
            Err(Error::StagedBatchUndecodable { .. })
        ));
        record.format = 4;
        assert!(matches!(
            StagedBatch::decode(&record.encode_to_vec()),
            Err(Error::StagedBatchUndecodable { .. })
        ));
    }

    #[test]
    fn a_run_name_is_a_content_hash() {
        let hash = "ab".repeat(32);
        assert!(is_text_run_name(&format!("{hash}.fts")));
        for name in [
            "a.fts".to_string(),
            "../x.fts".to_string(),
            format!("{hash}.vortex"),
            format!("{hash}/.fts"),
            format!("{}.fts", "zz".repeat(32)),
        ] {
            assert!(!is_text_run_name(&name), "{name}");
        }
    }
}
