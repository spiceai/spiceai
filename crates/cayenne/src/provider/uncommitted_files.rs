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

//! The files a writer of a table in the object-native location has put in a
//! snapshot directory and no commit names yet.
//!
//! Such a table's live file set is its committed manifest, never a listing of
//! its directories. A writer that builds a snapshot (a compaction output, an
//! overwrite, a protected snapshot, a staged append) therefore names that
//! snapshot's files from what it wrote itself: every file the Vortex sink closes
//! ([`UncommittedFilesObserver`]) and every committed file it copies in is
//! recorded here, under the snapshot it went to, until the writer records them
//! in the manifest or discards the snapshot.
//!
//! An append on an object store writes each file once, at its final key in
//! the snapshot directory it commits to, which other writers may be adding to
//! as well ([`UncommittedFiles::begin_final_key_write`]). Its files are held
//! under the write's own key, not under that snapshot, so another writer that
//! records the snapshot's files from this record never commits them: only the
//! append's own commit names them. An append whose files are where every
//! snapshot's files are may commit into whichever snapshot is current when it
//! publishes ([`FinalKeyTarget::FollowsCurrent`]) rather than the one it began
//! in.
//!
//! Deletion vectors a write puts in the dataset's store are held by name
//! ([`UncommittedFiles::hold_deletion_files`]) from before their upload until
//! their writer cleans them up after a failure, a commit that drops them
//! releases them, or the orphan sweep finds a commit naming them.
//!
//! Each data file the sink closes is held with the footer statistics its writer
//! computed from the footer it wrote, so the commit that names the file records
//! them with it and no scan reads the footer or writes them.
//!
//! The same record is the writer's intent for the orphan sweep: a file listed
//! under the table's prefix that no retained snapshot names is reclaimed only
//! once it is older than the age floor *and* no write of this process still
//! holds it here, so a write whose upload or commit is still in flight is never
//! reclaimed under it. Another process that took the dataset over cannot commit
//! these files: its takeover raised the dataset log's lease, which fences every
//! commit of this one.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::RecordBatch;
use datafusion::scalar::ScalarValue;
use parking_lot::Mutex;
use vortex::file::Footer;
use vortex::session::VortexSession;
use vortex_datafusion::VortexWriteObserver;

use super::table::LiveSchema;
use crate::metadata::RecordedFileStatistics;

/// Files written into snapshot directories and not yet named by a commit, by
/// snapshot id, then file name.
#[derive(Debug, Default)]
pub(crate) struct UncommittedFiles {
    by_snapshot: Mutex<HashMap<String, BTreeMap<String, HeldFile>>>,
    /// Appends writing at their final keys, by the write's own key.
    final_key_writes: Mutex<HashMap<String, FinalKeyWrite>>,
    /// Names of deletion-vector files written and not known to be committed.
    deletion_files: Mutex<HashSet<String>>,
}

/// The snapshot an append writing at its final keys commits into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FinalKeyTarget {
    /// The snapshot whose directory it writes into, and no other: a pass that
    /// replaces that snapshot while the write is open leaves the write's files
    /// outside the table, so it must wait for the write
    /// ([`UncommittedFiles::has_pinned_final_key_write_into`]).
    Pinned,
    /// Whichever snapshot is current when it publishes. Only an append whose
    /// files are where every snapshot's files are, and whose rows depend on no
    /// other row of the table, is begun so: a pass that replaces the snapshot it
    /// began in need not wait for it.
    FollowsCurrent,
}

/// One append writing its files at their final keys in `directory`.
#[derive(Debug)]
struct FinalKeyWrite {
    /// The snapshot directory the files are written into: the snapshot that was
    /// current when the write began.
    directory: String,
    /// The snapshot it commits into.
    target: FinalKeyTarget,
    files: BTreeMap<String, HeldFile>,
    /// The commit naming the files was accepted: discarding the write must
    /// not delete them.
    committed: bool,
}

/// One held data file.
#[derive(Debug)]
struct HeldFile {
    size: u64,
    record: WrittenFileRecord,
}

/// What the writer of a data file learned about it while writing it, for the
/// commit that names the file to record.
#[derive(Debug, Clone, Default)]
pub(crate) struct WrittenFileRecord {
    /// The footer statistics its writer computed.
    pub(crate) statistics: Option<RecordedFileStatistics>,
    /// The encoded partition key every row of the file has, when the write split
    /// its rows by the table's partition spec; `None` when the file may hold
    /// rows of any key.
    pub(crate) partition_values: Option<Vec<String>>,
}

/// What discarding a write at final keys leaves to delete.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DiscardedFinalKeyWrite {
    /// No such write is in flight.
    Unknown,
    /// Its commit was accepted: its files are the table's.
    Committed,
    /// It never committed: these files of `directory` are its own.
    Uncommitted {
        directory: String,
        files: Vec<String>,
    },
}

/// Ends a write at final keys whose owner stops without committing or
/// discarding it, above all an append whose future is dropped mid-upload.
///
/// A begun write pinned to the snapshot it writes into blocks every compaction
/// of that snapshot ([`UncommittedFiles::has_pinned_final_key_write_into`])
/// until it ends, so one that never ends would stop that snapshot's compaction
/// for the life of the process.
/// Dropped armed, the guard discards the write and deletes nothing: the write may
/// have committed, and a file no commit names is the orphan sweep's to reclaim.
/// A write that already ended is unknown to the registry by then, so dropping
/// the guard after it changes nothing. [`Self::disarm`] hands the write to an
/// owner that ends it on every path, such as a prepared staged append.
#[derive(Debug)]
pub(crate) struct FinalKeyWriteGuard {
    files: Arc<UncommittedFiles>,
    write_key: String,
    armed: bool,
}

impl FinalKeyWriteGuard {
    /// Begins the write `write_key` into `directory`, committing into `target`,
    /// in `files` ([`UncommittedFiles::begin_final_key_write`]) and guards it.
    pub(crate) fn begin(
        files: Arc<UncommittedFiles>,
        write_key: &str,
        directory: &str,
        target: FinalKeyTarget,
    ) -> Self {
        files.begin_final_key_write(write_key, directory, target);
        Self {
            files,
            write_key: write_key.to_string(),
            armed: true,
        }
    }

    /// Hands the write to an owner that ends it on every path.
    pub(crate) fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for FinalKeyWriteGuard {
    fn drop(&mut self) {
        if self.armed {
            // Nothing is deleted, whatever the write's state (see the type's doc).
            let _ended = self.files.discard_final_key_write(&self.write_key);
        }
    }
}

impl UncommittedFiles {
    /// Records `name` (`size` bytes, with what its writer learned about it) as
    /// written into `snapshot_id`, or into the write at final keys whose key
    /// `snapshot_id` is.
    pub(crate) fn note(&self, snapshot_id: &str, name: &str, size: u64, record: WrittenFileRecord) {
        let held = HeldFile { size, record };
        if let Some(write) = self.final_key_writes.lock().get_mut(snapshot_id) {
            write.files.insert(name.to_string(), held);
            return;
        }
        self.by_snapshot
            .lock()
            .entry(snapshot_id.to_string())
            .or_default()
            .insert(name.to_string(), held);
    }

    /// What the writer of `name`, a data file still held, learned about it. A
    /// data file's name is unique to the write that made it.
    pub(crate) fn written_record(&self, name: &str) -> Option<WrittenFileRecord> {
        let found = self
            .by_snapshot
            .lock()
            .values()
            .find_map(|files| files.get(name).map(|held| held.record.clone()));
        found.or_else(|| {
            self.final_key_writes
                .lock()
                .values()
                .find_map(|write| write.files.get(name).map(|held| held.record.clone()))
        })
    }

    /// The files written into `snapshot_id`, or by the write at final keys whose
    /// key it is, as `(name, size)` sorted by name. A snapshot's files never
    /// include those of a write at final keys into its directory.
    pub(crate) fn files(&self, snapshot_id: &str) -> Vec<(String, u64)> {
        if let Some(write) = self.final_key_writes.lock().get(snapshot_id) {
            return write
                .files
                .iter()
                .map(|(name, held)| (name.clone(), held.size))
                .collect();
        }
        self.by_snapshot
            .lock()
            .get(snapshot_id)
            .map(|files| {
                files
                    .iter()
                    .map(|(name, held)| (name.clone(), held.size))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Whether this process is still building `snapshot_id`, or writing files
    /// into its directory at their final keys.
    pub(crate) fn holds_snapshot(&self, snapshot_id: &str) -> bool {
        if self.by_snapshot.lock().contains_key(snapshot_id) {
            return true;
        }
        self.final_key_writes
            .lock()
            .iter()
            .any(|(key, write)| key == snapshot_id || write.directory == snapshot_id)
    }

    /// Starts the write `write_key`, which puts its files at their final keys in
    /// `directory`'s directory and commits into `target`: from now on the files
    /// it closes are held under `write_key` (see [`Self::note`]) until it
    /// commits or is discarded.
    pub(crate) fn begin_final_key_write(
        &self,
        write_key: &str,
        directory: &str,
        target: FinalKeyTarget,
    ) {
        self.final_key_writes.lock().insert(
            write_key.to_string(),
            FinalKeyWrite {
                directory: directory.to_string(),
                target,
                files: BTreeMap::new(),
                committed: false,
            },
        );
    }

    /// Whether a write that puts its files at their final keys in `directory`'s
    /// directory, and commits into that snapshot and no other
    /// ([`FinalKeyTarget::Pinned`]), has begun and not yet ended. A pass that
    /// replaces the snapshot while one is open leaves the write's files outside
    /// the table and its commit refused. A write that follows the current
    /// snapshot ([`FinalKeyTarget::FollowsCurrent`]) is not counted: it commits
    /// into the pass's snapshot.
    pub(crate) fn has_pinned_final_key_write_into(&self, directory: &str) -> bool {
        self.final_key_writes
            .lock()
            .values()
            .any(|write| write.target == FinalKeyTarget::Pinned && write.directory == directory)
    }

    /// Whether the write `write_key` writes at final keys and commits into
    /// whichever snapshot is current when it publishes
    /// ([`FinalKeyTarget::FollowsCurrent`]). False for any other write, and once
    /// the write ends.
    pub(crate) fn final_key_write_follows_current(&self, write_key: &str) -> bool {
        self.final_key_writes
            .lock()
            .get(write_key)
            .is_some_and(|write| write.target == FinalKeyTarget::FollowsCurrent)
    }

    /// The snapshot directory the write `write_key` puts its files in, when it
    /// writes at final keys.
    pub(crate) fn final_key_directory(&self, write_key: &str) -> Option<String> {
        self.final_key_writes
            .lock()
            .get(write_key)
            .map(|write| write.directory.clone())
    }

    /// The commit naming the files of the write `write_key` was accepted.
    pub(crate) fn mark_final_key_write_committed(&self, write_key: &str) {
        if let Some(write) = self.final_key_writes.lock().get_mut(write_key) {
            write.committed = true;
        }
    }

    /// Ends the write `write_key`, returning what is left to delete: its files
    /// when it never committed, nothing when its commit was accepted. A write
    /// whose commit failed must end with [`Self::end_final_key_write`] instead,
    /// since its commit may have landed.
    pub(crate) fn discard_final_key_write(&self, write_key: &str) -> DiscardedFinalKeyWrite {
        match self.final_key_writes.lock().remove(write_key) {
            None => DiscardedFinalKeyWrite::Unknown,
            Some(write) if write.committed => DiscardedFinalKeyWrite::Committed,
            Some(write) => DiscardedFinalKeyWrite::Uncommitted {
                directory: write.directory,
                files: write.files.into_keys().collect(),
            },
        }
    }

    /// Stops holding the files of the write `write_key` without deleting any:
    /// they are committed, or their commit's outcome is decided by the table's
    /// state from here on (the orphan sweep reclaims them if it never named
    /// them).
    pub(crate) fn end_final_key_write(&self, write_key: &str) {
        self.final_key_writes.lock().remove(write_key);
    }

    /// Holds the deletion-vector files `names` a write is about to upload.
    pub(crate) fn hold_deletion_files<'a>(&self, names: impl IntoIterator<Item = &'a str>) {
        self.deletion_files
            .lock()
            .extend(names.into_iter().map(str::to_string));
    }

    /// Stops holding the deletion-vector files `names`: their writer deleted
    /// them, or a commit dropped them after naming them.
    pub(crate) fn release_deletion_files<'a>(&self, names: impl IntoIterator<Item = &'a str>) {
        let mut held = self.deletion_files.lock();
        for name in names {
            held.remove(name);
        }
    }

    /// The deletion-vector files still held, by name.
    pub(crate) fn held_deletion_files(&self) -> HashSet<String> {
        self.deletion_files.lock().clone()
    }

    /// Stops holding the files `names` of `snapshot_id`, which its writer
    /// deleted before any commit named them (a rewrite replaced them). The
    /// snapshot stays held: its writer is still building it.
    pub(crate) fn drop_files<'a>(
        &self,
        snapshot_id: &str,
        names: impl IntoIterator<Item = &'a str>,
    ) {
        if let Some(files) = self.by_snapshot.lock().get_mut(snapshot_id) {
            for name in names {
                files.remove(name);
            }
        }
    }

    /// Stops tracking `snapshot_id`: its files are now named by a commit, or the
    /// writer discarded the snapshot. A write at final keys into its directory
    /// is not touched: only that write's own commit or discard ends it.
    pub(crate) fn forget(&self, snapshot_id: &str) {
        self.by_snapshot.lock().remove(snapshot_id);
    }

    /// Every `(snapshot directory, file name)` still held, for the orphan sweep.
    pub(crate) fn held(&self) -> HashSet<(String, String)> {
        let mut held: HashSet<(String, String)> = self
            .by_snapshot
            .lock()
            .iter()
            .flat_map(|(snapshot, files)| {
                files
                    .keys()
                    .map(move |name| (snapshot.clone(), name.clone()))
            })
            .collect();
        held.extend(self.final_key_writes.lock().values().flat_map(|write| {
            write
                .files
                .keys()
                .map(|name| (write.directory.clone(), name.clone()))
        }));
        held
    }

    /// The name of every file still held, data files and deletion vectors: in
    /// a flat table a data file's name is its key relative to the table, so a
    /// retired key held here is still some write's upload.
    pub(crate) fn held_keys(&self) -> HashSet<String> {
        let mut held: HashSet<String> = self.held().into_iter().map(|(_, name)| name).collect();
        held.extend(self.held_deletion_files());
        held
    }

    /// The snapshot ids still being built.
    #[cfg(test)]
    pub(crate) fn snapshots(&self) -> HashSet<String> {
        self.by_snapshot.lock().keys().cloned().collect()
    }
}

/// Records every file one write closes into [`UncommittedFiles`], with the
/// footer statistics its commit records.
pub(crate) struct UncommittedFilesObserver {
    pub(crate) files: Arc<UncommittedFiles>,
    pub(crate) snapshot_id: String,
    /// The session the write's format converts types with, as its scans do.
    pub(crate) session: VortexSession,
    pub(crate) schema: Arc<LiveSchema>,
    /// The table's partition key, which encodes the key a file reports.
    pub(crate) partition_key: Option<Arc<super::partition_key::PartitionKey>>,
    /// The table's name, for the warning a file recorded without its key logs.
    pub(crate) table_name: String,
    /// Files of this write recorded without their key; the first logs a
    /// warning, the rest only count toward it.
    pub(crate) unkeyed_files: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for UncommittedFilesObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UncommittedFilesObserver")
            .field("snapshot_id", &self.snapshot_id)
            .finish_non_exhaustive()
    }
}

impl UncommittedFilesObserver {
    /// `key`, as the write reported it for the file at `file_path`, in the
    /// encoding the manifest records. `None` for a table without a partition
    /// key, and for a file of a partitioned table whose key the write did not
    /// report (one too large to report,
    /// [`vortex_datafusion::MAX_REPORTED_PARTITION_KEY_BYTES`]) or that has no
    /// encoding: the file is then recorded untagged, which every scan reads
    /// whatever its filter, so its rows are never skipped.
    fn encode_partition_values(
        &self,
        file_path: &object_store::path::Path,
        key: Option<&[ScalarValue]>,
    ) -> Option<Vec<String>> {
        let partition_key = self.partition_key.as_ref()?;
        let encoded = key.and_then(|key| partition_key.encode(key));
        if encoded.is_none() {
            let earlier = self
                .unkeyed_files
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // The key's values are the user's data, so neither message logs them.
            if earlier == 0 {
                tracing::warn!("{}", unkeyed_file_message(&self.table_name, file_path));
            } else {
                tracing::debug!(
                    table = self.table_name.as_str(),
                    file = %file_path,
                    "Recorded another data file without its partition key"
                );
            }
        }
        encoded
    }

    /// The statistics a scan infers from `footer`, before it applies deletions.
    /// `None` when they cannot be computed: the file's scans then read its
    /// footer.
    fn recorded_statistics(
        &self,
        file_path: &object_store::path::Path,
        footer: &Footer,
    ) -> Option<RecordedFileStatistics> {
        let schema = self.schema.identity?;
        let statistics = match vortex_datafusion::footer_statistics(
            &self.session,
            file_path,
            footer,
            &self.schema.schema,
        ) {
            Ok(statistics) => statistics,
            Err(error) => {
                tracing::debug!(
                    file = %file_path,
                    %error,
                    "Recording no footer statistics for a written file; its scans read its footer"
                );
                return None;
            }
        };
        Some(RecordedFileStatistics {
            rows: i64::try_from(footer.row_count()).ok()?,
            blob: bytes::Bytes::from(crate::stats::statistics_to_persisted_blob(
                &statistics,
                &self.schema.schema,
            )?),
            schema,
        })
    }
}

/// The warning for a data file of `table` recorded without its partition key.
fn unkeyed_file_message(table: &str, file_path: &object_store::path::Path) -> String {
    let limit = vortex_datafusion::MAX_REPORTED_PARTITION_KEY_BYTES;
    format!(
        "Cayenne table '{table}' recorded data file '{file_path}' without its partition key, because the file's \
         key value does not convert to the type of its `partition_by` expression or holds more than {limit} bytes. \
         Queries still return every row, but read this file whatever their partition filter, and compaction does \
         not merge it. To keep pruning, make each `partition_by` expression return its declared type, in at most \
         {limit} bytes, for every row, for example `bucket(16, column)` over a long column: \
         https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

impl VortexWriteObserver for UncommittedFilesObserver {
    fn batch_written(
        &self,
        _file_path: &object_store::path::Path,
        _first_row_position: u64,
        _batch: &RecordBatch,
    ) {
    }

    fn file_written(
        &self,
        file_path: &object_store::path::Path,
        size: u64,
        footer: &Footer,
        partition: Option<&[ScalarValue]>,
    ) {
        if let Some(name) = file_path.filename() {
            let record = WrittenFileRecord {
                statistics: self.recorded_statistics(file_path, footer),
                partition_values: self.encode_partition_values(file_path, partition),
            };
            self.files.note(&self.snapshot_id, name, size, record);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_closed_file_is_held_under_its_snapshot_until_forgotten() {
        let files = Arc::new(UncommittedFiles::default());
        files.note("s1", "w_00001.vortex", 20, WrittenFileRecord::default());
        files.note("s1", "w_00000.vortex", 10, WrittenFileRecord::default());
        files.note("s2", "c.vortex", 5, WrittenFileRecord::default());
        assert_eq!(
            files.files("s1"),
            vec![
                ("w_00000.vortex".to_string(), 10),
                ("w_00001.vortex".to_string(), 20)
            ]
        );
        assert!(
            files
                .held()
                .contains(&("s2".to_string(), "c.vortex".to_string()))
        );
        files.forget("s1");
        assert_eq!(files.files("s1"), [] as [(String, u64); 0]);
        assert!(!files.holds_snapshot("s1"));
        assert_eq!(files.snapshots(), HashSet::from(["s2".to_string()]));
    }

    /// A write at final keys into a snapshot another writer also records is
    /// never part of that snapshot's files, so the other writer cannot commit
    /// them, while the orphan sweep sees them held in the snapshot's directory.
    #[test]
    fn a_final_key_write_is_held_apart_from_the_snapshot_it_writes_into() {
        let files = Arc::new(UncommittedFiles::default());
        files.note("cur", "flush.vortex", 1, WrittenFileRecord::default());
        files.begin_final_key_write("_staging/w1", "cur", FinalKeyTarget::Pinned);
        files.note(
            "_staging/w1",
            "w1_00000.vortex",
            7,
            WrittenFileRecord::default(),
        );
        assert_eq!(files.files("cur"), vec![("flush.vortex".to_string(), 1)]);
        assert_eq!(
            files.files("_staging/w1"),
            vec![("w1_00000.vortex".to_string(), 7)]
        );
        assert_eq!(
            files.final_key_directory("_staging/w1").as_deref(),
            Some("cur")
        );
        assert!(
            files
                .held()
                .contains(&("cur".to_string(), "w1_00000.vortex".to_string()))
        );
        // The other writer records the snapshot and forgets it: the write goes on.
        files.forget("cur");
        assert!(files.holds_snapshot("cur"));
        assert_eq!(
            files.discard_final_key_write("_staging/w1"),
            DiscardedFinalKeyWrite::Uncommitted {
                directory: "cur".to_string(),
                files: vec!["w1_00000.vortex".to_string()],
            }
        );
        assert!(files.held().is_empty());

        files.begin_final_key_write("_staging/w2", "cur", FinalKeyTarget::Pinned);
        files.note(
            "_staging/w2",
            "w2_00000.vortex",
            3,
            WrittenFileRecord::default(),
        );
        files.mark_final_key_write_committed("_staging/w2");
        assert_eq!(
            files.discard_final_key_write("_staging/w2"),
            DiscardedFinalKeyWrite::Committed
        );
        assert_eq!(
            files.discard_final_key_write("_staging/w2"),
            DiscardedFinalKeyWrite::Unknown
        );
    }

    /// Only a write pinned to the snapshot it writes into holds off a pass that
    /// replaces that snapshot; one that follows the current snapshot does not,
    /// and is known as such until it ends.
    #[test]
    fn only_a_pinned_final_key_write_holds_off_its_snapshot() {
        let files = UncommittedFiles::default();
        files.begin_final_key_write("_staging/f", "cur", FinalKeyTarget::FollowsCurrent);
        assert!(!files.has_pinned_final_key_write_into("cur"));
        assert!(files.final_key_write_follows_current("_staging/f"));
        files.begin_final_key_write("_staging/p", "cur", FinalKeyTarget::Pinned);
        assert!(files.has_pinned_final_key_write_into("cur"));
        assert!(!files.has_pinned_final_key_write_into("other"));
        assert!(!files.final_key_write_follows_current("_staging/p"));
        files.end_final_key_write("_staging/p");
        assert!(!files.has_pinned_final_key_write_into("cur"));
        files.end_final_key_write("_staging/f");
        assert!(!files.final_key_write_follows_current("_staging/f"));
    }

    #[test]
    fn deletion_files_are_held_until_released() {
        let files = UncommittedFiles::default();
        files.hold_deletion_files(["delete_a.arrow", "delete_b.arrow"]);
        files.release_deletion_files(["delete_a.arrow"]);
        assert_eq!(
            files.held_deletion_files(),
            HashSet::from(["delete_b.arrow".to_string()])
        );
    }

    /// The warning names the table and the file, says what a query still gets,
    /// and how to keep pruning; it carries none of the key's values.
    #[test]
    fn a_file_recorded_without_its_key_warns_with_the_table_and_the_fix() {
        assert_eq!(
            unkeyed_file_message(
                "events",
                &object_store::path::Path::from("data/01b0_00000.vortex")
            ),
            "Cayenne table 'events' recorded data file 'data/01b0_00000.vortex' without its partition key, \
             because the file's key value does not convert to the type of its `partition_by` expression or \
             holds more than 1024 bytes. Queries still return every row, but read this file whatever their \
             partition filter, and compaction does not merge it. To keep pruning, make each `partition_by` \
             expression return its declared type, in at most 1024 bytes, for every row, for example \
             `bucket(16, column)` over a long column: \
             https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }
}
