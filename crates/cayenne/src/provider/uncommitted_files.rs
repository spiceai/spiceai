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
//! snapshot's files are may commit into a snapshot a compaction rewrite
//! published in place of the one it began in, since a rewrite keeps that
//! snapshot's rows ([`FinalKeyTarget::FollowsRewrites`]).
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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::{Array, AsArray, RecordBatch, downcast_dictionary_array};
use arrow_schema::{DataType, Schema};
use cayenne_metastore_actions::proto::KeyValueList;
use datafusion::scalar::ScalarValue;
use object_store::path::Path;
use parking_lot::Mutex;
use vortex::file::Footer;
use vortex::session::VortexSession;
use vortex_datafusion::VortexWriteObserver;

use super::lookup_index::WriteLookupRuns;
use super::table::LiveSchema;
use crate::full_text_index::Observed;
use crate::metadata::{FileLayout, RecordedFileStatistics};

/// Files written into snapshot directories and not yet named by a commit, by
/// snapshot id, then file name.
#[derive(Debug, Default)]
pub(crate) struct UncommittedFiles {
    by_snapshot: Mutex<HashMap<String, BTreeMap<String, HeldFile>>>,
    /// Appends writing at their final keys, by the write's own key.
    final_key_writes: Mutex<HashMap<String, FinalKeyWrite>>,
    /// Names of deletion-vector files written and not known to be committed.
    deletion_files: Mutex<HashSet<String>>,
    /// The open uploads and PUTs of each dataset store this table and the
    /// tables it replaced write through ([`Self::holds_open_upload`]).
    open_uploads: Mutex<Vec<std::sync::Weak<crate::dataset_storage::OpenUploads>>>,
}

/// The snapshots an append writing at its final keys may commit into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FinalKeyTarget {
    /// The snapshot whose directory it writes into, and no other: a pass that
    /// replaces that snapshot while the write is open leaves the write's files
    /// outside the table, so it must wait for the write
    /// ([`UncommittedFiles::has_pinned_final_key_write_into`]). An append whose
    /// publish records the snapshot it commits into somewhere else, such as a
    /// cross-partition append's log, is begun so.
    Pinned,
    /// That snapshot, or one a compaction rewrite published in its place while
    /// the write was open. A rewrite keeps the rows the append was written
    /// against, and on a table whose snapshots share one directory the append's
    /// files are already where the rewrite's snapshot names its files, so a
    /// pass that rewrites the snapshot need not wait for the write. Any other
    /// replacement (an overwrite, an append that publishes a new snapshot, a
    /// reload from the catalog) pins the write to the snapshot it began in, and
    /// its commit conflicts.
    FollowsRewrites,
}

/// The snapshot lineage of the table that began a write which may follow
/// rewrites ([`FinalKeyTarget::FollowsRewrites`]), as it read when the write
/// began. The write publishes through that table, so only that table's
/// rewrites publish snapshots it may commit into. The stamp therefore names
/// the table's counter as well as its value: a provider opened over the same
/// pins, which shares this record but keeps a counter of its own, never takes
/// the write for one that may follow its rewrites, whatever its counter reads.
/// See `CayenneTableProvider::final_key_write_may_follow`.
#[derive(Debug, Clone)]
pub(crate) struct SnapshotLineageStamp {
    counter: Arc<AtomicU64>,
    value: u64,
}

impl SnapshotLineageStamp {
    /// The value `counter` reads now.
    pub(crate) fn read(counter: &Arc<AtomicU64>) -> Self {
        Self {
            counter: Arc::clone(counter),
            value: counter.load(Ordering::Acquire),
        }
    }

    /// Whether `counter` is the counter stamped.
    fn is_of(&self, counter: &Arc<AtomicU64>) -> bool {
        Arc::ptr_eq(&self.counter, counter)
    }

    /// Whether `counter` is the counter stamped and still reads the value
    /// stamped.
    fn is_current_in(&self, counter: &Arc<AtomicU64>) -> bool {
        self.is_of(counter) && self.value == counter.load(Ordering::Acquire)
    }
}

/// One append writing its files at their final keys in `directory`.
#[derive(Debug)]
struct FinalKeyWrite {
    /// The snapshot directory the files are written into: the snapshot that was
    /// current when the write began, or the new snapshot it creates.
    directory: String,
    /// The snapshot lineage of the table that began the write, for a write that
    /// may follow a rewrite of the snapshot it writes into
    /// ([`FinalKeyTarget::FollowsRewrites`]); `None` for a write pinned to that
    /// snapshot.
    lineage: Option<SnapshotLineageStamp>,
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
    full_text: Option<Observed>,
    lookup: Option<Arc<WriteLookupRuns>>,
}

/// What the writer of a data file learned about it while writing it, for the
/// commit that names the file to record.
#[derive(Debug, Clone, Default)]
pub(crate) struct WrittenFileRecord {
    pub(crate) e_tag: Option<String>,
    /// The footer statistics its writer computed.
    pub(crate) statistics: Option<RecordedFileStatistics>,
    /// The encoded partition key every row of the file has, when the write split
    /// its rows by the table's partition spec; `None` when the file may hold
    /// rows of any key.
    pub(crate) partition_values: Option<Vec<String>>,
    /// Committed as unsketched: its rows are in no published NDV sketch yet
    /// ([`crate::provider::delta_encoding::WritePolicy::marks_unsketched`]).
    pub(crate) sketch_pending: bool,
    /// The order the write's rows were in ([`UncommittedFiles::note_layout`]).
    pub(crate) layout: Option<FileLayout>,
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
    /// Begins the write `write_key` into `directory` at the snapshot lineage
    /// `lineage` in `files` ([`UncommittedFiles::begin_final_key_write`]) and
    /// guards it.
    pub(crate) fn begin(
        files: Arc<UncommittedFiles>,
        write_key: &str,
        directory: &str,
        lineage: Option<SnapshotLineageStamp>,
    ) -> Self {
        files.begin_final_key_write(write_key, directory, lineage);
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

/// Releases an already recorded snapshot hold when its owner finishes or is
/// cancelled. This does not delete files or acquire a reference-counted hold.
pub(crate) struct SnapshotFilesGuard {
    files: Arc<UncommittedFiles>,
    snapshot_id: String,
}

impl SnapshotFilesGuard {
    pub(crate) fn new(files: Arc<UncommittedFiles>, snapshot_id: &str) -> Self {
        Self {
            files,
            snapshot_id: snapshot_id.to_string(),
        }
    }
}

impl Drop for SnapshotFilesGuard {
    fn drop(&mut self) {
        self.files.forget(&self.snapshot_id);
    }
}

impl UncommittedFiles {
    /// Records `name` (`size` bytes, with what its writer learned about it) as
    /// written into `snapshot_id`, or into the write at final keys whose key
    /// `snapshot_id` is.
    pub(crate) fn note(&self, snapshot_id: &str, name: &str, size: u64, record: WrittenFileRecord) {
        let held = HeldFile {
            size,
            record,
            full_text: None,
            lookup: None,
        };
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

    /// Attach the full-text observer's result to this closed data file.
    pub(crate) fn note_full_text(&self, snapshot: &str, name: &str, full_text: Observed) {
        if let Some(file) = self
            .final_key_writes
            .lock()
            .get_mut(snapshot)
            .and_then(|write| write.files.get_mut(name))
        {
            file.full_text = Some(full_text);
        } else if let Some(file) = self
            .by_snapshot
            .lock()
            .get_mut(snapshot)
            .and_then(|files| files.get_mut(name))
        {
            file.full_text = Some(full_text);
        }
    }

    /// Records `layout` as the order of every file written into `snapshot`.
    pub(crate) fn note_layout(&self, snapshot: &str, layout: &FileLayout) {
        if let Some(files) = self.by_snapshot.lock().get_mut(snapshot) {
            for file in files.values_mut() {
                file.record.layout = Some(layout.clone());
            }
        }
    }

    /// Full-text input for a file this write still holds, including any observer error.
    pub(crate) fn full_text(&self, snapshot: &str, name: &str) -> Option<Observed> {
        if let Some(write) = self.final_key_writes.lock().get(snapshot) {
            return write.files.get(name)?.full_text.clone();
        }
        self.by_snapshot
            .lock()
            .get(snapshot)?
            .get(name)?
            .full_text
            .clone()
    }

    /// Retain the observed runs alongside the files whose publication owns them.
    pub(crate) fn note_lookup_runs(&self, snapshot: &str, indexed: WriteLookupRuns) {
        fn attach(files: &mut BTreeMap<String, HeldFile>, indexed: WriteLookupRuns) {
            let indexed = Arc::new(indexed);
            for name in indexed.runs[0].run.files() {
                if let Some(file) = files.get_mut(name.as_ref()) {
                    file.lookup = Some(Arc::clone(&indexed));
                }
            }
        }
        if indexed.runs.is_empty() {
            return;
        }
        if let Some(write) = self.final_key_writes.lock().get_mut(snapshot) {
            attach(&mut write.files, indexed);
        } else if let Some(files) = self.by_snapshot.lock().get_mut(snapshot) {
            attach(files, indexed);
        }
    }

    /// Lookup runs observed while writing the given final set of files.
    pub(crate) fn lookup_runs(
        &self,
        snapshot: &str,
        names: &HashSet<&str>,
    ) -> Vec<Arc<WriteLookupRuns>> {
        let collect = |files: &BTreeMap<String, HeldFile>| {
            let mut seen = HashSet::new();
            names
                .iter()
                .filter_map(|name| files.get(*name)?.lookup.as_ref())
                .filter(|indexed| seen.insert(Arc::as_ptr(indexed)))
                .cloned()
                .collect()
        };
        if let Some(write) = self.final_key_writes.lock().get(snapshot) {
            return collect(&write.files);
        }
        self.by_snapshot
            .lock()
            .get(snapshot)
            .map_or_else(Vec::new, collect)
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
            .map_or_default(|files| {
                files
                    .iter()
                    .map(|(name, held)| (name.clone(), held.size))
                    .collect()
            })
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
    /// `directory`'s directory: from now on the files it closes are held under
    /// `write_key` (see [`Self::note`]) until it commits or is discarded.
    /// `lineage` is the snapshot lineage of the table that began the write, as
    /// it read then, for a write that may follow a rewrite of `directory`
    /// ([`FinalKeyTarget::FollowsRewrites`]), and `None` for one pinned to it.
    pub(crate) fn begin_final_key_write(
        &self,
        write_key: &str,
        directory: &str,
        lineage: Option<SnapshotLineageStamp>,
    ) {
        self.final_key_writes.lock().insert(
            write_key.to_string(),
            FinalKeyWrite {
                directory: directory.to_string(),
                lineage,
                files: BTreeMap::new(),
                committed: false,
            },
        );
    }

    /// Whether a write at final keys that a pass replacing the snapshot
    /// `snapshot` must wait for has begun and not yet ended, as the table whose
    /// snapshot lineage is `lineage` sees it. That is a write into `snapshot`'s
    /// directory that can commit into that snapshot only: one begun pinned to
    /// it ([`FinalKeyTarget::Pinned`]), or one this table began to follow its
    /// rewrites at an earlier value of `lineage`, because a replacement other
    /// than a rewrite landed since. It is also every write another table began
    /// to follow that table's rewrites, whatever its directory: such a write,
    /// which a table opened over the other's pins sees, commits through the
    /// table that began it, into the snapshot that table serves as current,
    /// which may be `snapshot` after a rewrite this table never saw. A pass
    /// that replaced the snapshot under any of them would leave the write's
    /// files outside the table. A write that may still follow this table's
    /// rewrites ([`Self::final_key_write_follows`]) is not counted: it commits
    /// into the pass's snapshot.
    pub(crate) fn has_pinned_final_key_write_into(
        &self,
        snapshot: &str,
        lineage: &Arc<AtomicU64>,
    ) -> bool {
        self.final_key_writes
            .lock()
            .values()
            .any(|write| match &write.lineage {
                None => write.directory == snapshot,
                Some(stamp) if stamp.is_of(lineage) => {
                    write.directory == snapshot && !stamp.is_current_in(lineage)
                }
                Some(_) => true,
            })
    }

    /// How many writes that put their files at their final keys have begun
    /// and not yet ended.
    #[cfg(test)]
    pub(crate) fn final_key_writes_open(&self) -> usize {
        self.final_key_writes.lock().len()
    }

    /// Whether any write that puts its files at their final keys in
    /// `directory`'s directory has begun and not yet ended, pinned or not.
    #[cfg(test)]
    pub(crate) fn has_final_key_write_into(&self, directory: &str) -> bool {
        self.final_key_writes
            .lock()
            .values()
            .any(|write| write.directory == directory)
    }

    /// The snapshot directory the write `write_key` puts its files in, when it
    /// writes at final keys.
    pub(crate) fn final_key_directory(&self, write_key: &str) -> Option<String> {
        self.final_key_writes
            .lock()
            .get(write_key)
            .map(|write| write.directory.clone())
    }

    /// Whether the write `write_key` is open, began to follow rewrites of the
    /// snapshot it writes into ([`FinalKeyTarget::FollowsRewrites`]) on the
    /// table whose snapshot lineage is `lineage`, and that lineage reads now
    /// what it read then.
    pub(crate) fn final_key_write_follows(
        &self,
        write_key: &str,
        lineage: &Arc<AtomicU64>,
    ) -> bool {
        self.final_key_writes
            .lock()
            .get(write_key)
            .and_then(|write| write.lineage.as_ref())
            .is_some_and(|stamp| stamp.is_current_in(lineage))
    }

    /// Whether the write `write_key` is open, began to follow rewrites
    /// ([`FinalKeyTarget::FollowsRewrites`]) on the table whose snapshot
    /// lineage is `lineage`, and that lineage has moved since: a replacement
    /// other than a rewrite stranded it.
    pub(crate) fn final_key_write_stranded(
        &self,
        write_key: &str,
        lineage: &Arc<AtomicU64>,
    ) -> bool {
        self.final_key_writes
            .lock()
            .get(write_key)
            .and_then(|write| write.lineage.as_ref())
            .is_some_and(|stamp| stamp.is_of(lineage) && !stamp.is_current_in(lineage))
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

    /// Counts the uploads open in `uploads`, a dataset store's, in
    /// [`Self::holds_open_upload`] while that store lives.
    pub(crate) fn add_open_uploads(&self, uploads: &Arc<crate::dataset_storage::OpenUploads>) {
        let mut open = self.open_uploads.lock();
        open.retain(|registered| registered.strong_count() > 0);
        open.push(Arc::downgrade(uploads));
    }

    /// Whether a write of this process has an upload of `location` open: a
    /// multipart upload begun and its handle not yet dropped after it completed
    /// or aborted, or a PUT its caller still awaits. A write
    /// publishes its uploads only after the sink closes every file, so until
    /// then an upload is open here and no file record names it. The orphan
    /// sweep never aborts such an upload, whatever its age.
    pub(crate) fn holds_open_upload(&self, location: &object_store::path::Path) -> bool {
        self.open_uploads
            .lock()
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .any(|uploads| uploads.contains(location))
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

static RECORD_KEY_VALUES: LazyLock<bool> =
    LazyLock::new(|| std::env::var("SPICED_TEST_KEY_VALUE_LIST").as_deref() != Ok("0"));

const MAX_KEY_VALUES: usize = 1024;

#[derive(Debug, Default)]
struct FileKeys {
    rows: u64,
    previous: Option<String>,
    hashes: BTreeSet<u64>,
}

#[derive(Debug)]
enum MissingKeys {
    OverCap,
    Unknown,
}

impl FileKeys {
    fn extend<'a>(&mut self, values: impl Iterator<Item = &'a str>) -> Result<(), MissingKeys> {
        // Borrow runs within a batch. Only the last value need survive into the next batch.
        let mut previous = self.previous.as_deref();
        for value in values {
            if previous != Some(value) {
                self.hashes.insert(hash_index::hash_key_bytes_oneshot(value.as_bytes()));
                if self.hashes.len() > MAX_KEY_VALUES {
                    return Err(MissingKeys::OverCap);
                }
                previous = Some(value);
            }
        }
        if previous != self.previous.as_deref() {
            self.previous = previous.map(str::to_owned);
        }
        Ok(())
    }

    fn append(&mut self, column: &dyn Array) -> Result<(), MissingKeys> {
        // Dictionary keys are local to a batch and even a valid key can name a null.
        downcast_dictionary_array!(
            column => {
                let values = column.values();
                let keys = column.keys_iter().flatten().filter(|&i| values.is_valid(i));
                match values.data_type() {
                    DataType::Utf8 => {
                        let strings = values.as_string::<i32>();
                        self.extend(keys.map(|i| strings.value(i)))
                    }
                    DataType::LargeUtf8 => {
                        let strings = values.as_string::<i64>();
                        self.extend(keys.map(|i| strings.value(i)))
                    }
                    DataType::Utf8View => {
                        let strings = values.as_string_view();
                        self.extend(keys.map(|i| strings.value(i)))
                    }
                    _ => Err(MissingKeys::Unknown),
                }
            }
            DataType::Utf8 => self.extend(column.as_string::<i32>().iter().flatten()),
            DataType::LargeUtf8 => self.extend(column.as_string::<i64>().iter().flatten()),
            DataType::Utf8View => self.extend(column.as_string_view().iter().flatten()),
            _ => Err(MissingKeys::Unknown),
        )
    }
}

#[derive(Debug)]
pub(crate) struct KeyValueLists {
    column: Option<String>,
    files: Mutex<HashMap<Path, Result<FileKeys, MissingKeys>>>,
}

impl KeyValueLists {
    pub(crate) fn new(sort_columns: &[String], schema: &Schema) -> Self {
        Self {
            column: (*RECORD_KEY_VALUES)
                .then(|| super::file_pruning::string_sort_key(sort_columns, schema))
                .flatten()
                .map(str::to_owned),
            files: Mutex::default(),
        }
    }

    pub(crate) fn finish(&self, path: &Path, rows: Option<u64>) -> Option<KeyValueList> {
        let keys = self.files.lock().remove(path);
        let (outcome, list) = match (self.column.as_ref(), keys) {
            (Some(column), Some(Ok(keys))) if Some(keys.rows) == rows => (
                "recorded",
                Some(KeyValueList {
                    column: column.clone(),
                    hashes: keys.hashes.into_iter().collect(),
                }),
            ),
            (_, Some(Err(MissingKeys::OverCap))) => ("over_cap", None),
            _ => ("not_applicable", None),
        };
        telemetry::cayenne::track_key_value_list_written(outcome);
        list
    }
}

impl VortexWriteObserver for KeyValueLists {
    fn batch_written(&self, path: &Path, first: u64, batch: &RecordBatch) {
        let Some(name) = &self.column else {
            return;
        };
        // One shard owns each path. Release the map lock before walking its rows.
        let state = self.files.lock().remove(path).unwrap_or_else(|| Ok(FileKeys::default()));
        let state = state.and_then(|mut keys| {
            if keys.rows != first {
                return Err(MissingKeys::Unknown);
            }
            let column = batch.column_by_name(name).ok_or(MissingKeys::Unknown)?;
            keys.append(column.as_ref())?;
            keys.rows = first.checked_add(batch.num_rows() as u64).ok_or(MissingKeys::Unknown)?;
            Ok(keys)
        });
        self.files.lock().insert(path.clone(), state);
    }

    // Cold writes finish each list when the manifest pairs it with the file's row count.
    fn file_written(
        &self,
        _path: &Path,
        _size: u64,
        _footer: &Footer,
        _partition: Option<&[ScalarValue]>,
        _digest: Option<u128>,
        _e_tag: Option<&str>,
    ) {
    }
}

/// Records every file one write closes into [`UncommittedFiles`], with the
/// footer statistics its commit records.
pub(crate) struct UncommittedFilesObserver {
    pub(crate) key_values: KeyValueLists,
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
    /// The write's statistics, when its files are committed as unsketched:
    /// each file's key is recorded in them, for the record that publishes
    /// their NDV sketches to name.
    pub(crate) sketch: Option<Arc<crate::provider::column_stats::ColumnStatsAccumulator>>,
    /// Test-only: record no statistics for the write's files, as when their
    /// footer statistics cannot be computed, so their commit records no rows.
    #[cfg(test)]
    pub(crate) test_skip_statistics: bool,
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
        #[cfg(test)]
        if self.test_skip_statistics {
            return None;
        }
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
            dictionary_columns: Some(crate::json_shred::dictionary_columns(footer)),
            key_value_list: None,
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
        file_path: &object_store::path::Path,
        first_row_position: u64,
        batch: &RecordBatch,
    ) {
        self.key_values.batch_written(file_path, first_row_position, batch);
    }

    fn file_written(
        &self,
        file_path: &object_store::path::Path,
        size: u64,
        footer: &Footer,
        partition: Option<&[ScalarValue]>,
        _digest: Option<u128>,
        e_tag: Option<&str>,
    ) {
        if let Some(name) = file_path.filename() {
            let mut statistics = self.recorded_statistics(file_path, footer);
            let rows = statistics.as_ref().map(|_| footer.row_count());
            let list = self.key_values.finish(file_path, rows);
            if let Some(stats) = &mut statistics {
                stats.key_value_list = list;
            }
            let record = WrittenFileRecord {
                e_tag: e_tag.map(str::to_owned),
                statistics,
                partition_values: self.encode_partition_values(file_path, partition),
                sketch_pending: self.sketch.is_some(),
                layout: None,
            };
            // A data file's key is its name (`TableState::file_key`).
            if let Some(sketch) = &self.sketch {
                sketch.record_sketched_files([name.to_string()]);
            }
            self.files.note(&self.snapshot_id, name, size, record);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_value_list_tracks_distinct_values_per_path_across_batches() {
        use arrow::array::{DictionaryArray, Int8Array, StringArray, StringViewArray};
        use arrow::datatypes::Int8Type;

        let batch = |values: arrow::array::ArrayRef| {
            RecordBatch::try_from_iter([("ScopeName", values)]).expect("batch")
        };
        let strings = batch(Arc::new(StringArray::from(vec![Some("a"), None, Some("a")])));
        let lists = KeyValueLists::new(&["ScopeName".into()], &strings.schema());
        let path = Path::from("one.vortex");
        let other = Path::from("two.vortex");
        lists.batch_written(&path, 0, &strings);
        let nulls = batch(Arc::new(StringViewArray::from(vec![None::<&str>])));
        lists.batch_written(&other, 0, &nulls);
        let dictionary = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(1), None, Some(2), Some(3)]),
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None, Some("c"), Some("unused")])),
        ).expect("dictionary");
        lists.batch_written(&path, 3, &batch(Arc::new(dictionary)));
        let mut expected = ["a", "b", "c"].map(|s| hash_index::hash_key_bytes(&[s.as_bytes()]));
        expected.sort_unstable();
        let keys = lists.finish(&path, Some(8)).expect("complete list");
        assert_eq!(keys.column, "ScopeName");
        assert_eq!(keys.hashes, expected);
        assert_eq!(lists.finish(&other, Some(1)).expect("all null").hashes, Vec::<u64>::new());

        lists.batch_written(&path, 1, &strings);
        assert_eq!(lists.finish(&path, Some(4)), None, "missing first row");
        lists.batch_written(&path, 0, &strings);
        assert_eq!(lists.finish(&path, Some(4)), None, "missing last row");
    }

    #[test]
    fn key_value_list_stops_above_1024_distinct_values() {
        use arrow::array::{ArrayRef, LargeStringArray};

        let values = LargeStringArray::from_iter_values((0..1025).map(|i| format!("{i:04}")));
        let batch = RecordBatch::try_from_iter([("ScopeName", Arc::new(values) as ArrayRef)])
            .expect("batch");
        let lists = KeyValueLists::new(&["ScopeName".into()], &batch.schema());
        let path = Path::from("file.vortex");
        lists.batch_written(&path, 0, &batch.slice(0, 1024));
        lists.batch_written(&path, 1024, &batch.slice(0, 1));
        assert_eq!(lists.finish(&path, Some(1025)).expect("at cap").hashes.len(), 1024);
        lists.batch_written(&path, 0, &batch);
        lists.batch_written(&path, 1025, &batch.slice(0, 1));
        assert_eq!(lists.finish(&path, Some(1026)), None);
    }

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
        files.begin_final_key_write("_staging/w1", "cur", None);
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

        files.begin_final_key_write("_staging/w2", "cur", None);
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

    /// A pass that replaces a snapshot is held off by a write that can commit
    /// into that snapshot only (one begun pinned, or one begun to follow
    /// rewrites at a lineage the table has left), and by every write another
    /// table began to follow its own rewrites, whatever snapshot it writes
    /// into, even while both tables' lineages read the same. One that may still
    /// follow the table's rewrites does not, until it ends.
    #[test]
    fn only_a_final_key_write_that_cannot_follow_holds_off_its_snapshot() {
        let files = UncommittedFiles::default();
        let lineage = Arc::new(AtomicU64::new(7));
        let other_table = Arc::new(AtomicU64::new(7));
        files.begin_final_key_write(
            "_staging/f",
            "cur",
            Some(SnapshotLineageStamp::read(&lineage)),
        );
        assert!(!files.has_pinned_final_key_write_into("cur", &lineage));
        assert!(files.final_key_write_follows("_staging/f", &lineage));
        assert!(!files.final_key_write_stranded("_staging/f", &lineage));
        assert!(files.has_pinned_final_key_write_into("cur", &other_table));
        assert!(!files.final_key_write_stranded("_staging/f", &other_table));
        assert!(!files.final_key_write_follows("_staging/f", &other_table));
        assert!(files.has_pinned_final_key_write_into("other", &other_table));
        files.begin_final_key_write("_staging/p", "cur", None);
        assert!(files.has_pinned_final_key_write_into("cur", &lineage));
        assert!(!files.has_pinned_final_key_write_into("other", &lineage));
        assert!(!files.final_key_write_follows("_staging/p", &lineage));
        files.end_final_key_write("_staging/p");
        assert!(!files.has_pinned_final_key_write_into("cur", &lineage));
        assert!(!files.final_key_write_stranded("_staging/p", &lineage));
        lineage.fetch_add(1, Ordering::Release);
        assert!(files.has_pinned_final_key_write_into("cur", &lineage));
        assert!(!files.final_key_write_follows("_staging/f", &lineage));
        assert!(files.final_key_write_stranded("_staging/f", &lineage));
        files.end_final_key_write("_staging/f");
        assert!(!files.has_pinned_final_key_write_into("cur", &lineage));
        assert!(!files.final_key_write_follows("_staging/f", &lineage));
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
