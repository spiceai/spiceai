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

//! The dataset state and the one function that changes it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// The ordered map the dataset state's collections are kept in: a persistent
/// map, so a copy of the state shares it and a change copies only the path
/// to what it changes. Readers keep copies of the state while it changes.
pub type SharedMap<K, V> = imbl::OrdMap<K, V>;
/// The ordered set kept like [`SharedMap`].
pub type SharedSet<T> = imbl::OrdSet<T>;

/// A data file's key in a table: `(snapshot, path)`. Shared strings, so copying
/// a map node copies pointers.
pub type FileKey = (Arc<str>, Arc<str>);

/// `retain` for a [`SharedMap`]: removes only the entries `keep` refuses, so
/// the parts of the map it keeps stay shared with copies of it.
trait Retain<K, V> {
    fn retain(&mut self, keep: impl FnMut(&K, &V) -> bool);
}

impl<K: Ord + Clone, V: Clone> Retain<K, V> for SharedMap<K, V> {
    fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        let refused: Vec<K> = self
            .iter()
            .filter(|(key, value)| !keep(key, value))
            .map(|(key, _)| key.clone())
            .collect();
        for key in refused {
            self.remove(&key);
        }
    }
}

use prost::Message;
use snafu::{Snafu, ensure};

use crate::data_files::DataFiles;
use crate::proto::{
    Action, ColdEntry, DELETION_OBJECT_FORMAT, DvEntry, FileEntry, INLINE_DELETION_FORMAT,
    InlineDeletes, InlineDeletesEncoding, ObjRef, PartitionField, Record, ReplaceFiles, Select,
    action::Kind,
};

/// Why a record could not be applied: a guard failed or an action referred to
/// state that does not exist. Every writer, reader and recovery path applies
/// the same records, so this is a corruption of the log, never a skip. The
/// exception is [`ApplyError::Lost`], which a writer meets only while it
/// builds a new record.
#[derive(Debug, Snafu, PartialEq, Eq)]
pub enum ApplyError {
    #[snafu(display("action {action} names table {table_id}, which does not exist"))]
    NoTable {
        action: &'static str,
        table_id: String,
    },
    #[snafu(display("action {action} on table {table_id}: guard failed: {guard}"))]
    Guard {
        action: &'static str,
        table_id: String,
        guard: String,
    },
    #[snafu(display("an action has no kind"))]
    EmptyAction,
    /// A new record built from an earlier state lost to a record applied
    /// since: a compaction's inputs or their deletes changed, or a delete
    /// names a data file a compaction retired. The writer builds it again from
    /// the state it now holds. A committed record never meets this: the
    /// writer applied it to the state it commits on.
    #[snafu(display("action {action} on table {table_id} lost a race: {guard}"))]
    Lost {
        action: &'static str,
        table_id: String,
        guard: String,
    },
    #[snafu(display("action {action} on table {table_id} has an unknown selection {select}"))]
    UnknownSelect {
        action: &'static str,
        table_id: String,
        select: i32,
    },
    #[snafu(display(
        "action {action} on table {table_id} adds deletion vector {path} in the unknown format '{format}'"
    ))]
    UnknownDeletionFormat {
        action: &'static str,
        table_id: String,
        path: String,
        format: String,
    },
}

pub type Result<T, E = ApplyError> = std::result::Result<T, E>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableStats {
    pub blob: ObjRef,
    pub num_rows: i64,
    pub ndv: Option<ObjRef>,
    pub exact: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Inlined {
    pub partition_key: Option<String>,
    pub payload: ObjRef,
    /// Original inline bytes, retained so checkpoints can replay the row.
    pub raw_payload: Arc<[u8]>,
    /// How `raw_payload` is encoded: the entry's recorded
    /// [`crate::proto::InlineEncoding`] value, kept as recorded so a checkpoint
    /// replays a value this build does not know.
    pub encoding: i32,
    pub count: i64,
    pub seq: i64,
    pub created_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlinedDel {
    pub payload: ObjRef,
    /// Original inline bytes, retained so checkpoints can replay the row.
    pub raw_payload: Arc<[u8]>,
    pub count: i64,
    pub seq: i64,
    pub created_at: String,
    pub published: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Partition {
    pub columns: Vec<String>,
    pub values: Vec<String>,
    pub path: String,
    pub path_is_relative: bool,
    pub record_count: i64,
    pub size: i64,
}

/// The prefix of every full-text index key; any other key is a lookup index's.
pub const FULL_TEXT_INDEX_KEY_PREFIX: &str = "fts-";

/// Whether `index_key` names a full-text index.
#[must_use]
pub fn is_full_text_index_key(index_key: &str) -> bool {
    index_key.starts_with(FULL_TEXT_INDEX_KEY_PREFIX)
}

/// The directory under a table that holds its full-text run objects.
pub const FULL_TEXT_INDEX_DIR: &str = "_fts_index";
/// The directory under a table that holds its lookup-index run files.
pub const LOOKUP_INDEX_DIR: &str = "_lookup_index";

/// The key, relative to the table's directory, of the object of run
/// `run_name` of index `index_key`: the key a `RetireFiles` names it by.
#[must_use]
pub fn index_run_key(index_key: &str, run_name: &str) -> String {
    let dir = if is_full_text_index_key(index_key) {
        FULL_TEXT_INDEX_DIR
    } else {
        LOOKUP_INDEX_DIR
    };
    format!("{dir}/{index_key}/{run_name}")
}

/// The data files a full-text run covers, by table-relative key: never empty,
/// sorted and without duplicates.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RunCoverage(Arc<[String]>);

impl RunCoverage {
    /// The coverage of `keys`, or `None` when there are none.
    #[must_use]
    pub fn new(keys: impl IntoIterator<Item = String>) -> Option<Self> {
        let keys: BTreeSet<String> = keys.into_iter().collect();
        (!keys.is_empty()).then(|| Self(keys.into_iter().collect()))
    }

    /// The covered keys, sorted.
    #[must_use]
    pub fn keys(&self) -> &[String] {
        &self.0
    }

    /// The covered keys as recorded in an `AddIndexRun`.
    #[must_use]
    pub fn to_vec(&self) -> Vec<String> {
        self.0.to_vec()
    }
}

/// A registered index run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexRunEntry {
    pub rows: u64,
    pub size: u64,
    /// The data files a full-text run covers. `None` for a lookup run, and for
    /// a full-text run registered before coverage was recorded until a later
    /// `AddIndexRun` of the same run records it.
    pub covers: Option<RunCoverage>,
}

impl IndexRunEntry {
    /// The `AddIndexRun` that registers this run as `(index_key, run_name)`.
    #[must_use]
    pub fn to_proto(
        &self,
        table_id: &str,
        index_key: &str,
        run_name: &str,
    ) -> crate::proto::IndexRun {
        crate::proto::IndexRun {
            table_id: table_id.to_string(),
            index_key: index_key.to_string(),
            run_name: run_name.to_string(),
            rows: self.rows,
            size: self.size,
            covers: self
                .covers
                .as_ref()
                .map_or_else(Vec::new, RunCoverage::to_vec),
        }
    }
}

/// Everything the SQL metastore holds for one table.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct TableState {
    pub name: String,
    pub path: String,
    pub path_is_relative: bool,
    pub schema: Option<ObjRef>,
    pub primary_key_json: Option<String>,
    pub on_conflict_json: Option<String>,
    pub partition_column: Option<String>,
    pub vortex_config_json: Option<String>,
    pub current_snapshot_id: String,
    pub seq: i64,
    /// Data files by `(snapshot, path)`, with how many of each snapshot fall in
    /// each size range ([`DataFiles`]).
    pub files: DataFiles,
    /// Protected snapshots ("groups") and their delete fences.
    pub groups: SharedMap<String, i64>,
    /// Deletion vectors by id.
    pub delete_files: SharedMap<String, DvEntry>,
    pub stats: Option<TableStats>,
    pub cold: SharedMap<String, ColdEntry>,
    pub pk_index: Option<(String, ObjRef)>,
    /// Registered index runs by `(index_key, run_name)`.
    pub index_runs: SharedMap<(String, String), IndexRunEntry>,
    pub inlined_data: SharedMap<String, Inlined>,
    pub inlined_deletes: SharedMap<String, InlinedDel>,
    pub insert_records: SharedMap<Vec<u8>, i64>,
    pub pending_write_back: SharedMap<Vec<u8>, i64>,
    pub partitions: SharedMap<String, Partition>,
    /// The table's partition spec (`SetPartitionSpec`): the fields whose values
    /// each data file may record. `None` for an unpartitioned table.
    pub partition_spec: Option<Arc<[PartitionField]>>,
    /// Keys of the files that left the live set and are not yet deleted: the
    /// durable retirement record. The record that takes a file out of the live
    /// set retires it: [`DatasetState::apply`] adds the keys live before the
    /// record and not after it. A file a record carries stays live and is never
    /// retired. A sweep deletes a retired file only after that record, then
    /// forgets it (`ForgetRetired`), and no record may make a retired key live
    /// again. A retired data file keeps its entry while a kept replaced
    /// snapshot names it, so a scan that captured it before the record still
    /// reads it; forgetting a retired file also forgets the replaced snapshots
    /// that name it, which can take the entries of other files still retired,
    /// so each key keeps the size in bytes it was retired at: the sweep that
    /// deletes it counts that size, whatever entries are left.
    pub retired: SharedMap<String, u64>,
    /// Keys of the data files whose rows are in no published NDV sketch: what
    /// a writer that opens the table sketches again, since the sketches merged
    /// for them in memory went with the process that wrote them. A new file's
    /// entry adds its key (`FileEntry::sketch_pending`); a statistics record
    /// whose sketches hold its rows removes it (`SetTableStats::sketched`); so
    /// does the key leaving the table's files. A record that retires an
    /// unsketched file adds the keys of the data files it makes live, which
    /// may hold that file's rows (a compaction's output, written by an earlier
    /// record). Clearing the statistics (`ClearTableStats`) adds every live
    /// data file's key.
    pub unsketched: SharedSet<String>,
    /// Snapshots a record took out of the live set and no sweep has forgotten,
    /// each kept as a delta from its successor ([`crate::snapshots`]). `files`
    /// holds no rows for them.
    pub replaced: SharedMap<Arc<str>, Arc<crate::snapshots::SnapshotDelta>>,
    /// How many snapshots records have taken out of the live set: the newest
    /// delta's generation.
    pub snapshot_departures: u64,
}

/// The table-relative key of a data file.
#[must_use]
pub fn file_key(path: &str) -> String {
    path.to_string()
}

/// A recorded size in bytes; 0 for a negative one.
fn bytes(size: i64) -> u64 {
    u64::try_from(size).unwrap_or(0)
}

/// A table's live keys before a record applies.
enum LiveBefore {
    /// Every live key, for a record that can change which data files or
    /// deletion vectors are live.
    Keys(BTreeSet<String>),
    /// Only the blob keys, each with its reference's length, for a record that
    /// changes only blob references (a statistics record), and the data files
    /// as they were, which size a key that also names one.
    Blobs(BTreeMap<String, u64>, LiveData),
    /// The table as it was, for a record that changes which files are live by
    /// [`Kind::ReplaceFiles`] alone: what became live and what left is looked
    /// up, so the table's files are not read, only its deletion vectors and
    /// blobs.
    Replaced(Box<BeforeReplace>),
}

/// How much of a table's live set a record can change, from least to most.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum LiveChange {
    /// Only blob references.
    Blobs,
    /// Data files and deletion vectors, by [`Kind::ReplaceFiles`] alone: the
    /// live snapshots stay as they are.
    Replaced,
    /// Any live key.
    Any,
}

/// A table before a record whose live files only [`Kind::ReplaceFiles`]
/// changes. The copies share their structure with the table.
struct BeforeReplace {
    /// [`TableState::sizing_copy`], which holds all that
    /// [`TableState::live_keys`] reads too.
    table: TableState,
    unsketched: SharedSet<String>,
}

/// What such a record changed in the live set of its table.
struct ReplacedKeys {
    /// The keys live after the record and not before it.
    entered: BTreeSet<String>,
    /// The keys live before the record and not after it.
    left: BTreeSet<String>,
    /// The paths of the file entries the record took away, in any snapshot.
    removed: Vec<Arc<str>>,
}

impl ReplacedKeys {
    /// Reads the file entries that differ between the two states, which hold
    /// the same live snapshots, and the keys of all deletion vectors and blobs.
    /// Each changed name is looked up in both: a file entry of another live
    /// snapshot, a deletion vector or a blob can name it too.
    fn between(before: &TableState, after: &TableState) -> Self {
        debug_assert_eq!(before.live_snapshots(), after.live_snapshots());
        let live: Vec<Arc<str>> = after.live_snapshots().into_iter().map(Arc::from).collect();
        let objects_before = before.object_keys();
        let objects_after = after.object_keys();
        let mut changed: BTreeSet<&str> = objects_before
            .symmetric_difference(&objects_after)
            .map(String::as_str)
            .collect();
        let mut removed = Vec::new();
        for item in before.files.as_map().diff(after.files.as_map()) {
            match item {
                imbl::ordmap::DiffItem::Add((_, path), _) => {
                    changed.insert(path);
                }
                imbl::ordmap::DiffItem::Remove((_, path), _) => {
                    changed.insert(path);
                    removed.push(Arc::clone(path));
                }
                imbl::ordmap::DiffItem::Update { .. } => {}
            }
        }
        let is_live = |table: &TableState, objects: &BTreeSet<String>, name: &str| {
            objects.contains(name) || {
                let path: Arc<str> = Arc::from(name);
                live.iter().any(|snapshot| {
                    table
                        .files
                        .contains_key(&(Arc::clone(snapshot), Arc::clone(&path)))
                })
            }
        };
        let (mut entered, mut left) = (BTreeSet::new(), BTreeSet::new());
        for name in changed {
            match (
                is_live(before, &objects_before, name),
                is_live(after, &objects_after, name),
            ) {
                (false, true) => entered.insert(name.to_string()),
                (true, false) => left.insert(name.to_string()),
                _ => false,
            };
        }
        Self {
            entered,
            left,
            removed,
        }
    }
}

/// A table's live data files as they were before a record applies: each map
/// shares its structure, so the copy costs nothing per file.
struct LiveData {
    current_snapshot_id: String,
    groups: SharedMap<String, i64>,
    files: DataFiles,
}

impl LiveData {
    fn of(table: &TableState) -> Self {
        Self {
            current_snapshot_id: table.current_snapshot_id.clone(),
            groups: table.groups.clone(),
            files: table.files.clone(),
        }
    }

    /// The size in bytes of the live data file at `path`, as its entry in the
    /// first live snapshot that holds it records it.
    fn size(&self, path: &str) -> Option<u64> {
        let mut live: BTreeSet<&str> = self.groups.keys().map(String::as_str).collect();
        live.insert(self.current_snapshot_id.as_str());
        let path: Arc<str> = Arc::from(path);
        live.into_iter().find_map(|snapshot| {
            self.files
                .get(&(Arc::from(snapshot), Arc::clone(&path)))
                .map(|entry| bytes(entry.size))
        })
    }
}

/// Below one key per this many files, [`TableState::live_key_sizes`] looks
/// each key up instead of passing over a snapshot's files.
const LOOKUPS_PER_PASS: usize = 16;

/// The last segment of a data file's path or location: data file names are
/// unique within a table, while a deletion vector may name its source by a
/// store location the manifest spells otherwise.
#[must_use]
pub fn file_name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

/// A deletion vector's table-relative key when its path lies under the table.
#[must_use]
pub fn delete_file_key(
    table_path: &str,
    path_is_relative: bool,
    path: &str,
    relative: bool,
) -> String {
    if relative == path_is_relative
        && !table_path.is_empty()
        && let Some(rest) = path
            .strip_prefix(table_path)
            .and_then(|rest| rest.strip_prefix('/'))
    {
        return rest.to_string();
    }
    path.to_string()
}

impl TableState {
    /// The snapshots a scan reads: the current one and every protected one.
    #[must_use]
    pub fn live_snapshots(&self) -> BTreeSet<&str> {
        let mut live: BTreeSet<&str> = self.groups.keys().map(String::as_str).collect();
        live.insert(self.current_snapshot_id.as_str());
        live
    }

    /// The table-relative key of a data file.
    #[must_use]
    pub fn file_key(path: &str) -> String {
        file_key(path)
    }

    /// The key of a deletion vector: its path relative to the table's path when
    /// it lies under it (`<snapshot>/deletions/<file>` beside the table's
    /// snapshot directories), and otherwise the path as recorded.
    #[must_use]
    pub fn delete_file_key(&self, dv: &DvEntry) -> String {
        delete_file_key(&self.path, self.path_is_relative, &dv.path, dv.relative)
    }

    /// The keys of every object the table's state references: the data files
    /// of the live snapshots, every deletion vector stored as an object (an
    /// inline one has none), and every blob stored under the table
    /// ([`Self::blob_keys`]).
    #[must_use]
    pub fn live_keys(&self) -> BTreeSet<String> {
        self.live_data_keys()
            .map(Self::file_key)
            .chain(self.object_keys())
            .collect()
    }

    /// Refuses a record that made a retired key live: `live` holds the keys
    /// live after it that can be one.
    fn refuse_retired(
        &self,
        action: &'static str,
        table_id: &str,
        live: &BTreeSet<String>,
    ) -> Result<()> {
        match live.iter().find(|key| self.retired.contains_key(*key)) {
            None => Ok(()),
            Some(key) => GuardSnafu {
                action,
                table_id,
                guard: format!("retired file {key} is not made live again"),
            }
            .fail(),
        }
    }

    /// The live keys that are no data files: those of the deletion vectors
    /// stored as objects and of the blobs.
    fn object_keys(&self) -> BTreeSet<String> {
        self.object_delete_files()
            .map(|dv| self.delete_file_key(dv))
            .chain(self.blob_keys().map(str::to_string))
            .collect()
    }

    /// The keys of the blobs the table's state references and stores under
    /// the table: its schema, column statistics too large to carry in the
    /// record, NDV sketches, PK index, and each cold file's statistics and
    /// bloom filter. A reference that carries its bytes has no key. A record
    /// that drops a reference
    /// retires its key, as it retires a data file it takes out of the live set.
    pub fn blob_keys(&self) -> impl Iterator<Item = &str> {
        self.blob_refs().filter_map(ObjRef::key)
    }

    fn blob_refs(&self) -> impl Iterator<Item = &ObjRef> {
        self.table_blobs().chain(
            self.cold
                .values()
                .flat_map(|file| file.stats.iter().chain(&file.bloom)),
        )
    }

    /// The size in bytes of each of `keys`, in ascending order, that
    /// [`Self::live_keys`] names, as its data file entry in the first live
    /// snapshot that holds it, deletion vector or blob reference records it; 0
    /// for one it does not name. The sizes are in the order of `keys`. A few
    /// keys are looked up in each live snapshot; many are found in one pass
    /// over each snapshot's files. Deletion vectors and blobs are read only for
    /// a key that is no live data file.
    #[must_use]
    pub fn live_key_sizes(&self, keys: &[&String]) -> Vec<u64> {
        debug_assert!(keys.is_sorted(), "keys must be in ascending order");
        let mut sizes = vec![0; keys.len()];
        let mut others: Vec<usize> = (0..keys.len()).collect();
        for snapshot in self.live_snapshots() {
            if others.is_empty() {
                break;
            }
            let snapshot: Arc<str> = Arc::from(snapshot);
            let mut not_found = Vec::new();
            if others.len().saturating_mul(LOOKUPS_PER_PASS) < self.files.len() {
                for i in others {
                    match self
                        .files
                        .get(&(Arc::clone(&snapshot), Arc::from(keys[i].as_str())))
                    {
                        Some(entry) => sizes[i] = bytes(entry.size),
                        None => not_found.push(i),
                    }
                }
            } else {
                let mut files = self
                    .files
                    .range((Arc::clone(&snapshot), Arc::from(""))..)
                    .take_while(|((of, _), _)| *of == snapshot)
                    .peekable();
                for i in others {
                    let key = keys[i].as_str();
                    while files
                        .next_if(|((_, path), _)| path.as_ref() < key)
                        .is_some()
                    {}
                    match files.peek() {
                        Some(((_, path), entry)) if path.as_ref() == key => {
                            sizes[i] = bytes(entry.size);
                        }
                        _ => not_found.push(i),
                    }
                }
            }
            others = not_found;
        }
        if others.is_empty() {
            return sizes;
        }
        let mut objects: BTreeMap<String, u64> = self
            .object_delete_files()
            .map(|dv| (self.delete_file_key(dv), bytes(dv.size)))
            .collect();
        for blob in self.blob_refs() {
            if let Some(key) = blob.key() {
                objects.insert(key.to_string(), blob.len);
            }
        }
        for i in others {
            sizes[i] = objects.get(keys[i].as_str()).copied().unwrap_or(0);
        }
        sizes
    }

    /// A copy of what [`Self::live_key_sizes`] and [`Self::live_keys`] read, and
    /// nothing else: each map shares its structure, so the copy costs nothing
    /// per file. Every field is named, so a new one is copied here if one of
    /// them reads it.
    fn sizing_copy(&self) -> Self {
        let Self {
            path,
            path_is_relative,
            current_snapshot_id,
            groups,
            files,
            delete_files,
            schema,
            stats,
            pk_index,
            cold,
            name: _,
            primary_key_json: _,
            on_conflict_json: _,
            partition_column: _,
            vortex_config_json: _,
            seq: _,
            index_runs: _,
            inlined_data: _,
            inlined_deletes: _,
            insert_records: _,
            pending_write_back: _,
            partitions: _,
            partition_spec: _,
            retired: _,
            unsketched: _,
            replaced: _,
            snapshot_departures: _,
        } = self;
        Self {
            path: path.clone(),
            path_is_relative: *path_is_relative,
            current_snapshot_id: current_snapshot_id.clone(),
            groups: groups.clone(),
            files: files.clone(),
            delete_files: delete_files.clone(),
            schema: schema.clone(),
            stats: stats.clone(),
            pk_index: pk_index.clone(),
            cold: cold.clone(),
            ..Self::default()
        }
    }

    /// The schema, table statistics, NDV sketches and PK index, including
    /// references carried inline or stored by digest.
    pub fn table_blobs(&self) -> impl Iterator<Item = &ObjRef> {
        self.schema
            .iter()
            .chain(
                self.stats
                    .iter()
                    .flat_map(|s| std::iter::once(&s.blob).chain(&s.ndv)),
            )
            .chain(self.pk_index.iter().map(|(_, index)| index))
    }

    /// Deletion vectors with an object to read or retire.
    pub fn object_delete_files(&self) -> impl Iterator<Item = &DvEntry> {
        self.delete_files.values().filter(|dv| dv.inline.is_none())
    }

    /// The paths of the data files of the live snapshots.
    pub fn live_data_keys(&self) -> impl Iterator<Item = &str> {
        self.live_file_entries().map(|((_, path), _)| path.as_ref())
    }

    /// The live data files by path, with the snapshot that holds each. This is
    /// the design's live-file collection.
    #[must_use]
    pub fn live_files(&self) -> BTreeMap<&str, (&str, &FileEntry)> {
        self.live_file_entries()
            .map(|((snapshot, path), entry)| (path.as_ref(), (snapshot.as_ref(), &**entry)))
            .collect()
    }

    fn live_file_entries(&self) -> impl Iterator<Item = (&FileKey, &Arc<FileEntry>)> {
        let live = self.live_snapshots();
        self.files
            .iter()
            .filter(move |((snapshot, _), _)| live.contains(snapshot.as_ref()))
    }

    /// The names (last path segment) of the data files a scan can read, or may
    /// once their snapshot goes live: every snapshot's manifest rows (a
    /// compaction records its new snapshot's manifest before the snapshot goes
    /// live), the entries replaced snapshots keep, every deletion vector, and
    /// `in_flight`, the files a write of the caller's process holds
    /// uncommitted. A retired file that only the retired set names is not
    /// among them.
    #[must_use]
    pub fn readable_file_names<'a>(
        &'a self,
        in_flight: impl IntoIterator<Item = &'a str>,
    ) -> std::collections::HashSet<&'a str> {
        self.files
            .keys()
            .map(|(_, path)| file_name(path))
            .chain(
                self.replaced
                    .values()
                    .flat_map(|delta| delta.own.keys().map(|path| file_name(path))),
            )
            .chain(self.delete_files.values().map(|dv| file_name(&dv.path)))
            .chain(in_flight)
            .collect()
    }

    /// [`Self::readable_file_names`] and the retired files not yet forgotten:
    /// the files not yet deleted. A file not among them is gone.
    #[must_use]
    pub fn undeleted_file_names<'a>(
        &'a self,
        in_flight: impl IntoIterator<Item = &'a str>,
    ) -> std::collections::HashSet<&'a str> {
        let mut names = self.readable_file_names(in_flight);
        names.extend(self.retired.keys().map(|key| file_name(key)));
        names
    }

    /// The keys of the objects of the registered index runs
    /// ([`index_run_key`]).
    pub fn registered_run_keys(&self) -> impl Iterator<Item = String> + '_ {
        self.index_runs
            .keys()
            .map(|(key, name)| index_run_key(key, name))
    }

    /// The registered full-text runs of which no covered data file is in
    /// `readable` ([`Self::readable_file_names`]), by `(index_key, run_name)`.
    /// A run whose coverage is not recorded is never among them, and neither
    /// is a run with one covered file still readable.
    pub fn full_text_runs_covering_none<'a>(
        &'a self,
        readable: &'a std::collections::HashSet<&str>,
    ) -> impl Iterator<Item = (&'a str, &'a str)> + 'a {
        self.index_runs
            .iter()
            .filter(|((key, _), _)| is_full_text_index_key(key))
            .filter_map(move |((key, name), run)| {
                let covers = run.covers.as_ref()?;
                covers
                    .keys()
                    .iter()
                    .all(|file| !readable.contains(file_name(file)))
                    .then_some((key.as_str(), name.as_str()))
            })
    }

    /// The registered full-text runs whose coverage is not recorded, with
    /// their sizes: runs registered before coverage was kept.
    pub fn full_text_runs_without_coverage(&self) -> impl Iterator<Item = (&str, &str, u64)> {
        self.index_runs
            .iter()
            .filter(|((key, _), run)| is_full_text_index_key(key) && run.covers.is_none())
            .map(|((key, name), run)| (key.as_str(), name.as_str(), run.size))
    }
}

/// The last segment of a table-relative key.
fn file_name(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

/// The state of every table one metastore holds, plus source positions.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct DatasetState {
    pub tables: SharedMap<String, TableState>,
    pub positions: SharedMap<(String, String), Vec<u8>>,
    /// Tables an unconverted mutation touched: their state here is unknown.
    pub unknown: BTreeSet<String>,
    /// Unresolved transactions across datasets, by id.
    pub prepared: SharedMap<String, Prepared>,
}

/// A transaction's `Prepare` on this dataset, held until its `Resolve`.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Prepared {
    /// The tables it reserves.
    pub footprint: BTreeSet<String>,
    /// Its actions, as an encoded [`Record`], applied by a `Resolve` that commits.
    pub actions: Vec<u8>,
}

impl Prepared {
    /// The prepared actions.
    ///
    /// # Errors
    ///
    /// Returns [`ApplyError`] when the stored record does not decode.
    pub fn record(&self, txn: &str) -> Result<Record> {
        Record::decode(self.actions.as_slice()).map_err(|error| ApplyError::Guard {
            action: "Resolve",
            table_id: txn.to_string(),
            guard: format!("prepared actions decode: {error}"),
        })
    }
}

/// Whether this build can read an inline deletion vector's deletes: its
/// encoding is one it knows. The payload itself is checked when it is read.
fn known_inline_deletes(deletes: &InlineDeletes) -> bool {
    matches!(
        InlineDeletesEncoding::try_from(deletes.encoding),
        Ok(InlineDeletesEncoding::SortedKeys | InlineDeletesEncoding::SortedPositions)
    )
}

/// The action that adds `files` to `table_id`: `AddInlineDeleteFiles` for
/// vectors carried inline, `AddDeleteFiles` for vectors in objects. The files
/// must all be of one form.
#[must_use]
pub fn add_delete_files_action(table_id: &str, files: Vec<DvEntry>, inline: bool) -> Action {
    let added = crate::proto::AddDeleteFiles {
        table_id: table_id.to_string(),
        files,
    };
    Action::new(if inline {
        Kind::AddInlineDeleteFiles(added)
    } else {
        Kind::AddDeleteFiles(added)
    })
}

/// The recorded [`Select`] value `select` of `action`. One this build does not
/// know is refused: read as another, it would remove other rows than recorded.
fn known_select(action: &'static str, table_id: &str, select: i32) -> Result<Select> {
    Select::try_from(select).map_err(|_| ApplyError::UnknownSelect {
        action,
        table_id: table_id.to_string(),
        select,
    })
}

fn selects(select_kind: Select, ids: &[String], id: &str) -> bool {
    match select_kind {
        Select::All => true,
        Select::Listed => ids.iter().any(|candidate| candidate == id),
        Select::AllExcept => !ids.iter().any(|candidate| candidate == id),
    }
}

impl DatasetState {
    /// Restate, as `AddFilesFrom`, each `AddFiles` of `actions` that shares
    /// files with its table's current snapshot, when that is smaller: the
    /// shared files are named by the current snapshot rather than repeated.
    /// `actions` must be the next record this state applies. Each is encoded
    /// against the actions before it applied in order to a copy, and checked
    /// to resolve to exactly its files there. A record applies with steps of
    /// its own around its actions (it restores the rows of a replaced snapshot
    /// it writes before any action), so the restated record is then applied
    /// as a record beside the one as written, and kept only if every table it
    /// carries in ends exactly the same; otherwise `actions` is unchanged.
    pub fn carry_files(&self, actions: &mut [Action]) {
        let _ = self.carry_files_applied(actions);
    }

    /// The state `actions` leave applied to a copy of this one as the next
    /// record, restated first as [`Self::carry_files`] does when `carry`. This
    /// state is unchanged either way, so the work can run away from it and the
    /// result replace it. Restating applies the record to copies already, so
    /// when it does, one of those is the result.
    ///
    /// # Errors
    ///
    /// Returns [`ApplyError`] when the record is refused.
    pub fn applied(&self, actions: &mut [Action], carry: bool) -> Result<Self> {
        if carry && let Some(state) = self.carry_files_applied(actions) {
            return Ok(state);
        }
        let mut state = self.clone();
        state.apply_actions(actions)?;
        Ok(state)
    }

    /// [`Self::applied`] for a record this writer builds now: besides the
    /// guards every reader runs, a deletion vector it adds must name a data
    /// file the result holds live. A position delete is planned against the
    /// files a scan listed; a compaction committed in place since then
    /// retired the file it names, and its rows are in the compaction's
    /// outputs, so the delete must be planned again. The check runs only
    /// here, never on replay: a record already in the log, or a checkpoint
    /// that keeps a vector whose file has gone, applies as before.
    ///
    /// # Errors
    ///
    /// Returns [`ApplyError`] when the record is refused, and
    /// [`ApplyError::Lost`] when a deletion vector names no live data file.
    pub fn applied_written(&self, actions: &mut [Action], carry: bool) -> Result<Self> {
        let state = self.applied(actions, carry)?;
        state.check_written_deletes(actions)?;
        // A `Prepare`'s actions apply at its `Resolve`, which must then commit,
        // so they are checked now: the tables they change stay reserved until
        // then, so what holds now holds there.
        for action in actions.iter() {
            let Some(Kind::Prepare(prepare)) = &action.kind else {
                continue;
            };
            // `applied` already refused a `Prepare` whose record does not
            // decode; refuse it here too rather than skip its check.
            let record =
                Record::decode(prepare.actions.as_slice()).map_err(|error| ApplyError::Guard {
                    action: "Prepare",
                    table_id: prepare.txn.clone(),
                    guard: format!("prepared actions decode: {error}"),
                })?;
            // The check reads only the vectors a record adds.
            if !record.actions.iter().any(|action| {
                matches!(
                    action.kind,
                    Some(Kind::AddDeleteFiles(_) | Kind::AddInlineDeleteFiles(_))
                )
            }) {
                continue;
            }
            // Built as `prepare` builds its own, so both apply the same steps.
            let mut scratch = DatasetState::default();
            for table_id in &prepare.footprint {
                if let Some(table) = state.tables.get(table_id) {
                    scratch.tables.insert(table_id.clone(), table.clone());
                    if state.unknown.contains(table_id) {
                        scratch.unknown.insert(table_id.clone());
                    }
                }
            }
            scratch.apply_actions(&record.actions)?;
            scratch.check_written_deletes(&record.actions)?;
        }
        Ok(state)
    }

    /// The check [`Self::applied_written`] adds, on the state `actions` left.
    fn check_written_deletes(&self, actions: &[Action]) -> Result<()> {
        let mut live_names: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for action in actions {
            let Some(Kind::AddDeleteFiles(added) | Kind::AddInlineDeleteFiles(added)) =
                &action.kind
            else {
                continue;
            };
            let Some(table) = self.tables.get(&added.table_id) else {
                continue;
            };
            let live = table.live_snapshots();
            for dv in &added.files {
                let Some(source) = dv.source.as_deref() else {
                    continue;
                };
                // A later action of the record removed it. Vectors are kept by
                // their id, so the lookup by id decides it unless the record
                // stored this one under another key.
                let kept = table
                    .delete_files
                    .get(&dv.id)
                    .is_some_and(|kept| kept.path == dv.path)
                    || table.delete_files.values().any(|kept| kept.path == dv.path);
                if !kept {
                    continue;
                }
                // A source is usually a live snapshot's file under a suffix of its
                // path; only one that is not costs a pass over the table's files,
                // which then compares file names alone.
                let mut suffixes = std::iter::once(source)
                    .chain(source.match_indices('/').map(|(at, _)| &source[at + 1..]));
                if suffixes.any(|suffix| {
                    let path: Arc<str> = Arc::from(suffix);
                    live.iter().any(|snapshot| {
                        table
                            .files
                            .contains_key(&(Arc::from(*snapshot), Arc::clone(&path)))
                    })
                }) {
                    continue;
                }
                let names = live_names
                    .entry(added.table_id.as_str())
                    .or_insert_with(|| {
                        table
                            .files
                            .keys()
                            .filter(|(snapshot, _)| live.contains(snapshot.as_ref()))
                            .map(|(_, path)| file_name(path))
                            .collect()
                    });
                if !names.contains(file_name(source)) {
                    return LostSnafu {
                        action: action.name(),
                        table_id: added.table_id.clone(),
                        guard: format!(
                            "the data file {} that deletion vector {} deletes from is no longer live: a compaction replaced it",
                            file_name(source),
                            dv.path
                        ),
                    }
                    .fail();
                }
            }
        }
        Ok(())
    }

    /// [`Self::carry_files`], returning the state `actions`, as they are left,
    /// make applied as one record, when restating built it.
    fn carry_files_applied(&self, actions: &mut [Action]) -> Option<Self> {
        // Only an `AddFiles` is restated. A record without one is applied
        // once, by the caller, instead of copied and applied here to find
        // nothing to restate: a record that adds inline rows carries their
        // payload, which each apply hashes and copies.
        if !actions
            .iter()
            .any(|action| matches!(action.kind, Some(Kind::AddFiles(_))))
        {
            return None;
        }
        let mut restated = actions.to_vec();
        let mut working = self.clone();
        let mut tables = BTreeSet::new();
        for action in &mut restated {
            if let Some(Kind::AddFiles(add)) = &action.kind
                && let Some(carried) = working.carried(add)
            {
                tables.insert(add.table_id.clone());
                // Applied as written, which is how the copy carries on.
                let written = std::mem::replace(action, Action::new(Kind::AddFilesFrom(carried)));
                working.apply_action(&written).ok()?;
                continue;
            }
            working.apply_action(action).ok()?;
        }
        if tables.is_empty() {
            return None;
        }
        let (mut written, mut carried) = (self.clone(), self.clone());
        written.apply_actions(actions).ok()?;
        carried.apply_actions(&restated).ok()?;
        if tables
            .iter()
            .all(|table| written.tables.get(table) == carried.tables.get(table))
        {
            actions.clone_from_slice(&restated);
            return Some(carried);
        }
        Some(written)
    }

    fn carried(&self, add: &crate::proto::AddFiles) -> Option<crate::proto::SnapshotDelta> {
        if add.upsert || add.files.len() < 2 {
            return None;
        }
        let table = self.tables.get(&add.table_id)?;
        let source = table.current_snapshot_id.as_str();
        if source.is_empty() || source == add.snapshot_id {
            return None;
        }
        let from = table.snapshot_manifest(source)?;
        let files: crate::snapshots::Manifest = add
            .files
            .iter()
            .map(|file| (Arc::from(file.path.as_str()), Arc::new(file.clone())))
            .collect();
        if files.len() != add.files.len() {
            return None;
        }
        let delta = crate::snapshots::SnapshotDelta::between(&files, &from, Arc::from(source), 0);
        if delta.resolve(&from) != files {
            return None;
        }
        let carried = delta.to_proto(&add.table_id, &add.snapshot_id);
        (carried.encoded_len() < add.encoded_len()).then_some(carried)
    }

    fn table(&mut self, action: &'static str, table_id: &str) -> Result<&mut TableState> {
        self.tables
            .get_mut(table_id)
            .ok_or_else(|| ApplyError::NoTable {
                action,
                table_id: table_id.to_string(),
            })
    }

    /// Applies every action of `record`, in order, or none of them.
    ///
    /// # Errors
    ///
    /// Returns [`ApplyError`] when a guard fails; the state is then unchanged.
    pub fn apply(&mut self, record: &Record) -> Result<()> {
        // Keep the prior value of only what the record can change, so a failed
        // guard restores it without copying the tables it does not touch.
        let mut tables = BTreeMap::new();
        let mut positions = BTreeMap::new();
        let mut creates = false;
        let mut transactions = false;
        // A committing `Resolve` changes what its `Prepare` holds.
        let mut resolved = Vec::new();
        for action in &record.actions {
            if let Some(Kind::Resolve(a)) = &action.kind
                && a.commit
                && let Some(prepared) = self.prepared.get(&a.txn)
                && let Ok(inner) = prepared.record(&a.txn)
            {
                resolved.extend(inner.actions);
            }
        }
        for action in record.actions.iter().chain(&resolved) {
            if let Some(table_id) = action.table_id() {
                tables
                    .entry(table_id.to_string())
                    .or_insert_with(|| self.tables.get(table_id).cloned());
            }
            match &action.kind {
                Some(Kind::AdvanceSourcePosition(a)) => {
                    let key = (a.source.clone(), a.partition.clone());
                    let prior = self.positions.get(&key).cloned();
                    positions.entry(key).or_insert(prior);
                }
                Some(Kind::CreateTable(_) | Kind::DropTable(_) | Kind::Unconverted(_)) => {
                    creates = true;
                }
                Some(Kind::Prepare(_) | Kind::Resolve(_)) => transactions = true,
                _ => {}
            }
        }
        let unknown = creates.then(|| self.unknown.clone());
        let prepared = transactions.then(|| self.prepared.clone());
        if let Err(error) = self.apply_actions(&record.actions) {
            for (table_id, prior) in tables {
                match prior {
                    Some(table) => self.tables.insert(table_id, table),
                    None => self.tables.remove(&table_id),
                };
            }
            for (key, prior) in positions {
                match prior {
                    Some(position) => self.positions.insert(key, position),
                    None => self.positions.remove(&key),
                };
            }
            if let Some(unknown) = unknown {
                self.unknown = unknown;
            }
            if let Some(prepared) = prepared {
                self.prepared = prepared;
            }
            return Err(error);
        }
        Ok(())
    }

    /// Applies every action of `record` in order, without keeping what it
    /// changes: the cost is that of the actions alone, whatever the state's size.
    ///
    /// # Errors
    ///
    /// Returns [`ApplyError`] when a guard fails. The state then holds some of
    /// the actions before the failing one (a run of `RetireFiles` applies as
    /// one) and no longer matches any committed state: the caller must
    /// discard it and rebuild from the log.
    pub fn apply_in_place(&mut self, record: &Record) -> Result<()> {
        self.apply_actions(&record.actions)
    }

    /// Applies `actions` as one record: each in order, then retires every key
    /// that was live before the record and is not after it, in each table whose
    /// live set the record can shrink. A record that makes a retired key live
    /// again is refused.
    fn apply_actions(&mut self, actions: &[Action]) -> Result<()> {
        let before = self.live_keys_before(actions);
        // What the sizes of the data files and deletion vectors the record
        // retires are read from, as it was.
        let sized_before: BTreeMap<String, TableState> = before
            .iter()
            .filter(|(_, (_, live))| matches!(live, LiveBefore::Keys(_)))
            .filter_map(|(id, _)| {
                self.tables
                    .get(id)
                    .map(|table| (id.clone(), table.sizing_copy()))
            })
            .collect();
        let resolved = self.resolved_actions(actions);
        let sketches = SketchChanges::of(actions.iter().chain(&resolved));
        self.refuse_forgetting_changed_snapshots(actions, &resolved)?;
        let restored = self.restore_changed_rows(actions, &resolved)?;
        let snapshots_before = self.snapshots_before(actions, &resolved);
        let mut rest = actions;
        while let Some((action, after)) = rest.split_first() {
            // A run of `RetireFiles` for one table applies as one: retiring a
            // key changes no live set, so each key is checked against the same
            // one, built once. A paged root states each retired key apart.
            if let Some(Kind::RetireFiles(first)) = &action.kind {
                let run = after
                    .iter()
                    .take_while(|next| {
                        matches!(&next.kind, Some(Kind::RetireFiles(k)) if k.table_id == first.table_id)
                    })
                    .count();
                if run > 0 {
                    let files = std::iter::once(action)
                        .chain(&after[..run])
                        .filter_map(|a| match &a.kind {
                            Some(Kind::RetireFiles(k)) => Some(k.files.iter().cloned()),
                            _ => None,
                        })
                        .flatten()
                        .collect();
                    self.apply_action(&Action::new(Kind::RetireFiles(
                        crate::proto::RetiredFiles {
                            table_id: first.table_id.clone(),
                            files,
                        },
                    )))?;
                    rest = &after[run..];
                    continue;
                }
            }
            self.apply_action(action)?;
            rest = after;
        }
        let none = BTreeMap::new();
        for (table_id, (files, replaced, live)) in snapshots_before {
            if self.unknown.contains(&table_id) {
                continue;
            }
            if let Some(table) = self.tables.get_mut(&table_id) {
                let restored = restored.get(&table_id).unwrap_or(&none);
                table
                    .keep_replaced(&files, &replaced, &live, restored)
                    .map_err(|snapshot| ApplyError::Guard {
                        action: actions
                            .iter()
                            .chain(&resolved)
                            .find(|action| {
                                action.table_id() == Some(table_id.as_str())
                                    && matches!(
                                        action.kind,
                                        Some(Kind::SetGroup(_) | Kind::SetCurrentSnapshot(_))
                                    )
                            })
                            .map_or("SetGroup", Action::name),
                        table_id: table_id.clone(),
                        guard: format!("replaced snapshot {snapshot} made live does not resolve"),
                    })?;
            }
        }
        for (table_id, (action, live_before)) in before {
            if self.unknown.contains(&table_id) {
                continue;
            }
            let Some(table) = self.tables.get_mut(&table_id) else {
                continue;
            };
            match live_before {
                LiveBefore::Keys(live_before) => {
                    let live_after = table.live_keys();
                    table.refuse_retired(action, &table_id, &live_after)?;
                    sketches.apply(&table_id, table, &live_before, &live_after);
                    let left: Vec<&String> = live_before.difference(&live_after).collect();
                    if !left.is_empty() {
                        let sizes = sized_before.get(&table_id).map_or_else(
                            || vec![0; left.len()],
                            |before| before.live_key_sizes(&left),
                        );
                        for (key, size) in left.into_iter().zip(sizes) {
                            table.retired.insert(key.clone(), size);
                        }
                    }
                }
                LiveBefore::Replaced(before) => {
                    let keys = ReplacedKeys::between(&before.table, table);
                    // Only a key it made live can be: a key is retired once it
                    // is live nowhere. A statistics record does not look for a
                    // file with the name of the blob it retires, but blobs and
                    // files are never named alike.
                    table.refuse_retired(action, &table_id, &keys.entered)?;
                    sketches.apply_replaced(&table_id, table, &before.unsketched, &keys);
                    let sizes = before
                        .table
                        .live_key_sizes(&keys.left.iter().collect::<Vec<_>>());
                    for (key, size) in keys.left.into_iter().zip(sizes) {
                        table.retired.insert(key, size);
                    }
                }
                LiveBefore::Blobs(blobs, data) => {
                    let live_after = table.blob_keys().map(str::to_string).collect();
                    table.refuse_retired(action, &table_id, &live_after)?;
                    sketches.apply_sketched(&table_id, table);
                    for (key, len) in blobs {
                        if !live_after.contains(&key) {
                            let size = data.size(&key).unwrap_or(len);
                            table.retired.insert(key, size);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// The live keys, before `actions` apply, of every table one of them can
    /// take a file out of the live set of, or bring a whole snapshot into it,
    /// with the first such action's name. The actions of a `Resolve` that
    /// commits count as the record's own. A table whose actions change only
    /// its blob references (a statistics record) has [`LiveBefore::Blobs`]: its
    /// blob keys and its data files as they were, since its data files and
    /// deletion vectors keep their liveness and the record need not list every
    /// key. One whose live files only `ReplaceFiles` changes has
    /// [`LiveBefore::Replaced`], unless the record also creates, drops or
    /// states retired files of it, or prepares or resolves a transaction. Any
    /// other table has [`LiveBefore::Keys`].
    fn live_keys_before(&self, actions: &[Action]) -> BTreeMap<String, (&'static str, LiveBefore)> {
        let mut resolved = Vec::new();
        for action in actions {
            if let Some(Kind::Resolve(a)) = &action.kind
                && a.commit
                && let Some(prepared) = self.prepared.get(&a.txn)
                && let Ok(inner) = prepared.record(&a.txn)
            {
                resolved.extend(inner.actions);
            }
        }
        // Per table: the first action that changes its live set, and how much
        // of it the record can change.
        let mut changed: BTreeMap<&str, (&'static str, LiveChange)> = BTreeMap::new();
        // Tables whose live keys the record can change beside `ReplaceFiles`.
        let mut others: BTreeSet<&str> = BTreeSet::new();
        let mut transaction = false;
        for action in actions.iter().chain(&resolved) {
            let changes_files = matches!(
                action.kind,
                Some(
                    Kind::SetCurrentSnapshot(_)
                        | Kind::SetGroup(_)
                        | Kind::RemoveGroups(_)
                        | Kind::RemoveFiles(_)
                )
            ) || matches!(&action.kind, Some(Kind::RemoveDeleteFiles(a)) if a.select != Select::Listed as i32 || !a.ids.is_empty());
            let replaces_files = matches!(action.kind, Some(Kind::ReplaceFiles(_)));
            // Each replaces or drops a blob reference.
            let changes_blobs = matches!(
                action.kind,
                Some(
                    Kind::SetSchema(_)
                        | Kind::SetTableStats(_)
                        | Kind::ClearTableStats(_)
                        | Kind::SetPkIndex(_)
                        | Kind::ClearPkIndex(_)
                        | Kind::AddColdFiles(_)
                        | Kind::ClearColdFiles(_)
                        | Kind::ClearColdStats(_)
                )
            );
            let change = if changes_files {
                Some(LiveChange::Any)
            } else if replaces_files {
                Some(LiveChange::Replaced)
            } else {
                changes_blobs.then_some(LiveChange::Blobs)
            };
            if let (Some(change), Some(table_id)) = (change, action.table_id()) {
                let most = &mut changed.entry(table_id).or_insert((action.name(), change)).1;
                *most = change.max(*most);
            }
            match &action.kind {
                Some(Kind::CreateTable(_) | Kind::DropTable(_) | Kind::RetireFiles(_)) => {
                    others.extend(action.table_id());
                }
                Some(Kind::Prepare(_) | Kind::Resolve(_)) => transaction = true,
                _ => {}
            }
        }
        changed
            .into_iter()
            .map(|(table_id, (action, change))| {
                let table = self.tables.get(table_id);
                let live = if change == LiveChange::Replaced
                    && !transaction
                    && !others.contains(table_id)
                    && let Some(table) = table
                {
                    LiveBefore::Replaced(Box::new(BeforeReplace {
                        table: table.sizing_copy(),
                        unsketched: table.unsketched.clone(),
                    }))
                } else if change > LiveChange::Blobs {
                    LiveBefore::Keys(table.map_or_default(TableState::live_keys))
                } else {
                    let blobs = table.map_or_default(|table| {
                        table
                            .blob_refs()
                            .filter_map(|blob| blob.key().map(|key| (key.to_string(), blob.len)))
                            .collect()
                    });
                    let data = table.map_or_else(
                        || LiveData {
                            current_snapshot_id: String::new(),
                            groups: SharedMap::default(),
                            files: DataFiles::default(),
                        },
                        LiveData::of,
                    );
                    LiveBefore::Blobs(blobs, data)
                };
                (table_id.to_string(), (action, live))
            })
            .collect()
    }

    /// The actions of each prepared transaction `actions` commit.
    fn resolved_actions(&self, actions: &[Action]) -> Vec<Action> {
        let mut resolved = Vec::new();
        for action in actions {
            if let Some(Kind::Resolve(a)) = &action.kind
                && a.commit
                && let Some(prepared) = self.prepared.get(&a.txn)
                && let Ok(inner) = prepared.record(&a.txn)
            {
                resolved.extend(inner.actions);
            }
        }
        resolved
    }

    /// Refuses a record that forgets a retired file of a kept snapshot it also
    /// changes or makes live, or of one resolving through such a file: the
    /// forget drops that snapshot, so the record would keep it without the
    /// file, or make it live with no manifest. Taken on the state before the
    /// record, so the snapshots the record restores as rows count too.
    fn refuse_forgetting_changed_snapshots(
        &self,
        actions: &[Action],
        resolved: &[Action],
    ) -> Result<()> {
        let mut forgets: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        let mut retires: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for action in actions.iter().chain(resolved) {
            match &action.kind {
                Some(Kind::ForgetRetired(a)) => forgets
                    .entry(a.table_id.as_str())
                    .or_default()
                    .extend(a.keys.iter().map(String::as_str)),
                Some(Kind::RetireFiles(a)) => retires
                    .entry(a.table_id.as_str())
                    .or_default()
                    .extend(a.files.iter().map(|f| f.key.as_str())),
                _ => {}
            }
        }
        if forgets.is_empty() {
            return Ok(());
        }
        let mut changed = self.replaced_to_restore(actions, resolved);
        for action in actions.iter().chain(resolved) {
            let (table_id, snapshot) = match &action.kind {
                Some(Kind::SetGroup(a)) => (&a.table_id, &a.snapshot_id),
                Some(Kind::SetCurrentSnapshot(a)) => (&a.table_id, &a.snapshot_id),
                Some(Kind::SetSnapshotDelta(a)) => (&a.table_id, &a.snapshot_id),
                _ => continue,
            };
            changed
                .entry(table_id.clone())
                .or_insert_with(|| (action.name(), BTreeSet::new()))
                .1
                .insert(Arc::from(snapshot.as_str()));
        }
        for (table_id, keys) in forgets {
            let (Some(table), Some((_, changed))) =
                (self.tables.get(table_id), changed.get(table_id))
            else {
                continue;
            };
            let retired_here = retires.get(table_id);
            let keys: BTreeSet<&str> = keys
                .into_iter()
                .filter(|key| {
                    table.retired.contains_key(*key)
                        || retired_here.is_some_and(|r| r.contains(key))
                })
                .collect();
            let dropped = table.forgotten_with(&keys);
            // A delta the record sets is not in the state yet: it names a key
            // itself, or resolves through a snapshot the forget drops.
            let set_delta = actions
                .iter()
                .chain(resolved)
                .find_map(|action| match &action.kind {
                    Some(Kind::SetSnapshotDelta(d))
                        if d.table_id == table_id
                            && (dropped.contains(d.successor.as_str())
                                || d.own.iter().any(|e| keys.contains(e.path.as_str()))) =>
                    {
                        Some(d.snapshot_id.as_str())
                    }
                    _ => None,
                });
            if let Some(snapshot) = set_delta.or_else(|| {
                changed
                    .iter()
                    .find(|s| dropped.contains(*s))
                    .map(AsRef::as_ref)
            }) {
                return GuardSnafu {
                    action: "ForgetRetired",
                    table_id: table_id.to_string(),
                    guard: format!(
                        "snapshot {snapshot}, which the record changes, names no file it forgets"
                    ),
                }
                .fail();
            }
        }
        Ok(())
    }

    /// By table, the first action asking for a restore and the kept replaced
    /// snapshots [`Self::restore_changed_rows`] restores.
    fn replaced_to_restore<'a>(
        &self,
        actions: &'a [Action],
        resolved: &'a [Action],
    ) -> BTreeMap<String, (&'static str, BTreeSet<Arc<str>>)> {
        let mut wanted: BTreeMap<String, (&'static str, BTreeSet<Arc<str>>)> = BTreeMap::new();
        for action in actions.iter().chain(resolved) {
            let (table_id, snapshots): (&str, Vec<Arc<str>>) = match &action.kind {
                Some(Kind::AddFiles(a)) => (&a.table_id, vec![Arc::from(a.snapshot_id.as_str())]),
                Some(Kind::AddFilesFrom(d)) => {
                    (&d.table_id, vec![Arc::from(d.snapshot_id.as_str())])
                }
                Some(Kind::RemoveFiles(a)) if a.select == Select::Listed as i32 => (
                    &a.table_id,
                    a.snapshot_ids
                        .iter()
                        .map(|s| Arc::from(s.as_str()))
                        .collect(),
                ),
                Some(Kind::RemoveFiles(a)) if a.select == Select::AllExcept as i32 => {
                    let Some(table) = self.tables.get(&a.table_id) else {
                        continue;
                    };
                    let removed: BTreeSet<&str> = table
                        .replaced
                        .keys()
                        .map(AsRef::as_ref)
                        .filter(|s| selects(Select::AllExcept, &a.snapshot_ids, s))
                        .collect();
                    (&a.table_id, table.resolving_through(&removed))
                }
                _ => continue,
            };
            wanted
                .entry(table_id.to_string())
                .or_insert_with(|| (action.name(), BTreeSet::new()))
                .1
                .extend(snapshots);
        }
        wanted
    }

    /// Restores, as rows, the manifest of every kept replaced snapshot one of
    /// `actions` adds files to or removes listed files of, and of every one a
    /// removal of all snapshots' files but some excludes while it resolves
    /// through a removed one, before any of them apply: the record then changes
    /// the manifest the snapshot resolves to, or keeps it. Returns them by
    /// table.
    fn restore_changed_rows(
        &mut self,
        actions: &[Action],
        resolved: &[Action],
    ) -> Result<BTreeMap<String, BTreeMap<Arc<str>, u64>>> {
        let wanted = self.replaced_to_restore(actions, resolved);
        let mut restored = BTreeMap::new();
        for (table_id, (action, snapshots)) in wanted {
            let Some(table) = self.tables.get_mut(&table_id) else {
                continue;
            };
            let rows = table
                .restore_rows(snapshots.iter().map(AsRef::as_ref))
                .map_err(|snapshot| ApplyError::Guard {
                    action,
                    table_id: table_id.clone(),
                    guard: format!("replaced snapshot {snapshot} does not resolve"),
                })?;
            if !rows.is_empty() {
                restored.insert(table_id, rows);
            }
        }
        Ok(restored)
    }

    /// The files, kept deltas and live snapshots, before `actions` apply, of
    /// every existing table one of them can change a snapshot's manifest in, or
    /// take a snapshot out of the live set of. The copies share the state's
    /// maps, so they cost nothing until the actions change them.
    #[expect(
        clippy::type_complexity,
        reason = "one tuple per table, consumed right after the actions apply"
    )]
    fn snapshots_before(
        &self,
        actions: &[Action],
        resolved: &[Action],
    ) -> BTreeMap<
        String,
        (
            SharedMap<FileKey, Arc<FileEntry>>,
            SharedMap<Arc<str>, Arc<crate::snapshots::SnapshotDelta>>,
            BTreeSet<Arc<str>>,
        ),
    > {
        let mut before = BTreeMap::new();
        // A table a record drops or creates is another table after it: none of
        // the one before departs into it.
        let recreated: BTreeSet<&str> = actions
            .iter()
            .chain(resolved)
            .filter(|action| matches!(action.kind, Some(Kind::CreateTable(_) | Kind::DropTable(_))))
            .filter_map(Action::table_id)
            .collect();
        for action in actions.iter().chain(resolved) {
            let changes_snapshots = matches!(
                action.kind,
                Some(
                    Kind::SetCurrentSnapshot(_)
                        | Kind::SetGroup(_)
                        | Kind::RemoveGroups(_)
                        | Kind::AddFiles(_)
                        | Kind::AddFilesFrom(_)
                        | Kind::RemoveFiles(_)
                        | Kind::ReplaceFiles(_)
                )
            );
            if let (true, Some(table_id)) = (changes_snapshots, action.table_id())
                && !recreated.contains(table_id)
                && let Some(table) = self.tables.get(table_id)
            {
                before.entry(table_id.to_string()).or_insert_with(|| {
                    (
                        table.files.as_map().clone(),
                        table.replaced.clone(),
                        table.live_snapshots().into_iter().map(Arc::from).collect(),
                    )
                });
            }
        }
        before
    }

    /// [`Kind::ReplaceFiles`]: checks every guard first, then takes the inputs
    /// and the applied deletion vectors out of the current snapshot and adds
    /// the outputs as `AddFiles` would. The record's live-set step retires
    /// what left.
    fn apply_replace_files(&mut self, name: &'static str, a: &ReplaceFiles) -> Result<()> {
        let guard = |guard: String| ApplyError::Guard {
            action: name,
            table_id: a.table_id.clone(),
            guard,
        };
        // What another record changed since the compaction read the table.
        let lost = |guard: String| ApplyError::Lost {
            action: name,
            table_id: a.table_id.clone(),
            guard,
        };
        let table = self.table(name, &a.table_id)?;
        if table.current_snapshot_id != a.snapshot_id {
            return Err(lost(format!(
                "snapshot {} is no longer current: {} is",
                a.snapshot_id, table.current_snapshot_id
            )));
        }
        if a.inputs.is_empty() {
            return Err(guard("the replace names an input".to_string()));
        }
        let snapshot: Arc<str> = Arc::from(a.snapshot_id.as_str());
        let mut input_names = BTreeSet::new();
        for input in &a.inputs {
            if !input_names.insert(file_name(input)) {
                return Err(guard(format!("input {input} is named once")));
            }
        }
        if let Some(output) = a
            .outputs
            .iter()
            .find(|output| input_names.contains(file_name(&output.path)))
        {
            return Err(guard(format!("output {} is not an input", output.path)));
        }
        for input in &a.inputs {
            let key: FileKey = (Arc::clone(&snapshot), Arc::from(input.as_str()));
            if !table.files.contains_key(&key) {
                return Err(lost(format!(
                    "input {input} is no longer a file of snapshot {}",
                    a.snapshot_id
                )));
            }
        }
        // No protected snapshot names an input: the applied vectors retire
        // table-wide, so such a snapshot would lose its deletes. Only the
        // protected snapshots' own files are read, so a table with none pays
        // nothing here; a table with a primary key may compact in place beside
        // some, and pays for the files they hold.
        let protected_input = table
            .groups
            .keys()
            .filter(|group| group.as_str() != a.snapshot_id)
            .find_map(|group| {
                let owner: Arc<str> = Arc::from(group.as_str());
                table
                    .files
                    .range((Arc::clone(&owner), Arc::from(""))..)
                    .take_while(|((file_owner, _), _)| *file_owner == owner)
                    .find(|((_, path), _)| input_names.contains(file_name(path)))
                    .map(|((_, path), _)| (Arc::clone(&owner), Arc::clone(path)))
            });
        if let Some((protected, path)) = protected_input {
            return Err(lost(format!(
                "protected snapshot {protected} now names input {path}"
            )));
        }
        // The deletion vectors on the inputs are exactly the ones the outputs
        // apply: one added after the compaction read its inputs names rows
        // the outputs still hold.
        let on_inputs: BTreeSet<&str> = table
            .delete_files
            .values()
            .filter(|dv| {
                dv.source
                    .as_deref()
                    .is_some_and(|source| input_names.contains(file_name(source)))
            })
            .map(|dv| dv.id.as_str())
            .collect();
        let applied: BTreeSet<&str> = a.applied_deletes.iter().map(String::as_str).collect();
        if on_inputs != applied {
            let unapplied = on_inputs.difference(&applied).next();
            let gone = applied.difference(&on_inputs).next();
            return Err(lost(match (unapplied, gone) {
                (Some(id), _) => {
                    format!(
                        "deletion vector {id} was added to an input after the compaction read it"
                    )
                }
                (None, Some(id)) => {
                    format!("applied deletion vector {id} is no longer on an input")
                }
                (None, None) => "the inputs' deletion vectors changed".to_string(),
            }));
        }
        for input in &a.inputs {
            table
                .files
                .remove(&(Arc::clone(&snapshot), Arc::from(input.as_str())));
        }
        for id in &a.applied_deletes {
            table.delete_files.remove(id);
        }
        self.apply_action(&Action::new(Kind::AddFiles(crate::proto::AddFiles {
            table_id: a.table_id.clone(),
            snapshot_id: a.snapshot_id.clone(),
            files: a.outputs.clone(),
            upsert: false,
        })))
        .map_err(|error| match error {
            ApplyError::Guard {
                table_id, guard, ..
            } => ApplyError::Guard {
                action: name,
                table_id,
                guard,
            },
            other => other,
        })
    }

    #[expect(clippy::too_many_lines, reason = "one arm per action")]
    fn apply_action(&mut self, action: &Action) -> Result<()> {
        let name = action.name();
        let kind = action.kind.as_ref().ok_or(ApplyError::EmptyAction)?;
        if let Some(table_id) = action.table_id()
            && let Some((txn, _)) = self
                .prepared
                .iter()
                .find(|(_, prepared)| prepared.footprint.contains(table_id))
        {
            // The reservation: what a `Prepare` checked must still hold at its
            // `Resolve`, which re-runs no guard.
            return GuardSnafu {
                action: name,
                table_id: table_id.to_string(),
                guard: format!("no unresolved transaction '{txn}' reserves the table"),
            }
            .fail();
        }
        if let Some(table_id) = action.table_id()
            && self.unknown.contains(table_id)
            && !matches!(kind, Kind::CreateTable(_) | Kind::DropTable(_))
        {
            // Its state is already unknown; nothing here can be checked.
            return Ok(());
        }
        match kind {
            Kind::CreateTable(a) => {
                ensure!(
                    !self.tables.contains_key(&a.table_id)
                        && !self.tables.values().any(|t| t.name == a.name),
                    GuardSnafu {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: format!("table id and name '{}' are free", a.name),
                    }
                );
                self.unknown.remove(&a.table_id);
                self.tables.insert(
                    a.table_id.clone(),
                    TableState {
                        name: a.name.clone(),
                        path: a.path.clone(),
                        path_is_relative: a.path_is_relative,
                        schema: a.schema.clone(),
                        primary_key_json: a.primary_key_json.clone(),
                        on_conflict_json: a.on_conflict_json.clone(),
                        partition_column: a.partition_column.clone(),
                        vortex_config_json: a.vortex_config_json.clone(),
                        current_snapshot_id: a.current_snapshot_id.clone(),
                        seq: a.seq,
                        snapshot_departures: a.snapshot_departures,
                        ..TableState::default()
                    },
                );
            }
            Kind::DropTable(a) => {
                self.unknown.remove(&a.table_id);
                self.tables.remove(&a.table_id);
            }
            Kind::SetSchema(a) => self.table(name, &a.table_id)?.schema.clone_from(&a.schema),
            Kind::SetConfig(a) => {
                let table = self.table(name, &a.table_id)?;
                table.vortex_config_json.clone_from(&a.vortex_config_json);
                table.on_conflict_json.clone_from(&a.on_conflict_json);
            }
            Kind::SetCurrentSnapshot(a) => {
                let table = self.table(name, &a.table_id)?;
                if let Some(expected) = &a.expected_previous {
                    ensure!(
                        &table.current_snapshot_id == expected,
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: format!(
                                "current snapshot is {expected}, found {}",
                                table.current_snapshot_id
                            ),
                        }
                    );
                }
                table.current_snapshot_id.clone_from(&a.snapshot_id);
            }
            Kind::AdvanceSeq(a) => {
                let table = self.table(name, &a.table_id)?;
                ensure!(
                    a.to >= table.seq,
                    GuardSnafu {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: format!("seq moves forward from {} to {}", table.seq, a.to),
                    }
                );
                table.seq = a.to;
            }
            Kind::AddFiles(a) => {
                let table = self.table(name, &a.table_id)?;
                let live = table.live_snapshots().contains(a.snapshot_id.as_str());
                let snapshot: Arc<str> = Arc::from(a.snapshot_id.as_str());
                for file in &a.files {
                    let key: FileKey = (Arc::clone(&snapshot), Arc::from(file.path.as_str()));
                    if let Some(partition) = &file.partition {
                        let fields = table.partition_spec.as_ref().map_or(0, |spec| spec.len());
                        ensure!(
                            fields > 0 && partition.values.len() == fields,
                            GuardSnafu {
                                action: name,
                                table_id: a.table_id.clone(),
                                guard: format!(
                                    "file {} of snapshot {} records {} partition values for a \
                                     spec of {fields} fields",
                                    key.1,
                                    key.0,
                                    partition.values.len()
                                ),
                            }
                        );
                    }
                    ensure!(
                        a.upsert || !table.files.contains_key(&key),
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: format!("file {} of snapshot {} is new", key.1, key.0),
                        }
                    );
                    // A snapshot made live later is checked by the record that
                    // makes it live.
                    if live {
                        let file_key = TableState::file_key(&key.1);
                        ensure!(
                            !table.retired.contains_key(&file_key),
                            GuardSnafu {
                                action: name,
                                table_id: a.table_id.clone(),
                                guard: format!("retired file {file_key} is not made live again"),
                            }
                        );
                    }
                    if file.sketch_pending {
                        table.unsketched.insert(TableState::file_key(&key.1));
                    }
                    table.files.insert(
                        key,
                        Arc::new(FileEntry {
                            sketch_pending: false,
                            ..file.clone()
                        }),
                    );
                }
            }
            Kind::AddFilesFrom(d) => {
                // The files are the delta resolved against its source's
                // manifest as it stands now; then exactly `AddFiles`.
                let table = self.table(name, &d.table_id)?;
                let guard = |guard: String| ApplyError::Guard {
                    action: name,
                    table_id: d.table_id.clone(),
                    guard,
                };
                let source = table.snapshot_manifest(&d.successor).ok_or_else(|| {
                    guard(format!(
                        "source snapshot {} of {} resolves",
                        d.successor, d.snapshot_id
                    ))
                })?;
                let delta = crate::snapshots::SnapshotDelta::from_proto(d).ok_or_else(|| {
                    guard(format!("the files of snapshot {} decode", d.snapshot_id))
                })?;
                let files = delta
                    .resolve(&source)
                    .into_values()
                    .map(|file| (*file).clone())
                    .collect();
                self.apply_action(&Action::new(Kind::AddFiles(crate::proto::AddFiles {
                    table_id: d.table_id.clone(),
                    snapshot_id: d.snapshot_id.clone(),
                    files,
                    upsert: false,
                })))?;
            }
            Kind::ReplaceFiles(a) => self.apply_replace_files(name, a)?,
            // Keep the table guard. File statistics come from the file entry or its footer.
            Kind::RetiredSetFileStats(a) | Kind::RetiredRemoveFileStats(a) => {
                self.table(name, &a.table_id)?;
            }
            Kind::RemoveFiles(a) => {
                let table = self.table(name, &a.table_id)?;
                let kind = known_select(name, &a.table_id, a.select)?;
                table
                    .files
                    .retain(|(snapshot, _), _| !selects(kind, &a.snapshot_ids, snapshot));
                // Removing every snapshot's files, or all but some, takes the
                // kept replaced snapshots' manifests too. A listed one was
                // restored to rows before the record.
                if kind != Select::Listed {
                    let gone: Vec<Arc<str>> = table
                        .replaced
                        .keys()
                        .filter(|snapshot| selects(kind, &a.snapshot_ids, snapshot))
                        .cloned()
                        .collect();
                    table.forget_snapshots(gone.iter().map(AsRef::as_ref));
                }
            }
            Kind::SetGroup(a) => {
                let table = self.table(name, &a.table_id)?;
                table.groups.insert(a.snapshot_id.clone(), a.seq);
            }
            Kind::RemoveGroups(a) => {
                let table = self.table(name, &a.table_id)?;
                if a.require_present {
                    ensure!(
                        a.snapshot_ids
                            .iter()
                            .all(|id| table.groups.contains_key(id)),
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: "every replaced protected snapshot is still registered"
                                .to_string(),
                        }
                    );
                }
                let kind = known_select(name, &a.table_id, a.select)?;
                table
                    .groups
                    .retain(|snapshot, _| !selects(kind, &a.snapshot_ids, snapshot));
            }
            Kind::AddDeleteFiles(a) | Kind::AddInlineDeleteFiles(a) => {
                let inline = matches!(kind, Kind::AddInlineDeleteFiles(_));
                let table = self.table(name, &a.table_id)?;
                for file in &a.files {
                    // Each action adds one form only, so a build that does not
                    // know inline vectors refuses every record that has one.
                    ensure!(
                        match &file.inline {
                            None => !inline,
                            Some(deletes) => inline && known_inline_deletes(deletes),
                        },
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: format!(
                                "deletion vector {} is {} in {name}",
                                file.path,
                                if inline {
                                    "inline, with a known encoding,"
                                } else {
                                    "an object"
                                }
                            ),
                        }
                    );
                    let known_format = if inline {
                        INLINE_DELETION_FORMAT
                    } else {
                        DELETION_OBJECT_FORMAT
                    };
                    ensure!(
                        file.format == known_format,
                        UnknownDeletionFormatSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            path: file.path.clone(),
                            format: file.format.clone(),
                        }
                    );
                    // Unique by path: an identical re-add is a no-op that keeps
                    // the first id; a different one is refused.
                    if let Some(existing) =
                        table.delete_files.values().find(|dv| dv.path == file.path)
                    {
                        let same = DvEntry {
                            id: existing.id.clone(),
                            ..file.clone()
                        };
                        ensure!(
                            &same == existing,
                            GuardSnafu {
                                action: name,
                                table_id: a.table_id.clone(),
                                guard: format!(
                                    "deletion vector {} matches the one already registered",
                                    file.path
                                ),
                            }
                        );
                        continue;
                    }
                    ensure!(
                        !table.delete_files.contains_key(&file.id),
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: format!("deletion vector id {} is new", file.id),
                        }
                    );
                    let key = table.delete_file_key(file);
                    ensure!(
                        file.inline.is_some() || !table.retired.contains_key(&key),
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: format!("retired file {key} is not made live again"),
                        }
                    );
                    table.delete_files.insert(file.id.clone(), file.clone());
                }
            }
            Kind::RemoveDeleteFiles(a) => {
                let table = self.table(name, &a.table_id)?;
                let kind = known_select(name, &a.table_id, a.select)?;
                table.delete_files.retain(|id, dv| {
                    let chosen =
                        selects(kind, &a.ids, id) && a.seq_le.is_none_or(|seq_le| dv.seq <= seq_le);
                    !chosen
                });
            }
            Kind::SetTableStats(a) => {
                let table = self.table(name, &a.table_id)?;
                table.stats = Some(TableStats {
                    blob: a.blob.clone().unwrap_or_default(),
                    num_rows: a.num_rows,
                    ndv: a.ndv.clone(),
                    exact: a.exact,
                });
            }
            Kind::ClearTableStats(a) => {
                // The cleared record's sketches held the live files' rows; with
                // them gone, no published sketch does.
                let table = self.table(name, &a.table_id)?;
                table.stats = None;
                let live = table.live_snapshots();
                let keys: Vec<String> = table
                    .files
                    .keys()
                    .filter(|(snapshot, _)| live.contains(snapshot.as_ref()))
                    .map(|(_, path)| TableState::file_key(path))
                    .collect();
                table.unsketched.extend(keys);
            }
            Kind::AddColdFiles(a) => {
                let table = self.table(name, &a.table_id)?;
                for file in &a.files {
                    table.cold.insert(file.url.clone(), file.clone());
                }
            }
            Kind::ClearColdFiles(a) => self.table(name, &a.table_id)?.cold.clear(),
            Kind::ClearColdStats(a) => {
                let cold = &mut self.table(name, &a.table_id)?.cold;
                let urls: Vec<String> = cold.keys().cloned().collect();
                for url in urls {
                    if let Some(file) = cold.get_mut(&url) {
                        file.stats = Some(ObjRef::of(&[]));
                    }
                }
            }
            Kind::SetPkIndex(a) => {
                self.table(name, &a.table_id)?.pk_index =
                    Some((a.snapshot_id.clone(), a.index.clone().unwrap_or_default()));
            }
            Kind::ClearPkIndex(a) => self.table(name, &a.table_id)?.pk_index = None,
            Kind::AddIndexRun(a) => {
                let table = self.table(name, &a.table_id)?;
                let key = index_run_key(&a.index_key, &a.run_name);
                ensure!(
                    !table.retired.contains_key(&key),
                    GuardSnafu {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: format!("retired index run {key} is not registered"),
                    }
                );
                let runs = &mut table.index_runs;
                let id = (a.index_key.clone(), a.run_name.clone());
                // A run's name is derived from its contents, so a registration
                // that records no coverage keeps the coverage already recorded.
                let covers = RunCoverage::new(a.covers.iter().cloned())
                    .or_else(|| runs.get(&id).and_then(|run| run.covers.clone()));
                runs.insert(
                    id,
                    IndexRunEntry {
                        rows: a.rows,
                        size: a.size,
                        covers,
                    },
                );
            }
            Kind::RemoveIndexRun(a) => {
                self.table(name, &a.table_id)?
                    .index_runs
                    .remove(&(a.index_key.clone(), a.run_name.clone()));
            }
            Kind::AddInlinedData(a) => {
                let table = self.table(name, &a.table_id)?;
                ensure!(
                    !table.inlined_data.contains_key(&a.id),
                    GuardSnafu {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: format!("inline row id {} is new", a.id),
                    }
                );
                table.inlined_data.insert(
                    a.id.clone(),
                    Inlined {
                        partition_key: a.partition_key.clone(),
                        payload: ObjRef::of(&a.payload),
                        raw_payload: a.payload.as_slice().into(),
                        encoding: a.encoding,
                        created_at: a.created_at.clone(),
                        count: a.count,
                        seq: a.seq,
                    },
                );
            }
            Kind::UpdateInlinedData(a) => {
                let table = self.table(name, &a.table_id)?;
                ensure!(
                    !a.require_present || table.inlined_data.contains_key(&a.id),
                    GuardSnafu {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: format!("inline row {} is present", a.id)
                    }
                );
                if let Some(row) = table.inlined_data.get_mut(&a.id) {
                    row.payload = ObjRef::of(&a.payload);
                    row.raw_payload = a.payload.as_slice().into();
                    row.encoding = a.encoding;
                    row.count = a.count;
                }
            }
            Kind::RemoveInlinedData(a) => {
                let table = self.table(name, &a.table_id)?;
                let kind = known_select(name, &a.table_id, a.select)?;
                table
                    .inlined_data
                    .retain(|id, _| !selects(kind, &a.ids, id));
            }
            Kind::AddInlinedDelete(a) => {
                let table = self.table(name, &a.table_id)?;
                let entry = InlinedDel {
                    payload: ObjRef::of(&a.payload),
                    raw_payload: a.payload.as_slice().into(),
                    created_at: a.created_at.clone(),
                    count: a.count,
                    seq: a.seq,
                    published: a.published,
                };
                match table.inlined_deletes.get(&a.id) {
                    Some(existing) => ensure!(
                        a.idempotent && existing == &entry,
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: format!("inline tombstone {} matches the stored one", a.id),
                        }
                    ),
                    None => {
                        table.inlined_deletes.insert(a.id.clone(), entry);
                    }
                }
            }
            Kind::SetInlinedDeletesPublished(a) => {
                let table = self.table(name, &a.table_id)?;
                let kind = known_select(name, &a.table_id, a.select)?;
                let chosen: Vec<String> = table
                    .inlined_deletes
                    .keys()
                    .filter(|id| selects(kind, &a.ids, id))
                    .cloned()
                    .collect();
                for id in chosen {
                    if let Some(row) = table.inlined_deletes.get_mut(&id) {
                        row.published = a.published;
                    }
                }
            }
            Kind::RemoveInlinedDeletes(a) => {
                let table = self.table(name, &a.table_id)?;
                let kind = known_select(name, &a.table_id, a.select)?;
                table
                    .inlined_deletes
                    .retain(|id, _| !selects(kind, &a.ids, id));
            }
            Kind::AddInsertRecords(a) => {
                let table = self.table(name, &a.table_id)?;
                for key in &a.keys {
                    table.insert_records.insert(key.pk.clone(), key.seq);
                }
            }
            Kind::ClearInsertRecords(a) => {
                let table = self.table(name, &a.table_id)?;
                table
                    .insert_records
                    .retain(|_, seq| a.seq_le.is_some_and(|seq_le| *seq > seq_le));
            }
            Kind::MarkDirty(a) => {
                let table = self.table(name, &a.table_id)?;
                for key in &a.keys {
                    let stored = table
                        .pending_write_back
                        .entry(key.pk.clone())
                        .or_insert(key.seq);
                    *stored = (*stored).max(key.seq);
                }
            }
            Kind::ClearDelivered(a) => {
                let table = self.table(name, &a.table_id)?;
                for key in &a.keys {
                    if table
                        .pending_write_back
                        .get(&key.pk)
                        .is_some_and(|stored| *stored <= key.seq)
                    {
                        table.pending_write_back.remove(&key.pk);
                    }
                }
            }
            Kind::AddPartition(a) => {
                let table = self.table(name, &a.table_id)?;
                table.partitions.insert(
                    a.partition_id.clone(),
                    Partition {
                        columns: a.columns.clone(),
                        values: a.values.clone(),
                        path: a.path.clone(),
                        path_is_relative: a.path_is_relative,
                        record_count: a.record_count,
                        size: a.size,
                    },
                );
            }
            Kind::AdvanceSourcePosition(a) => {
                let key = (a.source.clone(), a.partition.clone());
                if a.clear {
                    self.positions.remove(&key);
                } else {
                    self.positions.insert(key, a.position.clone());
                }
            }
            Kind::Unconverted(a) => {
                self.unknown.insert(a.table_id.clone());
            }
            Kind::MarkUnsketched(a) => {
                let table = self.table(name, &a.table_id)?;
                table.unsketched.extend(a.keys.iter().cloned());
            }
            Kind::RetireFiles(a) => {
                let table = self.table(name, &a.table_id)?;
                let live = table.live_keys();
                let registered: BTreeSet<String> = table.registered_run_keys().collect();
                for file in &a.files {
                    ensure!(
                        !live.contains(&file.key),
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: format!("file {} is not live", file.key),
                        }
                    );
                    ensure!(
                        !registered.contains(&file.key),
                        GuardSnafu {
                            action: name,
                            table_id: a.table_id.clone(),
                            guard: format!("index run {} is not registered", file.key),
                        }
                    );
                }
                for file in &a.files {
                    table.retired.insert(file.key.clone(), file.size);
                }
            }
            Kind::ForgetRetired(a) => {
                let table = self.table(name, &a.table_id)?;
                let forgotten: BTreeSet<&str> = a
                    .keys
                    .iter()
                    .filter(|key| table.retired.remove(key.as_str()).is_some())
                    .map(String::as_str)
                    .collect();
                if !forgotten.is_empty() {
                    // A retired key is live nowhere, so every entry that names
                    // it goes; the live check only keeps that true if a key
                    // were somehow both.
                    let mut live: BTreeSet<&str> =
                        table.groups.keys().map(String::as_str).collect();
                    live.insert(table.current_snapshot_id.as_str());
                    let gone = |snapshot: &str, path: &str| {
                        !live.contains(snapshot) && forgotten.contains(path)
                    };
                    table
                        .files
                        .retain(|(snapshot, path), _| !gone(snapshot, path));
                    table.forget_naming(&forgotten);
                    for key in forgotten {
                        if table.files.first_snapshot_with(key).is_none() {
                            table.unsketched.remove(key);
                        }
                    }
                }
            }
            Kind::SetSnapshotDelta(a) => {
                let table = self.table(name, &a.table_id)?;
                ensure!(
                    !table.live_snapshots().contains(a.snapshot_id.as_str()),
                    GuardSnafu {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: format!("snapshot {} kept as a delta is not live", a.snapshot_id),
                    }
                );
                let delta = crate::snapshots::SnapshotDelta::from_proto(a).ok_or_else(|| {
                    ApplyError::Guard {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: format!(
                            "every range exception of snapshot {} names its range",
                            a.snapshot_id
                        ),
                    }
                })?;
                table.replaced.insert(
                    Arc::from(a.snapshot_id.as_str()),
                    Arc::new(delta.without_own_stats()),
                );
            }
            Kind::ForgetSnapshots(a) => {
                let table = self.table(name, &a.table_id)?;
                ensure!(
                    known_select(name, &a.table_id, a.select)? == Select::Listed,
                    GuardSnafu {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: "forgotten snapshots are listed".to_string(),
                    }
                );
                let live = table.live_snapshots();
                if let Some(snapshot) = a.snapshot_ids.iter().find(|s| live.contains(s.as_str())) {
                    return GuardSnafu {
                        action: name,
                        table_id: a.table_id.clone(),
                        guard: format!("forgotten snapshot {snapshot} is not live"),
                    }
                    .fail();
                }
                table.forget_snapshots(a.snapshot_ids.iter().map(String::as_str));
            }
            Kind::SetPartitionSpec(a) => {
                let table = self.table(name, &a.table_id)?;
                let guard = |guard: &'static str| GuardSnafu {
                    action: name,
                    table_id: a.table_id.clone(),
                    guard,
                };
                ensure!(
                    !a.fields.is_empty(),
                    guard("a partition spec has at least one field")
                );
                ensure!(
                    a.fields.iter().all(|field| !field.column.is_empty()),
                    guard("a partition field names the column it reads")
                );
                if let Some(spec) = &table.partition_spec {
                    // The same spec again, as a checkpoint states it, changes nothing.
                    ensure!(
                        **spec == *a.fields,
                        guard("the partition spec is never changed once set")
                    );
                } else {
                    // Rows already stored were not split by these fields.
                    ensure!(
                        table.files.is_empty()
                            && table.inlined_data.is_empty()
                            && table.cold.is_empty(),
                        guard("a partition spec is set only while the table holds no rows")
                    );
                    table.partition_spec = Some(Arc::from(a.fields.as_slice()));
                }
            }
            Kind::Prepare(a) => self.prepare(a)?,
            Kind::Resolve(a) => {
                let footprint: BTreeSet<String> = a.footprint.iter().cloned().collect();
                ensure!(
                    self.prepared
                        .get(&a.txn)
                        .is_some_and(|prepared| prepared.footprint == footprint),
                    GuardSnafu {
                        action: name,
                        table_id: a.txn.clone(),
                        guard: "an unresolved Prepare with the same transaction and footprint"
                            .to_string(),
                    }
                );
                // Removed first, so its own reservation no longer applies to it.
                let Some(prepared) = self.prepared.remove(&a.txn) else {
                    return Ok(());
                };
                if a.commit {
                    for action in prepared.record(&a.txn)?.actions {
                        self.apply_action(&action)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Accept a `Prepare` iff no unresolved one shares a table with it and its
    /// actions apply to its footprint's tables now. Those tables stay reserved,
    /// so the actions still apply at the `Resolve`.
    fn prepare(&mut self, a: &crate::proto::Prepare) -> Result<()> {
        let guard = |guard: String| ApplyError::Guard {
            action: "Prepare",
            table_id: a.txn.clone(),
            guard,
        };
        let footprint: BTreeSet<String> = a.footprint.iter().cloned().collect();
        if a.txn.is_empty() || footprint.is_empty() || self.prepared.contains_key(&a.txn) {
            return Err(guard(
                "a new transaction id and a non-empty footprint".to_string(),
            ));
        }
        if let Some((other, _)) = self
            .prepared
            .iter()
            .find(|(_, prepared)| !prepared.footprint.is_disjoint(&footprint))
        {
            return Err(guard(format!(
                "no unresolved transaction '{other}' shares a table with it"
            )));
        }
        let record = Record::decode(a.actions.as_slice())
            .map_err(|error| guard(format!("prepared actions decode: {error}")))?;
        let mut scratch = DatasetState::default();
        for table_id in &footprint {
            let table = self
                .tables
                .get(table_id)
                .ok_or_else(|| ApplyError::NoTable {
                    action: "Prepare",
                    table_id: table_id.clone(),
                })?;
            scratch.tables.insert(table_id.clone(), table.clone());
            if self.unknown.contains(table_id) {
                scratch.unknown.insert(table_id.clone());
            }
        }
        for action in &record.actions {
            let in_footprint = action
                .table_id()
                .is_some_and(|table_id| footprint.contains(table_id));
            let changes_data = !matches!(
                action.kind,
                Some(
                    Kind::CreateTable(_)
                        | Kind::DropTable(_)
                        | Kind::Unconverted(_)
                        | Kind::SetPartitionSpec(_)
                        | Kind::Prepare(_)
                        | Kind::Resolve(_)
                )
            );
            if !(in_footprint && changes_data) {
                return Err(guard(format!(
                    "{} changes a table of its footprint and no table's identity",
                    action.name()
                )));
            }
        }
        scratch.apply_actions(&record.actions)?;
        self.prepared.insert(
            a.txn.clone(),
            Prepared {
                footprint,
                actions: a.actions.clone(),
            },
        );
        Ok(())
    }
}

/// What a record changes in its tables' unsketched files
/// ([`TableState::unsketched`]) beyond the keys its new entries add.
#[derive(Default)]
struct SketchChanges<'a> {
    /// Per table, the keys its statistics records say their sketches hold.
    sketched: BTreeMap<&'a str, Vec<&'a str>>,
}

impl<'a> SketchChanges<'a> {
    fn of(actions: impl Iterator<Item = &'a Action>) -> Self {
        let mut changes = Self::default();
        for action in actions {
            if let Some(Kind::SetTableStats(a)) = &action.kind {
                changes
                    .sketched
                    .entry(a.table_id.as_str())
                    .or_default()
                    .extend(a.sketched.iter().map(String::as_str));
            }
        }
        changes
    }

    /// Settle `table`'s unsketched files after a record that changes only
    /// its blob references: the keys the record's sketches hold do not stay.
    /// No data file entered or left the live set, so no other key changes.
    fn apply_sketched(&self, table_id: &str, table: &mut TableState) {
        if let Some(sketched) = self.sketched.get(table_id) {
            for key in sketched {
                table.unsketched.remove(*key);
            }
        }
    }

    /// [`Self::apply`] for a record that changed the live set as `keys` says,
    /// by `ReplaceFiles` alone: only a key it added to the unsketched files or
    /// whose entry it took away is checked for having none, as `before` is the
    /// set it started from. A key without an entry before the record stays
    /// until a record [`Self::apply`] settles.
    fn apply_replaced(
        &self,
        table_id: &str,
        table: &mut TableState,
        before: &SharedSet<String>,
        keys: &ReplacedKeys,
    ) {
        if keys.left.iter().any(|key| table.unsketched.contains(key)) {
            // One that is no data file's goes again below.
            for key in &keys.entered {
                table.unsketched.insert(key.clone());
            }
        }
        for key in &keys.left {
            table.unsketched.remove(key);
        }
        self.apply_sketched(table_id, table);
        let added = before
            .diff(&table.unsketched)
            .filter_map(|item| match item {
                imbl::ordset::DiffItem::Add(key) => Some(key.as_str()),
                imbl::ordset::DiffItem::Remove(_) => None,
            });
        let absent: Vec<String> = keys
            .removed
            .iter()
            .map(AsRef::as_ref)
            .chain(added)
            .filter(|key| table.files.first_snapshot_with(key).is_none())
            .map(str::to_string)
            .collect();
        for key in absent {
            table.unsketched.remove(&key);
        }
    }

    /// Settle `table`'s unsketched files after a record that can change its
    /// live set: `live_before` and `live_after` are its live keys before and
    /// after the record. A file that left with rows in no published sketch may
    /// have them in a data file the record makes live — one it adds, or one an
    /// earlier record added to a snapshot this one makes live, as a compaction
    /// does — so those become unsketched; the keys that left, the keys with no
    /// entry, and the keys the record's sketches hold do not stay.
    fn apply(
        &self,
        table_id: &str,
        table: &mut TableState,
        live_before: &BTreeSet<String>,
        live_after: &BTreeSet<String>,
    ) {
        let left: Vec<&String> = live_before.difference(live_after).collect();
        let present = || -> BTreeSet<String> {
            table
                .files
                .keys()
                .map(|(_, path)| TableState::file_key(path))
                .collect()
        };
        if left.iter().any(|key| table.unsketched.contains(*key)) {
            let present = present();
            for key in live_after.difference(live_before) {
                if present.contains(key) {
                    table.unsketched.insert(key.clone());
                }
            }
        }
        if table.unsketched.is_empty() {
            return;
        }
        for key in left {
            table.unsketched.remove(key);
        }
        if let Some(sketched) = self.sketched.get(table_id) {
            for key in sketched {
                table.unsketched.remove(*key);
            }
        }
        if !table.unsketched.is_empty() {
            let present = present();
            let absent: Vec<String> = table
                .unsketched
                .iter()
                .filter(|key| !present.contains(*key))
                .cloned()
                .collect();
            for key in absent {
                table.unsketched.remove(&key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{
        AddFiles, AdvanceSeq, AdvanceSourcePosition, CreateTable, PartitionValues, Prepare,
        Resolve, SetPartitionSpec, TableRef, Unconverted,
    };

    /// The obviously atomic apply: every action on a copy, kept only if all apply.
    fn reference_apply(state: &mut DatasetState, record: &Record) -> Result<()> {
        let mut next = state.clone();
        next.apply_actions(&record.actions)?;
        *state = next;
        Ok(())
    }

    /// A small deterministic generator, so a failure names its seed.
    struct Lcg(u64);
    impl Lcg {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
    }

    fn random_action(rng: &mut Lcg) -> Action {
        let table_id = format!("t{}", rng.below(4));
        let kind = match rng.below(10) {
            0 => Kind::CreateTable(CreateTable {
                table_id,
                name: format!("n{}", rng.below(5)),
                current_snapshot_id: "s".into(),
                ..CreateTable::default()
            }),
            1 => Kind::DropTable(TableRef { table_id }),
            2 | 3 => Kind::AddFiles(AddFiles {
                table_id,
                snapshot_id: "s".into(),
                files: (0..=rng.below(3))
                    .map(|_| FileEntry {
                        path: format!("f{}", rng.below(12)),
                        rows: 1,
                        // Values for a spec of one or two fields, or none.
                        partition: (rng.below(3) == 0).then(|| PartitionValues {
                            values: (0..=rng.below(2)).map(|i| format!("v{i}")).collect(),
                        }),
                        ..FileEntry::default()
                    })
                    .collect(),
                upsert: rng.below(4) == 0,
            }),
            4 => Kind::AdvanceSeq(AdvanceSeq {
                table_id,
                to: i64::try_from(rng.below(40)).unwrap_or_default(),
            }),
            5 => Kind::AdvanceSourcePosition(AdvanceSourcePosition {
                source: format!("src{}", rng.below(3)),
                partition: String::new(),
                position: vec![u8::try_from(rng.below(250)).unwrap_or_default()],
                clear: rng.below(5) == 0,
            }),
            6 => Kind::Unconverted(Unconverted {
                table_id,
                method: "m".into(),
            }),
            7 => {
                let other = format!("t{}", rng.below(4));
                let mut footprint = vec![table_id.clone(), other.clone()];
                footprint.sort();
                footprint.dedup();
                let inner = Record {
                    committed_unix_ms: 0,
                    actions: vec![
                        Action::new(Kind::AdvanceSeq(AdvanceSeq {
                            table_id,
                            to: i64::try_from(rng.below(40)).unwrap_or_default(),
                        })),
                        Action::new(Kind::AddFiles(AddFiles {
                            table_id: other,
                            snapshot_id: "s".into(),
                            files: vec![FileEntry {
                                path: format!("f{}", rng.below(12)),
                                rows: 1,
                                ..FileEntry::default()
                            }],
                            upsert: false,
                        })),
                    ],
                };
                Kind::Prepare(Prepare {
                    txn: format!("x{}", rng.below(3)),
                    footprint,
                    actions: inner.encode_to_vec(),
                })
            }
            8 => Kind::SetPartitionSpec(SetPartitionSpec {
                table_id,
                fields: (0..rng.below(3))
                    .map(|i| PartitionField {
                        name: format!("p{i}"),
                        expression: format!("e{}", rng.below(2)),
                        column: format!("c{}", rng.below(2)),
                    })
                    .collect(),
            }),
            _ => {
                let other = format!("t{}", rng.below(4));
                let mut footprint = vec![table_id, other];
                footprint.sort();
                footprint.dedup();
                Kind::Resolve(Resolve {
                    txn: format!("x{}", rng.below(3)),
                    footprint,
                    commit: rng.below(2) == 0,
                })
            }
        };
        Action::new(kind)
    }

    fn create(table_id: &str) -> Action {
        Action::new(Kind::CreateTable(CreateTable {
            table_id: table_id.into(),
            name: table_id.into(),
            current_snapshot_id: "s".into(),
            ..CreateTable::default()
        }))
    }

    fn advance(table_id: &str, to: i64) -> Action {
        Action::new(Kind::AdvanceSeq(AdvanceSeq {
            table_id: table_id.into(),
            to,
        }))
    }

    fn prepare(txn: &str, footprint: &[&str], actions: Vec<Action>) -> Action {
        Action::new(Kind::Prepare(Prepare {
            txn: txn.into(),
            footprint: footprint.iter().map(ToString::to_string).collect(),
            actions: Record {
                committed_unix_ms: 0,
                actions,
            }
            .encode_to_vec(),
        }))
    }

    fn resolve(txn: &str, footprint: &[&str], commit: bool) -> Action {
        Action::new(Kind::Resolve(Resolve {
            txn: txn.into(),
            footprint: footprint.iter().map(ToString::to_string).collect(),
            commit,
        }))
    }

    fn one(action: Action) -> Record {
        Record {
            committed_unix_ms: 0,
            actions: vec![action],
        }
    }

    fn set_current(table_id: &str, snapshot: &str) -> Action {
        Action::new(Kind::SetCurrentSnapshot(crate::proto::SetCurrentSnapshot {
            table_id: table_id.into(),
            snapshot_id: snapshot.into(),
            ..Default::default()
        }))
    }

    fn set_group(table_id: &str, snapshot: &str) -> Action {
        Action::new(Kind::SetGroup(crate::proto::SetGroup {
            table_id: table_id.into(),
            snapshot_id: snapshot.into(),
            seq: 1,
        }))
    }

    fn remove_groups(table_id: &str, snapshots: &[&str]) -> Action {
        Action::new(Kind::RemoveGroups(crate::proto::RemoveGroups {
            table_id: table_id.into(),
            select: crate::proto::Select::Listed as i32,
            snapshot_ids: snapshots.iter().map(ToString::to_string).collect(),
            require_present: true,
        }))
    }

    fn retired<'a>(state: &'a DatasetState, table_id: &str) -> Vec<&'a str> {
        state.tables[table_id]
            .retired
            .keys()
            .map(String::as_str)
            .collect()
    }

    fn files(table_id: &str, snapshot: &str, paths: &[&str]) -> Action {
        Action::new(Kind::AddFiles(AddFiles {
            table_id: table_id.into(),
            snapshot_id: snapshot.into(),
            files: paths
                .iter()
                .map(|path| FileEntry {
                    path: (*path).into(),
                    rows: 1,
                    ..FileEntry::default()
                })
                .collect(),
            upsert: false,
        }))
    }

    #[test]
    fn retired_file_stats_in_a_checkpoint_leave_the_file_intact() {
        let mut expected = DatasetState::default();
        expected.apply(&one(create("t"))).expect("create");
        expected
            .apply(&one(files("t", "s", &["f"])))
            .expect("add file");

        // Append a page containing SetFileStats (tag 9) with a blob reference for s/f.
        let mut pages = crate::state_as_root_pages(&expected, 1);
        pages.push(
            b"\x0a\x37\x4a\x35\x0a\x01t\x12\x30\x0a\x01s\x12\x01f\x18\x01\x20\x01\
              \x2a\x24\x0a\x200123456789abcdef0123456789abcdef\x10\x01"
                .to_vec(),
        );
        let root = pages.concat();
        let mut state = DatasetState::default();
        state
            .apply(&Record::decode(root.as_slice()).expect("decode pages"))
            .expect("load checkpoint");
        assert_eq!(state, expected);
    }

    #[test]
    fn retired_file_stats_in_the_log_do_not_hide_unknown_actions() {
        // A stored RemoveFileStats (tag 10) selecting all but one snapshot.
        let id = "01a28e93-1378-7490-96fa-72dc1e48b264";
        let remove = b"\x0a\x50\x52\x4e\x0a\x2401a28e93-1378-7490-96fa-72dc1e48b264\
                       \x10\x02\x1a\x2401a28e95-a3dd-76a2-85f4-889b51cf0d15";
        let mut state = DatasetState::default();
        state.apply(&one(create(id))).expect("create");
        state.apply(&one(files(id, "s", &["f"]))).expect("add file");
        let mut expected = state.clone();
        let wal = Record::decode(remove.as_slice()).expect("decode WAL");
        state.apply(&wal).expect("replay WAL");
        assert_eq!(state, expected);

        // A prepared record must still identify the table it reserves.
        let mut actions = remove.to_vec();
        actions.extend(one(advance(id, 7)).encode_to_vec());
        state
            .apply(&one(Action::new(Kind::Prepare(Prepare {
                txn: "txn".into(),
                footprint: vec![id.into()],
                actions,
            }))))
            .expect("prepare");
        let checkpoint = crate::state_as_root(&state);
        let mut state = DatasetState::default();
        state.apply(&checkpoint).expect("restore prepare");
        state
            .apply(&one(resolve("txn", &[id], true)))
            .expect("commit");
        expected.apply(&one(advance(id, 7))).expect("advance");
        assert_eq!(state, expected);

        assert_eq!(
            DatasetState::default().apply(&wal),
            Err(ApplyError::NoTable {
                action: "RemoveFileStats",
                table_id: id.into(),
            })
        );

        // Tag 100 is unknown. A missing kind must fail the same way.
        for bytes in [b"\x0a\x03\xa2\x06\x00".as_slice(), b"\x0a\x00"] {
            let mut record = one(advance(id, 8));
            record.merge(bytes).expect("decode record");
            assert_eq!(state.apply(&record), Err(ApplyError::EmptyAction));
            assert_eq!(state, expected);
        }
    }

    /// A table with flat data files and snapshot-relative deletion vectors.
    fn create_at(table_id: &str) -> Action {
        Action::new(Kind::CreateTable(CreateTable {
            table_id: table_id.into(),
            name: table_id.into(),
            path: "data".into(),
            current_snapshot_id: "s".into(),
            ..CreateTable::default()
        }))
    }

    fn add_dv(table_id: &str, id: &str, snapshot: &str) -> Action {
        Action::new(Kind::AddDeleteFiles(crate::proto::AddDeleteFiles {
            table_id: table_id.into(),
            files: vec![DvEntry {
                id: id.into(),
                path: format!("data/{snapshot}/deletions/{id}.arrow"),
                format: DELETION_OBJECT_FORMAT.into(),
                seq: 1,
                ..DvEntry::default()
            }],
        }))
    }

    fn remove_dvs(table_id: &str, ids: &[&str]) -> Action {
        Action::new(Kind::RemoveDeleteFiles(crate::proto::RemoveDeleteFiles {
            table_id: table_id.into(),
            select: crate::proto::Select::Listed as i32,
            ids: ids.iter().map(ToString::to_string).collect(),
            seq_le: None,
        }))
    }

    fn forget(table_id: &str, keys: &[&str]) -> Action {
        Action::new(Kind::ForgetRetired(crate::proto::FileKeys {
            table_id: table_id.into(),
            keys: keys.iter().map(ToString::to_string).collect(),
        }))
    }

    fn refused_as(outcome: &Result<()>, expected: &str) -> bool {
        matches!(outcome, Err(ApplyError::Guard { guard, .. }) if guard == expected)
    }

    fn lost_as(outcome: &Result<()>, expected: &str) -> bool {
        matches!(outcome, Err(ApplyError::Lost { guard, .. }) if guard == expected)
    }

    /// An inline row keeps the encoding its entry records, as a number: an
    /// entry that records none is a raw stream (0), a value this build does not
    /// know is kept as recorded, and an update replaces the row's encoding
    /// together with its payload. A checkpoint replays the same rows.
    #[test]
    fn an_inline_row_keeps_its_recorded_encoding_and_an_update_replaces_it() {
        use crate::proto::{InlineEncoding, InlinedData, UpdateInlinedData};
        let add = |id: &str, payload: &[u8], encoding: i32| {
            Action::new(Kind::AddInlinedData(InlinedData {
                table_id: "t".into(),
                id: id.into(),
                payload: payload.to_vec(),
                count: 1,
                seq: 1,
                encoding,
                ..InlinedData::default()
            }))
        };
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&one(add(
                "unstated",
                b"raw",
                InlinedData::default().encoding,
            )))
            .expect("an entry that records no encoding");
        state
            .apply(&one(add(
                "framed",
                b"frames",
                InlineEncoding::ArrowIpcZstdFramed as i32,
            )))
            .expect("a compressed entry");
        state
            .apply(&one(add("later", b"bytes", 7)))
            .expect("an entry of an encoding this build does not know");
        let encodings = |state: &DatasetState| -> Vec<(String, i32, Vec<u8>)> {
            state.tables["t"]
                .inlined_data
                .iter()
                .map(|(id, row)| (id.clone(), row.encoding, row.raw_payload.to_vec()))
                .collect()
        };
        assert_eq!(
            encodings(&state),
            vec![
                ("framed".to_string(), 1, b"frames".to_vec()),
                ("later".to_string(), 7, b"bytes".to_vec()),
                ("unstated".to_string(), 0, b"raw".to_vec()),
            ]
        );

        // A rewrite of the compressed entry stores a raw stream.
        state
            .apply(&one(Action::new(Kind::UpdateInlinedData(
                UpdateInlinedData {
                    table_id: "t".into(),
                    id: "framed".into(),
                    payload: b"rewritten".to_vec(),
                    count: 1,
                    require_present: true,
                    encoding: InlineEncoding::ArrowIpc as i32,
                },
            ))))
            .expect("rewrite the compressed entry");
        let after = vec![
            ("framed".to_string(), 0, b"rewritten".to_vec()),
            ("later".to_string(), 7, b"bytes".to_vec()),
            ("unstated".to_string(), 0, b"raw".to_vec()),
        ];
        assert_eq!(encodings(&state), after);

        // A checkpoint, through the wire format as a reader replays it, rebuilds
        // the same rows, encodings included.
        let checkpoint = crate::checkpoint::state_as_record(&state.tables["t"], "t");
        let bytes = prost::Message::encode_to_vec(&checkpoint);
        let checkpoint = <Record as prost::Message>::decode(bytes.as_slice()).expect("decodes");
        let mut rebuilt = DatasetState::default();
        rebuilt.apply(&checkpoint).expect("replay the checkpoint");
        assert_eq!(encodings(&rebuilt), after);

        // A checkpoint cut into pages, small enough that it is several, does
        // the same.
        let pages = crate::pages::state_as_root_pages(&state, 16);
        assert!(pages.len() > 1, "premise: the checkpoint is several pages");
        let checkpoint = <Record as prost::Message>::decode(pages.concat().as_slice())
            .expect("the pages decode as one record");
        let mut rebuilt = DatasetState::default();
        rebuilt
            .apply(&checkpoint)
            .expect("replay the paged checkpoint");
        assert_eq!(encodings(&rebuilt), after);
    }

    /// Every file that leaves the live set is retired by the record that takes
    /// it out, and only those: the files of the snapshots a protected merge
    /// replaces, of the current snapshot the current pointer moves away from
    /// (not those of the protected snapshot it moves to), of a full rewrite,
    /// and a removed deletion vector. A forget takes keys out once and for all,
    /// and a live file cannot be stated retired.
    /// A blob stored under its table (a named [`ObjRef`]) is live while the
    /// state references it, and retires with the record that replaces or drops
    /// the reference, as a data file does: the schema, the statistics and NDV
    /// sketches, the PK index, and each cold file's statistics and bloom
    /// filter. A blob named by its digest is never live, and a retired blob
    /// cannot be referenced again.
    #[test]
    fn a_blob_whose_reference_is_replaced_or_dropped_is_retired_by_that_record() {
        let named = |n: &str| ObjRef::named(n.as_bytes(), format!("blobs/{n}"));
        let table = || TableRef {
            table_id: "t".into(),
        };
        let table_stats = |blob: ObjRef, ndv: Option<ObjRef>| {
            Action::new(Kind::SetTableStats(crate::proto::SetTableStats {
                table_id: "t".into(),
                blob: Some(blob),
                num_rows: 1,
                ndv,
                exact: false,
                sketched: Vec::new(),
            }))
        };
        let schema = |blob: ObjRef| {
            Action::new(Kind::SetSchema(crate::proto::SetSchema {
                table_id: "t".into(),
                schema: Some(blob),
            }))
        };
        let pk_index = |blob: ObjRef| {
            Action::new(Kind::SetPkIndex(crate::proto::SetPkIndex {
                table_id: "t".into(),
                snapshot_id: "s".into(),
                index: Some(blob),
            }))
        };
        let cold = |url: &str, stats: ObjRef, bloom: ObjRef| {
            Action::new(Kind::AddColdFiles(crate::proto::AddColdFiles {
                table_id: "t".into(),
                files: vec![crate::proto::ColdEntry {
                    url: url.into(),
                    stats: Some(stats),
                    bloom: Some(bloom),
                    ..Default::default()
                }],
            }))
        };
        let live = |state: &DatasetState| -> Vec<String> {
            state.tables["t"]
                .live_keys()
                .into_iter()
                .filter(|key| key.starts_with("blobs/"))
                .collect()
        };
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    schema(named("schema1")),
                    table_stats(named("stats1"), Some(named("ndv1"))),
                    pk_index(named("pk1")),
                    cold("c1", named("cstats1"), named("bloom1")),
                    // The empty statistics a clear of cold statistics records,
                    // and every digest-named blob, are never live.
                    cold("c2", ObjRef::of(&[]), ObjRef::of(b"digest-named")),
                ],
            })
            .expect("reference");
        assert_eq!(
            live(&state),
            [
                "blobs/bloom1",
                "blobs/cstats1",
                "blobs/ndv1",
                "blobs/pk1",
                "blobs/schema1",
                "blobs/stats1"
            ]
        );
        assert_eq!(retired(&state, "t"), [] as [&str; 0]);

        // New statistics that republish the same NDV sketches: only the
        // replaced statistics blob retires.
        state
            .apply(&one(table_stats(named("stats2"), Some(named("ndv1")))))
            .expect("restat");
        assert_eq!(retired(&state, "t"), ["blobs/stats1"]);

        // A new schema and a new PK index retire the ones they replace.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![schema(named("schema2")), pk_index(named("pk2"))],
            })
            .expect("replace");
        assert_eq!(
            retired(&state, "t"),
            ["blobs/pk1", "blobs/schema1", "blobs/stats1"]
        );

        // Clearing cold statistics retires them and keeps the bloom filter;
        // clearing the cold files retires the bloom filter.
        state
            .apply(&one(Action::new(Kind::ClearColdStats(table()))))
            .expect("clear cold stats");
        assert_eq!(
            retired(&state, "t"),
            [
                "blobs/cstats1",
                "blobs/pk1",
                "blobs/schema1",
                "blobs/stats1"
            ]
        );
        state
            .apply(&one(Action::new(Kind::ClearColdFiles(table()))))
            .expect("clear cold files");
        assert_eq!(
            retired(&state, "t"),
            [
                "blobs/bloom1",
                "blobs/cstats1",
                "blobs/pk1",
                "blobs/schema1",
                "blobs/stats1"
            ]
        );
        // Each keeps the length its reference recorded: the bytes it named.
        let sizes: Vec<(&str, u64)> = state.tables["t"]
            .retired
            .iter()
            .map(|(key, size)| (key.as_str(), *size))
            .collect();
        assert_eq!(
            sizes,
            [
                ("blobs/bloom1", 6),
                ("blobs/cstats1", 7),
                ("blobs/pk1", 3),
                ("blobs/schema1", 7),
                ("blobs/stats1", 6)
            ]
        );

        // Clearing the statistics and the PK index retires what they held.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    Action::new(Kind::ClearTableStats(table())),
                    Action::new(Kind::ClearPkIndex(table())),
                ],
            })
            .expect("clear");
        assert_eq!(live(&state), ["blobs/schema2"]);
        assert_eq!(
            retired(&state, "t"),
            [
                "blobs/bloom1",
                "blobs/cstats1",
                "blobs/ndv1",
                "blobs/pk1",
                "blobs/pk2",
                "blobs/schema1",
                "blobs/stats1",
                "blobs/stats2"
            ]
        );

        // A retired blob is never referenced again.
        let refused = state
            .apply(&one(table_stats(named("stats1"), None)))
            .expect_err("a retired blob cannot be live again");
        assert!(
            refused.to_string().contains("blobs/stats1"),
            "unexpected error: {refused}"
        );
    }

    /// A statistics record that drops a blob whose key also names a live data
    /// file retires it at the size that file had before the record, even when
    /// the record also rewrites the file's entry.
    #[test]
    fn a_blob_key_naming_a_data_file_retires_at_the_files_size_before_the_record() {
        let file = |size: i64, upsert: bool| {
            Action::new(Kind::AddFiles(AddFiles {
                table_id: "t".into(),
                snapshot_id: "s".into(),
                files: vec![FileEntry {
                    path: "blobs/k".into(),
                    rows: 1,
                    size,
                    ..FileEntry::default()
                }],
                upsert,
            }))
        };
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    file(100, false),
                    Action::new(Kind::SetTableStats(crate::proto::SetTableStats {
                        table_id: "t".into(),
                        blob: Some(ObjRef::named(&[7_u8; 300], "blobs/k".to_string())),
                        num_rows: 1,
                        ndv: None,
                        exact: false,
                        sketched: Vec::new(),
                    })),
                ],
            })
            .expect("seed");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    Action::new(Kind::ClearTableStats(TableRef {
                        table_id: "t".into(),
                    })),
                    file(200, true),
                ],
            })
            .expect("clear the statistics and rewrite the file");
        assert_eq!(state.tables["t"].retired.get("blobs/k"), Some(&100));
    }

    #[test]
    fn keys_retired_from_several_live_snapshots_keep_each_ones_size() {
        let sized = |snapshot: &str, files: &[(String, i64)]| {
            Action::new(Kind::AddFiles(AddFiles {
                table_id: "t".into(),
                snapshot_id: snapshot.into(),
                files: files
                    .iter()
                    .map(|(path, size)| FileEntry {
                        path: path.clone(),
                        rows: 1,
                        size: *size,
                        ..FileEntry::default()
                    })
                    .collect(),
                upsert: false,
            }))
        };
        let record = |actions: Vec<Action>| Record {
            committed_unix_ms: 0,
            actions,
        };
        // With 40 files that stay live, two retired keys are looked up; with
        // none, they are found in a pass over each snapshot's files.
        for fillers in [40_usize, 0] {
            let filler: Vec<(String, i64)> =
                (0..fillers).map(|n| (format!("f{n:03}"), 7)).collect();
            let mut state = DatasetState::default();
            state.apply(&one(create_at("t"))).expect("create");
            state
                .apply(&record(vec![
                    sized("g", &[[("x".to_string(), 10)].as_slice(), &filler].concat()),
                    set_group("t", "g"),
                    sized("s", &[("y".to_string(), 20)]),
                    set_current("t", "s"),
                ]))
                .expect("seed");
            let files = state.tables["t"].files.len();
            assert_eq!(
                2 * LOOKUPS_PER_PASS < files,
                fillers > 0,
                "precondition: {files} files choose the intended path"
            );
            // `x` leaves with the protected snapshot and `y` with the current
            // one; `y` is not in the first live snapshot walked.
            state
                .apply(&record(vec![
                    sized("s3", &[filler.as_slice(), &[("z".to_string(), 1)]].concat()),
                    set_current("t", "s3"),
                    remove_groups("t", &["g"]),
                ]))
                .expect("retire x and y");
            let retired: Vec<(&str, u64)> = state.tables["t"]
                .retired
                .iter()
                .map(|(key, size)| (key.as_str(), *size))
                .collect();
            assert_eq!(retired, [("x", 10), ("y", 20)], "with {fillers} fillers");
        }
    }

    /// Each key is retired at the size its data file entry, deletion vector or
    /// blob reference recorded, and keeps it once every entry that named it is
    /// gone, through a checkpoint too: the sweep counts that size when it
    /// deletes the object. The expected sizes are the ones written below.
    #[test]
    fn a_retired_key_keeps_the_size_it_was_retired_at() {
        let sized = |snapshot: &str, files: &[(&str, i64)]| {
            Action::new(Kind::AddFiles(AddFiles {
                table_id: "t".into(),
                snapshot_id: snapshot.into(),
                files: files
                    .iter()
                    .map(|(path, size)| FileEntry {
                        path: (*path).into(),
                        rows: 1,
                        size: *size,
                        ..FileEntry::default()
                    })
                    .collect(),
                upsert: false,
            }))
        };
        let table_stats = |name: &str| {
            Action::new(Kind::SetTableStats(crate::proto::SetTableStats {
                table_id: "t".into(),
                blob: Some(ObjRef::named(&[7_u8; 300], format!("blobs/{name}"))),
                num_rows: 1,
                ndv: None,
                exact: false,
                sketched: Vec::new(),
            }))
        };
        let record = |actions: Vec<Action>| Record {
            committed_unix_ms: 0,
            actions,
        };
        let retired_sizes = |state: &DatasetState| -> Vec<(String, u64)> {
            state.tables["t"]
                .retired
                .iter()
                .map(|(key, size)| (key.clone(), *size))
                .collect()
        };
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&record(vec![
                sized("s", &[("a", 1_000), ("b", 70_000_000_000)]),
                table_stats("first"),
                Action::new(Kind::AddDeleteFiles(crate::proto::AddDeleteFiles {
                    table_id: "t".into(),
                    files: vec![DvEntry {
                        id: "d1".into(),
                        path: "data/s/deletions/d1.arrow".into(),
                        format: DELETION_OBJECT_FORMAT.into(),
                        seq: 1,
                        size: 42,
                        ..DvEntry::default()
                    }],
                })),
            ]))
            .expect("seed");
        // `a` leaves with the old current snapshot, the deletion vector is
        // removed and the statistics blob replaced; `b` stays live.
        state
            .apply(&record(vec![
                sized("s2", &[("b", 70_000_000_000), ("c", 5)]),
                set_current("t", "s2"),
                remove_dvs("t", &["d1"]),
                table_stats("second"),
            ]))
            .expect("replace");
        assert_eq!(
            retired_sizes(&state),
            [
                ("a".to_string(), 1_000),
                ("blobs/first".to_string(), 300),
                ("s/deletions/d1.arrow".to_string(), 42),
            ]
        );
        state
            .apply(&record(vec![
                sized("s3", &[("c", 5)]),
                set_current("t", "s3"),
            ]))
            .expect("retire b");
        // Forgetting every replaced snapshot takes every entry naming a or b.
        let replaced: Vec<String> = state.tables["t"]
            .replaced
            .keys()
            .map(ToString::to_string)
            .collect();
        assert!(
            !replaced.is_empty(),
            "precondition: replaced snapshots are kept"
        );
        state
            .apply(&one(Action::new(Kind::ForgetSnapshots(
                crate::proto::RemoveBySnapshot {
                    table_id: "t".into(),
                    select: crate::proto::Select::Listed as i32,
                    snapshot_ids: replaced,
                },
            ))))
            .expect("forget the replaced snapshots");
        assert!(
            state.tables["t"].replaced.is_empty()
                && state.tables["t"]
                    .files
                    .keys()
                    .all(|(_, path)| !matches!(path.as_ref(), "a" | "b")),
            "precondition: no entry names a or b"
        );
        let expected = [
            ("a".to_string(), 1_000),
            ("b".to_string(), 70_000_000_000),
            ("blobs/first".to_string(), 300),
            ("s/deletions/d1.arrow".to_string(), 42),
        ];
        assert_eq!(retired_sizes(&state), expected);
        let checkpoint = prost::Message::encode_to_vec(&crate::checkpoint::state_as_record(
            &state.tables["t"],
            "t",
        ));
        let mut rebuilt = DatasetState::default();
        rebuilt
            .apply(&<Record as prost::Message>::decode(checkpoint.as_slice()).expect("decodes"))
            .expect("the checkpoint applies");
        assert_eq!(retired_sizes(&rebuilt), expected, "through a checkpoint");
    }

    #[test]
    fn a_file_that_leaves_the_live_set_is_retired_by_that_record() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    files("t", "s", &["a"]),
                    files("t", "g1", &["x"]),
                    set_group("t", "g1"),
                    files("t", "g2", &["y"]),
                    set_group("t", "g2"),
                ],
            })
            .expect("protect");
        assert_eq!(retired(&state, "t"), [] as [&str; 0]);

        // A protected merge: g1 and g2 out, g3 in.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    remove_groups("t", &["g1", "g2"]),
                    files("t", "g3", &["z"]),
                    set_group("t", "g3"),
                ],
            })
            .expect("merge");
        assert_eq!(retired(&state, "t"), ["x", "y"]);

        // The current snapshot moves to a protected one: the old current's
        // files retire, the protected one's stay live.
        state.apply(&one(set_current("t", "g3"))).expect("move");
        assert_eq!(retired(&state, "t"), ["a", "x", "y"]);

        // A deletion vector, keyed relative to the table's path, retires when
        // it is removed.
        state.apply(&one(add_dv("t", "d1", "g3"))).expect("add dv");
        state
            .apply(&one(remove_dvs("t", &["d1"])))
            .expect("drop dv");
        assert_eq!(
            retired(&state, "t"),
            ["a", "g3/deletions/d1.arrow", "x", "y"]
        );

        // A full rewrite: every protected snapshot and the current one retire.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    Action::new(Kind::RemoveGroups(crate::proto::RemoveGroups {
                        table_id: "t".into(),
                        select: crate::proto::Select::All as i32,
                        ..Default::default()
                    })),
                    files("t", "c2", &["w"]),
                    set_current("t", "c2"),
                ],
            })
            .expect("rewrite");
        assert_eq!(
            retired(&state, "t"),
            ["a", "g3/deletions/d1.arrow", "x", "y", "z"]
        );

        // Forgotten after deletion; forgetting twice changes nothing more.
        state.apply(&one(forget("t", &["y", "a"]))).expect("forget");
        state
            .apply(&one(forget("t", &["y", "a"])))
            .expect("forget again");
        assert_eq!(retired(&state, "t"), ["g3/deletions/d1.arrow", "x", "z"]);

        // A live file cannot be stated retired.
        let refused = state.apply(&one(Action::new(Kind::RetireFiles(
            crate::proto::RetiredFiles {
                table_id: "t".into(),
                files: vec![crate::proto::RetiredFile {
                    key: "w".into(),
                    size: 1,
                }],
            },
        ))));
        assert!(refused_as(&refused, "file w is not live"), "{refused:?}");
        assert_eq!(retired(&state, "t"), ["g3/deletions/d1.arrow", "x", "z"]);
    }

    fn add_run(table_id: &str, key: &str, name: &str, covers: &[&str]) -> Action {
        Action::new(Kind::AddIndexRun(crate::proto::IndexRun {
            table_id: table_id.into(),
            index_key: key.into(),
            run_name: name.into(),
            rows: 2,
            size: 7,
            covers: covers.iter().map(ToString::to_string).collect(),
        }))
    }

    fn covering_none(state: &DatasetState, table_id: &str, in_flight: &[&str]) -> Vec<String> {
        let in_flight: Vec<String> = in_flight.iter().map(ToString::to_string).collect();
        let table = &state.tables[table_id];
        let readable = table.readable_file_names(in_flight.iter().map(String::as_str));
        table
            .full_text_runs_covering_none(&readable)
            .map(|(key, name)| format!("{key}/{name}"))
            .collect()
    }

    /// An `AddIndexRun` written before coverage was kept decodes with none and
    /// replays; a later registration of the same run records it, and one with
    /// none keeps it. A run without coverage is never judged to cover nothing.
    #[test]
    fn a_run_registered_without_coverage_replays_and_gains_it_once() {
        #[derive(Clone, PartialEq, prost::Message)]
        struct IndexRunWithoutCoverage {
            #[prost(string, tag = "1")]
            table_id: String,
            #[prost(string, tag = "2")]
            index_key: String,
            #[prost(string, tag = "3")]
            run_name: String,
            #[prost(uint64, tag = "4")]
            rows: u64,
            #[prost(uint64, tag = "5")]
            size: u64,
        }
        let old = IndexRunWithoutCoverage {
            table_id: "t".into(),
            index_key: "fts-v1-k".into(),
            run_name: "r.fts".into(),
            rows: 2,
            size: 7,
        }
        .encode_to_vec();
        let decoded = crate::proto::IndexRun::decode(old.as_slice()).expect("old layout decodes");
        assert_eq!(decoded.covers, Vec::<String>::new());

        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&one(Action::new(Kind::AddIndexRun(decoded))))
            .expect("old registration replays");
        let id = ("fts-v1-k".to_string(), "r.fts".to_string());
        assert_eq!(state.tables["t"].index_runs[&id].covers, None);
        assert_eq!(
            state.tables["t"]
                .full_text_runs_without_coverage()
                .collect::<Vec<_>>(),
            [("fts-v1-k", "r.fts", 7)]
        );
        assert_eq!(covering_none(&state, "t", &[]), Vec::<String>::new());

        state
            .apply(&one(add_run("t", "fts-v1-k", "r.fts", &["b", "a", "a"])))
            .expect("coverage recorded");
        let covered = RunCoverage::new(["a".to_string(), "b".to_string()]);
        assert_eq!(state.tables["t"].index_runs[&id].covers, covered);
        state
            .apply(&one(add_run("t", "fts-v1-k", "r.fts", &[])))
            .expect("registered again without coverage");
        assert_eq!(state.tables["t"].index_runs[&id].covers, covered);
        assert_eq!(
            state.tables["t"].full_text_runs_without_coverage().count(),
            0
        );
        assert_eq!(RunCoverage::new(Vec::new()), None);
    }

    /// A full-text run covers nothing readable only once no snapshot, live,
    /// protected or replaced, and no write names any covered file: a subset
    /// replace, a replaced snapshot's entry, a protected snapshot and a file a
    /// write holds each keep it. A retired file that only the retired set
    /// names does not. A lookup run is never judged here.
    #[test]
    fn a_full_text_run_covers_nothing_only_once_no_snapshot_names_a_covered_file() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    files("t", "s", &["a", "b"]),
                    add_run("t", "fts-v1-k", "ab.fts", &["a", "b"]),
                    add_run("t", "lookup", "ab.run", &[]),
                ],
            })
            .expect("append");
        assert_eq!(covering_none(&state, "t", &[]), Vec::<String>::new());

        // A subset replace: `a` leaves, `b` stays live.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "c1", &["b", "c"]), set_current("t", "c1")],
            })
            .expect("subset replace");
        state.apply(&one(forget("t", &["a"]))).expect("forget a");
        assert_eq!(covering_none(&state, "t", &[]), Vec::<String>::new());

        // `b` leaves too; the replaced snapshot still names it.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "c2", &["c"]), set_current("t", "c2")],
            })
            .expect("replace the rest");
        assert_eq!(retired(&state, "t"), ["b"]);
        assert_eq!(covering_none(&state, "t", &[]), Vec::<String>::new());

        // The replaced snapshots are forgotten: `b` is retired and not yet
        // deleted, but no snapshot names it, so the run covers nothing
        // readable, unless a write holds `b`.
        state
            .apply(&one(Action::new(Kind::ForgetSnapshots(
                crate::proto::RemoveBySnapshot {
                    table_id: "t".into(),
                    select: Select::Listed as i32,
                    snapshot_ids: vec!["s".into(), "c1".into()],
                },
            ))))
            .expect("forget the replaced snapshots");
        assert_eq!(retired(&state, "t"), ["b"]);
        assert_eq!(covering_none(&state, "t", &["b"]), Vec::<String>::new());
        assert_eq!(covering_none(&state, "t", &[]), ["fts-v1-k/ab.fts"]);

        // A file the orphan sweep retired is named by no snapshot.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    add_run("t", "fts-v1-k", "o.fts", &["o"]),
                    Action::new(Kind::RetireFiles(crate::proto::RetiredFiles {
                        table_id: "t".into(),
                        files: vec![crate::proto::RetiredFile {
                            key: "o".into(),
                            size: 0,
                        }],
                    })),
                ],
            })
            .expect("an orphan's run");
        assert_eq!(
            covering_none(&state, "t", &[]),
            ["fts-v1-k/ab.fts", "fts-v1-k/o.fts"]
        );

        // A protected snapshot keeps its files readable.
        let mut protected = DatasetState::default();
        protected.apply(&one(create_at("t"))).expect("create");
        protected
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    files("t", "g", &["p"]),
                    set_group("t", "g"),
                    add_run("t", "fts-v1-k", "p.fts", &["p"]),
                ],
            })
            .expect("protect");
        assert_eq!(covering_none(&protected, "t", &[]), Vec::<String>::new());
    }

    /// A run's object key is never registered and retired at once: a
    /// registration of a retired run key is refused, and so is a retirement
    /// of a registered run's key, for full-text and lookup runs. Unregistering
    /// and retiring in one record, in that order, is accepted.
    #[test]
    fn a_run_key_is_never_registered_and_retired_at_once() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    files("t", "s", &["a"]),
                    add_run("t", "fts-v1-k", "a.fts", &["a"]),
                    add_run("t", "lookup", "a.run", &[]),
                ],
            })
            .expect("append");
        assert_eq!(
            index_run_key("fts-v1-k", "a.fts"),
            "_fts_index/fts-v1-k/a.fts"
        );
        assert_eq!(
            index_run_key("lookup", "a.run"),
            "_lookup_index/lookup/a.run"
        );
        let retire = |key: &str| {
            Action::new(Kind::RetireFiles(crate::proto::RetiredFiles {
                table_id: "t".into(),
                files: vec![crate::proto::RetiredFile {
                    key: key.into(),
                    size: 0,
                }],
            }))
        };
        for key in ["_fts_index/fts-v1-k/a.fts", "_lookup_index/lookup/a.run"] {
            let refused = state.apply(&one(retire(key)));
            assert!(
                refused_as(&refused, &format!("index run {key} is not registered")),
                "{refused:?}"
            );
        }
        let unregister = |index_key: &str, run_name: &str| {
            Action::new(Kind::RemoveIndexRun(crate::proto::IndexRun {
                table_id: "t".into(),
                index_key: index_key.into(),
                run_name: run_name.into(),
                ..crate::proto::IndexRun::default()
            }))
        };
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    unregister("fts-v1-k", "a.fts"),
                    unregister("lookup", "a.run"),
                    retire("_fts_index/fts-v1-k/a.fts"),
                    retire("_lookup_index/lookup/a.run"),
                ],
            })
            .expect("unregistered and retired in one record");
        for (index_key, run_name) in [("fts-v1-k", "a.fts"), ("lookup", "a.run")] {
            let key = index_run_key(index_key, run_name);
            let refused = state.apply(&one(add_run("t", index_key, run_name, &["a"])));
            assert!(
                refused_as(
                    &refused,
                    &format!("retired index run {key} is not registered")
                ),
                "{refused:?}"
            );
        }
        // Once forgotten, the key may be registered again.
        state
            .apply(&one(forget("t", &["_fts_index/fts-v1-k/a.fts"])))
            .expect("forget");
        state
            .apply(&one(add_run("t", "fts-v1-k", "a.fts", &["a"])))
            .expect("registered again once forgotten");
    }

    fn unsketched<'a>(state: &'a DatasetState, table_id: &str) -> Vec<&'a str> {
        state.tables[table_id]
            .unsketched
            .iter()
            .map(String::as_str)
            .collect()
    }

    /// `files`, with every entry marked as holding rows in no published NDV
    /// sketch.
    fn new_files(table_id: &str, snapshot: &str, paths: &[&str]) -> Action {
        let mut action = files(table_id, snapshot, paths);
        if let Some(Kind::AddFiles(add)) = &mut action.kind {
            for file in &mut add.files {
                file.sketch_pending = true;
            }
        }
        action
    }

    fn sketched(table_id: &str, keys: &[&str]) -> Action {
        Action::new(Kind::SetTableStats(crate::proto::SetTableStats {
            table_id: table_id.into(),
            blob: Some(ObjRef::of(b"stats")),
            num_rows: 1,
            ndv: None,
            exact: false,
            sketched: keys.iter().map(ToString::to_string).collect(),
        }))
    }

    /// A new file is unsketched until a statistics record names it, in a
    /// later record or the one that adds it (in either order); the entry
    /// itself never keeps the mark, and a file carried in place by a later
    /// snapshot is not marked again.
    #[test]
    fn a_new_file_is_unsketched_until_a_statistics_record_names_it() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&one(new_files("t", "s", &["a", "b"])))
            .expect("append");
        assert_eq!(unsketched(&state, "t"), ["a", "b"]);
        assert!(
            state.tables["t"]
                .files
                .values()
                .all(|file| !file.sketch_pending),
            "the mark is not kept with the entry"
        );

        state.apply(&one(sketched("t", &["a"]))).expect("publish a");
        assert_eq!(unsketched(&state, "t"), ["b"]);

        // Named before it is added, in the same record.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![sketched("t", &["c"]), new_files("t", "s", &["c"])],
            })
            .expect("append and publish c");
        assert_eq!(unsketched(&state, "t"), ["b"]);

        // A snapshot that carries `a` and `b` in place adds no mark.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "s2", &["a", "b", "c"]), set_current("t", "s2")],
            })
            .expect("carry");
        assert_eq!(unsketched(&state, "t"), ["b"]);
        assert_eq!(retired(&state, "t"), [] as [&str; 0]);
    }

    /// A record that takes an unsketched file out of the live set marks the
    /// files it writes, which may hold its rows, and drops the file that left;
    /// one that takes out only sketched files marks nothing. A file of a
    /// snapshot dropped before it was ever live leaves the set with its entry.
    #[test]
    fn a_rewrite_of_an_unsketched_file_marks_the_files_it_writes() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "s", &["old"]), new_files("t", "s", &["a"])],
            })
            .expect("append");
        assert_eq!(unsketched(&state, "t"), ["a"]);

        // A compaction of `a` into `merged`, carrying `old` in place.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "c1", &["old", "merged"]), set_current("t", "c1")],
            })
            .expect("compact a");
        assert_eq!(retired(&state, "t"), ["a"]);
        assert_eq!(
            unsketched(&state, "t"),
            ["merged"],
            "the output holds a's rows; `old`, carried, is not marked"
        );

        state
            .apply(&one(sketched("t", &["merged"])))
            .expect("publish merged");
        // A compaction of sketched files marks nothing.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "c2", &["merged2"]), set_current("t", "c2")],
            })
            .expect("compact sketched");
        assert_eq!(unsketched(&state, "t"), [] as [&str; 0]);

        // A staged snapshot's new file, dropped before it is ever live.
        state
            .apply(&one(new_files("t", "staged", &["x"])))
            .expect("stage");
        assert_eq!(unsketched(&state, "t"), ["x"]);
        state
            .apply(&one(Action::new(Kind::RemoveFiles(
                crate::proto::RemoveBySnapshot {
                    table_id: "t".into(),
                    select: crate::proto::Select::Listed as i32,
                    snapshot_ids: vec!["staged".into()],
                },
            ))))
            .expect("drop staged");
        assert_eq!(unsketched(&state, "t"), [] as [&str; 0]);

        // A compaction that adds its outputs to a new snapshot in one record
        // and makes that snapshot current in a later one.
        state
            .apply(&one(new_files("t", "c2", &["d"])))
            .expect("append d");
        state
            .apply(&one(files("t", "c3", &["merged2", "d2"])))
            .expect("add the compaction's outputs");
        assert_eq!(
            unsketched(&state, "t"),
            ["d"],
            "the outputs are not live yet"
        );
        state
            .apply(&one(set_current("t", "c3")))
            .expect("commit the compaction");
        assert_eq!(retired(&state, "t"), ["a", "d", "merged", "old"]);
        assert_eq!(
            unsketched(&state, "t"),
            ["d2"],
            "the output the commit makes live holds d's rows; `merged2`, carried, is not marked"
        );
    }

    /// A record that clears the statistics marks every live data file: the
    /// sketches that held their rows are gone.
    #[test]
    fn clearing_the_statistics_marks_every_live_file() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![new_files("t", "s", &["a", "b"]), sketched("t", &["a", "b"])],
            })
            .expect("append and publish");
        state
            .apply(&one(new_files("t", "staged", &["x"])))
            .expect("stage a file that is not live");
        assert_eq!(unsketched(&state, "t"), ["x"]);
        state
            .apply(&one(Action::new(Kind::ClearTableStats(TableRef {
                table_id: "t".into(),
            }))))
            .expect("clear the statistics");
        assert_eq!(unsketched(&state, "t"), ["a", "b", "x"]);
    }

    /// A compaction that carries a file in place names it in its new snapshot
    /// under the same key: the record retires only the files it removes, never
    /// the carried one, even though the snapshot that held it leaves the live
    /// set.
    #[test]
    fn a_carried_file_is_never_retired() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&one(files("t", "s", &["a.vortex", "b.vortex"])))
            .expect("append");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    files("t", "s2", &["a.vortex", "c.vortex"]),
                    set_current("t", "s2"),
                ],
            })
            .expect("compact, carrying a.vortex");
        assert_eq!(retired(&state, "t"), ["b.vortex"]);
        assert_eq!(
            state.tables["t"]
                .live_keys()
                .into_iter()
                .collect::<Vec<_>>(),
            ["a.vortex", "c.vortex"]
        );

        // Carried again by a protected merge, and still never retired.
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![
                    files("t", "g1", &["a.vortex"]),
                    set_group("t", "g1"),
                    files("t", "s3", &["c.vortex"]),
                    set_current("t", "s3"),
                ],
            })
            .expect("move the current snapshot, carrying both files");
        assert_eq!(retired(&state, "t"), ["b.vortex"]);
    }

    /// The writer checks a `Prepare` on the tables it reserves as `prepare`
    /// does, so it accepts what every reader accepts: here a table whose
    /// history a build could not convert, where the retired-file guard does
    /// not apply.
    #[test]
    fn the_writer_accepts_a_prepare_on_an_unconverted_table_as_readers_do() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state.apply(&one(files("t", "s", &["a"]))).expect("append");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "s2", &["b"]), set_current("t", "s2")],
            })
            .expect("replace s");
        state
            .apply(&one(Action::new(Kind::Unconverted(Unconverted {
                table_id: "t".into(),
                method: "m".into(),
            }))))
            .expect("unconverted");
        let record = || vec![prepare("x", &["t"], vec![files("t", "s2", &["a"])])];
        let read = state.applied(&mut record(), false).map(|_| ());
        let written = state.applied_written(&mut record(), false).map(|_| ());
        assert_eq!((read, written), (Ok(()), Ok(())));
    }

    /// No record makes a retired file live again: not moving the current
    /// snapshot back to the one that held it, not protecting that snapshot, not
    /// adding the file to a live snapshot, and not adding a removed deletion
    /// vector back. Each refusal leaves the state as it was.
    #[test]
    fn a_retired_key_cannot_become_live_again() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state.apply(&one(files("t", "s", &["a"]))).expect("append");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "s2", &["b"]), set_current("t", "s2")],
            })
            .expect("replace s");
        state.apply(&one(add_dv("t", "d1", "s2"))).expect("add dv");
        state
            .apply(&one(remove_dvs("t", &["d1"])))
            .expect("drop dv");
        assert_eq!(retired(&state, "t"), ["a", "s2/deletions/d1.arrow"]);
        let settled = state.clone();

        let back = state.apply(&one(set_current("t", "s")));
        assert!(
            refused_as(&back, "retired file a is not made live again"),
            "{back:?}"
        );
        let protect = state.apply(&one(set_group("t", "s")));
        assert!(
            refused_as(&protect, "retired file a is not made live again"),
            "{protect:?}"
        );
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "s3", &["a"])],
            })
            .expect("a snapshot that is not live may name any file");
        let settled = {
            assert_eq!(state.tables["t"].retired, settled.tables["t"].retired);
            state.clone()
        };
        let readd = state.apply(&one(files("t", "s2", &["a"])));
        assert!(
            refused_as(&readd, "retired file a is not made live again"),
            "{readd:?}"
        );
        let dv_back = state.apply(&one(add_dv("t", "d1-again", "s2")));
        assert!(dv_back.is_ok(), "another deletion vector: {dv_back:?}");
        let mut same_path = add_dv("t", "d2", "s2");
        if let Some(Kind::AddDeleteFiles(a)) = &mut same_path.kind {
            a.files[0].path = "data/s2/deletions/d1.arrow".into();
        }
        let dv_again = state.apply(&one(same_path));
        assert!(
            refused_as(
                &dv_again,
                "retired file s2/deletions/d1.arrow is not made live again"
            ),
            "{dv_again:?}"
        );
        assert_eq!(state.tables["t"].retired, settled.tables["t"].retired);
        assert_eq!(state.tables["t"].current_snapshot_id, "s2");
        assert!(state.tables["t"].groups.is_empty());
    }

    fn add_inline_dv(table_id: &str, id: &str, encoding: i32) -> Action {
        add_delete_files_action(
            table_id,
            vec![DvEntry {
                id: id.into(),
                path: format!("inline:{id}"),
                format: INLINE_DELETION_FORMAT.into(),
                seq: 1,
                count: 1,
                inline: Some(InlineDeletes {
                    encoding,
                    payload: vec![1, 7],
                }),
                ..DvEntry::default()
            }],
            true,
        )
    }

    /// An inline deletion vector has no object: it is never a live key, so
    /// removing it retires nothing, and each form is added by its own action,
    /// so a build that knows only `AddDeleteFiles` refuses a record with an
    /// inline vector instead of reading it as an object it cannot find.
    #[test]
    fn an_inline_deletion_vector_is_added_by_its_own_action_and_never_retired() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state.apply(&one(files("t", "s", &["a"]))).expect("append");
        let sorted_keys = InlineDeletesEncoding::SortedKeys as i32;
        state
            .apply(&one(add_inline_dv("t", "i1", sorted_keys)))
            .expect("add inline dv");
        assert!(state.tables["t"].delete_files.contains_key("i1"));
        assert_eq!(
            state.tables["t"]
                .live_keys()
                .into_iter()
                .collect::<Vec<_>>(),
            ["a"]
        );

        // The forms do not mix: an inline entry in `AddDeleteFiles`, an object
        // in `AddInlineDeleteFiles`, and an encoding this build does not know
        // are all refused.
        let mut as_object = add_inline_dv("t", "i2", sorted_keys);
        if let Some(Kind::AddInlineDeleteFiles(a)) = as_object.kind.take() {
            as_object.kind = Some(Kind::AddDeleteFiles(a));
        }
        let refused = state.apply(&one(as_object));
        assert!(
            refused_as(
                &refused,
                "deletion vector inline:i2 is an object in AddDeleteFiles"
            ),
            "{refused:?}"
        );
        let mut object_as_inline = add_dv("t", "d1", "s");
        if let Some(Kind::AddDeleteFiles(a)) = object_as_inline.kind.take() {
            object_as_inline.kind = Some(Kind::AddInlineDeleteFiles(a));
        }
        let refused = state.apply(&one(object_as_inline));
        assert!(
            refused_as(
                &refused,
                "deletion vector data/s/deletions/d1.arrow is inline, with a known encoding, in AddInlineDeleteFiles"
            ),
            "{refused:?}"
        );
        for unknown in [InlineDeletesEncoding::Unspecified as i32, 99] {
            let refused = state.apply(&one(add_inline_dv("t", "i3", unknown)));
            assert!(
                refused_as(
                    &refused,
                    "deletion vector inline:i3 is inline, with a known encoding, in AddInlineDeleteFiles"
                ),
                "encoding {unknown}: {refused:?}"
            );
        }
        assert_eq!(state.tables["t"].delete_files.len(), 1);

        // Removal by id and by sequence cutoff takes inline vectors like any
        // other, and retires nothing.
        state
            .apply(&one(remove_dvs("t", &["i1"])))
            .expect("drop inline dv");
        assert!(state.tables["t"].delete_files.is_empty());
        assert_eq!(retired(&state, "t"), [] as [&str; 0]);
        state
            .apply(&one(add_inline_dv("t", "i4", sorted_keys)))
            .expect("add inline dv");
        state
            .apply(&one(Action::new(Kind::RemoveDeleteFiles(
                crate::proto::RemoveDeleteFiles {
                    table_id: "t".into(),
                    select: crate::proto::Select::All as i32,
                    ids: Vec::new(),
                    seq_le: Some(1),
                },
            ))))
            .expect("cutoff clear");
        assert!(state.tables["t"].delete_files.is_empty());
        assert_eq!(retired(&state, "t"), [] as [&str; 0]);
    }

    /// `ForgetRetired` removes exactly its keys from the retired set, and
    /// forgets the replaced snapshot that names one of them, whose other
    /// retired file stays retired; a live file keeps its row, even one whose
    /// key a forget lists.
    #[test]
    fn forget_removes_its_keys_and_the_snapshots_naming_them() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "s", &["a", "b"])],
            })
            .expect("append");
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![files("t", "s2", &["c"]), set_current("t", "s2")],
            })
            .expect("replace s");
        assert_eq!(retired(&state, "t"), ["a", "b"]);

        state
            .apply(&one(forget("t", &["a", "c", "nothing/here"])))
            .expect("forget");
        let table = &state.tables["t"];
        assert_eq!(retired(&state, "t"), ["b"]);
        let entries: Vec<(&str, &str)> = table
            .files
            .keys()
            .map(|(snapshot, path)| (snapshot.as_ref(), path.as_ref()))
            .collect();
        assert_eq!(entries, [("s2", "c")]);
        // `s` named `a`: kept, it would resolve to `b` alone, a manifest it
        // never had.
        assert!(table.replaced.is_empty());
        assert_eq!(table.snapshot_manifest("s"), None);

        // A checkpoint carries the retired set, and the forget after it too.
        let mut rebuilt = DatasetState::default();
        rebuilt
            .apply(&crate::checkpoint::state_as_root(&state))
            .expect("root");
        assert_eq!(rebuilt, state);
        rebuilt.apply(&one(forget("t", &["b"]))).expect("forget");
        assert!(rebuilt.tables["t"].retired.is_empty());
        assert_eq!(rebuilt.tables["t"].files.len(), 1);
    }

    #[test]
    fn a_prepared_table_refuses_other_changes_until_its_resolve_commits_the_actions() {
        let mut state = DatasetState::default();
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![create("a"), create("b")],
            })
            .expect("create");
        state
            .apply(&one(prepare("x", &["a"], vec![advance("a", 5)])))
            .expect("prepare");
        assert_eq!(state.tables["a"].seq, 0, "a prepared action is not visible");
        assert_eq!(
            state.apply(&one(advance("a", 3))),
            Err(ApplyError::Guard {
                action: "AdvanceSeq",
                table_id: "a".into(),
                guard: "no unresolved transaction 'x' reserves the table".into(),
            })
        );
        assert_eq!(
            state.apply(&one(prepare("y", &["a", "b"], vec![advance("b", 1)]))),
            Err(ApplyError::Guard {
                action: "Prepare",
                table_id: "y".into(),
                guard: "no unresolved transaction 'x' shares a table with it".into(),
            })
        );
        state
            .apply(&one(advance("b", 2)))
            .expect("b is not reserved");
        assert_eq!(
            state.apply(&one(resolve("x", &["a", "b"], true))),
            Err(ApplyError::Guard {
                action: "Resolve",
                table_id: "x".into(),
                guard: "an unresolved Prepare with the same transaction and footprint".into(),
            })
        );
        state
            .apply(&one(resolve("x", &["a"], true)))
            .expect("resolve");
        assert_eq!(state.tables["a"].seq, 5);
        assert!(state.prepared.is_empty());
        state.apply(&one(advance("a", 6))).expect("released");
        assert_eq!(state.tables["a"].seq, 6);
    }

    #[test]
    fn an_aborted_prepare_discards_its_actions_and_a_refused_one_is_not_held() {
        let mut state = DatasetState::default();
        state.apply(&one(create("a"))).expect("create");
        state
            .apply(&one(prepare("x", &["a"], vec![advance("a", 5)])))
            .expect("prepare");
        state
            .apply(&one(resolve("x", &["a"], false)))
            .expect("abort");
        assert_eq!(state.tables["a"].seq, 0);
        // An action outside the footprint is refused, and the Prepare is not held.
        assert_eq!(
            state.apply(&one(prepare("y", &["a"], vec![advance("b", 1)]))),
            Err(ApplyError::Guard {
                action: "Prepare",
                table_id: "y".into(),
                guard: "AdvanceSeq changes a table of its footprint and no table's identity".into(),
            })
        );
        assert!(state.prepared.is_empty());
        state.apply(&one(advance("a", 1))).expect("not reserved");
    }

    #[test]
    fn a_checkpoint_keeps_an_unresolved_prepare_and_its_reservation() {
        let mut state = DatasetState::default();
        state.apply(&one(create("a"))).expect("create");
        state
            .apply(&one(prepare("x", &["a"], vec![advance("a", 5)])))
            .expect("prepare");
        let mut rebuilt = DatasetState::default();
        rebuilt
            .apply(&crate::checkpoint::state_as_root(&state))
            .expect("root");
        assert_eq!(rebuilt, state);
        assert!(
            rebuilt.apply(&one(advance("a", 1))).is_err(),
            "still reserved"
        );
        rebuilt
            .apply(&one(resolve("x", &["a"], true)))
            .expect("resolve after the checkpoint");
        assert_eq!(rebuilt.tables["a"].seq, 5);
    }

    fn spec(table_id: &str, fields: &[(&str, &str)]) -> Action {
        Action::new(Kind::SetPartitionSpec(SetPartitionSpec {
            table_id: table_id.into(),
            fields: fields
                .iter()
                .map(|(name, expression)| PartitionField {
                    name: (*name).into(),
                    expression: (*expression).into(),
                    column: "c".into(),
                })
                .collect(),
        }))
    }

    fn tagged(table_id: &str, snapshot: &str, path: &str, values: &[&str]) -> Action {
        Action::new(Kind::AddFiles(AddFiles {
            table_id: table_id.into(),
            snapshot_id: snapshot.into(),
            files: vec![FileEntry {
                path: path.into(),
                rows: 1,
                partition: Some(PartitionValues {
                    values: values.iter().map(ToString::to_string).collect(),
                }),
                ..FileEntry::default()
            }],
            upsert: false,
        }))
    }

    const HOUR: (&str, &str) = ("hour", "date_trunc('hour', timestamp)");
    const TENANT: (&str, &str) = ("tenant", "bucket(64, tenant_id)");

    /// A partition spec is set while the table holds no rows, states the same
    /// fields again without change (as a checkpoint does), and is never
    /// changed, emptied or added to a table that already holds rows, whose
    /// files were not split by its fields.
    #[test]
    fn a_partition_spec_is_set_while_the_table_is_empty_and_never_changed() {
        let mut state = DatasetState::default();
        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![create_at("t"), spec("t", &[HOUR, TENANT])],
            })
            .expect("a spec in the record that creates the table");
        state
            .apply(&one(spec("t", &[HOUR, TENANT])))
            .expect("the same spec again");
        let fields = state.tables["t"]
            .partition_spec
            .as_deref()
            .map(|fields| fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>());
        assert_eq!(fields, Some(vec!["hour", "tenant"]));
        let set = state.clone();

        for (fields, expected) in [
            (&[HOUR][..], "the partition spec is never changed once set"),
            (
                &[TENANT, HOUR][..],
                "the partition spec is never changed once set",
            ),
            (&[][..], "a partition spec has at least one field"),
        ] {
            let outcome = state.apply(&one(spec("t", fields)));
            assert!(refused_as(&outcome, expected), "{fields:?}: {outcome:?}");
        }
        assert_eq!(state, set);

        state.apply(&one(create_at("v"))).expect("create v");
        let unnamed_column = Action::new(Kind::SetPartitionSpec(SetPartitionSpec {
            table_id: "v".into(),
            fields: vec![PartitionField {
                name: "hour".into(),
                expression: "date_trunc('hour', ts)".into(),
                column: String::new(),
            }],
        }));
        let outcome = state.apply(&one(unnamed_column));
        assert!(
            refused_as(&outcome, "a partition field names the column it reads"),
            "{outcome:?}"
        );
        assert_eq!(state.tables["v"].partition_spec, None);

        state.apply(&one(create_at("u"))).expect("create u");
        state
            .apply(&one(files("u", "s", &["a"])))
            .expect("an unsplit file");
        let late = state.apply(&one(spec("u", &[HOUR])));
        assert!(
            refused_as(
                &late,
                "a partition spec is set only while the table holds no rows"
            ),
            "{late:?}"
        );
        assert_eq!(state.tables["u"].partition_spec, None);
    }

    /// A file records exactly one value per field of its table's spec; a table
    /// with no spec takes no values, and a file with none (rows not split by
    /// partition) is accepted and kept without values.
    #[test]
    fn a_file_records_one_value_per_field_of_its_tables_spec() {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("plain"))).expect("create plain");
        let unpartitioned = state.apply(&one(tagged("plain", "s", "a", &["v1.i64.v31"])));
        assert!(
            refused_as(
                &unpartitioned,
                "file a of snapshot s records 1 partition values for a spec of 0 fields"
            ),
            "{unpartitioned:?}"
        );

        state
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![create_at("t"), spec("t", &[HOUR, TENANT])],
            })
            .expect("create t");
        let values = ["v1.ts_ns.v31", "v1.i64.v37"];
        state
            .apply(&one(tagged("t", "s", "a", &values)))
            .expect("one value per field");
        let short = state.apply(&one(tagged("t", "s", "b", &values[..1])));
        assert!(
            refused_as(
                &short,
                "file b of snapshot s records 1 partition values for a spec of 2 fields"
            ),
            "{short:?}"
        );
        state
            .apply(&one(files("t", "s", &["c"])))
            .expect("a file with no values");

        let table = &state.tables["t"];
        let recorded = |path: &str| {
            table
                .files
                .get(&(Arc::from("s"), Arc::from(path)))
                .map(|file| file.partition.clone())
        };
        assert_eq!(
            recorded("a"),
            Some(Some(PartitionValues {
                values: values.iter().map(ToString::to_string).collect()
            }))
        );
        assert_eq!(recorded("b"), None, "the refused file is not stored");
        assert_eq!(recorded("c"), Some(None));
    }

    /// The spec is part of a table's identity, so a transaction across
    /// datasets, which may change only data, cannot carry it.
    #[test]
    fn a_prepared_transaction_cannot_set_a_partition_spec() {
        let mut state = DatasetState::default();
        state.apply(&one(create("a"))).expect("create a");
        let outcome = state.apply(&one(prepare("x", &["a"], vec![spec("a", &[HOUR])])));
        assert!(
            refused_as(
                &outcome,
                "SetPartitionSpec changes a table of its footprint and no table's identity"
            ),
            "{outcome:?}"
        );
        assert_eq!(state.tables["a"].partition_spec, None);
        assert!(state.prepared.is_empty());
    }

    /// Applying in place restores what a refused record changed: after every
    /// record, accepted or refused, the state equals the copy-based apply's.
    #[test]
    fn a_refused_record_leaves_the_state_as_the_copy_based_apply_does() {
        let (mut refused, mut accepted) = (0, 0);
        for seed in 0..200_u64 {
            let mut rng = Lcg(seed);
            let (mut state, mut expected) = (DatasetState::default(), DatasetState::default());
            for step in 0..200 {
                let record = Record {
                    committed_unix_ms: 0,
                    actions: (0..=rng.below(4))
                        .map(|_| random_action(&mut rng))
                        .collect(),
                };
                let got = state.apply(&record);
                let want = reference_apply(&mut expected, &record);
                assert_eq!(got, want, "seed {seed} step {step}: outcome");
                assert_eq!(state, expected, "seed {seed} step {step}: state");
                if want.is_ok() {
                    accepted += 1;
                } else {
                    refused += 1;
                }
            }
        }
        // Both paths ran often: a generator that never fails a guard checks nothing.
        assert!(
            refused > 5_000 && accepted > 5_000,
            "refused {refused}, accepted {accepted}"
        );
    }

    fn replace(snapshot: &str, inputs: &[&str], outputs: &[&str], applied: &[&str]) -> Action {
        Action::new(Kind::ReplaceFiles(ReplaceFiles {
            table_id: "t".into(),
            snapshot_id: snapshot.into(),
            inputs: inputs.iter().map(ToString::to_string).collect(),
            outputs: outputs
                .iter()
                .map(|path| FileEntry {
                    path: (*path).into(),
                    rows: 2,
                    ..FileEntry::default()
                })
                .collect(),
            applied_deletes: applied.iter().map(ToString::to_string).collect(),
        }))
    }

    /// A position delete of data file `source`, named by a store location as
    /// the engine names it.
    fn position_dv(id: &str, source: &str) -> Action {
        Action::new(Kind::AddDeleteFiles(crate::proto::AddDeleteFiles {
            table_id: "t".into(),
            files: vec![DvEntry {
                id: id.into(),
                path: format!("data/deletions/{id}.arrow"),
                format: DELETION_OBJECT_FORMAT.into(),
                source: Some(format!("store/data/{source}")),
                seq: 1,
                ..DvEntry::default()
            }],
        }))
    }

    fn manifest(state: &DatasetState, snapshot: &str) -> Vec<String> {
        state.tables["t"]
            .snapshot_manifest(snapshot)
            .expect("resolves")
            .keys()
            .map(ToString::to_string)
            .collect()
    }

    /// A table whose current snapshot `s` holds `a`, `b` and `c`, with a
    /// position delete on `a`.
    fn replace_fixture() -> DatasetState {
        let mut state = DatasetState::default();
        state.apply(&one(create_at("t"))).expect("create");
        state
            .apply(&one(files("t", "s", &["a", "b", "c"])))
            .expect("files");
        state.apply(&one(position_dv("d1", "a"))).expect("dv");
        state
    }

    /// The inputs leave the current snapshot and retire with the deletion
    /// vector the outputs apply; the snapshot id stays, and so does every
    /// other file, including one added after the compaction read its inputs.
    #[test]
    fn a_replace_swaps_its_inputs_for_its_outputs_in_the_current_snapshot() {
        let mut state = replace_fixture();
        state
            .apply(&one(files("t", "s", &["late"])))
            .expect("an append after the capture");
        state
            .apply(&one(replace("s", &["a", "b"], &["m"], &["d1"])))
            .expect("replace");
        assert_eq!(state.tables["t"].current_snapshot_id, "s");
        assert_eq!(manifest(&state, "s"), ["c", "late", "m"]);
        assert_eq!(retired(&state, "t"), ["a", "b", "deletions/d1.arrow"]);
        assert!(state.tables["t"].delete_files.is_empty());
        let mut rebuilt = DatasetState::default();
        rebuilt
            .apply(&crate::checkpoint::state_as_root(&state))
            .expect("root");
        assert_eq!(rebuilt, state, "a checkpoint holds the replaced state");
    }

    /// Each guard refuses the whole record and leaves the state as it was.
    #[test]
    fn a_replace_is_refused_unless_every_guard_holds() {
        // (case, records before, the replace, guard, lost a race)
        let cases: [(&str, Vec<Action>, Action, &str, bool); 9] = [
            (
                "stale snapshot",
                vec![files("t", "s2", &["x"]), set_current("t", "s2")],
                replace("s", &["a", "b"], &["m"], &["d1"]),
                "snapshot s is no longer current: s2 is",
                true,
            ),
            (
                "input already replaced",
                vec![replace("s", &["a", "b"], &["m"], &["d1"])],
                replace("s", &["b", "c"], &["n"], &[]),
                "input b is no longer a file of snapshot s",
                true,
            ),
            (
                "delete added after the capture",
                vec![position_dv("d2", "b")],
                replace("s", &["a", "b"], &["m"], &["d1"]),
                "deletion vector d2 was added to an input after the compaction read it",
                true,
            ),
            (
                "applied delete replaced",
                vec![remove_dvs("t", &["d1"]), position_dv("d3", "a")],
                replace("s", &["a", "b"], &["m"], &["d1"]),
                "deletion vector d3 was added to an input after the compaction read it",
                true,
            ),
            (
                "applied delete is not on an input",
                vec![],
                replace("s", &["b", "c"], &["m"], &["d1"]),
                "applied deletion vector d1 is no longer on an input",
                true,
            ),
            (
                "a protected snapshot names an input",
                vec![files("t", "p", &["a"]), set_group("t", "p")],
                replace("s", &["a", "b"], &["m"], &["d1"]),
                "protected snapshot p now names input a",
                true,
            ),
            (
                "output is an input",
                vec![],
                replace("s", &["a", "b"], &["a"], &["d1"]),
                "output a is not an input",
                false,
            ),
            (
                "output already live",
                vec![],
                replace("s", &["a", "b"], &["c"], &["d1"]),
                "file c of snapshot s is new",
                false,
            ),
            (
                "no input",
                vec![],
                replace("s", &[], &["m"], &[]),
                "the replace names an input",
                false,
            ),
        ];
        for (case, before, action, guard, lost) in cases {
            let mut state = replace_fixture();
            if !before.is_empty() {
                state
                    .apply(&Record {
                        committed_unix_ms: 0,
                        actions: before,
                    })
                    .expect(case);
            }
            let unchanged = state.clone();
            let outcome = state.apply(&one(action));
            let refused = if lost {
                lost_as(&outcome, guard)
            } else {
                refused_as(&outcome, guard)
            };
            assert!(refused, "{case}: {outcome:?}");
            assert_eq!(state, unchanged, "{case}: a refused record changes nothing");
        }
    }

    /// An output the table once held and retired does not come back.
    #[test]
    fn a_replace_does_not_make_a_retired_file_live_again() {
        let mut state = replace_fixture();
        state
            .apply(&one(replace("s", &["a", "b"], &["m"], &["d1"])))
            .expect("first");
        let outcome = state.apply(&one(replace("s", &["c", "m"], &["a"], &[])));
        assert!(
            refused_as(&outcome, "retired file a is not made live again"),
            "{outcome:?}"
        );
    }

    fn written(state: &DatasetState, action: Action) -> Result<DatasetState> {
        state.applied_written(&mut [action], false)
    }

    /// A position delete this writer builds names a live data file: one of a
    /// compaction's inputs, retired since the delete was planned, is refused
    /// as lost, in an object or inline. Readers replay it either way.
    #[test]
    fn a_new_delete_on_a_file_a_replace_retired_is_lost() {
        let mut state = replace_fixture();
        written(&state, position_dv("d2", "b")).expect("b is live");
        state
            .apply(&one(replace("s", &["a", "b"], &["m"], &["d1"])))
            .expect("replace");
        let in_object = written(&state, position_dv("d2", "b"));
        assert!(
            matches!(&in_object, Err(ApplyError::Lost { guard, .. })
                if guard == "the data file b that deletion vector data/deletions/d2.arrow deletes from is no longer live: a compaction replaced it"),
            "{in_object:?}"
        );
        let mut inline = position_dv("d3", "b");
        if let Some(Kind::AddDeleteFiles(added)) = inline.kind.take() {
            let mut added = added;
            added.files[0].format = INLINE_DELETION_FORMAT.into();
            added.files[0].inline = Some(crate::proto::InlineDeletes {
                encoding: InlineDeletesEncoding::SortedPositions as i32,
                payload: Vec::new(),
            });
            inline.kind = Some(Kind::AddInlineDeleteFiles(added));
        }
        let inline = written(&state, inline);
        assert!(
            matches!(
                &inline,
                Err(ApplyError::Lost {
                    action: "AddInlineDeleteFiles",
                    ..
                })
            ),
            "{inline:?}"
        );
        written(&state, position_dv("d4", "m")).expect("the output is live");
        // Replay does not check it.
        let mut replayed = state.clone();
        replayed
            .apply(&one(position_dv("d2", "b")))
            .expect("a committed record replays");
    }

    /// A name of one small pool that data files, deletion vectors and blobs
    /// share, so one name is often held in several places.
    fn pool_name(rng: &mut Lcg) -> String {
        format!("f{}", rng.below(14))
    }

    fn pool_file(rng: &mut Lcg) -> FileEntry {
        FileEntry {
            path: pool_name(rng),
            rows: 1,
            size: i64::try_from(1 + rng.below(1_000)).unwrap_or_default(),
            sketch_pending: rng.below(2) == 0,
            ..FileEntry::default()
        }
    }

    fn pool_blob(rng: &mut Lcg) -> ObjRef {
        let bytes = vec![0; usize::try_from(rng.below(50)).unwrap_or_default()];
        match rng.below(4) {
            0 => ObjRef::of(&bytes),
            _ => ObjRef::named(&bytes, pool_name(rng)),
        }
    }

    /// A change to table `t`, whose snapshots are `s`, `p`, `q` and `n`.
    fn table_change(rng: &mut Lcg) -> Action {
        let table_id = String::from("t");
        let snapshot_id = String::from(match rng.below(5) {
            0 | 1 => "s",
            2 => "p",
            3 => "q",
            _ => "n",
        });
        let listed = Select::Listed as i32;
        Action::new(match rng.below(26) {
            17 | 18 => Kind::SetCurrentSnapshot(crate::proto::SetCurrentSnapshot {
                table_id,
                snapshot_id,
                ..Default::default()
            }),
            19 => Kind::RemoveFiles(crate::proto::RemoveBySnapshot {
                table_id,
                select: listed,
                snapshot_ids: vec![snapshot_id],
            }),
            20 => Kind::MarkUnsketched(crate::proto::FileKeys {
                table_id,
                keys: vec![pool_name(rng)],
            }),
            21 => Kind::AddInlineDeleteFiles(crate::proto::AddDeleteFiles {
                table_id,
                files: vec![DvEntry {
                    id: format!("d{}", rng.below(6)),
                    path: format!("inline:{}", pool_name(rng)),
                    format: INLINE_DELETION_FORMAT.into(),
                    source: Some(format!("store/data/{}", pool_name(rng))),
                    seq: 1,
                    inline: Some(InlineDeletes {
                        encoding: InlineDeletesEncoding::SortedPositions as i32,
                        payload: vec![1],
                    }),
                    ..DvEntry::default()
                }],
            }),
            22 => Kind::RemoveDeleteFiles(crate::proto::RemoveDeleteFiles {
                table_id,
                select: Select::All as i32,
                ..Default::default()
            }),
            23 => Kind::SetSchema(crate::proto::SetSchema {
                table_id,
                schema: Some(pool_blob(rng)),
            }),
            24 => Kind::SetPkIndex(crate::proto::SetPkIndex {
                table_id,
                snapshot_id,
                index: Some(pool_blob(rng)),
            }),
            25 => match rng.below(4) {
                0 => Kind::ClearPkIndex(TableRef { table_id }),
                1 => Kind::ClearColdFiles(TableRef { table_id }),
                2 => Kind::ClearColdStats(TableRef { table_id }),
                _ => Kind::ForgetSnapshots(crate::proto::RemoveBySnapshot {
                    table_id,
                    select: listed,
                    snapshot_ids: vec![snapshot_id],
                }),
            },
            0..=4 => Kind::AddFiles(AddFiles {
                table_id,
                snapshot_id,
                files: (0..=rng.below(3)).map(|_| pool_file(rng)).collect(),
                upsert: rng.below(3) == 0,
            }),
            5 => Kind::SetGroup(crate::proto::SetGroup {
                table_id,
                snapshot_id,
                seq: 1,
            }),
            6 => Kind::RemoveGroups(crate::proto::RemoveGroups {
                table_id,
                select: listed,
                snapshot_ids: vec![snapshot_id],
                require_present: false,
            }),
            7 | 8 => {
                let id = rng.below(6);
                Kind::AddDeleteFiles(crate::proto::AddDeleteFiles {
                    table_id,
                    files: vec![DvEntry {
                        id: format!("d{id}"),
                        path: format!("data/{}", pool_name(rng)),
                        format: DELETION_OBJECT_FORMAT.into(),
                        source: Some(format!("store/data/{}", pool_name(rng))),
                        size: i64::try_from(rng.below(100)).unwrap_or_default(),
                        seq: 1,
                        ..DvEntry::default()
                    }],
                })
            }
            9 => Kind::RemoveDeleteFiles(crate::proto::RemoveDeleteFiles {
                table_id,
                select: listed,
                ids: vec![format!("d{}", rng.below(6))],
                seq_le: None,
            }),
            10 | 11 => Kind::SetTableStats(crate::proto::SetTableStats {
                table_id,
                blob: Some(pool_blob(rng)),
                num_rows: 1,
                ndv: (rng.below(2) == 0).then(|| pool_blob(rng)),
                exact: false,
                sketched: (0..rng.below(3)).map(|_| pool_name(rng)).collect(),
            }),
            12 => Kind::ClearTableStats(TableRef { table_id }),
            13 => Kind::AddColdFiles(crate::proto::AddColdFiles {
                table_id,
                files: vec![ColdEntry {
                    url: format!("c{}", rng.below(2)),
                    stats: Some(pool_blob(rng)),
                    ..ColdEntry::default()
                }],
            }),
            14 => Kind::RetireFiles(crate::proto::RetiredFiles {
                table_id,
                files: vec![crate::proto::RetiredFile {
                    key: pool_name(rng),
                    size: 7,
                }],
            }),
            _ => Kind::ForgetRetired(crate::proto::FileKeys {
                table_id,
                keys: (0..4).map(|_| pool_name(rng)).collect(),
            }),
        })
    }

    /// A replace of some of the files `t`'s current snapshot holds in `state`,
    /// which mostly applies the deletion vectors on them.
    fn table_replace(rng: &mut Lcg, state: &DatasetState) -> Action {
        let table = &state.tables["t"];
        let mut held: Vec<String> = table
            .files
            .keys()
            .filter(|(snapshot, _)| **snapshot == *table.current_snapshot_id)
            .map(|(_, path)| path.to_string())
            .collect();
        let mut inputs = Vec::new();
        for _ in 0..=rng.below(3) {
            if !held.is_empty() {
                let at = usize::try_from(rng.below(held.len() as u64)).unwrap_or_default();
                inputs.push(held.swap_remove(at));
            }
        }
        if rng.below(12) == 0 {
            inputs.push(pool_name(rng));
        }
        let applied_deletes = table
            .delete_files
            .values()
            .filter(|dv| {
                let source = dv.source.as_deref().map(file_name);
                source.is_some_and(|source| inputs.iter().any(|input| input == source))
            })
            .map(|dv| dv.id.clone())
            .filter(|_| rng.below(20) != 0)
            .collect();
        Action::new(Kind::ReplaceFiles(ReplaceFiles {
            table_id: "t".into(),
            snapshot_id: table.current_snapshot_id.clone(),
            inputs,
            outputs: (0..rng.below(3)).map(|_| pool_file(rng)).collect(),
            applied_deletes,
        }))
    }

    /// Whether a key of `t` is both live and retired. Only a statistics record
    /// leaves one: it retires the blob it replaces without looking for a file
    /// of the same name, which no real blob, stored under `blobs/`, has.
    fn a_live_key_is_retired(state: &DatasetState) -> bool {
        let table = &state.tables["t"];
        table
            .live_keys()
            .iter()
            .any(|key| table.retired.contains_key(key))
    }

    /// The keys `t` counts as unsketched and no file entry names.
    fn unsketched_without_a_file(state: &DatasetState) -> BTreeSet<String> {
        let table = &state.tables["t"];
        table
            .unsketched
            .iter()
            .filter(|key| !table.files.keys().any(|(_, path)| **path == ***key))
            .cloned()
            .collect()
    }

    /// A record with a replace leaves the state, or the error, that comparing
    /// every live key before it and after it leaves. The comparison is the
    /// same record with a removal of no protected snapshot, which changes
    /// nothing and settles the record that way. One difference is allowed: an
    /// unsketched key without a file before the record can stay.
    #[test]
    fn a_replace_settles_its_table_as_comparing_every_live_key_does() {
        let mut met: BTreeMap<&str, usize> = BTreeMap::new();
        for seed in 0..400_u64 {
            let mut rng = Lcg(seed);
            let mut state = DatasetState::default();
            for action in [create_at("t"), create_at("u"), files("u", "s", &["f1"])] {
                state.apply(&one(action)).expect("create");
            }
            for step in 0..120 {
                if rng.below(3) != 0 {
                    let mut next = state.clone();
                    if next.apply(&one(table_change(&mut rng))).is_ok()
                        && !a_live_key_is_retired(&next)
                    {
                        state = next;
                    }
                    continue;
                }
                let mut actions: Vec<Action> =
                    (0..rng.below(4)).map(|_| table_change(&mut rng)).collect();
                let at = usize::try_from(rng.below(actions.len() as u64 + 1)).unwrap_or_default();
                actions.insert(at, table_replace(&mut rng, &state));
                let beside = rng.below(30);
                let unprepared = state.clone();
                match beside {
                    0 => actions.extend([
                        Action::new(Kind::DropTable(TableRef {
                            table_id: "t".into(),
                        })),
                        create_at("t"),
                        table_change(&mut rng),
                    ]),
                    1 => actions.extend([
                        prepare(
                            "x",
                            &["t"],
                            vec![set_group("t", "p"), set_current("t", "q")],
                        ),
                        resolve("x", &["t"], true),
                    ]),
                    2 => {
                        let change = table_change(&mut rng);
                        if state
                            .apply(&one(prepare("y", &["t"], vec![change])))
                            .is_ok()
                        {
                            actions.insert(0, resolve("y", &["t"], true));
                        }
                    }
                    3 => actions.extend([
                        Action::new(Kind::DropTable(TableRef {
                            table_id: "u".into(),
                        })),
                        create_at("u"),
                        files("u", "s", &["f1"]),
                    ]),
                    _ => {}
                }
                let record = Record {
                    committed_unix_ms: 0,
                    actions,
                };
                let mut compared = record.clone();
                compared.actions.push(Action::new(Kind::RemoveGroups(
                    crate::proto::RemoveGroups {
                        table_id: "t".into(),
                        select: Select::Listed as i32,
                        snapshot_ids: Vec::new(),
                        require_present: false,
                    },
                )));
                let before = state.clone();
                let mut want = state.clone();
                let expected = want.apply(&compared);
                let got = state.apply(&record);
                assert_eq!(got, expected, "seed {seed} step {step}: {record:?}");
                let mut count = |case: &'static str, now: bool| {
                    *met.entry(case).or_default() += usize::from(now);
                };
                let left_over = unsketched_without_a_file(&state);
                if got.is_ok() {
                    assert!(
                        left_over.is_subset(&unsketched_without_a_file(&before)),
                        "seed {seed} step {step}: {left_over:?}: {record:?}"
                    );
                    if let Some(table) = want.tables.get_mut("t") {
                        table.unsketched.extend(left_over.iter().cloned());
                    }
                }
                assert_eq!(state, want, "seed {seed} step {step}: {record:?}");

                count("accepted", got.is_ok());
                count("left over", got.is_ok() && !left_over.is_empty());
                count(
                    "made a retired key live",
                    matches!(&got, Err(ApplyError::Guard { guard, .. })
                        if guard.ends_with("is not made live again")),
                );
                let (was, is) = (&before.tables["t"], &state.tables["t"]);
                let live = is.live_keys();
                let replace = record
                    .actions
                    .iter()
                    .find_map(|action| match &action.kind {
                        Some(Kind::ReplaceFiles(replace)) => Some(replace),
                        _ => None,
                    })
                    .expect("the record has a replace");
                count("table dropped", got.is_ok() && beside == 0);
                count(
                    "transaction prepared and resolved",
                    got.is_ok() && beside == 1,
                );
                count("transaction resolved", got.is_ok() && beside == 2);
                count("other table dropped", got.is_ok() && beside == 3);
                count(
                    "beside kept replaced snapshots",
                    got.is_ok() && !was.replaced.is_empty(),
                );
                count(
                    "an input is still live",
                    got.is_ok() && replace.inputs.iter().any(|input| live.contains(input)),
                );
                count(
                    "a key that is no input is retired",
                    got.is_ok()
                        && is.retired.keys().any(|key| {
                            !was.retired.contains_key(key) && !replace.inputs.contains(key)
                        }),
                );
                count(
                    "a file became unsketched",
                    got.is_ok()
                        && is
                            .unsketched
                            .iter()
                            .any(|key| !was.unsketched.contains(key)),
                );
                if got.is_err() {
                    // Else a transaction left prepared refuses all that follows.
                    state = unprepared;
                }
            }
        }
        eprintln!("{met:?}");
        assert!(
            met.len() == 11 && met.values().all(|times| *times >= 25),
            "every case occurs often: {met:?}"
        );
    }

    /// Table statistics in the blobs `blobs/<blob>` and `blobs/<ndv>`.
    fn statistics(blob: &str, ndv: &str) -> Action {
        let named = |name: &str| ObjRef::named(name.as_bytes(), format!("blobs/{name}"));
        Action::new(Kind::SetTableStats(crate::proto::SetTableStats {
            table_id: "t".into(),
            blob: Some(named(blob)),
            num_rows: 1,
            ndv: Some(named(ndv)),
            exact: false,
            sketched: Vec::new(),
        }))
    }

    /// A record with a replace that references retired blobs again is refused
    /// and names the first of them, by key.
    #[test]
    fn a_replace_beside_retired_blobs_names_the_first_of_them() {
        let mut state = DatasetState::default();
        for action in [
            create_at("t"),
            files("t", "s", &["a", "b"]),
            statistics("2", "1"),
            statistics("4", "3"),
        ] {
            state.apply(&one(action)).expect("history");
        }
        assert_eq!(retired(&state, "t"), ["blobs/1", "blobs/2"]);
        let refused = state.apply(&Record {
            committed_unix_ms: 0,
            actions: vec![replace("s", &["a"], &["m"], &[]), statistics("2", "1")],
        });
        assert!(
            matches!(&refused, Err(ApplyError::Guard { action: "ReplaceFiles", guard, .. })
                if guard == "retired file blobs/1 is not made live again"),
            "{refused:?}"
        );
    }

    /// A file no snapshot made live is unsketched until it is forgotten, by a
    /// record of its own or by one that also replaces files.
    #[test]
    fn a_forgotten_file_is_not_unsketched() {
        let mut state = DatasetState::default();
        for action in [
            create_at("t"),
            files("t", "s", &["a", "b", "c"]),
            new_files("t", "n", &["x"]),
            Action::new(Kind::RetireFiles(crate::proto::RetiredFiles {
                table_id: "t".into(),
                files: vec![crate::proto::RetiredFile {
                    key: "x".into(),
                    size: 1,
                }],
            })),
        ] {
            state.apply(&one(action)).expect("history");
        }
        assert_eq!(unsketched(&state, "t"), ["x"]);
        let mut joined = state.clone();
        state.apply(&one(forget("t", &["x"]))).expect("forget");
        assert_eq!(unsketched(&state, "t"), [] as [&str; 0]);
        let merge = replace("s", &["a", "b"], &["m"], &[]);
        state.apply(&one(merge.clone())).expect("merge");
        joined
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![forget("t", &["x"]), merge],
            })
            .expect("both in one record");
        assert_eq!(joined, state);
    }

    /// A live file stays unsketched when a retired key of its name is forgotten.
    #[test]
    fn a_live_file_is_unsketched_after_a_blob_of_its_name_is_forgotten() {
        let mut state = DatasetState::default();
        for action in [
            create_at("t"),
            statistics("1", "3"),
            new_files("t", "s", &["blobs/1"]),
            statistics("2", "3"),
        ] {
            state.apply(&one(action)).expect("history");
        }
        assert_eq!(retired(&state, "t"), ["blobs/1"]);
        state
            .apply(&one(forget("t", &["blobs/1"])))
            .expect("forget");
        assert_eq!(retired(&state, "t"), [] as [&str; 0]);
        assert_eq!(unsketched(&state, "t"), ["blobs/1"]);
        assert!(state.tables["t"].live_keys().contains("blobs/1"));
    }

    /// A new file added to a replaced snapshot is live nowhere. Its name stays
    /// unsketched over a later replace, but not over one in the same record.
    /// Both leave the same files, and the next record that compares every live
    /// key the same unsketched ones.
    #[test]
    fn a_new_file_of_a_replaced_snapshot_changes_no_file() {
        let mut state = DatasetState::default();
        for action in [
            create_at("t"),
            files("t", "s", &["a", "b"]),
            files("t", "s2", &["a", "b"]),
            set_current("t", "s2"),
        ] {
            state.apply(&one(action)).expect("history");
        }
        let mut joined = state.clone();
        let add = new_files("t", "s", &["y"]);
        let merge = replace("s2", &["a", "b"], &["m"], &[]);
        state.apply(&one(add.clone())).expect("add");
        state.apply(&one(merge.clone())).expect("merge");
        joined
            .apply(&Record {
                committed_unix_ms: 0,
                actions: vec![add, merge],
            })
            .expect("both in one record");
        assert_eq!(unsketched(&state, "t"), ["y"]);
        assert_eq!(unsketched(&joined, "t"), [] as [&str; 0]);
        for state in [&mut state, &mut joined] {
            assert_eq!(retired(state, "t"), ["a", "b"]);
            assert_eq!(
                state.tables["t"].live_keys(),
                BTreeSet::from(["m".to_string()])
            );
            state
                .apply(&one(set_group("t", "p")))
                .expect("protect a snapshot");
            assert_eq!(unsketched(state, "t"), [] as [&str; 0]);
        }
        assert_eq!(state.tables["t"].files, joined.tables["t"].files);
    }

    /// An unsketched key without a file, which a checkpoint can state, stays
    /// over a replace. It retires, keeps and forgets the same files as a table
    /// without the key, and the next record that compares every live key drops
    /// it. So a build that keeps the key and one that dropped it accept the
    /// same records, and each other's checkpoints.
    #[test]
    fn an_unsketched_key_without_a_file_changes_no_file_and_does_not_last() {
        let mark = Action::new(Kind::MarkUnsketched(crate::proto::FileKeys {
            table_id: "t".into(),
            keys: vec!["x".into()],
        }));
        let mut without = DatasetState::default();
        for action in [create_at("t"), files("t", "s", &["a", "b", "c", "d"])] {
            without.apply(&one(action)).expect("history");
        }
        let mut state = without.clone();
        state.apply(&one(mark)).expect("mark");
        let mut protected = state.clone();
        for (record, left) in [
            (one(replace("s", &["a", "b"], &["m"], &[])), true),
            (one(forget("t", &["a"])), true),
            // Its name used again: retired and forgotten like any other.
            (one(files("t", "s", &["x"])), true),
            (one(replace("s", &["c", "x"], &["o"], &[])), false),
            (one(forget("t", &["x", "b"])), false),
        ] {
            state.apply(&record).expect("with the key");
            without.apply(&record).expect("without it");
            for state in [&state, &without] {
                let mut read = DatasetState::default();
                read.apply(&crate::state_as_root(state))
                    .expect("read its checkpoint");
                assert_eq!(&read, state, "{record:?}");
            }
            let (with, without) = (&state.tables["t"], &without.tables["t"]);
            assert_eq!(with.unsketched.contains("x"), left, "{record:?}");
            assert_eq!(with.files, without.files, "{record:?}");
            assert_eq!(with.retired, without.retired, "{record:?}");
            assert_eq!(with.live_keys(), without.live_keys(), "{record:?}");
        }
        assert_eq!(retired(&state, "t"), ["c"]);

        protected
            .apply(&one(replace("s", &["a"], &["m"], &[])))
            .expect("merge");
        assert_eq!(unsketched(&protected, "t"), ["x"], "a replace leaves it");
        protected
            .apply(&one(set_group("t", "p")))
            .expect("protect a snapshot");
        assert_eq!(unsketched(&protected, "t"), [] as [&str; 0]);
    }
}
