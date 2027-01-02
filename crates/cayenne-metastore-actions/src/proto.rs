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

//! The record format of the object-native Cayenne metastore.
//!
//! A record is the list of typed actions one metastore transaction committed.
//! Large values (schemas, NDV sketches, PK-index blobs, bloom filters, and
//! column statistics too large to carry) are immutable objects under their
//! table's directory that an action names by key, BLAKE3 digest and length;
//! small inline payloads (the inline tier's Arrow IPC rows, a table's column
//! statistics: [`ObjRef::inline`]) travel in the record.
//!
//! Protocol rules from the design: no map fields (sorted repeated entries), no
//! floating point, and a field whose zero differs from "absent" is `optional`.
//!
//! From 2.5.0 on, whatever changes what the rows mean, or has to last, is a new
//! action kind, [`Select`], encoding or [`DvEntry::format`] value, or head
//! feature, never only a new field. A build refuses one of those it does not
//! know (an [`InlineEncoding`] when it reads the rows). It drops an unknown field
//! of the messages below without an error, and its next checkpoint (inside a
//! [`Prepare`], the one after its [`Resolve`]) removes the field for good.
//!
//! A table's settings are JSON (`vortex_config_json`). A build keeps a setting
//! that it does not know, but does not follow it, so one that an older build must
//! not ignore takes a head feature. When it opens the table, it refuses an unknown
//! value of a setting that it does know. It drops an unknown member inside such a
//! setting, so a new setting is a member of its own.

/// A reference to an immutable object: its BLAKE3 digest, its length, and its
/// key under its table's directory, or the object's bytes themselves.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Message)]
pub struct ObjRef {
    #[prost(bytes = "vec", tag = "1")]
    pub digest: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub len: u64,
    /// The object's key relative to its table's directory, fresh for each
    /// upload, so no two references share an object and the table's live keys
    /// ([`crate::TableState::live_keys`]) hold it until a record drops the
    /// reference and retires it. Empty for an object named by its digest
    /// under the log's `objects/blobs/`, which nothing reclaims, and for the
    /// empty object [`Self::of`] `&[]` stands for.
    #[prost(string, tag = "3")]
    pub name: String,
    /// The object's bytes, carried in the record instead of stored as an
    /// object: a small blob that a table replaces with nearly every record
    /// (its column statistics), which as an object would leave one upload
    /// per record for the retirement sweep. Such a reference has no key, so
    /// no record retires it.
    #[prost(bytes = "vec", optional, tag = "4")]
    pub inline: Option<Vec<u8>>,
}

impl ObjRef {
    /// The reference for `bytes`, named by their digest.
    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        Self {
            digest: blake3::hash(bytes).as_bytes().to_vec(),
            len: bytes.len() as u64,
            name: String::new(),
            inline: None,
        }
    }

    /// The reference that carries `bytes` itself.
    #[must_use]
    pub fn carrying(bytes: &[u8]) -> Self {
        Self {
            inline: Some(bytes.to_vec()),
            ..Self::of(bytes)
        }
    }

    /// The reference for `bytes` stored under the table-relative key `name`.
    #[must_use]
    pub fn named(bytes: &[u8], name: String) -> Self {
        Self {
            name,
            ..Self::of(bytes)
        }
    }

    /// Whether the object holds exactly `bytes`, wherever it is stored.
    #[must_use]
    pub fn holds(&self, bytes: &[u8]) -> bool {
        self.len == bytes.len() as u64 && self.digest == blake3::hash(bytes).as_bytes()
    }

    /// The object's table-relative key, when it is stored under its table.
    #[must_use]
    pub fn key(&self) -> Option<&str> {
        (!self.name.is_empty()).then_some(self.name.as_str())
    }
}

/// One data file of a snapshot (`cayenne_snapshot_file`).
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct FileEntry {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(int64, tag = "2")]
    pub rows: i64,
    #[prost(int64, tag = "3")]
    pub size: i64,
    #[prost(int64, tag = "4")]
    pub min_seq: i64,
    #[prost(int64, tag = "5")]
    pub max_seq: i64,
    #[prost(string, optional, tag = "6")]
    pub digest: Option<String>,
    /// The file's footer statistics, recorded by the writer that wrote it. With
    /// them, `rows` is the footer's row count; without them, `rows` is a count
    /// an earlier build recorded, or 0, and the file's scans read its footer.
    #[prost(message, optional, tag = "7")]
    pub stats: Option<RecordedStats>,
    /// The partition values every row of the file shares, one per field of
    /// its table's partition spec ([`SetPartitionSpec`]). Absent when the
    /// file's rows were not split by partition: a reader then treats the file
    /// as holding any partition and never skips it on these values.
    #[prost(message, optional, tag = "8")]
    pub partition: Option<PartitionValues>,
    /// Set by the writer of a new file whose rows are in no published NDV
    /// sketch yet: applying the entry adds its key to the table's unsketched
    /// files ([`crate::state::TableState::unsketched`]). Never stored with the
    /// entry; a checkpoint states the unsketched set with `MarkUnsketched`.
    #[prost(bool, tag = "9")]
    pub sketch_pending: bool,
    /// Writers that get no `ETag` leave the file unchecked, as do earlier builds.
    #[prost(string, optional, tag = "10")]
    pub e_tag: Option<String>,
    /// The order the file's writer wrote its rows in, so compaction keeps it.
    /// Advisory: a reader never relies on it for the order of a file's rows, so
    /// a build that does not know the field may skip it. Absent when the writer
    /// recorded none.
    #[prost(message, optional, tag = "11")]
    pub layout: Option<FileLayout>,
}

/// The order a compaction wrote a data file's rows in.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Message)]
pub struct FileLayout {
    /// The columns, in order of precedence for a sort.
    #[prost(string, repeated, tag = "1")]
    pub columns: Vec<String>,
    #[prost(enumeration = "FileOrder", tag = "2")]
    pub order: i32,
}

/// How a [`FileLayout`] orders rows by its columns. A reader treats a value it
/// does not know as no layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum FileOrder {
    Unspecified = 0,
    /// Lexicographic by the columns.
    Sort = 1,
    /// Along the Hilbert curve over the columns.
    Hilbert = 2,
}

/// The values of a data file's partition fields.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Message)]
pub struct PartitionValues {
    /// One value per field of the table's partition spec, in the spec's
    /// order, each in the typed partition-key encoding (`v1.<type>.n` for
    /// NULL, `v1.<type>.v<hex>` otherwise).
    #[prost(string, repeated, tag = "1")]
    pub values: Vec<String>,
}

/// One field of a table's partition spec: an `acceleration.partition_by`
/// entry.
#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct PartitionField {
    /// The entry's name.
    #[prost(string, tag = "1")]
    pub name: String,
    /// The entry's SQL expression over one column.
    #[prost(string, tag = "2")]
    pub expression: String,
    /// The column the expression reads. Its type is part of the spec: a value
    /// hashed or truncated at one width is not the value at another, so the
    /// column is never widened in place.
    #[prost(string, tag = "3")]
    pub column: String,
}

/// A table's partition spec: the fields whose values each of its data files
/// records in [`FileEntry::partition`]. The spec is part of the table's
/// identity: it is set while the table holds no rows, and never changed.
///
/// A reader that predates this action decodes it with no kind and refuses the
/// dataset, so no build serves or rewrites a partitioned table while ignoring
/// the per-file values.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SetPartitionSpec {
    #[prost(string, tag = "1")]
    pub table_id: String,
    /// The fields, in `partition_by` order; never empty.
    #[prost(message, repeated, tag = "2")]
    pub fields: Vec<PartitionField>,
}

/// A data file's footer statistics as its writer recorded them.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RecordedStats {
    /// The statistics in Cayenne's persisted file-statistics encoding, with no
    /// deletion applied, laid out as the table schema `schema` identifies.
    #[prost(bytes = "bytes", tag = "1")]
    pub blob: prost::bytes::Bytes,
    /// The identity of that schema; a scan of another schema does not use them.
    #[prost(fixed64, tag = "2")]
    pub schema: u64,
    /// The columns the file stores as dictionaries in every chunk, read from
    /// the footer the writer wrote. Absent when the writer did not record them,
    /// which a reader of an older record gets too; present and empty when the
    /// file stores none.
    #[prost(message, optional, tag = "3")]
    pub dictionary_columns: Option<DictionaryColumns>,
    /// Absent means unknown. A present empty list covers an all-null column.
    #[prost(message, optional, tag = "4")]
    pub key_value_list: Option<KeyValueList>,
}

/// Sorted, distinct seeded XXH3-64 hashes of the non-null UTF-8 sort keys.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct KeyValueList {
    #[prost(string, tag = "1")]
    pub column: String,
    #[prost(fixed64, repeated, tag = "2")]
    pub hashes: Vec<u64>,
}

/// The top-level columns a data file stores as dictionaries in every chunk.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct DictionaryColumns {
    #[prost(message, repeated, tag = "1")]
    pub columns: Vec<DictionaryColumn>,
}

/// A column a data file stores as dictionaries in every chunk, and the most
/// values any one of those dictionaries holds.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct DictionaryColumn {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(uint64, tag = "2")]
    pub max_values: u64,
}

/// The [`DvEntry::format`] of a deletion vector stored as an object: Arrow IPC.
pub const DELETION_OBJECT_FORMAT: &str = "arrow_ipc";
/// The [`DvEntry::format`] of a deletion vector carried in the record.
pub const INLINE_DELETION_FORMAT: &str = "inline";

/// One deletion vector (`cayenne_delete_file`).
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct DvEntry {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub path: String,
    #[prost(bool, tag = "3")]
    pub relative: bool,
    /// How the vector is stored: [`DELETION_OBJECT_FORMAT`] or, with `inline`,
    /// [`INLINE_DELETION_FORMAT`]. A build refuses a record with any other value.
    #[prost(string, tag = "4")]
    pub format: String,
    #[prost(int64, tag = "5")]
    pub count: i64,
    #[prost(int64, tag = "6")]
    pub size: i64,
    #[prost(string, optional, tag = "7")]
    pub source: Option<String>,
    #[prost(int64, tag = "8")]
    pub seq: i64,
    #[prost(int64, optional, tag = "9")]
    pub reinsert: Option<i64>,
    /// The deletes themselves, for a vector carried in the record rather than in
    /// an object at `path`. Only `AddInlineDeleteFiles` adds such an entry, so a
    /// build that does not know inline vectors refuses the record instead of
    /// looking for an object that was never written.
    #[prost(message, optional, tag = "10")]
    pub inline: Option<InlineDeletes>,
}

/// The deletes of a deletion vector carried in the record.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct InlineDeletes {
    /// How `payload` is encoded: an [`InlineDeletesEncoding`] value, kept as
    /// recorded. A reader refuses a value it does not know.
    #[prost(enumeration = "InlineDeletesEncoding", tag = "1")]
    pub encoding: i32,
    #[prost(bytes = "vec", tag = "2")]
    pub payload: Vec<u8>,
}

/// One cold-tier file (`cayenne_cold_tier_file`).
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct ColdEntry {
    #[prost(string, tag = "1")]
    pub url: String,
    #[prost(int64, tag = "2")]
    pub rows: i64,
    #[prost(int64, tag = "3")]
    pub size: i64,
    #[prost(int64, tag = "4")]
    pub min_seq: i64,
    #[prost(int64, tag = "5")]
    pub max_seq: i64,
    #[prost(message, optional, tag = "6")]
    pub stats: Option<ObjRef>,
    #[prost(message, optional, tag = "7")]
    pub bloom: Option<ObjRef>,
    #[prost(message, optional, tag = "8")]
    pub key_value_list: Option<KeyValueList>,
}

/// A primary key and a sequence number.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct PkSeq {
    #[prost(bytes = "vec", tag = "1")]
    pub pk: Vec<u8>,
    #[prost(int64, tag = "2")]
    pub seq: i64,
}

/// Which rows a removal selects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Select {
    /// The listed ids.
    Listed = 0,
    /// Every row of the table.
    All = 1,
    /// Every row except the listed ids.
    AllExcept = 2,
}

/// How the `payload` of an inline data entry is encoded. The entry states it,
/// so a reader never infers the encoding from the payload's bytes, and a later
/// encoding takes the next value. A reader refuses an entry whose value it does
/// not know; it keeps the entry's bytes and value as recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum InlineEncoding {
    /// An Arrow IPC stream. The value of an entry that records none.
    ArrowIpc = 0,
    /// An Arrow IPC stream, zstd-compressed in independent frames behind a
    /// table of their lengths.
    ArrowIpcZstdFramed = 1,
}

/// How the `payload` of an inline deletion vector ([`InlineDeletes`]) is
/// encoded. A later encoding takes the next value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum InlineDeletesEncoding {
    /// No encoding recorded: a reader refuses the entry.
    Unspecified = 0,
    /// Row keys, distinct and in ascending byte order, each written as its
    /// length (a varint) followed by its bytes.
    SortedKeys = 1,
    /// File-local row positions, distinct and ascending, each written as its
    /// difference from the one before (a varint; the first from 0).
    SortedPositions = 2,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct CreateTable {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub path: String,
    #[prost(bool, tag = "4")]
    pub path_is_relative: bool,
    #[prost(message, optional, tag = "5")]
    pub schema: Option<ObjRef>,
    #[prost(string, optional, tag = "6")]
    pub primary_key_json: Option<String>,
    #[prost(string, optional, tag = "7")]
    pub on_conflict_json: Option<String>,
    #[prost(string, optional, tag = "8")]
    pub partition_column: Option<String>,
    #[prost(string, optional, tag = "9")]
    pub vortex_config_json: Option<String>,
    #[prost(string, tag = "10")]
    pub current_snapshot_id: String,
    #[prost(int64, tag = "11")]
    pub seq: i64,
    // Tag 12 is reserved.
    /// How many snapshots the table's records have taken out of the live set:
    /// the newest [`SnapshotDelta::generation`]. A checkpoint states it.
    #[prost(uint64, tag = "13")]
    pub snapshot_departures: u64,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct TableRef {
    #[prost(string, tag = "1")]
    pub table_id: String,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SetSchema {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(message, optional, tag = "2")]
    pub schema: Option<ObjRef>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SetConfig {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, optional, tag = "2")]
    pub vortex_config_json: Option<String>,
    #[prost(string, optional, tag = "3")]
    pub on_conflict_json: Option<String>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SetCurrentSnapshot {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub snapshot_id: String,
    /// Guard: the pointer must still be here.
    #[prost(string, optional, tag = "3")]
    pub expected_previous: Option<String>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AdvanceSeq {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(int64, tag = "2")]
    pub to: i64,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AddFiles {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub snapshot_id: String,
    #[prost(message, repeated, tag = "3")]
    pub files: Vec<FileEntry>,
    /// Replace an existing entry instead of requiring the name to be free.
    #[prost(bool, tag = "4")]
    pub upsert: bool,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RemoveBySnapshot {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(enumeration = "Select", tag = "2")]
    pub select: i32,
    #[prost(string, repeated, tag = "3")]
    pub snapshot_ids: Vec<String>,
}

/// Data files and deletion vectors of one table, by key: the path relative to
/// the table that [`crate::TableState::file_key`] and
/// [`crate::TableState::delete_file_key`] give. Retired by `RetireFiles`
/// ([`RetiredFiles`]), forgotten by `ForgetRetired` once deleted.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct FileKeys {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, repeated, tag = "2")]
    pub keys: Vec<String>,
}

/// Objects of one table whose deletion is pending, each with its size.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RetiredFiles {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(message, repeated, tag = "2")]
    pub files: Vec<RetiredFile>,
}

/// A retired object: its key, as [`FileKeys`] gives it, and the bytes it takes
/// in storage, so the sweep that deletes it can count them after every entry
/// naming it is gone.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RetiredFile {
    #[prost(string, tag = "1")]
    pub key: String,
    /// The size the data file's entry, the deletion vector or the blob
    /// reference recorded, or the store's listing gave for an object no state
    /// named. 0 when the writer that retired it did not know it.
    #[prost(uint64, tag = "2")]
    pub size: u64,
}

/// A replaced snapshot's manifest, kept as a delta from its successor: the
/// table's current snapshot when a record took it out of the live set. It
/// resolves to the successor's files, less `added` and the paths `own` names,
/// each with the range from `exceptions` or else `range` (else the
/// successor's), plus every entry of `own`. The successor may itself be
/// replaced, so a snapshot resolves through a chain of deltas to a live one.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SnapshotDelta {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub snapshot_id: String,
    #[prost(string, tag = "3")]
    pub successor: String,
    /// The snapshot's whole entry for each file whose entry differs from the
    /// successor's beyond its range, or that the successor does not name.
    #[prost(message, repeated, tag = "4")]
    pub own: Vec<FileEntry>,
    /// Paths the successor names and the snapshot does not.
    #[prost(string, repeated, tag = "5")]
    pub added: Vec<String>,
    /// The range most shared files carry in the snapshot.
    #[prost(message, optional, tag = "6")]
    pub range: Option<SeqRange>,
    /// Shared files whose range differs from `range`.
    #[prost(message, repeated, tag = "7")]
    pub exceptions: Vec<SeqRangeException>,
    /// Which departure of the table kept this delta: a snapshot made live
    /// again and replaced again is kept under a new generation, so a sweep's
    /// timer for the earlier one does not apply to it.
    #[prost(uint64, tag = "8")]
    pub generation: u64,
}

/// A commit-sequence range, inclusive.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct SeqRange {
    #[prost(int64, tag = "1")]
    pub min: i64,
    #[prost(int64, tag = "2")]
    pub max: i64,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SeqRangeException {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(message, optional, tag = "2")]
    pub range: Option<SeqRange>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SetGroup {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub snapshot_id: String,
    #[prost(int64, tag = "3")]
    pub seq: i64,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RemoveGroups {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(enumeration = "Select", tag = "2")]
    pub select: i32,
    #[prost(string, repeated, tag = "3")]
    pub snapshot_ids: Vec<String>,
    /// Guard: every listed group must exist.
    #[prost(bool, tag = "4")]
    pub require_present: bool,
}

/// A compaction committed in place: `inputs` leave the manifest of
/// `snapshot_id`, the current snapshot, and `outputs` join it, with the
/// position deletes in `applied_deletes` (the deletion vectors the outputs
/// already apply) retired with the inputs. No other file's entry changes, so
/// files added to the snapshot while the compaction ran stay as they are.
///
/// Guards: `snapshot_id` is the table's current snapshot; every input is in
/// its manifest; `applied_deletes` are exactly the deletion vectors whose
/// source data file is an input, matched by file name; each output is a new
/// file, as for `AddFiles`, and none is an input. A build that does not know
/// this action refuses the record rather than miss the files it retires.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct ReplaceFiles {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub snapshot_id: String,
    /// Paths of the files the compaction read, as the manifest names them.
    #[prost(string, repeated, tag = "3")]
    pub inputs: Vec<String>,
    #[prost(message, repeated, tag = "4")]
    pub outputs: Vec<FileEntry>,
    /// Ids of the deletion vectors the outputs apply.
    #[prost(string, repeated, tag = "5")]
    pub applied_deletes: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AddDeleteFiles {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(message, repeated, tag = "2")]
    pub files: Vec<DvEntry>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RemoveDeleteFiles {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(enumeration = "Select", tag = "2")]
    pub select: i32,
    #[prost(string, repeated, tag = "3")]
    pub ids: Vec<String>,
    /// With `All`: only deletion vectors at or below this `seq`.
    #[prost(int64, optional, tag = "4")]
    pub seq_le: Option<i64>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SetTableStats {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(message, optional, tag = "2")]
    pub blob: Option<ObjRef>,
    #[prost(int64, tag = "3")]
    pub num_rows: i64,
    #[prost(message, optional, tag = "4")]
    pub ndv: Option<ObjRef>,
    #[prost(bool, tag = "5")]
    pub exact: bool,
    /// Keys of the data files whose rows `ndv` now holds: applying the
    /// record removes them from the table's unsketched files.
    #[prost(string, repeated, tag = "6")]
    pub sketched: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AddColdFiles {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(message, repeated, tag = "2")]
    pub files: Vec<ColdEntry>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SetPkIndex {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub snapshot_id: String,
    #[prost(message, optional, tag = "3")]
    pub index: Option<ObjRef>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct IndexRun {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub index_key: String,
    #[prost(string, tag = "3")]
    pub run_name: String,
    #[prost(uint64, tag = "4")]
    pub rows: u64,
    #[prost(uint64, tag = "5")]
    pub size: u64,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct InlinedData {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub id: String,
    #[prost(string, optional, tag = "3")]
    pub partition_key: Option<String>,
    /// The rows themselves, inline in the record.
    #[prost(bytes = "vec", tag = "4")]
    pub payload: Vec<u8>,
    #[prost(int64, tag = "5")]
    pub count: i64,
    #[prost(int64, tag = "6")]
    pub seq: i64,
    #[prost(string, tag = "7")]
    pub created_at: String,
    /// How `payload` is encoded: an [`InlineEncoding`] value, kept as recorded
    /// when this build does not know it.
    #[prost(enumeration = "InlineEncoding", tag = "8")]
    pub encoding: i32,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct UpdateInlinedData {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub id: String,
    #[prost(bytes = "vec", tag = "3")]
    pub payload: Vec<u8>,
    #[prost(int64, tag = "4")]
    pub count: i64,
    /// Guard: the SQL transaction required this inline row to exist.
    #[prost(bool, tag = "5")]
    pub require_present: bool,
    /// How `payload` is encoded: an [`InlineEncoding`] value. It replaces the
    /// row's recorded encoding together with its payload.
    #[prost(enumeration = "InlineEncoding", tag = "6")]
    pub encoding: i32,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct RemoveInlined {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(enumeration = "Select", tag = "2")]
    pub select: i32,
    #[prost(string, repeated, tag = "3")]
    pub ids: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct InlinedDelete {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub id: String,
    #[prost(bytes = "vec", tag = "3")]
    pub payload: Vec<u8>,
    #[prost(int64, tag = "4")]
    pub count: i64,
    #[prost(int64, tag = "5")]
    pub seq: i64,
    #[prost(bool, tag = "6")]
    pub published: bool,
    /// An identical existing entry is a no-op; a different one is an error.
    #[prost(bool, tag = "7")]
    pub idempotent: bool,
    #[prost(string, tag = "8")]
    pub created_at: String,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct SetInlinedDeletesPublished {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(enumeration = "Select", tag = "2")]
    pub select: i32,
    #[prost(string, repeated, tag = "3")]
    pub ids: Vec<String>,
    #[prost(bool, tag = "4")]
    pub published: bool,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AddKeys {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(message, repeated, tag = "2")]
    pub keys: Vec<PkSeq>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct ClearInsertRecords {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(int64, optional, tag = "2")]
    pub seq_le: Option<i64>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AddPartition {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub partition_id: String,
    #[prost(string, repeated, tag = "3")]
    pub columns: Vec<String>,
    #[prost(string, repeated, tag = "4")]
    pub values: Vec<String>,
    #[prost(string, tag = "5")]
    pub path: String,
    #[prost(bool, tag = "6")]
    pub path_is_relative: bool,
    #[prost(int64, tag = "7")]
    pub record_count: i64,
    #[prost(int64, tag = "8")]
    pub size: i64,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AdvanceSourcePosition {
    #[prost(string, tag = "1")]
    pub source: String,
    #[prost(string, tag = "2")]
    pub partition: String,
    #[prost(bytes = "vec", tag = "3")]
    pub position: Vec<u8>,
    /// Remove the entry instead of setting it.
    #[prost(bool, tag = "4")]
    pub clear: bool,
}

/// A mutation the tap saw but no converted method described. The state of
/// `table_id` is unknown after it, so the differential skips that table until
/// it is resynchronized.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Unconverted {
    #[prost(string, tag = "1")]
    pub table_id: String,
    #[prost(string, tag = "2")]
    pub method: String,
}

/// The first half of a transaction across datasets, on one participant: its
/// actions apply only at a matching [`Resolve`] that commits. Until then no
/// other record may change a table in `footprint` (the reservation).
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Prepare {
    #[prost(string, tag = "1")]
    pub txn: String,
    /// Sorted table ids.
    #[prost(string, repeated, tag = "2")]
    pub footprint: Vec<String>,
    /// The prepared actions, as an encoded [`Record`].
    #[prost(bytes = "vec", tag = "3")]
    pub actions: Vec<u8>,
}

/// The outcome of a prepared transaction, copied from its decision so replay
/// never reads the decision object.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Resolve {
    #[prost(string, tag = "1")]
    pub txn: String,
    /// Sorted table ids; must equal the `Prepare`'s.
    #[prost(string, repeated, tag = "2")]
    pub footprint: Vec<String>,
    #[prost(bool, tag = "3")]
    pub commit: bool,
}

/// A transaction across datasets' logs, created before its first `Prepare`
/// at `transactions/<id>/intent`.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Intent {
    #[prost(message, repeated, tag = "1")]
    pub participants: Vec<Participant>,
    /// Milliseconds since the Unix epoch after which any process may abort.
    #[prost(int64, tag = "2")]
    pub deadline_unix_millis: i64,
}

/// One log in a transaction across datasets.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Participant {
    /// The dataset folder under `datasets/`; empty for the name registry's log.
    #[prost(string, tag = "1")]
    pub folder: String,
    /// The lease generation the coordinator writes this log's `Prepare` under.
    /// Once the log's head lease is past it, no `Prepare` of the transaction can
    /// land there.
    #[prost(uint64, tag = "2")]
    pub lease: u64,
}

/// The outcome of a transaction across datasets, created if absent at
/// `transactions/<id>/decision`.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Decision {
    #[prost(enumeration = "Outcome", tag = "1")]
    pub outcome: i32,
}

/// A transaction's outcome. Zero is no outcome, so a decision that decodes to
/// it is unreadable rather than an abort.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Outcome {
    Unspecified = 0,
    Commit = 1,
    Abort = 2,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Action {
    #[prost(
        oneof = "action::Kind",
        tags = "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 42, 43, 44, 45, 46, 47, 48, 49, 50"
    )]
    pub kind: Option<action::Kind>,
}

pub mod action {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Kind {
        #[prost(message, tag = "1")]
        CreateTable(super::CreateTable),
        #[prost(message, tag = "2")]
        DropTable(super::TableRef),
        #[prost(message, tag = "3")]
        SetSchema(super::SetSchema),
        #[prost(message, tag = "4")]
        SetConfig(super::SetConfig),
        #[prost(message, tag = "5")]
        SetCurrentSnapshot(super::SetCurrentSnapshot),
        #[prost(message, tag = "6")]
        AdvanceSeq(super::AdvanceSeq),
        #[prost(message, tag = "7")]
        AddFiles(super::AddFiles),
        #[prost(message, tag = "8")]
        RemoveFiles(super::RemoveBySnapshot),
        // Reserve tags 9 and 10 for replay only. Both messages carry the
        // table ID in field 1 for Prepare's footprint check. TableRef skips
        // the obsolete statistics and snapshot selectors.
        #[prost(message, tag = "9")]
        RetiredSetFileStats(super::TableRef),
        #[prost(message, tag = "10")]
        RetiredRemoveFileStats(super::TableRef),
        #[prost(message, tag = "11")]
        SetGroup(super::SetGroup),
        #[prost(message, tag = "12")]
        RemoveGroups(super::RemoveGroups),
        #[prost(message, tag = "13")]
        AddDeleteFiles(super::AddDeleteFiles),
        #[prost(message, tag = "14")]
        RemoveDeleteFiles(super::RemoveDeleteFiles),
        #[prost(message, tag = "15")]
        SetTableStats(super::SetTableStats),
        #[prost(message, tag = "16")]
        ClearTableStats(super::TableRef),
        #[prost(message, tag = "17")]
        AddColdFiles(super::AddColdFiles),
        #[prost(message, tag = "18")]
        ClearColdFiles(super::TableRef),
        #[prost(message, tag = "19")]
        ClearColdStats(super::TableRef),
        #[prost(message, tag = "20")]
        SetPkIndex(super::SetPkIndex),
        #[prost(message, tag = "21")]
        ClearPkIndex(super::TableRef),
        #[prost(message, tag = "22")]
        AddIndexRun(super::IndexRun),
        #[prost(message, tag = "23")]
        RemoveIndexRun(super::IndexRun),
        #[prost(message, tag = "24")]
        AddInlinedData(super::InlinedData),
        #[prost(message, tag = "25")]
        UpdateInlinedData(super::UpdateInlinedData),
        #[prost(message, tag = "26")]
        RemoveInlinedData(super::RemoveInlined),
        #[prost(message, tag = "27")]
        AddInlinedDelete(super::InlinedDelete),
        #[prost(message, tag = "28")]
        SetInlinedDeletesPublished(super::SetInlinedDeletesPublished),
        #[prost(message, tag = "29")]
        RemoveInlinedDeletes(super::RemoveInlined),
        #[prost(message, tag = "30")]
        AddInsertRecords(super::AddKeys),
        #[prost(message, tag = "31")]
        ClearInsertRecords(super::ClearInsertRecords),
        #[prost(message, tag = "32")]
        MarkDirty(super::AddKeys),
        #[prost(message, tag = "33")]
        ClearDelivered(super::AddKeys),
        #[prost(message, tag = "34")]
        AddPartition(super::AddPartition),
        #[prost(message, tag = "35")]
        AdvanceSourcePosition(super::AdvanceSourcePosition),
        #[prost(message, tag = "36")]
        Unconverted(super::Unconverted),
        #[prost(message, tag = "37")]
        Prepare(super::Prepare),
        #[prost(message, tag = "38")]
        Resolve(super::Resolve),
        // Tags 39 and 40 held retirement by snapshot, and tag 41 retirement
        // without sizes, in builds before 2.5.0; a record with them decodes
        // with no kind and is refused.
        /// Objects whose deletion is pending, with their sizes. A record that
        /// takes a file out of the live set retires it without this action,
        /// at the size its entry recorded; a checkpoint states the retired set
        /// with it, and the orphan sweep and lookup-index runs retire objects
        /// no live key names with it.
        #[prost(message, tag = "50")]
        RetireFiles(super::RetiredFiles),
        /// Retired files that are deleted: they leave the retired set, with
        /// every entry and statistics row that names them.
        #[prost(message, tag = "42")]
        ForgetRetired(super::FileKeys),
        /// The table's partition spec.
        #[prost(message, tag = "43")]
        SetPartitionSpec(super::SetPartitionSpec),
        /// A replaced snapshot's delta. A record that takes a snapshot out of
        /// the live set keeps it as a delta without this action; only a
        /// checkpoint states the kept deltas with it.
        #[prost(message, tag = "44")]
        SetSnapshotDelta(super::SnapshotDelta),
        /// Replaced snapshots no query reads any more: they leave the state,
        /// with every replaced snapshot that resolves through them.
        #[prost(message, tag = "45")]
        ForgetSnapshots(super::RemoveBySnapshot),
        /// `AddFiles` of `snapshot_id` by reference: its files are the delta
        /// resolved against the manifest of `successor` (the snapshot it carries
        /// files from) as the state holds it when the action applies, so a
        /// record names only what differs from that snapshot. A build that
        /// does not know this action refuses the record rather than miss files.
        #[prost(message, tag = "46")]
        AddFilesFrom(super::SnapshotDelta),
        /// `AddDeleteFiles` of deletion vectors whose deletes the entries carry
        /// (`DvEntry::inline`) and which have no object. A build that does not
        /// know this action refuses the record rather than miss deletes.
        #[prost(message, tag = "47")]
        AddInlineDeleteFiles(super::AddDeleteFiles),
        /// Data files whose rows are in no published NDV sketch. A new file's
        /// entry marks it (`FileEntry::sketch_pending`) without this action;
        /// only a checkpoint states the unsketched set with it.
        #[prost(message, tag = "48")]
        MarkUnsketched(super::FileKeys),
        /// A compaction committed in place on the current snapshot
        /// ([`super::ReplaceFiles`]).
        #[prost(message, tag = "49")]
        ReplaceFiles(super::ReplaceFiles),
    }
}

/// The actions of one committed metastore transaction.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Record {
    #[prost(message, repeated, tag = "1")]
    pub actions: Vec<Action>,
    /// When the writer built this record to commit it, as Unix milliseconds on
    /// its clock; 0 for a record from a writer that did not record it.
    #[prost(uint64, tag = "2")]
    pub committed_unix_ms: u64,
}

impl Action {
    #[must_use]
    pub fn new(kind: action::Kind) -> Self {
        Self { kind: Some(kind) }
    }

    /// The table the action changes, if it changes one.
    #[must_use]
    pub fn table_id(&self) -> Option<&str> {
        use action::Kind;
        Some(match self.kind.as_ref()? {
            Kind::CreateTable(a) => &a.table_id,
            Kind::DropTable(a)
            | Kind::RetiredSetFileStats(a)
            | Kind::RetiredRemoveFileStats(a)
            | Kind::ClearTableStats(a)
            | Kind::ClearColdFiles(a)
            | Kind::ClearColdStats(a)
            | Kind::ClearPkIndex(a) => &a.table_id,
            Kind::SetSchema(a) => &a.table_id,
            Kind::SetConfig(a) => &a.table_id,
            Kind::SetCurrentSnapshot(a) => &a.table_id,
            Kind::AdvanceSeq(a) => &a.table_id,
            Kind::AddFiles(a) => &a.table_id,
            Kind::ReplaceFiles(a) => &a.table_id,
            Kind::RemoveFiles(a) | Kind::ForgetSnapshots(a) => &a.table_id,
            Kind::SetGroup(a) => &a.table_id,
            Kind::RemoveGroups(a) => &a.table_id,
            Kind::AddDeleteFiles(a) | Kind::AddInlineDeleteFiles(a) => &a.table_id,
            Kind::RemoveDeleteFiles(a) => &a.table_id,
            Kind::SetTableStats(a) => &a.table_id,
            Kind::AddColdFiles(a) => &a.table_id,
            Kind::SetPkIndex(a) => &a.table_id,
            Kind::AddIndexRun(a) | Kind::RemoveIndexRun(a) => &a.table_id,
            Kind::AddInlinedData(a) => &a.table_id,
            Kind::UpdateInlinedData(a) => &a.table_id,
            Kind::RemoveInlinedData(a) | Kind::RemoveInlinedDeletes(a) => &a.table_id,
            Kind::AddInlinedDelete(a) => &a.table_id,
            Kind::SetInlinedDeletesPublished(a) => &a.table_id,
            Kind::AddInsertRecords(a) | Kind::MarkDirty(a) | Kind::ClearDelivered(a) => &a.table_id,
            Kind::ClearInsertRecords(a) => &a.table_id,
            Kind::AddPartition(a) => &a.table_id,
            Kind::Unconverted(a) => &a.table_id,
            Kind::RetireFiles(a) => &a.table_id,
            Kind::ForgetRetired(a) | Kind::MarkUnsketched(a) => &a.table_id,
            Kind::SetPartitionSpec(a) => &a.table_id,
            Kind::SetSnapshotDelta(a) | Kind::AddFilesFrom(a) => &a.table_id,
            Kind::AdvanceSourcePosition(_) | Kind::Prepare(_) | Kind::Resolve(_) => return None,
        })
    }

    /// A short name for reports.
    #[must_use]
    pub fn name(&self) -> &'static str {
        use action::Kind;
        match &self.kind {
            None => "Empty",
            Some(kind) => match kind {
                Kind::CreateTable(_) => "CreateTable",
                Kind::DropTable(_) => "DropTable",
                Kind::SetSchema(_) => "SetSchema",
                Kind::SetConfig(_) => "SetConfig",
                Kind::SetCurrentSnapshot(_) => "SetCurrentSnapshot",
                Kind::AdvanceSeq(_) => "AdvanceSeq",
                Kind::AddFiles(_) => "AddFiles",
                Kind::RemoveFiles(_) => "RemoveFiles",
                Kind::RetiredSetFileStats(_) => "SetFileStats",
                Kind::RetiredRemoveFileStats(_) => "RemoveFileStats",
                Kind::SetGroup(_) => "SetGroup",
                Kind::RemoveGroups(_) => "RemoveGroups",
                Kind::AddDeleteFiles(_) => "AddDeleteFiles",
                Kind::RemoveDeleteFiles(_) => "RemoveDeleteFiles",
                Kind::SetTableStats(_) => "SetTableStats",
                Kind::ClearTableStats(_) => "ClearTableStats",
                Kind::AddColdFiles(_) => "AddColdFiles",
                Kind::ClearColdFiles(_) => "ClearColdFiles",
                Kind::ClearColdStats(_) => "ClearColdStats",
                Kind::SetPkIndex(_) => "SetPkIndex",
                Kind::ClearPkIndex(_) => "ClearPkIndex",
                Kind::AddIndexRun(_) => "AddIndexRun",
                Kind::RemoveIndexRun(_) => "RemoveIndexRun",
                Kind::AddInlinedData(_) => "AddInlinedData",
                Kind::UpdateInlinedData(_) => "UpdateInlinedData",
                Kind::RemoveInlinedData(_) => "RemoveInlinedData",
                Kind::AddInlinedDelete(_) => "AddInlinedDelete",
                Kind::SetInlinedDeletesPublished(_) => "SetInlinedDeletesPublished",
                Kind::RemoveInlinedDeletes(_) => "RemoveInlinedDeletes",
                Kind::AddInsertRecords(_) => "AddInsertRecords",
                Kind::ClearInsertRecords(_) => "ClearInsertRecords",
                Kind::MarkDirty(_) => "MarkDirty",
                Kind::ClearDelivered(_) => "ClearDelivered",
                Kind::AddPartition(_) => "AddPartition",
                Kind::AdvanceSourcePosition(_) => "AdvanceSourcePosition",
                Kind::Unconverted(_) => "Unconverted",
                Kind::Prepare(_) => "Prepare",
                Kind::Resolve(_) => "Resolve",
                Kind::RetireFiles(_) => "RetireFiles",
                Kind::ForgetRetired(_) => "ForgetRetired",
                Kind::SetPartitionSpec(_) => "SetPartitionSpec",
                Kind::SetSnapshotDelta(_) => "SetSnapshotDelta",
                Kind::ForgetSnapshots(_) => "ForgetSnapshots",
                Kind::AddFilesFrom(_) => "AddFilesFrom",
                Kind::AddInlineDeleteFiles(_) => "AddInlineDeleteFiles",
                Kind::MarkUnsketched(_) => "MarkUnsketched",
                Kind::ReplaceFiles(_) => "ReplaceFiles",
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use prost::Message;

    use super::{Action, DictionaryColumn, DictionaryColumns, RecordedStats};

    /// The tags in `text`'s `prost` attributes whose name is `attribute`
    /// (`tag` or `tags`), in this file's source.
    fn source_tags(text: &str, attribute: &str) -> BTreeSet<u32> {
        let marker = format!("{attribute} = \"");
        text.match_indices(&marker)
            .flat_map(|(at, _)| {
                let rest = &text[at + marker.len()..];
                let list = &rest[..rest.find('"').expect("a closing quote")];
                list.split(',')
                    .map(|tag| tag.trim().parse::<u32>().expect("a numeric tag"))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// An action's kind decodes at exactly the tags its variants declare: the
    /// oneof field lists each variant's tag and no other. A variant missing
    /// from the list decodes as an empty action and is refused; a listed tag
    /// with no variant panics the decoder. An unknown tag decodes with no kind.
    #[test]
    fn an_action_decodes_at_exactly_its_variants_tags() {
        let source = include_str!("proto.rs");
        let action = &source[source.find("pub struct Action {").expect("Action")..];
        let listed = source_tags(&action[..action.find("pub kind").expect("kind")], "tags");
        let module = &source[source.find("pub mod action {").expect("the action module")..];
        let declared = source_tags(&module[..module.find("\n}\n").expect("its end")], "tag");
        assert_eq!(listed, declared, "the oneof lists its variants' tags");

        for tag in 1..=64_u32 {
            // An empty message at field `tag`, length-delimited.
            let mut bytes = Vec::new();
            prost::encoding::encode_key(
                tag,
                prost::encoding::WireType::LengthDelimited,
                &mut bytes,
            );
            bytes.push(0);
            let decoded = std::panic::catch_unwind(|| Action::decode(bytes.as_slice()))
                .unwrap_or_else(|_| panic!("decoding tag {tag} panics"))
                .unwrap_or_else(|error| panic!("decoding tag {tag}: {error}"));
            match decoded.kind {
                Some(_) => {
                    assert!(declared.contains(&tag), "tag {tag} decodes to a kind");
                    let (again, _) =
                        prost::encoding::decode_key(&mut decoded.encode_to_vec().as_slice())
                            .expect("a key");
                    assert_eq!(again, tag, "tag {tag} encodes back at its tag");
                }
                None => assert!(!declared.contains(&tag), "tag {tag} decodes to no kind"),
            }
        }
    }

    #[test]
    fn an_earlier_file_entry_has_no_expected_etag() {
        #[derive(Clone, PartialEq, Message)]
        struct EarlierFile {
            #[prost(string, tag = "1")]
            path: String,
            #[prost(string, optional, tag = "6")]
            digest: Option<String>,
            #[prost(bool, tag = "9")]
            sketch_pending: bool,
        }
        let earlier = EarlierFile {
            path: "a.vortex".into(),
            digest: Some("xxh3-128:abcd".into()),
            sketch_pending: true,
        };
        let mut file =
            super::FileEntry::decode(earlier.encode_to_vec().as_slice()).expect("earlier file");
        assert_eq!(file.e_tag, None);
        file.e_tag = Some("v1".into());
        let bytes = file.encode_to_vec();
        assert!(
            bytes.ends_with(&[0x52, 2, b'v', b'1']),
            "optional string tag 10"
        );
        assert_eq!(
            EarlierFile::decode(bytes.as_slice()).expect("older reader"),
            earlier
        );
    }

    #[derive(Clone, PartialEq, Eq, prost::Message)]
    struct RecordedStatsWithoutKeyValueList {
        #[prost(bytes = "bytes", tag = "1")]
        blob: prost::bytes::Bytes,
        #[prost(fixed64, tag = "2")]
        schema: u64,
        #[prost(message, optional, tag = "3")]
        dictionary_columns: Option<DictionaryColumns>,
    }

    #[test]
    fn key_value_list_survives_the_wire_and_older_readers_ignore_it() {
        let older = RecordedStatsWithoutKeyValueList {
            blob: prost::bytes::Bytes::from_static(b"stats"),
            schema: 7,
            dictionary_columns: Some(DictionaryColumns::default()),
        };
        let mut stats = RecordedStats::decode(older.encode_to_vec().as_slice())
            .expect("decode pre-list statistics");
        assert_eq!(stats.key_value_list, None);
        for hashes in [vec![], vec![0, 7, u64::MAX]] {
            stats.key_value_list = Some(super::KeyValueList {
                column: "ScopeName".into(),
                hashes,
            });
            let bytes = stats.encode_to_vec();
            assert_eq!(RecordedStats::decode(bytes.as_slice()).expect("decode list"), stats);
            assert_eq!(
                RecordedStatsWithoutKeyValueList::decode(bytes.as_slice())
                    .expect("older reader skips the list"),
                older
            );
        }
    }

    /// [`RecordedStats`] as a build that predates its dictionary columns reads it.
    #[derive(Clone, PartialEq, Eq, prost::Message)]
    struct RecordedStatsWithoutDictionaryColumns {
        #[prost(bytes = "bytes", tag = "1")]
        blob: prost::bytes::Bytes,
        #[prost(fixed64, tag = "2")]
        schema: u64,
    }

    /// A file's dictionary columns survive encoding, and a recorded empty list
    /// stays apart from none recorded. A build that predates the field reads a
    /// record carrying it, and a record without it reads as none recorded.
    #[test]
    fn recorded_stats_dictionary_columns_survive_the_wire() {
        let blob = prost::bytes::Bytes::from_static(b"stats");
        let older = RecordedStatsWithoutDictionaryColumns {
            blob: blob.clone(),
            schema: 7,
        };
        for dictionary_columns in [
            None,
            Some(DictionaryColumns::default()),
            Some(DictionaryColumns {
                columns: vec![
                    DictionaryColumn {
                        name: "service".into(),
                        max_values: 8,
                    },
                    DictionaryColumn {
                        name: "url.path".into(),
                        max_values: u64::MAX,
                    },
                ],
            }),
        ] {
            let written = RecordedStats {
                blob: blob.clone(),
                schema: 7,
                dictionary_columns,
                key_value_list: None,
            };
            let bytes = written.encode_to_vec();
            assert_eq!(
                RecordedStats::decode(bytes.as_slice()).expect("decode the record"),
                written
            );
            assert_eq!(
                RecordedStatsWithoutDictionaryColumns::decode(bytes.as_slice())
                    .expect("an older build decodes the record"),
                older
            );
        }
        assert_eq!(
            RecordedStats::decode(older.encode_to_vec().as_slice())
                .expect("decode an older record"),
            RecordedStats {
                blob,
                schema: 7,
                dictionary_columns: None,
                key_value_list: None,
            }
        );
    }
}
