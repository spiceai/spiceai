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

//! A Tantivy segment stored as one immutable object, an index run, and a read-only index over
//! a set of runs.
//!
//! A run holds one segment's files back to back, then a directory of them, then the
//! directory's length and a magic number. Every integer is a little-endian `u64`, and a string
//! is its byte length followed by UTF-8:
//!
//! | Section | Encoding |
//! |---|---|
//! | Files | each file's bytes, in directory order |
//! | Directory | segment id, max doc, file count, then (file name, offset, length) per file |
//! | Footer | directory length, then [`MAGIC`] |
//!
//! A run never changes once written: the segment carries no delete file, so which of its
//! documents are visible is decided by whoever opens it ([`OpenRun::alive`]). Tantivy then
//! skips the others as it skips deleted documents, in every query and collector.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use snafu::{OptionExt, ResultExt, Snafu, ensure};
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    DirectoryLock, FileHandle, FileSlice, Lock, ManagedDirectory, OwnedBytes, RamDirectory,
    TerminatingWrite, WatchCallback, WatchHandle, WritePtr,
};
use tantivy::index::{SegmentComponent, SegmentId, SegmentMeta};
use tantivy::schema::Schema;
use tantivy::{Directory, Index, IndexMeta, IndexSettings};
use tantivy_common::BitSet;

/// The last eight bytes of every run: names the encoding below.
pub const MAGIC: &[u8; 8] = b"SPTVRUN1";
const WORD: usize = 8;
const FOOTER: usize = WORD + MAGIC.len();
const META_FILE: &str = "meta.json";
/// The opstamp a run's alive set is listed under: runs have no operations of their own.
const ALIVE_OPSTAMP: u64 = 1;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("the segment has deleted documents, which a run cannot carry"))]
    SegmentHasDeletes,
    #[snafu(display("failed to open the segment's file '{}': {source}", path.display()))]
    OpenSegmentFile {
        path: PathBuf,
        source: OpenReadError,
    },
    #[snafu(display("the run is malformed: {reason}"))]
    Malformed { reason: String },
    #[snafu(display("two runs hold segment '{segment}'"))]
    DuplicateSegment { segment: String },
    #[snafu(display("failed to describe the runs as one index: {source}"))]
    DescribeRuns { source: serde_json::Error },
    #[snafu(display("failed to open the runs as one index: {source}"))]
    OpenRuns { source: tantivy::TantivyError },
    #[snafu(display(
        "the alive set of segment '{segment}' covers {covers} documents, but the segment has {max_doc}"
    ))]
    AliveSetSize {
        segment: String,
        covers: u32,
        max_doc: u32,
    },
    #[snafu(display("failed to write the alive set of segment '{segment}': {source}"))]
    WriteAliveSet { segment: String, source: io::Error },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Encodes `segment` of `index` as one run.
///
/// # Errors
///
/// Fails if the segment has deleted documents, or a file of it cannot be read.
pub fn encode_segment(index: &Index, segment: &SegmentMeta) -> Result<Vec<u8>> {
    ensure!(!segment.has_deletes(), SegmentHasDeletesSnafu);
    let directory = index.directory();
    let mut names: Vec<PathBuf> = segment.list_files().into_iter().collect();
    names.sort();
    let mut out = Vec::new();
    let mut entries: Vec<(String, u64, u64)> = Vec::with_capacity(names.len());
    for path in names {
        // A segment lists every component it could have; one without (no positions, say)
        // has no file for it.
        let exists = directory
            .exists(&path)
            .context(OpenSegmentFileSnafu { path: path.clone() })?;
        if !exists {
            continue;
        }
        // The file as stored, with the footer Tantivy checks when it opens the file again:
        // `open_read` would strip it.
        let bytes = directory
            .atomic_read(&path)
            .context(OpenSegmentFileSnafu { path: path.clone() })?;
        let name = path
            .to_str()
            .with_context(|| MalformedSnafu {
                reason: format!("segment file name '{}' is not UTF-8", path.display()),
            })?
            .to_owned();
        entries.push((name, word(out.len()), word(bytes.len())));
        out.extend_from_slice(&bytes);
    }
    let directory_start = out.len();
    put_string(&mut out, &segment.id().uuid_string());
    out.extend_from_slice(&u64::from(segment.max_doc()).to_le_bytes());
    out.extend_from_slice(&word(entries.len()).to_le_bytes());
    for (name, offset, length) in &entries {
        put_string(&mut out, name);
        out.extend_from_slice(&offset.to_le_bytes());
        out.extend_from_slice(&length.to_le_bytes());
    }
    let directory_length = word(out.len() - directory_start);
    out.extend_from_slice(&directory_length.to_le_bytes());
    out.extend_from_slice(MAGIC);
    Ok(out)
}

/// One run, decoded: its segment and the byte range of each of its files.
#[derive(Clone)]
pub struct SegmentRun {
    segment_id: SegmentId,
    max_doc: u32,
    files: HashMap<PathBuf, FileSlice>,
}

impl std::fmt::Debug for SegmentRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentRun")
            .field("segment_id", &self.segment_id.uuid_string())
            .field("max_doc", &self.max_doc)
            .field("files", &self.files.len())
            .finish()
    }
}

impl SegmentRun {
    /// Decodes a run from its bytes. The files are slices of `bytes`, never copies.
    ///
    /// # Errors
    ///
    /// Fails if `bytes` is not a run in this encoding.
    pub fn decode(bytes: &OwnedBytes) -> Result<Self> {
        let total = bytes.len();
        ensure!(
            total >= FOOTER && &bytes.as_slice()[total - MAGIC.len()..] == MAGIC,
            MalformedSnafu {
                reason: "it does not end with the run magic number".to_string()
            }
        );
        let length_at = total - FOOTER;
        let directory_length = read_usize(bytes.as_slice(), length_at)?;
        let directory_start = length_at
            .checked_sub(directory_length)
            .context(MalformedSnafu {
                reason: "its directory is longer than the run".to_string(),
            })?;
        let mut reader = Reader {
            bytes: &bytes.as_slice()[directory_start..length_at],
            at: 0,
        };
        let segment = reader.string()?;
        let segment_id = SegmentId::from_uuid_string(&segment).map_err(|_| Error::Malformed {
            reason: format!("'{segment}' is not a segment id"),
        })?;
        let max_doc = u32::try_from(reader.word()?).map_err(|_| Error::Malformed {
            reason: "its document count does not fit a segment".to_string(),
        })?;
        let count = reader.word()?;
        let file_slice = FileSlice::new(Arc::new(bytes.clone()));
        let mut files = HashMap::new();
        for _ in 0..count {
            let name = reader.string()?;
            let offset = to_usize(reader.word()?)?;
            let length = to_usize(reader.word()?)?;
            let end = offset.checked_add(length).context(MalformedSnafu {
                reason: format!("file '{name}' overflows"),
            })?;
            ensure!(
                end <= directory_start,
                MalformedSnafu {
                    reason: format!("file '{name}' runs into the directory")
                }
            );
            files.insert(PathBuf::from(name), file_slice.slice(offset..end));
        }
        ensure!(
            reader.at == reader.bytes.len(),
            MalformedSnafu {
                reason: "its directory has trailing bytes".to_string()
            }
        );
        Ok(Self {
            segment_id,
            max_doc,
            files,
        })
    }

    #[must_use]
    pub fn segment_id(&self) -> SegmentId {
        self.segment_id
    }

    /// The segment's document count, deleted or not.
    #[must_use]
    pub fn max_doc(&self) -> u32 {
        self.max_doc
    }
}

#[derive(Clone, Copy, Debug)]
pub struct OpenRun<'a> {
    pub run: &'a SegmentRun,
    /// The documents to show, by document id, over the segment's [`SegmentRun::max_doc`]
    /// documents. `None` shows every document.
    pub alive: Option<&'a BitSet>,
}

impl<'a> From<&'a SegmentRun> for OpenRun<'a> {
    fn from(run: &'a SegmentRun) -> Self {
        Self { run, alive: None }
    }
}

/// Opens `runs` as one read-only index with `schema` and `settings`: one segment per run,
/// showing the documents each run's alive set keeps.
///
/// `schema` must be the one the runs were written with, each field's tokenizer included: a
/// run does not carry it, and one opened with another analyzer is searched for terms it
/// does not hold.
///
/// # Errors
///
/// Fails if two runs hold the same segment, an alive set does not match its segment, or
/// Tantivy cannot open the result.
pub fn open_runs(schema: &Schema, settings: &IndexSettings, runs: &[OpenRun<'_>]) -> Result<Index> {
    // A scratch index only to mint the segment metas `meta.json` lists: Tantivy tracks them
    // through the index that creates them.
    let scratch = Index::builder()
        .schema(schema.clone())
        .settings(settings.clone())
        .create_in_ram()
        .context(OpenRunsSnafu)?;
    let mut files = HashMap::new();
    let mut segments = Vec::with_capacity(runs.len());
    for open in runs {
        let run = open.run;
        for (path, slice) in &run.files {
            ensure!(
                files.insert(path.clone(), slice.clone()).is_none(),
                DuplicateSegmentSnafu {
                    segment: run.segment_id.uuid_string()
                }
            );
        }
        let mut meta = scratch.new_segment_meta(run.segment_id, run.max_doc);
        if let Some(alive) = open.alive {
            let segment = run.segment_id.uuid_string();
            ensure!(
                alive.max_value() == run.max_doc,
                AliveSetSizeSnafu {
                    segment,
                    covers: alive.max_value(),
                    max_doc: run.max_doc,
                }
            );
            // `len` counts members below `max_value`, so it fits the segment's `u32`.
            let shown = u32::try_from(alive.len()).unwrap_or(run.max_doc);
            let hidden = run.max_doc.saturating_sub(shown);
            if hidden > 0 {
                meta = meta.with_delete_meta(hidden, ALIVE_OPSTAMP);
                let path = meta.relative_path(SegmentComponent::Delete);
                let bytes = alive_file(alive, &path).context(WriteAliveSetSnafu { segment })?;
                files.insert(path, FileSlice::from(bytes));
            }
        }
        segments.push(meta);
    }
    let meta = IndexMeta {
        index_settings: settings.clone(),
        segments,
        schema: schema.clone(),
        opstamp: 0,
        payload: None,
    };
    let meta = serde_json::to_vec(&meta).context(DescribeRunsSnafu)?;
    let index = Index::open(RunsDirectory {
        files: Arc::new(files),
        meta: Arc::new(meta),
    })
    .context(OpenRunsSnafu)?;
    super::index::register_analyzers(&index);
    Ok(index)
}

/// The bytes of the delete file Tantivy reads `alive` from, footer included, as Tantivy's own
/// directory writes it.
fn alive_file(alive: &BitSet, path: &Path) -> io::Result<Vec<u8>> {
    let ram = RamDirectory::create();
    let managed = ManagedDirectory::wrap(Box::new(ram.clone())).map_err(io::Error::other)?;
    let mut writer = managed.open_write(path).map_err(io::Error::other)?;
    tantivy::fastfield::write_alive_bitset(alive, &mut writer)?;
    writer.terminate()?;
    ram.atomic_read(path).map_err(io::Error::other)
}

/// The files of a set of runs, read-only, with a `meta.json` that lists their segments.
#[derive(Clone)]
struct RunsDirectory {
    files: Arc<HashMap<PathBuf, FileSlice>>,
    meta: Arc<Vec<u8>>,
}

impl std::fmt::Debug for RunsDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunsDirectory")
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

fn read_only(path: &Path) -> Arc<io::Error> {
    Arc::new(io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("index runs are read-only: '{}'", path.display()),
    ))
}

impl Directory for RunsDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        self.files
            .get(path)
            .map(|slice| Arc::new(slice.clone()) as Arc<dyn FileHandle>)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        Err(DeleteError::IoError {
            io_error: read_only(path),
            filepath: path.to_path_buf(),
        })
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(path == Path::new(META_FILE) || self.files.contains_key(path))
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::IoError {
            io_error: read_only(path),
            filepath: path.to_path_buf(),
        })
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        if path == Path::new(META_FILE) {
            return Ok(self.meta.as_ref().clone());
        }
        let slice = self
            .files
            .get(path)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        slice
            .read_bytes()
            .map(|bytes| bytes.as_slice().to_vec())
            .map_err(|io_error| OpenReadError::IoError {
                io_error: Arc::new(io_error),
                filepath: path.to_path_buf(),
            })
    }

    fn atomic_write(&self, path: &Path, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("index runs are read-only: '{}'", path.display()),
        ))
    }

    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }

    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        // The run set never changes: a new set is a new directory.
        Ok(WatchHandle::empty())
    }

    fn acquire_lock(&self, _lock: &Lock) -> Result<DirectoryLock, LockError> {
        // Tantivy locks `meta.json` while a reader loads it and the index while a writer runs.
        // Nothing writes a run set, so there is nothing to exclude, and a lock file could not
        // be written anyway.
        Ok(DirectoryLock::from(Box::new(())))
    }
}

fn word(value: usize) -> u64 {
    // `usize` is at most 64 bits on every target Spice builds for.
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| Error::Malformed {
        reason: format!("{value} does not fit this platform"),
    })
}

fn read_usize(bytes: &[u8], at: usize) -> Result<usize> {
    let word: [u8; WORD] = bytes
        .get(at..at + WORD)
        .and_then(|slice| slice.try_into().ok())
        .context(MalformedSnafu {
            reason: "it is truncated".to_string(),
        })?;
    to_usize(u64::from_le_bytes(word))
}

fn put_string(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(&word(value.len()).to_le_bytes());
    out.extend_from_slice(value.as_bytes());
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn word(&mut self) -> Result<u64> {
        let value = read_usize(self.bytes, self.at).map(word)?;
        self.at += WORD;
        Ok(value)
    }

    fn string(&mut self) -> Result<String> {
        let length = to_usize(self.word()?)?;
        let end = self.at.checked_add(length).context(MalformedSnafu {
            reason: "a name overflows".to_string(),
        })?;
        let bytes = self.bytes.get(self.at..end).context(MalformedSnafu {
            reason: "a name is truncated".to_string(),
        })?;
        self.at = end;
        String::from_utf8(bytes.to_vec()).map_err(|_| Error::Malformed {
            reason: "a name is not UTF-8".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::collector::TopDocs;
    use tantivy::query::QueryParser;
    use tantivy::schema::{FAST, INDEXED, STORED, TEXT, Value};
    use tantivy::{TantivyDocument, doc};

    /// An index with two committed segments over `content`, keyed by `id`.
    fn two_segment_index() -> (Index, Schema) {
        let mut builder = Schema::builder();
        let id = builder.add_u64_field("id", INDEXED | STORED | FAST);
        let content = builder.add_text_field("content", TEXT | STORED);
        let schema = builder.build();
        let index = Index::create_in_ram(schema.clone());
        let mut writer: tantivy::IndexWriter = index.writer(15_000_000).expect("writer");
        writer.set_merge_policy(Box::new(tantivy::merge_policy::NoMergePolicy));
        let corpus = [
            "apple banana",
            "banana cherry",
            "cherry apple apple",
            "date elderberry",
            "apple date fig",
            "fig grape",
            "banana banana apple",
        ];
        for (i, text) in corpus.iter().enumerate() {
            writer
                .add_document(doc!(id => u64::try_from(i).expect("small"), content => *text))
                .expect("add");
            if i == 3 {
                writer.commit().expect("first commit");
            }
        }
        writer.commit().expect("second commit");
        (index, schema)
    }

    /// Every hit of `query` as (score bits, id), best first: exact, so a reordering or a score
    /// that differs in the last bit fails.
    fn hits(index: &Index, query: &str) -> Vec<(u32, u64)> {
        let schema = index.schema();
        let content = schema.get_field("content").expect("content");
        let id = schema.get_field("id").expect("id");
        let reader = index.reader().expect("reader");
        let searcher = reader.searcher();
        let parsed = QueryParser::for_index(index, vec![content])
            .parse_query(query)
            .expect("query");
        searcher
            .search(&parsed, &TopDocs::with_limit(100).order_by_score())
            .expect("search")
            .into_iter()
            .map(|(score, address)| {
                let document: TantivyDocument = searcher.doc(address).expect("stored doc");
                let key = document
                    .get_first(id)
                    .and_then(|value| value.as_u64())
                    .expect("id");
                (score.to_bits(), key)
            })
            .collect()
    }

    fn runs_of(index: &Index) -> Vec<SegmentRun> {
        index
            .searchable_segment_metas()
            .expect("segments")
            .iter()
            .map(|segment| {
                let bytes = encode_segment(index, segment).expect("encode");
                SegmentRun::decode(&OwnedBytes::new(bytes)).expect("decode")
            })
            .collect()
    }

    /// The ids `query` finds in `field`, in order.
    fn ids_on(index: &Index, field: &str, query: &str) -> Vec<u64> {
        let schema = index.schema();
        let id = schema.get_field("id").expect("id");
        let searcher = index.reader().expect("reader").searcher();
        let parsed = QueryParser::for_index(index, vec![schema.get_field(field).expect("field")])
            .parse_query(query)
            .expect("query");
        let mut ids: Vec<u64> = searcher
            .search(&parsed, &TopDocs::with_limit(100).order_by_score())
            .expect("search")
            .into_iter()
            .map(|(_, address)| {
                let document: TantivyDocument = searcher.doc(address).expect("stored doc");
                document
                    .get_first(id)
                    .and_then(|value| value.as_u64())
                    .expect("id")
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Runs of fields analyzed by an analyzer Tantivy does not provide answer as their index
    /// does: the index opened over them has those analyzers too. The expected ids are what
    /// each analyzer keeps of the text: the unstemmed word, the accented letter or the ASCII
    /// letters before it.
    #[test]
    fn runs_of_fields_with_other_analyzers_answer_as_their_index() {
        use super::super::index::{Analyzer, register_analyzers, text_options};

        let mut builder = Schema::builder();
        let id = builder.add_u64_field("id", INDEXED | STORED | FAST);
        let standard = builder.add_text_field("standard", text_options(Analyzer::Standard));
        let ascii = builder.add_text_field("ascii", text_options(Analyzer::Ascii));
        let schema = builder.build();
        let index = Index::create_in_ram(schema.clone());
        register_analyzers(&index);
        let mut writer: tantivy::IndexWriter = index.writer(15_000_000).expect("writer");
        for (key, text) in [(0_u64, "ORDERS"), (1, "café"), (2, "cafe")] {
            writer
                .add_document(doc!(id => key, standard => text, ascii => text))
                .expect("add");
        }
        writer.commit().expect("commit");

        let runs = runs_of(&index);
        let open: Vec<OpenRun<'_>> = runs.iter().map(OpenRun::from).collect();
        let opened = open_runs(&schema, index.settings(), &open).expect("open runs");
        for (field, query, expected) in [
            ("standard", "orders", vec![0]),
            ("standard", "order", vec![]),
            ("standard", "café", vec![1]),
            ("standard", "caf", vec![]),
            ("ascii", "caf", vec![1]),
            ("ascii", "café", vec![1]),
            ("ascii", "cafe", vec![2]),
        ] {
            assert_eq!(ids_on(&index, field, query), expected, "{field}: '{query}'");
            assert_eq!(
                ids_on(&opened, field, query),
                expected,
                "{field}: '{query}' over the runs"
            );
        }
    }

    /// The runs of an index, opened together, answer every query exactly as the index does:
    /// the same documents, order and scores. Tantivy over its own directory is the oracle.
    #[test]
    fn runs_answer_as_the_index_they_were_written_from() {
        let (index, schema) = two_segment_index();
        let runs = runs_of(&index);
        assert_eq!(runs.len(), 2, "one run per committed segment");
        let open: Vec<OpenRun<'_>> = runs.iter().map(OpenRun::from).collect();
        let opened = open_runs(&schema, index.settings(), &open).expect("open runs");
        for query in [
            "apple",
            "banana",
            "\"cherry apple\"",
            "fig OR grape",
            "-apple date",
        ] {
            let expected = hits(&index, query);
            assert!(!expected.is_empty(), "'{query}' matches something");
            assert_eq!(hits(&opened, query), expected, "'{query}'");
        }
    }

    /// A set without one of the runs answers without that run's documents, as an index that
    /// never had them does.
    #[test]
    fn a_run_left_out_takes_its_documents_with_it() {
        let (index, schema) = two_segment_index();
        let runs = runs_of(&index);
        let first = runs
            .iter()
            .find(|run| run.max_doc() == 4)
            .expect("the first commit's segment");
        let opened =
            open_runs(&schema, index.settings(), &[OpenRun::from(first)]).expect("open one run");
        let ids: Vec<u64> = hits(&opened, "apple")
            .into_iter()
            .map(|(_, id)| id)
            .collect();
        let mut sorted = ids;
        sorted.sort_unstable();
        assert_eq!(sorted, [0, 2], "only the first commit's apple documents");
    }

    #[test]
    fn a_damaged_run_is_refused() {
        let (index, _) = two_segment_index();
        let segment = index
            .searchable_segment_metas()
            .expect("segments")
            .into_iter()
            .next()
            .expect("a segment");
        let bytes = encode_segment(&index, &segment).expect("encode");

        let mut no_magic = bytes.clone();
        let last = no_magic.len() - 1;
        no_magic[last] ^= 0xff;
        let error = SegmentRun::decode(&OwnedBytes::new(no_magic)).expect_err("bad magic");
        assert_eq!(
            error.to_string(),
            "the run is malformed: it does not end with the run magic number"
        );

        let truncated = bytes[bytes.len() - FOOTER + 1..].to_vec();
        let error = SegmentRun::decode(&OwnedBytes::new(truncated)).expect_err("truncated");
        assert_eq!(
            error.to_string(),
            "the run is malformed: it does not end with the run magic number"
        );

        let mut long_directory = bytes;
        let at = long_directory.len() - FOOTER;
        long_directory[at..at + WORD].copy_from_slice(&u64::MAX.to_le_bytes());
        let error =
            SegmentRun::decode(&OwnedBytes::new(long_directory)).expect_err("directory too long");
        assert_eq!(
            error.to_string(),
            "the run is malformed: its directory is longer than the run"
        );
    }

    #[test]
    fn the_same_segment_twice_is_refused() {
        let (index, schema) = two_segment_index();
        let runs = runs_of(&index);
        let twice = [OpenRun::from(&runs[0]), OpenRun::from(&runs[0])];
        let error = open_runs(&schema, index.settings(), &twice).expect_err("duplicate");
        assert_eq!(
            error.to_string(),
            format!(
                "two runs hold segment '{}'",
                runs[0].segment_id().uuid_string()
            )
        );
    }
    /// The document ids in `index`'s segment `segment` whose `id` is in `ids`.
    fn docs_with_ids(index: &Index, segment: SegmentId, ids: &[u64]) -> Vec<u32> {
        let reader = index.reader().expect("reader");
        let searcher = reader.searcher();
        let segment_reader = searcher
            .segment_readers()
            .iter()
            .find(|reader| reader.segment_id() == segment)
            .expect("the segment");
        let column = segment_reader
            .fast_fields()
            .u64("id")
            .expect("id fast field");
        (0..segment_reader.max_doc())
            .filter(|&doc| column.first(doc).is_some_and(|id| ids.contains(&id)))
            .collect()
    }

    /// Runs opened with alive sets that leave documents out answer exactly as the same index
    /// does after Tantivy deletes those documents itself: the same hits, order and scores.
    #[test]
    fn alive_sets_hide_documents_as_tantivy_deletes_do() {
        let (index, schema) = two_segment_index();
        let runs = runs_of(&index);
        let hidden_ids = [2_u64, 5];
        let alive: Vec<BitSet> = runs
            .iter()
            .map(|run| {
                let hidden = docs_with_ids(&index, run.segment_id(), &hidden_ids);
                let mut alive = BitSet::with_max_value_and_full(run.max_doc());
                for doc in hidden {
                    alive.remove(doc);
                }
                alive
            })
            .collect();
        assert_eq!(
            alive.iter().map(BitSet::len).sum::<usize>(),
            5,
            "two of the seven documents are hidden, one in each segment"
        );
        let open: Vec<OpenRun<'_>> = runs
            .iter()
            .zip(&alive)
            .map(|(run, alive)| OpenRun {
                run,
                alive: Some(alive),
            })
            .collect();
        let opened = open_runs(&schema, index.settings(), &open).expect("open with alive sets");

        // The oracle: Tantivy's own deletes of the same documents.
        let id = schema.get_field("id").expect("id");
        let mut writer: tantivy::IndexWriter = index.writer(15_000_000).expect("writer");
        writer.set_merge_policy(Box::new(tantivy::merge_policy::NoMergePolicy));
        for key in hidden_ids {
            writer.delete_term(tantivy::Term::from_field_u64(id, key));
        }
        writer.commit().expect("commit the deletes");

        for query in [
            "apple",
            "banana",
            "cherry",
            "\"banana cherry\"",
            "fig OR grape",
            "date",
        ] {
            let expected = hits(&index, query);
            assert!(!expected.is_empty(), "'{query}' matches something");
            assert_eq!(hits(&opened, query), expected, "'{query}'");
        }
    }

    #[test]
    fn an_alive_set_of_another_size_is_refused() {
        let (index, schema) = two_segment_index();
        let runs = runs_of(&index);
        let wrong = BitSet::with_max_value_and_full(runs[0].max_doc() + 1);
        let error = open_runs(
            &schema,
            index.settings(),
            &[OpenRun {
                run: &runs[0],
                alive: Some(&wrong),
            }],
        )
        .expect_err("wrong size");
        assert_eq!(
            error.to_string(),
            format!(
                "the alive set of segment '{}' covers {} documents, but the segment has {}",
                runs[0].segment_id().uuid_string(),
                runs[0].max_doc() + 1,
                runs[0].max_doc()
            )
        );
    }
}
