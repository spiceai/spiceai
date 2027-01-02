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

//! An index whose layers follow a table's storage tiers.
//!
//! Each write that produces data files produces one [`IndexRun`] over exactly
//! those files, built from the rows as they are written ([`RunBuilder`]).
//! Rows not in files (a memory tier, inlined rows) are not indexed: a reader
//! reads them in full. [`TieredIndex::publish`] adds the runs a write
//! produced and retires the runs of the files it replaced, in one atomic
//! swap — so it is called in the same critical section that makes the write
//! visible, and a reader never sees files without their run.
//!
//! A reader takes one [`IndexView`], which holds the run set and the filter
//! over their keys captured together.
//!
//! A lookup answers *candidate* row positions: every row holding the key in
//! the index's live files. A run survives until every file it covers is
//! retired, across as many publishes as that takes; a view skips the rows of
//! its retired files.
//!
//! # Bounded run count
//!
//! Every write adds a run, and a lookup of a key some run may hold probes
//! every run's filter (one filter over all runs' keys turns the others away
//! with a single probe), so [`TieredIndex::merge_step`] merges runs of about
//! the same size (a size-tiered policy): the data files do not change, only which run indexes
//! them, so a merge only renumbers file ids — no position moves. It runs off
//! to the side and swaps the merged run in under a short lock, using the
//! source runs' liveness as of the swap, so files retired while it ran stay
//! retired.
//!
//! # Contract
//!
//! Every `TieredIndex` method is safe to call concurrently with any other;
//! changes to the runs serialize on a short lock, and views and lookups are
//! lock-free.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use arc_swap::ArcSwap;
use arrow_array::ArrayRef;
use hash_index::SplitBlockBloomFilter;
use parking_lot::Mutex;
use snafu::{ResultExt, Snafu, ensure};

use crate::word_proof::{self, MULTI};
use crate::{BoundKeyColumns, KeyEncoder, varint};

mod page_cache;
mod paged;
mod paged_layers;

pub use page_cache::PageCache;
use paged::KeySpan;
pub use paged::{
    KEY_PAGES_PER_FILTER, KeyRange, MAX_PAGE_ROWS, MergeSource, MissingPage, Page, PageId,
    PagedRun, Pages, WORDS_PER_PAGE, merge_to_paged,
};
pub use paged_layers::{LoadedPages, PagedMerge, hold_page};

/// Bits of a file-local row position. A run stores a row as the mixed-radix
/// posting `position * files + file`, so a posting takes the few bytes its
/// position needs.
pub const POSITION_BITS: u32 = 40;
const POSITION_MASK: u64 = (1 << POSITION_BITS) - 1;
/// Files one run can cover: 2^23, so a posting `position * files + file`
/// stays below 2^63.
pub const MAX_RUN_FILES: usize = 1 << (63 - POSITION_BITS);
/// Runs of one size tier that [`TieredIndex::merge_step`] merges at once, and
/// the size ratio between tiers.
pub const MERGE_FANOUT: usize = 4;
/// Rows below which runs share the smallest tier.
const SMALLEST_TIER_ROWS: usize = 16 * 1024;
/// Words between a run's directory entries: a lookup binary-searches the
/// directory, then one stretch of this many words.
const DIRECTORY_STRIDE: usize = 128;

/// Errors raised while building runs or updating a [`TieredIndex`].
#[derive(Debug, Snafu)]
pub enum Error {
    /// The key columns did not match the index's key.
    #[snafu(display("Failed to index written rows: {source}"))]
    Key {
        /// The encoding failure.
        source: crate::Error,
    },
    /// A row position does not fit a run posting.
    #[snafu(display(
        "Failed to index written rows of '{file}': row position {position} exceeds the 40-bit limit."
    ))]
    Position {
        /// The file being indexed.
        file: String,
        /// The rejected position.
        position: u64,
    },
    /// A batch gave a different number of row positions than rows.
    #[snafu(display("Failed to index written rows: {rows} rows but {positions} row positions."))]
    PositionCount {
        /// Rows in the batch.
        rows: usize,
        /// Positions supplied.
        positions: usize,
    },
    /// A run covers more files than a posting can address.
    #[snafu(display(
        "Failed to index written rows: one write produced more than {MAX_RUN_FILES} files."
    ))]
    TooManyFiles,
    /// A run's row addresses do not fit its 31-bit offsets.
    #[snafu(display("Failed to index written rows: one write's row addresses exceed 2 GiB."))]
    TooLarge,
    /// The rows given for one key are not in order, or not as many as said:
    /// a run that stored them so would miss rows.
    #[snafu(display(
        "Failed to build a secondary index run: the rows of one key are out of order or miscounted."
    ))]
    Disordered,
    /// A paged run could not be written out.
    #[snafu(display("Failed to write a secondary index run: {source}"))]
    Write {
        /// The I/O failure.
        source: std::io::Error,
    },
    /// A page of a run being merged could not be read.
    #[snafu(display("Failed to merge secondary index runs: {source}"))]
    Read {
        /// Why the page was refused.
        source: crate::persist::Error,
    },
}

/// Result alias for this module.
pub type Result<T, E = Error> = std::result::Result<T, E>;

// The verified encodings in `word_proof` are proved for exactly these limits.
const _: () = assert!(
    (1_u64 << POSITION_BITS) == word_proof::POSITION_LIMIT
        && MAX_RUN_FILES as u64 == word_proof::FILE_LIMIT
);

/// A word's filter hash. A word is either a hash already or the bytes of a
/// small fixed-width key, which have few random bits, so it is mixed first
/// with the `SplitMix64` finalizer.
fn word_hash(word: u64) -> u64 {
    let mut x = word ^ (word >> 30);
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Whether a run's `slots` and `postings` are laid out as `RunWriter` writes
/// them, so every lookup reads exactly its own word's rows: each
/// multi-posting word's stream starts where the previous one ended, in word
/// order, and the streams fill `postings` exactly; every stream decodes in
/// full, ascending, with positions in range; and the postings add up to
/// `rows`. A stream that ended early would skip rows after the damage, and two
/// words sharing one would give the second the first's rows.
///
/// `each` is given every posting, in word order.
fn postings_laid_out(
    files: usize,
    slots: &[u32],
    postings: &[u8],
    rows: usize,
    mut each: impl FnMut(u64),
) -> bool {
    // A posting names one of the run's files, so a run of none holds none.
    if files == 0 {
        return slots.is_empty() && postings.is_empty() && rows == 0;
    }
    let files = files as u64;
    // Where the next word's stream has to start.
    let mut end = 0_usize;
    let mut total = 0_usize;
    for &slot in slots {
        // A lone posting is below `MULTI`, so its position is in range.
        if word_proof::slot_is_lone(slot) {
            total += 1;
            each(u64::from(slot));
            continue;
        }
        if word_proof::slot_offset(slot) as usize != end {
            return false;
        }
        let Some(mut stream) = varint::PostingList::at(postings, end) else {
            return false;
        };
        // Postings strictly ascend: a repeated one is a gap of zero.
        let mut greatest: Option<u64> = None;
        for posting in stream.by_ref() {
            match posting {
                Ok(posting) if greatest.is_none_or(|before| posting > before) => {
                    greatest = Some(posting);
                    each(posting);
                }
                _ => return false,
            }
        }
        // The last posting holds the largest position; none at all is an
        // empty list, which a word never has. Each posting took at least one
        // byte, so the count fits a `usize` and the total cannot overflow.
        let (Some(greatest), Ok(listed)) = (greatest, usize::try_from(stream.postings())) else {
            return false;
        };
        if greatest / files > POSITION_MASK {
            return false;
        }
        total += listed;
        end = stream.end();
    }
    end == postings.len() && total == rows
}

/// [`postings_laid_out`] for a run being read back, which does nothing with a
/// posting but check it: reading a run costs its check and no more.
fn postings_intact(files: usize, slots: &[u32], postings: &[u8], rows: usize) -> bool {
    postings_laid_out(files, slots, postings, rows, |_| {})
}

/// The postings each of a run's `files` has, in the files' order: one more
/// read of every posting, which a run built or merged does not need (its
/// writer counted them) and a run read back pays only when a merge or a
/// rewrite first weighs it ([`IndexRun::file_rows`]).
fn count_file_rows(files: usize, slots: &[u32], postings: &[u8], rows: usize) -> Box<[u64]> {
    let mut file_rows = vec![0_u64; files].into_boxed_slice();
    let divisor = files as u64;
    let laid_out = postings_laid_out(files, slots, postings, rows, |posting| {
        let (file, _) = word_proof::decode_posting(posting, divisor);
        // A file id is below `files`, so the row is one of `file_rows`.
        if let Some(rows) = usize::try_from(file)
            .ok()
            .and_then(|file| file_rows.get_mut(file))
        {
            *rows += 1;
        }
    });
    // A run is counted only after it was read back, and it was read back
    // only if it is laid out so; its parts do not change afterwards.
    debug_assert!(laid_out, "a run that was read back is laid out");
    file_rows
}

/// An immutable index over exactly the files one write produced: every
/// distinct key word ([`KeyEncoder::key_word`]) of their rows, ascending, each
/// with its rows' postings.
#[derive(Debug)]
pub struct IndexRun {
    /// Tells the paged form of this run from another's.
    id: u64,
    /// [`KeyEncoder::word_identity`] of the encoder whose words the run
    /// holds; an index publishes the run only if it is its own.
    encoding: u64,
    files: Box<[Arc<str>]>,
    words: Box<[u64]>,
    /// Per word: its only posting, when it has one below [`MULTI`] (a unique
    /// key's row, the common case); otherwise [`MULTI`] and the offset in
    /// `postings` of its postings, a varint count then ascending delta
    /// varints.
    slots: Box<[u32]>,
    postings: Box<[u8]>,
    /// Postings the run holds.
    rows: usize,
    /// Postings of each file, in the files' order: what a merge or a rewrite
    /// weighs a run's retired files by. Derived; never persisted. A run built
    /// or merged has them from its writer. A run read back has none until a
    /// merge or a rewrite weighs it ([`Self::file_rows`]): reading a run back
    /// is on the path of a dataset's load, and only a run that loses a file
    /// or is merged is ever weighed.
    file_rows: OnceLock<Box<[u64]>>,
    /// The span of the run's keys, when every row's key was seen: not for a run
    /// read back from its words, which may be hashes.
    range: Option<KeyRange>,
    /// `words[i * DIRECTORY_STRIDE]`, so a lookup searches a small array
    /// before one stretch of `words`. Derived; never persisted.
    directory: Box<[u64]>,
    /// Every word the run holds, so a lookup skips a run without the word for
    /// the cost of one filter probe.
    filter: SplitBlockBloomFilter,
}

impl IndexRun {
    fn from_parts(
        encoding: u64,
        files: Box<[Arc<str>]>,
        words: Box<[u64]>,
        slots: Box<[u32]>,
        postings: Box<[u8]>,
        rows: usize,
        file_rows: Option<Box<[u64]>>,
    ) -> Self {
        let directory = words.iter().step_by(DIRECTORY_STRIDE).copied().collect();
        // Built from the words, never stored: a filter read back from disk
        // could disagree with them, and a word it lacked would be missed.
        let mut filter = SplitBlockBloomFilter::new(words.len());
        filter.extend(words.iter().map(|&word| word_hash(word)));
        Self {
            id: paged::next_id(),
            encoding,
            files,
            words,
            slots,
            postings,
            rows,
            file_rows: file_rows.map_or_else(OnceLock::new, OnceLock::from),
            range: None,
            directory,
            filter,
        }
    }

    /// The postings of each of the run's files, in the files' order. A run
    /// read back is counted here the first time, by reading every posting of
    /// it once: for a background task, never for a scan or a publish.
    fn file_rows(&self) -> &[u64] {
        self.file_rows.get_or_init(|| {
            count_file_rows(self.files.len(), &self.slots, &self.postings, self.rows)
        })
    }

    /// [`Self::file_rows`], unless the run was read back and has not been
    /// counted since. Reads nothing.
    fn counted_file_rows(&self) -> Option<&[u64]> {
        self.file_rows.get().map(|rows| &**rows)
    }

    /// `(file, position)` of a stored posting.
    fn decode(&self, posting: u64) -> (usize, u64) {
        let (file, position) = word_proof::decode_posting(posting, self.files.len().max(1) as u64);
        (usize::try_from(file).unwrap_or(usize::MAX), position)
    }

    /// [`KeyEncoder::word_identity`] of the encoder that built the run.
    #[must_use]
    pub fn encoding(&self) -> u64 {
        self.encoding
    }

    /// The files this run covers, in the order their ids were assigned.
    #[must_use]
    pub fn files(&self) -> &[Arc<str>] {
        &self.files
    }

    /// Rewrite this run over the files present in the final manifest.
    /// This preserves file-local row positions and drops postings for discarded files.
    ///
    /// # Errors
    ///
    /// Returns an error if the selected files and postings cannot be encoded in a run.
    pub fn restrict_to_files(self: &Arc<Self>, files: &HashSet<&str>) -> Result<Self> {
        let entry = RunEntry {
            run: Arc::clone(self),
            files: self
                .files
                .iter()
                .map(|file| {
                    if files.contains(file.as_ref()) {
                        FileState::Seen
                    } else {
                        FileState::Retired
                    }
                })
                .collect(),
        };
        merge_runs(self.encoding, &[&entry])
    }

    /// Number of `(key, row)` entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rows
    }

    /// Whether the run indexes no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Distinct key words the run holds.
    fn keys(&self) -> usize {
        self.words.len()
    }

    /// Heap bytes the run owns.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.words.len() * size_of::<u64>()
            + self.slots.len() * size_of::<u32>()
            + self.postings.len()
            + self.directory.len() * size_of::<u64>()
            + self.filter.memory_usage_bytes()
            + file_names_bytes(&self.files)
            // The rows of each file, whether or not they are counted yet.
            + self.files.len() * size_of::<u64>()
    }

    /// The most [`IndexView::run_heap_bytes`] can grow by when this run is
    /// published: its own heap bytes and its keys' part of the filter over every
    /// run.
    #[must_use]
    pub fn published_heap_bytes(&self) -> usize {
        self.heap_bytes()
            .saturating_add(SplitBlockBloomFilter::memory_usage_bytes_for(self.keys()))
    }

    /// Where word `word` is in `words`, if the run holds it.
    fn find(&self, word: u64) -> Option<usize> {
        let stretch = self.directory.partition_point(|&first| first <= word);
        let start = stretch.checked_sub(1)? * DIRECTORY_STRIDE;
        let end = (start + DIRECTORY_STRIDE).min(self.words.len());
        self.words[start..end]
            .binary_search(&word)
            .ok()
            .map(|at| start + at)
    }

    /// The postings of the word at `at` as the run stores them.
    fn postings_at(&self, at: usize) -> StoredPostings<'_> {
        stored_postings(self.slots[at], &self.postings)
    }

    /// Call `f(file, position)` with each row of the word at `at`, in posting
    /// order: `file` indexes [`Self::files`].
    fn rows_at(&self, at: usize, mut f: impl FnMut(usize, u64)) {
        let _ = self.try_rows_at(at, |file, position| {
            f(file, position);
            std::ops::ControlFlow::Continue(())
        });
    }

    fn try_rows_at(
        &self,
        at: usize,
        mut f: impl FnMut(usize, u64) -> std::ops::ControlFlow<()>,
    ) -> std::ops::ControlFlow<()> {
        let mut f = |posting| {
            let (file, position) = self.decode(posting);
            f(file, position)
        };
        let slot = self.slots[at];
        if word_proof::slot_is_lone(slot) {
            return f(u64::from(slot));
        }
        // Runs are validated on load or emitted by RunWriter.
        if let Some(list) =
            varint::PostingList::at(&self.postings, word_proof::slot_offset(slot) as usize)
        {
            for posting in list.map_while(Result::ok) {
                f(posting)?;
            }
        }
        std::ops::ControlFlow::Continue(())
    }

    /// Call `f(word, file, position)` for every row the run indexes, in word
    /// order.
    pub fn for_each_row(&self, mut f: impl FnMut(u64, &str, u64)) {
        for (at, &word) in self.words.iter().enumerate() {
            self.rows_at(at, |file, position| {
                if let Some(path) = self.files.get(file) {
                    f(word, path, position);
                }
            });
        }
    }

    /// Call `f(file, position)` for every row of these files whose key has
    /// the word `word`, ascending by position then file. Tests probe one run
    /// with it; a reader goes through [`IndexView::candidates`].
    #[cfg(test)]
    pub(crate) fn lookup(&self, word: u64, mut f: impl FnMut(&str, u64)) {
        if !self.filter.might_contain(word_hash(word)) {
            return;
        }
        let Some(at) = self.find(word) else {
            return;
        };
        self.rows_at(at, |file, position| {
            if let Some(path) = self.files.get(file) {
                f(path, position);
            }
        });
    }
}

/// What a persisted run's file says about the run, read from its first bytes:
/// the files it covers and its row count, which its file name is derived from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunDescriptor {
    /// The names of the data files the run covers.
    pub files: Vec<String>,
    /// The rows the run indexes.
    pub rows: u64,
}

impl RunDescriptor {
    /// The file name of the run this describes ([`IndexRun::file_name`]).
    #[must_use]
    pub fn file_name(&self) -> String {
        run_file_name(self.files.iter().map(String::as_str), self.rows)
    }
}

/// The longest data-file name a run can cover: an object key is at most 1,024
/// bytes on S3, and a file name is part of one.
const MAX_FILE_NAME_BYTES: usize = 1024;

/// A persisted run's file name: a digest of the names of the files it covers
/// and its row count, so the same run always has the same name.
fn run_file_name<'a>(files: impl Iterator<Item = &'a str>, rows: u64) -> String {
    format!("{:016x}.run", run_digest(files, rows))
}

fn run_digest<'a>(files: impl Iterator<Item = &'a str>, rows: u64) -> u64 {
    let mut descriptor = Vec::new();
    for file in files {
        descriptor.extend_from_slice(&(file.len() as u64).to_le_bytes());
        descriptor.extend_from_slice(file.as_bytes());
    }
    descriptor.extend_from_slice(&rows.to_le_bytes());
    hash_index::hash_key_bytes(&[&descriptor])
}

/// What the start of a run's file of `kind` says it covers.
fn describe(prefix: &[u8], kind: u32) -> crate::persist::Result<Option<RunDescriptor>> {
    use crate::persist::Error;
    let parse = || -> crate::persist::Result<RunDescriptor> {
        let mut reader = crate::persist::open_prefix(prefix, kind)?;
        reader.u64()?;
        let count = reader.u32()? as usize;
        if count > MAX_RUN_FILES {
            return Err(Error::Corrupt);
        }
        let mut files = Vec::with_capacity(count.min(1 << 16));
        for _ in 0..count {
            let len = reader.u32()? as usize;
            // Longer than any object key: a corrupt length, refused before
            // a reader is asked for the bytes it claims.
            if len > MAX_FILE_NAME_BYTES {
                return Err(Error::Corrupt);
            }
            let name = std::str::from_utf8(reader.bytes(len)?).map_err(|_| Error::Corrupt)?;
            files.push(name.to_string());
        }
        let rows = reader.u64()?;
        Ok(RunDescriptor { files, rows })
    };
    match parse() {
        Ok(descriptor) => Ok(Some(descriptor)),
        Err(Error::Truncated) => Ok(None),
        Err(error) => Err(error),
    }
}

impl IndexRun {
    /// The name this run persists under: a digest of the files it covers and
    /// its row count. A run built again over the same files has the same name.
    #[must_use]
    pub fn file_name(&self) -> String {
        run_file_name(self.files.iter().map(|file| &**file), self.rows as u64)
    }

    /// The files and row count a persisted run's file holds, read from the
    /// file's first bytes (`prefix`), or `Ok(None)` when `prefix` ends before
    /// them. A run file of an earlier format version is read too, since its
    /// start keeps one layout ([`crate::persist::VERSION`]), though only one of
    /// this version can be loaded; one of a later version is refused. The checksum covers the whole file and is not
    /// checked: compare [`RunDescriptor::file_name`] with the file's name to
    /// trust the result.
    ///
    /// # Errors
    ///
    /// When `prefix` is not the start of a run file of this version or an
    /// earlier one, or names more files than a run can cover.
    pub fn describe(prefix: &[u8]) -> crate::persist::Result<Option<RunDescriptor>> {
        describe(prefix, crate::persist::KIND_RUN)
    }

    /// Persist as a standalone file (see [`crate::persist`]).
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.heap_bytes() + 64);
        crate::persist::header(&mut out, crate::persist::KIND_RUN);
        out.extend_from_slice(&self.encoding.to_le_bytes());
        crate::persist::put_names(&mut out, &self.files);
        out.extend_from_slice(&(self.rows as u64).to_le_bytes());
        out.extend_from_slice(&(self.words.len() as u64).to_le_bytes());
        crate::persist::put_u64s(&mut out, &self.words);
        crate::persist::put_u32s(&mut out, &self.slots);
        out.extend_from_slice(&(self.postings.len() as u64).to_le_bytes());
        out.extend_from_slice(&self.postings);
        crate::persist::seal(&mut out);
        out
    }

    /// Checks the encoded layout without allocating and bounds the working
    /// memory for decoding and publishing this run, excluding `bytes` itself.
    ///
    /// The file allowance covers name reference counts, the duplicate-name
    /// set, vector growth, file states and both publication coverage sets.
    /// The word allowance covers words, slots, the directory and both Bloom
    /// filters. Postings can coexist with their replacement allocation.
    /// Fixed headroom includes minimum Bloom blocks and publication metadata,
    /// including when the run has no files or words.
    ///
    /// # Errors
    ///
    /// Returns an error for a truncated layout or overflowing allocation sizes.
    pub fn decode_memory_bound(bytes: &[u8]) -> crate::persist::Result<usize> {
        Self::decode_memory_bound_from_reader(crate::persist::open(
            bytes,
            crate::persist::KIND_RUN,
        )?)
    }

    fn decode_memory_bound_from_reader(
        mut reader: crate::persist::Reader<'_>,
    ) -> crate::persist::Result<usize> {
        use crate::persist::Error;
        reader.u64()?;
        let files = reader.u32()? as usize;
        if files > MAX_RUN_FILES {
            return Err(Error::Corrupt);
        }
        let mut names = 0_usize;
        for _ in 0..files {
            let len = reader.u32()? as usize;
            reader.bytes(len)?;
            names = names.checked_add(len).ok_or(Error::Corrupt)?;
        }
        reader.len()?;
        let words = reader.len()?;
        reader.bytes(words.checked_mul(8).ok_or(Error::Corrupt)?)?;
        reader.bytes(words.checked_mul(4).ok_or(Error::Corrupt)?)?;
        let postings = reader.len()?;
        reader.bytes(postings)?;
        if !reader.is_empty() {
            return Err(Error::Corrupt);
        }
        files
            .checked_mul(16 * size_of::<Arc<str>>())
            .and_then(|size| size.checked_add(names))
            .and_then(|size| {
                words
                    .checked_mul(32)
                    .and_then(|words| size.checked_add(words))
            })
            .and_then(|size| {
                postings
                    .checked_mul(2)
                    .and_then(|postings| size.checked_add(postings))
            })
            .and_then(|size| size.checked_add(8192))
            .ok_or(Error::Corrupt)
    }

    /// Resident bytes plus temporary metadata and the table filter needed to
    /// publish this decoded run. Decoder buffers no longer contribute.
    ///
    /// # Errors
    ///
    /// Returns an error if the allocation sizes overflow.
    pub fn publication_memory_bound(&self) -> crate::persist::Result<usize> {
        use crate::persist::Error;
        self.files
            .len()
            .checked_mul(8 * size_of::<Arc<str>>())
            .and_then(|files| self.heap_bytes().checked_add(files))
            .and_then(|size| {
                self.keys()
                    .checked_mul(2)
                    .and_then(|filter| size.checked_add(filter))
            })
            .and_then(|size| size.checked_add(4096))
            .ok_or(Error::Corrupt)
    }

    /// Read a run written by [`Self::to_bytes`]. Its words must ascend and
    /// its offsets must fall inside its postings: a run read out of order
    /// would miss rows.
    ///
    /// # Errors
    ///
    /// When `bytes` are not a complete, intact run of this kind and
    /// version.
    pub fn from_bytes(bytes: &[u8]) -> crate::persist::Result<Self> {
        use crate::persist::Error;
        let mut reader = crate::persist::open(bytes, crate::persist::KIND_RUN)?;
        Self::decode_memory_bound_from_reader(reader)?;
        let encoding = reader.u64()?;
        let count = reader.u32()? as usize;
        // No builder writes more, and a merge involving more could never be
        // built.
        if count > MAX_RUN_FILES {
            return Err(Error::Corrupt);
        }
        let mut files: Vec<Arc<str>> = Vec::with_capacity(count.min(1 << 20));
        // A run covers each file once, as a builder writes it: a name given
        // twice would let one row be reached through both, and returned twice.
        let mut names: HashSet<&str> = HashSet::with_capacity(count.min(1 << 20));
        for _ in 0..count {
            let len = reader.u32()? as usize;
            let name = std::str::from_utf8(reader.bytes(len)?).map_err(|_| Error::Corrupt)?;
            if !names.insert(name) {
                return Err(Error::Corrupt);
            }
            files.push(Arc::from(name));
        }
        let rows = reader.len()?;
        let word_count = reader.len()?;
        let words = reader.u64s(word_count)?;
        let slots = reader.u32s(word_count)?;
        let postings_len = reader.len()?;
        let postings = reader.bytes(postings_len)?.to_vec();
        let ordered = words.windows(2).all(|pair| pair[0] < pair[1]);
        if !ordered || !reader.is_empty() || !postings_intact(files.len(), &slots, &postings, rows)
        {
            return Err(Error::Corrupt);
        }
        Ok(Self::from_parts(
            encoding,
            files.into(),
            words.into(),
            slots.into(),
            postings.into(),
            rows,
            None,
        ))
    }
}

/// Bytes a run holds for the names of its `files`.
fn file_names_bytes(files: &[Arc<str>]) -> usize {
    files
        .iter()
        // The `Arc<str>` itself, and its allocation: the two reference
        // counts, then the name.
        .map(|f| size_of::<Arc<str>>() + 2 * size_of::<usize>() + f.len())
        .sum()
}

/// The postings `slot` names, itself or in `postings`.
fn stored_postings(slot: u32, postings: &[u8]) -> StoredPostings<'_> {
    if word_proof::slot_is_lone(slot) {
        return StoredPostings::Lone(Some(u64::from(slot)));
    }
    // Reading a run or a page checks that every list decodes in full, and a
    // built one is written by a `WordSink`, so the list is there.
    varint::PostingList::at(postings, word_proof::slot_offset(slot) as usize)
        .map_or(StoredPostings::Lone(None), StoredPostings::List)
}

/// One word's postings as a run stores them, ascending: one in the word's
/// slot, or a list.
#[derive(Debug, Clone)]
enum StoredPostings<'a> {
    Lone(Option<u64>),
    List(varint::PostingList<'a>),
}

impl StoredPostings<'_> {
    /// Postings the word has, read or not.
    fn held(&self) -> usize {
        match self {
            Self::Lone(posting) => usize::from(posting.is_some()),
            Self::List(list) => usize::try_from(list.postings()).unwrap_or(usize::MAX),
        }
    }
}

impl Iterator for StoredPostings<'_> {
    type Item = u64;

    #[inline]
    fn next(&mut self) -> Option<u64> {
        match self {
            Self::Lone(posting) => posting.take(),
            // A list that stops decoding ends here; the count it was written
            // with then disagrees, which the writer refuses.
            Self::List(list) => list.next()?.ok(),
        }
    }
}

/// What one word of a run stores for its `count` postings, ascending,
/// distinct and at least one: its slot, and at the end of `out` its posting
/// list, unless the slot holds the posting.
fn put_word(
    out: &mut impl varint::Out,
    count: usize,
    mut postings: impl Iterator<Item = u64>,
) -> Result<u32> {
    let first = postings.next().ok_or(Error::Disordered)?;
    if count == 1 && first < u64::from(MULTI) {
        return match postings.next() {
            None => Ok(word_proof::lone_slot(first)),
            Some(_) => Err(Error::Disordered),
        };
    }
    let offset = u32::try_from(out.bytes())
        .ok()
        .filter(|&offset| offset < MULTI)
        .ok_or(Error::TooLarge)?;
    varint::put_postings(out, count as u64, std::iter::once(first).chain(postings))
        .map_err(|_| Error::Disordered)?;
    Ok(word_proof::offset_slot(offset))
}

/// Takes a run's words in ascending order, each with its postings.
trait WordSink {
    /// Takes `word`, above every word so far, with its `count` postings,
    /// ascending and distinct; at least one.
    fn word(&mut self, word: u64, count: usize, postings: impl Iterator<Item = u64>) -> Result<()>;
}

/// What a run will hold, counted before any of it is allocated.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct RunSize {
    words: usize,
    /// Bytes of the posting lists.
    postings: varint::Length,
    rows: usize,
}

impl RunSize {
    /// [`IndexRun::heap_bytes`] of the run this counts, over `files`.
    fn heap_bytes(&self, files: &[Arc<str>]) -> usize {
        self.words * size_of::<u64>()
            + self.words * size_of::<u32>()
            + self.postings.0
            + self.words.div_ceil(DIRECTORY_STRIDE) * size_of::<u64>()
            + SplitBlockBloomFilter::memory_usage_bytes_for(self.words)
            + file_names_bytes(files)
            + size_of_val(files) / size_of::<Arc<str>>() * size_of::<u64>()
    }
}

impl WordSink for RunSize {
    fn word(
        &mut self,
        _word: u64,
        count: usize,
        postings: impl Iterator<Item = u64>,
    ) -> Result<()> {
        put_word(&mut self.postings, count, postings)?;
        self.words += 1;
        self.rows += count;
        Ok(())
    }
}

/// Appends words, in ascending order, with their postings, into a run.
struct RunWriter {
    encoding: u64,
    words: Vec<u64>,
    slots: Vec<u32>,
    postings: Vec<u8>,
    rows: usize,
}

impl RunWriter {
    /// A writer of a run of `encoding`'s words, with room for `words` of them.
    fn with_capacity(encoding: u64, words: usize) -> Self {
        Self {
            encoding,
            words: Vec::with_capacity(words),
            slots: Vec::with_capacity(words),
            postings: Vec::new(),
            rows: 0,
        }
    }

    /// A writer of the run counted as `size`. Each of its vectors is
    /// allocated once, at the size it ends with, so the run is built without
    /// a copy and the writer never holds more than the run itself.
    fn sized(encoding: u64, size: &RunSize) -> Self {
        Self {
            encoding,
            words: Vec::with_capacity(size.words),
            slots: Vec::with_capacity(size.words),
            postings: Vec::with_capacity(size.postings.0),
            rows: 0,
        }
    }

    /// Appends `word`, above every word so far, with its `postings`,
    /// ascending, distinct and at least one.
    fn push(&mut self, word: u64, postings: &[u64]) -> Result<()> {
        self.word(word, postings.len(), postings.iter().copied())
    }

    /// What has been written, as [`RunSize`] counts it.
    fn size(&self) -> RunSize {
        RunSize {
            words: self.words.len(),
            postings: varint::Length(self.postings.len()),
            rows: self.rows,
        }
    }

    /// The run written, over `files`, which hold `file_rows` of its postings
    /// each.
    fn finish(
        self,
        files: Box<[Arc<str>]>,
        file_rows: Box<[u64]>,
        range: Option<KeyRange>,
    ) -> IndexRun {
        debug_assert_eq!(files.len(), file_rows.len());
        debug_assert_eq!(file_rows.iter().sum::<u64>(), self.rows as u64);
        let run = IndexRun::from_parts(
            self.encoding,
            files,
            self.words.into(),
            self.slots.into(),
            self.postings.into(),
            self.rows,
            Some(file_rows),
        );
        IndexRun { range, ..run }
    }
}

impl WordSink for RunWriter {
    fn word(&mut self, word: u64, count: usize, postings: impl Iterator<Item = u64>) -> Result<()> {
        let slot = put_word(&mut self.postings, count, postings)?;
        self.words.push(word);
        self.slots.push(slot);
        self.rows += count;
        Ok(())
    }
}

/// Entries in each chunk of a [`RunBuilder`] after its first: 1 MiB.
const CHUNK_ENTRIES: usize = 1 << 16;

/// One indexed row: `(word, file << POSITION_BITS | position)` as it is added,
/// and `(word, posting)` once [`RunBuilder::finish`] knows the run's files.
type Entry = (u64, u64);

/// Builds an [`IndexRun`] from rows as a writer emits them, in any order: the
/// word and posting of each row.
///
/// Entries append into fixed chunks of [`CHUNK_ENTRIES`] (the first grows as a
/// small write needs), so no entry is ever copied to grow storage and at most
/// one chunk is part-filled: a single growing vector would, at its last
/// doubling, hold up to twice the entries and briefly both copies.
/// [`Self::finish`] moves the chunks, freeing each as it goes, into one vector
/// of exactly the entries' size and sorts it: faster than merging the sorted
/// chunks, and never holding more than one chunk twice.
#[derive(Debug)]
pub struct RunBuilder {
    encoder: KeyEncoder,
    /// The run's files, in id order; `file_ids` shares each name.
    files: Vec<Arc<str>>,
    file_ids: HashMap<Arc<str>, u64>,
    chunks: Vec<Vec<Entry>>,
    rows: usize,
    scratch: Vec<u8>,
    span: KeySpan,
}

impl RunBuilder {
    /// A builder for runs of `encoder`'s keys.
    #[must_use]
    pub fn new(encoder: KeyEncoder) -> Self {
        Self {
            encoder,
            files: Vec::new(),
            file_ids: HashMap::new(),
            chunks: Vec::new(),
            rows: 0,
            scratch: Vec::new(),
            span: KeySpan::default(),
        }
    }

    /// Index `columns`, the key columns of rows written to `file` at
    /// positions `first_position..`. Rows with a NULL key column are skipped:
    /// no equality predicate matches them.
    ///
    /// # Errors
    ///
    /// When the columns do not match the key, a position exceeds 40 bits, or
    /// the write produced too many files.
    pub fn add_batch(
        &mut self,
        file: &str,
        first_position: u64,
        columns: &[ArrayRef],
    ) -> Result<()> {
        let bound = self.encoder.bind(columns).context(KeySnafu)?;
        let rows = bound.num_rows();
        if let Some(offset) = (rows as u64).checked_sub(1) {
            let last = first_position.saturating_add(offset);
            ensure!(
                last <= POSITION_MASK,
                PositionSnafu {
                    file: file.to_string(),
                    position: last,
                }
            );
        }
        // Registered only once the batch is accepted: a run covers each of its
        // files, so a refused batch must not add one.
        let file_id = self.file_id(file)?;
        self.ingest(&bound, file_id, |row| first_position + row as u64);
        Ok(())
    }

    /// [`Self::add_batch`] for rows at explicit positions: row `i` of
    /// `columns` is at `positions[i]` in `file` (what a read-back of the file
    /// reports, rather than what a writer counts).
    ///
    /// # Errors
    ///
    /// As [`Self::add_batch`], and when `positions` does not have one entry
    /// per row.
    pub fn add_batch_at(
        &mut self,
        file: &str,
        positions: &[u64],
        columns: &[ArrayRef],
    ) -> Result<()> {
        let bound = self.encoder.bind(columns).context(KeySnafu)?;
        ensure!(
            positions.len() == bound.num_rows(),
            PositionCountSnafu {
                rows: bound.num_rows(),
                positions: positions.len(),
            }
        );
        if let Some(&position) = positions.iter().find(|&&p| p > POSITION_MASK) {
            return PositionSnafu {
                file: file.to_string(),
                position,
            }
            .fail();
        }
        let file_id = self.file_id(file)?;
        self.ingest(&bound, file_id, |row| positions[row]);
        Ok(())
    }

    fn file_id(&mut self, file: &str) -> Result<u64> {
        if let Some(&id) = self.file_ids.get(file) {
            return Ok(id);
        }
        ensure!(self.files.len() < MAX_RUN_FILES, TooManyFilesSnafu);
        let id = self.files.len() as u64;
        let name: Arc<str> = Arc::from(file);
        self.files.push(Arc::clone(&name));
        self.file_ids.insert(name, id);
        Ok(id)
    }

    /// Declare `file` part of the run although it may hold no indexed row
    /// (every key NULL, or no rows at all), so the run still covers it.
    ///
    /// # Errors
    ///
    /// When the run already has the most files it can hold.
    pub fn add_file(&mut self, file: &str) -> Result<()> {
        self.file_id(file).map(|_| ())
    }

    fn ingest(
        &mut self,
        bound: &BoundKeyColumns<'_>,
        file_id: u64,
        position: impl Fn(usize) -> u64,
    ) {
        for row in 0..bound.num_rows() {
            if bound.has_null(row) {
                continue;
            }
            self.scratch.clear();
            bound.encode_row(row, &mut self.scratch);
            self.span.add(&self.scratch);
            let entry = (
                self.encoder.key_word(&self.scratch),
                (file_id << POSITION_BITS) | position(row),
            );
            match self.chunks.last_mut() {
                Some(chunk) if chunk.len() < CHUNK_ENTRIES => chunk.push(entry),
                // The first chunk grows as it fills, so a small write holds
                // only what it indexes; later ones are allocated whole.
                None => self.chunks.push(vec![entry]),
                Some(_) => {
                    let mut chunk = Vec::with_capacity(CHUNK_ENTRIES);
                    chunk.push(entry);
                    self.chunks.push(chunk);
                }
            }
            self.rows += 1;
        }
    }

    /// Files the run covers so far.
    #[must_use]
    pub fn files(&self) -> &[Arc<str>] {
        &self.files
    }

    /// Rows indexed so far.
    #[must_use]
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Heap bytes the builder holds so far, for reserving its working
    /// memory. [`Self::finish`] sorts them in place and writes a run about
    /// as large alongside.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.chunks
            .iter()
            .map(|chunk| chunk.capacity() * size_of::<Entry>())
            .sum::<usize>()
            + self.scratch.capacity()
            // Per file: one allocation holding the two reference counts and
            // the name, and about 64 bytes of `files` slot and `file_ids`
            // entry.
            + self
                .files
                .iter()
                .map(|file| 2 * size_of::<usize>() + file.len() + 64)
                .sum::<usize>()
    }

    /// Sort the accumulated rows and build the run.
    ///
    /// # Errors
    ///
    /// When the run's row addresses exceed 2 GiB.
    pub fn finish(self) -> Result<IndexRun> {
        // One copy of the entries as `(word, posting)`, built by moving the
        // chunks in and freeing each as it is moved, so no more than one
        // chunk is held twice. A posting orders a word's rows as the run
        // stores them, so one sort orders the whole run.
        let files = self.files.len().max(1) as u64;
        let mut entries: Vec<Entry> = Vec::with_capacity(self.rows);
        for chunk in self.chunks {
            // A file id is below `files`, a position below 2^40 (checked as
            // rows were added), and `files` at most `MAX_RUN_FILES`.
            entries.extend(chunk.iter().map(|&(word, raw)| {
                (
                    word,
                    word_proof::posting(raw & POSITION_MASK, raw >> POSITION_BITS, files),
                )
            }));
        }
        entries.sort_unstable();
        let by_word = || entries.chunk_by(|a, b| a.0 == b.0);
        let mut writer = RunWriter::with_capacity(self.encoder.word_identity(), by_word().count());
        let mut group: Vec<u64> = Vec::new();
        let mut file_rows = vec![0_u64; self.files.len()].into_boxed_slice();
        for rows in by_word() {
            group.clear();
            group.extend(rows.iter().map(|&(_, posting)| posting));
            // A row added twice is stored once.
            group.dedup();
            for &posting in &group {
                let (file, _) = word_proof::decode_posting(posting, files);
                if let Some(rows) = usize::try_from(file)
                    .ok()
                    .and_then(|file| file_rows.get_mut(file))
                {
                    *rows += 1;
                }
            }
            writer.push(rows[0].0, &group)?;
        }
        Ok(writer.finish(self.files.into_boxed_slice(), file_rows, self.span.range()))
    }
}

/// Reconciles a run's file may stay unseen before it is retired. Runs are
/// published when their write returns, just before the write becomes
/// visible, so a live file is seen by the next reconcile after that; the
/// grace only has to cover writes that commit in between. Retiring one early
/// costs a read of the file in full, never a wrong answer.
pub const UNSEEN_GRACE: u8 = 4;

/// Where one of a run's files stands. A file seen live by a
/// [`TieredIndex::reconcile`] and later missing is retired, so a run published
/// before its write became visible is kept; one never seen is retired after
/// [`UNSEEN_GRACE`] reconciles, so a write that never became visible (it
/// failed, or its files were replaced before a reconcile saw them) does not
/// keep its run forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileState {
    /// Live, and not yet seen by a reconcile: how many reconciles have not
    /// seen it.
    Pending(u8),
    /// Live, and seen live by a reconcile.
    Seen,
    /// No longer live: a view skips its rows.
    Retired,
}

impl FileState {
    fn is_live(self) -> bool {
        self != Self::Retired
    }

    /// The state after a reconcile that did (`present`) or did not see the
    /// file in the live set.
    fn reconciled(self, present: bool) -> Self {
        match self {
            Self::Retired => Self::Retired,
            _ if present => Self::Seen,
            Self::Seen => Self::Retired,
            Self::Pending(unseen) => {
                let unseen = unseen.saturating_add(1);
                if unseen < UNSEEN_GRACE {
                    Self::Pending(unseen)
                } else {
                    Self::Retired
                }
            }
        }
    }
}

/// A published run and where each of its files stands. Retiring some of a
/// run's files replaces this entry, not the run.
#[derive(Debug)]
struct RunEntry<R = IndexRun> {
    run: Arc<R>,
    /// Per file of the run, in order.
    files: Arc<[FileState]>,
}

impl<R> Clone for RunEntry<R> {
    fn clone(&self) -> Self {
        Self {
            run: Arc::clone(&self.run),
            files: Arc::clone(&self.files),
        }
    }
}

/// A run in memory or paged, as far as its files go.
trait CoversFiles {
    fn covered_files(&self) -> &[Arc<str>];
}

impl CoversFiles for IndexRun {
    fn covered_files(&self) -> &[Arc<str>] {
        &self.files
    }
}

impl CoversFiles for PagedRun {
    fn covered_files(&self) -> &[Arc<str>] {
        self.files()
    }
}

/// What a change of file states did to a [`RunEntry`].
enum Transition<R> {
    /// No file changed state.
    Unchanged,
    /// Some file changed state and at least one is still live.
    Changed(RunEntry<R>),
    /// No file is live any more, so the run is dropped.
    Dropped,
}

impl<R: CoversFiles> RunEntry<R> {
    /// This entry with each file's state replaced by `next(file, state)`.
    /// Allocates only once a state changes.
    fn transition(&self, mut next: impl FnMut(&str, FileState) -> FileState) -> Transition<R> {
        let mut changed: Option<Vec<FileState>> = None;
        for (i, (file, &state)) in self
            .run
            .covered_files()
            .iter()
            .zip(self.files.iter())
            .enumerate()
        {
            let after = next(file, state);
            match &mut changed {
                Some(states) => states.push(after),
                None if after != state => {
                    let mut states = Vec::with_capacity(self.files.len());
                    states.extend_from_slice(&self.files[..i]);
                    states.push(after);
                    changed = Some(states);
                }
                None => {}
            }
        }
        match changed {
            None => Transition::Unchanged,
            Some(states) if any_live(&states) => Transition::Changed(Self {
                run: Arc::clone(&self.run),
                files: states.into(),
            }),
            Some(_) => Transition::Dropped,
        }
    }
}

/// Whether a merge that read `source` no longer stands for it: a file it left
/// out is live again, or another run holds the source's rows now. `states` are
/// the source's files' states in `now`, or `None` when it is not there.
fn outdated<R: CoversFiles>(
    source: &RunEntry<R>,
    states: Option<&Arc<[FileState]>>,
    now: &Layers,
) -> bool {
    match states {
        Some(states) => source
            .files
            .iter()
            .zip(states.iter())
            .any(|(then, now)| !then.is_live() && now.is_live()),
        None => source
            .run
            .covered_files()
            .iter()
            .zip(source.files.iter())
            .any(|(file, then)| {
                then.is_live() && (now.covered.contains(file) || now.paged_covered.contains(file))
            }),
    }
}

fn any_live(states: &[FileState]) -> bool {
    states.iter().any(|state| state.is_live())
}

/// `runs` with each file's state replaced by `next(file, state)`, dropping
/// the runs none of whose files stays live, and whether any state changed.
fn transition_runs<R: CoversFiles>(
    runs: &[RunEntry<R>],
    mut next: impl FnMut(&str, FileState) -> FileState,
) -> (Vec<RunEntry<R>>, bool) {
    let mut kept = Vec::with_capacity(runs.len());
    let mut changed = false;
    for entry in runs {
        match entry.transition(&mut next) {
            Transition::Unchanged => kept.push(entry.clone()),
            Transition::Changed(entry) => {
                changed = true;
                kept.push(entry);
            }
            Transition::Dropped => changed = true,
        }
    }
    (kept, changed)
}

/// The live files of `runs`.
fn live_files<R: CoversFiles>(runs: &[RunEntry<R>]) -> HashSet<Arc<str>> {
    runs.iter()
        .flat_map(|entry| {
            entry
                .run
                .covered_files()
                .iter()
                .zip(entry.files.iter())
                .filter(|&(_, state)| state.is_live())
                .map(|(file, _)| Arc::clone(file))
        })
        .collect()
}

/// A filter over the keys of every run, so a key no run holds costs one
/// probe instead of one per run: a batch of new rows is mostly such keys.
/// It admits a superset — a retired run's keys stay in it until a rebuild —
/// which costs a lookup the per-run probes, never a candidate.
#[derive(Debug)]
struct TableFilter {
    filter: SplitBlockBloomFilter,
    /// Keys the filter was sized for.
    capacity: usize,
    /// Inserts that set a bit not already set: about the distinct keys the
    /// filter holds. A key inserted again (an updated row, a rewrite's run
    /// over keys already indexed) sets no new bit and does not count.
    distinct: AtomicUsize,
}

#[cfg(test)]
thread_local! {
    static TABLE_FILTER_KEYS_PROCESSED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl TableFilter {
    /// A filter over no keys, for an index with no run.
    fn empty() -> Self {
        Self {
            filter: SplitBlockBloomFilter::new(0),
            capacity: 0,
            distinct: AtomicUsize::new(0),
        }
    }

    /// A filter sized for, and holding, the keys of `runs`, filled before any
    /// reader can see it.
    fn of_runs<'a>(runs: impl Iterator<Item = &'a IndexRun> + Clone) -> Self {
        let keys = runs.clone().map(IndexRun::keys).sum();
        #[cfg(test)]
        TABLE_FILTER_KEYS_PROCESSED.with(|count| count.set(count.get() + keys));
        let mut filter = SplitBlockBloomFilter::new(keys);
        let distinct =
            filter.extend(runs.flat_map(|run| run.words.iter().map(|&word| word_hash(word))));
        Self {
            filter,
            capacity: keys,
            distinct: AtomicUsize::new(distinct),
        }
    }

    fn insert(&self, hash: u64) {
        if self.filter.insert_new(hash) {
            self.distinct.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn insert_run(&self, run: &IndexRun) {
        #[cfg(test)]
        TABLE_FILTER_KEYS_PROCESSED.with(|count| count.set(count.get() + run.keys()));
        for &word in &run.words {
            self.insert(word_hash(word));
        }
    }

    /// Whether rebuilding over `runs` would help: the filter holds more than
    /// twice the distinct keys it was sized for, so its false-positive rate
    /// has grown; or more than twice the keys `runs` still hold, so most of
    /// it is keys of retired runs, which a Bloom filter cannot remove. The
    /// runs' key count overstates their distinct keys (a key in two runs
    /// counts twice), which only makes the second test later, never early.
    fn needs_rebuild(&self, runs: &[RunEntry]) -> bool {
        let distinct = self.distinct.load(Ordering::Relaxed);
        let live: usize = runs.iter().map(|entry| entry.run.keys()).sum();
        distinct > self.capacity.saturating_mul(2) || distinct > live.saturating_mul(2)
    }
}

/// What a reader sees: the runs and the filter over their keys, captured
/// together.
#[derive(Debug)]
struct Layers {
    runs: Vec<RunEntry>,
    /// Holds every key of every run in `runs`.
    filter: Arc<TableFilter>,
    /// Every file some run in `runs` covers and has not retired.
    covered: HashSet<Arc<str>>,
    /// Runs read a page at a time. Their keys are not in `filter`.
    paged: Vec<RunEntry<PagedRun>>,
    /// Every file some run in `paged` covers and has not retired. No file is
    /// also in `covered`.
    paged_covered: HashSet<Arc<str>>,
}

impl Layers {
    fn new(runs: Vec<RunEntry>, paged: Vec<RunEntry<PagedRun>>, filter: Arc<TableFilter>) -> Self {
        // No run left: the filter holds only retired keys, so let it go.
        let filter = if runs.is_empty() && filter.capacity > 0 {
            Arc::new(TableFilter::empty())
        } else {
            filter
        };
        let covered = live_files(&runs);
        let paged_covered = live_files(&paged);
        Self {
            runs,
            filter,
            covered,
            paged,
            paged_covered,
        }
    }

    /// The filter after publishing `add` into `current`, whose other live runs
    /// are `kept`. Reuse a filter prepared before publication when possible.
    /// Otherwise insert the new runs' words into the current filter, or size
    /// a new filter if no other run remains. An
    /// overfull filter is otherwise left for
    /// [`TieredIndex::rebuild_overfull_filter`]: rebuilding it reads every
    /// run, and only its false-positive rate depends on it, so it is never
    /// done while a write waits to become visible.
    fn filter_after_publish(
        current: &Arc<TableFilter>,
        kept: &[RunEntry],
        add: &[Arc<IndexRun>],
        prefilled: Option<&Prefilled>,
    ) -> Arc<TableFilter> {
        if let Some(Prefilled {
            filter: PreparedFilter::New(filter),
        }) = prefilled
            && !add.is_empty()
        {
            // No run was expected to survive. Add the keys of any runs
            // published during the load that are still live.
            for entry in kept {
                filter.insert_run(&entry.run);
            }
            return Arc::clone(filter);
        }
        if kept.is_empty() {
            return Arc::new(TableFilter::of_runs(add.iter().map(Arc::as_ref)));
        }
        // The preparation already put the keys into this very filter.
        if let Some(Prefilled {
            filter: PreparedFilter::Existing(filter),
        }) = prefilled
            && std::ptr::eq(filter.as_ptr(), Arc::as_ptr(current))
        {
            return Arc::clone(current);
        }
        for run in add {
            current.insert_run(run);
        }
        Arc::clone(current)
    }
}

fn tier(rows: usize) -> u32 {
    let mut tier = 0;
    let mut bound = SMALLEST_TIER_ROWS;
    while rows > bound {
        bound = bound.saturating_mul(MERGE_FANOUT);
        tier += 1;
    }
    tier
}

/// The runs to merge: [`MERGE_FANOUT`] of the lowest size tier that has as
/// many, smallest first.
fn pick_merge(runs: &[RunEntry]) -> Option<Vec<usize>> {
    let mut by_tier: std::collections::BTreeMap<u32, Vec<usize>> =
        std::collections::BTreeMap::new();
    for (i, entry) in runs.iter().enumerate() {
        by_tier.entry(tier(entry.run.len())).or_default().push(i);
    }
    by_tier
        .into_values()
        .find(|runs| runs.len() >= MERGE_FANOUT)
        .map(|mut picked| {
            // Use the same input order on the writer and on replicas, which
            // can receive equally sized runs in different orders.
            picked.sort_by_cached_key(|&i| (runs[i].run.len(), runs[i].run.file_name()));
            picked.truncate(MERGE_FANOUT);
            picked
        })
}

/// The postings of `entry`'s retired files: the rows a merge or a rewrite of
/// it drops. `None` for a run that has a retired file and was read back and
/// not counted since ([`IndexRun::counted_file_rows`]): what it lost is not
/// known until a step counts it ([`count_retired`]).
fn retired_rows(entry: &RunEntry) -> Option<u64> {
    if entry.files.iter().all(|state| state.is_live()) {
        return Some(0);
    }
    let rows = entry.run.counted_file_rows()?;
    Some(
        entry
            .files
            .iter()
            .zip(rows)
            .filter(|(state, _)| !state.is_live())
            .map(|(_, &rows)| rows)
            .sum(),
    )
}

/// Whether what each of `runs` lost is known ([`retired_rows`]), so that
/// [`pick_merge_within`] and [`pick_rewrite`] choose as they would for runs
/// that were never read back.
fn all_weighed(runs: &[RunEntry]) -> bool {
    runs.iter().all(|entry| retired_rows(entry).is_some())
}

/// Counts each of `runs` that has a retired file and was read back and not
/// counted since, by reading every posting of it once. A step does this
/// before it picks, so its choice is the one the instance that built the
/// runs makes; the checks that only ask whether a step is due do not read.
fn count_retired(runs: &[RunEntry]) {
    for entry in runs {
        if retired_rows(entry).is_none() {
            entry.run.file_rows();
        }
    }
}

/// `share` of `rows` of a run of `bytes` bytes, rounded up: about the bytes
/// those rows take, were every row of the run the same size.
fn bytes_of_rows(bytes: usize, share: u64, rows: usize) -> usize {
    if rows == 0 {
        return bytes;
    }
    let part = (bytes as u128 * u128::from(share)).div_ceil(rows as u128);
    usize::try_from(part).map_or(bytes, |part| part.min(bytes))
}

/// About the bytes `entry` keeps: its run's bytes by the share of its rows
/// that are of live files. An estimate, since a run's rows are not all the
/// same size: only counting a merge says what its run takes.
fn live_bytes(entry: &RunEntry) -> usize {
    let bytes = entry.run.heap_bytes();
    // A run not counted yet is taken to keep every row: the most it can.
    bytes - bytes_of_rows(bytes, retired_rows(entry).unwrap_or(0), entry.run.rows)
}

/// [`pick_merge`], unless the runs it picks keep about more than `largest`
/// bytes between them ([`live_bytes`]). Runs that large stay apart: a merge
/// holds its run beside the runs it replaces, so the largest run a caller
/// allows a merge to make is the most memory merging ever takes at once. The
/// pick is by estimate, so that runs far over the bound are not read to be
/// counted; the merge is made only if its run, once counted, is within the
/// bound too. Tiers above the one picked hold larger runs still, so no other
/// merge is looked for.
fn pick_merge_within(runs: &[RunEntry], largest: usize) -> Option<Vec<usize>> {
    pick_merge(runs).filter(|picked| {
        picked
            .iter()
            .map(|&i| live_bytes(&runs[i]))
            .fold(0_usize, usize::saturating_add)
            <= largest
    })
}

/// A run is rewritten alone once one in this many of its rows is of a retired
/// file. A run too large to merge lets go of retired rows only by a rewrite,
/// so this share is about the most of such a run that is rows no reader can
/// reach; a rewrite builds at most three rows for each one it drops.
const REWRITE_RETIRED_ROWS_IN: u128 = 4;

/// The run to rewrite alone, without the rows of its retired files: among the
/// runs at least a quarter of whose rows are of retired files
/// ([`REWRITE_RETIRED_ROWS_IN`]), the one that gives the most back. Such a
/// rewrite builds only the rows the run keeps, and it is how an index short
/// of room for a merge still lets go of rows no reader can reach. Files are
/// weighed by their rows, not counted: a run can lose most of its files and
/// few of its rows.
fn pick_rewrite(runs: &[RunEntry]) -> Option<usize> {
    runs.iter()
        .enumerate()
        .filter_map(|(i, entry)| {
            // A run not counted yet is not picked: a step counts it first.
            let retired = retired_rows(entry)?;
            let due = retired > 0
                && u128::from(retired) * REWRITE_RETIRED_ROWS_IN >= entry.run.rows as u128;
            due.then(|| {
                (
                    bytes_of_rows(entry.run.heap_bytes(), retired, entry.run.rows),
                    i,
                )
            })
        })
        // The same choice on the writer and on replicas, whatever order
        // their runs arrived in.
        .max_by(|&(a_bytes, a), &(b_bytes, b)| {
            a_bytes
                .cmp(&b_bytes)
                .then_with(|| runs[b].run.file_name().cmp(&runs[a].run.file_name()))
        })
        .map(|(_, i)| i)
}

/// Decides whether a merge may run, for a caller that accounts for memory.
///
/// A merge builds its run beside the runs it replaces, which stay until the
/// swap, so for its duration it holds the new run's bytes on top of theirs.
/// It holds nothing else that grows with them: the run is counted first, each
/// of its parts is then allocated once at its final size, and a key's rows
/// are read from the sources in order, never gathered. The same holds for
/// the rewrite of one run without its retired files.
pub trait MergeBudget {
    /// The most bytes of the run a merge may make
    /// ([`IndexRun::heap_bytes`]): runs that would make a larger one are
    /// left apart. `usize::MAX` for no bound. It bounds merges only: the
    /// rewrite of one run without its retired files builds less than the run
    /// it replaces.
    fn largest(&self) -> usize;

    /// Whether to build the new run, of exactly `bytes`
    /// ([`IndexRun::heap_bytes`]): asked once the run has been counted and
    /// before any of it is allocated. What the budget sets aside for it is
    /// the caller's to release, once the new run has replaced its sources
    /// and they have been let go.
    fn reserve(&mut self, bytes: usize) -> bool;
}

/// Admits every merge.
struct Unlimited;

impl MergeBudget for Unlimited {
    fn largest(&self) -> usize {
        usize::MAX
    }

    fn reserve(&mut self, _bytes: usize) -> bool {
        true
    }
}

/// One source's rows of one word as postings of the merged run, ascending. A
/// source's live files keep their order in the merged run, so the rows it
/// keeps stay in the order the source holds them.
#[derive(Debug, Clone)]
struct Renumbered<'a> {
    stored: StoredPostings<'a>,
    /// Files of the source.
    files: u64,
    /// Each of those files' id in the merged run, or `None` once retired.
    ids: &'a [Option<u64>],
    merged_files: u64,
}

impl Iterator for Renumbered<'_> {
    type Item = u64;

    #[inline]
    fn next(&mut self) -> Option<u64> {
        loop {
            let (file, position) = word_proof::decode_posting(self.stored.next()?, self.files);
            let id = usize::try_from(file)
                .ok()
                .and_then(|file| self.ids.get(file).copied().flatten());
            if let Some(id) = id {
                return Some(word_proof::posting(position, id, self.merged_files));
            }
        }
    }
}

/// Several sources' rows of one word, in ascending order of their postings.
/// No two sources share a file of the merged run, so no two of their postings
/// are equal.
struct Interleaved<'l, 'a> {
    lists: &'l mut [Renumbered<'a>],
    /// The next posting of each list.
    heads: &'l mut Vec<Option<u64>>,
}

impl<'l, 'a> Interleaved<'l, 'a> {
    fn new(lists: &'l mut [Renumbered<'a>], heads: &'l mut Vec<Option<u64>>) -> Self {
        heads.clear();
        heads.extend(lists.iter_mut().map(Iterator::next));
        Self { lists, heads }
    }
}

impl Iterator for Interleaved<'_, '_> {
    type Item = u64;

    fn next(&mut self) -> Option<u64> {
        let (at, least) = self
            .heads
            .iter()
            .enumerate()
            .filter_map(|(at, head)| head.map(|posting| (at, posting)))
            .min_by_key(|&(_, posting)| posting)?;
        self.heads[at] = self.lists[at].next();
        Some(least)
    }
}

/// A merge of `sources` into one run over their files that are still live.
/// A retired file is left out, rows and name: another run may cover a file of
/// that name again, and a run naming a file twice is one
/// [`IndexRun::from_bytes`] rejects.
struct MergePlan<'a> {
    sources: &'a [&'a RunEntry],
    /// The merged run's files: each source's live files, in source order.
    files: Vec<Arc<str>>,
    /// The postings of each of `files`: a file that is kept keeps every row.
    file_rows: Vec<u64>,
    /// Per source, each file's id in the merged run, or `None` once retired.
    ids: Vec<Vec<Option<u64>>>,
    /// Per source, whether every file of it is live, so it keeps every row.
    intact: Vec<bool>,
}

impl<'a> MergePlan<'a> {
    fn new(sources: &'a [&'a RunEntry]) -> Result<Self> {
        let mut files: Vec<Arc<str>> = Vec::new();
        let mut file_rows: Vec<u64> = Vec::new();
        let mut ids: Vec<Vec<Option<u64>>> = Vec::with_capacity(sources.len());
        for source in sources {
            let mut source_ids = Vec::with_capacity(source.run.files.len());
            let rows = source.run.file_rows().iter().copied();
            for ((file, state), rows) in source.run.files.iter().zip(source.files.iter()).zip(rows)
            {
                source_ids.push(state.is_live().then(|| {
                    files.push(Arc::clone(file));
                    file_rows.push(rows);
                    files.len() as u64 - 1
                }));
            }
            ids.push(source_ids);
        }
        ensure!(files.len() <= MAX_RUN_FILES, TooManyFilesSnafu);
        let intact = ids
            .iter()
            .map(|source_ids| source_ids.iter().all(Option::is_some))
            .collect();
        Ok(Self {
            sources,
            files,
            file_rows,
            ids,
            intact,
        })
    }

    /// Source `i`'s rows of its word at `at`, as postings of the merged run,
    /// and how many they are.
    fn postings(&self, i: usize, at: usize) -> (Renumbered<'_>, usize) {
        let run = &self.sources[i].run;
        let list = Renumbered {
            stored: run.postings_at(at),
            files: run.files.len().max(1) as u64,
            ids: &self.ids[i],
            merged_files: self.files.len() as u64,
        };
        // A source that lost a file keeps fewer rows than it stores: count
        // them by reading the list.
        let count = if self.intact[i] {
            list.stored.held()
        } else {
            list.clone().count()
        };
        (list, count)
    }

    /// What the merged run will hold. The sources are read once to count it,
    /// so that a budget can be asked for exactly what the run takes before
    /// any of it exists, and once more to [`Self::write`] it.
    fn size(&self) -> Result<RunSize> {
        let mut size = RunSize::default();
        self.feed(&mut size)?;
        Ok(size)
    }

    /// The merged run of `encoding`'s words, counted as `size`, written into
    /// vectors of exactly that size.
    fn write(self, encoding: u64, size: &RunSize) -> Result<IndexRun> {
        let mut writer = RunWriter::sized(encoding, size);
        self.feed(&mut writer)?;
        debug_assert_eq!(writer.size(), *size);
        // The merged run's words are its sources', already in the index's
        // filter.
        Ok(writer.finish(
            self.files.into_boxed_slice(),
            self.file_rows.into_boxed_slice(),
            KeyRange::covering(self.sources.iter().map(|source| source.run.range.as_ref())),
        ))
    }

    /// Gives `sink` the merged run: every word a source holds for a live
    /// file, ascending, with its rows. The same words and rows each time.
    fn feed(&self, sink: &mut impl WordSink) -> Result<()> {
        use std::cmp::Reverse;
        use std::collections::BinaryHeap;
        // Per source, the index of its next word.
        let mut next: Vec<usize> = vec![0; self.sources.len()];
        let mut heap: BinaryHeap<Reverse<(u64, usize)>> = self
            .sources
            .iter()
            .enumerate()
            .filter_map(|(i, source)| source.run.words.first().map(|&word| Reverse((word, i))))
            .collect();
        // The other sources holding the word being taken, and every holder's
        // rows of it.
        let mut others: Vec<usize> = Vec::with_capacity(self.sources.len());
        let mut lists: Vec<Renumbered<'_>> = Vec::with_capacity(self.sources.len());
        let mut heads: Vec<Option<u64>> = Vec::with_capacity(self.sources.len());
        while let Some(Reverse((word, first))) = heap.pop() {
            others.clear();
            while let Some(&Reverse((other, i))) = heap.peek() {
                if other != word {
                    break;
                }
                heap.pop();
                others.push(i);
            }
            if others.is_empty() {
                // A source ahead of every other keeps the lead for as long as
                // its words stay below the heap's least: take them without
                // the heap.
                let words = &self.sources[first].run.words;
                let top = heap.peek().map(|Reverse((top, _))| *top);
                let mut at = next[first];
                let mut word = word;
                loop {
                    let (list, count) = self.postings(first, at);
                    if count > 0 {
                        sink.word(word, count, list)?;
                    }
                    at += 1;
                    match words.get(at) {
                        Some(&after) if top.is_none_or(|top| after < top) => word = after,
                        _ => break,
                    }
                }
                next[first] = at;
                if let Some(&after) = words.get(at) {
                    heap.push(Reverse((after, first)));
                }
                continue;
            }
            others.push(first);
            lists.clear();
            let mut count = 0_usize;
            for &i in &others {
                let (list, held) = self.postings(i, next[i]);
                count += held;
                lists.push(list);
            }
            if count > 0 {
                sink.word(word, count, Interleaved::new(&mut lists, &mut heads))?;
            }
            for &i in &others {
                next[i] += 1;
                if let Some(&after) = self.sources[i].run.words.get(next[i]) {
                    heap.push(Reverse((after, i)));
                }
            }
        }
        Ok(())
    }
}

/// The count of a merge that was planned and not made. A budget with no room
/// for a merge is asked again whenever the index changes, and what changed is
/// rarely the merge's own sources, so their count is kept and asking again
/// does not read them again. It is the count of exactly those runs with
/// exactly those files live: both are compared by identity, and neither is
/// kept alive by it.
#[derive(Debug)]
struct Counted {
    sources: Vec<(Weak<IndexRun>, Weak<[FileState]>)>,
    size: RunSize,
    /// The bytes of the run counted ([`IndexRun::heap_bytes`]).
    bytes: usize,
}

impl Counted {
    fn of(sources: &[&RunEntry], size: RunSize, bytes: usize) -> Self {
        Self {
            sources: sources
                .iter()
                .map(|source| (Arc::downgrade(&source.run), Arc::downgrade(&source.files)))
                .collect(),
            size,
            bytes,
        }
    }

    fn is_of(&self, sources: &[&RunEntry]) -> bool {
        self.sources.len() == sources.len()
            && self
                .sources
                .iter()
                .zip(sources)
                .all(|((run, files), source)| {
                    Weak::ptr_eq(run, &Arc::downgrade(&source.run))
                        && Weak::ptr_eq(files, &Arc::downgrade(&source.files))
                })
    }
}

/// What a background step keeps between calls: the count of the merge and of
/// the rewrite it last planned and did not make. A step that merges or
/// rewrites other runs leaves them.
#[derive(Debug, Default)]
struct Planned {
    merge: Option<Counted>,
    rewrite: Option<Counted>,
}

/// One run of `encoding`'s words over `sources`' files that are still live,
/// by a k-way merge of their words.
fn merge_runs(encoding: u64, sources: &[&RunEntry]) -> Result<IndexRun> {
    let plan = MergePlan::new(sources)?;
    let size = plan.size()?;
    plan.write(encoding, &size)
}

/// A candidate row for a key: row `position` of data file `file`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate<'a> {
    /// The file's path.
    pub file: &'a str,
    /// The file-local row position.
    pub position: u64,
}

/// A consistent view of a [`TieredIndex`], valid for as long as it is held.
#[derive(Debug, Clone)]
pub struct IndexView {
    layers: Arc<Layers>,
    encoder: Arc<KeyEncoder>,
}

impl IndexView {
    /// Call `f` with every candidate row for the encoded `key`, run by run.
    /// Candidates are rows whose key has the same [word](KeyEncoder::key_word),
    /// so a key whose word it shares with another key also gets that key's
    /// rows; a caller filters them.
    pub fn candidates(&self, key: &[u8], f: impl FnMut(Candidate<'_>)) {
        Self::candidates_in(&self.layers, self.encoder.key_word(key), f);
    }

    /// Visit candidates until the caller stops, including within a posting list.
    pub fn try_candidates(
        &self,
        key: &[u8],
        f: impl FnMut(Candidate<'_>) -> std::ops::ControlFlow<()>,
    ) -> std::ops::ControlFlow<()> {
        Self::try_candidates_in(&self.layers, self.encoder.key_word(key), f)
    }

    fn candidates_in(layers: &Layers, word: u64, mut f: impl FnMut(Candidate<'_>)) {
        let _ = Self::try_candidates_in(layers, word, |candidate| {
            f(candidate);
            std::ops::ControlFlow::Continue(())
        });
    }

    fn try_candidates_in(
        layers: &Layers,
        word: u64,
        mut f: impl FnMut(Candidate<'_>) -> std::ops::ControlFlow<()>,
    ) -> std::ops::ControlFlow<()> {
        let hash = word_hash(word);
        if !layers.filter.filter.might_contain(hash) {
            return std::ops::ControlFlow::Continue(());
        }
        for entry in &layers.runs {
            let (states, run) = (&entry.files, &entry.run);
            if !run.filter.might_contain(hash) {
                continue;
            }
            let Some(at) = run.find(word) else {
                continue;
            };
            run.try_rows_at(at, |file, position| {
                if states.get(file).is_some_and(|state| state.is_live())
                    && let Some(path) = run.files.get(file)
                {
                    f(Candidate {
                        file: path,
                        position,
                    })
                } else {
                    std::ops::ControlFlow::Continue(())
                }
            })?;
        }
        std::ops::ControlFlow::Continue(())
    }

    /// [`Self::candidates`] for many keys at once: `f(i, candidate)` for
    /// every candidate row of `keys[i]`. A key given twice gets its candidates
    /// under each index.
    pub fn candidates_batch(&self, keys: &[&[u8]], mut f: impl FnMut(usize, Candidate<'_>)) {
        let layers = &self.layers;
        if layers.runs.is_empty() {
            return;
        }
        for (i, key) in keys.iter().enumerate() {
            Self::candidates_in(layers, self.encoder.key_word(key), |candidate| {
                f(i, candidate);
            });
        }
    }

    /// Whether a live run covers every row of `file`: a reader may then take
    /// the view's candidates as the file's complete answer. A file not covered
    /// must be read in full. A paged run's files are not counted here but in
    /// [`Self::covers_paged`].
    #[must_use]
    pub fn covers(&self, file: &str) -> bool {
        self.layers.covered.contains(file)
    }

    /// Number of runs a lookup probes.
    #[must_use]
    pub fn runs(&self) -> usize {
        self.layers.runs.len()
    }

    /// The view's runs, for persisting them.
    #[must_use]
    pub fn run_list(&self) -> Vec<Arc<IndexRun>> {
        self.layers
            .runs
            .iter()
            .map(|entry| Arc::clone(&entry.run))
            .collect()
    }

    /// Heap bytes of the runs, resident and paged, and the filter over the
    /// resident ones' keys, without the pages loaded for a lookup. The filter counts
    /// at the size a rebuild over these runs would give it when that is larger, so
    /// a caller that sets memory aside for the runs has it for the rebuild too.
    #[must_use]
    pub fn run_heap_bytes(&self) -> usize {
        // With no run, the filter is the empty one a new index starts with.
        let filter = if self.layers.runs.is_empty() {
            0
        } else {
            let keys = self.layers.runs.iter().map(|entry| entry.run.keys()).sum();
            self.layers
                .filter
                .filter
                .memory_usage_bytes()
                .max(SplitBlockBloomFilter::memory_usage_bytes_for(keys))
        };
        self.layers
            .runs
            .iter()
            .map(|entry| entry.run.heap_bytes())
            .sum::<usize>()
            + filter
            + self
                .layers
                .paged
                .iter()
                .map(|entry| entry.run.heap_bytes() + size_of_val(&*entry.files))
                .sum::<usize>()
    }
}

/// The filter [`TieredIndex::prefill`] inserted a publication's keys into,
/// handed to [`TieredIndex::publish_prefilled`] or
/// [`TieredIndex::publish_visible_prefilled`] so they skip inserting the keys
/// again when that filter is still the one the index uses.
#[derive(Debug)]
pub struct Prefilled {
    filter: PreparedFilter,
}

#[derive(Debug)]
enum PreparedFilter {
    // Identity survives without retaining the filter's allocation after a swap.
    Existing(Weak<TableFilter>),
    New(Arc<TableFilter>),
}

/// Loaded runs and the filter prepared for their publication.
#[derive(Debug)]
pub struct PreparedFollowed {
    runs: Vec<IndexRun>,
    prefilled: Prefilled,
}

/// An index over one key of one table, layered by its storage tiers. See the
/// module docs.
#[derive(Debug)]
pub struct TieredIndex {
    encoder: Arc<KeyEncoder>,
    layers: ArcSwap<Layers>,
    /// Serializes the read-modify-write of `layers` by `publish` and the swap
    /// at the end of `merge_step`.
    swap: Mutex<()>,
    /// One merge at a time, and what the last one that was not made counted.
    merging: Mutex<Planned>,
}

impl TieredIndex {
    /// An empty index over `encoder`'s keys.
    #[must_use]
    pub fn new(encoder: KeyEncoder) -> Self {
        Self {
            encoder: Arc::new(encoder),
            layers: ArcSwap::from_pointee(Layers::new(
                Vec::new(),
                Vec::new(),
                Arc::new(TableFilter::empty()),
            )),
            swap: Mutex::new(()),
            merging: Mutex::new(Planned::default()),
        }
    }

    /// The key encoding.
    #[must_use]
    pub fn encoder(&self) -> &KeyEncoder {
        &self.encoder
    }

    /// A consistent view for many lookups (a scan). Taking one clones a
    /// shared reference count; for a single lookup, [`Self::candidates`]
    /// borrows the current layers without writing shared memory.
    #[must_use]
    pub fn view(&self) -> IndexView {
        IndexView {
            layers: self.layers.load_full(),
            encoder: Arc::clone(&self.encoder),
        }
    }

    /// Call `f` with every candidate row for the encoded `key` in the current
    /// layers, as [`IndexView::candidates`] does.
    pub fn candidates(&self, key: &[u8], f: impl FnMut(Candidate<'_>)) {
        let layers = self.layers.load();
        IndexView::candidates_in(&layers, self.encoder.key_word(key), f);
    }

    /// Insert `add`'s keys into the filter readers use now, ahead of a
    /// publication of `add`, without taking the lock a publication holds. A
    /// Bloom filter answers only "maybe" for a key it holds, so a key inserted
    /// early, or one of a run the publication then drops, costs at most a false
    /// positive. Inserting a large run's keys (a compaction's run covers
    /// millions) under that lock instead holds every other publication, and
    /// every reader waiting on whatever its caller holds alongside, for as long.
    /// Pass the result to [`Self::publish_prefilled`] or
    /// [`Self::publish_visible_prefilled`]; if the filter has been replaced in
    /// the meantime they insert the keys into the new one.
    #[must_use]
    pub fn prefill(&self, add: &[IndexRun]) -> Prefilled {
        let filter = Arc::clone(&self.layers.load().filter);
        let encoding = self.encoder.word_identity();
        for run in add.iter().filter(|run| run.encoding == encoding) {
            filter.insert_run(run);
        }
        Prefilled {
            filter: PreparedFilter::Existing(Arc::downgrade(&filter)),
        }
    }

    /// Prepare the table filter for a replica's loaded runs. If a current run
    /// has a file in the target listing, extend the current filter off-lock.
    /// Otherwise size a fresh filter for the loaded runs, whose publication
    /// reservation already accounts for it.
    #[must_use]
    pub fn prepare_followed(
        &self,
        mut runs: Vec<IndexRun>,
        live: &HashSet<&str>,
    ) -> PreparedFollowed {
        let encoding = self.encoder.word_identity();
        runs.retain(|run| run.encoding == encoding);
        let current = self.layers.load_full();
        let filter = if current.runs.iter().any(|entry| {
            entry
                .run
                .files
                .iter()
                .any(|file| live.contains(file.as_ref()))
        }) {
            let filter = Arc::clone(&current.filter);
            drop(current);
            for run in &runs {
                filter.insert_run(run);
            }
            PreparedFilter::Existing(Arc::downgrade(&filter))
        } else {
            drop(current);
            PreparedFilter::New(Arc::new(TableFilter::of_runs(runs.iter())))
        };
        PreparedFollowed {
            runs,
            prefilled: Prefilled { filter },
        }
    }

    /// Make a write visible to the index: add the runs it produced and retire
    /// the files in `retired`, dropping each run once all its files are. One
    /// atomic swap: call it where the write becomes visible.
    pub fn publish(&self, add: Vec<IndexRun>, retired: &[&str]) {
        self.publish_retiring(add.into_iter().map(Arc::new).collect(), retired, None);
    }

    /// [`Self::publish`] of runs whose keys [`Self::prefill`] inserted.
    pub fn publish_prefilled(&self, add: Vec<IndexRun>, retired: &[&str], prefilled: &Prefilled) {
        self.publish_shared_prefilled(add.into_iter().map(Arc::new).collect(), retired, prefilled);
    }

    /// Publish shared runs, which a pending data commit may also hold.
    pub fn publish_shared_prefilled(
        &self,
        add: Vec<Arc<IndexRun>>,
        retired: &[&str],
        prefilled: &Prefilled,
    ) {
        self.publish_retiring(add, retired, Some(prefilled));
    }

    fn publish_retiring(
        &self,
        add: Vec<Arc<IndexRun>>,
        retired: &[&str],
        prefilled: Option<&Prefilled>,
    ) {
        let retired: HashSet<&str> = retired.iter().copied().collect();
        self.publish_runs(
            add,
            |file, state| {
                if retired.contains(file) {
                    FileState::Retired
                } else {
                    state
                }
            },
            |_| FileState::Pending(0),
            |_| true,
            false,
            prefilled,
        );
    }

    /// [`Self::publish`] for runs over files that are already visible, where
    /// `live` is the complete file set a reader can see now. Each file is
    /// marked seen, so a later [`Self::reconcile`] retires it once it leaves
    /// the set, and a file already gone from `live` (compacted or replaced
    /// between its write and this call) is retired at once instead of being
    /// covered forever. A run none of whose files is live is dropped.
    pub fn publish_visible(&self, add: Vec<IndexRun>, live: &HashSet<&str>) {
        self.publish_visible_runs(add, live, false, None);
    }

    /// [`Self::publish_visible`] of runs whose keys [`Self::prefill`] inserted.
    pub fn publish_visible_prefilled(
        &self,
        add: Vec<IndexRun>,
        live: &HashSet<&str>,
        prefilled: &Prefilled,
    ) {
        self.publish_visible_runs(add, live, false, Some(prefilled));
    }

    /// Keep an existing owner's postings for each already-covered file, and
    /// admit the new run only for its remaining live files.
    pub fn publish_followed(&self, add: Vec<IndexRun>, live: &HashSet<&str>) {
        self.publish_visible_runs(add, live, true, None);
    }

    /// Publish the prepared runs after reconciling the target listing. A
    /// concurrently replaced filter may need the ordinary insertion path.
    pub fn publish_prepared_followed(&self, prepared: PreparedFollowed, live: &HashSet<&str>) {
        self.publish_visible_runs(prepared.runs, live, true, Some(&prepared.prefilled));
    }

    fn publish_visible_runs(
        &self,
        add: Vec<IndexRun>,
        live: &HashSet<&str>,
        keep_existing_coverage: bool,
        prefilled: Option<&Prefilled>,
    ) {
        self.publish_runs(
            add.into_iter().map(Arc::new).collect(),
            |_, state| state,
            |file| {
                if live.contains(file) {
                    FileState::Seen
                } else {
                    FileState::Retired
                }
            },
            any_live,
            keep_existing_coverage,
            prefilled,
        );
    }

    /// Publishes `add` in one swap: each published file's state becomes
    /// `retire(file, state)`, dropping a published run none of whose files
    /// stays live, and each new file starts in `initial(file)`. A new run is
    /// added when `admit` accepts its files' states, it holds this index's
    /// words ([`IndexRun::encoding`]), and none of its files is already
    /// covered by a live run (including one added before it in `add`): each
    /// live file is covered by one run, so a lookup returns each of its rows
    /// once. A followed run can contribute only files without an existing
    /// owner. Other publications reject overlapping runs as a whole, and
    /// files no other run covers are read in full.
    fn publish_runs(
        &self,
        add: Vec<Arc<IndexRun>>,
        retire: impl Fn(&str, FileState) -> FileState,
        initial: impl Fn(&str) -> FileState,
        admit: impl Fn(&[FileState]) -> bool,
        keep_existing_coverage: bool,
        prefilled: Option<&Prefilled>,
    ) {
        let _swap = self.swap.lock();
        let current = self.layers.load_full();
        let (mut runs, _) = transition_runs(&current.runs, &retire);
        let (paged, _) = transition_runs(&current.paged, &retire);
        let encoding = self.encoder.word_identity();
        let mut covered = live_files(&runs);
        covered.extend(live_files(&paged));
        let mut admitted: Vec<(Arc<IndexRun>, Arc<[FileState]>)> = Vec::with_capacity(add.len());
        for run in add.into_iter().filter(|run| run.encoding == encoding) {
            let mut overlaps = false;
            let states: Arc<[FileState]> = run
                .files
                .iter()
                .map(|file| {
                    let state = initial(file);
                    if state.is_live() && covered.contains(file) {
                        overlaps = true;
                        if keep_existing_coverage {
                            return FileState::Retired;
                        }
                    }
                    state
                })
                .collect();
            if (overlaps && !keep_existing_coverage) || !admit(&states) {
                continue;
            }
            covered.extend(
                run.files
                    .iter()
                    .zip(states.iter())
                    .filter(|&(_, state)| state.is_live())
                    .map(|(file, _)| Arc::clone(file)),
            );
            admitted.push((run, states));
        }
        let (add, states): (Vec<Arc<IndexRun>>, Vec<Arc<[FileState]>>) =
            admitted.into_iter().unzip();
        // Into the filter before the runs are visible, so no reader sees a
        // run whose keys the filter rejects.
        let filter = Layers::filter_after_publish(&current.filter, &runs, &add, prefilled);
        runs.reserve(add.len());
        runs.extend(
            add.into_iter()
                .zip(states)
                .map(|(run, files)| RunEntry { run, files }),
        );
        self.layers
            .store(Arc::new(Layers::new(runs, paged, filter)));
    }

    /// Whether the index's filter is due for a rebuild, so
    /// [`Self::rebuild_overfull_filter`] has work to do: it holds more than
    /// twice the distinct keys it was sized for, or more than twice the keys
    /// the live runs hold, so most of it is keys of retired runs.
    #[must_use]
    pub fn filter_overfull(&self) -> bool {
        let layers = self.layers.load();
        layers.filter.needs_rebuild(&layers.runs)
    }

    /// Rebuild the filter over the live runs' keys if it is due for a rebuild
    /// ([`Self::filter_overfull`]), as
    /// [`Self::merge_step`] does first. Returns whether it rebuilt. Meant for a
    /// background task: it reads every run.
    pub fn rebuild_overfull_filter(&self) -> bool {
        let _planned = self.merging.lock();
        self.refilter()
    }

    /// Rebuild the filter over every run's keys when it is overfull. The
    /// rebuild reads a snapshot of the runs; runs published meanwhile went
    /// into the old filter only, so they are added to the new one under the
    /// swap lock, before it becomes visible. Called with `merging` held, so
    /// no merge replaces runs meanwhile.
    fn refilter(&self) -> bool {
        let snapshot = self.layers.load_full();
        if !snapshot.filter.needs_rebuild(&snapshot.runs) {
            return false;
        }
        let rebuilt = TableFilter::of_runs(snapshot.runs.iter().map(|entry| &*entry.run));
        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        for entry in &now.runs {
            if !snapshot
                .runs
                .iter()
                .any(|seen| Arc::ptr_eq(&seen.run, &entry.run))
            {
                rebuilt.insert_run(&entry.run);
            }
        }
        self.layers.store(Arc::new(Layers::new(
            now.runs.clone(),
            now.paged.clone(),
            Arc::new(rebuilt),
        )));
        true
    }

    /// Merge [`MERGE_FANOUT`] runs of one size tier into one, if a tier has
    /// that many; when no merge is made, rewrite alone a run at least a quarter
    /// of whose rows are of retired files, without them; and first rebuild the filter
    /// over every run's keys if it is overfull. Returns whether it did any of
    /// them. Meant for a background task.
    ///
    /// # Errors
    ///
    /// When the merged run cannot be built.
    pub fn merge_step(&self) -> Result<bool> {
        self.merge_step_within(&mut Unlimited)
    }

    /// [`Self::merge_step`], for a caller that accounts for memory: a merge
    /// or a rewrite is made only if `budget` reserves the new run's bytes,
    /// which are counted first. When `budget` has no room for the merge that
    /// is due, the rewrite is what it is asked for next: it takes less, and
    /// what it frees may be the room the merge needs. When neither is made
    /// the runs stay as they are and the step reports only whether it rebuilt
    /// the filter; the counts are kept, so asking again for the same merge
    /// does not read its sources again.
    ///
    /// # Errors
    ///
    /// When the merged run cannot be built.
    pub fn merge_step_within(&self, budget: &mut impl MergeBudget) -> Result<bool> {
        let mut planned = self.merging.lock();
        let refiltered = self.refilter();
        let current = self.layers.load_full();
        count_retired(&current.runs);
        if let Some(picked) = pick_merge_within(&current.runs, budget.largest())
            && self.merge_picked(&current, &picked, budget, &mut planned.merge)?
        {
            return Ok(true);
        }
        // No merge was made: none is due, or the budget has no room for one.
        if let Some(run) = pick_rewrite(&current.runs)
            && self.merge_picked(&current, &[run], budget, &mut planned.rewrite)?
        {
            return Ok(true);
        }
        Ok(refiltered)
    }

    /// Whether [`Self::merge_step_within`] has runs to merge for a budget
    /// whose [`MergeBudget::largest`] is `largest`: some size tier holds
    /// [`MERGE_FANOUT`] runs, the smallest of them keep about no more than
    /// that between them, and their merge has not been counted, since they
    /// last changed, and found to make a larger run. Also while a run that was
    /// read back has lost a file and has not been counted: the step counts it,
    /// and only then is it known which runs a merge would take.
    #[must_use]
    pub fn merge_due(&self, largest: usize) -> bool {
        let current = self.layers.load();
        // A run read back that has since lost a file is counted by the step,
        // which reads it; until then the step is due, to find out.
        if !all_weighed(&current.runs) {
            return true;
        }
        let Some(picked) = pick_merge_within(&current.runs, largest) else {
            return false;
        };
        // A step in flight holds the plan: it is deciding this very merge.
        let Some(planned) = self.merging.try_lock() else {
            return true;
        };
        let sources: Vec<&RunEntry> = picked.iter().map(|&i| &current.runs[i]).collect();
        // Counted since its runs last changed and found over the bound, the
        // merge is not due until one of them changes.
        !planned
            .merge
            .as_ref()
            .is_some_and(|counted| counted.bytes > largest && counted.is_of(&sources))
    }

    /// Whether at least a quarter of some run's rows are of retired files,
    /// so that [`Self::rewrite_step_within`] has a run to rewrite, or a run
    /// that was read back has lost a file and has not been counted, so that
    /// the step has to count it to know.
    #[must_use]
    pub fn rewrite_due(&self) -> bool {
        let current = self.layers.load();
        // As in [`Self::merge_due`]: the step counts a run read back.
        !all_weighed(&current.runs) || pick_rewrite(&current.runs).is_some()
    }

    /// Rewrite alone, without the rows of its retired files, the run that
    /// has lost at least a quarter of its rows and gives the most back, if
    /// `budget` reserves the new run's bytes. Returns whether it did. Meant for a
    /// background task, between the merges [`Self::merge_step_within`] makes.
    ///
    /// # Errors
    ///
    /// When the rewritten run cannot be built.
    pub fn rewrite_step_within(&self, budget: &mut impl MergeBudget) -> Result<bool> {
        let mut planned = self.merging.lock();
        let current = self.layers.load_full();
        count_retired(&current.runs);
        match pick_rewrite(&current.runs) {
            Some(run) => self.merge_picked(&current, &[run], budget, &mut planned.rewrite),
            None => Ok(false),
        }
    }

    /// Merge every run into one, in a single pass. Returns whether it merged
    /// anything: false when there is at most one run.
    ///
    /// # Errors
    ///
    /// When the merged run cannot be built.
    pub fn merge_all(&self) -> Result<bool> {
        let _planned = self.merging.lock();
        self.refilter();
        let current = self.layers.load_full();
        if current.runs.len() < 2 {
            return Ok(false);
        }
        let picked: Vec<usize> = (0..current.runs.len()).collect();
        self.merge_picked(&current, &picked, &mut Unlimited, &mut None)
    }

    /// Merges `current`'s runs `picked` into one and swaps it in, unless
    /// `budget` does not reserve the merged run's bytes: its count is then
    /// left in `counted`, where the count of the same runs is taken from
    /// instead of reading them. Nor when the runs changed meanwhile so that the
    /// merged one does not stand for them ([`outdated`]). Returns whether it merged. The caller holds
    /// `merging`.
    fn merge_picked(
        &self,
        current: &Layers,
        picked: &[usize],
        budget: &mut impl MergeBudget,
        counted: &mut Option<Counted>,
    ) -> Result<bool> {
        let sources: Vec<&RunEntry> = picked.iter().map(|&i| &current.runs[i]).collect();
        let plan = MergePlan::new(&sources)?;
        // A count of other runs is left where it is: while the runs of a
        // tier are over the bound, the merges of the tiers below go on, and
        // none of them changes what those runs make.
        let size = match counted.take_if(|counted| counted.is_of(&sources)) {
            Some(counted) => counted.size,
            None => plan.size()?,
        };
        let bytes = size.heap_bytes(&plan.files);
        // The runs were picked by an estimate of what they keep. Counted,
        // the run they make is known: a merge over the bound is not made,
        // and its count is kept so that it is not counted again while its
        // runs stay as they are. The budget is not asked.
        let over = picked.len() > 1 && bytes > budget.largest();
        if over || !budget.reserve(bytes) {
            *counted = Some(Counted::of(&sources, size, bytes));
            return Ok(false);
        }
        let merged = plan.write(self.encoder.word_identity(), &size)?;

        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        // The merged run's files (the sources' files live when the merge
        // started, in source order), as live as the sources are now: a source
        // dropped meanwhile had all its files retired.
        let mut states: Vec<FileState> = Vec::with_capacity(merged.files.len());
        for source in &sources {
            let now_states = now
                .runs
                .iter()
                .find(|entry| Arc::ptr_eq(&entry.run, &source.run))
                .map(|entry| &entry.files);
            if outdated(source, now_states, &now) {
                return Ok(false);
            }
            for (at, then) in source.files.iter().enumerate() {
                if then.is_live() {
                    states.push(
                        now_states
                            .and_then(|states| states.get(at).copied())
                            .unwrap_or(FileState::Retired),
                    );
                }
            }
        }
        let mut runs: Vec<RunEntry> = now
            .runs
            .iter()
            .filter(|entry| {
                !sources
                    .iter()
                    .any(|source| Arc::ptr_eq(&entry.run, &source.run))
            })
            .cloned()
            .collect();
        if any_live(&states) {
            runs.push(RunEntry {
                run: Arc::new(merged),
                files: states.into(),
            });
        }
        // The merged run's keys are its sources', already in the filter.
        self.layers.store(Arc::new(Layers::new(
            runs,
            now.paged.clone(),
            Arc::clone(&now.filter),
        )));
        Ok(true)
    }

    /// Reconcile a committed replica listing. A retained run may already
    /// contain a file that became visible in this revision. Its postings can
    /// become active if no other run owns that file.
    pub fn reconcile_followed(&self, live: &HashSet<&str>) -> bool {
        let _swap = self.swap.lock();
        let current = self.layers.load_full();
        let mut newly_covered = HashSet::new();
        let mut next = |file: &str, state: FileState| {
            let Some(&name) = live.get(file) else {
                return FileState::Retired;
            };
            if state.is_live()
                || (!current.covered.contains(file)
                    && !current.paged_covered.contains(file)
                    && newly_covered.insert(name))
            {
                FileState::Seen
            } else {
                FileState::Retired
            }
        };
        let (runs, runs_changed) = transition_runs(&current.runs, &mut next);
        let (paged, paged_changed) = transition_runs(&current.paged, &mut next);
        let changed = runs_changed || paged_changed;
        if changed {
            self.layers.store(Arc::new(Layers::new(
                runs,
                paged,
                Arc::clone(&current.filter),
            )));
        }
        changed
    }

    /// Records that a reader can see the files of `live`, without counting a
    /// reconcile against those it cannot see yet.
    pub fn mark_seen(&self, live: &HashSet<&str>) {
        let _swap = self.swap.lock();
        let current = self.layers.load_full();
        let mut seen = |file: &str, state: FileState| {
            if matches!(state, FileState::Pending(_)) && live.contains(file) {
                FileState::Seen
            } else {
                state
            }
        };
        let (runs, runs_changed) = transition_runs(&current.runs, &mut seen);
        let (paged, paged_changed) = transition_runs(&current.paged, &mut seen);
        if runs_changed || paged_changed {
            self.layers.store(Arc::new(Layers::new(
                runs,
                paged,
                Arc::clone(&current.filter),
            )));
        }
    }

    /// Bring the index in line with `live`, the complete set of files a
    /// reader can now see: a file seen live by an earlier call and missing
    /// from this one is retired (a refresh, compaction or promotion replaced
    /// it), and a run is dropped once all its files are. A file not yet seen
    /// is kept, since its write may not be visible yet, for up to
    /// [`UNSEEN_GRACE`] calls. Call it once per distinct file set: every call
    /// counts toward the grace. Returns the number of files retired.
    pub fn reconcile(&self, live: &HashSet<&str>) -> usize {
        let _swap = self.swap.lock();
        let current = self.layers.load_full();
        let mut retired = 0;
        let mut advance = |file: &str, state: FileState| {
            let next = state.reconciled(live.contains(file));
            if state.is_live() && !next.is_live() {
                retired += 1;
            }
            next
        };
        let (runs, runs_changed) = transition_runs(&current.runs, &mut advance);
        let (paged, paged_changed) = transition_runs(&current.paged, &mut advance);
        if runs_changed || paged_changed {
            self.layers.store(Arc::new(Layers::new(
                runs,
                paged,
                Arc::clone(&current.filter),
            )));
        }
        retired
    }
}

#[cfg(test)]
mod tests;
