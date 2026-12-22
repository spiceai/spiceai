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

//! An immutable inverted index over one Vortex column and a set of physical files.
//!
//! The header prefix and the row lengths are little-endian u64 words. Every other integer
//! is an unsigned LEB128 varint. Strings are a varint byte length followed by UTF-8. There
//! is no padding.
//!
//! | Section | Encoding |
//! |---|---|
//! | Header prefix | encoding, header bytes (including this prefix) |
//! | Sizes | postings bytes |
//! | Files | count, then (table-relative object path, physical row count) |
//! | Dictionary index | term count, block count, blocks bytes, then per block (first term, block offset in blocks, postings offset in postings) |
//! | Dictionary blocks | up to [`DICTIONARY_BLOCK_TERMS`] terms each: (shared prefix bytes with the previous term in the block, suffix, listing count, [(file ID delta, listing bytes)]) |
//! | Postings | one varint stream per (term, file): row delta, term frequency, position deltas; ordered by term, then file ID |
//! | Row lengths | one UTF-8 byte length per physical row, in file and row order |
//!
//! A listing's offset is implied: listings are contiguous in dictionary order. The first
//! file ID of a term is stored as is, then each as the delta from the previous one. A
//! reader keeps the small dictionary index in memory and decodes only the blocks that can
//! hold the terms it looks up.
//!
//! File paths and terms sort by UTF-8 bytes. File IDs, physical row numbers,
//! and analyzer positions are zero-based. Preserve analyzer position gaps.
//! Null and empty fields have length zero and no terms. A nonempty field may
//! produce no terms. External deletion vectors do not change the row numbers,
//! counts, or payload of an immutable run.

#![deny(missing_docs)]

pub mod query;

use std::collections::HashMap;
use std::ops::{Bound, ControlFlow, Range};

use object_store::path::Path;
use snafu::{OptionExt, Snafu, ensure};

/// Identifier of the binary encoding specified by this module.
pub const ENCODING_V1: u64 = 1;
/// Encoding version 2: each posting list is a varint stream of row deltas, frequencies and
/// position deltas, with no separate positions section.
pub const ENCODING_V2: u64 = 2;
/// Encoding version 3: varint header with a block dictionary of front-coded terms, so a
/// reader can look up terms without decoding the whole dictionary.
pub const ENCODING_V3: u64 = 3;
/// Terms per dictionary block. A lookup decodes at most one block.
pub const DICTIONARY_BLOCK_TERMS: usize = 32;
const WORD: u64 = 8;
const PREFIX_BYTES: u64 = 2 * WORD;
const INDEX_DIR: &str = "_fts_index";

/// The column and analyzer that give a run's terms and positions their meaning.
pub struct FullTextColumn<'a> {
    /// Name of the column as stored in Vortex.
    pub name: &'a str,
    /// Stable identity of the analysis pipeline, including its version and options.
    pub analyzer: &'a str,
}

impl FullTextColumn<'_> {
    /// Metastore key for runs interchangeable under this column and analyzer.
    #[must_use]
    pub fn index_key(&self) -> String {
        let mut digest = blake3::Hasher::new();
        digest.update(b"cayenne:full-text-index");
        digest.update(&ENCODING_V3.to_le_bytes());
        digest.update(&(self.name.len() as u64).to_le_bytes());
        digest.update(self.name.as_bytes());
        digest.update(self.analyzer.as_bytes());
        format!("fts-v3-{}", digest.finalize().to_hex())
    }
}

/// Object-store path of a full-text run under a table's storage root.
#[must_use]
pub fn object_path(table_root: &Path, index_key: &str, run_name: &str) -> Path {
    table_root
        .clone()
        .join(INDEX_DIR)
        .join(index_key)
        .join(run_name)
}

/// An analyzed token from the indexed column.
pub struct Token<'a> {
    /// UTF-8 term emitted by the analyzer.
    pub term: &'a str,
    /// Row-relative analyzer position.
    pub position: u64,
}

/// Analysis of a single physical row's indexed column.
pub struct IndexedRow<'a> {
    /// UTF-8 byte length of the input, zero for null.
    pub byte_len: u64,
    /// Tokens emitted by the analyzer, in strictly increasing position order
    /// for each term.
    pub tokens: &'a [Token<'a>],
}

/// Rows of the indexed column from one physical Vortex file.
pub struct IndexedFile<'a> {
    /// Table-relative object path, identical to the physical file's manifest key
    /// relative to the table root.
    pub name: &'a str,
    /// One entry per physical row in Vortex order.
    pub rows: &'a [IndexedRow<'a>],
}

/// A complete encoded run and its physical row count.
pub struct EncodedRun {
    /// Bytes of the immutable run.
    pub bytes: Vec<u8>,
    /// Number of physical rows covered by the run.
    pub row_count: u64,
}

impl EncodedRun {
    /// Object name derived from the encoded bytes.
    #[must_use]
    pub fn run_name(&self) -> String {
        format!("{}.fts", blake3::hash(&self.bytes).to_hex())
    }
}

/// A failure to encode or read an index run.
#[derive(Debug, Snafu, PartialEq, Eq)]
pub enum Error {
    /// The encoding is unknown to this implementation.
    #[snafu(display("Unsupported full-text index run encoding {encoding}"))]
    UnsupportedEncoding {
        /// Value in the run prefix.
        encoding: u64,
    },
    /// The run or an input to the encoder violates the format.
    #[snafu(display("Invalid full-text index run: {reason}"))]
    InvalidRun {
        /// Which invariant was violated.
        reason: &'static str,
    },
    /// The encoded size cannot be represented.
    #[snafu(display("Full-text index run size overflow"))]
    SizeOverflow,
    /// A lookup needed a dictionary block that the caller did not load.
    #[snafu(display("Dictionary block {block} is not loaded"))]
    BlockNotLoaded {
        /// Index of the block.
        block: usize,
    },
}

/// Result of a full-text index run format operation.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Encode the indexed column of the supplied files in canonical order.
///
/// # Errors
/// Returns an error for duplicate or invalid file paths, invalid token data,
/// or a run whose size cannot be represented.
pub fn encode_run(files: &[IndexedFile<'_>]) -> Result<EncodedRun> {
    let mut builder = RunBuilder::default();
    for file in files {
        builder.start_file(file.name)?;
        for row in file.rows {
            for token in row.tokens {
                builder.add_token(token.term, token.position)?;
            }
            builder.end_row(row.byte_len)?;
        }
    }
    builder.finish()
}

/// Builds a run one row at a time, so a caller never holds every token of a snapshot at once.
/// Each term's posting list per file is kept already encoded (the varint stream of
/// [`ENCODING_V3`]), so the builder holds about as many bytes as the run's postings.
/// [`Self::finish`] writes the same bytes as [`encode_run`] for the same input.
#[derive(Default)]
pub struct RunBuilder {
    /// Files in the order they were started.
    files: Vec<BuilderFile>,
    /// Term id by term.
    ids: HashMap<Box<str>, usize>,
    /// Terms by id.
    terms: Vec<BuilderTerm>,
    /// The current row's tokens as (term id, position), flushed by [`Self::end_row`].
    row: Vec<(usize, u64)>,
    /// Bytes of encoded postings held.
    postings_bytes: usize,
}

struct BuilderFile {
    name: String,
    /// UTF-8 byte length of each row.
    row_lengths: Vec<u64>,
}

struct BuilderTerm {
    term: Box<str>,
    /// One posting list per file with the term, in the order the files were started.
    lists: Vec<TermFile>,
}

/// One term's encoded postings in one file.
struct TermFile {
    /// Index into [`RunBuilder::files`].
    file: usize,
    /// The last row written, for the next row delta.
    last_row: u64,
    bytes: Vec<u8>,
}

impl RunBuilder {
    /// Start the next file. Its rows follow, in Vortex order.
    ///
    /// # Errors
    /// Returns an error for an invalid table-relative path.
    pub fn start_file(&mut self, name: &str) -> Result<()> {
        validate_file_name(name)?;
        self.files.push(BuilderFile {
            name: name.to_owned(),
            row_lengths: Vec::new(),
        });
        self.row.clear();
        Ok(())
    }

    /// Add a token of the current row. Positions of one term in a row must increase.
    ///
    /// # Errors
    /// Returns an error for an empty term or a token before any file.
    pub fn add_token(&mut self, term: &str, position: u64) -> Result<()> {
        ensure!(
            !term.is_empty(),
            InvalidRunSnafu {
                reason: "empty term"
            }
        );
        ensure!(
            !self.files.is_empty(),
            InvalidRunSnafu {
                reason: "token before any file"
            }
        );
        let id = match self.ids.get(term) {
            Some(&id) => id,
            None => {
                let id = self.terms.len();
                self.ids.insert(term.into(), id);
                self.terms.push(BuilderTerm {
                    term: term.into(),
                    lists: Vec::new(),
                });
                id
            }
        };
        self.row.push((id, position));
        Ok(())
    }

    /// End the current row: `byte_len` is the UTF-8 byte length of its value, zero for null.
    ///
    /// # Errors
    /// Returns an error for a row before any file, tokens in a zero-length field, or a term
    /// whose positions in the row do not increase.
    pub fn end_row(&mut self, byte_len: u64) -> Result<()> {
        ensure!(
            byte_len > 0 || self.row.is_empty(),
            InvalidRunSnafu {
                reason: "tokens in a zero-length field"
            }
        );
        let file = self.files.len().checked_sub(1).context(InvalidRunSnafu {
            reason: "row before any file",
        })?;
        let row = self.files[file].row_lengths.len() as u64;
        // Tokens arrive in position order; a stable sort groups them by term in that order.
        self.row.sort_by_key(|&(id, _)| id);
        let mut tokens = self.row.as_slice();
        while let Some(&(id, _)) = tokens.first() {
            let count = tokens.iter().take_while(|&&(other, _)| other == id).count();
            let (group, rest) = tokens.split_at(count);
            tokens = rest;
            ensure!(
                group.windows(2).all(|pair| pair[0].1 < pair[1].1),
                InvalidRunSnafu {
                    reason: "positions for a row and term must increase"
                }
            );
            let lists = &mut self.terms[id].lists;
            let list = match lists.last_mut() {
                Some(list) if list.file == file => list,
                _ => {
                    lists.push(TermFile {
                        file,
                        last_row: 0,
                        bytes: Vec::new(),
                    });
                    lists.last_mut().context(InvalidRunSnafu {
                        reason: "missing posting list",
                    })?
                }
            };
            let before = list.bytes.len();
            let delta = if list.bytes.is_empty() {
                row
            } else {
                row - list.last_row
            };
            write_varint(&mut list.bytes, delta);
            list.last_row = row;
            write_varint(&mut list.bytes, group.len() as u64);
            let mut previous = None;
            for &(_, position) in group {
                write_varint(
                    &mut list.bytes,
                    previous.map_or(position, |previous| position - previous),
                );
                previous = Some(position);
            }
            self.postings_bytes += list.bytes.len() - before;
        }
        self.row.clear();
        self.files[file].row_lengths.push(byte_len);
        Ok(())
    }

    /// Approximate heap bytes held: encoded postings, terms and row lengths.
    #[must_use]
    pub fn approx_bytes(&self) -> usize {
        self.postings_bytes
            + self
                .terms
                .iter()
                .map(|term| 2 * term.term.len() + 64 + 40 * term.lists.len())
                .sum::<usize>()
            + self
                .files
                .iter()
                .map(|file| 8 * file.row_lengths.len())
                .sum::<usize>()
    }

    /// Move every file of `other` into this builder, naming them `names` in order.
    ///
    /// # Errors
    /// Returns an error when `names` does not name each file of `other`, or a name is invalid.
    pub fn absorb(&mut self, other: RunBuilder, names: &[&str]) -> Result<()> {
        ensure!(
            names.len() == other.files.len() && other.row.is_empty(),
            InvalidRunSnafu {
                reason: "absorbed builder files do not match their names"
            }
        );
        let offset = self.files.len();
        for (file, name) in other.files.into_iter().zip(names) {
            validate_file_name(name)?;
            self.files.push(BuilderFile {
                name: (*name).to_owned(),
                row_lengths: file.row_lengths,
            });
        }
        for term in other.terms {
            let id = match self.ids.get(&term.term) {
                Some(&id) => id,
                None => {
                    let id = self.terms.len();
                    self.ids.insert(term.term.clone(), id);
                    self.terms.push(BuilderTerm {
                        term: term.term,
                        lists: Vec::new(),
                    });
                    id
                }
            };
            self.terms[id]
                .lists
                .extend(term.lists.into_iter().map(|list| TermFile {
                    file: list.file + offset,
                    ..list
                }));
        }
        self.postings_bytes += other.postings_bytes;
        Ok(())
    }

    /// Physical rows added so far.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        self.files
            .iter()
            .map(|file| file.row_lengths.len() as u64)
            .sum()
    }

    /// Encode the run, with files in canonical (path) order.
    ///
    /// # Errors
    /// Returns an error for a duplicate file or a run whose size cannot be represented.
    pub fn finish(self) -> Result<EncodedRun> {
        let mut order: Vec<usize> = (0..self.files.len()).collect();
        order.sort_unstable_by(|&a, &b| self.files[a].name.cmp(&self.files[b].name));
        ensure!(
            order
                .windows(2)
                .all(|pair| self.files[pair[0]].name != self.files[pair[1]].name),
            InvalidRunSnafu {
                reason: "duplicate data file"
            }
        );
        // File ID in the run, by index in `self.files`.
        let mut file_id = vec![0_u64; self.files.len()];
        for (id, &index) in order.iter().enumerate() {
            file_id[index] = id as u64;
        }
        let mut terms = self.terms;
        terms.sort_unstable_by(|a, b| a.term.cmp(&b.term));
        for term in &mut terms {
            term.lists.sort_unstable_by_key(|list| file_id[list.file]);
        }

        let mut row_count = 0;
        let mut files = Vec::new();
        write_varint(&mut files, self.files.len() as u64);
        for &index in &order {
            let file = &self.files[index];
            row_count = add(row_count, file.row_lengths.len() as u64)?;
            write_varint_str(&mut files, &file.name);
            write_varint(&mut files, file.row_lengths.len() as u64);
        }
        let mut blocks = Vec::new();
        let mut block_index = Vec::new();
        let mut postings_bytes = 0_u64;
        let mut previous: &[u8] = &[];
        for (position, term) in terms.iter().enumerate() {
            let term_bytes = term.term.as_bytes();
            let shared = if position % DICTIONARY_BLOCK_TERMS == 0 {
                write_varint_str(&mut block_index, &term.term);
                write_varint(&mut block_index, blocks.len() as u64);
                write_varint(&mut block_index, postings_bytes);
                0
            } else {
                previous
                    .iter()
                    .zip(term_bytes)
                    .take_while(|(a, b)| a == b)
                    .count()
            };
            write_varint(&mut blocks, shared as u64);
            write_varint(&mut blocks, (term_bytes.len() - shared) as u64);
            blocks.extend_from_slice(&term_bytes[shared..]);
            write_varint(&mut blocks, term.lists.len() as u64);
            let mut last_file = 0;
            for (n, list) in term.lists.iter().enumerate() {
                let id = file_id[list.file];
                write_varint(&mut blocks, if n == 0 { id } else { id - last_file });
                write_varint(&mut blocks, list.bytes.len() as u64);
                last_file = id;
                postings_bytes = add(postings_bytes, list.bytes.len() as u64)?;
            }
            previous = term_bytes;
        }
        let mut dictionary = Vec::new();
        write_varint(&mut dictionary, terms.len() as u64);
        write_varint(
            &mut dictionary,
            terms.len().div_ceil(DICTIONARY_BLOCK_TERMS) as u64,
        );
        write_varint(&mut dictionary, blocks.len() as u64);
        dictionary.extend_from_slice(&block_index);

        let mut sizes = Vec::new();
        write_varint(&mut sizes, postings_bytes);
        let header_bytes = add(
            PREFIX_BYTES,
            (sizes.len() + files.len() + dictionary.len() + blocks.len()) as u64,
        )?;
        let row_lengths_start = add(header_bytes, postings_bytes)?;
        let size_bytes = add(row_lengths_start, mul(row_count, WORD)?)?;
        let capacity = usize::try_from(size_bytes)
            .ok()
            .context(SizeOverflowSnafu)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(capacity)
            .ok()
            .context(SizeOverflowSnafu)?;
        write_word(&mut bytes, ENCODING_V3);
        write_word(&mut bytes, header_bytes);
        bytes.extend_from_slice(&sizes);
        bytes.extend_from_slice(&files);
        bytes.extend_from_slice(&dictionary);
        bytes.extend_from_slice(&blocks);
        for term in terms {
            for list in term.lists {
                bytes.extend_from_slice(&list.bytes);
            }
        }
        for &index in &order {
            for &length in &self.files[index].row_lengths {
                write_word(&mut bytes, length);
            }
        }
        debug_assert_eq!(bytes.len(), capacity);
        Ok(EncodedRun { bytes, row_count })
    }
}

fn write_varint(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        bytes.push((value as u8) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

/// Read one LEB128 varint from the front of `bytes`.
///
/// # Errors
/// Returns an error for a truncated or over-long varint.
pub fn read_varint(bytes: &mut &[u8]) -> Result<u64> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = bytes.split_first().context(InvalidRunSnafu {
            reason: "truncated varint",
        })?;
        *bytes = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    InvalidRunSnafu {
        reason: "varint too long",
    }
    .fail()
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right).context(SizeOverflowSnafu)
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right).context(SizeOverflowSnafu)
}

fn write_word(bytes: &mut Vec<u8>, word: u64) {
    bytes.extend_from_slice(&word.to_le_bytes());
}

fn write_varint_str(bytes: &mut Vec<u8>, value: &str) {
    write_varint(bytes, value.len() as u64);
    bytes.extend_from_slice(value.as_bytes());
}

fn validate_file_name(name: &str) -> Result<()> {
    ensure!(
        name.split('/').all(|part| !matches!(part, "" | "." | "..")) && Path::parse(name).is_ok(),
        InvalidRunSnafu {
            reason: "invalid table-relative data file path"
        }
    );
    Ok(())
}

/// A file entry in a decoded header. Its array index is the file ID.
pub struct FileEntry<'a> {
    /// Table-relative data file path.
    pub name: &'a str,
    /// Number of physical rows in the file.
    pub row_count: u64,
    /// Byte range of the file's row lengths.
    pub row_lengths: Range<u64>,
}

/// The posting list for one term in one physical file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostingList {
    /// Index into the header's file array.
    pub file_id: u64,
    /// Byte range of the listing: a varint stream of, per row, the row delta, the
    /// frequency, and the positions as deltas.
    pub bytes: Range<u64>,
}

/// A term and the ranges needed to read its postings.
pub struct TermEntry {
    /// UTF-8 term.
    pub term: String,
    /// File posting lists in file ID order.
    pub listings: Vec<PostingList>,
}

/// Every term of a run, decoded. For lookups, use [`RunHeader`] and a [`Dictionary`].
pub struct Header<'a> {
    /// Physical files in file ID order.
    pub files: Vec<FileEntry<'a>>,
    /// Terms in UTF-8 byte order.
    pub terms: Vec<TermEntry>,
    /// Byte range of the entire postings section.
    pub postings: Range<u64>,
}

/// A run's files and the index of its term dictionary. The dictionary blocks stay in the
/// object; read the ones a lookup needs with [`DictionaryIndex::block_bytes`].
pub struct RunHeader<'a> {
    /// Physical files in file ID order.
    pub files: Vec<FileEntry<'a>>,
    /// The index of the term dictionary.
    pub dictionary: DictionaryIndex,
}

/// One block of a dictionary index.
struct DictionaryBlock {
    /// The block's first term.
    first: Box<str>,
    /// Offset of the block in the blocks section.
    offset: u64,
    /// Absolute offset of the block's first listing.
    postings_start: u64,
}

/// The in-memory index of a run's dictionary blocks.
pub struct DictionaryIndex {
    index: Vec<DictionaryBlock>,
    term_count: u64,
    file_count: u64,
    /// Byte range of the blocks section in the run.
    blocks: Range<u64>,
    /// Byte range of the entire postings section.
    postings: Range<u64>,
}

impl DictionaryIndex {
    /// Number of terms.
    #[must_use]
    pub fn len(&self) -> u64 {
        self.term_count
    }

    /// Whether the dictionary has no terms.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.term_count == 0
    }

    /// Number of blocks.
    #[must_use]
    pub fn block_count(&self) -> usize {
        self.index.len()
    }

    /// Byte range of the entire postings section.
    #[must_use]
    pub fn postings(&self) -> Range<u64> {
        self.postings.clone()
    }

    /// Byte range of the blocks section in the run.
    #[must_use]
    pub fn blocks_section(&self) -> Range<u64> {
        self.blocks.clone()
    }

    /// Byte range of `block` in the run.
    ///
    /// # Panics
    /// Panics if `block` is out of range.
    #[must_use]
    pub fn block_bytes(&self, block: usize) -> Range<u64> {
        let start = self.blocks.start + self.index[block].offset;
        let end = self
            .index
            .get(block + 1)
            .map_or(self.blocks.end, |next| self.blocks.start + next.offset);
        start..end
    }

    /// The blocks that can hold terms between `lower` and `upper`. Bounds compare UTF-8
    /// bytes, as terms sort.
    #[must_use]
    pub fn blocks_between(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Range<usize> {
        let first = match lower {
            Bound::Included(value) | Bound::Excluded(value) => self
                .index
                .partition_point(|block| block.first.as_bytes() <= value)
                .saturating_sub(1),
            Bound::Unbounded => 0,
        };
        let end = match upper {
            Bound::Included(value) => self
                .index
                .partition_point(|block| block.first.as_bytes() <= value),
            Bound::Excluded(value) => self
                .index
                .partition_point(|block| block.first.as_bytes() < value),
            Bound::Unbounded => self.index.len(),
        };
        first..end.max(first)
    }

    /// Bytes this index holds in memory, approximately.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.index
            .iter()
            .map(|block| block.first.len() + std::mem::size_of::<DictionaryBlock>())
            .sum()
    }
}

/// Encoded dictionary blocks that a [`Dictionary`] reads.
pub trait DictionaryBlocks {
    /// The bytes of `block`, if they are loaded.
    fn block(&self, index: &DictionaryIndex, block: usize) -> Option<&[u8]>;
}

/// Every block, as the contiguous blocks section of a run.
pub struct ContiguousBlocks<'a>(pub &'a [u8]);

impl DictionaryBlocks for ContiguousBlocks<'_> {
    fn block(&self, index: &DictionaryIndex, block: usize) -> Option<&[u8]> {
        let range = index.block_bytes(block);
        let start = usize::try_from(range.start - index.blocks.start).ok()?;
        let end = usize::try_from(range.end - index.blocks.start).ok()?;
        self.0.get(start..end)
    }
}

/// A term dictionary: an index and the blocks a caller loaded for its lookups.
pub struct Dictionary<'a, B: ?Sized> {
    /// The dictionary index.
    pub index: &'a DictionaryIndex,
    /// The loaded blocks.
    pub blocks: &'a B,
}

impl<B: DictionaryBlocks + ?Sized> Dictionary<'_, B> {
    /// The posting lists of `term`, if the run has it. Needs the block from
    /// [`DictionaryIndex::blocks_between`] with `term` as both bounds.
    ///
    /// # Errors
    /// Returns an error for a malformed or unloaded dictionary block.
    pub fn get(&self, term: &str) -> Result<Option<Vec<PostingList>>> {
        let mut found = None;
        let bound = Bound::Included(term.as_bytes());
        self.for_each_between(bound, bound, |entry, listings| {
            if entry == term {
                found = Some(listings.to_vec());
            }
            ControlFlow::Break(())
        })?;
        Ok(found)
    }

    /// [`Self::get`] for each of `terms`, in `terms` order. Walks each block once for all
    /// the terms it can hold, where `get` walks a block from its start for every term.
    ///
    /// # Errors
    /// As for [`Self::get`].
    pub fn get_many<S: AsRef<str>>(&self, terms: &[S]) -> Result<Vec<Option<Vec<PostingList>>>> {
        let bytes = |index: usize| terms[index].as_ref().as_bytes();
        let mut order: Vec<usize> = (0..terms.len()).collect();
        order.sort_by(|&a, &b| bytes(a).cmp(bytes(b)));
        let mut found = vec![None; terms.len()];
        let mut next = 0;
        while next < order.len() {
            let first = bytes(order[next]);
            let blocks = self
                .index
                .blocks_between(Bound::Included(first), Bound::Included(first));
            // The terms this block can hold: those before the next block's first term.
            let limit = self
                .index
                .index
                .get(blocks.start + 1)
                .map(|block| block.first.as_bytes());
            let end = next
                + order[next..]
                    .partition_point(|&index| limit.is_none_or(|limit| bytes(index) < limit));
            if blocks.is_empty() {
                // Before the first block: only this term is absent.
                next += 1;
                continue;
            }
            let last = bytes(order[end - 1]);
            let mut cursor = next;
            self.for_each_between(
                Bound::Included(first),
                Bound::Included(last),
                |entry, listings| {
                    let entry = entry.as_bytes();
                    while cursor < end && bytes(order[cursor]) < entry {
                        cursor += 1;
                    }
                    while cursor < end && bytes(order[cursor]) == entry {
                        found[order[cursor]] = Some(listings.to_vec());
                        cursor += 1;
                    }
                    if cursor < end {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(())
                    }
                },
            )?;
            next = end;
        }
        Ok(found)
    }

    /// Call `visit` with each term between `lower` and `upper`, in order, and its posting
    /// lists, until it returns [`ControlFlow::Break`]. Needs the blocks from
    /// [`DictionaryIndex::blocks_between`] with the same bounds.
    ///
    /// # Errors
    /// Returns an error for a malformed or unloaded dictionary block.
    pub fn for_each_between(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        mut visit: impl FnMut(&str, &[PostingList]) -> ControlFlow<()>,
    ) -> Result<()> {
        let index = self.index;
        let mut term = Vec::new();
        let mut listings = Vec::new();
        for block in index.blocks_between(lower, upper) {
            let mut input = self
                .blocks
                .block(index, block)
                .context(BlockNotLoadedSnafu { block })?;
            let mut postings = index.index[block].postings_start;
            let terms = (index.term_count - (block * DICTIONARY_BLOCK_TERMS) as u64)
                .min(DICTIONARY_BLOCK_TERMS as u64);
            for position in 0..terms {
                let shared = usize::try_from(read_varint(&mut input)?)
                    .ok()
                    .context(SizeOverflowSnafu)?;
                let suffix = usize::try_from(read_varint(&mut input)?)
                    .ok()
                    .context(SizeOverflowSnafu)?;
                ensure!(
                    shared <= term.len() && (position > 0 || shared == 0),
                    InvalidRunSnafu {
                        reason: "invalid shared term prefix"
                    }
                );
                let (bytes, rest) = input.split_at_checked(suffix).context(InvalidRunSnafu {
                    reason: "truncated dictionary block",
                })?;
                input = rest;
                // Terms are strictly ascending: after the shared prefix, the new term either
                // extends the previous one or has a greater next byte.
                let previous_next = term.get(shared).copied();
                ensure!(
                    position == 0
                        || bytes
                            .first()
                            .is_some_and(|&next| previous_next.is_none_or(|old| next > old)),
                    InvalidRunSnafu {
                        reason: "terms out of order"
                    }
                );
                term.truncate(shared);
                term.extend_from_slice(bytes);
                let entry = std::str::from_utf8(&term).ok().context(InvalidRunSnafu {
                    reason: "invalid UTF-8 in dictionary",
                })?;
                ensure!(
                    !entry.is_empty() && (position > 0 || entry == &*index.index[block].first),
                    InvalidRunSnafu {
                        reason: "empty term or a block that disagrees with its index"
                    }
                );
                let list_count = read_varint(&mut input)?;
                ensure!(
                    list_count > 0,
                    InvalidRunSnafu {
                        reason: "term without postings"
                    }
                );
                listings.clear();
                let mut file_id = 0_u64;
                for n in 0..list_count {
                    let delta = read_varint(&mut input)?;
                    ensure!(
                        n == 0 || delta > 0,
                        InvalidRunSnafu {
                            reason: "posting lists out of file order"
                        }
                    );
                    file_id = add(file_id, delta)?;
                    let len = read_varint(&mut input)?;
                    let end = add(postings, len)?;
                    ensure!(
                        file_id < index.file_count && len > 0 && end <= index.postings.end,
                        InvalidRunSnafu {
                            reason: "invalid posting list"
                        }
                    );
                    listings.push(PostingList {
                        file_id,
                        bytes: postings..end,
                    });
                    postings = end;
                }
                let below = match lower {
                    Bound::Included(value) => term.as_slice() < value,
                    Bound::Excluded(value) => term.as_slice() <= value,
                    Bound::Unbounded => false,
                };
                let above = match upper {
                    Bound::Included(value) => term.as_slice() > value,
                    Bound::Excluded(value) => term.as_slice() >= value,
                    Bound::Unbounded => false,
                };
                if above {
                    return Ok(());
                }
                if !below && visit(entry, &listings).is_break() {
                    return Ok(());
                }
            }
            let next = index.index.get(block + 1);
            let next_start = next.map_or(index.postings.end, |next| next.postings_start);
            ensure!(
                input.is_empty()
                    && postings == next_start
                    && next.is_none_or(|next| term.as_slice() < next.first.as_bytes()),
                InvalidRunSnafu {
                    reason: "dictionary block size disagrees with its index"
                }
            );
        }
        Ok(())
    }
}

impl<'a> RunHeader<'a> {
    /// Decode the files and the dictionary index, and validate the section boundaries
    /// against the object size. `bytes` starts at the start of the run and holds at least
    /// [`RunHeader::index_end`] bytes. Dictionary blocks are validated as they are read.
    ///
    /// # Errors
    /// Returns an error for truncated or malformed headers and inconsistent section
    /// boundaries.
    pub fn decode(bytes: &'a [u8], object_size: u64) -> Result<Self> {
        let header_bytes = Header::byte_len(bytes, object_size)?;
        let available = bytes
            .len()
            .min(usize::try_from(header_bytes).unwrap_or(usize::MAX));
        let mut input = Input(&bytes[..available]);
        input.take(PREFIX_BYTES)?;
        let postings_bytes = input.varint()?;
        let postings = header_bytes..add(header_bytes, postings_bytes)?;

        let mut files: Vec<FileEntry<'_>> = Vec::new();
        let mut row_lengths = postings.end;
        for _ in 0..input.varint()? {
            let name = input.string()?;
            validate_file_name(name)?;
            ensure!(
                files.last().is_none_or(|file| file.name < name),
                InvalidRunSnafu {
                    reason: "data files out of order"
                }
            );
            let row_count = input.varint()?;
            let end = add(row_lengths, mul(row_count, WORD)?)?;
            files.push(FileEntry {
                name,
                row_count,
                row_lengths: row_lengths..end,
            });
            row_lengths = end;
        }
        ensure!(
            row_lengths == object_size,
            InvalidRunSnafu {
                reason: "row lengths must end at the end of the run"
            }
        );

        let term_count = input.varint()?;
        let block_count = input.varint()?;
        let blocks_len = input.varint()?;
        ensure!(
            block_count == term_count.div_ceil(DICTIONARY_BLOCK_TERMS as u64),
            InvalidRunSnafu {
                reason: "dictionary block count disagrees with its term count"
            }
        );
        let mut index: Vec<DictionaryBlock> = Vec::new();
        for _ in 0..block_count {
            let first = input.string()?;
            let offset = input.varint()?;
            let postings_start = add(postings.start, input.varint()?)?;
            ensure!(
                !first.is_empty()
                    && index.last().is_none_or(|previous| {
                        &*previous.first < first
                            && previous.offset < offset
                            && previous.postings_start < postings_start
                    })
                    && (index.is_empty() == (offset == 0 && postings_start == postings.start))
                    && offset < blocks_len
                    && postings_start < postings.end,
                InvalidRunSnafu {
                    reason: "invalid dictionary index"
                }
            );
            index.push(DictionaryBlock {
                first: first.into(),
                offset,
                postings_start,
            });
        }
        let index_end = (available - input.0.len()) as u64;
        ensure!(
            add(index_end, blocks_len)? == header_bytes && (term_count > 0 || postings_bytes == 0),
            InvalidRunSnafu {
                reason: "invalid header or postings size"
            }
        );
        Ok(Self {
            dictionary: DictionaryIndex {
                index,
                term_count,
                file_count: files.len() as u64,
                blocks: index_end..header_bytes,
                postings,
            },
            files,
        })
    }

    /// The end of the dictionary index, from the first bytes of a run, or `None` when
    /// `bytes` is too short to tell. A reader that has this many bytes can decode the
    /// header without its dictionary blocks.
    ///
    /// # Errors
    /// Returns an error for an unsupported encoding or a malformed prefix.
    pub fn index_end(bytes: &[u8], object_size: u64) -> Result<Option<u64>> {
        let header_bytes = Header::byte_len(bytes, object_size)?;
        let layout = || -> Result<u64> {
            let mut input = Input(bytes);
            input.take(PREFIX_BYTES)?;
            input.varint()?;
            for _ in 0..input.varint()? {
                input.string()?;
                input.varint()?;
            }
            input.varint()?;
            input.varint()?;
            let blocks_len = input.varint()?;
            header_bytes
                .checked_sub(blocks_len)
                .context(InvalidRunSnafu {
                    reason: "dictionary blocks larger than the header",
                })
        };
        match layout() {
            Ok(end) => Ok(Some(end)),
            // Malformed or truncated: decide only once the whole header is here.
            Err(error) if bytes.len() as u64 >= header_bytes => Err(error),
            Err(_) => Ok(None),
        }
    }
}

impl<'a> Header<'a> {
    /// Return the full header size from the first 16 bytes of the object.
    ///
    /// # Errors
    /// Returns an error for an unsupported encoding, a truncated prefix, or a
    /// header size outside the object.
    pub fn byte_len(prefix: &[u8], object_size: u64) -> Result<u64> {
        let mut input = Input(prefix);
        let encoding = input.word()?;
        ensure!(
            encoding == ENCODING_V3,
            UnsupportedEncodingSnafu { encoding }
        );
        let header_bytes = input.word()?;
        ensure!(
            (PREFIX_BYTES + 4..=object_size).contains(&header_bytes),
            InvalidRunSnafu {
                reason: "header size outside the run"
            }
        );
        Ok(header_bytes)
    }

    /// Decode the header, with every term, and validate it against the object size. The
    /// caller validates the contents of the body ranges it reads.
    ///
    /// # Errors
    /// Returns an error for truncated or malformed headers and inconsistent body
    /// section boundaries.
    pub fn decode(bytes: &'a [u8], object_size: u64) -> Result<Self> {
        let RunHeader { files, dictionary } = RunHeader::decode(bytes, object_size)?;
        let section = dictionary.blocks_section();
        let blocks = usize::try_from(section.start)
            .ok()
            .zip(usize::try_from(section.end).ok())
            .and_then(|(start, end)| bytes.get(start..end))
            .context(InvalidRunSnafu {
                reason: "truncated header",
            })?;
        let mut terms = Vec::new();
        let view = Dictionary {
            index: &dictionary,
            blocks: &ContiguousBlocks(blocks),
        };
        view.for_each_between(Bound::Unbounded, Bound::Unbounded, |term, listings| {
            terms.push(TermEntry {
                term: term.to_owned(),
                listings: listings.to_vec(),
            });
            ControlFlow::Continue(())
        })?;
        Ok(Self {
            files,
            terms,
            postings: dictionary.postings(),
        })
    }
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, len: u64) -> Result<&'a [u8]> {
        let len = usize::try_from(len).ok().context(SizeOverflowSnafu)?;
        let (value, remainder) = self.0.split_at_checked(len).context(InvalidRunSnafu {
            reason: "truncated header",
        })?;
        self.0 = remainder;
        Ok(value)
    }

    fn word(&mut self) -> Result<u64> {
        let bytes = self.take(WORD)?;
        let word = <[u8; 8]>::try_from(bytes).ok().context(InvalidRunSnafu {
            reason: "truncated integer",
        })?;
        Ok(u64::from_le_bytes(word))
    }

    fn varint(&mut self) -> Result<u64> {
        read_varint(&mut self.0)
    }

    fn string(&mut self) -> Result<&'a str> {
        let len = self.varint()?;
        std::str::from_utf8(self.take(len)?)
            .ok()
            .context(InvalidRunSnafu {
                reason: "invalid UTF-8 in header",
            })
    }
}

#[cfg(test)]
mod tests;
