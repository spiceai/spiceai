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
//! A run has these sections, in this order:
//!
//! | Section | Encoding |
//! |---|---|
//! | Prefix | u64 encoding, u64 `header_bytes` (the size of every section up to and including the dictionary blocks) |
//! | Sizes | `rows_bytes`, `positions_bytes` |
//! | Files | count, then per file: table-relative path, physical row count, `row_lengths_bytes` |
//! | Dictionary index | `term_count`, `block_count`, `blocks_bytes`, then per block: first term, `block_byte_offset`, `rows_byte_offset`, `positions_byte_offset` |
//! | Dictionary blocks | per block, up to 32 terms: shared prefix bytes, suffix, listing count, then per listing: file ID delta, `posting_count`, `rows_bytes`, `positions_bytes` |
//! | ROWS | one slice per listing (one term in one file), in dictionary order |
//! | POSITIONS | one slice per listing, in the same order |
//! | Row lengths | per file, in file order: the UTF-8 byte length of each physical row, in blocks |
//!
//! Encoding rules:
//!
//! - The two prefix words are little-endian u64. Every other integer in the header and in
//!   the ROWS and POSITIONS slices is an unsigned LEB128 varint, except the bit-packed block
//!   values described below. Strings are a varint byte length, then UTF-8.
//! - Units: a `*_bytes` field is a length in bytes. A `*_byte_offset` field is a byte
//!   offset from the start of a section: `block_byte_offset` from the start of the
//!   dictionary blocks, `rows_byte_offset` from the start of ROWS, and
//!   `positions_byte_offset` from the start of POSITIONS. Offsets are relative so that the
//!   varint header size does not depend on itself. Row numbers are physical rows of a
//!   Vortex data file, never bytes.
//! - Files sort by path, and a file's array index is its file ID. Terms sort by UTF-8
//!   bytes and split into blocks of 32. A block's first term has a shared prefix of zero and
//!   equals the term in its index entry. Each later term stores the bytes it shares with the
//!   term before it (cut back to a character boundary) and the rest of the term.
//! - A term's listings sort by file ID. The first file ID is stored as is, and each later
//!   one as the (nonzero) difference from the one before it. Listing offsets are not stored:
//!   a listing's ROWS slice starts at its block's `rows_byte_offset` plus the `rows_bytes`
//!   of every earlier listing in the block, and likewise for POSITIONS.
//! - Row lengths start after POSITIONS, so a file's row lengths need no stored offset: they
//!   follow the row lengths of the files before it, and the last file's end at the end of
//!   the run.
//! - A file's row lengths split into blocks of 128 rows; only the last block can be smaller.
//!   They are a block offset index, one little-endian u64 per block (the block's
//!   `*_byte_offset` from the start of the file's row lengths), then the blocks. A block is a
//!   u8 bit width, then its lengths bit-packed, the last byte padded with zero bits.
//!
//! A listing's `posting_count` (at least one, at most the file's row count) is in its
//! dictionary entry, so a count needs no ROWS read. A listing's ROWS slice:
//!
//! - A skip table with one entry per block except the last. Postings split into blocks of
//!   128; only the last block can be smaller. Entry `i` holds the last row of block `i`,
//!   then the `rows_byte_offset` and `positions_byte_offset` of block `i + 1`. In the skip
//!   table, the rows offset is from the end of the skip table and the positions offset is
//!   from the start of the listing's POSITIONS slice. Block 0 starts at offset zero of both.
//! - The blocks. Each posting stores a row gap and `frequency - 1`. The row gap of the
//!   listing's first posting is its row. Each later posting stores
//!   `row - previous row - 1`, so the gap at the start of block `i + 1` is relative to the
//!   last row of block `i` in the skip table. A full block of 128 is a u8 row bit width, a
//!   u8 frequency bit width, the 128 row gaps bit-packed, then the 128 frequencies
//!   bit-packed. Packing puts value `j` at bits `j * width..(j + 1) * width`, least
//!   significant bit first, so a block of width `w` takes `16 * w` bytes and the
//!   frequencies can be skipped without decoding them. The last block, if smaller than
//!   128, is varint (row gap, `frequency - 1`) pairs.
//!
//! A listing's POSITIONS slice holds, per block and then per posting, `frequency` values:
//! the first analyzer position of the row, then for each later position
//! `position - previous position - 1`. A posting's positions start after the positions of
//! the earlier postings in its block, so they need no stored offset. A full block of 128
//! postings stores a u8 bit width, then every value of the block bit-packed, the last byte
//! padded with zero bits. A smaller block stores varints.
//!
//! A data file has at most 2^32 physical rows, so every row number fits in a `u32`.
//! File IDs, physical row numbers, and analyzer positions are zero-based. Preserve analyzer
//! position gaps. Null and empty fields have length zero and no terms. A nonempty field may
//! produce no terms. External deletion vectors do not change the row numbers, counts, or
//! payload of an immutable run.

#![deny(missing_docs)]

mod listing;
pub mod query;
mod row_lengths;

pub use row_lengths::{ROW_LENGTH_BLOCK, RowLengthsIndex, decode_row_lengths};

use std::cmp::Reverse;
use std::collections::binary_heap::PeekMut;
use std::collections::{BinaryHeap, HashMap};
use std::ops::{Bound, Range};

use object_store::path::Path;
use snafu::{OptionExt, Snafu, ensure};

use crate::listing::write_varint;

/// Identifier of the binary encoding specified by this module.
pub const ENCODING: u64 = 3;
const WORD: u64 = 8;
const PREFIX_BYTES: u64 = 2 * WORD;
/// The prefix, then one byte for each count and size that every header has.
const MIN_HEADER_BYTES: u64 = PREFIX_BYTES + 6;
/// Terms per dictionary block.
const DICTIONARY_BLOCK_TERMS: usize = 32;
/// Most physical rows in one data file, so every row number fits in a `u32`.
pub const MAX_FILE_ROWS: u64 = 1 << 32;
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
        digest.update(&ENCODING.to_le_bytes());
        digest.update(&(self.name.len() as u64).to_le_bytes());
        digest.update(self.name.as_bytes());
        digest.update(self.analyzer.as_bytes());
        format!("fts-v1-{}", digest.finalize().to_hex())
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
/// Each file's rows are analyzed into a [`FileBuilder`]. [`Self::finish`] writes the same
/// bytes as [`encode_run`] for the same input.
#[derive(Default)]
pub struct RunBuilder {
    /// Files in the order they were started.
    files: Vec<(String, FileBuilder)>,
}

impl RunBuilder {
    /// Start the next file. Its rows follow, in Vortex order.
    ///
    /// # Errors
    /// Returns an error for an invalid table-relative path.
    pub fn start_file(&mut self, name: &str) -> Result<()> {
        validate_file_name(name)?;
        self.files.push((name.to_owned(), FileBuilder::default()));
        Ok(())
    }

    fn current(&mut self, reason: &'static str) -> Result<&mut FileBuilder> {
        self.files
            .last_mut()
            .map(|(_, file)| file)
            .context(InvalidRunSnafu { reason })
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
        self.current("token before any file")?
            .add_token(term, position)
    }

    /// End the current row: `byte_len` is the UTF-8 byte length of its value, zero for null.
    ///
    /// # Errors
    /// As for [`FileBuilder::end_row`], and for a row before any file.
    pub fn end_row(&mut self, byte_len: u64) -> Result<()> {
        self.current("row before any file")?.end_row(byte_len)
    }

    /// Encode the run, with files in canonical (path) order.
    ///
    /// # Errors
    /// Returns an error for a duplicate file or a run whose size cannot be represented.
    pub fn finish(self) -> Result<EncodedRun> {
        encode_files(self.files.iter().map(|(name, file)| (name.as_str(), file)))
    }
}

/// The analyzed rows of one data file. Each term's postings are kept as a compact varint
/// stream, so a builder holds a few bytes per token. [`encode_files`] encodes one or more
/// builders into a run without consuming them.
#[derive(Default)]
pub struct FileBuilder {
    /// Index into `postings` by term.
    ids: HashMap<Box<str>, usize>,
    postings: Vec<TermStream>,
    /// The current row's tokens as (term index, position), flushed by [`Self::end_row`].
    row: Vec<(usize, u64)>,
    /// UTF-8 byte length of each row.
    row_lengths: Vec<u64>,
    /// Bytes held by every `TermStream::bytes`.
    stream_bytes: usize,
    /// Bytes held by every term string.
    term_bytes: usize,
}

/// One term's postings in one file: per row with the term, the row delta (the first row as
/// is), the frequency, the first position, then each later position minus the one before.
struct TermStream {
    last_row: u64,
    bytes: Vec<u8>,
}

/// Fixed heap bytes per distinct term of a [`FileBuilder`]: its map entry and stream.
const TERM_OVERHEAD_BYTES: usize = 96;

impl FileBuilder {
    /// Add a token of the current row. Positions of one term in a row must increase.
    ///
    /// # Errors
    /// Returns an error for an empty term.
    pub fn add_token(&mut self, term: &str, position: u64) -> Result<()> {
        ensure!(
            !term.is_empty(),
            InvalidRunSnafu {
                reason: "empty term"
            }
        );
        let id = if let Some(&id) = self.ids.get(term) {
            id
        } else {
            let id = self.postings.len();
            self.ids.insert(term.into(), id);
            self.postings.push(TermStream {
                last_row: 0,
                bytes: Vec::new(),
            });
            self.term_bytes += term.len();
            id
        };
        self.row.push((id, position));
        Ok(())
    }

    /// End the current row: `byte_len` is the UTF-8 byte length of its value, zero for null.
    ///
    /// # Errors
    /// Returns an error for tokens in a zero-length field, a term whose positions in the row
    /// do not increase, or a file with more than [`MAX_FILE_ROWS`] rows.
    pub fn end_row(&mut self, byte_len: u64) -> Result<()> {
        ensure!(
            byte_len > 0 || self.row.is_empty(),
            InvalidRunSnafu {
                reason: "tokens in a zero-length field"
            }
        );
        let row = self.row_lengths.len() as u64;
        ensure!(
            row < MAX_FILE_ROWS,
            InvalidRunSnafu {
                reason: "too many rows in one data file"
            }
        );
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
            let stream = &mut self.postings[id];
            let before = stream.bytes.len();
            let delta = if stream.bytes.is_empty() {
                row
            } else {
                row - stream.last_row
            };
            write_varint(&mut stream.bytes, delta);
            stream.last_row = row;
            write_varint(&mut stream.bytes, group.len() as u64);
            let mut previous = None;
            for &(_, position) in group {
                write_varint(
                    &mut stream.bytes,
                    previous.map_or(position, |previous| position - previous),
                );
                previous = Some(position);
            }
            self.stream_bytes += stream.bytes.len() - before;
        }
        self.row.clear();
        self.row_lengths.push(byte_len);
        Ok(())
    }

    /// Physical rows added so far.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        self.row_lengths.len() as u64
    }

    /// Approximate heap bytes held: posting streams, terms, row lengths and the current row.
    #[must_use]
    pub fn approx_bytes(&self) -> usize {
        self.stream_bytes
            + 2 * self.term_bytes
            + TERM_OVERHEAD_BYTES * self.postings.len()
            + size_of::<u64>() * self.row_lengths.len()
            + size_of::<(usize, u64)>() * self.row.capacity()
    }

    /// Terms in UTF-8 byte order, each with its posting stream.
    fn sorted_terms(&self) -> Vec<(&str, &TermStream)> {
        let mut terms = self
            .ids
            .iter()
            .map(|(term, &id)| (&**term, &self.postings[id]))
            .collect::<Vec<_>>();
        terms.sort_unstable_by_key(|&(term, _)| term);
        terms
    }
}

/// Decode a [`TermStream`] into the input of [`listing::encode_listing`]: each row with the
/// end of its positions in `positions`.
fn decode_stream(
    bytes: &[u8],
    docs: &mut Vec<(u64, usize)>,
    positions: &mut Vec<u64>,
) -> Result<()> {
    docs.clear();
    positions.clear();
    let mut input = Input(bytes);
    let mut row = None;
    while !input.0.is_empty() {
        let delta = input.varint()?;
        let next = row.map_or(Some(delta), |row: u64| row.checked_add(delta));
        row = Some(next.context(SizeOverflowSnafu)?);
        let mut position = None;
        for _ in 0..input.varint()? {
            let delta = input.varint()?;
            let next = position.map_or(Some(delta), |position: u64| position.checked_add(delta));
            let next = next.context(SizeOverflowSnafu)?;
            positions.push(next);
            position = Some(next);
        }
        docs.push((row.context(SizeOverflowSnafu)?, positions.len()));
    }
    Ok(())
}

/// Encode the analyzed rows of `files`, each named by its table-relative path, into one run
/// with files in canonical (path) order. The builders are only read, so a caller can encode
/// them again.
///
/// # Errors
/// Returns an error for an invalid or duplicate file path, or a run whose size cannot be
/// represented.
pub fn encode_files<'a>(
    files: impl IntoIterator<Item = (&'a str, &'a FileBuilder)>,
) -> Result<EncodedRun> {
    let mut files = files.into_iter().collect::<Vec<_>>();
    for (name, _) in &files {
        validate_file_name(name)?;
    }
    files.sort_by_key(|&(name, _)| name);
    ensure!(
        files.windows(2).all(|pair| pair[0].0 != pair[1].0),
        InvalidRunSnafu {
            reason: "duplicate data file"
        }
    );
    let mut row_count = 0;
    for (_, file) in &files {
        ensure!(
            file.row_count() <= MAX_FILE_ROWS,
            InvalidRunSnafu {
                reason: "too many rows in one data file"
            }
        );
        row_count = add(row_count, file.row_count())?;
    }

    // Each file's terms in order, merged across files: the heap holds the next term of each
    // file, and ties pop in file ID order.
    let sorted = files
        .iter()
        .map(|(_, file)| file.sorted_terms())
        .collect::<Vec<_>>();
    let mut next = sorted
        .iter()
        .enumerate()
        .filter_map(|(file_id, terms)| terms.first().map(|&(term, _)| Reverse((term, file_id, 0))))
        .collect::<BinaryHeap<_>>();

    // Listing slices, dictionary blocks and their index, in dictionary order.
    let mut rows_section = Vec::new();
    let mut positions_section = Vec::new();
    let mut dictionary_index = Vec::new();
    let mut dictionary_blocks = Vec::new();
    let mut term_count = 0_usize;
    let mut previous = String::new();
    let mut lists: Vec<(u64, &TermStream)> = Vec::new();
    let mut docs = Vec::new();
    let mut positions = Vec::new();
    while let Some(&Reverse((term, _, _))) = next.peek() {
        lists.clear();
        while let Some(mut entry) = next.peek_mut() {
            let Reverse((other, file_id, index)) = *entry;
            if other != term {
                break;
            }
            lists.push((file_id as u64, sorted[file_id][index].1));
            match sorted[file_id].get(index + 1) {
                Some(&(following, _)) => *entry = Reverse((following, file_id, index + 1)),
                None => {
                    PeekMut::pop(entry);
                }
            }
        }
        if term_count.is_multiple_of(DICTIONARY_BLOCK_TERMS) {
            write_str(&mut dictionary_index, term);
            write_varint(&mut dictionary_index, dictionary_blocks.len() as u64);
            write_varint(&mut dictionary_index, rows_section.len() as u64);
            write_varint(&mut dictionary_index, positions_section.len() as u64);
            previous.clear();
        }
        term_count += 1;
        let shared = shared_prefix(&previous, term);
        write_varint(&mut dictionary_blocks, shared as u64);
        write_str(&mut dictionary_blocks, &term[shared..]);
        write_varint(&mut dictionary_blocks, lists.len() as u64);
        let mut previous_file = None;
        for &(file_id, stream) in &lists {
            write_varint(
                &mut dictionary_blocks,
                previous_file.map_or(file_id, |last| file_id - last),
            );
            previous_file = Some(file_id);
            decode_stream(&stream.bytes, &mut docs, &mut positions)?;
            let encoded = listing::encode_listing(&docs, &positions);
            write_varint(&mut dictionary_blocks, docs.len() as u64);
            write_varint(&mut dictionary_blocks, encoded.rows.len() as u64);
            write_varint(&mut dictionary_blocks, encoded.positions.len() as u64);
            rows_section.extend_from_slice(&encoded.rows);
            positions_section.extend_from_slice(&encoded.positions);
        }
        previous.clear();
        previous.push_str(term);
    }
    drop(lists);
    drop(next);
    drop(sorted);

    let row_lengths = files
        .iter()
        .map(|(_, file)| row_lengths::encode_row_lengths(&file.row_lengths))
        .collect::<Vec<_>>();
    // The header after its fixed-size prefix.
    let mut header = Vec::new();
    write_varint(&mut header, rows_section.len() as u64);
    write_varint(&mut header, positions_section.len() as u64);
    write_varint(&mut header, files.len() as u64);
    for ((name, file), lengths) in files.iter().zip(&row_lengths) {
        write_str(&mut header, name);
        write_varint(&mut header, file.row_count());
        write_varint(&mut header, lengths.len() as u64);
    }
    write_varint(&mut header, term_count as u64);
    write_varint(
        &mut header,
        term_count.div_ceil(DICTIONARY_BLOCK_TERMS) as u64,
    );
    write_varint(&mut header, dictionary_blocks.len() as u64);
    header.extend_from_slice(&dictionary_index);
    header.extend_from_slice(&dictionary_blocks);
    let header_bytes = add(PREFIX_BYTES, header.len() as u64)?;

    let lengths_bytes = row_lengths
        .iter()
        .try_fold(0_u64, |sum, lengths| add(sum, lengths.len() as u64))?;
    let size_bytes = add(
        add(header_bytes, rows_section.len() as u64)?,
        add(positions_section.len() as u64, lengths_bytes)?,
    )?;
    let capacity = usize::try_from(size_bytes)
        .ok()
        .context(SizeOverflowSnafu)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(capacity)
        .ok()
        .context(SizeOverflowSnafu)?;
    write_word(&mut bytes, ENCODING);
    write_word(&mut bytes, header_bytes);
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&rows_section);
    bytes.extend_from_slice(&positions_section);
    for lengths in &row_lengths {
        bytes.extend_from_slice(lengths);
    }
    debug_assert_eq!(bytes.len(), capacity);
    Ok(EncodedRun { bytes, row_count })
}

/// Bytes `term` shares with `previous`, cut back to a UTF-8 character boundary so the
/// suffix is valid UTF-8.
fn shared_prefix(previous: &str, term: &str) -> usize {
    let mut shared = previous
        .bytes()
        .zip(term.bytes())
        .take_while(|(left, right)| left == right)
        .count();
    while !term.is_char_boundary(shared) {
        shared -= 1;
    }
    shared
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right).context(SizeOverflowSnafu)
}

fn write_word(bytes: &mut Vec<u8>, word: u64) {
    bytes.extend_from_slice(&word.to_le_bytes());
}

fn write_str(bytes: &mut Vec<u8>, value: &str) {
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
    /// Byte range of the file's row lengths in the run.
    pub row_lengths_bytes: Range<u64>,
}

/// The posting list for one term in one physical file.
pub struct PostingList {
    /// Index into the header's file array.
    pub file_id: u64,
    /// Postings in the listing, deleted rows included.
    pub posting_count: u64,
    /// Byte range of the listing's ROWS slice in the run.
    pub rows_bytes: Range<u64>,
    /// Byte range of the listing's POSITIONS slice in the run.
    pub positions_bytes: Range<u64>,
}

/// A term and the ranges needed to read its postings.
pub struct TermEntry {
    /// UTF-8 term.
    pub term: String,
    /// File posting lists in file ID order.
    pub listings: Vec<PostingList>,
}

/// The metadata available from a prefix range read of a run object.
pub struct Header<'a> {
    /// Physical files in file ID order.
    pub files: Vec<FileEntry<'a>>,
    /// Terms in UTF-8 byte order.
    pub terms: Vec<TermEntry>,
    /// Byte range of the ROWS section in the run.
    pub rows_bytes: Range<u64>,
    /// Byte range of the POSITIONS section in the run.
    pub positions_bytes: Range<u64>,
}

/// One entry of the dictionary index.
struct DictionaryBlock {
    first_term: String,
    block_byte_offset: u64,
    rows_byte_offset: u64,
    positions_byte_offset: u64,
}

impl Header<'_> {
    /// Return the full header size from the first 16 bytes of the object.
    ///
    /// # Errors
    /// Returns an error for an unsupported encoding, a truncated prefix, or a
    /// header size outside the object.
    pub fn byte_len(prefix: &[u8], object_size: u64) -> Result<u64> {
        let mut input = Input(prefix);
        let encoding = input.word()?;
        ensure!(encoding == ENCODING, UnsupportedEncodingSnafu { encoding });
        let header_bytes = input.word()?;
        ensure!(
            (MIN_HEADER_BYTES..=object_size).contains(&header_bytes),
            InvalidRunSnafu {
                reason: "header size outside the run"
            }
        );
        Ok(header_bytes)
    }
}

impl<'a> Header<'a> {
    /// Decode the header and validate its section boundaries against the object
    /// size. The caller validates the contents of the body ranges it reads.
    ///
    /// # Errors
    /// Returns an error for truncated or malformed headers and inconsistent body
    /// section boundaries.
    pub fn decode(bytes: &'a [u8], object_size: u64) -> Result<Self> {
        let RunHeader { files, dictionary } = RunHeader::decode(bytes, object_size)?;
        let blocks = &dictionary.blocks_bytes;
        let section = usize::try_from(blocks.start)
            .ok()
            .zip(usize::try_from(blocks.end).ok())
            .and_then(|(start, end)| bytes.get(start..end))
            .context(InvalidRunSnafu {
                reason: "truncated header",
            })?;
        let mut terms = Vec::new();
        for block in 0..dictionary.block_count() {
            let range = dictionary.block_bytes(block);
            let start = usize::try_from(range.start - blocks.start)
                .ok()
                .context(SizeOverflowSnafu)?;
            let end = usize::try_from(range.end - blocks.start)
                .ok()
                .context(SizeOverflowSnafu)?;
            terms.extend(dictionary.decode_block(block, &section[start..end])?);
        }
        Ok(Self {
            files,
            terms,
            rows_bytes: dictionary.rows_bytes.clone(),
            positions_bytes: dictionary.positions_bytes.clone(),
        })
    }
}

/// A run's files and the index of its term dictionary, without the dictionary blocks. Read
/// the blocks a lookup needs with [`DictionaryIndex::block_bytes`] and decode them with
/// [`DictionaryIndex::decode_block`].
pub struct RunHeader<'a> {
    /// Physical files in file ID order.
    pub files: Vec<FileEntry<'a>>,
    /// The index of the term dictionary.
    pub dictionary: DictionaryIndex,
}

/// The in-memory index of a run's dictionary blocks.
pub struct DictionaryIndex {
    blocks: Vec<DictionaryBlock>,
    term_count: u64,
    file_count: u64,
    /// Byte range of the dictionary blocks in the run.
    blocks_bytes: Range<u64>,
    /// Byte range of the ROWS section in the run.
    rows_bytes: Range<u64>,
    /// Byte range of the POSITIONS section in the run.
    positions_bytes: Range<u64>,
}

impl DictionaryIndex {
    /// Number of terms.
    #[must_use]
    pub fn term_count(&self) -> u64 {
        self.term_count
    }

    /// Number of dictionary blocks.
    #[must_use]
    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }

    /// Byte range of the ROWS section in the run.
    #[must_use]
    pub fn rows_bytes(&self) -> Range<u64> {
        self.rows_bytes.clone()
    }

    /// Byte range of the POSITIONS section in the run.
    #[must_use]
    pub fn positions_bytes(&self) -> Range<u64> {
        self.positions_bytes.clone()
    }

    /// Byte range of `block` in the run.
    ///
    /// # Panics
    /// Panics if `block` is out of range.
    #[must_use]
    pub fn block_bytes(&self, block: usize) -> Range<u64> {
        let start = self.blocks_bytes.start + self.blocks[block].block_byte_offset;
        let end = self
            .blocks
            .get(block + 1)
            .map_or(self.blocks_bytes.end, |next| {
                self.blocks_bytes.start + next.block_byte_offset
            });
        start..end
    }

    /// The blocks that can hold terms between `lower` and `upper`. Bounds compare UTF-8
    /// bytes, as terms sort.
    #[must_use]
    pub fn blocks_between(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Range<usize> {
        let first = match lower {
            Bound::Included(value) | Bound::Excluded(value) => self
                .blocks
                .partition_point(|block| block.first_term.as_bytes() <= value)
                .saturating_sub(1),
            Bound::Unbounded => 0,
        };
        let end = match upper {
            Bound::Included(value) => self
                .blocks
                .partition_point(|block| block.first_term.as_bytes() <= value),
            Bound::Excluded(value) => self
                .blocks
                .partition_point(|block| block.first_term.as_bytes() < value),
            Bound::Unbounded => self.blocks.len(),
        };
        first..end.max(first)
    }

    /// The block that can hold `term`, if any block can.
    #[must_use]
    pub fn block_of(&self, term: &str) -> Option<usize> {
        let bound = Bound::Included(term.as_bytes());
        let blocks = self.blocks_between(bound, bound);
        (!blocks.is_empty()).then_some(blocks.start)
    }

    /// Bytes this index holds in memory, approximately.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self
                .blocks
                .iter()
                .map(|block| block.first_term.capacity() + size_of::<DictionaryBlock>())
                .sum::<usize>()
    }

    /// Decode dictionary block `block` from its bytes, the [`Self::block_bytes`] range of the
    /// run, and check it against the index.
    ///
    /// # Errors
    /// Returns an error for a block that is malformed or disagrees with the index.
    pub fn decode_block(&self, block: usize, bytes: &[u8]) -> Result<Vec<TermEntry>> {
        let entry = self
            .blocks
            .get(block)
            .context(BlockNotLoadedSnafu { block })?;
        let next = self.blocks.get(block + 1);
        let block_terms = (self.term_count - (block * DICTIONARY_BLOCK_TERMS) as u64)
            .min(DICTIONARY_BLOCK_TERMS as u64);
        let mut input = Input(bytes);
        let mut rows_offset = entry.rows_byte_offset;
        let mut positions_offset = entry.positions_byte_offset;
        let mut terms: Vec<TermEntry> = Vec::new();
        let mut previous = String::new();
        for index_in_block in 0..block_terms {
            let shared = usize::try_from(input.varint()?)
                .ok()
                .filter(|&shared| previous.is_char_boundary(shared))
                .context(InvalidRunSnafu {
                    reason: "invalid shared term prefix",
                })?;
            let mut term = previous[..shared].to_owned();
            term.push_str(input.string()?);
            ensure!(
                !term.is_empty()
                    && terms.last().is_none_or(|last| last.term < term)
                    && (index_in_block > 0 || term == entry.first_term)
                    && next.is_none_or(|next| term < next.first_term),
                InvalidRunSnafu {
                    reason: "empty or out-of-order term"
                }
            );
            let list_count = input.varint()?;
            ensure!(
                list_count > 0,
                InvalidRunSnafu {
                    reason: "term without postings"
                }
            );
            let mut listings: Vec<PostingList> = Vec::new();
            for _ in 0..list_count {
                let delta = input.varint()?;
                let file_id = match listings.last() {
                    None => Some(delta),
                    Some(last) if delta > 0 => last.file_id.checked_add(delta),
                    Some(_) => None,
                }
                .filter(|&id| id < self.file_count)
                .context(InvalidRunSnafu {
                    reason: "unknown or out-of-order posting file ID",
                })?;
                let posting_count = input.varint()?;
                let rows_len = input.varint()?;
                let positions_len = input.varint()?;
                ensure!(
                    posting_count > 0 && rows_len > 0 && positions_len > 0,
                    InvalidRunSnafu {
                        reason: "empty posting list"
                    }
                );
                let rows = add(self.rows_bytes.start, rows_offset)?;
                let positions = add(self.positions_bytes.start, positions_offset)?;
                rows_offset = add(rows_offset, rows_len)?;
                positions_offset = add(positions_offset, positions_len)?;
                listings.push(PostingList {
                    file_id,
                    posting_count,
                    rows_bytes: rows..add(rows, rows_len)?,
                    positions_bytes: positions..add(positions, positions_len)?,
                });
            }
            previous.clone_from(&term);
            terms.push(TermEntry { term, listings });
        }
        let (rows_end, positions_end) = next.map_or(
            (
                self.rows_bytes.end - self.rows_bytes.start,
                self.positions_bytes.end - self.positions_bytes.start,
            ),
            |next| (next.rows_byte_offset, next.positions_byte_offset),
        );
        ensure!(
            input.0.is_empty() && rows_offset == rows_end && positions_offset == positions_end,
            InvalidRunSnafu {
                reason: "dictionary index disagrees with its blocks"
            }
        );
        Ok(terms)
    }
}

impl<'a> RunHeader<'a> {
    /// Decode the files and the dictionary index, and validate the section boundaries
    /// against the object size. `bytes` starts at the start of the run and holds at least
    /// [`RunHeader::index_end`] bytes. Dictionary blocks are checked as they are decoded.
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

        let rows_start = header_bytes;
        let positions_start = add(rows_start, input.varint()?)?;
        let row_lengths_start = add(positions_start, input.varint()?)?;

        let mut files: Vec<FileEntry<'_>> = Vec::new();
        let mut row_lengths_end = row_lengths_start;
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
            ensure!(
                row_count <= MAX_FILE_ROWS,
                InvalidRunSnafu {
                    reason: "too many rows in one data file"
                }
            );
            let lengths_len = input.varint()?;
            ensure!(
                row_lengths::min_row_lengths_bytes(row_count).is_some_and(|min| min <= lengths_len),
                InvalidRunSnafu {
                    reason: "row lengths too short for the file's rows"
                }
            );
            let start = row_lengths_end;
            row_lengths_end = add(start, lengths_len)?;
            files.push(FileEntry {
                name,
                row_count,
                row_lengths_bytes: start..row_lengths_end,
            });
        }
        ensure!(
            row_lengths_end == object_size,
            InvalidRunSnafu {
                reason: "row lengths must end at the end of the run"
            }
        );

        let term_count = input.varint()?;
        let block_count = input.varint()?;
        let blocks_bytes = input.varint()?;
        ensure!(
            block_count == term_count.div_ceil(DICTIONARY_BLOCK_TERMS as u64),
            InvalidRunSnafu {
                reason: "dictionary block count disagrees with the term count"
            }
        );
        let rows_len = positions_start - rows_start;
        let positions_len = row_lengths_start - positions_start;
        let mut blocks: Vec<DictionaryBlock> = Vec::new();
        for _ in 0..block_count {
            let block = DictionaryBlock {
                first_term: input.string()?.to_owned(),
                block_byte_offset: input.varint()?,
                rows_byte_offset: input.varint()?,
                positions_byte_offset: input.varint()?,
            };
            // Each block has terms, and each term has listings, so every offset increases.
            let ordered = match blocks.last() {
                None => {
                    block.block_byte_offset == 0
                        && block.rows_byte_offset == 0
                        && block.positions_byte_offset == 0
                }
                Some(previous) => {
                    previous.first_term < block.first_term
                        && previous.block_byte_offset < block.block_byte_offset
                        && previous.rows_byte_offset < block.rows_byte_offset
                        && previous.positions_byte_offset < block.positions_byte_offset
                }
            };
            ensure!(
                ordered
                    && !block.first_term.is_empty()
                    && block.block_byte_offset < blocks_bytes
                    && block.rows_byte_offset < rows_len
                    && block.positions_byte_offset < positions_len,
                InvalidRunSnafu {
                    reason: "dictionary index disagrees with its blocks"
                }
            );
            blocks.push(block);
        }
        let index_end = (available - input.0.len()) as u64;
        ensure!(
            add(index_end, blocks_bytes)? == header_bytes,
            InvalidRunSnafu {
                reason: "dictionary blocks size disagrees with the header size"
            }
        );
        ensure!(
            term_count > 0 || (rows_len == 0 && positions_len == 0),
            InvalidRunSnafu {
                reason: "listing sizes disagree with the section sizes"
            }
        );
        Ok(Self {
            dictionary: DictionaryIndex {
                blocks,
                term_count,
                file_count: files.len() as u64,
                blocks_bytes: index_end..header_bytes,
                rows_bytes: rows_start..positions_start,
                positions_bytes: positions_start..row_lengths_start,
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
            input.varint()?;
            for _ in 0..input.varint()? {
                input.string()?;
                input.varint()?;
                input.varint()?;
            }
            input.varint()?;
            input.varint()?;
            let blocks_bytes = input.varint()?;
            header_bytes
                .checked_sub(blocks_bytes)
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

    fn byte(&mut self) -> Result<u8> {
        let (&byte, remainder) = self.0.split_first().context(InvalidRunSnafu {
            reason: "truncated integer",
        })?;
        self.0 = remainder;
        Ok(byte)
    }

    fn word(&mut self) -> Result<u64> {
        let bytes = self.take(WORD)?;
        let word = <[u8; 8]>::try_from(bytes).ok().context(InvalidRunSnafu {
            reason: "truncated integer",
        })?;
        Ok(u64::from_le_bytes(word))
    }

    /// An unsigned LEB128 integer of at most ten bytes.
    fn varint(&mut self) -> Result<u64> {
        let mut value = 0_u64;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            let low = u64::from(byte & 0x7f);
            ensure!(
                shift < 63 || low <= 1,
                InvalidRunSnafu {
                    reason: "integer overflow"
                }
            );
            value |= low << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        InvalidRunSnafu {
            reason: "integer overflow",
        }
        .fail()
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
