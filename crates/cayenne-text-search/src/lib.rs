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
//! | Files | count, then per file: table-relative path, physical row count |
//! | Dictionary index | `term_count`, `block_count`, `blocks_bytes`, then per block: first term, `block_byte_offset`, `rows_byte_offset`, `positions_byte_offset` |
//! | Dictionary blocks | per block, up to 32 terms: shared prefix bytes, suffix, listing count, then per listing: file ID delta, `rows_bytes`, `positions_bytes` |
//! | ROWS | one slice per listing (one term in one file), in dictionary order |
//! | POSITIONS | one slice per listing, in the same order |
//! | Row lengths | u64 UTF-8 byte length per physical row, in file and row order |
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
//!
//! A listing's ROWS slice:
//!
//! - `posting_count` (at least one, at most the file's row count).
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
//! A listing's POSITIONS slice holds, per block and then per posting, `frequency` varints:
//! the first analyzer position of the row, then for each later position
//! `position - previous position - 1`. A posting's positions start after the positions of
//! the earlier postings in its block, so they need no stored offset.
//!
//! File IDs, physical row numbers, and analyzer positions are zero-based. Preserve analyzer
//! position gaps. Null and empty fields have length zero and no terms. A nonempty field may
//! produce no terms. External deletion vectors do not change the row numbers, counts, or
//! payload of an immutable run.

#![deny(missing_docs)]

mod listing;
pub mod query;

use std::collections::HashMap;
use std::ops::Range;

use object_store::path::Path;
use snafu::{OptionExt, Snafu, ensure};

use crate::listing::write_varint;

/// Identifier of the binary encoding specified by this module.
pub const ENCODING_V1: u64 = 1;
const WORD: u64 = 8;
const PREFIX_BYTES: u64 = 2 * WORD;
/// The prefix, then one byte for each count and size that every header has.
const MIN_HEADER_BYTES: u64 = PREFIX_BYTES + 6;
/// Terms per dictionary block.
const DICTIONARY_BLOCK_TERMS: usize = 32;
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
        digest.update(&ENCODING_V1.to_le_bytes());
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

/// Builds a run one row at a time, so a caller never holds every token of a snapshot at once:
/// each token is added to its term's posting list as it is analyzed. [`Self::finish`] writes
/// the same bytes as [`encode_run`] for the same input.
#[derive(Default)]
pub struct RunBuilder {
    /// Files in the order they were started.
    files: Vec<BuilderFile>,
    /// Each term's posting lists, one per file, in the order the files were started.
    terms: HashMap<Box<str>, Vec<TermFile>>,
    /// Whether the current row has a token, to reject tokens in a zero-length field.
    row_has_tokens: bool,
}

struct BuilderFile {
    name: String,
    /// UTF-8 byte length of each row.
    row_lengths: Vec<u64>,
}

/// One term's postings in one file.
struct TermFile {
    /// Index into [`RunBuilder::files`].
    file: usize,
    /// Rows with the term, ascending, each with the end of its positions in `positions`.
    docs: Vec<(u64, usize)>,
    positions: Vec<u64>,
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
        self.row_has_tokens = false;
        Ok(())
    }

    /// Add a token of the current row. Positions of one term in a row must increase.
    ///
    /// # Errors
    /// Returns an error for an empty term, a token before any file, or a position that does
    /// not increase.
    pub fn add_token(&mut self, term: &str, position: u64) -> Result<()> {
        ensure!(
            !term.is_empty(),
            InvalidRunSnafu {
                reason: "empty term"
            }
        );
        let file = self.files.len().checked_sub(1).context(InvalidRunSnafu {
            reason: "token before any file",
        })?;
        let row = self.files[file].row_lengths.len() as u64;
        let lists = match self.terms.get_mut(term) {
            Some(lists) => lists,
            None => self.terms.entry(term.into()).or_default(),
        };
        if lists.last().is_none_or(|list| list.file != file) {
            lists.push(TermFile {
                file,
                docs: Vec::new(),
                positions: Vec::new(),
            });
        }
        let list = lists.last_mut().context(InvalidRunSnafu {
            reason: "missing posting list",
        })?;
        match list.docs.last_mut() {
            Some((last_row, end)) if *last_row == row => {
                ensure!(
                    list.positions
                        .last()
                        .is_none_or(|previous| *previous < position),
                    InvalidRunSnafu {
                        reason: "positions for a row and term must increase"
                    }
                );
                list.positions.push(position);
                *end = list.positions.len();
            }
            _ => {
                list.positions.push(position);
                list.docs.push((row, list.positions.len()));
            }
        }
        self.row_has_tokens = true;
        Ok(())
    }

    /// End the current row: `byte_len` is the UTF-8 byte length of its value, zero for null.
    ///
    /// # Errors
    /// Returns an error for a row before any file, or tokens in a zero-length field.
    pub fn end_row(&mut self, byte_len: u64) -> Result<()> {
        ensure!(
            byte_len > 0 || !self.row_has_tokens,
            InvalidRunSnafu {
                reason: "tokens in a zero-length field"
            }
        );
        self.files
            .last_mut()
            .context(InvalidRunSnafu {
                reason: "row before any file",
            })?
            .row_lengths
            .push(byte_len);
        self.row_has_tokens = false;
        Ok(())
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
        let mut terms: Vec<(Box<str>, Vec<TermFile>)> = self.terms.into_iter().collect();
        terms.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (_, lists) in &mut terms {
            lists.sort_unstable_by_key(|list| file_id[list.file]);
        }

        let mut row_count = 0;
        for file in &self.files {
            row_count = add(row_count, file.row_lengths.len() as u64)?;
        }

        // Listing slices, dictionary blocks and their index, in dictionary order.
        let mut rows_section = Vec::new();
        let mut positions_section = Vec::new();
        let mut dictionary_index = Vec::new();
        let mut dictionary_blocks = Vec::new();
        for block in terms.chunks(DICTIONARY_BLOCK_TERMS) {
            let Some((first, _)) = block.first() else {
                continue;
            };
            write_str(&mut dictionary_index, first);
            write_varint(&mut dictionary_index, dictionary_blocks.len() as u64);
            write_varint(&mut dictionary_index, rows_section.len() as u64);
            write_varint(&mut dictionary_index, positions_section.len() as u64);
            let mut previous: &str = "";
            for (term, lists) in block {
                let shared = shared_prefix(previous, term);
                write_varint(&mut dictionary_blocks, shared as u64);
                write_str(&mut dictionary_blocks, &term[shared..]);
                write_varint(&mut dictionary_blocks, lists.len() as u64);
                let mut previous_file = None;
                for list in lists {
                    let id = file_id[list.file];
                    write_varint(
                        &mut dictionary_blocks,
                        previous_file.map_or(id, |last| id - last),
                    );
                    previous_file = Some(id);
                    let encoded = listing::encode_listing(&list.docs, &list.positions);
                    write_varint(&mut dictionary_blocks, encoded.rows.len() as u64);
                    write_varint(&mut dictionary_blocks, encoded.positions.len() as u64);
                    rows_section.extend_from_slice(&encoded.rows);
                    positions_section.extend_from_slice(&encoded.positions);
                }
                previous = &**term;
            }
        }

        // The header after its fixed-size prefix.
        let mut header = Vec::new();
        write_varint(&mut header, rows_section.len() as u64);
        write_varint(&mut header, positions_section.len() as u64);
        write_varint(&mut header, self.files.len() as u64);
        for &index in &order {
            let file = &self.files[index];
            write_str(&mut header, &file.name);
            write_varint(&mut header, file.row_lengths.len() as u64);
        }
        write_varint(&mut header, terms.len() as u64);
        write_varint(
            &mut header,
            terms.len().div_ceil(DICTIONARY_BLOCK_TERMS) as u64,
        );
        write_varint(&mut header, dictionary_blocks.len() as u64);
        header.extend_from_slice(&dictionary_index);
        header.extend_from_slice(&dictionary_blocks);
        let header_bytes = add(PREFIX_BYTES, header.len() as u64)?;

        let size_bytes = add(
            add(header_bytes, rows_section.len() as u64)?,
            add(positions_section.len() as u64, mul(row_count, WORD)?)?,
        )?;
        let capacity = usize::try_from(size_bytes)
            .ok()
            .context(SizeOverflowSnafu)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(capacity)
            .ok()
            .context(SizeOverflowSnafu)?;
        write_word(&mut bytes, ENCODING_V1);
        write_word(&mut bytes, header_bytes);
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(&rows_section);
        bytes.extend_from_slice(&positions_section);
        for &index in &order {
            for &length in &self.files[index].row_lengths {
                write_word(&mut bytes, length);
            }
        }
        debug_assert_eq!(bytes.len(), capacity);
        Ok(EncodedRun { bytes, row_count })
    }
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

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right).context(SizeOverflowSnafu)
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
        ensure!(
            encoding == ENCODING_V1,
            UnsupportedEncodingSnafu { encoding }
        );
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
        let header_bytes = Self::byte_len(bytes, object_size)?;
        let mut input = Input(Input(bytes).take(header_bytes)?);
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
            let start = row_lengths_end;
            row_lengths_end = add(start, mul(row_count, WORD)?)?;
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
        let mut index = Vec::new();
        for _ in 0..block_count {
            index.push(DictionaryBlock {
                first_term: input.string()?.to_owned(),
                block_byte_offset: input.varint()?,
                rows_byte_offset: input.varint()?,
                positions_byte_offset: input.varint()?,
            });
        }
        ensure!(
            input.0.len() as u64 == blocks_bytes,
            InvalidRunSnafu {
                reason: "dictionary blocks size disagrees with the header size"
            }
        );

        let mut terms: Vec<TermEntry> = Vec::new();
        let mut rows_offset = 0_u64;
        let mut positions_offset = 0_u64;
        let mut remaining = term_count;
        for block in &index {
            ensure!(
                block.block_byte_offset == blocks_bytes - input.0.len() as u64
                    && block.rows_byte_offset == rows_offset
                    && block.positions_byte_offset == positions_offset,
                InvalidRunSnafu {
                    reason: "dictionary index disagrees with its blocks"
                }
            );
            let block_terms = remaining.min(DICTIONARY_BLOCK_TERMS as u64);
            remaining -= block_terms;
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
                        && (index_in_block > 0 || term == block.first_term),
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
                    .filter(|&id| usize::try_from(id).is_ok_and(|id| id < files.len()))
                    .context(InvalidRunSnafu {
                        reason: "unknown or out-of-order posting file ID",
                    })?;
                    let rows_len = input.varint()?;
                    let positions_len = input.varint()?;
                    ensure!(
                        rows_len > 0 && positions_len > 0,
                        InvalidRunSnafu {
                            reason: "empty posting list"
                        }
                    );
                    let rows = add(rows_start, rows_offset)?;
                    let positions = add(positions_start, positions_offset)?;
                    rows_offset = add(rows_offset, rows_len)?;
                    positions_offset = add(positions_offset, positions_len)?;
                    listings.push(PostingList {
                        file_id,
                        rows_bytes: rows..add(rows, rows_len)?,
                        positions_bytes: positions..add(positions, positions_len)?,
                    });
                }
                previous.clone_from(&term);
                terms.push(TermEntry { term, listings });
            }
        }
        ensure!(
            input.0.is_empty()
                && add(rows_start, rows_offset)? == positions_start
                && add(positions_start, positions_offset)? == row_lengths_start,
            InvalidRunSnafu {
                reason: "listing sizes disagree with the section sizes"
            }
        );
        Ok(Self {
            files,
            terms,
            rows_bytes: rows_start..positions_start,
            positions_bytes: positions_start..row_lengths_start,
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
