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
//! Every integer is a little-endian u64. Strings are a byte length followed by
//! UTF-8. Variable-length header arrays begin with an element count. There is
//! no padding. All offsets are absolute, and all range lengths are bytes.
//!
//! | Section | Encoding |
//! |---|---|
//! | Header prefix | encoding, header bytes (including this prefix) |
//! | Files | count, then (table-relative object path, physical row count, row lengths offset) |
//! | Terms | count, then (term, file listing count, [(file ID, listing offset, listing bytes)]) |
//! | Listings | (physical row number, term frequency, positions offset), ordered by term, file ID, then row number |
//! | Positions | term frequency u64 token positions per listing entry, in listing order |
//! | Row lengths | one UTF-8 byte length per physical row, in file and row order |
//!
//! File paths and terms sort by UTF-8 bytes. File IDs, physical row numbers,
//! and analyzer positions are zero-based. Preserve analyzer position gaps.
//! Null and empty fields have length zero and no terms. A nonempty field may
//! produce no terms. External deletion vectors do not change the row numbers,
//! counts, or payload of an immutable run.

#![deny(missing_docs)]

pub mod query;

use std::collections::HashMap;
use std::ops::Range;

use object_store::path::Path;
use snafu::{OptionExt, Snafu, ensure};

/// Identifier of the binary encoding specified by this module.
pub const ENCODING_V1: u64 = 1;
/// Encoding version 2: each posting list is a varint stream of row deltas, frequencies and
/// position deltas, with no separate positions section.
pub const ENCODING_V2: u64 = 2;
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
        digest.update(&ENCODING_V2.to_le_bytes());
        digest.update(&(self.name.len() as u64).to_le_bytes());
        digest.update(self.name.as_bytes());
        digest.update(self.analyzer.as_bytes());
        format!("fts-v2-{}", digest.finalize().to_hex())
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
        let mut header_bytes = PREFIX_BYTES + 2 * WORD;
        for file in &self.files {
            row_count = add(row_count, file.row_lengths.len() as u64)?;
            header_bytes = add(header_bytes, add(3 * WORD, file.name.len() as u64)?)?;
        }
        for (term, lists) in &terms {
            header_bytes = add(
                header_bytes,
                add(
                    add(2 * WORD, term.len() as u64)?,
                    mul(lists.len() as u64, 3 * WORD)?,
                )?,
            )?;
        }
        // Each posting list: per row, the row delta (the first row as is), the frequency,
        // the first position, then position deltas.
        let mut postings = Vec::new();
        let mut list_ranges = Vec::new();
        for list in terms.iter().flat_map(|(_, lists)| lists) {
            let begin = postings.len();
            let mut previous_row = None;
            let mut start = 0;
            for &(row, end) in &list.docs {
                write_varint(&mut postings, previous_row.map_or(row, |previous| row - previous));
                previous_row = Some(row);
                let positions = &list.positions[start..end];
                write_varint(&mut postings, positions.len() as u64);
                let mut previous_position = None;
                for &position in positions {
                    write_varint(
                        &mut postings,
                        previous_position.map_or(position, |previous| position - previous),
                    );
                    previous_position = Some(position);
                }
                start = end;
            }
            list_ranges.push((begin as u64, (postings.len() - begin) as u64));
        }
        let row_lengths_start = add(header_bytes, postings.len() as u64)?;
        let size_bytes = add(row_lengths_start, mul(row_count, WORD)?)?;
        let capacity = usize::try_from(size_bytes)
            .ok()
            .context(SizeOverflowSnafu)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(capacity)
            .ok()
            .context(SizeOverflowSnafu)?;
        write_word(&mut bytes, ENCODING_V2);
        write_word(&mut bytes, header_bytes);
        write_word(&mut bytes, self.files.len() as u64);
        let mut row_lengths_offset = row_lengths_start;
        for &index in &order {
            let file = &self.files[index];
            write_str(&mut bytes, &file.name);
            write_word(&mut bytes, file.row_lengths.len() as u64);
            write_word(&mut bytes, row_lengths_offset);
            row_lengths_offset += file.row_lengths.len() as u64 * WORD;
        }
        write_word(&mut bytes, terms.len() as u64);
        let mut ranges = list_ranges.iter();
        for (term, lists) in &terms {
            write_str(&mut bytes, term);
            write_word(&mut bytes, lists.len() as u64);
            for list in lists {
                let &(offset, len) = ranges.next().context(InvalidRunSnafu {
                    reason: "missing posting list range",
                })?;
                write_word(&mut bytes, file_id[list.file]);
                write_word(&mut bytes, header_bytes + offset);
                write_word(&mut bytes, len);
            }
        }
        bytes.extend_from_slice(&postings);
        drop(postings);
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

fn write_str(bytes: &mut Vec<u8>, value: &str) {
    write_word(bytes, value.len() as u64);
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
pub struct PostingList {
    /// Index into the header's file array.
    pub file_id: u64,
    /// Byte range of the listing: a varint stream of, per row, the row delta, the
    /// frequency, and the positions as deltas.
    pub bytes: Range<u64>,
}

/// A term and the ranges needed to read its postings.
pub struct TermEntry<'a> {
    /// UTF-8 term.
    pub term: &'a str,
    /// File posting lists in file ID order.
    pub listings: Vec<PostingList>,
}

/// The metadata available from a prefix range read of a run object.
pub struct Header<'a> {
    /// Physical files in file ID order.
    pub files: Vec<FileEntry<'a>>,
    /// Terms in UTF-8 byte order.
    pub terms: Vec<TermEntry<'a>>,
    /// Byte range of the entire postings section.
    pub postings: Range<u64>,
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
            encoding == ENCODING_V2,
            UnsupportedEncodingSnafu { encoding }
        );
        let header_bytes = input.word()?;
        ensure!(
            (PREFIX_BYTES + 2 * WORD..=object_size).contains(&header_bytes),
            InvalidRunSnafu {
                reason: "header size outside the run"
            }
        );
        Ok(header_bytes)
    }

    /// Decode the header and validate its section boundaries against the object
    /// size. The caller validates the contents of the body ranges it reads.
    ///
    /// # Errors
    /// Returns an error for truncated or malformed headers and inconsistent body
    /// section boundaries.
    pub fn decode(bytes: &'a [u8], object_size: u64) -> Result<Self> {
        let header_bytes = Self::byte_len(bytes, object_size)?;
        let mut input = Input(bytes);
        let mut input = Input(input.take(header_bytes)?);
        input.take(PREFIX_BYTES)?;

        let mut files: Vec<FileEntry<'_>> = Vec::new();
        let mut row_lengths_start = None;
        let mut row_lengths_end = None;
        for _ in 0..input.word()? {
            let name = input.string()?;
            validate_file_name(name)?;
            ensure!(
                files.last().is_none_or(|file| file.name < name),
                InvalidRunSnafu {
                    reason: "data files out of order"
                }
            );
            let row_count = input.word()?;
            let start = input.word()?;
            ensure!(
                row_lengths_end.is_none_or(|end| end == start),
                InvalidRunSnafu {
                    reason: "noncontiguous row lengths"
                }
            );
            let end = add(start, mul(row_count, WORD)?)?;
            row_lengths_start.get_or_insert(start);
            row_lengths_end = Some(end);
            files.push(FileEntry {
                name,
                row_count,
                row_lengths: start..end,
            });
        }
        let positions_end = row_lengths_start.unwrap_or(object_size);
        ensure!(
            row_lengths_end.unwrap_or(object_size) == object_size,
            InvalidRunSnafu {
                reason: "row lengths must end at the end of the run"
            }
        );

        let mut terms: Vec<TermEntry<'_>> = Vec::new();
        let mut listings_end = header_bytes;
        for _ in 0..input.word()? {
            let term = input.string()?;
            ensure!(
                !term.is_empty() && terms.last().is_none_or(|previous| previous.term < term),
                InvalidRunSnafu {
                    reason: "empty or out-of-order term"
                }
            );
            let list_count = input.word()?;
            ensure!(
                list_count > 0,
                InvalidRunSnafu {
                    reason: "term without postings"
                }
            );
            let mut listings: Vec<PostingList> = Vec::new();
            for _ in 0..list_count {
                let file_id = input.word()?;
                let start = input.word()?;
                let len = input.word()?;
                let file = usize::try_from(file_id)
                    .ok()
                    .and_then(|id| files.get(id))
                    .context(InvalidRunSnafu {
                        reason: "unknown posting file ID",
                    })?;
                ensure!(
                    listings.last().is_none_or(|list| list.file_id < file_id)
                        && start == listings_end
                        && len > 0
                        && file.row_count > 0,
                    InvalidRunSnafu {
                        reason: "invalid posting list"
                    }
                );
                listings_end = add(start, len)?;
                listings.push(PostingList {
                    file_id,
                    bytes: start..listings_end,
                });
            }
            terms.push(TermEntry { term, listings });
        }
        ensure!(
            input.0.is_empty() && listings_end == positions_end,
            InvalidRunSnafu {
                reason: "invalid header or postings size"
            }
        );
        Ok(Self {
            files,
            terms,
            postings: header_bytes..listings_end,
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

    fn string(&mut self) -> Result<&'a str> {
        let len = self.word()?;
        std::str::from_utf8(self.take(len)?)
            .ok()
            .context(InvalidRunSnafu {
                reason: "invalid UTF-8 in header",
            })
    }
}

#[cfg(test)]
mod tests;
