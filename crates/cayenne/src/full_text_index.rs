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
//!
//! The publication contract is to upload the run first, then add its
//! [`IndexRunRecord`] in the transaction that publishes the covered data files.
//! Readers use the data snapshot and its deletion vectors to decide which
//! postings are visible. When compaction replaces some covered files, the run
//! can still serve its other files. Reclamation waits until no retained snapshot
//! can read any covered file. Reclamation therefore uses run coverage and the
//! retained snapshots, including for objects under `_fts_index/`. Uploaded
//! objects with unresolved publication outcomes must survive orphan collection.
//! Inline and memory-tier rows get persisted runs when a checkpoint writes
//! their Vortex files.

use std::collections::BTreeMap;
use std::ops::Range;

use object_store::path::Path;
use snafu::{OptionExt, Snafu, ensure};

use crate::metadata::IndexRunRecord;

/// Identifier of the binary encoding specified by this module.
pub const ENCODING_V1: u64 = 1;
const WORD: u64 = 8;
const PREFIX_BYTES: u64 = 2 * WORD;
const LISTING_ENTRY_BYTES: u64 = 3 * WORD;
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
pub fn object_path(table_root: &Path, record: &IndexRunRecord) -> Path {
    table_root
        .clone()
        .join(INDEX_DIR)
        .join(record.index_key.as_str())
        .join(record.run_name.as_str())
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

/// A complete run object and the metastore record that publishes it.
pub struct EncodedRun {
    /// Bytes to upload before publishing the record.
    pub bytes: Vec<u8>,
    /// Metastore record for the uploaded object.
    pub record: IndexRunRecord,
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

struct Document {
    row: u64,
    positions: Vec<u64>,
}

/// Encode the indexed column of the supplied files in canonical order.
///
/// # Errors
/// Returns an error for duplicate or invalid file paths, invalid token data,
/// or a run whose size cannot be represented.
pub fn encode_run(
    table_id: &str,
    column: &FullTextColumn<'_>,
    files: &[IndexedFile<'_>],
) -> Result<EncodedRun> {
    let mut files: Vec<_> = files.iter().collect();
    files.sort_unstable_by_key(|file| file.name);
    let mut terms: BTreeMap<&str, BTreeMap<u64, Vec<Document>>> = BTreeMap::new();
    let mut row_count = 0;
    let mut header_bytes = PREFIX_BYTES + 2 * WORD;
    let mut positions_bytes = 0;
    for (file_id, file) in files.iter().enumerate() {
        validate_file_name(file.name)?;
        ensure!(
            file_id == 0 || files[file_id - 1].name != file.name,
            InvalidRunSnafu {
                reason: "duplicate data file"
            }
        );
        row_count = add(row_count, file.rows.len() as u64)?;
        header_bytes = add(header_bytes, add(3 * WORD, file.name.len() as u64)?)?;
        for (row, document) in file.rows.iter().enumerate() {
            ensure!(
                document.byte_len > 0 || document.tokens.is_empty(),
                InvalidRunSnafu {
                    reason: "tokens in a zero-length field"
                }
            );
            for token in document.tokens {
                ensure!(
                    !token.term.is_empty(),
                    InvalidRunSnafu {
                        reason: "empty term"
                    }
                );
                let documents = terms
                    .entry(token.term)
                    .or_default()
                    .entry(file_id as u64)
                    .or_default();
                if let Some(doc) = documents.last_mut().filter(|doc| doc.row == row as u64) {
                    ensure!(
                        doc.positions
                            .last()
                            .is_none_or(|previous| *previous < token.position),
                        InvalidRunSnafu {
                            reason: "positions for a row and term must increase"
                        }
                    );
                    doc.positions.push(token.position);
                } else {
                    documents.push(Document {
                        row: row as u64,
                        positions: vec![token.position],
                    });
                }
                positions_bytes = add(positions_bytes, WORD)?;
            }
        }
    }

    let mut listings_bytes = 0;
    for (term, file_lists) in &terms {
        let file_lists_bytes = mul(file_lists.len() as u64, 3 * WORD)?;
        header_bytes = add(
            header_bytes,
            add(add(2 * WORD, term.len() as u64)?, file_lists_bytes)?,
        )?;
        for documents in file_lists.values() {
            listings_bytes = add(
                listings_bytes,
                mul(documents.len() as u64, LISTING_ENTRY_BYTES)?,
            )?;
        }
    }
    let positions_start = add(header_bytes, listings_bytes)?;
    let row_lengths_start = add(positions_start, positions_bytes)?;
    let size_bytes = add(row_lengths_start, mul(row_count, WORD)?)?;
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
    write_word(&mut bytes, files.len() as u64);
    let mut row_lengths_offset = row_lengths_start;
    for file in &files {
        write_str(&mut bytes, file.name);
        write_word(&mut bytes, file.rows.len() as u64);
        write_word(&mut bytes, row_lengths_offset);
        row_lengths_offset += file.rows.len() as u64 * WORD;
    }
    write_word(&mut bytes, terms.len() as u64);
    let mut listing_offset = header_bytes;
    for (term, file_lists) in &terms {
        write_str(&mut bytes, term);
        write_word(&mut bytes, file_lists.len() as u64);
        for (&file_id, documents) in file_lists {
            let list_len = documents.len() as u64 * LISTING_ENTRY_BYTES;
            write_word(&mut bytes, file_id);
            write_word(&mut bytes, listing_offset);
            write_word(&mut bytes, list_len);
            listing_offset += list_len;
        }
    }

    let documents = || terms.values().flat_map(BTreeMap::values).flatten();
    let mut positions_offset = positions_start;
    for doc in documents() {
        write_word(&mut bytes, doc.row);
        write_word(&mut bytes, doc.positions.len() as u64);
        write_word(&mut bytes, positions_offset);
        positions_offset += doc.positions.len() as u64 * WORD;
    }
    for doc in documents() {
        for &position in &doc.positions {
            write_word(&mut bytes, position);
        }
    }
    for file in files {
        for row in file.rows {
            write_word(&mut bytes, row.byte_len);
        }
    }
    debug_assert_eq!(bytes.len(), capacity);
    let record = IndexRunRecord {
        table_id: table_id.to_owned(),
        index_key: column.index_key(),
        run_name: format!("{}.fts", blake3::hash(&bytes).to_hex()),
        row_count,
        size_bytes,
    };
    Ok(EncodedRun { bytes, record })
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
    /// Byte range of the listing. Each entry is three u64 words.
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
    /// Byte range of the entire positions section.
    pub positions: Range<u64>,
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
            encoding == ENCODING_V1,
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
                        && len.is_multiple_of(LISTING_ENTRY_BYTES)
                        && len / LISTING_ENTRY_BYTES <= file.row_count,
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
        let positions_bytes = positions_end
            .checked_sub(listings_end)
            .context(InvalidRunSnafu {
                reason: "listings overlap row lengths",
            })?;
        ensure!(
            input.0.is_empty()
                && positions_bytes.is_multiple_of(WORD)
                && (positions_bytes == 0) == terms.is_empty()
                && positions_bytes / WORD >= (listings_end - header_bytes) / LISTING_ENTRY_BYTES,
            InvalidRunSnafu {
                reason: "invalid header or positions size"
            }
        );
        Ok(Self {
            files,
            terms,
            positions: listings_end..positions_end,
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
