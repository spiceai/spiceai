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

//! An immutable run that answers "which rows of this file contain this
//! substring" exactly, for one string column of one physical data file.
//!
//! # Why the answer is exact
//!
//! A token is a maximal run of ASCII alphanumeric bytes, kept byte for byte.
//! An occurrence of an ASCII alphanumeric needle in a value is itself a run of
//! such bytes, so it lies inside exactly one maximal run: the needle is a
//! substring of the value if and only if it is a substring of one of the
//! value's tokens. Every byte of a multi-byte UTF-8 character is outside ASCII,
//! so such a character always separates tokens.
//!
//! Tokens shorter than [`MIN_NEEDLE_BYTES`] cannot contain a needle and are not
//! stored. Longer tokens are never truncated or dropped: a file whose tokens do
//! not fit [`BuildLimits`] has no run at all ([`BuildError::OverLimit`]).
//! A NULL or empty value has no token, so no needle selects its row.
//!
//! # Format
//!
//! Integers are little-endian. There is no padding.
//!
//! | Section | Encoding |
//! |---|---|
//! | Prefix | seven u64: encoding, header bytes, row count, data file bytes, token count, token text bytes, data file name bytes |
//! | Data file name | UTF-8 |
//! | Token text | every token in byte order, each followed by a zero byte |
//! | Token starts | one u32 per token: its offset in the token text |
//! | Posting offsets | one u64 per token and one more: absolute offsets, the last the end of the run |
//! | Postings | per token: a kind byte, then the row numbers |
//!
//! The header is everything before the postings. A posting of kind 0 is a
//! strictly increasing list of u32 row numbers; one of kind 1 is a serialized
//! roaring bitmap. No token holds a zero byte, so a search of the whole token
//! text never matches across two tokens.

use std::collections::HashMap;
use std::io::Cursor;
use std::ops::Range;

use bytes::Bytes;
use memchr::memmem;
use roaring::RoaringBitmap;
use snafu::{OptionExt, Snafu, ensure};

use crate::{InvalidRunSnafu, Result, SizeOverflowSnafu, UnsupportedEncodingSnafu};

/// Identity of the tokenizer and the encoding: part of the index key, so a
/// change to either never reads a run of the other.
pub const ANALYZER_ID: &str = "like_exact_alnum_v1";

/// Prefix of the index key of every containment run. It keeps the `fts-`
/// prefix of the full-text namespace, whose storage directory these runs share.
pub const INDEX_KEY_PREFIX: &str = "fts-like-v1-";

/// Shortest needle a run answers.
pub const MIN_NEEDLE_BYTES: usize = 4;

/// Bytes of the fixed-size start of a run.
pub const PREFIX_BYTES: usize = 7 * 8;

const ENCODING: u64 = 2;
const RUN_SUFFIX: &str = ".like";
const KIND_LIST: u8 = 0;
const KIND_BITMAP: u8 = 1;
/// Rows a posting holds as a list; one with more is a bitmap.
const MAX_LIST_ROWS: usize = 16;
/// Encoded bytes of the longest list posting.
const MAX_LIST_BYTES: u64 = 1 + 4 * MAX_LIST_ROWS as u64;
/// Bytes a token's entry in the builder costs beyond its text and its rows.
const TOKEN_OVERHEAD_BYTES: usize = 96;

/// Metastore key of the runs over the column named `column`.
#[must_use]
pub fn index_key(column: &str) -> String {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cayenne:containment-index");
    digest.update(ANALYZER_ID.as_bytes());
    digest.update(&ENCODING.to_le_bytes());
    digest.update(column.as_bytes());
    format!("{INDEX_KEY_PREFIX}{}", digest.finalize().to_hex())
}

/// Name of the run over the data file named `data_file`.
///
/// The name is the file's own, so a reader finds a file's run without opening
/// any. A data file never changes and is never reused, and encoding is
/// deterministic, so a name only ever stands for one content.
#[must_use]
pub fn run_name(data_file: &str) -> String {
    format!("{data_file}{RUN_SUFFIX}")
}

/// The data file the run named `run_name` covers.
#[must_use]
pub fn covered_file(run_name: &str) -> Option<&str> {
    run_name
        .strip_suffix(RUN_SUFFIX)
        .filter(|file| !file.is_empty())
}

/// The needle of a `LIKE` pattern a run answers: `%needle%` whose needle is at
/// least [`MIN_NEEDLE_BYTES`] ASCII alphanumeric bytes. `None` for every other
/// pattern, including one with an escape or an inner wildcard.
#[must_use]
pub fn needle(pattern: &str) -> Option<&str> {
    let inner = pattern.strip_prefix('%')?.strip_suffix('%')?;
    (inner.len() >= MIN_NEEDLE_BYTES && inner.bytes().all(|byte| byte.is_ascii_alphanumeric()))
        .then_some(inner)
}

/// The tokens of `text` a needle can lie in.
fn tokens(text: &str) -> impl Iterator<Item = &[u8]> {
    text.as_bytes()
        .split(|byte| !byte.is_ascii_alphanumeric())
        .filter(|token| token.len() >= MIN_NEEDLE_BYTES)
}

/// Bounds on what one run may hold.
#[derive(Clone, Copy, Debug)]
pub struct BuildLimits {
    /// Estimated bytes the builder may hold while it collects tokens.
    pub memory_bytes: usize,
    /// Bytes of the header, which a reader holds whole.
    pub header_bytes: usize,
}

/// Why a file has no run.
#[derive(Debug, Snafu, PartialEq, Eq)]
pub enum BuildError {
    /// The file's tokens do not fit the limits, so the file stays uncovered.
    #[snafu(display("The tokens of the data file do not fit the index limits"))]
    OverLimit,
    /// The rows given do not describe the file.
    #[snafu(display("Invalid index input: {reason}"))]
    InvalidInput {
        /// What is wrong with them.
        reason: &'static str,
    },
}

enum Rows {
    List(Vec<u32>),
    Bitmap(RoaringBitmap),
}

impl Rows {
    /// Adds `row` and returns an estimate of the bytes it added.
    fn insert(&mut self, row: u32) -> usize {
        match self {
            Self::List(rows) => {
                // One row's tokens arrive together.
                if rows.last() == Some(&row) {
                    return 0;
                }
                if rows.len() < MAX_LIST_ROWS {
                    rows.push(row);
                    return size_of::<u32>();
                }
                let mut bitmap: RoaringBitmap = rows.iter().copied().collect();
                bitmap.insert(row);
                *self = Self::Bitmap(bitmap);
                size_of::<RoaringBitmap>()
            }
            // Two bytes in a sparse container; a dense one costs less.
            Self::Bitmap(rows) => usize::from(rows.insert(row)) * size_of::<u16>(),
        }
    }

    fn encode(self, out: &mut Vec<u8>) -> Result<(), BuildError> {
        let mut bitmap = match self {
            Self::List(rows) => rows.into_iter().collect(),
            Self::Bitmap(rows) => rows,
        };
        if bitmap.len() <= MAX_LIST_ROWS as u64 {
            out.push(KIND_LIST);
            for row in &bitmap {
                out.extend_from_slice(&row.to_le_bytes());
            }
            return Ok(());
        }
        bitmap.optimize();
        out.push(KIND_BITMAP);
        bitmap
            .serialize_into(out)
            .map_err(|_| BuildError::OverLimit)
    }
}

/// Collects the tokens of one data file's column.
pub struct RunBuilder {
    limits: BuildLimits,
    tokens: HashMap<Box<[u8]>, Rows>,
    /// Every row given, NULL rows included: the run covers the file only if
    /// this is each of its rows once.
    seen: RoaringBitmap,
    rows_given: u64,
    memory_bytes: usize,
    header_bytes: usize,
}

impl RunBuilder {
    /// An empty builder bounded by `limits`.
    #[must_use]
    pub fn new(limits: BuildLimits) -> Self {
        Self {
            limits,
            tokens: HashMap::new(),
            seen: RoaringBitmap::new(),
            rows_given: 0,
            memory_bytes: 0,
            header_bytes: PREFIX_BYTES,
        }
    }

    /// Adds the value of the physical row `row`; `None` for NULL.
    ///
    /// # Errors
    /// Returns [`BuildError::OverLimit`] once the file cannot have a run.
    pub fn add_row(&mut self, row: u64, value: Option<&str>) -> Result<(), BuildError> {
        let row = u32::try_from(row).ok().context(OverLimitSnafu)?;
        self.rows_given += 1;
        self.seen.insert(row);
        for token in tokens(value.unwrap_or_default()) {
            if let Some(rows) = self.tokens.get_mut(token) {
                self.memory_bytes += rows.insert(row);
            } else {
                self.memory_bytes += token.len() + TOKEN_OVERHEAD_BYTES;
                // Its text and separator, its start and its posting offset.
                self.header_bytes += token.len() + 1 + 4 + 8;
                self.tokens.insert(Box::from(token), Rows::List(vec![row]));
            }
            ensure!(
                self.memory_bytes <= self.limits.memory_bytes
                    && self.header_bytes <= self.limits.header_bytes,
                OverLimitSnafu
            );
        }
        Ok(())
    }

    /// Estimated bytes the builder holds.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.memory_bytes
    }

    /// Encodes the run over the data file named `data_file`, of `row_count`
    /// rows and `data_file_bytes` bytes.
    ///
    /// # Errors
    /// Returns an error unless every row of the file was given exactly once.
    pub fn finish(
        self,
        data_file: &str,
        data_file_bytes: u64,
        row_count: u64,
    ) -> Result<Vec<u8>, BuildError> {
        ensure!(
            self.rows_given == row_count
                && self.seen.len() == row_count
                && self
                    .seen
                    .max()
                    .is_none_or(|last| u64::from(last) < row_count),
            InvalidInputSnafu {
                reason: "the rows given are not each row of the data file once"
            }
        );
        let mut tokens: Vec<_> = self.tokens.into_iter().collect();
        tokens.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        let text_bytes: usize = tokens.iter().map(|(token, _)| token.len() + 1).sum();
        let header_bytes =
            PREFIX_BYTES + data_file.len() + text_bytes + tokens.len() * 4 + (tokens.len() + 1) * 8;
        let mut run = Vec::with_capacity(header_bytes);
        for word in [
            ENCODING,
            header_bytes as u64,
            row_count,
            data_file_bytes,
            tokens.len() as u64,
            text_bytes as u64,
            data_file.len() as u64,
        ] {
            run.extend_from_slice(&word.to_le_bytes());
        }
        run.extend_from_slice(data_file.as_bytes());
        for (token, _) in &tokens {
            run.extend_from_slice(token);
            run.push(0);
        }
        let mut start = 0_usize;
        for (token, _) in &tokens {
            let start_word = u32::try_from(start).ok().context(OverLimitSnafu)?;
            run.extend_from_slice(&start_word.to_le_bytes());
            start += token.len() + 1;
        }
        let mut postings = Vec::new();
        for (_, rows) in tokens {
            run.extend_from_slice(&((header_bytes + postings.len()) as u64).to_le_bytes());
            rows.encode(&mut postings)?;
        }
        run.extend_from_slice(&((header_bytes + postings.len()) as u64).to_le_bytes());
        debug_assert_eq!(run.len(), header_bytes);
        run.append(&mut postings);
        Ok(run)
    }
}

/// Where a needle's rows are.
#[derive(Debug, PartialEq, Eq)]
pub enum Matches {
    /// Byte ranges in the run of the postings whose union is the answer, in
    /// increasing order. None means that no row contains the needle.
    Postings(Vec<Range<u64>>),
    /// More postings match than the limits allow reading.
    OverLimit,
}

/// Bounds on the postings one needle may select.
#[derive(Clone, Copy, Debug)]
pub struct MatchLimits {
    /// Postings of any size.
    pub postings: usize,
    /// Postings larger than the longest row list, which only a bitmap can be.
    pub bitmaps: usize,
}

/// The decoded header of a run: its token dictionary and posting offsets.
#[derive(Debug)]
pub struct Dictionary {
    header: Bytes,
    row_count: u64,
    data_file_bytes: u64,
    name: Range<usize>,
    text: Range<usize>,
    starts: Range<usize>,
    offsets: Range<usize>,
}

impl Dictionary {
    /// Bytes of the header, from the first [`PREFIX_BYTES`] bytes of a run of
    /// `run_bytes` bytes.
    ///
    /// # Errors
    /// Returns an error for another encoding or a header outside the run.
    pub fn header_bytes(prefix: &[u8], run_bytes: u64) -> Result<u64> {
        let encoding = word_at(prefix, 0)?;
        ensure!(encoding == ENCODING, UnsupportedEncodingSnafu { encoding });
        let header_bytes = word_at(prefix, 8)?;
        ensure!(
            (PREFIX_BYTES as u64..=run_bytes).contains(&header_bytes),
            InvalidRunSnafu {
                reason: "header size outside the run"
            }
        );
        Ok(header_bytes)
    }

    /// Decodes `header`, exactly the header of a run of `run_bytes` bytes, and
    /// checks every offset it holds.
    ///
    /// # Errors
    /// Returns an error for a header that is not one this module encodes.
    pub fn decode(header: Bytes, run_bytes: u64) -> Result<Self> {
        ensure!(
            Self::header_bytes(&header, run_bytes)? == header.len() as u64,
            InvalidRunSnafu {
                reason: "truncated header"
            }
        );
        let size = |at| -> Result<usize> {
            usize::try_from(word_at(&header, at)?)
                .ok()
                .context(SizeOverflowSnafu)
        };
        let row_count = word_at(&header, 16)?;
        let data_file_bytes = word_at(&header, 24)?;
        let count = size(32)?;
        let section = |start: usize, bytes: Option<usize>| -> Result<Range<usize>> {
            let end = bytes
                .and_then(|bytes| start.checked_add(bytes))
                .context(SizeOverflowSnafu)?;
            Ok(start..end)
        };
        let name = section(PREFIX_BYTES, Some(size(48)?))?;
        let text = section(name.end, Some(size(40)?))?;
        let starts = section(text.end, count.checked_mul(4))?;
        let offsets = section(
            starts.end,
            count.checked_add(1).and_then(|count| count.checked_mul(8)),
        )?;
        ensure!(
            offsets.end == header.len(),
            InvalidRunSnafu {
                reason: "header sections do not fill the header"
            }
        );
        let dictionary = Self {
            header,
            row_count,
            data_file_bytes,
            name,
            text,
            starts,
            offsets,
        };
        dictionary.validate(run_bytes)?;
        Ok(dictionary)
    }

    fn validate(&self, run_bytes: u64) -> Result<()> {
        let text = &self.header[self.text.clone()];
        let count = self.token_count();
        // Each token starts where the one before it ended, after a zero byte.
        let mut previous: &[u8] = &[];
        for index in 0..count {
            let start = self.start(index);
            let end = if index + 1 < count {
                self.start(index + 1)
            } else {
                text.len()
            };
            let token = text
                .get(start..end)
                .and_then(<[u8]>::split_last)
                .filter(|(separator, token)| {
                    **separator == 0
                        && token.len() >= MIN_NEEDLE_BYTES
                        && token.iter().all(u8::is_ascii_alphanumeric)
                        && previous < *token
                })
                .map(|(_, token)| token)
                .context(InvalidRunSnafu {
                    reason: "invalid token",
                })?;
            previous = token;
            ensure!(
                self.offset(index) < self.offset(index + 1),
                InvalidRunSnafu {
                    reason: "invalid posting offset"
                }
            );
        }
        ensure!(
            (count > 0 || text.is_empty())
                && (count == 0 || self.start(0) == 0)
                && self.offset(0) == self.header.len() as u64
                && self.offset(count) == run_bytes,
            InvalidRunSnafu {
                reason: "postings do not fill the run"
            }
        );
        Ok(())
    }

    /// Rows of the covered data file.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// Whether the run covers the data file named `name` of `bytes` bytes.
    #[must_use]
    pub fn covers(&self, name: &str, bytes: u64) -> bool {
        &self.header[self.name.clone()] == name.as_bytes() && self.data_file_bytes == bytes
    }

    /// Bytes the dictionary holds in memory.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>() + self.header.len()
    }

    /// Tokens in the dictionary.
    #[must_use]
    pub fn token_count(&self) -> usize {
        self.starts.len() / 4
    }

    fn start(&self, index: usize) -> usize {
        let at = self.starts.start + index * 4;
        let mut word = [0; 4];
        word.copy_from_slice(&self.header[at..at + 4]);
        u32::from_le_bytes(word) as usize
    }

    fn offset(&self, index: usize) -> u64 {
        let at = self.offsets.start + index * 8;
        let mut word = [0; 8];
        word.copy_from_slice(&self.header[at..at + 8]);
        u64::from_le_bytes(word)
    }

    /// The index of the token that holds byte `at` of the token text.
    fn token_at(&self, at: usize) -> usize {
        let (mut low, mut high) = (0, self.token_count());
        while low < high {
            let middle = low + (high - low) / 2;
            if self.start(middle) <= at {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low.saturating_sub(1)
    }

    /// The postings of every token that contains `needle`, which must be one
    /// [`needle`] returned.
    #[must_use]
    pub fn matches(&self, needle: &str, limits: MatchLimits) -> Matches {
        debug_assert!(
            needle.len() >= MIN_NEEDLE_BYTES
                && needle.bytes().all(|byte| byte.is_ascii_alphanumeric())
        );
        let text = &self.header[self.text.clone()];
        let finder = memmem::Finder::new(needle.as_bytes());
        let mut postings = Vec::new();
        let mut bitmaps = 0;
        let mut from = 0;
        while let Some(found) = finder.find(&text[from..]) {
            let token = self.token_at(from + found);
            let posting = self.offset(token)..self.offset(token + 1);
            bitmaps += usize::from(posting.end - posting.start > MAX_LIST_BYTES);
            postings.push(posting);
            if postings.len() > limits.postings || bitmaps > limits.bitmaps {
                return Matches::OverLimit;
            }
            // One match per token is enough.
            if token + 1 == self.token_count() {
                break;
            }
            from = self.start(token + 1);
        }
        Matches::Postings(postings)
    }
}

fn word_at(bytes: &[u8], at: usize) -> Result<u64> {
    let mut word = [0; 8];
    word.copy_from_slice(bytes.get(at..at + 8).context(InvalidRunSnafu {
        reason: "truncated integer",
    })?);
    Ok(u64::from_le_bytes(word))
}

/// Adds the rows of one encoded posting of a run over `row_count` rows to
/// `rows`.
///
/// # Errors
/// Returns an error for a posting that is not one this module encodes, or that
/// names a row outside the file.
pub fn add_posting(posting: &[u8], row_count: u64, rows: &mut RoaringBitmap) -> Result<()> {
    let invalid = InvalidRunSnafu {
        reason: "invalid posting",
    };
    let (kind, body) = posting.split_first().context(invalid)?;
    let decoded = match *kind {
        KIND_LIST => {
            let (words, rest) = body.as_chunks::<4>();
            ensure!(rest.is_empty() && !words.is_empty(), invalid);
            let list: Vec<u32> = words.iter().map(|word| u32::from_le_bytes(*word)).collect();
            RoaringBitmap::from_sorted_iter(list)
                .ok()
                .context(invalid)?
        }
        KIND_BITMAP => {
            let mut input = Cursor::new(body);
            let bitmap = RoaringBitmap::deserialize_from(&mut input)
                .ok()
                .context(invalid)?;
            ensure!(input.position() == body.len() as u64, invalid);
            bitmap
        }
        _ => return invalid.fail(),
    };
    ensure!(
        decoded
            .max()
            .is_some_and(|last| u64::from(last) < row_count),
        invalid
    );
    *rows |= decoded;
    Ok(())
}

#[cfg(test)]
mod tests;
