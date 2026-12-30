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

//! The term dictionary of a run: a root that indexes dictionary pages, and pages that each
//! hold a local block index and their blocks. The crate documentation specifies the layout.

use std::ops::{Bound, Range};

use snafu::{OptionExt, ensure};

use crate::listing::write_varint;
use crate::{
    DICTIONARY_BLOCK_TERMS, Input, InvalidRunSnafu, PostingList, Result, SizeOverflowSnafu,
    TermEntry, add, write_str,
};

/// Encoded bytes a dictionary page aims for, its local block index included.
pub(crate) const PAGE_TARGET_BYTES: usize = 32 << 10;
/// Most blocks in one dictionary page.
pub(crate) const PAGE_MAX_BLOCKS: usize = 64;

/// One dictionary block as the encoder wrote it.
pub(crate) struct EncodedBlock {
    pub(crate) first_term: String,
    pub(crate) bytes: Vec<u8>,
    pub(crate) rows_byte_offset: u64,
    pub(crate) positions_byte_offset: u64,
}

/// The root entries and the pages section of `blocks`, in order. Each page takes blocks
/// while it stays within [`PAGE_TARGET_BYTES`] and [`PAGE_MAX_BLOCKS`], and at least one.
pub(crate) fn encode_pages(blocks: &[EncodedBlock]) -> (Vec<(String, u64)>, Vec<u8>) {
    let mut root = Vec::new();
    let mut pages = Vec::new();
    let mut start = 0;
    while start < blocks.len() {
        let mut end = start + 1;
        let mut page = encode_page(&blocks[start..end]);
        while end < blocks.len() && end - start < PAGE_MAX_BLOCKS {
            let larger = encode_page(&blocks[start..=end]);
            if larger.len() > PAGE_TARGET_BYTES {
                break;
            }
            page = larger;
            end += 1;
        }
        root.push((blocks[start].first_term.clone(), pages.len() as u64));
        pages.extend_from_slice(&page);
        start = end;
    }
    (root, pages)
}

fn encode_page(blocks: &[EncodedBlock]) -> Vec<u8> {
    let mut index = Vec::new();
    let mut offset = 0_u64;
    for block in blocks {
        write_str(&mut index, &block.first_term);
        write_varint(&mut index, offset);
        write_varint(&mut index, block.rows_byte_offset);
        write_varint(&mut index, block.positions_byte_offset);
        offset += block.bytes.len() as u64;
    }
    let data_len: usize = blocks.iter().map(|block| block.bytes.len()).sum();
    let mut page = Vec::with_capacity(index.len() + data_len + 8);
    write_varint(&mut page, index.len() as u64);
    write_varint(&mut page, blocks.len() as u64);
    page.extend_from_slice(&index);
    for block in blocks {
        page.extend_from_slice(&block.bytes);
    }
    page
}

/// One root entry: a page's first term and where the page starts.
struct PageEntry {
    first_term: String,
    /// From the start of the pages section.
    page_byte_offset: u64,
}

/// The first index of `entries` that can hold terms from `lower` to `upper`, and the end.
fn between<T>(
    entries: &[T],
    first_term: impl Fn(&T) -> &str,
    lower: Bound<&[u8]>,
    upper: Bound<&[u8]>,
) -> Range<usize> {
    let first = match lower {
        Bound::Included(value) | Bound::Excluded(value) => entries
            .partition_point(|entry| first_term(entry).as_bytes() <= value)
            .saturating_sub(1),
        Bound::Unbounded => 0,
    };
    let end = match upper {
        Bound::Included(value) => {
            entries.partition_point(|entry| first_term(entry).as_bytes() <= value)
        }
        Bound::Excluded(value) => {
            entries.partition_point(|entry| first_term(entry).as_bytes() < value)
        }
        Bound::Unbounded => entries.len(),
    };
    first..end.max(first)
}

/// For each of `sorted` (ascending), the last entry whose first term is at or before it, in
/// one merge pass over both lists.
fn locate_sorted<T>(
    entries: &[T],
    first_term: impl Fn(&T) -> &str,
    sorted: &[&str],
) -> Vec<Option<usize>> {
    let mut found = Vec::with_capacity(sorted.len());
    let mut next = 0;
    for &term in sorted {
        while next < entries.len() && first_term(&entries[next]) <= term {
            next += 1;
        }
        found.push(next.checked_sub(1));
    }
    found
}

/// The dictionary root of a run, kept in memory: one entry per dictionary page. Read the
/// pages a lookup needs with [`Self::page_bytes`] and decode them with [`Self::decode_page`].
pub struct DictionaryIndex {
    pages: Vec<PageEntry>,
    term_count: u64,
    file_count: u64,
    /// Byte range of the pages section in the run.
    pages_bytes: Range<u64>,
    /// Byte range of the ROWS section in the run.
    rows_bytes: Range<u64>,
    /// Byte range of the POSITIONS section in the run.
    positions_bytes: Range<u64>,
}

/// Where a run's sections are, for [`DictionaryIndex::decode_root`].
pub(crate) struct Sections {
    pub(crate) file_count: u64,
    pub(crate) rows_bytes: Range<u64>,
    pub(crate) positions_bytes: Range<u64>,
}

impl DictionaryIndex {
    /// Decode the root from `input`, which ends at `header_bytes` in the run, and check that
    /// the pages fill the rest of the header.
    pub(crate) fn decode_root(
        input: &mut Input<'_>,
        root_start: u64,
        header_bytes: u64,
        sections: Sections,
    ) -> Result<Self> {
        let before = input.0.len();
        let term_count = input.varint()?;
        let page_count = input.varint()?;
        let pages_bytes = input.varint()?;
        let mut pages: Vec<PageEntry> = Vec::new();
        for _ in 0..page_count {
            let page = PageEntry {
                first_term: input.string()?.to_owned(),
                page_byte_offset: input.varint()?,
            };
            ensure!(
                !page.first_term.is_empty()
                    && page.page_byte_offset < pages_bytes
                    && match pages.last() {
                        None => page.page_byte_offset == 0,
                        Some(previous) => {
                            previous.first_term < page.first_term
                                && previous.page_byte_offset < page.page_byte_offset
                        }
                    },
                InvalidRunSnafu {
                    reason: "dictionary root disagrees with its pages"
                }
            );
            pages.push(page);
        }
        let root_end = add(root_start, (before - input.0.len()) as u64)?;
        ensure!(
            add(root_end, pages_bytes)? == header_bytes,
            InvalidRunSnafu {
                reason: "dictionary pages size disagrees with the header size"
            }
        );
        let rows_len = sections.rows_bytes.end - sections.rows_bytes.start;
        let positions_len = sections.positions_bytes.end - sections.positions_bytes.start;
        ensure!(
            (term_count == 0) == pages.is_empty()
                && page_count <= term_count.div_ceil(DICTIONARY_BLOCK_TERMS as u64)
                && (term_count > 0 || (rows_len == 0 && positions_len == 0)),
            InvalidRunSnafu {
                reason: "listing sizes disagree with the section sizes"
            }
        );
        Ok(Self {
            pages,
            term_count,
            file_count: sections.file_count,
            pages_bytes: root_end..header_bytes,
            rows_bytes: sections.rows_bytes,
            positions_bytes: sections.positions_bytes,
        })
    }

    /// Number of terms.
    #[must_use]
    pub fn term_count(&self) -> u64 {
        self.term_count
    }

    /// Number of dictionary pages.
    #[must_use]
    pub fn page_count(&self) -> usize {
        self.pages.len()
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

    /// Byte range of the pages section in the run.
    #[must_use]
    pub fn pages_bytes(&self) -> Range<u64> {
        self.pages_bytes.clone()
    }

    /// Byte range of `page` in the run.
    ///
    /// # Panics
    /// Panics if `page` is out of range.
    #[must_use]
    pub fn page_bytes(&self, page: usize) -> Range<u64> {
        let start = self.pages_bytes.start + self.pages[page].page_byte_offset;
        let end = self
            .pages
            .get(page + 1)
            .map_or(self.pages_bytes.end, |next| {
                self.pages_bytes.start + next.page_byte_offset
            });
        start..end
    }

    /// The pages that can hold terms between `lower` and `upper`. Bounds compare UTF-8
    /// bytes, as terms sort.
    #[must_use]
    pub fn pages_between(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Range<usize> {
        between(&self.pages, |page| &page.first_term, lower, upper)
    }

    /// The page that can hold `term`, if any page can.
    #[must_use]
    pub fn page_of(&self, term: &str) -> Option<usize> {
        let bound = Bound::Included(term.as_bytes());
        let pages = self.pages_between(bound, bound);
        (!pages.is_empty()).then_some(pages.start)
    }

    /// [`Self::page_of`] for each of `sorted`, which must be in ascending order.
    #[must_use]
    pub fn pages_of_sorted(&self, sorted: &[&str]) -> Vec<Option<usize>> {
        locate_sorted(&self.pages, |page| &page.first_term, sorted)
    }

    /// Bytes this root holds in memory, approximately.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self
                .pages
                .iter()
                .map(|page| page.first_term.capacity() + size_of::<PageEntry>())
                .sum::<usize>()
    }

    /// Decode page `page` from its bytes, the [`Self::page_bytes`] range of the run, and
    /// check its block index against the root.
    ///
    /// # Errors
    /// Returns an error for a page that is malformed or disagrees with the root.
    pub fn decode_page(&self, page: usize, bytes: &[u8]) -> Result<DictionaryPage> {
        let entry = self
            .pages
            .get(page)
            .context(crate::BlockNotLoadedSnafu { block: page })?;
        let next_first_term = self.pages.get(page + 1).map(|next| next.first_term.clone());
        let mut input = Input(bytes);
        let index_bytes = input.varint()?;
        let block_count = input.varint()?;
        let index_start = bytes.len() - input.0.len();
        let blocks_start = usize::try_from(index_bytes)
            .ok()
            .and_then(|len| index_start.checked_add(len))
            .filter(|&start| start <= bytes.len())
            .context(InvalidRunSnafu {
                reason: "dictionary page disagrees with its block index",
            })?;
        let mut index = Input(&bytes[index_start..blocks_start]);
        let blocks_len = (bytes.len() - blocks_start) as u64;
        let rows_len = self.rows_bytes.end - self.rows_bytes.start;
        let positions_len = self.positions_bytes.end - self.positions_bytes.start;
        let mut blocks: Vec<DictionaryBlock> = Vec::new();
        for _ in 0..block_count {
            let block = DictionaryBlock {
                first_term: index.string()?.to_owned(),
                block_byte_offset: index.varint()?,
                rows_byte_offset: index.varint()?,
                positions_byte_offset: index.varint()?,
            };
            // Each block has terms, and each term has listings, so every offset increases.
            let ordered = match blocks.last() {
                None => block.block_byte_offset == 0 && block.first_term == entry.first_term,
                Some(previous) => {
                    previous.first_term < block.first_term
                        && previous.block_byte_offset < block.block_byte_offset
                        && previous.rows_byte_offset < block.rows_byte_offset
                        && previous.positions_byte_offset < block.positions_byte_offset
                }
            };
            ensure!(
                ordered
                    && next_first_term
                        .as_ref()
                        .is_none_or(|next| block.first_term < *next)
                    && block.block_byte_offset < blocks_len
                    && block.rows_byte_offset < rows_len
                    && block.positions_byte_offset < positions_len,
                InvalidRunSnafu {
                    reason: "dictionary page disagrees with its block index"
                }
            );
            blocks.push(block);
        }
        ensure!(
            index.0.is_empty() && !blocks.is_empty(),
            InvalidRunSnafu {
                reason: "dictionary page disagrees with its block index"
            }
        );
        Ok(DictionaryPage {
            blocks,
            bytes: bytes[blocks_start..].to_vec(),
            final_page: page + 1 == self.pages.len(),
            next_first_term,
            file_count: self.file_count,
            rows_bytes: self.rows_bytes.clone(),
            positions_bytes: self.positions_bytes.clone(),
        })
    }
}

/// One entry of a page's block index.
struct DictionaryBlock {
    first_term: String,
    /// From the start of the page's blocks.
    block_byte_offset: u64,
    rows_byte_offset: u64,
    positions_byte_offset: u64,
}

/// A decoded dictionary page: its block index and the bytes of its blocks, so each block
/// can be decoded on its own.
pub struct DictionaryPage {
    blocks: Vec<DictionaryBlock>,
    bytes: Vec<u8>,
    final_page: bool,
    next_first_term: Option<String>,
    file_count: u64,
    rows_bytes: Range<u64>,
    positions_bytes: Range<u64>,
}

impl DictionaryPage {
    /// Number of blocks in the page.
    #[must_use]
    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }

    /// The blocks of this page that can hold terms between `lower` and `upper`.
    #[must_use]
    pub fn blocks_between(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Range<usize> {
        between(&self.blocks, |block| &block.first_term, lower, upper)
    }

    /// The block of this page that can hold `term`, if any block can.
    #[must_use]
    pub fn block_of(&self, term: &str) -> Option<usize> {
        let bound = Bound::Included(term.as_bytes());
        let blocks = self.blocks_between(bound, bound);
        (!blocks.is_empty()).then_some(blocks.start)
    }

    /// [`Self::block_of`] for each of `sorted`, which must be in ascending order.
    #[must_use]
    pub fn blocks_of_sorted(&self, sorted: &[&str]) -> Vec<Option<usize>> {
        locate_sorted(&self.blocks, |block| &block.first_term, sorted)
    }

    /// Bytes this page holds in memory, approximately.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.bytes.capacity()
            + self
                .blocks
                .iter()
                .map(|block| block.first_term.capacity() + size_of::<DictionaryBlock>())
                .sum::<usize>()
    }

    /// Decode block `block` of this page and check it against the block index.
    ///
    /// # Errors
    /// Returns an error for a block that is malformed or disagrees with the index.
    pub fn decode_block(&self, block: usize) -> Result<Vec<TermEntry>> {
        self.decode_block_matching(block, |_, _| true)
    }

    /// Visit terms in order, passing each one's shared prefix length (in bytes) and suffix.
    /// Validate skipped entries and advance both posting offsets just as for retained ones.
    pub(crate) fn decode_block_matching(
        &self,
        block: usize,
        mut keep: impl FnMut(usize, &str) -> bool,
    ) -> Result<Vec<TermEntry>> {
        let entry = self
            .blocks
            .get(block)
            .context(crate::BlockNotLoadedSnafu { block })?;
        let next = self.blocks.get(block + 1);
        let start = usize::try_from(entry.block_byte_offset)
            .ok()
            .context(SizeOverflowSnafu)?;
        let end = match next {
            Some(next) => usize::try_from(next.block_byte_offset)
                .ok()
                .context(SizeOverflowSnafu)?,
            None => self.bytes.len(),
        };
        let mut input = Input(&self.bytes[start..end]);
        let last_of_run = self.final_page && next.is_none();
        let upper = next
            .map(|next| next.first_term.as_str())
            .or(self.next_first_term.as_deref());
        let mut rows_offset = entry.rows_byte_offset;
        let mut positions_offset = entry.positions_byte_offset;
        let mut terms: Vec<TermEntry> = Vec::new();
        let mut term = String::new();
        let mut count = 0;
        while !input.0.is_empty() {
            let shared = usize::try_from(input.varint()?)
                .ok()
                .filter(|&shared| term.is_char_boundary(shared))
                .context(InvalidRunSnafu {
                    reason: "invalid shared term prefix",
                })?;
            let suffix = input.string()?;
            // The common prefix cancels in the ordering check. Keep just one scratch
            // string for the next entry, even when neither term matches.
            let ordered = &term[shared..] < suffix;
            term.truncate(shared);
            term.push_str(suffix);
            ensure!(
                ordered
                    && count < DICTIONARY_BLOCK_TERMS
                    && (count != 0 || term == entry.first_term)
                    && upper.is_none_or(|upper| term.as_str() < upper),
                InvalidRunSnafu {
                    reason: "empty or out-of-order term"
                }
            );
            count += 1;
            let retain = keep(shared, suffix);
            let list_count = input.varint()?;
            ensure!(
                list_count > 0,
                InvalidRunSnafu {
                    reason: "term without postings"
                }
            );
            let mut listings = Vec::new();
            let mut last_file: Option<u64> = None;
            for _ in 0..list_count {
                let delta = input.varint()?;
                let file_id = match last_file {
                    None => Some(delta),
                    Some(last) if delta > 0 => last.checked_add(delta),
                    Some(_) => None,
                }
                .filter(|&id| id < self.file_count)
                .context(InvalidRunSnafu {
                    reason: "unknown or out-of-order posting file ID",
                })?;
                last_file = Some(file_id);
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
                let rows_bytes = rows..add(rows, rows_len)?;
                let positions_bytes = positions..add(positions, positions_len)?;
                if retain {
                    listings.push(PostingList {
                        file_id,
                        posting_count,
                        rows_bytes,
                        positions_bytes,
                    });
                }
            }
            if retain {
                terms.push(TermEntry {
                    term: term.clone(),
                    listings,
                });
            }
        }
        let rows_len = self.rows_bytes.end - self.rows_bytes.start;
        let positions_len = self.positions_bytes.end - self.positions_bytes.start;
        // A page's last block ends where the next page's first block starts, which this page
        // does not record: only the section ends bound it.
        let offsets_agree = match next {
            Some(next) => {
                rows_offset == next.rows_byte_offset
                    && positions_offset == next.positions_byte_offset
            }
            None if last_of_run => rows_offset == rows_len && positions_offset == positions_len,
            None => rows_offset <= rows_len && positions_offset <= positions_len,
        };
        ensure!(
            offsets_agree && count > 0 && (count == DICTIONARY_BLOCK_TERMS || last_of_run),
            InvalidRunSnafu {
                reason: "dictionary index disagrees with its blocks"
            }
        );
        Ok(terms)
    }
}
