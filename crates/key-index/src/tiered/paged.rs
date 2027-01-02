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

//! A run read a page at a time, so an index can be larger than memory.
//!
//! An [`IndexRun`] keeps every word, slot and posting in memory. A
//! [`PagedRun`] holds only what finds a page: the first word of each key page,
//! and each page's place and checksum in the run's file. Its words and
//! postings are in key pages of [`WORDS_PER_PAGE`] words, and each
//! [`KEY_PAGES_PER_FILTER`] of those have one filter page, which turns away
//! nearly every word the run does not hold without reading a key page.
//!
//! ```text
//! prefix | page* | trailer | trailer offset u64 | trailer length u64
//!        | trailer checksum u64 | magic
//! prefix: as a resident run's, through its row count (see `persist`)
//! trailer: starts with the prefix's magic, version and kind; the version
//!          covers the filters' hash and layout too
//! key page: words u32 | rows u32 | postings u32 | u64 * words
//!           | u32 * words (slots, offsets within the page) | postings bytes
//! filter page: [u32; 8] * blocks
//! ```
//!
//! A key page holds at most [`MAX_PAGE_ROWS`] rows, so a word of more rows
//! takes several pages. Each after the first starts with the word and is
//! listed as continued.
//!
//! # Contract
//!
//! This module does no I/O. A caller asks which pages a lookup needs
//! ([`PagedRun::needed`]), reads and decodes them ([`PagedRun::decode_page`],
//! which checks each against the trailer), and looks up. A lookup that lacks a
//! page is an error, never an absent key: a caller that took a page it could
//! not read for a miss would store a second row for a key it already holds.

use std::any::Any;
use std::collections::{BTreeSet, HashMap};
use std::io::Write;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use hash_index::SplitBlockBloomFilter;
use snafu::{ResultExt, Snafu, ensure};

use super::{
    IndexRun, Interleaved, MAX_FILE_NAME_BYTES, MAX_RUN_FILES, ReadSnafu, Renumbered,
    StoredPostings, WordSink, WriteSnafu, file_names_bytes, postings_intact, put_word,
    stored_postings, word_hash,
};
use crate::persist::{self, Reader};
use crate::word_proof;

/// Words in each key page but the last: about 6 KiB for unique keys.
pub const WORDS_PER_PAGE: usize = 512;
/// Key pages one filter page covers: about 16 KiB of filter.
pub const KEY_PAGES_PER_FILTER: usize = 16;
/// The most rows a key page holds, which bounds its size whatever the keys.
pub const MAX_PAGE_ROWS: usize = 8192;
/// The most key pages a run has, so that every page's number fits a `u32`.
const MAX_KEY_PAGES: usize = 1 << 31;

const PAGED_EXTENSION: &str = "prun";
const FOOTER_BYTES: usize = 28;
const FOOTER_MAGIC: u32 = u32::from_le_bytes(*b"CIDP");
const FILTER_BLOCK_BYTES: usize = 32;

/// A page of a run's file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PageId {
    /// The filter over the words of [`KEY_PAGES_PER_FILTER`] key pages.
    Filter(u32),
    /// Words and their postings.
    Keys(u32),
}

/// Where a page is in the run's file, and what its bytes hash to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PageRef {
    offset: u64,
    len: u32,
    checksum: u64,
}

/// A decoded page, which knows the run it is of.
#[derive(Debug)]
pub struct Page {
    run: u64,
    id: PageId,
    contents: Contents,
}

#[derive(Debug)]
enum Contents {
    Filter(SplitBlockBloomFilter),
    Keys {
        words: Box<[u64]>,
        slots: Box<[u32]>,
        postings: Box<[u8]>,
    },
}

impl Page {
    /// The run the page is of ([`PagedRun::id`]).
    #[must_use]
    pub fn run(&self) -> u64 {
        self.run
    }

    /// Which of the run's pages it is.
    #[must_use]
    pub fn id(&self) -> PageId {
        self.id
    }

    /// The same contents as another page.
    #[cfg(test)]
    pub(super) fn renamed(&self, run: u64, id: PageId) -> Self {
        let contents = match &self.contents {
            Contents::Keys {
                words,
                slots,
                postings,
            } => Contents::Keys {
                words: words.clone(),
                slots: slots.clone(),
                postings: postings.clone(),
            },
            Contents::Filter(_) => unreachable!("only key pages are renamed"),
        };
        Self { run, id, contents }
    }

    /// Heap bytes the page owns.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + match &self.contents {
                Contents::Filter(filter) => filter.memory_usage_bytes(),
                Contents::Keys {
                    words,
                    slots,
                    postings,
                } => size_of_val(&**words) + size_of_val(&**slots) + postings.len(),
            }
    }
}

/// A lookup needed a page it was not given.
#[derive(Debug, Snafu, PartialEq, Eq)]
#[snafu(display("Failed to look up a key: page {page:?} of index run {run} is not loaded."))]
pub struct MissingPage {
    /// The run ([`PagedRun::id`]).
    pub run: u64,
    /// The page.
    pub page: PageId,
}

/// The pages a batch of lookups in one run holds.
pub type Pages = HashMap<PageId, Arc<Page>>;

/// The lowest and highest encoded key ([`crate::KeyEncoder`]) of a run's rows.
/// Encoded keys order as their values, so for a key that leads with a
/// timestamp this is the span of time the run covers. Keys longer than
/// [`MAX_SPAN_KEY_BYTES`] are cut to it, which keeps their order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    /// The lowest key.
    pub min: Box<[u8]>,
    /// The highest key.
    pub max: Box<[u8]>,
}

impl KeyRange {
    /// The span of runs with these spans, or `None` when one is not known.
    pub(super) fn covering<'a>(ranges: impl Iterator<Item = Option<&'a Self>>) -> Option<Self> {
        let mut span: Option<Self> = None;
        for range in ranges {
            let range = range?;
            match &mut span {
                None => span = Some(range.clone()),
                Some(span) => {
                    if range.min < span.min {
                        span.min.clone_from(&range.min);
                    }
                    if range.max > span.max {
                        span.max.clone_from(&range.max);
                    }
                }
            }
        }
        span
    }
}

/// The bytes of a key a run's span compares, so spans take a fixed part of
/// memory at most.
const MAX_SPAN_KEY_BYTES: usize = 64;

fn span_key(key: &[u8]) -> &[u8] {
    &key[..key.len().min(MAX_SPAN_KEY_BYTES)]
}

/// The lowest and highest of the keys added.
#[derive(Debug, Default)]
pub(super) struct KeySpan {
    any: bool,
    min: Vec<u8>,
    max: Vec<u8>,
}

impl KeySpan {
    pub(super) fn add(&mut self, key: &[u8]) {
        let key = span_key(key);
        if !self.any || key < self.min.as_slice() {
            self.min.clear();
            self.min.extend_from_slice(key);
        }
        if !self.any || key > self.max.as_slice() {
            self.max.clear();
            self.max.extend_from_slice(key);
        }
        self.any = true;
    }

    pub(super) fn range(self) -> Option<KeyRange> {
        self.any.then(|| KeyRange {
            min: self.min.into(),
            max: self.max.into(),
        })
    }
}

/// The resident part of a paged run.
#[derive(Debug)]
pub struct PagedRun {
    /// Tells this run's pages from another's in a [`super::PageCache`].
    id: u64,
    /// The [`IndexRun`] or merge it was written from in this process, or 0.
    origin: u64,
    /// What its trailer hashes to, and so every page's checksum.
    checksum: u64,
    /// The index the run belongs to, as its owner names it.
    index: u128,
    encoding: u64,
    files: Box<[Arc<str>]>,
    rows: usize,
    /// Rows of each file, in the files' order.
    file_rows: Box<[u64]>,
    range: Option<KeyRange>,
    /// The first word of each key page.
    first_words: Box<[u64]>,
    /// The key pages whose first word is also the last of the page before.
    continued: Box<[u32]>,
    key_pages: Box<[PageRef]>,
    filter_pages: Box<[PageRef]>,
    /// What its owner keeps for as long as the run is held.
    attached: Option<Arc<dyn Any + Send + Sync>>,
}

pub(super) fn next_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "a run has at most `MAX_KEY_PAGES` pages, checked as it is written and opened"
)]
fn page_number(at: usize) -> u32 {
    at as u32
}

impl PagedRun {
    /// The run's identity in a page cache, unique in this process.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The index the run was written for.
    #[must_use]
    pub fn index(&self) -> u128 {
        self.index
    }

    /// Keeps `attached` until the last holder of the run lets go of it: an
    /// index, a view of one, or a merge. An owner that attaches a guard of the
    /// run's file so deletes no file a lookup can still read.
    #[must_use]
    pub fn with_attached(mut self, attached: Arc<dyn Any + Send + Sync>) -> Self {
        self.attached = Some(attached);
        self
    }

    /// What [`Self::with_attached`] was given.
    #[must_use]
    pub fn attached(&self) -> Option<&Arc<dyn Any + Send + Sync>> {
        self.attached.as_ref()
    }

    /// Takes the place of `written`, whose file this run was opened from, so
    /// that what is published is what the file holds. Returns whether it did:
    /// not when the two are of different files.
    #[must_use]
    pub fn stand_in_for(&mut self, written: &Self) -> bool {
        let same = self.checksum == written.checksum
            && self.index == written.index
            && self.encoding == written.encoding
            && self.files == written.files;
        if same {
            self.origin = written.origin;
        }
        same
    }

    pub(super) fn origin(&self) -> u64 {
        self.origin
    }

    pub(super) fn set_origin(&mut self, origin: u64) {
        self.origin = origin;
    }

    /// The name the run persists under: a digest of the files it covers and
    /// its row count, and `unique`, which the caller never uses twice. No later
    /// file can take the name, so a delete of it, however late, removes no
    /// other run.
    #[must_use]
    pub fn file_name(&self, unique: u128) -> String {
        let files = self.files.iter().map(|file| &**file);
        let digest = super::run_digest(files, self.rows as u64);
        format!("{digest:016x}-{unique:032x}.{PAGED_EXTENSION}")
    }

    /// [`IndexRun::describe`] of a paged run's file.
    ///
    /// # Errors
    ///
    /// As [`IndexRun::describe`].
    pub fn describe(prefix: &[u8]) -> persist::Result<Option<super::RunDescriptor>> {
        super::describe(prefix, persist::KIND_PAGED_RUN)
    }

    /// Whether `name` is one a run over `described`'s files and rows persists
    /// under ([`Self::file_name`]).
    #[must_use]
    pub fn is_name_of(name: &str, described: &super::RunDescriptor) -> bool {
        let files = described.files.iter().map(String::as_str);
        let digest = super::run_digest(files, described.rows);
        name.strip_suffix(PAGED_EXTENSION)
            .and_then(|name| name.strip_suffix('.'))
            .and_then(|name| name.split_once('-'))
            .is_some_and(|(files, _)| files == format!("{digest:016x}"))
    }

    /// [`crate::KeyEncoder::word_identity`] of the encoder that built the run.
    #[must_use]
    pub fn encoding(&self) -> u64 {
        self.encoding
    }

    /// The files the run covers, in the order of their ids.
    #[must_use]
    pub fn files(&self) -> &[Arc<str>] {
        &self.files
    }

    /// Rows the run indexes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rows
    }

    /// Whether the run indexes no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Rows of each of [`Self::files`], in their order.
    #[must_use]
    pub fn file_rows(&self) -> &[u64] {
        &self.file_rows
    }

    /// The span of the run's keys, when its writer was given it.
    #[must_use]
    pub fn key_range(&self) -> Option<&KeyRange> {
        self.range.as_ref()
    }

    /// Whether the run may hold the encoded `key`, by its span alone.
    #[must_use]
    pub fn may_hold(&self, key: &[u8]) -> bool {
        let key = span_key(key);
        self.range
            .as_ref()
            .is_none_or(|range| *range.min <= *key && key <= &*range.max)
    }

    /// The most bytes opening a run takes ([`Self::open`]), for reserving them
    /// before its trailer of `len` bytes is read: the trailer, and what is
    /// built from it. A file's name takes the most, with an allocation and a
    /// place in the set that checks for duplicates.
    #[must_use]
    pub const fn open_memory_bound(len: usize) -> usize {
        size_of::<Self>() + len.saturating_mul(10)
    }

    /// Bytes the run keeps with no page loaded.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + size_of_val(&*self.first_words)
            + size_of_val(&*self.continued)
            + size_of_val(&*self.key_pages)
            + size_of_val(&*self.filter_pages)
            + file_names_bytes(&self.files)
            + size_of_val(&*self.file_rows)
            + self
                .range
                .as_ref()
                .map_or(0, |range| range.min.len() + range.max.len())
    }

    /// Where `page` is in the run's file: its offset and length.
    #[must_use]
    pub fn page_bytes(&self, page: PageId) -> Option<std::ops::Range<u64>> {
        let page = self.page_ref(page)?;
        Some(page.offset..page.offset + u64::from(page.len))
    }

    fn page_ref(&self, page: PageId) -> Option<&PageRef> {
        match page {
            PageId::Filter(at) => self.filter_pages.get(at as usize),
            PageId::Keys(at) => self.key_pages.get(at as usize),
        }
    }

    /// The key pages that hold rows of `word` if any does.
    fn key_pages_of(&self, word: u64) -> std::ops::Range<usize> {
        let end = self.first_words.partition_point(|&first| first <= word);
        let Some(mut start) = end.checked_sub(1) else {
            return 0..0;
        };
        while self.first_words[start] == word
            && self.continued.binary_search(&page_number(start)).is_ok()
        {
            start -= 1;
        }
        start..end
    }

    /// The pages not in `pages` that looking up `words` needs next. A key page
    /// is asked for only once its filter page is loaded and admits the word,
    /// so a caller loads what this returns and asks again until it is empty,
    /// at most twice.
    #[must_use]
    pub fn needed(&self, words: &[u64], pages: &Pages) -> BTreeSet<PageId> {
        let mut needed = BTreeSet::new();
        for &word in words {
            for at in self.key_pages_of(word) {
                if let Err(MissingPage { page, .. }) = self.find(at, word, pages) {
                    needed.insert(page);
                }
            }
        }
        needed
    }

    /// `id` in `pages`, if what is there is that page of this run.
    fn held<'p>(&self, id: PageId, pages: &'p Pages) -> Result<&'p Page, MissingPage> {
        pages
            .get(&id)
            .filter(|page| page.run == self.id && page.id == id)
            .map(|page| &**page)
            .ok_or(MissingPage {
                run: self.id,
                page: id,
            })
    }

    /// The postings of `word` in key page `at`.
    fn find<'p>(
        &self,
        at: usize,
        word: u64,
        pages: &'p Pages,
    ) -> Result<Option<StoredPostings<'p>>, MissingPage> {
        let filter = self.held(
            PageId::Filter(page_number(at / KEY_PAGES_PER_FILTER)),
            pages,
        )?;
        if let Contents::Filter(filter) = &filter.contents
            && !filter.might_contain(word_hash(word))
        {
            return Ok(None);
        }
        let id = PageId::Keys(page_number(at));
        let Contents::Keys {
            words,
            slots,
            postings,
        } = &self.held(id, pages)?.contents
        else {
            return MissingPageSnafu {
                run: self.id,
                page: id,
            }
            .fail();
        };
        Ok(words
            .binary_search(&word)
            .ok()
            .map(|slot| stored_postings(slots[slot], postings)))
    }

    /// Call `f(file, position)` with each row of `word` until it stops, where
    /// `file` indexes [`Self::files`].
    ///
    /// # Errors
    ///
    /// When `pages` lacks a page the lookup needs ([`Self::needed`]). Nothing
    /// is known of the word then; `f` was not called.
    pub fn rows(
        &self,
        word: u64,
        pages: &Pages,
        mut f: impl FnMut(usize, u64) -> ControlFlow<()>,
    ) -> Result<ControlFlow<()>, MissingPage> {
        let range = self.key_pages_of(word);
        if range.len() > 1 {
            for at in range.clone() {
                self.find(at, word, pages)?;
            }
        }
        let files = self.files.len().max(1) as u64;
        for at in range {
            for posting in self.find(at, word, pages)?.into_iter().flatten() {
                let (file, position) = word_proof::decode_posting(posting, files);
                if f(usize::try_from(file).unwrap_or(usize::MAX), position).is_break() {
                    return Ok(ControlFlow::Break(()));
                }
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    /// The page `page` from `bytes`, read from [`Self::page_bytes`].
    ///
    /// # Errors
    ///
    /// When the bytes are not the ones the run was written with.
    pub fn decode_page(&self, page: PageId, bytes: &[u8]) -> persist::Result<Page> {
        use persist::Error;
        let stored = self.page_ref(page).ok_or(Error::Corrupt)?;
        ensure!(bytes.len() == stored.len as usize, persist::TruncatedSnafu);
        ensure!(
            hash_index::hash_key_bytes_oneshot(bytes) == stored.checksum,
            persist::ChecksumSnafu
        );
        let mut reader = Reader::new(bytes);
        let contents = match page {
            PageId::Filter(_) => {
                let (blocks, rest) = bytes.as_chunks::<FILTER_BLOCK_BYTES>();
                ensure!(rest.is_empty(), persist::CorruptSnafu);
                let mut words = Vec::with_capacity(blocks.len());
                for _ in blocks {
                    let block = reader.u32s(8)?;
                    words.push(<[u32; 8]>::try_from(block).map_err(|_| Error::Corrupt)?);
                }
                Contents::Filter(
                    SplitBlockBloomFilter::from_block_words(words).ok_or(Error::Corrupt)?,
                )
            }
            PageId::Keys(at) => {
                let count = reader.u32()? as usize;
                let rows = reader.u32()? as usize;
                let postings = reader.u32()? as usize;
                ensure!(
                    count <= WORDS_PER_PAGE && rows <= MAX_PAGE_ROWS,
                    persist::CorruptSnafu
                );
                let words = reader.u64s(count)?;
                let slots = reader.u32s(count)?;
                let postings = reader.bytes(postings)?;
                let intact = reader.is_empty()
                    && words.first() == self.first_words.get(at as usize)
                    && words.windows(2).all(|pair| pair[0] < pair[1])
                    && postings_intact(self.files.len(), &slots, postings, rows);
                ensure!(intact, persist::CorruptSnafu);
                Contents::Keys {
                    words: words.into(),
                    slots: slots.into(),
                    postings: postings.into(),
                }
            }
        };
        Ok(Page {
            run: self.id,
            id: page,
            contents,
        })
    }

    /// The part of a run's file of `size` bytes that opens it, from the file's
    /// last bytes (`tail`). `tail` holds at least [`Self::footer_len`] bytes.
    ///
    /// # Errors
    ///
    /// When `tail` is not the end of a paged run's file of that size.
    pub fn trailer_bytes(size: u64, tail: &[u8]) -> persist::Result<std::ops::Range<u64>> {
        use persist::Error;
        let (offset, len, _) = Self::footer(tail)?;
        let end = offset.checked_add(len).ok_or(Error::Corrupt)?;
        ensure!(
            end.checked_add(FOOTER_BYTES as u64) == Some(size),
            persist::CorruptSnafu
        );
        Ok(offset..size)
    }

    /// Bytes at the end of a run's file that locate its trailer.
    #[must_use]
    pub const fn footer_len() -> usize {
        FOOTER_BYTES
    }

    fn footer(tail: &[u8]) -> persist::Result<(u64, u64, u64)> {
        let start = tail
            .len()
            .checked_sub(FOOTER_BYTES)
            .ok_or(persist::Error::Truncated)?;
        let mut reader = Reader::new(&tail[start..]);
        let footer = (reader.u64()?, reader.u64()?, reader.u64()?);
        ensure!(
            reader.u32()? == FOOTER_MAGIC,
            persist::FormatSnafu {
                kind: persist::KIND_PAGED_RUN
            }
        );
        Ok(footer)
    }

    /// Opens a run of `index` from its file's [`Self::trailer_bytes`], reading
    /// no page.
    ///
    /// # Errors
    ///
    /// When the bytes are not a complete, intact trailer, or are of a run
    /// written for another index.
    pub fn open(trailer: &[u8], index: u128) -> persist::Result<Self> {
        use persist::Error;
        let (offset, len, checksum) = Self::footer(trailer)?;
        let body = &trailer[..trailer.len() - FOOTER_BYTES];
        ensure!(body.len() as u64 == len, persist::TruncatedSnafu);
        ensure!(
            hash_index::hash_key_bytes_oneshot(body) == checksum,
            persist::ChecksumSnafu
        );
        let mut header = Vec::new();
        persist::header(&mut header, persist::KIND_PAGED_RUN);
        let Some(body) = body.strip_prefix(&*header) else {
            return persist::FormatSnafu {
                kind: persist::KIND_PAGED_RUN,
            }
            .fail();
        };
        let mut reader = Reader::new(body);
        let mut written_for = [0; 16];
        written_for.copy_from_slice(reader.bytes(16)?);
        ensure!(
            u128::from_le_bytes(written_for) == index,
            persist::OtherIndexSnafu
        );
        let encoding = reader.u64()?;
        let count = reader.u32()? as usize;
        // A file takes at least its name's length and its row count.
        ensure!(
            count <= MAX_RUN_FILES && count <= body.len() / 12,
            persist::CorruptSnafu
        );
        let mut files: Vec<Arc<str>> = Vec::with_capacity(count);
        let mut names = std::collections::HashSet::with_capacity(count);
        for _ in 0..count {
            let len = reader.u32()? as usize;
            ensure!(len <= MAX_FILE_NAME_BYTES, persist::CorruptSnafu);
            let name = std::str::from_utf8(reader.bytes(len)?).map_err(|_| Error::Corrupt)?;
            ensure!(names.insert(name), persist::CorruptSnafu);
            files.push(Arc::from(name));
        }
        let rows = reader.len()?;
        let file_rows = reader.u64s(count)?;
        ensure!(
            file_rows
                .iter()
                .try_fold(0_u64, |sum, rows| sum.checked_add(*rows))
                == Some(rows as u64),
            persist::CorruptSnafu
        );
        let key_page_count = reader.len()?;
        ensure!(
            key_page_count <= MAX_KEY_PAGES && (key_page_count == 0) == (rows == 0),
            persist::CorruptSnafu
        );
        let continued_count = reader.len()?;
        let range = match reader.u32()? {
            0 => None,
            1 => {
                let mut key = || -> persist::Result<Box<[u8]>> {
                    let len = reader.len()?;
                    ensure!(len <= MAX_SPAN_KEY_BYTES, persist::CorruptSnafu);
                    Ok(reader.bytes(len)?.into())
                };
                let range = KeyRange {
                    min: key()?,
                    max: key()?,
                };
                ensure!(range.min <= range.max, persist::CorruptSnafu);
                Some(range)
            }
            _ => return Err(Error::Corrupt),
        };
        let first_words = reader.u64s(key_page_count)?;
        let continued = reader.u32s(continued_count)?;
        ensure!(
            continued.windows(2).all(|pair| pair[0] < pair[1])
                && continued.first().is_none_or(|&first| first > 0)
                && continued
                    .last()
                    .is_none_or(|&last| (last as usize) < key_page_count),
            persist::CorruptSnafu
        );
        // Only a page continued from the one before may start as it does.
        ensure!(
            first_words.windows(2).enumerate().all(|(at, pair)| {
                pair[0] < pair[1]
                    || (pair[0] == pair[1] && continued.binary_search(&page_number(at + 1)).is_ok())
            }),
            persist::CorruptSnafu
        );
        let mut pages = |count: usize| -> persist::Result<Box<[PageRef]>> {
            // Read as one slice first, so a corrupt count allocates nothing.
            let bytes = reader.bytes(count.checked_mul(20).ok_or(Error::Corrupt)?)?;
            let mut reader = Reader::new(bytes);
            (0..count)
                .map(|_| {
                    let page = PageRef {
                        offset: reader.u64()?,
                        len: reader.u32()?,
                        checksum: reader.u64()?,
                    };
                    let end = page.offset.checked_add(u64::from(page.len));
                    ensure!(end.is_some_and(|end| end <= offset), persist::CorruptSnafu);
                    Ok(page)
                })
                .collect()
        };
        let key_pages = pages(key_page_count)?;
        let filter_pages = pages(key_page_count.div_ceil(KEY_PAGES_PER_FILTER))?;
        ensure!(reader.is_empty(), persist::CorruptSnafu);
        Ok(Self {
            id: next_id(),
            origin: 0,
            checksum,
            index,
            encoding,
            files: files.into(),
            rows,
            file_rows: file_rows.into(),
            range,
            first_words: first_words.into(),
            continued: continued.into(),
            key_pages,
            filter_pages,
            attached: None,
        })
    }

    fn trailer(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.heap_bytes() + 128);
        persist::header(&mut out, persist::KIND_PAGED_RUN);
        out.extend_from_slice(&self.index.to_le_bytes());
        out.extend_from_slice(&self.encoding.to_le_bytes());
        persist::put_names(&mut out, &self.files);
        out.extend_from_slice(&(self.rows as u64).to_le_bytes());
        persist::put_u64s(&mut out, &self.file_rows);
        out.extend_from_slice(&(self.key_pages.len() as u64).to_le_bytes());
        out.extend_from_slice(&(self.continued.len() as u64).to_le_bytes());
        out.extend_from_slice(&u32::from(self.range.is_some()).to_le_bytes());
        if let Some(range) = &self.range {
            for key in [&range.min, &range.max] {
                out.extend_from_slice(&(key.len() as u64).to_le_bytes());
                out.extend_from_slice(key);
            }
        }
        persist::put_u64s(&mut out, &self.first_words);
        persist::put_u32s(&mut out, &self.continued);
        for page in self.key_pages.iter().chain(&*self.filter_pages) {
            out.extend_from_slice(&page.offset.to_le_bytes());
            out.extend_from_slice(&page.len.to_le_bytes());
            out.extend_from_slice(&page.checksum.to_le_bytes());
        }
        out
    }
}

/// Writes a paged run's file in one pass over its words, holding one page of
/// each kind.
pub(super) struct PagedWriter<W> {
    out: W,
    written: u64,
    run: PagedRun,
    first_words: Vec<u64>,
    continued: Vec<u32>,
    last_word: Option<u64>,
    key_pages: Vec<PageRef>,
    filter_pages: Vec<PageRef>,
    words: Vec<u64>,
    slots: Vec<u32>,
    postings: Vec<u8>,
    page_rows: usize,
    /// Rows written so far.
    rows: usize,
    /// The filter hashes of the words since the last filter page.
    hashes: Vec<u64>,
    page: Vec<u8>,
}

impl<W: Write> PagedWriter<W> {
    pub(super) fn new(
        out: W,
        index: u128,
        encoding: u64,
        files: Box<[Arc<str>]>,
        file_rows: Box<[u64]>,
        range: Option<KeyRange>,
    ) -> super::Result<Self> {
        let rows =
            usize::try_from(file_rows.iter().sum::<u64>()).map_err(|_| super::Error::TooLarge)?;
        let mut prefix = Vec::new();
        persist::header(&mut prefix, persist::KIND_PAGED_RUN);
        prefix.extend_from_slice(&encoding.to_le_bytes());
        persist::put_names(&mut prefix, &files);
        prefix.extend_from_slice(&(rows as u64).to_le_bytes());
        let mut writer = Self {
            out,
            written: 0,
            run: PagedRun {
                id: next_id(),
                origin: 0,
                checksum: 0,
                index,
                encoding,
                files,
                rows,
                file_rows,
                range,
                first_words: Box::default(),
                continued: Box::default(),
                key_pages: Box::default(),
                filter_pages: Box::default(),
                attached: None,
            },
            first_words: Vec::new(),
            continued: Vec::new(),
            last_word: None,
            key_pages: Vec::new(),
            filter_pages: Vec::new(),
            words: Vec::with_capacity(WORDS_PER_PAGE),
            slots: Vec::with_capacity(WORDS_PER_PAGE),
            postings: Vec::new(),
            page_rows: 0,
            rows: 0,
            hashes: Vec::with_capacity(WORDS_PER_PAGE * KEY_PAGES_PER_FILTER),
            page: Vec::new(),
        };
        writer.put(&prefix)?;
        Ok(writer)
    }

    fn put(&mut self, bytes: &[u8]) -> super::Result<()> {
        self.out.write_all(bytes).context(WriteSnafu)?;
        self.written += bytes.len() as u64;
        Ok(())
    }

    /// Writes `self.page` and returns where it went.
    fn put_page(&mut self) -> super::Result<PageRef> {
        let page = std::mem::take(&mut self.page);
        let stored = PageRef {
            offset: self.written,
            len: u32::try_from(page.len()).map_err(|_| super::Error::TooLarge)?,
            checksum: hash_index::hash_key_bytes_oneshot(&page),
        };
        self.put(&page)?;
        self.page = page;
        self.page.clear();
        Ok(stored)
    }

    fn end_key_page(&mut self) -> super::Result<()> {
        let Some(&first) = self.words.first() else {
            return Ok(());
        };
        for len in [self.words.len(), self.page_rows, self.postings.len()] {
            let len = u32::try_from(len).map_err(|_| super::Error::TooLarge)?;
            self.page.extend_from_slice(&len.to_le_bytes());
        }
        persist::put_u64s(&mut self.page, &self.words);
        persist::put_u32s(&mut self.page, &self.slots);
        self.page.extend_from_slice(&self.postings);
        ensure!(self.key_pages.len() < MAX_KEY_PAGES, super::TooLargeSnafu);
        let page = self.put_page()?;
        self.key_pages.push(page);
        self.first_words.push(first);
        self.words.clear();
        self.slots.clear();
        self.postings.clear();
        self.page_rows = 0;
        if self.key_pages.len().is_multiple_of(KEY_PAGES_PER_FILTER) {
            self.end_filter_page()?;
        }
        Ok(())
    }

    fn end_filter_page(&mut self) -> super::Result<()> {
        if self.hashes.is_empty() {
            return Ok(());
        }
        let mut filter = SplitBlockBloomFilter::new(self.hashes.len());
        filter.extend(self.hashes.drain(..));
        for block in filter.block_words() {
            persist::put_u32s(&mut self.page, &block);
        }
        let page = self.put_page()?;
        self.filter_pages.push(page);
        Ok(())
    }

    /// Writes what is left and the trailer: the run as [`PagedRun::open`]
    /// would open it, and the output.
    pub(super) fn finish(mut self) -> super::Result<(PagedRun, W)> {
        self.end_key_page()?;
        self.end_filter_page()?;
        // The prefix already says how many rows there are.
        ensure!(self.rows == self.run.rows, super::DisorderedSnafu);
        self.run.first_words = std::mem::take(&mut self.first_words).into();
        self.run.continued = std::mem::take(&mut self.continued).into();
        self.run.key_pages = std::mem::take(&mut self.key_pages).into();
        self.run.filter_pages = std::mem::take(&mut self.filter_pages).into();
        let trailer = self.run.trailer();
        let offset = self.written;
        self.put(&trailer)?;
        let mut footer = Vec::with_capacity(FOOTER_BYTES);
        footer.extend_from_slice(&offset.to_le_bytes());
        footer.extend_from_slice(&(trailer.len() as u64).to_le_bytes());
        self.run.checksum = hash_index::hash_key_bytes_oneshot(&trailer);
        footer.extend_from_slice(&self.run.checksum.to_le_bytes());
        footer.extend_from_slice(&FOOTER_MAGIC.to_le_bytes());
        self.put(&footer)?;
        Ok((self.run, self.out))
    }
}

impl<W: Write> WordSink for PagedWriter<W> {
    /// Takes the word of the last call again too, with more of its rows.
    fn word(
        &mut self,
        word: u64,
        count: usize,
        mut postings: impl Iterator<Item = u64>,
    ) -> super::Result<()> {
        ensure!(self.last_word <= Some(word), super::DisorderedSnafu);
        if self.last_word == Some(word) {
            self.end_key_page()?;
        }
        let mut left = count;
        while left > 0 {
            if left > MAX_PAGE_ROWS - self.page_rows && !self.words.is_empty() {
                self.end_key_page()?;
            }
            let rows = left.min(MAX_PAGE_ROWS);
            let slot = put_word(&mut self.postings, rows, postings.by_ref().take(rows))?;
            if self.words.is_empty() && self.last_word == Some(word) {
                self.continued.push(page_number(self.key_pages.len()));
            }
            self.last_word = Some(word);
            self.words.push(word);
            self.slots.push(slot);
            self.hashes.push(word_hash(word));
            self.page_rows += rows;
            self.rows += rows;
            left -= rows;
            if self.words.len() == WORDS_PER_PAGE {
                self.end_key_page()?;
            }
        }
        ensure!(postings.next().is_none(), super::DisorderedSnafu);
        Ok(())
    }
}

impl IndexRun {
    /// Writes this run to `out` as a paged run of `index`, and returns its
    /// resident part. `index` tells apart the indexes a caller keeps, including
    /// those whose keys have the same types.
    ///
    /// # Errors
    ///
    /// When `out` cannot be written.
    pub fn write_paged<W: Write>(&self, index: u128, out: W) -> super::Result<(PagedRun, W)> {
        let live = vec![true; self.files.len()];
        let (mut run, out) = merge_to_paged(
            index,
            &[MergeSource::resident(self, &live)],
            |_, _| Err(persist::Error::Corrupt),
            out,
        )?;
        run.set_origin(self.id);
        Ok((run, out))
    }
}

/// One run a merge reads, and which of its files it keeps.
#[derive(Debug, Clone, Copy)]
pub struct MergeSource<'a> {
    run: SourceRun<'a>,
    live: &'a [bool],
}

#[derive(Debug, Clone, Copy)]
enum SourceRun<'a> {
    Resident(&'a IndexRun),
    Paged(&'a PagedRun),
}

impl<'a> MergeSource<'a> {
    /// A run in memory, of whose [`IndexRun::files`] `live` says which stay.
    #[must_use]
    pub fn resident(run: &'a IndexRun, live: &'a [bool]) -> Self {
        Self {
            run: SourceRun::Resident(run),
            live,
        }
    }

    /// A paged run, of whose [`PagedRun::files`] `live` says which stay.
    #[must_use]
    pub fn paged(run: &'a PagedRun, live: &'a [bool]) -> Self {
        Self {
            run: SourceRun::Paged(run),
            live,
        }
    }

    fn encoding(&self) -> u64 {
        match self.run {
            SourceRun::Resident(run) => run.encoding,
            SourceRun::Paged(run) => run.encoding,
        }
    }

    fn files(&self) -> &'a [Arc<str>] {
        match self.run {
            SourceRun::Resident(run) => &run.files,
            SourceRun::Paged(run) => &run.files,
        }
    }

    fn file_rows(&self) -> &'a [u64] {
        match self.run {
            SourceRun::Resident(run) => run.file_rows(),
            SourceRun::Paged(run) => &run.file_rows,
        }
    }

    fn range(&self) -> Option<&'a KeyRange> {
        match self.run {
            SourceRun::Resident(run) => run.range.as_ref(),
            SourceRun::Paged(run) => run.range.as_ref(),
        }
    }
}

/// Where a merge is in one source: a word of the run, or of its loaded page.
struct Cursor<'a> {
    source: MergeSource<'a>,
    /// Each file's id in the merged run, or `None` when it is left out.
    ids: Vec<Option<u64>>,
    /// Whether the merged run keeps every file.
    intact: bool,
    page: Option<Page>,
    next_page: u32,
    at: usize,
}

impl Cursor<'_> {
    fn parts(&self) -> (&[u64], &[u32], &[u8]) {
        match (&self.source.run, &self.page) {
            (SourceRun::Resident(run), _) => (&run.words, &run.slots, &run.postings),
            (
                SourceRun::Paged(_),
                Some(Page {
                    contents:
                        Contents::Keys {
                            words,
                            slots,
                            postings,
                        },
                    ..
                }),
            ) => (words, slots, postings),
            (SourceRun::Paged(_), _) => (&[], &[], &[]),
        }
    }

    /// The word the cursor is at, after reading the next page when the last
    /// one is used up. `None` at the run's end.
    fn word(
        &mut self,
        read: &mut impl FnMut(PageId) -> persist::Result<Vec<u8>>,
    ) -> super::Result<Option<u64>> {
        if let Some(&word) = self.parts().0.get(self.at) {
            return Ok(Some(word));
        }
        let SourceRun::Paged(run) = self.source.run else {
            return Ok(None);
        };
        let id = PageId::Keys(self.next_page);
        if run.page_ref(id).is_none() {
            return Ok(None);
        }
        let page = read(id)
            .and_then(|bytes| run.decode_page(id, &bytes))
            .context(ReadSnafu)?;
        self.page = Some(page);
        self.next_page += 1;
        self.at = 0;
        Ok(self.parts().0.first().copied())
    }

    /// Whether the source's next page has more rows of the word the cursor is at.
    fn continues(&self) -> bool {
        let SourceRun::Paged(run) = self.source.run else {
            return false;
        };
        self.at + 1 == self.parts().0.len() && run.continued.binary_search(&self.next_page).is_ok()
    }

    /// The rows kept of the word the cursor is at, and how many they are.
    fn rows(&self, merged_files: u64) -> (Renumbered<'_>, usize) {
        let (_, slots, postings) = self.parts();
        let list = Renumbered {
            stored: stored_postings(slots[self.at], postings),
            files: self.ids.len().max(1) as u64,
            ids: &self.ids,
            merged_files,
        };
        let count = if self.intact {
            list.stored.held()
        } else {
            list.clone().count()
        };
        (list, count)
    }
}

/// Writes one paged run of `index` over the live files of `sources` to `out`, holding one
/// page of each paged source at a time. `read(i, page)` returns the bytes of a
/// page of source `i` ([`PagedRun::page_bytes`]). No two sources may keep a
/// file of the same name.
///
/// # Errors
///
/// When a page cannot be read or is damaged, `out` cannot be written, or the
/// sources were built by different encoders. What `out` holds is then not a
/// run, and opening it fails.
pub fn merge_to_paged<W: Write>(
    index: u128,
    sources: &[MergeSource<'_>],
    mut read: impl FnMut(usize, PageId) -> persist::Result<Vec<u8>>,
    out: W,
) -> super::Result<(PagedRun, W)> {
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;
    let encoding = sources.first().map_or(0, MergeSource::encoding);
    ensure!(
        sources.iter().all(|source| {
            let own = match source.run {
                SourceRun::Resident(_) => true,
                SourceRun::Paged(run) => run.index == index,
            };
            own && source.encoding() == encoding && source.live.len() == source.files().len()
        }),
        super::DisorderedSnafu
    );
    let mut files: Vec<Arc<str>> = Vec::new();
    let mut file_rows: Vec<u64> = Vec::new();
    let mut cursors: Vec<Cursor<'_>> = Vec::with_capacity(sources.len());
    for source in sources {
        let kept = source
            .live
            .iter()
            .zip(source.files())
            .zip(source.file_rows());
        let ids: Vec<Option<u64>> = kept
            .map(|((live, file), rows)| {
                live.then(|| {
                    files.push(Arc::clone(file));
                    file_rows.push(*rows);
                    files.len() as u64 - 1
                })
            })
            .collect();
        cursors.push(Cursor {
            source: *source,
            intact: ids.iter().all(Option::is_some),
            ids,
            page: None,
            next_page: 0,
            at: 0,
        });
    }
    ensure!(files.len() <= MAX_RUN_FILES, super::TooManyFilesSnafu);
    let mut names = std::collections::HashSet::with_capacity(files.len());
    ensure!(
        files.iter().all(|file| names.insert(Arc::clone(file))),
        super::DisorderedSnafu
    );
    let merged_files = files.len().max(1) as u64;
    let range = KeyRange::covering(sources.iter().map(MergeSource::range));
    let mut writer = PagedWriter::new(out, index, encoding, files.into(), file_rows.into(), range)?;

    let mut heap = BinaryHeap::with_capacity(cursors.len());
    for (i, cursor) in cursors.iter_mut().enumerate() {
        if cursor.ids.iter().all(Option::is_none) {
            continue;
        }
        if let Some(word) = cursor.word(&mut |page| read(i, page))? {
            heap.push(Reverse((word, i)));
        }
    }
    let mut holders: Vec<usize> = Vec::with_capacity(cursors.len());
    let mut heads = Vec::with_capacity(cursors.len());
    let mut gathered: Vec<u64> = Vec::new();
    while let Some(Reverse((word, first))) = heap.pop() {
        holders.clear();
        holders.push(first);
        while let Some(&Reverse((other, i))) = heap.peek() {
            if other != word {
                break;
            }
            heap.pop();
            holders.push(i);
        }
        // A word that goes on in a source's next page is gathered, so that what
        // is left of its rows fills pages again: at most a page's rows from each
        // source, and one page's more, at a time.
        let continues = holders.iter().any(|&i| cursors[i].continues());
        if continues || !gathered.is_empty() {
            for &i in &holders {
                gathered.extend(cursors[i].rows(merged_files).0);
            }
            while gathered.len() >= MAX_PAGE_ROWS || (!continues && !gathered.is_empty()) {
                let count = gathered.len().min(MAX_PAGE_ROWS);
                gathered[..].sort_unstable();
                writer.word(word, count, gathered.drain(..count))?;
            }
        } else if let [only] = holders[..] {
            let (rows, count) = cursors[only].rows(merged_files);
            if count > 0 {
                writer.word(word, count, rows)?;
            }
        } else {
            let (mut lists, counts): (Vec<_>, Vec<_>) = holders
                .iter()
                .map(|&i| cursors[i].rows(merged_files))
                .unzip();
            let count = counts.iter().sum();
            if count > 0 {
                writer.word(word, count, Interleaved::new(&mut lists, &mut heads))?;
            }
        }
        for &i in &holders {
            cursors[i].at += 1;
            if let Some(word) = cursors[i].word(&mut |page| read(i, page))? {
                heap.push(Reverse((word, i)));
            }
        }
    }
    writer.finish()
}

#[cfg(test)]
mod tests;
