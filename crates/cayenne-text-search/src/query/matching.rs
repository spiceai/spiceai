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

//! Unscored matching for `text_match`: the rows of each live file that match
//! a query, read file by file.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use roaring::RoaringBitmap;
use tantivy::tokenizer::TextAnalyzer;

use super::candidates::{CandidateReader, PhraseCounts};
use super::plan::Plan;
use super::postings::{
    DecodeShape, FilePostings, FileRead, ReadPlan, Reader, Scoring, load_file_then,
};
use super::row_sets::{Matched, evaluate};
use super::{
    Error, Result, RunHeaderCache, RunObject, SearchRequest, Snapshot, count_live_rows, plan,
};

/// The rows of one data file that match a query.
#[derive(Debug, Clone, PartialEq)]
pub struct FileMatches {
    /// Table-relative data file path.
    pub file: String,
    /// Physical row numbers in the file. Never empty.
    pub rows: RoaringBitmap,
}

const DEFAULT_MATCH_BATCH_SIZE: NonZeroUsize = match NonZeroUsize::new(16_384) {
    Some(size) => size,
    None => panic!("the default match batch size is nonzero"),
};

const DEFAULT_READ_CONCURRENCY: NonZeroUsize = match NonZeroUsize::new(16) {
    Some(reads) => reads,
    None => panic!("the default read concurrency is nonzero"),
};

const DEFAULT_INDEX_READ_BYTES: NonZeroUsize = match NonZeroUsize::new(64 << 10) {
    Some(bytes) => bytes,
    None => panic!("the default index read size is nonzero"),
};

const DEFAULT_EAGER_POSITIONS_BYTES: NonZeroUsize = match NonZeroUsize::new(1 << 20) {
    Some(bytes) => bytes,
    None => panic!("the default eager positions size is nonzero"),
};

/// Tuning for [`matches`] and [`search`](super::search).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextSearchConfig {
    /// Rows per position read in [`matches`], among the rows that only phrase positions can
    /// decide. Larger than the scored search's batch because [`matches`] reads no row
    /// lengths, so each batch costs one round trip, for the positions of its rows.
    pub match_batch_size: NonZeroUsize,
    /// Object reads in flight at once while run headers, dictionary blocks and postings are
    /// read. [`matches`] also reads and decodes up to this many files ahead of the file it
    /// matches.
    pub read_concurrency: NonZeroUsize,
    /// A phrase term's POSITIONS slice up to this size is read in the same request as its
    /// ROWS slice. A larger slice is read later, only for the blocks that hold candidates.
    pub eager_positions_bytes: NonZeroUsize,
    /// Bytes of a run read first to find the end of its dictionary root. The root holds one
    /// entry per dictionary page, so most roots end within this read; a longer one takes a
    /// second read.
    pub index_read_bytes: NonZeroUsize,
}

impl Default for TextSearchConfig {
    fn default() -> Self {
        Self {
            match_batch_size: DEFAULT_MATCH_BATCH_SIZE,
            read_concurrency: DEFAULT_READ_CONCURRENCY,
            eager_positions_bytes: DEFAULT_EAGER_POSITIONS_BYTES,
            index_read_bytes: DEFAULT_INDEX_READ_BYTES,
        }
    }
}

/// The rows that match `request.query`, unscored, per file in file path order, up to
/// `request.limit` rows in all. It accepts the same query syntax as [`search`](super::search)
/// and returns the same rows, but reads no row lengths and computes no scores, so a query of
/// terms only reads nothing after the postings.
///
/// # Errors
/// As for [`search`](super::search).
pub async fn matches(
    store: &dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
    config: &TextSearchConfig,
) -> Result<Vec<FileMatches>> {
    if request.limit == 0 {
        return Ok(Vec::new());
    }
    let Some(plan) =
        plan_matches(store, headers, runs, snapshot, analyzer, request, config).await?
    else {
        return Ok(Vec::new());
    };
    let files = plan.files().map(str::to_owned).collect();
    let mut stream = plan.stream(
        store,
        runs,
        files,
        Arc::new(|_: &str| true),
        config.read_concurrency.get(),
    );
    let mut matched = Matches {
        files: Vec::new(),
        remaining: request.limit,
    };
    while let Some(file) = stream.try_next().await? {
        if matched.add(&file.file, file.rows) {
            break;
        }
    }
    Ok(matched.files)
}

/// Plan a `text_match` once over `snapshot`: read the run headers and dictionaries, and list
/// what to read of every live file that can match. `None` when the query matches nothing.
/// `request.limit` is not used: [`MatchPlan::stream`] returns every match of its files.
///
/// # Errors
/// As for [`search`](super::search), for errors before any posting is read.
pub async fn plan_matches(
    store: &dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
    config: &TextSearchConfig,
) -> Result<Option<MatchPlan>> {
    let Some(plan) = plan::plan(
        request.query,
        request.column,
        request.regexes_allowed,
        analyzer,
    )?
    else {
        return Ok(None);
    };
    count_live_rows(snapshot)?;
    let ReadPlan { plan, shape, files } = Reader {
        store,
        cache: headers,
        runs,
        snapshot,
        config,
    }
    .read(plan, Scoring::Unscored, |read, _, _| {
        std::future::ready(Ok(read))
    })
    .await?;
    Ok(Some(MatchPlan {
        plan,
        shape,
        reads: files
            .into_iter()
            .map(|read| (read.name().to_owned(), read))
            .collect(),
        match_batch_size: config.match_batch_size.get(),
    }))
}

/// A `text_match` planned once over a snapshot: what to read of every live file that can
/// match. Parts of a scan stream the matches of their own files from one plan.
pub struct MatchPlan {
    plan: Arc<Plan>,
    shape: Arc<DecodeShape>,
    /// By file path. A file that cannot match is not here.
    reads: BTreeMap<String, FileRead>,
    match_batch_size: usize,
}

impl MatchPlan {
    /// The files that can match, in path order.
    pub fn files(&self) -> impl Iterator<Item = &str> {
        self.reads.keys().map(String::as_str)
    }

    /// The matches of `files`, in that order. Up to `concurrency` files are read and decoded
    /// ahead of the file the stream returns. `keep` is asked for each file just before its
    /// read starts, so a caller can rule out later files with what it learned from earlier
    /// ones. Files that `keep` rules out, files not in [`Self::files`], and files without a
    /// match are left out. Dropping the stream stops the reads.
    pub fn stream<'a>(
        &'a self,
        store: &'a dyn ObjectStore,
        runs: &'a [RunObject],
        files: Vec<String>,
        keep: Arc<dyn Fn(&str) -> bool + Send + Sync>,
        concurrency: usize,
    ) -> BoxStream<'a, Result<FileMatches>> {
        // Futures are built up front: a stream whose closure borrows `store` makes callers'
        // futures fail `Send` inside `async_trait`.
        let loads = files
            .into_iter()
            .filter_map(|name| self.reads.get(&name).cloned())
            .map(move |read| {
                let keep = Arc::clone(&keep);
                async move {
                    if !keep(read.name()) {
                        return Ok(None);
                    }
                    let decided = self.load(store, runs, read).await?;
                    let (file, rows) =
                        verify(store, runs, &self.plan, self.match_batch_size, decided).await?;
                    Ok::<_, Error>((!rows.is_empty()).then_some(FileMatches { file, rows }))
                }
            })
            .collect::<Vec<_>>();
        futures::stream::iter(loads)
            .buffered(concurrency.max(1))
            .try_filter_map(|file| std::future::ready(Ok(file)))
            .boxed()
    }

    async fn load(
        &self,
        store: &dyn ObjectStore,
        runs: &[RunObject],
        read: FileRead,
    ) -> Result<Decided> {
        let path = &runs
            .get(read.run_id())
            .ok_or(Error::InvalidSnapshot {
                reason: "run is absent from the match snapshot",
            })?
            .path;
        let plan = Arc::clone(&self.plan);
        load_file_then(store, path, read, Arc::clone(&self.shape), move |file| {
            Ok(decide(file, &plan))
        })
        .await
    }

    /// The same matches as [`Self::stream`] for one file, in disjoint batches
    /// without an ordering guarantee between batches. A scan with an unordered
    /// limit can stop after applying its own filters, before reading positions
    /// for the remaining batches. The first batch contains all certain hits.
    ///
    /// # Errors
    /// Returns an error for a file outside this plan or a failed posting read.
    /// Errors reading phrase positions are returned on the stream.
    pub async fn unordered_batches<'a>(
        &'a self,
        store: &'a dyn ObjectStore,
        runs: &'a [RunObject],
        file: &str,
    ) -> Result<BoxStream<'a, Result<RoaringBitmap>>> {
        let read = self.reads.get(file).ok_or(Error::InvalidSnapshot {
            reason: "file is absent from the match plan",
        })?;
        let decided = self.load(store, runs, read.clone()).await?;
        let (certain, remaining) = match decided {
            Decided::Rows { rows, .. } => (rows, futures::stream::empty().boxed()),
            Decided::Unsure { file, yes, unsure } => (
                yes,
                phrase_batches(store, runs, &self.plan, self.match_batch_size, file, unsure),
            ),
        };
        Ok(
            futures::stream::iter((!certain.is_empty()).then_some(Ok(certain)))
                .chain(remaining)
                .boxed(),
        )
    }

    /// Split a partition into its count from the dictionary and the files that still
    /// need posting reads. For unfiltered counts only. Add the row counts returned by
    /// [`Self::stream`] for the remaining files to the count returned here.
    ///
    /// # Errors
    /// Returns an error for an unknown regex file, invalid posting count or overflow.
    pub fn split_dictionary_count(&self, files: Vec<String>) -> Result<(u64, Vec<String>)> {
        if !self.shape.standalone_regex {
            return Ok((0, files));
        }
        let mut total = 0_u64;
        let mut remaining = Vec::new();
        for file in files {
            let read = self.reads.get(&file).ok_or(Error::InvalidSnapshot {
                reason: "file is absent from the match plan",
            })?;
            if let Some(count) = read.dictionary_count()? {
                total = total.checked_add(count).ok_or(Error::Overflow)?;
            } else {
                remaining.push(file);
            }
        }
        Ok((total, remaining))
    }

    /// The number of matching rows when the query is a single term, from the posting counts
    /// in the dictionary: a file without deleted rows reads nothing more, and a file with
    /// deleted rows reads only that term's ROWS slice. `None` when the query is not a single
    /// term, so the count needs the matches.
    ///
    /// # Errors
    /// Returns an error for an invalid posting count or ROWS slice, or a failed read.
    pub async fn single_term_count(
        &self,
        store: &dyn ObjectStore,
        runs: &[RunObject],
        concurrency: usize,
    ) -> Result<Option<u64>> {
        let Some(term) = self.plan.single_term() else {
            return Ok(None);
        };
        let counts = self
            .reads
            .values()
            .map(|read| read.live_count(store, &runs[read.run_id()].path, term))
            .collect::<Vec<_>>();
        let total = futures::stream::iter(counts)
            .buffer_unordered(concurrency.max(1))
            .try_fold(0_u64, |sum, count| {
                std::future::ready(sum.checked_add(count).ok_or(Error::Overflow))
            })
            .await?;
        Ok(Some(total))
    }
}

/// Count matching live rows over the entire snapshot. Like [`plan_matches`],
/// this ignores `request.limit`. Use it only when the consumer needs every
/// match and has no additional row predicates.
///
/// # Errors
/// As for [`search`](super::search), including invalid or missing postings.
pub async fn count_matches(
    store: &dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
    config: &TextSearchConfig,
) -> Result<u64> {
    let Some(plan) = plan::plan(
        request.query,
        request.column,
        request.regexes_allowed,
        analyzer,
    )?
    else {
        return Ok(0);
    };
    count_live_rows(snapshot)?;
    let counts = Reader {
        store,
        cache: headers,
        runs,
        snapshot,
        config,
    }
    .read(plan, Scoring::Unscored, |read, shape, plan| async move {
        let path = &runs[read.run_id()].path;
        if plan.phrases.is_empty() && plan.prefix_phrases.is_empty() {
            return load_file_then(store, path, read, shape, move |file| {
                count_file_matches(&file, &plan)
            })
            .await;
        }
        let query = Arc::clone(&plan);
        let decided = load_file_then(store, path, read, shape, move |file| {
            Ok(decide(file, &query))
        })
        .await?;
        let (_, rows) = verify(store, runs, &plan, config.match_batch_size.get(), decided).await?;
        Ok(rows.len())
    })
    .await?;
    counts.files.into_iter().try_fold(0_u64, |sum, count| {
        sum.checked_add(count).ok_or(Error::Overflow)
    })
}

/// A query without phrases is decided entirely by its row sets. Borrow a
/// term's rows when possible instead of copying the bitmap to count it.
fn count_file_matches(file: &FilePostings, plan: &Plan) -> Result<u64> {
    let universe = file.universe();
    if let Some(count) = super::row_sets::binary_count(&plan.expr, file, &universe) {
        return Ok(count);
    }
    let Matched::Sure(rows) = evaluate(&plan.expr, plan, file, &universe) else {
        return Err(Error::InvalidSnapshot {
            reason: "undecided rows in a query without phrases",
        });
    };
    Ok(rows.into_rows(&universe).len())
}

/// A file's matching rows: the decided rows, and the unsure rows whose phrases match.
async fn verify(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    plan: &Plan,
    match_batch_size: usize,
    decided: Decided,
) -> Result<(String, RoaringBitmap)> {
    match decided {
        Decided::Rows { name, rows } => Ok((name, rows)),
        // Only the rows that a phrase decides read positions, a batch at a time.
        Decided::Unsure {
            file,
            yes: mut rows,
            unsure,
        } => {
            let name = file.name.clone();
            let mut batches = phrase_batches(store, runs, plan, match_batch_size, file, unsure);
            while let Some(batch) = batches.try_next().await? {
                rows |= &batch;
            }
            Ok((name, rows))
        }
    }
}

/// Only `unsure` rows require positions. They are disjoint from the certain
/// matches and from other batches, including for negated phrases.
fn phrase_batches<'a>(
    store: &'a dyn ObjectStore,
    runs: &'a [RunObject],
    plan: &'a Plan,
    match_batch_size: usize,
    file: Box<FilePostings>,
    unsure: RoaringBitmap,
) -> BoxStream<'a, Result<RoaringBitmap>> {
    let reader = CandidateReader::new(store, &runs[file.run_id].path);
    let state = (reader, file, unsure.into_iter().map(u64::from));
    futures::stream::try_unfold(state, move |(mut reader, file, mut unsure)| async move {
        loop {
            let batch = unsure.by_ref().take(match_batch_size).collect::<Vec<_>>();
            if batch.is_empty() {
                return Ok(None);
            }
            let mut rows = RoaringBitmap::new();
            for hit in reader
                .find_candidates(&file, plan, &batch, None, PhraseCounts::First)
                .await?
            {
                rows.insert(u32::try_from(hit.row).map_err(|_| Error::Overflow)?);
            }
            if !rows.is_empty() {
                return Ok(Some((rows, (reader, file, unsure))));
            }
        }
    })
    .boxed()
}

/// A file's rows as the posting lists decide them.
enum Decided {
    /// Every matching row.
    Rows { name: String, rows: RoaringBitmap },
    /// Rows in `yes` match; rows in `unsure` match only if their phrases do.
    Unsure {
        file: Box<FilePostings>,
        yes: RoaringBitmap,
        unsure: RoaringBitmap,
    },
}

/// Evaluate `plan` on `file` by set operations. The postings are dropped unless a phrase
/// needs them.
fn decide(file: FilePostings, plan: &Plan) -> Decided {
    let (yes, unsure) = {
        let universe = file.universe();
        match evaluate(&plan.expr, plan, &file, &universe) {
            Matched::Sure(rows) => (rows.into_rows(&universe).into_owned(), None),
            Matched::Unsure { yes, possible } => {
                let yes = yes.into_rows(&universe).into_owned();
                let mut unsure = possible.into_rows(&universe).into_owned();
                unsure -= &yes;
                (yes, Some(unsure))
            }
        }
    };
    match unsure {
        Some(unsure) if !unsure.is_empty() => Decided::Unsure {
            file: Box::new(file),
            yes,
            unsure,
        },
        _ => Decided::Rows {
            name: file.name,
            rows: yes,
        },
    }
}

/// Matched rows per file, up to a limit in all.
struct Matches {
    files: Vec<FileMatches>,
    /// Rows the limit still allows.
    remaining: usize,
}

impl Matches {
    /// Add a file's matched rows, cut to the limit; whether the limit is reached.
    fn add(&mut self, file: &str, mut rows: RoaringBitmap) -> bool {
        let remaining = u64::try_from(self.remaining).unwrap_or(u64::MAX);
        if rows.len() > remaining {
            // `select(n)` is the row of rank `n`: the first row past the limit.
            if let Some(first_cut) = u32::try_from(remaining)
                .ok()
                .and_then(|rank| rows.select(rank))
            {
                rows.remove_range(first_cut..);
            }
        }
        let added = usize::try_from(rows.len()).unwrap_or(usize::MAX);
        self.remaining = self.remaining.saturating_sub(added);
        if !rows.is_empty() {
            self.files.push(FileMatches {
                file: file.to_owned(),
                rows,
            });
        }
        self.remaining == 0
    }
}
