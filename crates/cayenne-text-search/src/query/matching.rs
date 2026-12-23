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

use std::num::NonZeroUsize;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use roaring::RoaringBitmap;
use tantivy::tokenizer::TextAnalyzer;

use super::candidates::find_candidates;
use super::plan::Plan;
use super::postings::{FilePostings, Scoring, load_file_then, plan_reads};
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

const DEFAULT_INDEX_READ_BYTES: NonZeroUsize = match NonZeroUsize::new(1 << 20) {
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
    /// Bytes of a run read first to find the end of its dictionary index. Most indexes end
    /// within this read; a longer one takes a second read.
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
    let Some(mut plan) = plan::plan(
        request.query,
        request.column,
        request.regexes_allowed,
        analyzer,
    )?
    else {
        return Ok(Vec::new());
    };
    if request.limit == 0 {
        return Ok(Vec::new());
    }
    count_live_rows(snapshot)?;
    let (reads, shape) = plan_reads(
        store,
        headers,
        runs,
        snapshot,
        &mut plan,
        config,
        Scoring::Unscored,
    )
    .await?;
    let shape = Arc::new(shape);
    let plan = Arc::new(plan);
    // One file at a time in order, with the next files read and decoded ahead of it, so
    // memory holds the postings of a few files. Futures are built up front: a stream whose
    // closure borrows `store` makes callers' futures fail `Send` inside `async_trait`.
    let loads = reads
        .into_iter()
        .map(|read| {
            let path = &runs[read.run_id()].path;
            let shape = Arc::clone(&shape);
            let plan = Arc::clone(&plan);
            load_file_then(store, path, read, shape, move |file| decide(file, &plan))
        })
        .collect::<Vec<_>>();
    let mut files = futures::stream::iter(loads).buffered(config.read_concurrency.get());
    let mut matched = Matches {
        files: Vec::new(),
        remaining: request.limit,
    };
    while let Some(decided) = files.try_next().await? {
        let (name, rows) = match decided {
            Decided::Rows { name, rows } => (name, rows),
            // Only the rows that a phrase decides read positions, a batch at a time.
            Decided::Unsure {
                file,
                yes: mut rows,
                unsure,
            } => {
                let mut unsure = unsure.iter().map(u64::from);
                loop {
                    let batch = unsure
                        .by_ref()
                        .take(config.match_batch_size.get())
                        .collect::<Vec<_>>();
                    if batch.is_empty() {
                        break;
                    }
                    let path = &runs[file.run_id].path;
                    for hit in find_candidates(store, path, &file, &plan, &batch, None).await? {
                        rows.insert(u32::try_from(hit.row).map_err(|_| Error::Overflow)?);
                    }
                    // With a limit, stop once enough rows below the next batch are known.
                    let below = batch.last().map_or(0, |&last| {
                        rows.range_cardinality(..=u32::try_from(last).unwrap_or(u32::MAX))
                    });
                    if below >= matched.remaining as u64 {
                        break;
                    }
                }
                (file.name, rows)
            }
        };
        if matched.add(&name, rows) {
            break;
        }
    }
    Ok(matched.files)
}

/// A file's rows as the posting lists decide them.
enum Decided {
    /// Every matching row.
    Rows { name: String, rows: RoaringBitmap },
    /// Rows in `yes` match; rows in `unsure` match only if their phrases do.
    Unsure {
        file: FilePostings,
        yes: RoaringBitmap,
        unsure: RoaringBitmap,
    },
}

/// Evaluate `plan` on `file` by set operations. The postings are dropped unless a phrase
/// needs them.
fn decide(file: FilePostings, plan: &Plan) -> Result<Decided> {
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
    Ok(match unsure {
        Some(unsure) if !unsure.is_empty() => Decided::Unsure { file, yes, unsure },
        _ => Decided::Rows {
            name: file.name,
            rows: yes,
        },
    })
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
