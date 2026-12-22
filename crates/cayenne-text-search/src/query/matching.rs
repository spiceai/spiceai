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

use object_store::ObjectStore;
use tantivy::tokenizer::TextAnalyzer;

use super::candidates::find_candidates;
use super::postings::{Scoring, read_postings};
use super::row_sets::{Matched, evaluate};
use super::{Result, RunHeaderCache, RunObject, SearchRequest, Snapshot, count_live_rows, plan};

/// A row that matches a query: its table-relative file and physical row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchedRow {
    /// Table-relative data file path.
    pub file: String,
    /// Physical row number in the file.
    pub row: u64,
}

const DEFAULT_MATCH_BATCH_SIZE: NonZeroUsize = match NonZeroUsize::new(16_384) {
    Some(size) => size,
    None => panic!("the default match batch size is nonzero"),
};

const DEFAULT_READ_CONCURRENCY: NonZeroUsize = match NonZeroUsize::new(16) {
    Some(reads) => reads,
    None => panic!("the default read concurrency is nonzero"),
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
    /// Object reads in flight at once while run headers and postings are read.
    pub read_concurrency: NonZeroUsize,
    /// A phrase term's POSITIONS slice up to this size is read in the same request as its
    /// ROWS slice. A larger slice is read later, only for the blocks that hold candidates.
    pub eager_positions_bytes: NonZeroUsize,
}

impl Default for TextSearchConfig {
    fn default() -> Self {
        Self {
            match_batch_size: DEFAULT_MATCH_BATCH_SIZE,
            read_concurrency: DEFAULT_READ_CONCURRENCY,
            eager_positions_bytes: DEFAULT_EAGER_POSITIONS_BYTES,
        }
    }
}

/// The rows that match `request.query`, unscored, in file and row order, up to
/// `request.limit`. It accepts the same query syntax as [`search`](super::search) and returns the same
/// rows, but reads no row lengths and computes no scores, so a query of terms only reads
/// nothing after the postings.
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
) -> Result<Vec<MatchedRow>> {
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
    let files = read_postings(
        store,
        headers,
        runs,
        snapshot,
        &mut plan,
        config,
        Scoring::Unscored,
    )
    .await?;
    let mut matched = Vec::new();
    for (name, file) in &files {
        tokio::task::consume_budget().await;
        let universe = file.universe();
        match evaluate(&plan.expr, &plan, file, &universe) {
            // The posting lists decide every row.
            Matched::Sure(rows) => {
                for row in rows.into_rows(&universe).iter() {
                    if push(&mut matched, name, u64::from(row), request.limit) {
                        return Ok(matched);
                    }
                }
            }
            // Rows in `yes` match whatever the positions. Only the other possible rows read
            // positions, a batch at a time, merged with `yes` in row order.
            Matched::Unsure { yes, possible } => {
                let yes = yes.into_rows(&universe);
                let mut unsure = possible.into_rows(&universe).into_owned();
                unsure -= &*yes;
                let mut yes = yes.iter().map(u64::from).peekable();
                let mut unsure = unsure.iter().map(u64::from);
                loop {
                    let batch = unsure
                        .by_ref()
                        .take(config.match_batch_size.get())
                        .collect::<Vec<_>>();
                    let Some(&batch_end) = batch.last() else {
                        break;
                    };
                    let path = &runs[file.run_id].path;
                    for hit in find_candidates(store, path, file, &plan, &batch, None).await? {
                        while let Some(row) = yes.next_if(|&row| row < hit.row) {
                            if push(&mut matched, name, row, request.limit) {
                                return Ok(matched);
                            }
                        }
                        if push(&mut matched, name, hit.row, request.limit) {
                            return Ok(matched);
                        }
                    }
                    while let Some(row) = yes.next_if(|&row| row <= batch_end) {
                        if push(&mut matched, name, row, request.limit) {
                            return Ok(matched);
                        }
                    }
                }
                for row in yes {
                    if push(&mut matched, name, row, request.limit) {
                        return Ok(matched);
                    }
                }
            }
        }
    }
    Ok(matched)
}

/// Add a matched row; whether the result has reached `limit` rows.
fn push(matched: &mut Vec<MatchedRow>, file: &str, row: u64, limit: usize) -> bool {
    matched.push(MatchedRow {
        file: file.to_owned(),
        row,
    });
    matched.len() == limit
}
