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

use object_store::ObjectStore;
use tantivy::tokenizer::TextAnalyzer;

use super::candidates::find_candidates;
use super::postings::{candidate_rows, read_postings};
use super::{
    Error, READ_CONCURRENCY, Result, RunObject, SearchRequest, Snapshot, count_live_rows, plan,
};

/// A row that matches a query: its table-relative file and physical row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchedRow {
    /// Table-relative data file path.
    pub file: String,
    /// Physical row number in the file.
    pub row: u64,
}

/// Candidate rows per position read in [`matches`]. Larger than [`ROW_BATCH_SIZE`](super::candidates::ROW_BATCH_SIZE) because
/// [`matches`] reads no row lengths, so each batch costs at most one round trip, for the
/// positions of its phrase candidates.
const MATCH_BATCH_SIZE: usize = 16_384;

/// The rows that match `request.query`, unscored, in file and row order, up to
/// `request.limit`. It accepts the same query syntax as [`search`](super::search) and returns the same
/// rows, but reads no row lengths and computes no scores, so a query of terms only reads
/// nothing after the postings.
///
/// # Errors
/// As for [`search`](super::search).
pub async fn matches(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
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
    let files = read_postings(store, runs, snapshot, &mut plan, request.header_cache).await?;
    let plan = &plan;
    let files: Vec<_> = files.iter().collect();
    let mut matched = Vec::new();
    // Files are independent: match READ_CONCURRENCY of them at a time, so their position
    // reads overlap. Results stay in file order.
    for chunk in files.chunks(READ_CONCURRENCY) {
        let per_file = chunk.iter().map(|(name, file)| async move {
            let mut rows = candidate_rows(file, plan);
            let mut matched = Vec::new();
            loop {
                let batch = rows.by_ref().take(MATCH_BATCH_SIZE).collect::<Vec<_>>();
                if batch.is_empty() {
                    break;
                }
                for hit in find_candidates(file, plan, &batch).await? {
                    matched.push(MatchedRow {
                        file: (*name).clone(),
                        row: hit.row,
                    });
                }
            }
            Ok::<_, Error>(matched)
        });
        for rows in futures::future::try_join_all(per_file).await? {
            matched.extend(rows);
            if matched.len() >= request.limit {
                matched.truncate(request.limit);
                return Ok(matched);
            }
        }
    }
    Ok(matched)
}
