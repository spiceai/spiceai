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

use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use tantivy::tokenizer::TextAnalyzer;

use super::candidates::find_candidates;
use super::plan::{Leaf, Plan};
use super::postings::{DecodeShape, FilePostings, RowBits, candidate_rows, load_file, plan_reads};
use super::{Error, Result, RunObject, SearchRequest, Snapshot, count_live_rows, plan};

/// The rows of `file` that `expr` matches, by set operations on posting lists, or `None`
/// when `expr` has a phrase, whose match needs positions. Mirrors [`plan::Expr::matches`].
fn match_bits(expr: &plan::Expr, file: &FilePostings) -> Option<RowBits> {
    use tantivy::query_grammar::Occur;
    match expr {
        plan::Expr::Leaf(Leaf::All) => Some(RowBits::live(file.row_count, &file.deleted)),
        plan::Expr::Leaf(Leaf::Term(term)) => Some(RowBits::union(
            file.row_count,
            std::iter::once(file.terms[*term].as_slice()),
        )),
        plan::Expr::Leaf(Leaf::Expansion(id)) => Some(RowBits(file.expansions[*id].0.clone())),
        plan::Expr::Leaf(Leaf::Phrase(_) | Leaf::PrefixPhrase(_)) => None,
        plan::Expr::Boost(child, _) => match_bits(child, file),
        plan::Expr::Clause(children) => {
            let mut required = RowBits::live(file.row_count, &file.deleted);
            let mut optional: Option<RowBits> = None;
            let mut has_must = false;
            for (occur, child) in children {
                let bits = match_bits(child, file)?;
                match occur {
                    Occur::Must => {
                        has_must = true;
                        required.and(&bits);
                    }
                    Occur::Should => match optional.as_mut() {
                        Some(optional) => optional.or(&bits),
                        None => optional = Some(bits),
                    },
                    Occur::MustNot => required.and_not(&bits),
                }
            }
            if !has_must && let Some(optional) = optional {
                required.and(&optional);
            }
            Some(required)
        }
    }
}

/// The rows of one data file that match a query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMatches {
    /// Table-relative data file path.
    pub file: Arc<str>,
    /// Physical row numbers, ascending.
    pub rows: Vec<u64>,
}

/// Candidate rows checked for phrases at a time in [`matches`], to bound the candidates held.
const MATCH_BATCH_SIZE: usize = 16_384;

/// The rows that match `request.query`, unscored, grouped by file in file order, up to
/// `request.limit` rows. Files without a match are left out. It accepts the same query syntax
/// as [`search`](super::search) and returns the same rows, but reads no row lengths and computes no scores.
///
/// # Errors
/// As for [`search`](super::search).
pub async fn matches(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
) -> Result<Vec<FileMatches>> {
    let mut files = match_files(store, runs, snapshot, analyzer, request).await?;
    let mut matched = Vec::new();
    let mut total = 0_usize;
    while let Some(mut file) = files.try_next().await? {
        let room = request.limit - total;
        if file.rows.len() >= room {
            file.rows.truncate(room);
            matched.push(file);
            break;
        }
        total += file.rows.len();
        matched.push(file);
    }
    Ok(matched)
}

/// The files that [`matches`] returns, as a stream in file order, without the limit. Each
/// file's postings are decoded and matched on a blocking thread as soon as they are read, and
/// dropped after, so memory holds the postings of a few files at a time. Dropping the stream
/// stops the reads.
///
/// # Errors
/// As for [`search`](super::search): planning errors, and errors reading run headers and dictionaries, are
/// returned here; errors reading a file's postings are items of the stream.
pub async fn match_files<'a>(
    store: &'a dyn ObjectStore,
    runs: &'a [RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
) -> Result<futures::stream::BoxStream<'a, Result<FileMatches>>> {
    let Some(mut plan) = plan::plan(
        request.query,
        request.column,
        request.regexes_allowed,
        analyzer,
    )?
    else {
        return Ok(futures::stream::empty().boxed());
    };
    if request.limit == 0 {
        return Ok(futures::stream::empty().boxed());
    }
    count_live_rows(snapshot)?;
    let reads = plan_reads(store, runs, snapshot, &mut plan, request.header_cache).await?;
    let shape = Arc::new(DecodeShape::new(&plan));
    let plan = Arc::new(plan);
    // Futures built up front: a stream whose closure borrows `store` makes callers' futures
    // fail `Send` inside `async_trait`.
    let loads = reads
        .into_iter()
        .map(|read| {
            let path = &runs[read.run_id].path;
            let name = Arc::clone(&read.name);
            let plan = Arc::clone(&plan);
            let shape = Arc::clone(&shape);
            async move {
                let rows = load_file(store, path, read, shape, move |file| {
                    match_file(&file, &plan)
                })
                .await?;
                Ok::<_, Error>(FileMatches { file: name, rows })
            }
        })
        .collect::<Vec<_>>();
    Ok(futures::stream::iter(loads)
        .buffered(request.read_concurrency)
        .try_filter(|file| std::future::ready(!file.rows.is_empty()))
        .boxed())
}

/// The rows of `file` that `plan` matches, ascending.
fn match_file(file: &FilePostings, plan: &Plan) -> Result<Vec<u64>> {
    // A query without phrases matches by set operations on its posting lists.
    if let Some(bits) = match_bits(&plan.expr, file) {
        return Ok(bits.rows().collect());
    }
    let mut rows = candidate_rows(file, plan);
    let mut matched = Vec::new();
    loop {
        let batch = rows.by_ref().take(MATCH_BATCH_SIZE).collect::<Vec<_>>();
        if batch.is_empty() {
            break;
        }
        matched.extend(
            find_candidates(file, plan, &batch)?
                .into_iter()
                .map(|hit| hit.row),
        );
    }
    Ok(matched)
}
