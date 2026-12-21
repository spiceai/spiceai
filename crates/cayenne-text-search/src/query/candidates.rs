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

//! Which rows of a file match: a cheap pass over postings alone, then phrase
//! positions read for the rows that can still match a phrase, and the final
//! match with those phrase counts.

use std::collections::BTreeMap;
use std::ops::Range;

use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};

use super::phrase_query::{phrase_count, prefix_phrase_count};
use super::plan::{Leaf, Match, Phrase, Plan};
use super::postings::FilePostings;
use super::scoring::Weights;
use super::{FormatSnafu, InvalidSnapshotSnafu, Result, invalid_payload, read_ranges};
use crate::Input;

pub(super) struct Candidate {
    pub(super) row: u64,
    pub(super) phrases: Vec<u64>,
    pub(super) prefix_phrases: Vec<PrefixCount>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct PrefixCount {
    /// Phrase occurrences followed by an expanded prefix term.
    pub(super) matched: u64,
    /// Occurrences of the exact phrase before the prefix. Tantivy scores a
    /// prefix phrase with this count, not with `matched`.
    pub(super) phrase: u64,
}

pub(super) fn possible_phrase(file: &FilePostings<'_>, row: u64, phrase: &Phrase) -> bool {
    has_all(file, row, &phrase.terms)
}

fn has_all(file: &FilePostings<'_>, row: u64, terms: &[(usize, u64)]) -> bool {
    terms
        .iter()
        .all(|&(term, _)| file.posting(row, term).is_some())
}

fn has_any(file: &FilePostings<'_>, row: u64, terms: &[usize]) -> bool {
    terms.iter().any(|&term| file.posting(row, term).is_some())
}

pub(super) fn possible_prefix_phrase(
    file: &FilePostings<'_>,
    row: u64,
    plan: &Plan,
    id: usize,
) -> bool {
    let prefix = &plan.prefix_phrases[id];
    has_all(file, row, &prefix.terms) && has_any(file, row, &plan.expansions[prefix.suffixes].terms)
}

// Note the positions range of one term's posting for this row.
fn need_positions(
    needed: &mut BTreeMap<u64, Range<u64>>,
    file: &FilePostings<'_>,
    row: u64,
    term: usize,
) -> Result<()> {
    let posting = file.posting(row, term).context(InvalidSnapshotSnafu {
        reason: "missing candidate posting",
    })?;
    if needed
        .insert(posting.positions.start, posting.positions.clone())
        .is_some_and(|previous| previous != posting.positions)
    {
        return Err(invalid_payload("inconsistent positions ranges"));
    }
    Ok(())
}

// Bound the number of candidate rows held while reading positions and lengths.
pub(super) const ROW_BATCH_SIZE: usize = 128;

pub(super) async fn find_candidates(
    store: &dyn ObjectStore,
    path: &Path,
    file: &FilePostings<'_>,
    plan: &Plan,
    rows: &[u64],
    mut cutoff: Option<(&Weights, f32)>,
) -> Result<Vec<Candidate>> {
    let mut hits = Vec::new();
    // Batch the position reads for surviving candidates rather than fetching
    // positions for every row of every term posting list.
    let mut needed = BTreeMap::new();
    for &row in rows {
        tokio::task::consume_budget().await;
        let matched = plan.expr.matches(&|leaf| match leaf {
            Leaf::All => Match::Yes,
            Leaf::Term(term) if file.posting(row, term).is_some() => Match::Yes,
            Leaf::Expansion(id) if has_any(file, row, &plan.expansions[id].terms) => Match::Yes,
            Leaf::Phrase(id) if possible_phrase(file, row, &plan.phrases[id]) => Match::Maybe,
            Leaf::PrefixPhrase(id) if possible_prefix_phrase(file, row, plan, id) => Match::Maybe,
            _ => Match::No,
        });
        if matched == Match::No {
            continue;
        }
        let hit = Candidate {
            row,
            phrases: Vec::new(),
            prefix_phrases: Vec::new(),
        };
        if let Some((weights, threshold)) = cutoff {
            let bound = weights.score(plan, file, &hit, None)?;
            if bound < threshold {
                if file.uniform_terms {
                    return Ok(hits);
                }
                continue;
            }
            // Every row in this batch has the same bound, so the first
            // comparison also establishes that the others need their lengths.
            if file.uniform_terms {
                cutoff = None;
            }
        }
        for phrase in &plan.phrases {
            if possible_phrase(file, row, phrase) {
                for &(term, _) in &phrase.terms {
                    need_positions(&mut needed, file, row, term)?;
                }
            }
        }
        for (id, prefix) in plan.prefix_phrases.iter().enumerate() {
            if possible_prefix_phrase(file, row, plan, id) {
                for &(term, _) in &prefix.terms {
                    need_positions(&mut needed, file, row, term)?;
                }
                for &term in &plan.expansions[prefix.suffixes].terms {
                    if file.posting(row, term).is_some() {
                        need_positions(&mut needed, file, row, term)?;
                    }
                }
            }
        }
        hits.push(hit);
    }
    if plan.phrases.is_empty() && plan.prefix_phrases.is_empty() {
        return Ok(hits);
    }
    let ranges = needed.into_values().collect::<Vec<_>>();
    let mut positions = BTreeMap::new();
    let buffers = read_ranges(store, path, &ranges).await?;
    for (range, bytes) in ranges.into_iter().zip(buffers) {
        let mut input = Input(&bytes);
        let mut tokens = Vec::new();
        while !input.0.is_empty() {
            tokio::task::consume_budget().await;
            let token = input.word().context(FormatSnafu)?;
            if tokens.last().is_some_and(|&last| last >= token) {
                return Err(invalid_payload("positions out of order"));
            }
            tokens.push(token);
        }
        positions.insert(range.start, tokens);
    }
    let mut matched = Vec::new();
    for mut hit in hits {
        tokio::task::consume_budget().await;
        for phrase in &plan.phrases {
            hit.phrases
                .push(phrase_count(file, hit.row, phrase, &positions).await?);
        }
        for id in 0..plan.prefix_phrases.len() {
            hit.prefix_phrases
                .push(prefix_phrase_count(file, hit.row, plan, id, &positions)?);
        }
        if plan
            .expr
            .matches(&|leaf| match_leaf(plan, file, &hit, leaf))
            == Match::Yes
        {
            matched.push(hit);
        }
    }
    Ok(matched)
}

pub(super) fn match_leaf(
    plan: &Plan,
    file: &FilePostings<'_>,
    hit: &Candidate,
    leaf: Leaf,
) -> Match {
    match leaf {
        Leaf::All => Match::Yes,
        Leaf::Term(term) if file.posting(hit.row, term).is_some() => Match::Yes,
        Leaf::Phrase(id) if hit.phrases[id] > 0 => Match::Yes,
        Leaf::Expansion(id) if has_any(file, hit.row, &plan.expansions[id].terms) => Match::Yes,
        Leaf::PrefixPhrase(id) if hit.prefix_phrases[id].matched > 0 => Match::Yes,
        _ => Match::No,
    }
}
