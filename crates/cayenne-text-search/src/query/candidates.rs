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

use super::Result;
use super::phrase_query::{phrase_count, prefix_phrase_count};
use super::plan::{Leaf, Match, Phrase, Plan};
use super::postings::FilePostings;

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

// Bound the number of candidate rows held while reading positions and lengths.
pub(super) const ROW_BATCH_SIZE: usize = 128;

pub(super) async fn find_candidates(
    file: &FilePostings<'_>,
    plan: &Plan,
    rows: &[u64],
) -> Result<Vec<Candidate>> {
    let mut hits = Vec::new();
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
        hits.push(Candidate {
            row,
            phrases: Vec::new(),
            prefix_phrases: Vec::new(),
        });
    }
    let mut matched = Vec::new();
    for mut hit in hits {
        tokio::task::consume_budget().await;
        for phrase in &plan.phrases {
            hit.phrases.push(phrase_count(file, hit.row, phrase).await?);
        }
        for id in 0..plan.prefix_phrases.len() {
            hit.prefix_phrases
                .push(prefix_phrase_count(file, hit.row, plan, id)?);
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
