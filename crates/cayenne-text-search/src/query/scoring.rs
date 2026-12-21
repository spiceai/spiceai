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

//! BM25 scoring of matched rows, with Tantivy's weights and field-norm
//! quantization, from statistics over the live rows of the pinned snapshot.

use std::collections::HashMap;

use snafu::{OptionExt, ResultExt, ensure};
use tantivy::Term;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::query::{Bm25StatisticsProvider, Bm25Weight};
use tantivy::schema::Field;

use super::candidates::{Candidate, match_leaf};
use super::plan::{Leaf, Plan};
use super::postings::FilePostings;
use super::{InvalidSnapshotSnafu, OverflowSnafu, Result, ScoringSnafu, invalid_payload};

struct Statistics {
    docs: u64,
    field_bytes: u64,
    frequencies: HashMap<Term, u64>,
}

impl Bm25StatisticsProvider for Statistics {
    fn total_num_tokens(&self, _field: Field) -> tantivy::Result<u64> {
        // The v1 format measures field length in UTF-8 bytes.
        Ok(self.field_bytes)
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        Ok(self.docs)
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        self.frequencies.get(term).copied().ok_or_else(|| {
            tantivy::TantivyError::InvalidArgument("Missing full-text term frequency".to_owned())
        })
    }
}

pub(super) struct Weights {
    terms: Vec<Bm25Weight>,
    phrases: Vec<Bm25Weight>,
    /// BM25 over the exact terms of each prefix phrase. `None` for a single
    /// exact term, which Tantivy scores as a constant 1.
    prefix_phrases: Vec<Option<Bm25Weight>>,
}

impl Weights {
    pub(super) fn new<'a, 'snapshot>(
        plan: &Plan,
        files: impl Iterator<Item = &'a FilePostings<'snapshot>>,
        docs: u64,
        field_bytes: u64,
    ) -> Result<Self>
    where
        'snapshot: 'a,
    {
        let field = Field::from_field_id(0);
        let terms = plan
            .terms
            .iter()
            .map(|term| Term::from_field_text(field, term))
            .collect::<Vec<_>>();
        let mut frequencies = vec![0; terms.len()];
        for file in files {
            for (frequency, postings) in frequencies.iter_mut().zip(&file.terms) {
                // Every posting is for one live row, with at most one posting
                // per row and term. The total live count was checked first.
                *frequency += postings.len() as u64;
            }
        }
        ensure!(
            field_bytes > 0 || frequencies.iter().all(|&freq| freq == 0),
            InvalidSnapshotSnafu {
                reason: "zero field bytes with live postings"
            }
        );
        let statistics = Statistics {
            docs,
            field_bytes,
            frequencies: terms.iter().cloned().zip(frequencies).collect(),
        };
        let weight =
            |terms: &[Term]| Bm25Weight::for_terms(&statistics, terms).context(ScoringSnafu);
        let term_weights = terms
            .iter()
            .map(|term| weight(std::slice::from_ref(term)))
            .collect::<Result<Vec<_>>>()?;
        let phrase_weights = plan
            .phrases
            .iter()
            .map(|phrase| {
                let phrase_terms = phrase
                    .terms
                    .iter()
                    .map(|&(id, _)| terms[id].clone())
                    .collect::<Vec<_>>();
                weight(&phrase_terms)
            })
            .collect::<Result<Vec<_>>>()?;
        let prefix_weights = plan
            .prefix_phrases
            .iter()
            .map(|prefix| {
                if prefix.terms.len() < 2 {
                    return Ok(None);
                }
                let phrase_terms = prefix
                    .terms
                    .iter()
                    .map(|&(id, _)| terms[id].clone())
                    .collect::<Vec<_>>();
                weight(&phrase_terms).map(Some)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            terms: term_weights,
            phrases: phrase_weights,
            prefix_phrases: prefix_weights,
        })
    }

    pub(super) fn score(
        &self,
        plan: &Plan,
        file: &FilePostings<'_>,
        hit: &Candidate,
        length: Option<u64>,
    ) -> Result<f32> {
        // Without phrases we know which clauses match and their exact term
        // frequencies. Using the smallest field norm produces an upper bound
        // on every nonnegative contribution and preserves the score's f32 sum
        // order. Compare strictly below the threshold to retain score ties.
        // Tantivy quantizes all lengths above its largest fieldnorm to the same
        // ID, including lengths above the u32 input range of the encoder.
        let norm = FieldNormReader::fieldnorm_to_id(
            u32::try_from(length.unwrap_or(0)).unwrap_or(u32::MAX),
        );
        let score = plan
            .expr
            .score(&|leaf| match_leaf(plan, file, hit, leaf), &|leaf| {
                let (weight, frequency) = match leaf {
                    // Tantivy's range, set, regex and match-all queries score 1.
                    Leaf::All | Leaf::Expansion(_) => return Ok(1.0),
                    Leaf::PrefixPhrase(id) => match &self.prefix_phrases[id] {
                        Some(weight) => (weight, hit.prefix_phrases[id].phrase),
                        None => return Ok(1.0),
                    },
                    Leaf::Term(term) => match file.posting(hit.row, term) {
                        Some(posting) => (&self.terms[term], posting.frequency()),
                        None => return Ok(0.0),
                    },
                    Leaf::Phrase(id) => (&self.phrases[id], hit.phrases[id]),
                };
                if length == Some(0) {
                    return Err(invalid_payload("zero-length field with a matching term"));
                }
                let frequency = u32::try_from(frequency).ok().context(OverflowSnafu)?;
                Ok(weight.score(norm, frequency))
            })?;
        ensure!(
            score.is_finite(),
            InvalidSnapshotSnafu {
                reason: "non-finite score"
            }
        );
        Ok(score)
    }
}
