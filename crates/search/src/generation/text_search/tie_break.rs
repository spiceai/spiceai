/*
Copyright 2024-2025 The Spice.ai OSS Authors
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

//! Deterministic tie-breaking for full-text search hits.
//!
//! Tantivy's `TopDocs` breaks a tie on score by ascending [`DocAddress`]: by the segment a
//! document was written to, then its position in that segment. Which segment a document lands in
//! depends on the indexing threads and on merges, so two builds of the same data order tied
//! documents differently. When tied documents straddle the `limit` cutoff, the set of rows a
//! search returns then changes from one `spiced` start to the next.
//!
//! [`rank_hits`] makes the cutoff a function of the data alone: score descending, then the
//! primary key ascending, the same order `/v1/search` and `rrf` apply after fusion.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use tantivy::{
    DocAddress, DocId, Score, Searcher, SegmentOrdinal, SegmentReader, TantivyDocument,
    collector::{Collector, SegmentCollector},
    query::Query,
    schema::{Field, OwnedValue},
};

/// Every document whose score is at least `min_score`, with its score.
///
/// Scores all matching documents (no block-max pruning), so every score it returns comes from
/// the same scoring path and ties compare exactly.
pub(crate) struct ScoreAtLeast {
    pub(crate) min_score: Score,
}

pub(crate) struct ScoreAtLeastSegment {
    min_score: Score,
    segment_ord: SegmentOrdinal,
    hits: Vec<(Score, DocAddress)>,
}

impl Collector for ScoreAtLeast {
    type Fruit = Vec<(Score, DocAddress)>;
    type Child = ScoreAtLeastSegment;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        _segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(ScoreAtLeastSegment {
            min_score: self.min_score,
            segment_ord: segment_local_id,
            hits: Vec::new(),
        })
    }

    fn requires_scoring(&self) -> bool {
        true
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        Ok(segment_fruits.into_iter().flatten().collect())
    }
}

impl SegmentCollector for ScoreAtLeastSegment {
    type Fruit = Vec<(Score, DocAddress)>;

    fn collect(&mut self, doc: DocId, score: Score) {
        if score >= self.min_score {
            self.hits
                .push((score, DocAddress::new(self.segment_ord, doc)));
        }
    }

    fn harvest(self) -> Self::Fruit {
        self.hits
    }
}

/// One primary-key column value, ordered within its column.
#[derive(Debug, Clone)]
enum KeyPart {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(String),
    Bytes(Vec<u8>),
}

impl KeyPart {
    fn rank(&self) -> u8 {
        match self {
            KeyPart::Null => 0,
            KeyPart::Bool(_) => 1,
            KeyPart::I64(_) => 2,
            KeyPart::U64(_) => 3,
            KeyPart::F64(_) => 4,
            KeyPart::Str(_) => 5,
            KeyPart::Bytes(_) => 6,
        }
    }

    fn from_value(value: Option<&OwnedValue>) -> Self {
        match value {
            None | Some(OwnedValue::Null) => KeyPart::Null,
            Some(OwnedValue::Bool(b)) => KeyPart::Bool(*b),
            Some(OwnedValue::I64(i)) => KeyPart::I64(*i),
            Some(OwnedValue::U64(u)) => KeyPart::U64(*u),
            Some(OwnedValue::F64(f)) => KeyPart::F64(*f),
            Some(OwnedValue::Str(s)) => KeyPart::Str(s.clone()),
            Some(OwnedValue::Bytes(b)) => KeyPart::Bytes(b.clone()),
            Some(OwnedValue::Date(d)) => KeyPart::I64(d.into_timestamp_nanos()),
            Some(other) => KeyPart::Str(format!("{other:?}")),
        }
    }
}

impl PartialEq for KeyPart {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for KeyPart {}

impl PartialOrd for KeyPart {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for KeyPart {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (KeyPart::Bool(a), KeyPart::Bool(b)) => a.cmp(b),
            (KeyPart::I64(a), KeyPart::I64(b)) => a.cmp(b),
            (KeyPart::U64(a), KeyPart::U64(b)) => a.cmp(b),
            (KeyPart::F64(a), KeyPart::F64(b)) => a.total_cmp(b),
            (KeyPart::Str(a), KeyPart::Str(b)) => a.cmp(b),
            (KeyPart::Bytes(a), KeyPart::Bytes(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

/// The primary key of the document at `address`, one part per field of `key_fields`.
fn primary_key_of(
    searcher: &Searcher,
    key_fields: &[Field],
    address: DocAddress,
) -> tantivy::Result<Vec<KeyPart>> {
    let doc: TantivyDocument = searcher.doc(address)?;
    Ok(key_fields
        .iter()
        .map(|field| {
            let value = doc.get_first(*field).map(OwnedValue::from);
            KeyPart::from_value(value.as_ref())
        })
        .collect())
}

/// Relative margin below the cutoff score that the second scoring pass also collects.
///
/// `TopDocs` scores with block-max pruning, and the exhaustive pass in [`ScoreAtLeast`] may sum
/// the same terms in another order, so a document's two scores can differ in the last bits. The
/// margin keeps every document `TopDocs` returned in the second pass; ties are then compared
/// only among scores from that one pass.
const CUTOFF_SCORE_MARGIN: f32 = 1e-5;

fn cutoff_margin(cutoff: Score) -> Score {
    (cutoff.abs() * CUTOFF_SCORE_MARGIN).max(f32::MIN_POSITIVE)
}

/// Order `hits` by score descending, then primary key ascending, and keep the first `limit`.
///
/// `hits` is the `TopDocs` result for `query` with `limit + 1` hits. When the extra hit scores
/// (within [`CUTOFF_SCORE_MARGIN`]) as high as hit `limit`, documents tied at the cutoff may
/// have been cut by `DocAddress`, so every document scoring at or just under the cutoff is
/// collected again and the cutoff is re-drawn by primary key. Otherwise the `limit` best
/// documents are unambiguous and no second pass runs. Primary keys are read from the stored
/// document only for hits that tie on score.
pub(crate) fn rank_hits(
    searcher: &Searcher,
    query: &dyn Query,
    key_fields: &[Field],
    hits: Vec<(Score, DocAddress)>,
    limit: usize,
) -> tantivy::Result<Vec<(Score, DocAddress)>> {
    let tie_at_cutoff = match (
        limit.checked_sub(1).and_then(|i| hits.get(i)),
        hits.get(limit),
    ) {
        (Some(&(cutoff, _)), Some(&(next, _))) => {
            let margin = cutoff_margin(cutoff);
            (next >= cutoff - margin).then_some(cutoff - margin)
        }
        _ => None,
    };
    let mut hits = match tie_at_cutoff {
        Some(min_score) => searcher.search(query, &ScoreAtLeast { min_score })?,
        None => hits,
    };

    hits.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

    // Re-order each run of equal scores that starts inside the first `limit` hits by primary key.
    let mut start = 0;
    while start < hits.len() && start < limit {
        let score = hits[start].0;
        let end = start
            + hits[start..]
                .iter()
                .take_while(|(s, _)| s.total_cmp(&score) == Ordering::Equal)
                .count();
        if end - start > 1 && !key_fields.is_empty() {
            // Only the run's first `limit - start` documents by primary key are kept, so hold at
            // most that many keys: a max-heap that drops its largest key once it is full.
            let keep = (limit - start).min(end - start);
            let mut smallest: BinaryHeap<(Vec<KeyPart>, DocAddress)> =
                BinaryHeap::with_capacity(keep + 1);
            for &(_, address) in &hits[start..end] {
                smallest.push((primary_key_of(searcher, key_fields, address)?, address));
                if smallest.len() > keep {
                    smallest.pop();
                }
            }
            for (slot, (_, address)) in hits[start..start + keep]
                .iter_mut()
                .zip(smallest.into_sorted_vec())
            {
                *slot = (score, address);
            }
            if keep < end - start {
                // The run fills the result; the documents not kept are past the cutoff.
                hits.truncate(start + keep);
                break;
            }
        }
        start = end;
    }

    hits.truncate(limit);
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_parts_order_within_a_column() {
        assert!(KeyPart::I64(-3) < KeyPart::I64(2));
        assert!(KeyPart::U64(9) < KeyPart::U64(10));
        assert!(KeyPart::F64(-0.5) < KeyPart::F64(0.25));
        assert!(KeyPart::Str("a".into()) < KeyPart::Str("b".into()));
        assert!(KeyPart::Null < KeyPart::I64(i64::MIN));
        assert!(
            vec![KeyPart::I64(1), KeyPart::Str("z".into())]
                < vec![KeyPart::I64(2), KeyPart::Str("a".into())]
        );
    }
}
