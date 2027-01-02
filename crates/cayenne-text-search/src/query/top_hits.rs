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

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use super::Hit;

type Address<'a> = (&'a str, u64);

/// The best `limit` hits, whatever order they arrive in: equal scores rank by address.
pub(super) struct TopHits<'a> {
    limit: usize,
    /// Whether [`Self::threshold`] may rule out hits.
    prune: bool,
    hits: BinaryHeap<Reverse<RankedHit<'a>>>,
}

impl<'a> TopHits<'a> {
    pub(super) fn new(limit: usize, prune: bool) -> Self {
        Self {
            limit,
            prune,
            hits: BinaryHeap::new(),
        }
    }

    /// A hit that scores below this cannot be among the best.
    pub(super) fn threshold(&self) -> Option<f32> {
        (self.prune && self.hits.len() == self.limit)
            .then(|| self.hits.peek().map(|hit| hit.0.score))
            .flatten()
    }

    pub(super) fn push(&mut self, score: f32, address: Address<'a>) {
        let hit = RankedHit { address, score };
        if self.hits.len() < self.limit {
            self.hits.push(Reverse(hit));
        } else if let Some(mut worst) = self.hits.peek_mut()
            && hit > worst.0
        {
            *worst = Reverse(hit);
        }
    }

    pub(super) fn into_hits(self) -> Vec<Hit> {
        self.hits
            .into_sorted_vec()
            .into_iter()
            .map(|Reverse(hit)| hit.into_hit())
            .collect()
    }
}

pub(super) struct RankedHit<'a> {
    address: Address<'a>,
    score: f32,
}

impl RankedHit<'_> {
    fn into_hit(self) -> Hit {
        Hit {
            file: self.address.0.to_owned(),
            row: self.address.1,
            score: self.score,
        }
    }
}

impl Ord for RankedHit<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.address.cmp(&self.address))
    }
}

impl PartialOrd for RankedHit<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for RankedHit<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for RankedHit<'_> {}

#[cfg(test)]
mod tests {
    use super::TopHits;

    #[test]
    fn hits_rank_the_same_in_any_arrival_order() {
        // Scores 0, 1 and 2, each shared by rows of two files.
        let hits = (0..24_u64)
            .map(|row| (f32::from(u8::try_from(row % 3).expect("score")), row))
            .collect::<Vec<_>>();
        let ranked = |order: &mut dyn Iterator<Item = usize>| {
            let mut top = TopHits::new(10, true);
            for index in order {
                let (score, row) = hits[index];
                let file = if row % 2 == 0 { "a" } else { "b" };
                if top.threshold().is_none_or(|threshold| score >= threshold) {
                    top.push(score, (file, row));
                }
            }
            top.into_hits()
                .into_iter()
                .map(|hit| (hit.file, hit.row))
                .collect::<Vec<_>>()
        };
        let expected = [2, 8, 14, 20]
            .map(|row| ("a".to_owned(), row))
            .into_iter()
            .chain([5, 11, 17, 23].map(|row| ("b".to_owned(), row)))
            .chain([4, 10].map(|row| ("a".to_owned(), row)))
            .collect::<Vec<_>>();
        assert_eq!(ranked(&mut (0..24)), expected);
        assert_eq!(ranked(&mut (0..24).rev()), expected);
        assert_eq!(ranked(&mut (0..24).map(|index| index * 7 % 24)), expected);
    }
}
