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

use snafu::OptionExt;
use tantivy::collector::TopNComputer;
use tantivy::collector::sort_key::NaturalComparator;

use super::{Hit, OverflowSnafu, Result};

type Address<'a> = (&'a str, u64);

pub(super) enum TopHits<'a> {
    Exhaustive(TopNComputer<f32, Address<'a>, NaturalComparator>),
    Competitive {
        limit: usize,
        hits: BinaryHeap<Reverse<RankedHit<'a>>>,
    },
}

impl<'a> TopHits<'a> {
    pub(super) fn new(limit: usize, prune: bool) -> Result<Self> {
        if prune {
            Ok(Self::Competitive {
                limit,
                hits: BinaryHeap::new(),
            })
        } else {
            limit.checked_mul(2).context(OverflowSnafu)?;
            Ok(Self::Exhaustive(TopNComputer::new_with_comparator(
                limit,
                NaturalComparator,
            )))
        }
    }

    pub(super) fn threshold(&self) -> Option<f32> {
        match self {
            Self::Competitive { limit, hits } if hits.len() == *limit => {
                hits.peek().map(|hit| hit.0.score)
            }
            _ => None,
        }
    }

    pub(super) fn push(&mut self, score: f32, address: Address<'a>) {
        match self {
            Self::Exhaustive(top) => top.push(score, address),
            Self::Competitive { limit, hits } => {
                let hit = RankedHit { address, score };
                if hits.len() < *limit {
                    hits.push(Reverse(hit));
                } else if let Some(mut worst) = hits.peek_mut()
                    && hit > worst.0
                {
                    *worst = Reverse(hit);
                }
            }
        }
    }

    pub(super) fn into_hits(self) -> Vec<Hit> {
        match self {
            Self::Exhaustive(hits) => hits
                .into_sorted_vec()
                .into_iter()
                .map(|hit| {
                    RankedHit {
                        address: hit.doc,
                        score: hit.sort_key,
                    }
                    .into_hit()
                })
                .collect(),
            Self::Competitive { hits, .. } => hits
                .into_sorted_vec()
                .into_iter()
                .map(|Reverse(hit)| hit.into_hit())
                .collect(),
        }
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
