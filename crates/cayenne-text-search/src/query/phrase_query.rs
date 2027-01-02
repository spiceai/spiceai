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

//! How often a phrase occurs in a row: the term frequency BM25 scores a
//! phrase with, counted from the positions of its terms.
//!
//! The slop functions port Tantivy's `PhraseScorer` slop counting, so they
//! reproduce Tantivy's counts, including where its count for three or more
//! terms is approximate. One difference is deliberate. For a phrase of three
//! or more terms, Tantivy records the slop each kept position has spent so far
//! as a `u8`, so a spent slop above 255 wraps modulo 256 (300 is recorded as
//! 44). With a query slop above 255, a position that has already spent more
//! than 255 can then carry on as if it had spent almost nothing, and Tantivy
//! counts a match the slop does not allow. This port keeps the spent slop in a
//! `u64`, so the slop limit holds at any size. Two-term phrases, and phrases
//! with a slop of 255 or less, count exactly as in Tantivy.

use snafu::OptionExt;

use super::candidates::{PhraseCounts, PrefixCount, possible_phrase, possible_prefix_phrase};
use super::plan::{Phrase, Plan};
use super::postings::{FilePostings, Positions};
use super::{InvalidSnapshotSnafu, OverflowSnafu, Result};

pub(super) async fn phrase_count(
    file: &FilePostings,
    row: u64,
    phrase: &Phrase,
    positions: &Positions,
    counts: PhraseCounts,
) -> Result<u64> {
    if !possible_phrase(file, row, phrase) {
        return Ok(0);
    }
    // Each bit represents a possible phrase start. Position lists are
    // sorted. Wide positions and slop use the full lists below.
    if phrase.slop == 0 && phrase.terms.first().is_some_and(|&(_, offset)| offset == 0) {
        let mut starts = u64::MAX;
        let mut fits = true;
        for &(term, offset) in &phrase.terms {
            let tokens = file
                .posting(row, term)
                .and_then(|posting| positions.get(posting.positions))
                .context(InvalidSnapshotSnafu {
                    reason: "missing phrase positions",
                })?;
            if tokens.last().is_some_and(|&position| position >= 64) {
                fits = false;
                break;
            }
            let mask = tokens
                .iter()
                .fold(0_u64, |mask, &position| mask | (1 << position));
            starts &= if offset < 64 { mask >> offset } else { 0 };
        }
        if fits {
            return Ok(match counts {
                PhraseCounts::First => u64::from(starts != 0),
                PhraseCounts::All => u64::from(starts.count_ones()),
            });
        }
    }
    let mut words = Vec::with_capacity(phrase.terms.len());
    for &(term, offset) in &phrase.terms {
        let tokens = file
            .posting(row, term)
            .and_then(|posting| positions.get(posting.positions))
            .context(InvalidSnapshotSnafu {
                reason: "missing phrase positions",
            })?;
        words.push((tokens, offset));
    }
    if phrase.slop > 0 {
        return sloppy_phrase_count(&words, u64::from(phrase.slop));
    }
    let mut count = 0;
    if let Some(((first, _), rest)) = words.split_first() {
        for &start in *first {
            tokio::task::consume_budget().await;
            if rest.iter().all(|(tokens, offset)| {
                start
                    .checked_add(*offset)
                    .is_some_and(|position| tokens.binary_search(&position).is_ok())
            }) {
                count += 1;
                if counts == PhraseCounts::First {
                    break;
                }
            }
        }
    }
    Ok(count)
}

pub(super) fn sloppy_phrase_count(words: &[(&[u64], u64)], slop: u64) -> Result<u64> {
    // Align every term to the phrase start without subtracting below zero.
    let max_offset = words.iter().map(|&(_, offset)| offset).max().unwrap_or(0);
    let mut aligned = Vec::with_capacity(words.len());
    for &(tokens, offset) in words {
        let shift = max_offset - offset;
        let positions = tokens
            .iter()
            .map(|position| position.checked_add(shift))
            .collect::<Option<Vec<_>>>()
            .context(OverflowSnafu)?;
        aligned.push(positions);
    }
    let Some((last, [first, middle @ ..])) = aligned.split_last() else {
        return Ok(0);
    };
    if middle.is_empty() {
        return Ok(slop_count(first, last, slop));
    }
    let mut left = first.clone();
    let mut left_slops = Vec::new();
    for right in middle {
        carrying_slop_count(&mut left, &mut left_slops, right, slop, true);
        if left.is_empty() {
            return Ok(0);
        }
    }
    Ok(carrying_slop_count(
        &mut left,
        &mut left_slops,
        last,
        slop,
        false,
    ))
}

// Tantivy's `intersection_count_with_slop` for a two-term phrase.
fn slop_count(left: &[u64], right: &[u64], slop: u64) -> u64 {
    let (mut left_index, mut right_index, mut count) = (0, 0, 0);
    while left_index < left.len() && right_index < right.len() {
        let (left_value, right_value) = (left[left_index], right[right_index]);
        if left_value.abs_diff(right_value) <= slop {
            // Prefer the last left position that does not pass the right one.
            while left
                .get(left_index + 1)
                .is_some_and(|&next| next <= right_value)
            {
                left_index += 1;
            }
            count += 1;
            left_index += 1;
            right_index += 1;
        } else if left_value < right_value {
            left_index += 1;
        } else {
            right_index += 1;
        }
    }
    count
}

// Tantivy's `intersection_count_with_carrying_slop`. Each kept left position
// carries the slop spent so far. With `update_left`, `left` becomes the
// positions that can still extend the phrase.
fn carrying_slop_count(
    left: &mut Vec<u64>,
    left_slops: &mut Vec<u64>,
    right: &[u64],
    max_slop: u64,
    update_left: bool,
) -> u64 {
    if left.is_empty() || right.is_empty() {
        if update_left {
            left.clear();
            left_slops.clear();
        }
        return 0;
    }
    let mut positions = Vec::new();
    let mut slops: Vec<u64> = Vec::new();
    let mut keep = |slop: u64, position: u64| {
        if !update_left {
            return;
        }
        if positions.last() == Some(&position) {
            if let Some(last) = slops.last_mut() {
                *last = (*last).min(slop);
            }
        } else {
            positions.push(position);
            slops.push(slop);
        }
    };
    let (mut left_index, mut right_index, mut count) = (0, 0, 0);
    loop {
        let left_value = left[left_index];
        let spent = left_slops.get(left_index).copied().unwrap_or(0);
        let right_value = right[right_index];
        let distance = spent.saturating_add(left_value.abs_diff(right_value));
        if distance <= max_slop {
            let (smaller, larger, mut index, smaller_positions) = if left_value < right_value {
                (left_value, right_value, left_index, left.as_slice())
            } else {
                (right_value, left_value, right_index, right)
            };
            let mut new_slop = distance;
            keep(new_slop, smaller);
            while let Some(&next) = smaller_positions.get(index + 1) {
                if next > larger {
                    break;
                }
                index += 1;
                new_slop = spent.saturating_add(next.abs_diff(larger));
                keep(new_slop, next);
            }
            keep(new_slop, larger);
            count += 1;
            left_index += 1;
            right_index += 1;
        } else if left_value < right_value {
            left_index += 1;
        } else {
            right_index += 1;
        }
        if left_index >= left.len() {
            let left_value = left[left.len() - 1];
            let spent = left_slops.last().copied().unwrap_or(0);
            for &right_value in &right[right_index..] {
                let slop = spent.saturating_add(left_value.abs_diff(right_value));
                if slop <= max_slop {
                    keep(slop, right_value);
                }
            }
            break;
        }
        if right_index >= right.len() {
            let right_value = right[right.len() - 1];
            for (index, &left_value) in left.iter().enumerate().skip(left_index) {
                let spent = left_slops.get(index).copied().unwrap_or(0);
                let slop = spent.saturating_add(left_value.abs_diff(right_value));
                if slop <= max_slop {
                    keep(slop, left_value);
                }
            }
            break;
        }
    }
    if update_left {
        *left = positions;
        *left_slops = slops;
    }
    count
}

// Count a prefix phrase the way Tantivy's `PhrasePrefixScorer` does: each
// expanded suffix term adds the phrase starts that it directly follows.
pub(super) fn prefix_phrase_count(
    file: &FilePostings,
    row: u64,
    plan: &Plan,
    id: usize,
    positions: &Positions,
    counts: PhraseCounts,
) -> Result<PrefixCount> {
    if !possible_prefix_phrase(file, row, plan, id) {
        return Ok(PrefixCount::default());
    }
    let prefix = &plan.prefix_phrases[id];
    let tokens = |term: usize| {
        file.posting(row, term)
            .and_then(|posting| positions.get(posting.positions))
            .context(InvalidSnapshotSnafu {
                reason: "missing phrase positions",
            })
    };
    let Some(((first, _), rest)) = prefix.terms.split_first() else {
        return Ok(PrefixCount::default());
    };
    let first = tokens(*first)?;
    let rest = rest
        .iter()
        .map(|&(term, offset)| Ok((tokens(term)?, offset)))
        .collect::<Result<Vec<_>>>()?;
    let starts = first
        .iter()
        .copied()
        .filter(|start| {
            rest.iter().all(|(positions, offset)| {
                start
                    .checked_add(*offset)
                    .is_some_and(|position| positions.binary_search(&position).is_ok())
            })
        })
        .collect::<Vec<_>>();
    let mut count = PrefixCount {
        matched: 0,
        phrase: starts.len() as u64,
    };
    for &term in &plan.expansions[prefix.suffixes].terms {
        if counts == PhraseCounts::First && count.matched > 0 {
            break;
        }
        if file.posting(row, term).is_none() {
            continue;
        }
        let suffix = tokens(term)?;
        count.matched += starts
            .iter()
            .filter(|&&start| {
                start
                    .checked_add(prefix.suffix_offset)
                    .is_some_and(|position| suffix.binary_search(&position).is_ok())
            })
            .count() as u64;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::sloppy_phrase_count;

    // Phrase frequencies from Tantivy 0.26.1 `explain` on the same rows with
    // `TopDocs`. Each term is (positions in the row, offset in the query).
    #[test]
    fn sloppy_phrase_counts_match_tantivy() {
        let count = |terms: &[(&[u64], u64)], slop| sloppy_phrase_count(terms, slop).ok();
        // "red red fox fox jumps jumps" for "red fox jumps"
        let doubled: &[(&[u64], u64)] = &[(&[0, 1], 0), (&[2, 3], 1), (&[4, 5], 2)];
        assert_eq!(count(doubled, 1), Some(1));
        assert_eq!(count(doubled, 2), Some(2));
        assert_eq!(count(doubled, 4), Some(2));
        // "fox red jumps red fox" for "red fox jumps"
        let shuffled: &[(&[u64], u64)] = &[(&[1, 3], 0), (&[0, 4], 1), (&[2], 2)];
        assert_eq!(count(shuffled, 2), Some(0));
        assert_eq!(count(shuffled, 3), Some(1));
        // "jumps fox red" for "red fox jumps"
        let reversed: &[(&[u64], u64)] = &[(&[2], 0), (&[1], 1), (&[0], 2)];
        assert_eq!(count(reversed, 3), Some(0));
        assert_eq!(count(reversed, 4), Some(1));
        // "fox red jumps red fox" and "red x x x x x fox jumps" for "red fox"~5
        assert_eq!(count(&[(&[1, 3], 0), (&[0, 4], 1)], 5), Some(2));
        assert_eq!(count(&[(&[0], 0), (&[6], 1)], 5), Some(1));
    }
}
