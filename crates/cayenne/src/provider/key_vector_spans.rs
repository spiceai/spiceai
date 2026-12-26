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

//! The sequence spans of key deletion vectors whose keys carry their own delete
//! sequences, and the bake prune cutoff that splits none of them.
//!
//! The catalog records such a vector (a mem-tier checkpoint's, or a merge's) at
//! the highest sequence of its keys, and the deletion-vector sweep and the
//! tombstone clears remove it by that sequence. A bake prunes the in-memory
//! deletion index by each key's own sequence. A prune at a cutoff between a
//! vector's lowest key and its recorded sequence drops the vector's low keys
//! from memory while the vector stays live: an insert of such a key then finds
//! no tombstone and records no re-insert, and the next open reads the vector
//! again and hides the row. So a bake prunes only at an [`UnsplitCutoff`].

use std::collections::HashMap;

/// The delete sequences of a key deletion vector whose keys hold more than one:
/// its lowest key sequence, and the sequence the catalog records it at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeySequenceSpan {
    lowest: i64,
    recorded: i64,
}

impl KeySequenceSpan {
    /// `None` unless `lowest < recorded`: a vector whose keys all have the
    /// sequence it is recorded at leaves memory and the catalog at one cutoff.
    #[must_use]
    pub(crate) fn new(lowest: i64, recorded: i64) -> Option<Self> {
        (lowest < recorded).then_some(Self { lowest, recorded })
    }

    /// Whether a prune at `cutoff` would drop some keys of the vector from
    /// memory and leave the vector live.
    fn splits_at(self, cutoff: i64) -> bool {
        self.lowest <= cutoff && cutoff < self.recorded
    }
}

/// A prune cutoff that splits no span the table knew when it was chosen
/// ([`KeyVectorSpans::unsplit_cutoff`]). The bake prunes only at one of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnsplitCutoff(i64);

impl UnsplitCutoff {
    #[must_use]
    pub(crate) fn get(self) -> i64 {
        self.0
    }
}

/// The spans of a table's live key deletion vectors, by the vector's path.
/// The path names a vector from its write on, while the catalog assigns its
/// delete file id only when it commits it.
///
/// A vector's span is added before its keys can be in the deletion index
/// without it: at the write of a vector, before its commit, and at a load of
/// the deletion index, before the loaded index is published. An entry for a
/// vector that is gone only lowers a prune; [`Self::forget_pruned_at`] drops the
/// entries a published prune covered whole.
#[derive(Debug, Default)]
pub(crate) struct KeyVectorSpans {
    spans: HashMap<String, KeySequenceSpan>,
}

impl KeyVectorSpans {
    pub(crate) fn insert(&mut self, path: String, span: KeySequenceSpan) {
        self.spans.insert(path, span);
    }

    pub(crate) fn extend(&mut self, spans: impl IntoIterator<Item = (String, KeySequenceSpan)>) {
        self.spans.extend(spans);
    }

    pub(crate) fn remove<'a>(&mut self, paths: impl IntoIterator<Item = &'a str>) {
        for path in paths {
            self.spans.remove(path);
        }
    }

    /// The highest cutoff at or below `cutoff` that splits no span: `cutoff`
    /// itself, or one below the lowest key of the run of overlapping spans that
    /// holds it. Pruning less than a bake may is always sound, as the bake keeps
    /// every tombstone above its cutoff anyway.
    #[must_use]
    pub(crate) fn unsplit_cutoff(&self, cutoff: i64) -> UnsplitCutoff {
        // Each span covers the cutoffs `lowest..recorded`. Merge them into runs,
        // joining spans that overlap or touch, and step below the run holding
        // `cutoff`: the sequence below a run's start is covered by no span.
        let mut covered: Vec<(i64, i64)> = self
            .spans
            .values()
            .filter(|span| span.lowest <= cutoff)
            .map(|span| (span.lowest, span.recorded - 1))
            .collect();
        covered.sort_unstable();
        let mut run: Option<(i64, i64)> = None;
        for (lowest, highest) in covered {
            match &mut run {
                Some((_, run_highest)) if lowest <= run_highest.saturating_add(1) => {
                    *run_highest = (*run_highest).max(highest);
                }
                _ => {
                    if let Some((start, end)) = run
                        && (start..=end).contains(&cutoff)
                    {
                        return UnsplitCutoff(start.saturating_sub(1));
                    }
                    run = Some((lowest, highest));
                }
            }
        }
        match run {
            Some((start, end)) if (start..=end).contains(&cutoff) => {
                UnsplitCutoff(start.saturating_sub(1))
            }
            _ => UnsplitCutoff(cutoff),
        }
    }

    /// Whether a prune at `cutoff` splits a span known now. A bake checks this
    /// under the listing fence before it publishes a prune chosen earlier.
    #[must_use]
    pub(crate) fn splits(&self, cutoff: UnsplitCutoff) -> bool {
        self.spans.values().any(|span| span.splits_at(cutoff.0))
    }

    /// Drop the spans a published prune at `cutoff` covered whole: every key of
    /// such a vector left memory with it, and only a load of the index, which
    /// adds the span again, brings them back.
    pub(crate) fn forget_pruned_at(&mut self, cutoff: UnsplitCutoff) {
        self.spans.retain(|_, span| span.recorded > cutoff.0);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.spans.len()
    }
}

#[cfg(test)]
mod tests {
    use super::{KeySequenceSpan, KeyVectorSpans};

    fn spans(ranges: &[(i64, i64)]) -> KeyVectorSpans {
        let mut out = KeyVectorSpans::default();
        for (index, &(lowest, recorded)) in ranges.iter().enumerate() {
            out.insert(
                index.to_string(),
                KeySequenceSpan::new(lowest, recorded).expect("a span"),
            );
        }
        out
    }

    /// Brute force from the definition: the highest `c <= cutoff` that no span
    /// holds as `lowest <= c < recorded`.
    fn oracle(ranges: &[(i64, i64)], cutoff: i64) -> i64 {
        (0..=cutoff)
            .rev()
            .find(|c| {
                !ranges
                    .iter()
                    .any(|&(lowest, recorded)| lowest <= *c && *c < recorded)
            })
            .unwrap_or(-1)
    }

    #[test]
    fn a_vector_at_one_sequence_has_no_span() {
        assert_eq!(KeySequenceSpan::new(5, 5), None);
        assert_eq!(KeySequenceSpan::new(6, 5), None);
    }

    #[test]
    fn a_cutoff_inside_a_span_steps_below_its_lowest_key() {
        let spans = spans(&[(4, 6)]);
        assert_eq!(spans.unsplit_cutoff(3).get(), 3);
        assert_eq!(spans.unsplit_cutoff(4).get(), 3);
        assert_eq!(spans.unsplit_cutoff(5).get(), 3);
        // At the recorded sequence the prune drops every key, and the sweep
        // may remove the vector.
        assert_eq!(spans.unsplit_cutoff(6).get(), 6);
    }

    #[test]
    fn touching_spans_step_below_the_whole_run() {
        // `4..6` covers 4 and 5, `6..9` covers 6 to 8: no cutoff from 4 to 8 is
        // safe.
        let spans = spans(&[(4, 6), (6, 9), (12, 14)]);
        assert_eq!(spans.unsplit_cutoff(8).get(), 3);
        assert_eq!(spans.unsplit_cutoff(9).get(), 9);
        assert_eq!(spans.unsplit_cutoff(13).get(), 11);
    }

    #[test]
    fn unsplit_cutoff_matches_the_definition() {
        // Seeded sweep over small random span sets against the brute force.
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = |bound: i64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            i64::try_from(state % u64::try_from(bound).expect("bound")).expect("fits")
        };
        for _ in 0..2_000 {
            let count = next(6);
            let ranges: Vec<(i64, i64)> = (0..count)
                .map(|_| {
                    let lowest = next(30);
                    (lowest, lowest + 1 + next(8))
                })
                .collect();
            let registry = spans(&ranges);
            for cutoff in 0..40 {
                let chosen = registry.unsplit_cutoff(cutoff);
                assert_eq!(
                    chosen.get(),
                    oracle(&ranges, cutoff),
                    "spans {ranges:?}, cutoff {cutoff}"
                );
                assert!(
                    !registry.splits(chosen),
                    "spans {ranges:?}, cutoff {cutoff}"
                );
            }
        }
    }

    #[test]
    fn a_prune_forgets_only_the_spans_it_covered_whole() {
        let mut registry = spans(&[(1, 3), (4, 6)]);
        let cutoff = registry.unsplit_cutoff(5);
        assert_eq!(cutoff.get(), 3);
        registry.forget_pruned_at(cutoff);
        assert_eq!(registry.len(), 1);
        assert_eq!(registry.unsplit_cutoff(5).get(), 3);
    }
}
