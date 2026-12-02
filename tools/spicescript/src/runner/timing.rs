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

//! Latency percentiles, shared by every step that reports them.

use std::time::Duration;

/// Samples needed beyond a percentile for it to be reported: P99 needs
/// 1,000 samples, P99.9 10,000.
const BEYOND_PERCENTILE: usize = 10;

/// The sample below which `per_mille`/1000 of `sorted` fall (nearest rank),
/// when there are at least [`BEYOND_PERCENTILE`] samples beyond it.
pub(super) fn percentile<T: Copy>(sorted: &[T], per_mille: usize) -> Option<T> {
    let beyond = sorted.len() * (1000 - per_mille) / 1000;
    if beyond < BEYOND_PERCENTILE {
        return None;
    }
    let rank = (sorted.len() * per_mille).div_ceil(1000);
    sorted.get(rank.saturating_sub(1)).copied()
}

/// The samples a percentile needs.
pub(super) fn needed_for(per_mille: usize) -> usize {
    BEYOND_PERCENTILE * 1000 / (1000 - per_mille)
}

/// A percentile as reported, or why it is not: `n/a (needs 1000 <noun>)`.
pub(super) fn shown(latency: Option<Duration>, per_mille: usize, noun: &str) -> String {
    shown_with(latency, per_mille, noun, ms)
}

/// [`shown`] for a percentile of any sample, formatted by `format`.
pub(super) fn shown_with<T>(
    value: Option<T>,
    per_mille: usize,
    noun: &str,
    format: impl FnOnce(T) -> String,
) -> String {
    match value {
        Some(value) => format(value),
        None => format!("n/a (needs {} {noun})", needed_for(per_mille)),
    }
}

fn ms(d: Duration) -> String {
    format!("{:.1}ms", d.as_secs_f64() * 1000.0)
}

/// `n <noun>: p99 …, p99.9 …, max …` over `samples`, in any order.
pub(super) fn summary(samples: &[Duration], noun: &str) -> String {
    format!("{} {noun}: {}", samples.len(), percentiles(samples, noun))
}

/// `p99 …, p99.9 …, max …` over `samples`, in any order.
pub(super) fn percentiles(samples: &[Duration], noun: &str) -> String {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    format!(
        "p99 {}, p99.9 {}, max {}",
        shown(percentile(&sorted, 990), 990, noun),
        shown(percentile(&sorted, 999), 999, noun),
        sorted.last().map_or_else(|| "n/a".to_string(), |d| ms(*d)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_need_ten_samples_beyond_them() {
        let sorted: Vec<Duration> = (1..=1000).map(Duration::from_millis).collect();
        assert_eq!(percentile(&sorted, 990), Some(Duration::from_millis(990)));
        assert_eq!(percentile(&sorted, 999), None, "1 sample beyond p99.9");
        assert_eq!(
            percentile(&sorted[..999], 990),
            None,
            "9 samples beyond p99"
        );
        let many: Vec<Duration> = (1..=10_000).map(Duration::from_millis).collect();
        assert_eq!(percentile(&many, 999), Some(Duration::from_millis(9990)));
        assert_eq!((needed_for(990), needed_for(999)), (1000, 10_000));
    }

    #[test]
    fn a_summary_names_the_count_and_max_and_only_the_percentiles_it_can() {
        // Unsorted on purpose: the summary sorts.
        let mut runs: Vec<Duration> = (1..=1000).rev().map(Duration::from_millis).collect();
        assert_eq!(
            summary(&runs, "runs"),
            "1000 runs: p99 990.0ms, p99.9 n/a (needs 10000 runs), max 1000.0ms"
        );
        runs.truncate(20);
        assert_eq!(
            summary(&runs, "refreshes"),
            "20 refreshes: p99 n/a (needs 1000 refreshes), p99.9 n/a (needs 10000 refreshes), max 1000.0ms"
        );
        assert_eq!(
            summary(&[], "runs"),
            "0 runs: p99 n/a (needs 1000 runs), p99.9 n/a (needs 10000 runs), max n/a"
        );
    }
}
