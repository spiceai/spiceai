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

pub mod text;
#[cfg(feature = "elasticsearch")]
pub mod udtf_text;
pub mod vector;
pub mod vector_udtf;

use crate::request::MAX_SEARCH_LIMIT;

/// The `limit` argument a candidate passes to the `text_search` or `vector_search` function.
///
/// Without one, those functions return at most 1,000 rows, which capped `/v1/search` at 1,000
/// results for any `limit` from 1,001 to 10,000. They also reject a `limit` above
/// [`MAX_SEARCH_LIMIT`]. Reciprocal rank fusion asks each candidate for a pool wider than the
/// response (`rrf_candidate_pool_size`), so the pool is clamped to [`MAX_SEARCH_LIMIT`]. A
/// request's own `limit` is at most [`MAX_SEARCH_LIMIT`] (`check_search_limit`), so the clamp
/// only narrows the extra fusion margin: each candidate still returns every requested row.
pub(crate) fn udtf_candidate_limit(limit: Option<usize>) -> Option<usize> {
    limit.map(|limit| limit.min(MAX_SEARCH_LIMIT))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_limit_keeps_every_valid_request_limit() {
        // Every limit `/v1/search` accepts reaches the search function unchanged.
        for limit in [1, 3, 1_000, 1_001, 5_000, MAX_SEARCH_LIMIT] {
            assert_eq!(udtf_candidate_limit(Some(limit)), Some(limit));
        }
    }

    #[test]
    fn candidate_limit_clamps_a_wider_fusion_pool_to_the_function_maximum() {
        // RRF widens the pool to 4x the request; above the maximum the functions would reject it.
        assert_eq!(
            udtf_candidate_limit(Some(4 * 5_000)),
            Some(MAX_SEARCH_LIMIT)
        );
        assert_eq!(udtf_candidate_limit(None), None);
    }
}
