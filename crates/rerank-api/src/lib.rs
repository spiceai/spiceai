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

//! The reranking contract.
//!
//! A reranker scores candidate documents against a query and returns one score per
//! document. Implemented by provider crates; called by the runtime's `rerank()` UDTF,
//! which never names a provider.
//!
//! Deliberately tiny — `async-trait` and `snafu`, nothing else. A reranker vendor is
//! usually a small HTTP client, and this crate is what keeps its build that way.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use snafu::Snafu;

/// Name → reranker map. Holds native rerankers (e.g. Cohere, Voyage, BGE) once
/// provider support lands. Users can also use any chat model as a reranker
/// today via the `LlmRerank` adapter, so this store may be empty even in a
/// fully-functional deployment.
pub type RerankerModelStore = std::collections::HashMap<String, Arc<dyn Rerank>>;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("Reranker model '{model}' failed: {source}"))]
    ModelCallFailed {
        model: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Reranker model '{model}' returned an unparseable response. Expected a JSON array of {{id, score}} (listwise) or object {{score}} (pointwise), but the model returned: {response}"
    ))]
    UnparseableResponse { model: String, response: String },

    #[snafu(display(
        "Reranker model '{model}' returned no scores for the provided documents (expected {expected}, got {actual})."
    ))]
    MismatchedScoreCount {
        model: String,
        expected: usize,
        actual: usize,
    },

    /// A listwise request asks one choice question with an option per document, and
    /// evaluation models limit how many options a choice may have.
    #[snafu(display(
        "Reranker model '{model}' can rank at most {max} documents in one listwise request, but got {count}. Use strategy => 'pointwise', or send fewer candidates (for example, a smaller limit on the search inside rerank())."
    ))]
    TooManyDocuments {
        model: String,
        count: usize,
        max: usize,
    },

    #[snafu(display("Reranker health check failed: {source}"))]
    HealthCheckFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to build HTTP client for reranker '{model}' — standard timeout/TLS defaults are unavailable."
    ))]
    HttpClientCreationFailed { model: String },

    #[snafu(display(
        "Failed to load local reranker model '{model}': {source}. Check the model id/path and that the artifacts (config.json, tokenizer.json, weights) are present. See: https://spiceai.org/docs/features/search/rerank"
    ))]
    LocalModelLoadFailed {
        model: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Downloading the model from the Hugging Face Hub failed. The source names the reranker,
    /// the cause and the fix, so it is the whole message.
    #[snafu(display("{source}"))]
    FailedToDownloadModel {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Reranker model '{model}' returned no score for a document. This usually means the model is not a cross-encoder/classifier reranker."
    ))]
    EmptyPrediction { model: String },

    #[snafu(display(
        "Reranker model '{model}' returned {actual} scores for a document (expected exactly 1). This usually means the model is a multi-class classifier rather than a single-class cross-encoder/classifier reranker."
    ))]
    UnexpectedScoreCount { model: String, actual: usize },

    #[snafu(display(
        "Reranker model '{model}' returned a non-finite score for a document. This usually means the model's classification head produced an invalid (NaN/Inf) logit."
    ))]
    NonFiniteScore { model: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Tokens a model used to rerank, summed over every request one
/// [`Rerank::rerank`] call made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RerankUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

impl RerankUsage {
    #[must_use]
    pub fn total_tokens(self) -> u64 {
        self.input_tokens.saturating_add(self.output_tokens)
    }

    /// The total of the usages of several model requests. Every request is billed, so a
    /// request with no reported usage makes the total unknown (`None`), not too low.
    #[must_use]
    pub fn sum(usages: impl IntoIterator<Item = Option<Self>>) -> Option<Self> {
        usages
            .into_iter()
            .try_fold(Self::default(), |total, usage| {
                usage.map(|usage| Self {
                    input_tokens: total.input_tokens.saturating_add(usage.input_tokens),
                    output_tokens: total.output_tokens.saturating_add(usage.output_tokens),
                })
            })
    }
}

/// The result of one [`Rerank::rerank`] call.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reranked {
    /// One score for each document, in the order of the input documents.
    pub scores: Vec<f32>,
    /// The tokens the model used. `None` when the reranker does not report tokens,
    /// for example a local cross-encoder.
    pub usage: Option<RerankUsage>,
}

impl Reranked {
    /// Scores from a reranker that does not report token usage.
    #[must_use]
    pub fn unmetered(scores: Vec<f32>) -> Self {
        Self {
            scores,
            usage: None,
        }
    }
}

/// A reranker scores documents against a query. Higher score == more relevant.
///
/// Implementations must return exactly `documents.len()` scores, in the same
/// order as the input: `rerank(query, &docs).scores[i]` is the score for `docs[i]`.
/// Any mismatch surfaces as [`Error::MismatchedScoreCount`].
///
/// A reranker that wraps another reranker must forward the inner [`Reranked::usage`],
/// so that the `rerank()` task history records the tokens of the model call.
///
/// Note: `llms::rerank::LlmRerank`, the adapter that drives a chat model as a
/// reranker, is deliberately lenient with
/// partial LLM output — missing ids in a listwise response default to `0.0`
/// (least relevant) rather than erroring — because models occasionally skip
/// entries. Native rerankers are expected to score every document.
#[async_trait]
pub trait Rerank: Send + Sync + Debug {
    async fn rerank(&self, query: &str, documents: &[String]) -> Result<Reranked>;

    /// Name of this reranker model (for tracing / error messages).
    fn model_name(&self) -> Option<&str> {
        None
    }

    /// Whether this reranker runs remotely. UDTF callers can use this to
    /// decide parallelism / rate-limit policy.
    fn is_remote(&self) -> bool {
        true
    }

    async fn health(&self) -> Result<()> {
        let _ = self.rerank("health check", &["ok".to_string()]).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::RerankUsage;

    const USAGE: RerankUsage = RerankUsage {
        input_tokens: 10,
        output_tokens: 2,
    };

    #[test]
    fn sum_adds_every_usage() {
        assert_eq!(
            RerankUsage::sum([Some(USAGE), Some(USAGE)]),
            Some(RerankUsage {
                input_tokens: 20,
                output_tokens: 4,
            })
        );
    }

    #[test]
    fn sum_is_unknown_when_a_request_reports_no_usage() {
        assert_eq!(RerankUsage::sum([Some(USAGE), None]), None);
    }

    #[test]
    fn sum_of_no_requests_is_zero() {
        assert_eq!(RerankUsage::sum([]), Some(RerankUsage::default()));
    }
}
