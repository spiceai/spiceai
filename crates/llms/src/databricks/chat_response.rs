/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Reads the chat answers of Databricks that differ from the `OpenAI` API.
//!
//! The `content` of a message, and of a streamed delta, is a string or a list of parts:
//!
//! ```text
//! [{"type": "reasoning", "summary": [{"type": "summary_text", "text": "..."}]},
//!  {"type": "text", "text": "..."}]
//! ```
//!
//! See the
//! [API reference](https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/api-reference).

use std::{
    pin::Pin,
    task::{Context, Poll, ready},
};

use async_openai::{
    error::OpenAIError,
    types::chat::{CompletionUsage, CreateChatCompletionStreamResponse},
};
use futures::{Stream, StreamExt, stream::Fuse};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeOwned, Error},
};
use serde_json::Value;

/// A `T` read from an answer after each list of content parts became the text in `content` and the
/// reasoning in `reasoning_content`.
///
/// A part that is neither text nor reasoning is an error, because the answer would be incomplete
/// without it. Encrypted reasoning has no text and is left out.
pub(super) struct Flattened<T>(pub(super) T);

impl<'de, T: DeserializeOwned> Deserialize<'de> for Flattened<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut answer = Value::deserialize(deserializer)?;
        if let Some(choices) = answer.get_mut("choices").and_then(Value::as_array_mut) {
            for choice in choices {
                for message in ["message", "delta"] {
                    if let Some(message) = choice.get_mut(message) {
                        flatten_content(message).map_err(D::Error::custom)?;
                    }
                }
            }
        }
        T::deserialize(answer).map(Self).map_err(D::Error::custom)
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ContentPart {
    Text { text: String },
    Reasoning { summary: Vec<ReasoningSummary> },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ReasoningSummary {
    SummaryText { text: String },
    SummaryEncryptedText {},
}

fn flatten_content(message: &mut Value) -> Result<(), serde_json::Error> {
    let Some(content @ Value::Array(_)) = message.get("content") else {
        return Ok(());
    };

    let mut text: Option<String> = None;
    let mut reasoning = String::new();
    for part in Vec::<ContentPart>::deserialize(content)? {
        match part {
            ContentPart::Text { text: part } => text.get_or_insert_default().push_str(&part),
            ContentPart::Reasoning { summary } => {
                for item in summary {
                    if let ReasoningSummary::SummaryText { text } = item {
                        reasoning.push_str(&text);
                    }
                }
            }
        }
    }

    message["content"] = text.into();
    if !reasoning.is_empty() {
        message["reasoning_content"] = reasoning.into();
    }
    Ok(())
}

/// Reports the usage of a stream once, in a last chunk without choices, as `OpenAI` does.
///
/// Every chunk Databricks streams carries the usage of the answer so far, and Spice adds up the
/// usage of the chunks it receives.
pub(super) struct FinalUsage<S> {
    chunks: Fuse<S>,
    last: Option<CreateChatCompletionStreamResponse>,
}

impl<S: Stream> FinalUsage<S> {
    pub(super) fn new(chunks: S) -> Self {
        Self {
            chunks: chunks.fuse(),
            last: None,
        }
    }
}

impl<S> Stream for FinalUsage<S>
where
    S: Stream<Item = Result<CreateChatCompletionStreamResponse, OpenAIError>> + Unpin,
{
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            let mut chunk = match ready!(self.chunks.poll_next_unpin(cx)) {
                Some(Ok(chunk)) => chunk,
                Some(Err(error)) => {
                    self.last = None;
                    return Poll::Ready(Some(Err(error)));
                }
                None => return Poll::Ready(self.last.take().map(Ok)),
            };
            let Some(usage) = chunk.usage.take() else {
                return Poll::Ready(Some(Ok(chunk)));
            };

            let choices = std::mem::take(&mut chunk.choices);
            if self.last.is_none() || reports_tokens(&usage) {
                let mut last = chunk.clone();
                last.usage = Some(usage);
                self.last = Some(last);
            }
            if !choices.is_empty() {
                chunk.choices = choices;
                return Poll::Ready(Some(Ok(chunk)));
            }
        }
    }
}

/// Whether `usage` counts any token. Null counts are read as zero.
fn reports_tokens(usage: &CompletionUsage) -> bool {
    usage.prompt_tokens > 0 || usage.completion_tokens > 0 || usage.total_tokens > 0
}
