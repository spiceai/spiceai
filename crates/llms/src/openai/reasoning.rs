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

//! Reasoning from an `OpenAI`-compatible upstream, under the one name Spice emits.
//!
//! Upstreams name a reasoning model's reasoning in two ways: `reasoning_content` (llama-server,
//! `SGLang`, `DeepSeek`) and `reasoning` (vLLM, Ollama, `OpenRouter`). The async-openai types read
//! only `reasoning_content`. A serde alias cannot add `reasoning`, because it refuses a payload
//! that carries both names, and some servers send both. So these wrappers parse the payload as
//! usual and then read `reasoning` from the same text when it is there.
//!
//! When both names carry text, `reasoning_content` wins: it is the name Spice emits, so a server
//! that already sends it keeps the exact behavior it had. Servers that send both send the same
//! text under each name.

use async_openai::types::chat::{
    ChatChoiceStream, ChatCompletionStreamResponseDelta, CreateChatCompletionResponse,
    CreateChatCompletionStreamResponse,
};
use serde::{Deserialize, Deserializer, de::Error as _};
use serde_json::value::RawValue;

/// The key of the alias, as it appears in JSON text.
const REASONING_KEY: &str = "\"reasoning\"";

/// A streamed chunk whose `delta.reasoning_content` also takes an upstream's `delta.reasoning`.
pub(super) struct UpstreamChunk(pub(super) CreateChatCompletionStreamResponse);

/// A response whose `message.reasoning_content` also takes an upstream's `message.reasoning`.
pub(super) struct UpstreamResponse(pub(super) CreateChatCompletionResponse);

#[derive(Deserialize)]
struct AliasPayload {
    #[serde(default)]
    choices: Vec<AliasChoice>,
}

#[derive(Deserialize)]
struct AliasChoice {
    #[serde(default)]
    delta: Option<AliasMessage>,
    #[serde(default)]
    message: Option<AliasMessage>,
}

#[derive(Deserialize)]
struct AliasMessage {
    /// Any JSON value, so that a `reasoning` of another shape is ignored instead of failing a
    /// payload that parsed.
    #[serde(default)]
    reasoning: Option<serde_json::Value>,
}

/// The `reasoning` text of each choice, in the order of `choices`. `None` when the text has no
/// such key, which is the common case and costs only a substring search.
fn aliased_reasoning(json: &str) -> Option<Vec<Option<String>>> {
    if !json.contains(REASONING_KEY) {
        return None;
    }
    let payload: AliasPayload = serde_json::from_str(json).ok()?;
    Some(
        payload
            .choices
            .into_iter()
            .map(|choice| match choice.delta.or(choice.message)?.reasoning? {
                serde_json::Value::String(reasoning) => Some(reasoning),
                _ => None,
            })
            .collect(),
    )
}

/// The reasoning to keep: `reasoning_content` when it has text, else the alias. An empty string
/// is no reasoning, so a client that concatenates fragments never has to filter one.
fn merge(reasoning_content: Option<String>, alias: Option<String>) -> Option<String> {
    reasoning_content
        .filter(|r| !r.is_empty())
        .or(alias)
        .filter(|r| !r.is_empty())
}

fn take_alias(aliases: Option<&mut Vec<Option<String>>>, i: usize) -> Option<String> {
    aliases.and_then(|a| a.get_mut(i)).and_then(Option::take)
}

impl<'de> Deserialize<'de> for UpstreamChunk {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        let mut chunk: CreateChatCompletionStreamResponse = serde_json::from_str(raw.get())
            .or_else(|error| content_filter_chunk(raw.get()).ok_or(error))
            .map_err(D::Error::custom)?;
        let mut aliases = aliased_reasoning(raw.get());
        for (i, choice) in chunk.choices.iter_mut().enumerate() {
            choice.delta.reasoning_content = merge(
                choice.delta.reasoning_content.take(),
                take_alias(aliases.as_mut(), i),
            );
        }
        Ok(Self(chunk))
    }
}

impl<'de> Deserialize<'de> for UpstreamResponse {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        let mut response: CreateChatCompletionResponse =
            serde_json::from_str(raw.get()).map_err(D::Error::custom)?;
        let mut aliases = aliased_reasoning(raw.get());
        for (i, choice) in response.choices.iter_mut().enumerate() {
            choice.message.reasoning_content = merge(
                choice.message.reasoning_content.take(),
                take_alias(aliases.as_mut(), i),
            );
        }
        Ok(Self(response))
    }
}

/// A chunk in which Azure `OpenAI`'s asynchronous content filter reports on text it already sent.
/// Such a choice carries the filter's results, and `finish_reason: "content_filter"` when the
/// filter ends the answer, but no `delta`, which every other chunk has. `None` for any other chunk.
/// <https://learn.microsoft.com/azure/ai-services/openai/concepts/content-streaming>
fn content_filter_chunk(json: &str) -> Option<CreateChatCompletionStreamResponse> {
    let mut chunk: serde_json::Value = serde_json::from_str(json).ok()?;
    for choice in chunk.get_mut("choices")?.as_array_mut()? {
        let choice = choice.as_object_mut()?;
        if !choice.contains_key("delta") {
            if !choice.contains_key("content_filter_results") || choice.contains_key("message") {
                return None;
            }
            choice.insert("delta".to_string(), serde_json::json!({}));
        }
    }
    serde_json::from_value(chunk).ok()
}

fn carries_both(choice: &ChatChoiceStream) -> bool {
    choice.delta.reasoning_content.is_some()
        && choice.delta.content.as_ref().is_some_and(|c| !c.is_empty())
}

/// Splits a chunk in which a choice carries reasoning and answer text together (llama-server
/// can send one) into two chunks: that reasoning first, then the rest of the chunk. A streamed
/// chunk then carries reasoning or answer text, never both, and all of a choice's reasoning
/// still comes before its answer.
pub(super) fn split_reasoning(
    mut chunk: CreateChatCompletionStreamResponse,
) -> (
    CreateChatCompletionStreamResponse,
    Option<CreateChatCompletionStreamResponse>,
) {
    if !chunk.choices.iter().any(carries_both) {
        return (chunk, None);
    }

    // Copy the chunk's other fields without its choices, which differ between the two parts.
    let choices = std::mem::take(&mut chunk.choices);
    let mut reasoning = chunk.clone();
    reasoning.usage = None;
    chunk.choices = choices;

    reasoning.choices = chunk
        .choices
        .iter_mut()
        .filter(|choice| carries_both(choice))
        .map(|choice| ChatChoiceStream {
            index: choice.index,
            delta: ChatCompletionStreamResponseDelta {
                reasoning_content: choice.delta.reasoning_content.take(),
                role: choice.delta.role.take(),
                ..empty_delta()
            },
            finish_reason: None,
            logprobs: None,
        })
        .collect();
    (reasoning, Some(chunk))
}

#[expect(deprecated)]
fn empty_delta() -> ChatCompletionStreamResponseDelta {
    ChatCompletionStreamResponseDelta {
        content: None,
        reasoning_content: None,
        function_call: None,
        tool_calls: None,
        role: None,
        refusal: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn chunk(delta: &Value) -> String {
        json!({
            "id": "chatcmpl-1",
            "object": "chat.completion.chunk",
            "created": 1_755_639_134,
            "model": "gpt-oss-20b",
            "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
        })
        .to_string()
    }

    fn response(message: &Value) -> String {
        json!({
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "created": 1_755_639_134,
            "model": "gpt-oss-20b",
            "choices": [{"index": 0, "message": message, "finish_reason": "stop"}]
        })
        .to_string()
    }

    fn streamed_reasoning(delta: &Value) -> Option<String> {
        let UpstreamChunk(chunk) = serde_json::from_str(&chunk(delta)).expect("a chunk");
        chunk.choices[0].delta.reasoning_content.clone()
    }

    fn message_reasoning(message: &Value) -> Option<String> {
        let UpstreamResponse(response) =
            serde_json::from_str(&response(message)).expect("a response");
        response.choices[0].message.reasoning_content.clone()
    }

    #[test]
    fn either_name_arrives_as_reasoning_content_in_both_modes() {
        for key in ["reasoning", "reasoning_content"] {
            assert_eq!(
                streamed_reasoning(&json!({ key: "The user wants" })).as_deref(),
                Some("The user wants"),
                "delta.{key}"
            );
            assert_eq!(
                message_reasoning(
                    &json!({"role": "assistant", "content": "Hi", key: "The user wants"})
                )
                .as_deref(),
                Some("The user wants"),
                "message.{key}"
            );
        }
    }

    /// The annotation and the final message of Microsoft's sample streams.
    #[test]
    fn a_content_filter_chunk_without_a_delta_is_read() {
        let parse = |choice: Value| {
            serde_json::from_value::<UpstreamChunk>(json!({
                "id": "", "object": "", "created": 0, "model": "", "choices": [choice]
            }))
            .map(|UpstreamChunk(chunk)| chunk)
        };
        let offsets = json!({"check_offset": 65, "start_offset": 65, "end_offset": 1056});

        let annotation = parse(json!({
            "index": 0, "finish_reason": null, "content_filter_offsets": offsets,
            "content_filter_results": {"hate": {"filtered": false, "severity": "safe"}}
        }))
        .expect("an annotation");
        assert_eq!(annotation.choices[0].finish_reason, None);
        assert_eq!(annotation.choices[0].delta, empty_delta());

        let blocked = parse(json!({
            "index": 0, "finish_reason": "content_filter", "content_filter_offsets": offsets,
            "content_filter_results": {"protected_material_text": {"detected": true, "filtered": true}}
        }))
        .expect("the final message");
        assert_eq!(
            blocked.choices[0].finish_reason,
            Some(async_openai::types::chat::FinishReason::ContentFilter)
        );

        // Text under another name is not dropped as an annotation.
        for filter in [json!({}), json!({"content_filter_results": {}})] {
            let mut choice = json!({"index": 0, "message": {"content": "hi"}});
            choice
                .as_object_mut()
                .expect("an object")
                .extend(filter.as_object().expect("an object").clone());
            parse(choice).expect_err("a message is not an annotation");
        }
    }

    /// A serde alias would refuse this payload as a duplicate field.
    #[test]
    fn a_payload_with_both_names_is_read_and_reasoning_content_wins() {
        let both = json!({"reasoning_content": "kept", "reasoning": "dropped"});
        assert_eq!(streamed_reasoning(&both).as_deref(), Some("kept"));

        let mut message = both;
        message["role"] = json!("assistant");
        assert_eq!(message_reasoning(&message).as_deref(), Some("kept"));
    }

    #[test]
    fn an_empty_or_null_name_falls_back_to_the_other() {
        assert_eq!(
            streamed_reasoning(&json!({"reasoning_content": "", "reasoning": "aliased"}))
                .as_deref(),
            Some("aliased")
        );
        assert_eq!(
            streamed_reasoning(&json!({"reasoning_content": null, "reasoning": "aliased"}))
                .as_deref(),
            Some("aliased")
        );
    }

    #[test]
    fn no_reasoning_or_an_empty_one_is_no_field() {
        assert_eq!(streamed_reasoning(&json!({"content": "Hi"})), None);
        assert_eq!(streamed_reasoning(&json!({"reasoning": ""})), None);
        assert_eq!(streamed_reasoning(&json!({"reasoning_content": ""})), None);
        assert_eq!(streamed_reasoning(&json!({"reasoning": null})), None);
        assert_eq!(
            message_reasoning(&json!({"role": "assistant", "content": "Hi"})),
            None
        );
    }

    /// Answer text that quotes the key is not reasoning.
    #[test]
    fn the_key_inside_content_is_not_reasoning() {
        assert_eq!(
            streamed_reasoning(&json!({"content": "{\"reasoning\": \"x\"}"})),
            None
        );
    }

    #[test]
    fn a_chunk_with_reasoning_and_content_is_split_reasoning_first() {
        let UpstreamChunk(combined) = serde_json::from_str(&chunk(&json!({
            "role": "assistant",
            "reasoning": "Done thinking.",
            "content": "Hello"
        })))
        .expect("a chunk");

        let (first, second) = split_reasoning(combined);
        let second = second.expect("the chunk is split");

        let first = &first.choices[0].delta;
        assert_eq!(first.reasoning_content.as_deref(), Some("Done thinking."));
        assert_eq!(first.content, None);

        let second = &second.choices[0].delta;
        assert_eq!(second.reasoning_content, None);
        assert_eq!(second.content.as_deref(), Some("Hello"));
    }

    #[test]
    fn a_chunk_with_one_kind_of_text_is_not_split() {
        for delta in [
            json!({"reasoning": "thinking"}),
            json!({"content": "answer"}),
            json!({"reasoning": "thinking", "content": ""}),
        ] {
            let UpstreamChunk(parsed) = serde_json::from_str(&chunk(&delta)).expect("a chunk");
            assert!(split_reasoning(parsed).1.is_none(), "{delta}");
        }
    }

    /// Two modes of one reply agree: the streamed fragments, split and concatenated, equal the
    /// non-streamed message. The reply is synthetic, in the shape vLLM serves gpt-oss with.
    #[test]
    fn streamed_and_non_streamed_replies_carry_the_same_reasoning() {
        let deltas = [
            json!({"role": "assistant", "reasoning": "The user"}),
            json!({"reasoning": " asks for 17 + 25."}),
            json!({"reasoning": " That is 42.", "content": "17 + 25"}),
            json!({"content": " = 42"}),
        ];
        let message = json!({
            "role": "assistant",
            "reasoning": "The user asks for 17 + 25. That is 42.",
            "content": "17 + 25 = 42"
        });

        let chunks: Vec<_> = deltas
            .iter()
            .flat_map(|delta| {
                let UpstreamChunk(parsed) = serde_json::from_str(&chunk(delta)).expect("a chunk");
                let (first, second) = split_reasoning(parsed);
                std::iter::once(first).chain(second)
            })
            .collect();
        let deltas: Vec<_> = chunks.iter().map(|c| &c.choices[0].delta).collect();

        for delta in &deltas {
            assert!(
                !(delta.reasoning_content.is_some() && delta.content.is_some()),
                "a chunk carries both: {delta:?}"
            );
        }
        let last_reasoning = deltas
            .iter()
            .rposition(|d| d.reasoning_content.is_some())
            .expect("a reasoning chunk");
        let first_content = deltas
            .iter()
            .position(|d| d.content.is_some())
            .expect("an answer chunk");
        assert!(
            last_reasoning < first_content,
            "reasoning follows the answer"
        );

        let streamed_reasoning: String = deltas
            .iter()
            .filter_map(|d| d.reasoning_content.as_deref())
            .collect();
        let streamed_content: String = deltas.iter().filter_map(|d| d.content.as_deref()).collect();

        let UpstreamResponse(response) =
            serde_json::from_str(&response(&message)).expect("a response");
        let message = &response.choices[0].message;
        let reasoning = message
            .reasoning_content
            .as_deref()
            .expect("the non-streamed reply carries reasoning");
        assert_ne!(reasoning, "");
        assert_eq!(streamed_reasoning, reasoning);
        assert_eq!(Some(streamed_content.as_str()), message.content.as_deref());
    }
}
