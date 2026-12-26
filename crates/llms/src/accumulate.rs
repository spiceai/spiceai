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

use async_openai::{
    error::OpenAIError,
    types::chat::{
        ChatChoice, ChatChoiceLogprobs, ChatChoiceStream, ChatCompletionMessageToolCall,
        ChatCompletionMessageToolCalls, ChatCompletionResponseMessage,
        ChatCompletionResponseStream, ChatCompletionStreamResponseDelta,
        CreateChatCompletionResponse, CreateChatCompletionStreamResponse, FunctionCall,
    },
};
use futures::TryStreamExt;

#[must_use]
#[expect(deprecated)]
pub fn empty_completion_response() -> CreateChatCompletionResponse {
    CreateChatCompletionResponse {
        id: String::new(),
        choices: vec![],
        created: 0,
        model: String::new(),
        service_tier: None,
        system_fingerprint: None,
        object: String::new(),
        usage: None,
    }
}

/// Accumulate a [`ChatCompletionResponseStream`] into a single [`CreateChatCompletionResponse`].
///
/// This enables comparing the output from [`super::Chat::chat_stream`] as if it was a [`super::Chat::chat_request`].
///
/// # Errors
///
/// Returns the first error the stream yields. A provider can refuse a request inside a stream
/// that has already started, so a stream error is the request's failure, not a chunk to skip.
pub async fn accumulate(
    stream: ChatCompletionResponseStream,
) -> Result<CreateChatCompletionResponse, OpenAIError> {
    stream
        .try_fold(empty_completion_response(), |mut acc, chunk| async move {
            fold_completion_stream(&mut acc, &chunk);
            Ok(acc)
        })
        .await
}

#[expect(deprecated)]
pub fn fold_completion_stream(
    acc: &mut CreateChatCompletionResponse,
    stream: &CreateChatCompletionStreamResponse,
) {
    // Update these fields on first iteration only.
    if acc.model.is_empty() {
        acc.id.clone_from(&stream.id);
        acc.created.clone_from(&stream.created);
        acc.model.clone_from(&stream.model);
        acc.service_tier.clone_from(&stream.service_tier);
        acc.system_fingerprint
            .clone_from(&stream.system_fingerprint);
        acc.object.clone_from(&stream.object);
    }
    // Usage will be non-null on last iteration.
    if let Some(usage) = &stream.usage {
        acc.usage = Some(usage.clone());
    }

    // A stream with several choices can send each in chunks of its own, so each chunk's choice
    // updates the choice with its index, in index order.
    for update in &stream.choices {
        let position = acc.choices.partition_point(|c| c.index < update.index);
        if acc
            .choices
            .get(position)
            .is_none_or(|c| c.index != update.index)
        {
            acc.choices.insert(position, empty_choice(update.index));
        }
        if let Some(choice) = acc.choices.get_mut(position) {
            update_chat_choice(choice, update);
        }
    }
}

#[expect(deprecated, reason = "`function_call` is a field of the message")]
fn empty_choice(index: u32) -> ChatChoice {
    ChatChoice {
        index,
        finish_reason: None,
        logprobs: None,
        message: ChatCompletionResponseMessage {
            reasoning_content: None,
            content: None,
            refusal: None,
            tool_calls: None,
            annotations: None,
            function_call: None,
            role: async_openai::types::chat::Role::Assistant,
            audio: None,
        },
    }
}

#[expect(
    deprecated,
    reason = "`function_call` is named so that every delta field is accounted for"
)]
fn update_chat_choice(acc: &mut ChatChoice, update: &ChatChoiceStream) {
    // Destructure the update, borrowing fields from `update`. Every delta field is named, so a
    // field the delta gains fails to compile here instead of being dropped from the accumulation.
    let ChatChoiceStream {
        index,
        finish_reason,
        logprobs,
        delta:
            ChatCompletionStreamResponseDelta {
                content,
                reasoning_content,
                refusal,
                tool_calls,
                role,
                function_call: _,
            },
    } = update;

    acc.index = *index;
    if finish_reason.is_some() {
        acc.finish_reason.clone_from(finish_reason);
    }
    // Each chunk carries the log probabilities of its own tokens.
    if let Some(update) = logprobs {
        let logprobs = acc.logprobs.get_or_insert(ChatChoiceLogprobs {
            content: None,
            refusal: None,
        });
        if let Some(tokens) = &update.content {
            logprobs
                .content
                .get_or_insert_with(Vec::new)
                .extend(tokens.iter().cloned());
        }
        if let Some(tokens) = &update.refusal {
            logprobs
                .refusal
                .get_or_insert_with(Vec::new)
                .extend(tokens.iter().cloned());
        }
    }
    if let Some(role) = role {
        acc.message.role.clone_from(role);
    }

    // Update `content`.
    match (&mut acc.message.content, content) {
        (Some(a), Some(b)) => *a += b,
        (None, Some(b)) => acc.message.content = Some(b.clone()),
        _ => (),
    }
    // Update `reasoning_content`, so that a folded stream carries the reasoning a non-streamed
    // response would.
    match (&mut acc.message.reasoning_content, reasoning_content) {
        (Some(a), Some(b)) => *a += b,
        (None, Some(b)) => acc.message.reasoning_content = Some(b.clone()),
        _ => (),
    }
    // Update `refusal`.
    match (&mut acc.message.refusal, refusal) {
        (Some(a), Some(b)) => *a += b,
        (None, Some(b)) => acc.message.refusal = Some(b.clone()),
        _ => (),
    }

    // Update tool calls if any.
    if let Some(tool_calls) = tool_calls {
        tool_calls.iter().enumerate().for_each(|(i, tool)| {
            if acc.message.tool_calls.is_none() {
                acc.message.tool_calls = Some(vec![]);
            }
            if let Some(acc_tools) = acc.message.tool_calls.as_mut() {
                if acc_tools.get(i).is_none() {
                    acc_tools.insert(
                        i,
                        ChatCompletionMessageToolCalls::Function(ChatCompletionMessageToolCall {
                            id: String::new(),
                            function: FunctionCall {
                                name: String::new(),
                                arguments: String::new(),
                            },
                        }),
                    );
                }

                // Access the inner tool call through the enum variant
                if let ChatCompletionMessageToolCalls::Function(ref mut inner_tool) = acc_tools[i] {
                    if let Some(id) = &tool.id {
                        inner_tool.id.clone_from(id);
                    }

                    if let Some(fun) = &tool.function {
                        if let Some(args) = &fun.arguments {
                            inner_tool.function.arguments += args;
                        }
                        if let Some(name) = &fun.name {
                            inner_tool.function.name += name;
                        }
                    }
                }
            }
        });
    }
}

#[cfg(test)]
pub mod tests {

    use serde_json::json;

    use super::*;

    /// A folded stream carries the reasoning its chunks streamed, as a non-streamed reply would.
    #[tokio::test]
    async fn a_folded_stream_keeps_its_reasoning_apart_from_its_answer() {
        let parts = [
            json!({"index":0,"delta":{"role":"assistant","reasoning_content":"17 + 25"}}),
            json!({"index":0,"delta":{"reasoning_content":" is 42."}}),
            json!({"index":0,"delta":{"content":"42"}}),
            json!({"index":0,"delta":{},"finish_reason":"stop"}),
        ];
        let stream: ChatCompletionResponseStream =
            Box::pin(futures::stream::iter(parts.into_iter().map(|choice| {
                serde_json::from_value::<CreateChatCompletionStreamResponse>(json!({
                    "id": "chatcmpl-1", "created": 1, "model": "m",
                    "object": "chat.completion.chunk", "choices": [choice],
                }))
                .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))
            })));
        let message = &accumulate(stream).await.expect("a valid stream").choices[0].message;
        assert_eq!(message.reasoning_content.as_deref(), Some("17 + 25 is 42."));
        assert_eq!(message.content.as_deref(), Some("42"));
    }

    /// A stream with several choices sends each in its own chunks, told apart by `index`, and
    /// the log probability of each token in the chunk that carries the token. The folded
    /// response keeps each choice apart and every token's log probability, as a response that
    /// is not streamed does.
    #[tokio::test]
    async fn a_folded_stream_keeps_each_choice_and_every_logprob() {
        let logprob = |token: &str| json!({"token": token, "logprob": -0.5, "bytes": null, "top_logprobs": []});
        let parts = [
            json!({"index":0,"delta":{"role":"assistant","content":"Hel"},"logprobs":{"content":[logprob("Hel")]}}),
            json!({"index":1,"delta":{"role":"assistant","content":"Bon"},"logprobs":{"content":[logprob("Bon")]}}),
            json!({"index":0,"delta":{"content":"lo"},"logprobs":{"content":[logprob("lo")]}}),
            json!({"index":1,"delta":{"content":"jour"},"logprobs":{"content":[logprob("jour")]}}),
            json!({"index":0,"delta":{},"finish_reason":"stop"}),
            json!({"index":1,"delta":{},"finish_reason":"stop"}),
        ];
        let stream: ChatCompletionResponseStream =
            Box::pin(futures::stream::iter(parts.into_iter().map(|choice| {
                serde_json::from_value::<CreateChatCompletionStreamResponse>(json!({
                    "id": "chatcmpl-1", "created": 1, "model": "m",
                    "object": "chat.completion.chunk", "choices": [choice],
                }))
                .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))
            })));
        let response = accumulate(stream).await.expect("a valid stream");
        let texts: Vec<(u32, Option<&str>)> = response
            .choices
            .iter()
            .map(|choice| (choice.index, choice.message.content.as_deref()))
            .collect();
        assert_eq!(texts, [(0, Some("Hello")), (1, Some("Bonjour"))]);
        let tokens: Vec<Vec<&str>> = response
            .choices
            .iter()
            .map(|choice| {
                choice
                    .logprobs
                    .iter()
                    .flat_map(|logprobs| logprobs.content.iter().flatten())
                    .map(|token| token.token.as_str())
                    .collect()
            })
            .collect();
        assert_eq!(tokens, [vec!["Hel", "lo"], vec!["Bon", "jour"]]);
    }

    /// A chunk without reasoning carries no `reasoning_content` at all, never a `null` a client
    /// would have to filter (the `async-openai` fork skips it when `None`).
    #[test]
    fn a_chunk_without_reasoning_serializes_no_reasoning_field() {
        let chunk: CreateChatCompletionStreamResponse = serde_json::from_value(json!({
            "id": "chatcmpl-1", "created": 1, "model": "m", "object": "chat.completion.chunk",
            "choices": [{"index":0,"delta":{"content":"42"}}],
        }))
        .expect("a chunk");
        let wire = serde_json::to_value(&chunk).expect("serializes");
        assert_eq!(
            wire["choices"][0]["delta"].get("reasoning_content"),
            None,
            "{wire}"
        );
        assert_eq!(wire["choices"][0]["delta"]["content"], json!("42"));
    }

    #[expect(clippy::missing_panics_doc)]
    #[tokio::test]
    pub async fn test_accumulate() {
        let parts = vec![
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_AGU5KhGhzAsH14iFbZcvHNzx\",\"type\":\"function\",\"function\":{\"name\":\"get_current_weather\",\"arguments\":\"\"}}],\"role\":\"assistant\",\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"{\\\"\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"location\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"\\\":\\\"\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"Boston\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\",\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\" MA\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"\\\",\\\"\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"unit\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"\\\":\\\"\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"c\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"elsius\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":null,\"type\":null,\"function\":{\"name\":null,\"arguments\":\"\\\"}\"}}],\"refusal\":null},\"finish_reason\":null,\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
            "{\"id\":\"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd\",\"choices\":[{\"index\":0,\"delta\":{\"content\":null,\"refusal\":null},\"finish_reason\":\"stop\",\"logprobs\":null}],\"created\":1736724650,\"model\":\"not_needed\",\"service_tier\":\"default\",\"system_fingerprint\":\"fp_72ed7ab54c\",\"object\":\"chat.completion.chunk\"}",
        ];

        let stream: ChatCompletionResponseStream =
            Box::pin(futures::stream::iter(parts.into_iter().map(|s| {
                serde_json::from_str::<CreateChatCompletionStreamResponse>(s)
                    .map_err(|e| OpenAIError::JSONDeserialize(e, s.to_string()))
            })));

        let resp = accumulate(stream)
            .await
            .expect("every chunk of the stream is valid");
        assert_eq!(
            serde_json::to_value(&resp)
                .expect("Output of `accumulate` should be serializable to serde_json::Value"),
            json!({
                "id":"chatcmpl-Ap1hqCfgxosk7rTVtDHee6aFff0wd",
                "choices":[
                    {
                        "index":0,
                        "message":{
                            "tool_calls":[
                                {
                                    "id":"call_AGU5KhGhzAsH14iFbZcvHNzx",
                                    "type":"function",
                                    "function":{
                                        "name":"get_current_weather",
                                        "arguments":"{\"location\":\"Boston, MA\",\"unit\":\"celsius\"}"
                                    }
                                }
                            ],
                            "role":"assistant",
                        },
                        "finish_reason":"stop",
                    }
                ],
                "created":1_736_724_650,
                "model":"not_needed",
                "service_tier":"default",
                "system_fingerprint":"fp_72ed7ab54c",
                "object":"chat.completion.chunk",
                "usage": null,
            })
        );
    }
}
