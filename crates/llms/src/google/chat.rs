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
#![allow(deprecated)] // `function_call` argument is deprecated but no builder pattern alternative is available.
#![allow(clippy::missing_errors_doc)]

use crate::chat::{Chat, nsql::SqlGeneration};
use crate::google::{openai_api_error, to_completion_usage};
use async_openai::error::OpenAIError;
use async_openai::types::chat::{
    ChatChoiceStream, ChatCompletionMessageToolCall, ChatCompletionRequestAssistantMessageContent,
    ChatCompletionRequestAssistantMessageContentPart, ChatCompletionRequestMessage,
    ChatCompletionRequestSystemMessageContent, ChatCompletionRequestSystemMessageContentPart,
    ChatCompletionRequestToolMessage, ChatCompletionRequestToolMessageContent,
    ChatCompletionRequestToolMessageContentPart, ChatCompletionRequestUserMessageContent,
    ChatCompletionRequestUserMessageContentPart, ChatCompletionResponseMessage,
    ChatCompletionResponseStream, ChatCompletionStreamResponseDelta, CompletionUsage,
    CreateChatCompletionRequest, CreateChatCompletionResponse, CreateChatCompletionStreamResponse,
    FinishReason, FunctionCall, FunctionCallStream, FunctionType, ReasoningEffort, Role,
};
use async_trait::async_trait;
use futures::Stream;
use futures::StreamExt;
use google_genai::generate::{GenerateContentRequest, GenerateContentResponse};
use google_genai::types::{
    CachedContent, Content, FunctionDeclaration, FunctionResponse, GenerationConfig, Part,
    ThinkingConfig,
};
use std::collections::HashMap;
use std::pin::Pin;
use std::time::SystemTime;

use super::Google;

// This is a dummy thought signature that is used to skip thought signature validation.
// ref: https://ai.google.dev/gemini-api/docs/thought-signatures#faqs
const DUMMY_THOUGHT_SIGNATURE: &str = "skip_thought_signature_validator";

#[async_trait]
impl Chat for Google {
    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        let google_req = convert_to_google_request(req);

        let stream = self
            .client
            .stream_generate_content(&self.model, google_req)
            .await
            .map_err(|e| openai_api_error(e.to_string()))?;

        Ok(Box::pin(convert_google_stream_to_openai(stream)))
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let google_req = convert_to_google_request(req);

        let response = self
            .client
            .generate_content(&self.model, google_req)
            .await
            .map_err(|e| openai_api_error(e.to_string()))?;

        convert_google_response_to_openai(response, &self.model)
    }
}

fn convert_to_google_request(req: CreateChatCompletionRequest) -> GenerateContentRequest {
    let CreateChatCompletionRequest {
        messages,
        prompt_cache_key,
        reasoning_effort,
        tools,
        ..
    } = req;
    let mut contents = Vec::new();

    for message in messages {
        let content = match message {
            ChatCompletionRequestMessage::User(msg) => {
                let text = match msg.content {
                    ChatCompletionRequestUserMessageContent::Text(t) => t,
                    ChatCompletionRequestUserMessageContent::Array(parts) => parts
                        .into_iter()
                        .filter_map(|p| match p {
                            ChatCompletionRequestUserMessageContentPart::Text(t) => Some(t.text),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                };
                Content::user(text)
            }
            ChatCompletionRequestMessage::Tool(ChatCompletionRequestToolMessage {
                content,
                tool_call_id,
            }) => {
                let response = match content {
                    ChatCompletionRequestToolMessageContent::Text(t) => t,
                    ChatCompletionRequestToolMessageContent::Array(parts) => parts
                        .into_iter()
                        .map(|p| match p {
                            ChatCompletionRequestToolMessageContentPart::Text(t) => t.text,
                        })
                        .collect::<String>(),
                };
                let response =
                    match serde_json::from_str::<serde_json::Value>(&response).map_err(|e| {
                        HashMap::from([(
                            "error".to_string(),
                            serde_json::Value::String(e.to_string()),
                        )])
                    }) {
                        Ok(map) => HashMap::from([("result".to_string(), map)]),
                        Err(err_map) => err_map,
                    };
                Content {
                    role: Some("user".to_string()),
                    parts: vec![Part::FunctionResponse {
                        function_response: FunctionResponse {
                            id: None,           // tool call id is not used for google genai.
                            name: tool_call_id, // function name is stored in the tool call id.
                            response,
                        },
                        thought_signature: Some(DUMMY_THOUGHT_SIGNATURE.to_string()),
                    }],
                }
            }
            ChatCompletionRequestMessage::Assistant(msg) => {
                // TODO: match tool call.
                let text = match msg.content {
                    Some(ChatCompletionRequestAssistantMessageContent::Text(t)) => t,
                    Some(ChatCompletionRequestAssistantMessageContent::Array(parts)) => parts
                        .into_iter()
                        .filter_map(|p| match p {
                            ChatCompletionRequestAssistantMessageContentPart::Text(t) => {
                                Some(t.text)
                            }
                            ChatCompletionRequestAssistantMessageContentPart::Refusal(_) => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    None => String::new(),
                };
                if let Some(tools) = msg.tool_calls {
                    for tool_call_enum in tools {
                        let async_openai::types::chat::ChatCompletionMessageToolCalls::Function(
                            ChatCompletionMessageToolCall {
                                function: FunctionCall { name, arguments },
                                ..
                            },
                        ) = tool_call_enum
                        else {
                            continue;
                        };
                        contents.push(Content {
                            role: Some("assistant".to_string()),
                            parts: vec![Part::FunctionCall {
                                function_call: google_genai::types::FunctionCall {
                                    id: Some(name.clone()), // store function name in the id.
                                    name,
                                    args:
                                        serde_json::from_str::<HashMap<String, serde_json::Value>>(
                                            &arguments,
                                        )
                                        .unwrap_or_default(),
                                },
                                thought_signature: Some(DUMMY_THOUGHT_SIGNATURE.to_string()),
                            }],
                        });
                    }
                }
                Content::model(text)
            }
            ChatCompletionRequestMessage::System(msg) => {
                let text = match msg.content {
                    ChatCompletionRequestSystemMessageContent::Text(t) => t,
                    ChatCompletionRequestSystemMessageContent::Array(parts) => parts
                        .into_iter()
                        .map(|p| match p {
                            ChatCompletionRequestSystemMessageContentPart::Text(t) => t.text,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                };
                Content::user(text)
            }

            _ => continue,
        };
        contents.push(content);
    }

    let mut google_req = GenerateContentRequest::new(contents);

    // Gemini returns its thinking, as thought parts, only when the request includes thoughts. A
    // request that asks for reasoning through `reasoning_effort` includes them; an unset effort
    // and `none` do not, so models without thinking get the request they got before.
    if reasoning_effort.is_some_and(|effort| !matches!(effort, ReasoningEffort::None)) {
        google_req = google_req.with_generation_config(GenerationConfig {
            thinking_config: Some(ThinkingConfig {
                include_thoughts: Some(true),
                thinking_budget: None,
            }),
            ..GenerationConfig::default()
        });
    }

    // Convert tools if present
    if let Some(prompt_cache_key) = prompt_cache_key {
        google_req = google_req.with_cached_content(CachedContent {
            name: Some(prompt_cache_key),
        });
    }

    if let Some(openai_tools) = tools {
        let google_tools: Vec<google_genai::types::Tool> = openai_tools
            .into_iter()
            .filter_map(|tool| {
                let async_openai::types::chat::ChatCompletionTools::Function(func_tool) = tool
                else {
                    return None;
                };
                let func_decl = FunctionDeclaration {
                    name: func_tool.function.name,
                    description: func_tool.function.description.unwrap_or_default(),
                    parameters: func_tool.function.parameters.and_then(|params| {
                        serde_json::from_value::<google_genai::types::Schema>(params).ok()
                    }),
                };
                Some(google_genai::types::Tool {
                    function_declarations: Some(vec![func_decl]),
                })
            })
            .collect();

        if !google_tools.is_empty() {
            google_req = google_req.with_tools(google_tools);
        }
    }

    google_req
}

#[expect(clippy::cast_possible_truncation)]
fn convert_google_response_to_openai(
    response: GenerateContentResponse,
    model: &str,
) -> Result<CreateChatCompletionResponse, OpenAIError> {
    use async_openai::types::chat::ChatChoice;

    let choices = response
        .candidates
        .into_iter()
        .enumerate()
        .map(|(idx, candidate)| {
            let mut text_parts = Vec::new();
            let mut reasoning = String::new();
            let mut tool_calls = Vec::new();

            for part in candidate.content.parts {
                match part {
                    // Joined without a separator, as a client joins the streamed fragments.
                    Part::Text {
                        text,
                        thought: true,
                    } => reasoning.push_str(&text),
                    Part::Text {
                        text,
                        thought: false,
                    } => {
                        text_parts.push(text);
                    }
                    Part::FunctionCall { function_call, .. } => {
                        let args = serde_json::to_string(&function_call.args)
                            .unwrap_or_else(|_| "{}".to_string());

                        tool_calls.push(ChatCompletionMessageToolCall {
                            id: function_call.name.clone(),
                            function: FunctionCall {
                                name: function_call.name,
                                arguments: args,
                            },
                        });
                    }
                    _ => {}
                }
            }

            let content = if text_parts.is_empty() {
                None
            } else {
                Some(text_parts.join("\n"))
            };

            let tool_calls_opt = if tool_calls.is_empty() {
                None
            } else {
                Some(
                    tool_calls
                        .into_iter()
                        .map(async_openai::types::chat::ChatCompletionMessageToolCalls::Function)
                        .collect(),
                )
            };

            let finish_reason = candidate.finish_reason.map(|fr| match fr {
                google_genai::types::FinishReason::Stop => {
                    if tool_calls_opt.is_some() {
                        FinishReason::ToolCalls
                    } else {
                        FinishReason::Stop
                    }
                }
                google_genai::types::FinishReason::MaxTokens => FinishReason::Length,
                google_genai::types::FinishReason::Safety
                | google_genai::types::FinishReason::Recitation => FinishReason::ContentFilter,
                google_genai::types::FinishReason::Other
                | google_genai::types::FinishReason::FinishReasonUnspecified => FinishReason::Stop,
            });

            ChatChoice {
                index: idx as u32,
                message: ChatCompletionResponseMessage {
                    reasoning_content: (!reasoning.is_empty()).then_some(reasoning),
                    role: Role::Assistant,
                    content,
                    tool_calls: tool_calls_opt,
                    annotations: None,
                    function_call: None,
                    refusal: None,
                    audio: None,
                },
                finish_reason,
                logprobs: None,
            }
        })
        .collect();

    Ok(CreateChatCompletionResponse {
        id: response
            .response_id
            .unwrap_or_else(|| "unknown".to_string()),
        model: model.to_string(),
        usage: response.usage_metadata.as_ref().map(to_completion_usage),
        created: SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?
            .as_secs() as u32,
        choices,
        system_fingerprint: None,
        object: "chat.completion".to_string(),
        service_tier: None,
    })
}

#[expect(clippy::cast_possible_truncation)]
fn convert_google_stream_response_to_openai(
    response: GenerateContentResponse,
) -> Result<CreateChatCompletionStreamResponse, OpenAIError> {
    let choices = response
        .candidates
        .into_iter()
        .enumerate()
        .map(|(idx, candidate)| {
            use async_openai::types::chat::ChatCompletionMessageToolCallChunk;

            let mut text_parts = Vec::new();
            let mut reasoning = String::new();
            let mut tool_calls = Vec::new();

            for part in candidate.content.parts {
                match part {
                    Part::Text {
                        text,
                        thought: true,
                    } => reasoning.push_str(&text),
                    Part::Text {
                        text,
                        thought: false,
                    } => {
                        text_parts.push(text);
                    }
                    Part::FunctionCall { function_call, .. } => {
                        let args = serde_json::to_string(&function_call.args)
                            .unwrap_or_else(|_| "{}".to_string());

                        tool_calls.push(ChatCompletionMessageToolCallChunk {
                            index: tool_calls.len() as u32,
                            id: Some(function_call.name.clone()),
                            r#type: Some(FunctionType::Function),
                            function: Some(FunctionCallStream {
                                name: Some(function_call.name),
                                arguments: Some(args),
                            }),
                        });
                    }
                    _ => {}
                }
            }

            let content = if text_parts.is_empty() {
                None
            } else {
                Some(text_parts.join("\n"))
            };

            let tool_calls_opt = if tool_calls.is_empty() {
                None
            } else {
                Some(tool_calls)
            };

            let finish_reason = candidate.finish_reason.map(|fr| match fr {
                google_genai::types::FinishReason::Stop => {
                    if tool_calls_opt.is_some() {
                        FinishReason::ToolCalls
                    } else {
                        FinishReason::Stop
                    }
                }
                google_genai::types::FinishReason::MaxTokens => FinishReason::Length,
                google_genai::types::FinishReason::Safety
                | google_genai::types::FinishReason::Recitation => FinishReason::ContentFilter,
                google_genai::types::FinishReason::Other
                | google_genai::types::FinishReason::FinishReasonUnspecified => FinishReason::Stop,
            });

            ChatChoiceStream {
                index: idx as u32,
                delta: ChatCompletionStreamResponseDelta {
                    reasoning_content: (!reasoning.is_empty()).then_some(reasoning),
                    role: Some(Role::Assistant),
                    content,
                    tool_calls: tool_calls_opt,
                    function_call: None,
                    refusal: None,
                },
                finish_reason,
                logprobs: None,
            }
        })
        .collect();

    let usage = response.usage_metadata.map(|usage| CompletionUsage {
        prompt_tokens: usage.prompt_token_count,
        completion_tokens: usage.candidates_token_count.unwrap_or(0),
        total_tokens: usage.total_token_count,
        prompt_tokens_details: None,
        completion_tokens_details: None,
    });

    Ok(CreateChatCompletionStreamResponse {
        id: response
            .response_id
            .unwrap_or_else(|| "unknown".to_string()),
        model: response.model_version.unwrap_or_default(),
        usage,
        created: SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?
            .as_secs() as u32,
        choices,
        system_fingerprint: None,
        object: "chat.completion.chunk".to_string(),
        service_tier: None,
    })
}

fn convert_google_stream_to_openai(
    stream: Pin<Box<dyn Stream<Item = google_genai::Result<GenerateContentResponse>> + Send>>,
) -> impl Stream<Item = Result<CreateChatCompletionStreamResponse, OpenAIError>> {
    stream.flat_map(|pkt| {
        let chunk = pkt
            .map_err(|e| openai_api_error(e.to_string()))
            .and_then(|pkt| {
                convert_google_stream_response_to_openai(pkt)
                    .map_err(|e| openai_api_error(e.to_string()))
            });
        let (first, second) = match chunk {
            Ok(chunk) => {
                let (first, second) = split_reasoning(chunk);
                (Ok(first), second.map(Ok))
            }
            Err(e) => (Err(e), None),
        };
        futures::stream::iter(std::iter::once(first).chain(second))
    })
}

fn carries_both(choice: &ChatChoiceStream) -> bool {
    choice.delta.reasoning_content.is_some()
        && choice.delta.content.as_ref().is_some_and(|c| !c.is_empty())
}

/// Splits a chunk in which a choice carries thought and answer text together (the one in which
/// Gemini stops thinking can) into two chunks: that reasoning first, then the rest of the chunk.
/// A streamed chunk then carries reasoning or answer text, never both.
fn split_reasoning(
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
                role: choice.delta.role,
                content: None,
                tool_calls: None,
                function_call: None,
                refusal: None,
            },
            finish_reason: None,
            logprobs: None,
        })
        .collect();
    (reasoning, Some(chunk))
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_openai::types::chat::{
        ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
    };

    #[test]
    fn forwards_prompt_cache_key_as_cached_content() {
        let req = CreateChatCompletionRequest {
            messages: vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("What did the cached context say?")
                    .build()
                    .expect("user message should build")
                    .into(),
            ],
            prompt_cache_key: Some("cachedContents/schema-cache".to_string()),
            ..CreateChatCompletionRequest::default()
        };

        let google_req = convert_to_google_request(req);

        assert_eq!(
            google_req
                .cached_content
                .expect("cached content should be set")
                .name
                .as_deref(),
            Some("cachedContents/schema-cache")
        );
    }

    fn request_with_effort(reasoning_effort: Option<ReasoningEffort>) -> GenerateContentRequest {
        convert_to_google_request(CreateChatCompletionRequest {
            messages: vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("What is 17 + 25?")
                    .build()
                    .expect("user message should build")
                    .into(),
            ],
            reasoning_effort,
            ..CreateChatCompletionRequest::default()
        })
    }

    #[test]
    fn a_request_for_reasoning_includes_thoughts() {
        for effort in [
            ReasoningEffort::Minimal,
            ReasoningEffort::Low,
            ReasoningEffort::Medium,
            ReasoningEffort::High,
            ReasoningEffort::Xhigh,
        ] {
            let include_thoughts = request_with_effort(Some(effort.clone()))
                .generation_config
                .and_then(|config| config.thinking_config)
                .and_then(|thinking| thinking.include_thoughts);
            assert_eq!(include_thoughts, Some(true), "{effort:?}");
        }
    }

    #[test]
    fn a_request_without_reasoning_sends_no_thinking_config() {
        for effort in [None, Some(ReasoningEffort::None)] {
            assert!(
                request_with_effort(effort.clone())
                    .generation_config
                    .is_none(),
                "{effort:?}"
            );
        }
    }

    fn stream_chunk(parts: &serde_json::Value) -> GenerateContentResponse {
        serde_json::from_value(serde_json::json!({
            "candidates": [{"content": {"role": "model", "parts": parts}}],
            "modelVersion": "gemini-2.5-flash",
            "responseId": "resp-1"
        }))
        .expect("a stream chunk")
    }

    /// The streamed and non-streamed forms of one synthetic reply carry the same reasoning and
    /// answer. One streamed chunk carries a thought and answer text together.
    #[tokio::test]
    async fn streamed_and_non_streamed_replies_carry_the_same_reasoning() {
        use serde_json::json;

        let chunks: Vec<google_genai::Result<GenerateContentResponse>> = vec![
            Ok(stream_chunk(
                &json!([{"text": "The user asks", "thought": true}]),
            )),
            Ok(stream_chunk(&json!([
                {"text": " for 17 + 25. That is 42.", "thought": true},
                {"text": "17 + 25"}
            ]))),
            Ok(stream_chunk(&json!([{"text": " = 42"}]))),
        ];
        let response: GenerateContentResponse = serde_json::from_value(json!({
            "candidates": [{
                "content": {"role": "model", "parts": [
                    {"text": "The user asks for 17 + 25. That is 42.", "thought": true},
                    {"text": "17 + 25 = 42"}
                ]},
                "finishReason": "STOP"
            }],
            "responseId": "resp-1"
        }))
        .expect("a response");

        let streamed: Vec<CreateChatCompletionStreamResponse> =
            convert_google_stream_to_openai(Box::pin(futures::stream::iter(chunks)))
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<_, _>>()
                .expect("the stream converts");
        let deltas: Vec<_> = streamed
            .iter()
            .flat_map(|chunk| &chunk.choices)
            .map(|choice| &choice.delta)
            .collect();
        assert_eq!(deltas.len(), 4, "the combined chunk is split in two");
        for delta in &deltas {
            assert!(
                delta.reasoning_content.is_none() || delta.content.is_none(),
                "a chunk carries both: {delta:?}"
            );
        }
        let last_reasoning = deltas
            .iter()
            .rposition(|d| d.reasoning_content.is_some())
            .expect("a reasoning chunk");
        let first_answer = deltas
            .iter()
            .position(|d| d.content.is_some())
            .expect("an answer chunk");
        assert!(
            last_reasoning < first_answer,
            "reasoning follows the answer"
        );
        let streamed_reasoning: String = deltas
            .iter()
            .filter_map(|d| d.reasoning_content.as_deref())
            .collect();
        let streamed_content: String = deltas.iter().filter_map(|d| d.content.as_deref()).collect();

        let response = convert_google_response_to_openai(response, "gemini-2.5-flash")
            .expect("the response converts");
        let message = &response.choices[0].message;
        let reasoning = message
            .reasoning_content
            .as_deref()
            .expect("the non-streamed reply carries reasoning");
        assert!(!reasoning.is_empty());
        assert_eq!(streamed_reasoning, reasoning);
        assert_eq!(Some(streamed_content.as_str()), message.content.as_deref());
    }

    #[test]
    fn a_reply_without_thoughts_has_no_reasoning_content() {
        let response: GenerateContentResponse = serde_json::from_value(serde_json::json!({
            "candidates": [{"content": {"role": "model", "parts": [{"text": "42"}]}}]
        }))
        .expect("a response");
        let response = convert_google_response_to_openai(response, "gemini-2.5-flash")
            .expect("the response converts");
        assert_eq!(response.choices[0].message.reasoning_content, None);
        assert_eq!(response.choices[0].message.content.as_deref(), Some("42"));
    }
}
