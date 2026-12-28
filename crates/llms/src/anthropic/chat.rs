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
use std::pin::Pin;
use std::time::SystemTime;

use crate::anthropic::types::{EffortLevel, OutputConfig, OutputFormat};
use crate::anthropic::types_stream::MessageCreateStreamResponse;
use crate::chat::nsql::SqlGeneration;
use crate::chat::nsql::structured_output::StructuredOutputSqlGeneration;
use crate::chat::{Chat, TokenLimits};
use async_openai::error::{ApiError, OpenAIError};
use async_openai::traits::RequestOptionsBuilder;
use async_openai::types::chat::{
    ChatChoice, ChatCompletionMessageToolCall, ChatCompletionMessageToolCalls,
    ChatCompletionNamedToolChoice, ChatCompletionRequestAssistantMessage,
    ChatCompletionRequestAssistantMessageContent, ChatCompletionRequestAssistantMessageContentPart,
    ChatCompletionRequestDeveloperMessage, ChatCompletionRequestDeveloperMessageContent,
    ChatCompletionRequestDeveloperMessageContentPart, ChatCompletionRequestMessage,
    ChatCompletionRequestMessageContentPartText, ChatCompletionRequestSystemMessage,
    ChatCompletionRequestSystemMessageContent, ChatCompletionRequestSystemMessageContentPart,
    ChatCompletionRequestToolMessage, ChatCompletionRequestToolMessageContent,
    ChatCompletionRequestToolMessageContentPart, ChatCompletionRequestUserMessage,
    ChatCompletionRequestUserMessageContent, ChatCompletionRequestUserMessageContentPart,
    ChatCompletionResponseMessage, ChatCompletionResponseStream, ChatCompletionToolChoiceOption,
    CreateChatCompletionRequest, CreateChatCompletionResponse, FinishReason, FunctionCall,
    FunctionName, ReasoningEffort, ResponseFormat, ResponseFormatJsonSchema, Role,
    StopConfiguration, ToolChoiceOptions,
};
use futures::{Stream, StreamExt};
use serde_json::json;

use super::types::{
    AnthropicModelVariant, CacheControlEphemeral, ContentBlock, ContentParam, MessageCreateParams,
    MessageCreateResponse, MessageParam, MessageRole, MetadataParam, ResponseContentBlock,
    ResponseTextBlock, StopReason, TextBlockParam, ThinkingBlock, ToolChoiceParam,
    ToolResultBlockParam, ToolUseBlockParam, default_max_tokens, tool_from_completion_tools,
};
use super::types_stream::{StreamErrorContext, transform_stream};
use super::{
    Anthropic, explain_model_not_found, explain_rejected_sampling_control,
    forwarded_sampling_controls,
};
use async_trait::async_trait;

#[async_trait]
impl Chat for Anthropic {
    /// The `max_input_tokens` and `max_tokens` Anthropic's Models API reports for the model.
    async fn token_limits(&self) -> TokenLimits {
        crate::model_info::retrieved_token_limits(self.client.config(), &self.model).await
    }

    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        Some(&StructuredOutputSqlGeneration {})
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        let mut anth_req = MessageCreateParams::try_from((self.model.clone(), req))?;
        anth_req.stream = Some(true);
        let controls = forwarded_sampling_controls(&anth_req);

        let opened = self
            .client
            .chat()
            .path("/messages")?
            .create_stream_byot(anth_req)
            .await;

        // `create_stream_byot` fails to open the stream on a non-2xx status. That refusal is
        // delivered as the stream's only item instead, so it takes the same explanation and
        // error formatting as one Anthropic sends mid-stream.
        let stream: Pin<
            Box<dyn Stream<Item = Result<MessageCreateStreamResponse, OpenAIError>> + Send>,
        > = match opened {
            Ok(stream) => Box::pin(stream),
            Err(refusal @ OpenAIError::ApiError(_)) => {
                Box::pin(futures::stream::once(async move { Err(refusal) }))
            }
            Err(e) => return Err(e),
        };

        // The `not_found_error` explanation is mapped over the stream items, upstream of
        // `transform_stream`, which rewrites the error type its own way. A refused sampling
        // control is explained inside `transform_stream` instead, which is handed what that
        // takes: see `StreamErrorContext`.
        let model = self.model.clone();
        let model_from_default = self.model_from_default;
        let endpoint_from_default = self.endpoint_from_default;
        let context = StreamErrorContext {
            model: self.model.clone(),
            model_from_default,
            controls,
        };

        Ok(transform_stream(
            Box::pin(stream.map(move |item| {
                item.map_err(|e| {
                    explain_model_not_found(&model, model_from_default, endpoint_from_default, e)
                })
            })),
            context,
        ))
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let anth_req = MessageCreateParams::try_from((self.model.clone(), req))?;
        let controls = forwarded_sampling_controls(&anth_req);

        let inner_resp: MessageCreateResponse = self
            .client
            .chat()
            .path("/messages")
            .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?
            .create_byot(anth_req)
            .await
            .map_err(|e| {
                let e = explain_model_not_found(
                    &self.model,
                    self.model_from_default,
                    self.endpoint_from_default,
                    e,
                );
                match explain_rejected_sampling_control(
                    &self.model,
                    self.model_from_default,
                    &controls,
                    e,
                ) {
                    Ok(explained) | Err(explained) => explained,
                }
            })?;

        CreateChatCompletionResponse::try_from(inner_resp)
    }
}

impl TryFrom<MessageCreateResponse> for CreateChatCompletionResponse {
    type Error = OpenAIError;

    #[expect(clippy::cast_possible_truncation)]
    fn try_from(value: MessageCreateResponse) -> Result<Self, Self::Error> {
        Ok(CreateChatCompletionResponse {
            id: value.id,
            model: value.model.clone(),
            usage: Some(value.usage.into()),
            created: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?
                .as_secs() as u32,
            service_tier: None,
            system_fingerprint: None,
            object: "chat.completion".to_string(),
            choices: vec![ChatChoice {
                index: 0,
                logprobs: None,
                finish_reason: match value.stop_reason {
                    Some(
                        StopReason::StopSequence | StopReason::EndTurn | StopReason::PauseTurn,
                    ) => Some(FinishReason::Stop),
                    Some(StopReason::MaxTokens | StopReason::ModelContextWindowExceeded) => {
                        Some(FinishReason::Length)
                    }
                    Some(StopReason::ToolUse) => Some(FinishReason::ToolCalls),
                    Some(StopReason::Refusal) => Some(FinishReason::ContentFilter),
                    None => None,
                },
                message: create_completion_message(&value.content, &value.role).map_err(|e| {
                    OpenAIError::ApiError(ApiError {
                        message: e.to_string(),
                        r#type: Some("AnthropicConversionError".to_string()),
                        param: None,
                        code: None,
                    })
                })?,
            }],
        })
    }
}

fn create_completion_message(
    blocks: &[ResponseContentBlock],
    role: &MessageRole,
) -> Result<ChatCompletionResponseMessage, Box<dyn std::error::Error + Send + Sync>> {
    let mut content = String::new();
    let mut reasoning = String::new();

    // Convert tool calls, add message text to `content` and thinking to `reasoning`
    let tool_calls: Vec<ChatCompletionMessageToolCalls> = blocks
        .iter()
        .filter_map(|b| match b {
            ResponseContentBlock::ToolUse(t) => {
                let arguments = match serde_json::to_string(&t.input) {
                    Ok(a) => a,
                    Err(e) => {
                        return Some(Err(format!(
                            "Failed to serialize tool use argument {}. Error: {e}",
                            t.input
                        )
                        .into()));
                    }
                };
                Some(Ok(ChatCompletionMessageToolCalls::Function(
                    ChatCompletionMessageToolCall {
                        id: t.id.clone(),
                        function: FunctionCall {
                            name: t.name.clone(),
                            arguments,
                        },
                    },
                )))
            }
            ResponseContentBlock::Text(ResponseTextBlock { text, .. }) => {
                content.push_str(text);
                None
            }
            // Joined without a separator, as a client joins the streamed `thinking_delta`s. The
            // signature has no `OpenAI` counterpart and is dropped.
            ResponseContentBlock::Thinking(ThinkingBlock { thinking, .. }) => {
                reasoning.push_str(thinking);
                None
            }
            // Redacted thinking is encrypted and has no text to show.
            ResponseContentBlock::RedactedThinking(_) | ResponseContentBlock::ServerToolUse(_) => {
                None
            }
        })
        .collect::<Result<Vec<_>, Box<dyn std::error::Error + Send + Sync>>>()?;

    Ok(ChatCompletionResponseMessage {
        reasoning_content: (!reasoning.is_empty()).then_some(reasoning),
        tool_calls: Some(tool_calls),
        refusal: None,
        annotations: None,
        function_call: None,
        audio: None,
        role: match role {
            MessageRole::User => Role::User,
            MessageRole::Assistant => Role::Assistant,
        },
        content: Some(content),
    })
}

impl TryFrom<ChatCompletionRequestMessage> for MessageParam {
    type Error = OpenAIError;

    fn try_from(value: ChatCompletionRequestMessage) -> Result<Self, Self::Error> {
        match value {
            ChatCompletionRequestMessage::System(_) => Err(OpenAIError::InvalidArgument(
                "System message not supported".to_string(),
            )),
            ChatCompletionRequestMessage::Function(_) => Err(OpenAIError::InvalidArgument(
                "Function message not supported".to_string(),
            )),
            ChatCompletionRequestMessage::Developer(_) => Err(OpenAIError::InvalidArgument(
                "Developer message not supported".to_string(),
            )),
            ChatCompletionRequestMessage::Tool(ChatCompletionRequestToolMessage {
                content: ChatCompletionRequestToolMessageContent::Text(text),
                tool_call_id,
            }) => Ok(MessageParam::user(vec![ContentBlock::ToolResult(
                ToolResultBlockParam::new(tool_call_id, super::types::ContentParam::String(text)),
            )])),
            ChatCompletionRequestMessage::Tool(ChatCompletionRequestToolMessage {
                content: ChatCompletionRequestToolMessageContent::Array(parts),
                tool_call_id,
            }) => Ok(MessageParam::user(vec![ContentBlock::ToolResult(
                ToolResultBlockParam::new(
                    tool_call_id,
                    ContentParam::Blocks(
                        parts
                            .iter()
                            .map(|p| match p {
                                ChatCompletionRequestToolMessageContentPart::Text(
                                    ChatCompletionRequestMessageContentPartText { text },
                                ) => ContentBlock::Text(TextBlockParam::new(text.clone())),
                            })
                            .collect::<Vec<_>>(),
                    ),
                ),
            )])),
            ChatCompletionRequestMessage::User(ChatCompletionRequestUserMessage {
                content: ChatCompletionRequestUserMessageContent::Text(t),
                ..
            }) => Ok(MessageParam::user(vec![ContentBlock::Text(
                TextBlockParam::new(t),
            )])),
            ChatCompletionRequestMessage::User(ChatCompletionRequestUserMessage {
                content: ChatCompletionRequestUserMessageContent::Array(parts),
                ..
            }) => {
                let blocks: Vec<ContentBlock> = parts
                    .iter()
                    .map(|p| match p {
                        ChatCompletionRequestUserMessageContentPart::Text(
                            ChatCompletionRequestMessageContentPartText { text },
                        ) => Ok(ContentBlock::Text(TextBlockParam::new(text.clone()))),
                        ChatCompletionRequestUserMessageContentPart::ImageUrl(_) => Err(
                            OpenAIError::InvalidArgument("Image URL not supported".to_string()),
                        ),
                        ChatCompletionRequestUserMessageContentPart::InputAudio(_) => Err(
                            OpenAIError::InvalidArgument("Input Audio not supported".to_string()),
                        ),
                        ChatCompletionRequestUserMessageContentPart::File(_) => Err(
                            OpenAIError::InvalidArgument("File content not supported".to_string()),
                        ),
                    })
                    .collect::<Result<Vec<_>, OpenAIError>>()?;

                Ok(MessageParam::user(blocks))
            }
            ChatCompletionRequestMessage::Assistant(msg) => {
                assistant_messages_to_content_blocks(msg)
            }
        }
    }
}

fn non_empty_text_block(text: String) -> Option<ContentBlock> {
    (!text.is_empty()).then(|| ContentBlock::Text(TextBlockParam::new(text)))
}

fn assistant_messages_to_content_blocks(
    msg: ChatCompletionRequestAssistantMessage,
) -> Result<MessageParam, OpenAIError> {
    let ChatCompletionRequestAssistantMessage {
        content,
        tool_calls,
        ..
    } = msg;

    // Anthropic rejects empty text blocks. OpenAI clients send `content: ""` alongside `tool_calls`.
    let mut content_blocks: Vec<ContentBlock> = match content {
        Some(ChatCompletionRequestAssistantMessageContent::Text(text)) => {
            non_empty_text_block(text).into_iter().collect()
        }
        Some(ChatCompletionRequestAssistantMessageContent::Array(parts)) => parts
            .iter()
            .filter_map(|p| match p {
                ChatCompletionRequestAssistantMessageContentPart::Text(
                    ChatCompletionRequestMessageContentPartText { text },
                ) => non_empty_text_block(text.clone()).map(Ok),
                ChatCompletionRequestAssistantMessageContentPart::Refusal(_) => Some(Err(
                    OpenAIError::InvalidArgument("Refusal not supported".to_string()),
                )),
            })
            .collect::<Result<Vec<_>, OpenAIError>>()?,
        None => vec![],
    };

    let tool_blocks = match tool_calls {
        Some(calls) => calls
            .iter()
            .filter_map(|tool_call_enum| {
                // Extract the function call from the enum wrapper
                match tool_call_enum {
                    ChatCompletionMessageToolCalls::Function(call) => {
                        let input = if call.function.arguments.is_empty() {
                            Ok(json!(
                                {
                                    "$schema": "http://json-schema.org/draft-07/schema#",
                                    "properties": {},
                                    "required": [],
                                    "title": "",
                                    "type": "object"
                                }
                            ))
                        } else {
                            serde_json::from_str(&call.function.arguments)
                        };
                        Some(
                            input
                                .map(|i| {
                                    ContentBlock::ToolUse(ToolUseBlockParam::new(
                                        call.id.clone(),
                                        i,
                                        call.function.name.clone(),
                                    ))
                                })
                                .map_err(|e| {
                                    OpenAIError::ApiError(ApiError {
                                        message: e.to_string(),
                                        r#type: Some("AnthropicConversionError".to_string()),
                                        param: None,
                                        code: None,
                                    })
                                }),
                        )
                    }
                    ChatCompletionMessageToolCalls::Custom(_) => {
                        // Custom tool calls are not supported for Anthropic
                        None
                    }
                }
            })
            .collect::<Result<_, OpenAIError>>()?,
        None => vec![],
    };

    content_blocks.extend(tool_blocks);
    Ok(MessageParam::assistant(content_blocks))
}

/// Refuses a request that asks for per-token log probabilities.
///
/// Anthropic's Messages API has no `logprobs` equivalent: it returns no per-token probabilities,
/// and this adapter's response conversion consequently leaves `ChatChoice::logprobs` empty. A
/// request for them therefore cannot be served, and answering it with a completion that silently
/// omits them hides that from the caller, so the parameters are named and refused instead.
fn refuse_unsupported_logprobs(
    model: &AnthropicModelVariant,
    value: &CreateChatCompletionRequest,
) -> Result<(), OpenAIError> {
    // `logprobs: Some(false)` asks for nothing and is satisfiable, so only a positive request is
    // refused. `top_logprobs` is refused on its own: OpenAI documents it as requiring
    // `logprobs: true`, but a caller setting only `top_logprobs` is still asking for log
    // probabilities, so leaving that spelling accepted would serve the same request silently.
    //
    // `param` reports the more specific field, while `remedy` names every field that has to go:
    // dropping just `top_logprobs` from a request that also set `logprobs: true` would otherwise
    // earn a second refusal.
    let (param, remedy) = match (value.top_logprobs.is_some(), value.logprobs == Some(true)) {
        (true, true) => ("top_logprobs", "`logprobs` and `top_logprobs`"),
        (true, false) => ("top_logprobs", "`top_logprobs`"),
        (false, true) => ("logprobs", "`logprobs`"),
        (false, false) => return Ok(()),
    };

    Err(OpenAIError::ApiError(ApiError {
        // Either field can arrive from the request or from the model's configured defaults, so
        // the remedy names both origins.
        message: format!(
            "Failed to run model '{model}' (anthropic): the `{param}` parameter is not supported. \
             Anthropic's Messages API returns no per-token log probabilities. \
             Remove {remedy} from the request and from the model's parameters, \
             or use a model provider that reports them. \
             See: https://spiceai.org/docs/components/models/anthropic"
        ),
        // The caller sent something this provider cannot serve, so it is their request that is
        // invalid: `ApiErrorKind::of` reads it as an invalid request, which the HTTP layer
        // reports as a 400 rather than as a server fault.
        r#type: Some("invalid_request_error".to_string()),
        param: Some(param.to_string()),
        code: Some("invalid_request_error".to_string()),
    }))
}

impl TryFrom<(AnthropicModelVariant, CreateChatCompletionRequest)> for MessageCreateParams {
    type Error = OpenAIError;
    fn try_from(
        pair: (AnthropicModelVariant, CreateChatCompletionRequest),
    ) -> Result<Self, Self::Error> {
        let (model, value) = pair;
        refuse_unsupported_logprobs(&model, &value)?;
        let cache_control = value
            .prompt_cache_key
            .as_ref()
            .map(|_| CacheControlEphemeral::ephemeral());

        let messages = value
            .messages
            .iter()
            .filter(|m| {
                !matches!(
                    m,
                    ChatCompletionRequestMessage::System(_)
                        | ChatCompletionRequestMessage::Developer(_)
                )
            })
            .map(|m| MessageParam::try_from(m.clone()))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(MessageCreateParams {
            // No OpenAI request field corresponds to Anthropic's `top_k`, which restricts which
            // tokens may be sampled. `top_logprobs` asks how many alternatives to report and
            // leaves sampling untouched, so carrying one into the other would answer a request to
            // observe the distribution by narrowing it instead.
            top_k: None,
            top_p: value.top_p,
            temperature: value.temperature,
            max_tokens: requested_max_tokens(&value).unwrap_or(default_max_tokens(&model)),
            stream: value.stream,
            metadata: value
                .metadata
                .and_then(|m| {
                    // Metadata is a newtype around serde_json::Value - access it as a JSON object
                    serde_json::from_value::<serde_json::Map<String, serde_json::Value>>(
                        serde_json::to_value(&m).ok()?,
                    )
                    .ok()
                    .and_then(|obj| obj.get("user_id").cloned())
                })
                .map(|id| MetadataParam {
                    user_id: id.as_str().map(String::from),
                }),
            model,
            stop_sequences: value.stop.map(|s| match s {
                StopConfiguration::String(s) => vec![s],
                StopConfiguration::StringArray(a) => a,
            }),
            system: system_message_from_messages(&value.messages),
            cache_control,
            messages,

            tool_choice: tool_choice_param(
                value.tool_choice,
                value.parallel_tool_calls,
                value.tools.as_ref().is_some_and(|tools| !tools.is_empty()),
            ),
            tools: value
                .tools
                .map(|t| t.iter().filter_map(tool_from_completion_tools).collect()),
            thinking: None,
            service_tier: None,
            container: None,
            context_management: None,
            mcp_servers: None,
            output_config: match value.reasoning_effort {
                None | Some(ReasoningEffort::None) => None,
                Some(ReasoningEffort::Minimal | ReasoningEffort::Low) => {
                    Some(OutputConfig {
                        effort: Some(EffortLevel::Low),
                    })
                }
                Some(ReasoningEffort::Medium) => Some(OutputConfig {
                    effort: Some(EffortLevel::Medium),
                }),
                Some(ReasoningEffort::High | ReasoningEffort::Xhigh) => Some(OutputConfig {
                    effort: Some(EffortLevel::High),
                }),
            },
            output_format: value.response_format.and_then(|rf| match rf {
                ResponseFormat::JsonObject => {
                    tracing::warn!("Anthropic does not support arbitrary JSON object response format. Only `type: \"json_schema\"` or `type: \"text\"`.");
                    None
                }
                ResponseFormat::JsonSchema {
                    json_schema:
                        ResponseFormatJsonSchema {
                            schema: schema_v,
                            ..
                        },
                } => Some(OutputFormat {
                    format_type: "json_schema".to_string(),
                    schema: schema_v,
                }),
                ResponseFormat::Text => None,
            }),
        })
    }
}

/// The output limit a request asks for: `max_completion_tokens`, or the older `max_tokens` that
/// many clients still send.
#[expect(deprecated)]
fn requested_max_tokens(req: &CreateChatCompletionRequest) -> Option<u32> {
    req.max_completion_tokens.or(req.max_tokens)
}

/// The text of the system and developer messages, which Anthropic takes as `system`.
fn system_message_from_messages(messages: &[ChatCompletionRequestMessage]) -> Option<String> {
    let system_messages: Vec<_> = messages
        .iter()
        .filter_map(|m| match m {
            ChatCompletionRequestMessage::System(ChatCompletionRequestSystemMessage {
                content,
                ..
            }) => match content {
                ChatCompletionRequestSystemMessageContent::Text(text) => Some(text.clone()),
                ChatCompletionRequestSystemMessageContent::Array(a) => {
                    let elements: Vec<_> = a
                        .iter()
                        .map(|part| match part {
                            ChatCompletionRequestSystemMessageContentPart::Text(
                                ChatCompletionRequestMessageContentPartText { text },
                            ) => text,
                        })
                        .cloned()
                        .collect();
                    Some(elements.as_slice().join("\n"))
                }
            },
            ChatCompletionRequestMessage::Developer(ChatCompletionRequestDeveloperMessage {
                content,
                ..
            }) => match content {
                ChatCompletionRequestDeveloperMessageContent::Text(text) => Some(text.clone()),
                ChatCompletionRequestDeveloperMessageContent::Array(a) => Some(
                    a.iter()
                        .map(|part| match part {
                            ChatCompletionRequestDeveloperMessageContentPart::Text(
                                ChatCompletionRequestMessageContentPartText { text },
                            ) => text.as_str(),
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
            },
            _ => None,
        })
        .collect();

    if system_messages.len() > 1 {
        tracing::warn!(
            "More than one ({count}) system message found in messages. Concatenating into a single String.",
            count = system_messages.len()
        );
    }
    if system_messages.is_empty() {
        None
    } else {
        Some(system_messages.join("\n"))
    }
}

/// Anthropic's `tool_choice` for an `OpenAI` `tool_choice` and `parallel_tool_calls`.
///
/// `parallel_tool_calls` defaults to `true`, as on `OpenAI`.
///
/// `auto` with parallel tool calls is Anthropic's default, so it is sent as no `tool_choice`: an
/// unset choice and `auto` give the same request, and a tool loop that sets `auto` after its
/// first round keeps Anthropic's prompt cache, which does not hold across a change of
/// `tool_choice`. To ask for one tool call at a time without a `tool_choice`, a request that
/// offers tools gets `auto`. `none` is sent as `none`, since leaving it out would mean `auto`.
/// Without tools, neither is sent.
fn tool_choice_param(
    tool_choice: Option<ChatCompletionToolChoiceOption>,
    parallel_tool_calls: Option<bool>,
    offers_tools: bool,
) -> Option<ToolChoiceParam> {
    let disable_parallel_tool_use = !parallel_tool_calls.unwrap_or(true);
    match tool_choice {
        None | Some(ChatCompletionToolChoiceOption::Mode(ToolChoiceOptions::Auto)) => {
            (disable_parallel_tool_use && offers_tools).then(|| ToolChoiceParam::auto(true))
        }
        Some(ChatCompletionToolChoiceOption::Mode(ToolChoiceOptions::Required)) => {
            Some(ToolChoiceParam::any(disable_parallel_tool_use))
        }
        Some(ChatCompletionToolChoiceOption::Function(ChatCompletionNamedToolChoice {
            function: FunctionName { name },
            ..
        })) => Some(ToolChoiceParam::tool(name, disable_parallel_tool_use)),
        Some(ChatCompletionToolChoiceOption::Mode(ToolChoiceOptions::None)) => {
            offers_tools.then(ToolChoiceParam::none)
        }
        // AllowedTools and Custom are not supported.
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_openai::types::chat::{
        ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
    };

    #[test]
    fn assistant_tool_call_with_empty_content_has_no_text_block() {
        for content in [json!(""), json!([{ "type": "text", "text": "" }])] {
            let msg: ChatCompletionRequestMessage = serde_json::from_value(json!({
                "role": "assistant",
                "content": content,
                "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": { "name": "sql", "arguments": "{}" }
                }]
            }))
            .expect("assistant message should deserialize");

            let param = MessageParam::try_from(msg).expect("message should convert");
            let value = serde_json::to_value(&param).expect("message should serialize");
            let blocks = value["content"].as_array().expect("content is an array");
            assert_eq!(blocks.len(), 1, "content: {content}");
            assert_eq!(blocks[0]["type"], "tool_use");
        }
    }

    #[test]
    fn prompt_cache_key_enables_automatic_cache_control() {
        let req = CreateChatCompletionRequest {
            messages: vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("Use the cached context.")
                    .build()
                    .expect("user message should build")
                    .into(),
            ],
            prompt_cache_key: Some("schema-context".to_string()),
            ..CreateChatCompletionRequest::default()
        };

        let params = MessageCreateParams::try_from(("claude-sonnet-4-6".to_string(), req))
            .expect("anthropic request should convert");

        assert_eq!(
            params.cache_control,
            Some(CacheControlEphemeral::ephemeral())
        );
    }

    fn request_with(
        mutate: impl FnOnce(&mut CreateChatCompletionRequest),
    ) -> CreateChatCompletionRequest {
        let mut req = CreateChatCompletionRequest {
            messages: vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("Rank the alternatives.")
                    .build()
                    .expect("user message should build")
                    .into(),
            ],
            ..CreateChatCompletionRequest::default()
        };
        mutate(&mut req);
        req
    }

    fn convert(req: CreateChatCompletionRequest) -> Result<MessageCreateParams, OpenAIError> {
        MessageCreateParams::try_from(("claude-sonnet-4-6".to_string(), req))
    }

    /// Clients that predate `max_completion_tokens` send the limit as `max_tokens`.
    #[test]
    #[expect(deprecated)]
    fn the_output_limit_is_read_from_either_openai_field() {
        let older = convert(request_with(|req| req.max_tokens = Some(100)))
            .expect("anthropic request should convert");
        assert_eq!(older.max_tokens, 100);

        let both = convert(request_with(|req| {
            req.max_tokens = Some(100);
            req.max_completion_tokens = Some(200);
        }))
        .expect("anthropic request should convert");
        assert_eq!(both.max_tokens, 200);
    }

    /// A developer message is the newer name for a system message.
    #[test]
    fn a_developer_message_is_sent_as_system_text() {
        let params = convert(request_with(|req| {
            req.messages.insert(
                0,
                ChatCompletionRequestMessage::Developer(ChatCompletionRequestDeveloperMessage {
                    content: ChatCompletionRequestDeveloperMessageContent::Text(
                        "Answer in French.".to_string(),
                    ),
                    name: None,
                }),
            );
        }))
        .expect("a developer message should convert");

        assert_eq!(params.system.as_deref(), Some("Answer in French."));
        assert_eq!(
            params.messages.len(),
            1,
            "only the user message is a message"
        );
    }

    /// Returns the refusal's own fields.
    ///
    /// Asserting on `OpenAIError`'s `Display` instead would be vacuous: it appends
    /// `(param: ...)` and `(code: ...)` to the message, so a check that the rendered string
    /// mentions a parameter passes even when the human-readable message never names it.
    fn refusal(err: &OpenAIError) -> &ApiError {
        match err {
            OpenAIError::ApiError(api) => api,
            other => panic!("expected an ApiError, got {other:?}"),
        }
    }

    #[test]
    fn a_request_for_log_probabilities_is_refused_rather_than_narrowing_sampling() {
        for (param, remedy, req) in [
            (
                "top_logprobs",
                "`top_logprobs`",
                request_with(|r| r.top_logprobs = Some(5)),
            ),
            (
                "logprobs",
                "`logprobs`",
                request_with(|r| r.logprobs = Some(true)),
            ),
            (
                // OpenAI's documented pairing: both set together. The more specific field is
                // reported, but both have to be named as the remedy — removing only the reported
                // one would earn a second refusal.
                "top_logprobs",
                "`logprobs` and `top_logprobs`",
                request_with(|r| {
                    r.logprobs = Some(true);
                    r.top_logprobs = Some(3);
                }),
            ),
            (
                // Zero alternatives is still a request for log probabilities, and it is the value
                // an `Option`-vs-truthiness check is most likely to let through.
                "top_logprobs",
                "`top_logprobs`",
                request_with(|r| r.top_logprobs = Some(0)),
            ),
        ] {
            let err = convert(req).expect_err("a request for log probabilities should be refused");
            let refusal = refusal(&err);

            assert_eq!(refusal.param.as_deref(), Some(param));
            // This is a client error, so both fields `ApiErrorKind::of` reads name an invalid
            // request, which the HTTP layer reports as a 400.
            assert_eq!(refusal.code.as_deref(), Some("invalid_request_error"));
            assert_eq!(refusal.r#type.as_deref(), Some("invalid_request_error"));

            // Asserted against the message itself rather than the rendered error, so the
            // `Display`-appended fields cannot satisfy these on their own.
            for expected in [
                "claude-sonnet-4-6",
                "(anthropic)",
                remedy,
                "https://spiceai.org/docs/components/models/anthropic",
            ] {
                assert!(
                    refusal.message.contains(expected),
                    "refusal should name {expected}, got: {}",
                    refusal.message
                );
            }
        }
    }

    #[test]
    fn a_request_that_asks_for_no_log_probabilities_still_converts() {
        // `logprobs: Some(false)` is satisfiable — Anthropic returns none and none were wanted —
        // so refusing it would reject a request the adapter can serve exactly as asked.
        for req in [
            request_with(|_| {}),
            request_with(|r| r.logprobs = Some(false)),
        ] {
            let params = convert(req).expect("a request asking for no log probabilities converts");
            assert_eq!(
                params.top_k, None,
                "no OpenAI field maps to Anthropic's top_k, so it must be left unset"
            );
        }
    }

    #[test]
    fn a_sampling_control_the_caller_did_set_is_still_forwarded() {
        // Guards the refusal against over-reaching: the unsupported parameters are refused, and
        // the controls Anthropic does accept keep reaching it.
        //
        // One control per request: #13579 reports that setting `temperature` and `top_p` together
        // is refused by the models this adapter reaches, so pairing them here would pin a request
        // that cannot be served as though it were the supported case. Each request is also
        // asserted to carry only the control it set, so neither can be cross-populated.
        let with_temperature = convert(request_with(|r| r.temperature = Some(0.25)))
            .expect("a supported sampling control should convert");
        assert_eq!(with_temperature.temperature, Some(0.25));
        assert_eq!(with_temperature.top_p, None);
        assert_eq!(with_temperature.top_k, None);

        let with_top_p = convert(request_with(|r| r.top_p = Some(0.9)))
            .expect("a supported sampling control should convert");
        assert_eq!(with_top_p.top_p, Some(0.9));
        assert_eq!(with_top_p.temperature, None);
        assert_eq!(with_top_p.top_k, None);
    }

    /// The `tool_choice` that `tool_choice` and `parallel_tool_calls` are sent to Anthropic as.
    fn anthropic_tool_choice(
        tool_choice: Option<ChatCompletionToolChoiceOption>,
        parallel_tool_calls: Option<bool>,
    ) -> serde_json::Value {
        serde_json::to_value(tool_choice_param(tool_choice, parallel_tool_calls, true))
            .expect("a tool choice should serialize")
    }

    /// `parallel_tool_calls` defaults to `true`, as on `OpenAI`: an unset value never asks
    /// Anthropic for one tool call at a time.
    #[test]
    fn an_unset_parallel_tool_calls_allows_parallel_tool_use() {
        let required = Some(ChatCompletionToolChoiceOption::Mode(
            ToolChoiceOptions::Required,
        ));

        assert_eq!(
            anthropic_tool_choice(required, None),
            json!({ "type": "any", "disable_parallel_tool_use": false })
        );
    }

    /// An unset `tool_choice` and `auto` give the same request, so a round that sets `auto`
    /// reads the round before it from Anthropic's prompt cache.
    #[test]
    fn auto_is_sent_as_no_tool_choice() {
        let auto = Some(ChatCompletionToolChoiceOption::Mode(
            ToolChoiceOptions::Auto,
        ));

        assert_eq!(anthropic_tool_choice(None, None), serde_json::Value::Null);
        assert_eq!(
            anthropic_tool_choice(auto.clone(), None),
            serde_json::Value::Null
        );
        assert_eq!(
            anthropic_tool_choice(auto, Some(true)),
            serde_json::Value::Null
        );
    }

    /// `parallel_tool_calls: false` reaches Anthropic with or without a `tool_choice`.
    #[test]
    fn parallel_tool_calls_false_disables_parallel_tool_use() {
        assert_eq!(
            anthropic_tool_choice(None, Some(false)),
            json!({ "type": "auto", "disable_parallel_tool_use": true })
        );
        assert_eq!(
            anthropic_tool_choice(
                Some(ChatCompletionToolChoiceOption::Mode(
                    ToolChoiceOptions::Auto
                )),
                Some(false)
            ),
            json!({ "type": "auto", "disable_parallel_tool_use": true })
        );
    }

    /// `none` forbids tool calls, so it is sent, and without `disable_parallel_tool_use`, which
    /// Anthropic's `none` does not have.
    #[test]
    fn none_is_sent_as_none() {
        let none = || {
            Some(ChatCompletionToolChoiceOption::Mode(
                ToolChoiceOptions::None,
            ))
        };

        for parallel_tool_calls in [None, Some(true), Some(false)] {
            assert_eq!(
                anthropic_tool_choice(none(), parallel_tool_calls),
                json!({ "type": "none" }),
                "parallel_tool_calls: {parallel_tool_calls:?}"
            );
        }
        assert!(tool_choice_param(none(), None, false).is_none());
    }

    /// A request without tools gets no tool choice, whatever `parallel_tool_calls` says.
    #[test]
    fn a_request_without_tools_gets_no_tool_choice() {
        assert!(tool_choice_param(None, Some(false), false).is_none());
    }
}
