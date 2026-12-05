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
use super::explain_rejected_sampling_control;
use super::types::{AnthropicModelVariant, MessageRole, StopReason, Usage};
use async_openai::{
    error::{ApiError, OpenAIError},
    types::chat::{
        ChatChoiceStream, ChatCompletionMessageToolCallChunk, ChatCompletionResponseStream,
        ChatCompletionStreamResponseDelta, CompletionTokensDetails, CompletionUsage,
        CreateChatCompletionStreamResponse, FinishReason, FunctionCallStream, FunctionType,
        PromptTokensDetails, Role,
    },
};
use futures::{Stream, StreamExt};
use reqwest_eventsource::Error as SseError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashMap, pin::Pin, sync::Arc};

use tokio::sync::Mutex;

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type")]
pub enum MessageCreateStreamResponse {
    #[serde(rename = "message_start")]
    MessageStart { message: MessageStartMessage },
    #[serde(rename = "content_block_start")]
    ContentBlockStart {
        index: u32,
        content_block: ContentBlock,
    },
    #[serde(rename = "ping")]
    Ping,
    #[serde(rename = "content_block_delta")]
    ContentBlockDelta { index: u32, delta: Delta },
    #[serde(rename = "content_block_stop")]
    ContentBlockStop { index: u32 },

    #[serde(rename = "message_delta")]
    MessageDelta { delta: MessageDelta, usage: Usage },
    #[serde(rename = "message_stop")]
    MessageStop,
    /// Anthropic answers a mid-stream failure with an `error` event over an HTTP 200 stream — an
    /// `overloaded_error` when it sheds load partway through a generation, and the other error
    /// types with it. Without a variant for it the packet is a serde failure, and the caller is
    /// handed the deserializer's "unknown variant" complaint instead of the failure Anthropic
    /// actually reported.
    #[serde(rename = "error")]
    Error { error: ApiError },
    /// An event type this client does not know. Anthropic adds stream event types over time and
    /// asks clients to ignore the ones they do not handle, so it is skipped rather than failing
    /// the whole stream.
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MessageStartMessage {
    pub id: String,
    #[serde(rename = "type")]
    pub message_type: String,
    pub role: String,
    pub model: String,
    pub stop_sequence: Option<String>,
    pub usage: Usage,
    pub content: Vec<String>,
    pub stop_reason: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type")]
pub enum ContentBlock {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "tool_use")]
    ToolUse(ContentBlockToolUse),
    /// The signature is not forwarded, so a block that starts without one still parses.
    #[serde(rename = "thinking")]
    Thinking {
        thinking: String,
        #[serde(default)]
        signature: String,
    },
    #[serde(rename = "redacted_thinking")]
    RedactedThinking { data: String },
}

impl ContentBlock {
    /// The `OpenAI` delta that starts this block. A `tool_use` block starts the tool call at
    /// `tool_call_index`.
    pub fn into_completion(self, tool_call_index: u32) -> ChatCompletionStreamResponseDelta {
        match self {
            ContentBlock::Text { text } => ChatCompletionStreamResponseDelta {
                reasoning_content: None,
                content: Some(text),
                function_call: None,
                tool_calls: None,
                refusal: None,
                role: None,
            },
            ContentBlock::ToolUse(ContentBlockToolUse { id, name, .. }) => {
                ChatCompletionStreamResponseDelta {
                    reasoning_content: None,
                    content: None,
                    function_call: None,
                    tool_calls: Some(vec![ChatCompletionMessageToolCallChunk {
                        index: tool_call_index,
                        id: Some(id),
                        r#type: Some(FunctionType::Function),
                        function: Some(FunctionCallStream {
                            name: Some(name),
                            arguments: None,
                        }),
                    }]),
                    refusal: None,
                    role: None,
                }
            }
            // A thinking block usually starts empty; its text follows in `thinking_delta`s. An
            // empty fragment is no reasoning, so the field stays absent.
            ContentBlock::Thinking { thinking, .. } => ChatCompletionStreamResponseDelta {
                reasoning_content: (!thinking.is_empty()).then_some(thinking),
                content: None,
                function_call: None,
                tool_calls: None,
                refusal: None,
                role: None,
            },
            // Redacted thinking is encrypted and has no text to show.
            ContentBlock::RedactedThinking { .. } => ChatCompletionStreamResponseDelta {
                reasoning_content: None,
                content: None,
                function_call: None,
                tool_calls: None,
                refusal: None,
                role: None,
            },
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ContentBlockToolUse {
    pub id: String,
    pub name: String,
    pub input: Value,
}

/// A `tool_use` block of a streamed message, and the index of its `OpenAI` tool call.
///
/// Anthropic numbers the content blocks of a message, text blocks included. `OpenAI` numbers the
/// tool calls of a choice, and a client assembles each call from the chunks of its index. Each
/// `tool_use` block gets the next tool call index, so parallel tool calls stay apart.
#[derive(Debug, Clone)]
pub(crate) struct StreamedToolUse {
    pub(crate) block: ContentBlockToolUse,
    pub(crate) tool_call_index: u32,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type")]
pub(crate) enum Delta {
    #[serde(rename = "text_delta")]
    Text { text: String },
    #[serde(rename = "input_json_delta")]
    InputJson { partial_json: String },
    /// A thinking block streams as `thinking_delta`s followed by one `signature_delta`. Models that
    /// think by default send them even though the request never sets `thinking`.
    #[serde(rename = "thinking_delta")]
    Thinking { thinking: String },
    #[serde(rename = "signature_delta")]
    Signature { signature: String },
}

impl Delta {
    /// The `OpenAI` delta for this packet. A `thinking_delta` becomes `reasoning_content`, as a
    /// thinking block does on the non-streaming path. `None`, so no chunk, for a `signature_delta`
    /// and an empty `thinking_delta`: neither has text to show.
    pub fn into_completion(
        self,
        role: Option<&MessageRole>,
        tool_use: Option<&StreamedToolUse>,
    ) -> Option<ChatCompletionStreamResponseDelta> {
        match (self, tool_use) {
            (Delta::Text { text }, _) => Some(ChatCompletionStreamResponseDelta {
                reasoning_content: None,
                content: Some(text),
                function_call: None,
                tool_calls: None,
                refusal: None,
                role: match role {
                    Some(MessageRole::Assistant) => Some(Role::Assistant),
                    Some(MessageRole::User) => Some(Role::User),
                    None => None,
                },
            }),
            (
                Delta::InputJson { partial_json },
                Some(StreamedToolUse {
                    block: ContentBlockToolUse { id, .. },
                    tool_call_index,
                }),
            ) => Some(ChatCompletionStreamResponseDelta {
                reasoning_content: None,
                content: None,
                function_call: None,
                tool_calls: Some(vec![ChatCompletionMessageToolCallChunk {
                    index: *tool_call_index,
                    id: Some(id.clone()),
                    r#type: Some(FunctionType::Function),
                    function: Some(FunctionCallStream {
                        name: None, // Intentially leave empty to match OpenAI's format.
                        arguments: Some(partial_json),
                    }),
                }]),
                refusal: None,
                role: match role {
                    Some(MessageRole::Assistant) => Some(Role::Assistant),
                    Some(MessageRole::User) => Some(Role::User),
                    None => None,
                },
            }),

            // This should never happen, but we need to handle it as an 'empty' response.
            (Delta::InputJson { partial_json: _ }, None) => {
                Some(ChatCompletionStreamResponseDelta {
                    reasoning_content: None,
                    content: None,
                    function_call: None,
                    tool_calls: None,
                    refusal: None,
                    role: match role {
                        Some(MessageRole::Assistant) => Some(Role::Assistant),
                        Some(MessageRole::User) => Some(Role::User),
                        None => None,
                    },
                })
            }

            (Delta::Thinking { thinking }, _) if !thinking.is_empty() => {
                Some(ChatCompletionStreamResponseDelta {
                    reasoning_content: Some(thinking),
                    content: None,
                    function_call: None,
                    tool_calls: None,
                    refusal: None,
                    role: match role {
                        Some(MessageRole::Assistant) => Some(Role::Assistant),
                        Some(MessageRole::User) => Some(Role::User),
                        None => None,
                    },
                })
            }
            (Delta::Thinking { .. } | Delta::Signature { .. }, _) => None,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MessageDelta {
    pub stop_reason: Option<StopReason>,
    pub stop_sequence: Option<String>,
}

/// Convert the stream of Anthropic [`MessageCreateStreamResponse`] into a stream of `OpenAI` compatible [`async_openai::types::CreateChatCompletionStreamResponse`].
///
/// Except for differences in the stream packet formats, the core difference are:
///
///  +---------------------------------------------------------+---------------------------------------------------------+
///  | Anthropic                                               | `OpenAI`                                                  |
///  +---------------------------------------------------------+---------------------------------------------------------+
///  | Only first packet for a specific tool has tool metadata | All packets for a tool have tool metadata               |
///  |                                                         |                                                         |
///  | Initial message has initial usage details. Last message | Last message has usage details.                         |
///  | has additional usage details.                           |                                                         |
///  |                                                         |                                                         |
///  | Tool packets have no out of order protection            | Provides numbering for out of order tool packets        |
///  +---------------------------------------------------------+---------------------------------------------------------+
///
pub fn transform_stream(
    stream: Pin<Box<dyn Stream<Item = Result<MessageCreateStreamResponse, OpenAIError>> + Send>>,
    context: StreamErrorContext,
) -> ChatCompletionResponseStream {
    // As mentioned above, only first tool packet has tool metadata.
    // Format:
    //  First Message: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_01T1x1fJ34qAmk2tNTrN7Up6","name":"get_weather","input":{}}}
    //  Subsequent Messages: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"o,"}}
    //
    // We need to keep track of the `.content_block` and the index of the tool delta to associate the tool call with the correct content block.
    // Map `.index` to `.content_block`
    #[derive(Clone, Default)]
    struct StreamState {
        id: Option<String>,
        model: Option<String>,
        role: Option<MessageRole>,
        usage: Option<CompletionUsage>,
        /// The `tool_use` blocks so far, by their Anthropic content block index.
        tool_uses: HashMap<u32, StreamedToolUse>,
    }

    let state = Arc::new(Mutex::new(StreamState::default()));
    let context = Arc::new(context);

    let transformed_stream = stream
        .filter_map(move |item| {
            let inner_state = Arc::clone(&state);
            let context = Arc::clone(&context);
            async move {
                let mut state = inner_state.lock().await;
                match item {
                    Ok(MessageCreateStreamResponse::MessageStart {
                        message:
                            MessageStartMessage {
                                id: inner_id,
                                role: inner_role,
                                usage: inner_usage,
                                model,
                                ..
                            },
                    }) => {
                        state.role = MessageRole::from_opt(&inner_role);
                        state.id = Some(inner_id);
                        state.usage = Some(inner_usage.into());
                        state.model = Some(model);
                        Some(create_anthropic_stream_response(
                            &state.id.clone().unwrap_or_default(),
                            &state.model.clone().unwrap_or_default(),
                            None,
                            None,
                        ))
                    }
                    Ok(MessageCreateStreamResponse::ContentBlockStart {
                        index,
                        content_block,
                    }) => {
                        let tool_call_index =
                            u32::try_from(state.tool_uses.len()).unwrap_or(u32::MAX);
                        if let ContentBlock::ToolUse(t) = &content_block {
                            state.tool_uses.insert(
                                index,
                                StreamedToolUse {
                                    block: t.clone(),
                                    tool_call_index,
                                },
                            );
                        }
                        Some(create_anthropic_stream_response(
                            &state.id.clone().unwrap_or_default(),
                            &state.model.clone().unwrap_or_default(),
                            None,
                            Some(ChatChoiceStream {
                                index: 0,
                                delta: content_block.into_completion(tool_call_index),
                                finish_reason: None,
                                logprobs: None,
                            }),
                        ))
                    }
                    Ok(MessageCreateStreamResponse::ContentBlockDelta { index, delta }) => {
                        // A signature, or an empty thinking fragment, yields no chunk.
                        let delta = delta.into_completion(
                            state.role.as_ref(),
                            state.tool_uses.get(&index),
                        )?;

                        Some(create_anthropic_stream_response(
                            &state.id.clone().unwrap_or_default(),
                            &state.model.clone().unwrap_or_default(),
                            None,
                            Some(ChatChoiceStream {
                                index: 0,
                                logprobs: None,
                                finish_reason: None,
                                delta,
                            }),
                        ))
                    }
                    Ok(MessageCreateStreamResponse::MessageDelta {
                        delta: MessageDelta { stop_reason, .. },
                        usage: inner_usage,
                    }) => {
                        // Update usage
                        if let Some(ref mut u) = state.usage {
                            merge_cumulative_usage(u, inner_usage);
                        }
                        Some(create_anthropic_stream_response(
                            &state.id.clone().unwrap_or_default(),
                            &state.model.clone().unwrap_or_default(),
                            state.usage.clone(),
                            Some(ChatChoiceStream {
                                index: 0,
                                logprobs: None,
                                finish_reason: match stop_reason {
                                    Some(
                                        StopReason::EndTurn
                                        | StopReason::StopSequence
                                        | StopReason::PauseTurn,
                                    ) => Some(FinishReason::Stop),
                                    Some(
                                        StopReason::MaxTokens
                                        | StopReason::ModelContextWindowExceeded,
                                    ) => Some(FinishReason::Length),
                                    Some(StopReason::ToolUse) => Some(FinishReason::ToolCalls),
                                    Some(StopReason::Refusal) => Some(FinishReason::ContentFilter),
                                    None => None,
                                },
                                delta: ChatCompletionStreamResponseDelta {
                                    reasoning_content: None,
                                    content: None,
                                    function_call: None,
                                    tool_calls: None,
                                    role: None,
                                    refusal: None,
                                },
                            }),
                        ))
                    }
                    Ok(
                        MessageCreateStreamResponse::Ping
                        | MessageCreateStreamResponse::ContentBlockStop { .. }
                        | MessageCreateStreamResponse::MessageStop
                        | MessageCreateStreamResponse::Unknown,
                    ) => None,
                    Ok(MessageCreateStreamResponse::Error { error }) => {
                        // An error Anthropic delivered as a stream packet is the same failure as
                        // one it delivered as an HTTP status, and is reported the same way.
                        let formatted_error = format_anthropic_stream_error(
                            OpenAIError::ApiError(error),
                            &context,
                        );
                        tracing::debug!(
                            "Received an anthropic error stream packet: {:?}",
                            formatted_error
                        );
                        Some(Err(formatted_error))
                    }
                    Err(e) => {
                        let formatted_error = format_anthropic_stream_error(e, &context);
                        tracing::debug!(
                            "Received an anthropic error stream packet: {:?}",
                            formatted_error
                        );
                        Some(Err(formatted_error))
                    }
                }
            }
        })
        // Because we don't early exit on [`MessageCreateStreamResponse::MessageStop`], we need to handle stream end explicitly, otherwise we will infinite loop on the stream.
        .take_while(|item| {
            let keep_going = !matches!(item, Err(OpenAIError::ApiError(ApiError { message, .. })) if SseError::StreamEnded{}.to_string().eq(message));
            futures::future::ready(keep_going)
        });

    Box::pin(transformed_stream)
}

/// Merges the `usage` of a `message_delta` event into the `usage` of its `message_start` event.
///
/// Anthropic reports the counts of `message_delta` as totals so far, not as increments. A
/// `message_delta` can carry only `output_tokens`, or the input and cache counts as well. Each
/// count is the larger of the two, so a count is neither lost nor counted twice.
fn merge_cumulative_usage(usage: &mut CompletionUsage, delta: Usage) {
    let delta = CompletionUsage::from(delta);

    usage.prompt_tokens = usage.prompt_tokens.max(delta.prompt_tokens);
    usage.completion_tokens = usage.completion_tokens.max(delta.completion_tokens);
    usage.total_tokens = usage.prompt_tokens.saturating_add(usage.completion_tokens);
    usage.prompt_tokens_details = merge_prompt_token_details(
        usage.prompt_tokens_details.take(),
        delta.prompt_tokens_details,
    );
    usage.completion_tokens_details = merge_completion_token_details(
        usage.completion_tokens_details.take(),
        delta.completion_tokens_details,
    );
}

fn merge_prompt_token_details(
    current: Option<PromptTokensDetails>,
    delta: Option<PromptTokensDetails>,
) -> Option<PromptTokensDetails> {
    match (current, delta) {
        (Some(current), Some(delta)) => Some(PromptTokensDetails {
            audio_tokens: max_opt_u32(current.audio_tokens, delta.audio_tokens),
            cached_tokens: max_opt_u32(current.cached_tokens, delta.cached_tokens),
        }),
        (current, delta) => current.or(delta),
    }
}

fn merge_completion_token_details(
    current: Option<CompletionTokensDetails>,
    delta: Option<CompletionTokensDetails>,
) -> Option<CompletionTokensDetails> {
    match (current, delta) {
        (Some(current), Some(delta)) => Some(CompletionTokensDetails {
            accepted_prediction_tokens: max_opt_u32(
                current.accepted_prediction_tokens,
                delta.accepted_prediction_tokens,
            ),
            audio_tokens: max_opt_u32(current.audio_tokens, delta.audio_tokens),
            reasoning_tokens: max_opt_u32(current.reasoning_tokens, delta.reasoning_tokens),
            rejected_prediction_tokens: max_opt_u32(
                current.rejected_prediction_tokens,
                delta.rejected_prediction_tokens,
            ),
        }),
        (current, delta) => current.or(delta),
    }
}

fn max_opt_u32(current: Option<u32>, delta: Option<u32>) -> Option<u32> {
    current.max(delta)
}

#[derive(Debug, PartialEq, Eq)]
enum StreamErrorKind {
    RateLimit,
    Overloaded,
    Authentication,
    Permission,
    Other,
}

/// What a streaming failure is, resolved from Anthropic's own error taxonomy.
///
/// The `type` field is the discriminator, not the message text: Anthropic echoes request detail
/// back in an `invalid_request_error`, so a prompt, tool name, or model id that happens to carry
/// `403` or `429` reads as a credential or rate-limit failure under a substring test — and the
/// replacement message drops the original, leaving the real cause unrecoverable from the log.
///
/// The message tests survive only for an error carrying no `type` at all. A proxy in front of
/// Anthropic may answer that way, and so does a 5xx from Anthropic itself: the SSE client does not
/// parse a server-error body, and hands the whole thing over as an untyped message. A pre-stream
/// `overloaded_error` therefore arrives untyped and lands in `Other`, while the same condition
/// delivered as a mid-stream packet is typed and reaches the arm below — settling that difference
/// means parsing the 5xx body, which is the client's job rather than this function's.
fn classify_stream_error(api_error: &ApiError) -> StreamErrorKind {
    match api_error.r#type.as_deref() {
        // Anthropic's documented error types. Its 401 and its 403 stay apart because they are
        // answered differently: a rejected key is rotated, a key without access is granted it.
        Some("rate_limit_error") => StreamErrorKind::RateLimit,
        Some("overloaded_error") => StreamErrorKind::Overloaded,
        Some("authentication_error") => StreamErrorKind::Authentication,
        Some("permission_error") => StreamErrorKind::Permission,
        Some(_) => StreamErrorKind::Other,
        None => classify_untyped_stream_error(&api_error.message),
    }
}

/// The message tests, reached only when the error carries no `type`.
fn classify_untyped_stream_error(message: &str) -> StreamErrorKind {
    let lowered = message.to_lowercase();

    if lowered.contains("too many requests") || lowered.contains("429") {
        return StreamErrorKind::RateLimit;
    }

    if lowered.contains("401")
        || lowered.contains("403")
        || lowered.contains("authentication")
        || lowered.contains("unauthorized")
        || lowered.contains("forbidden")
    {
        return StreamErrorKind::Authentication;
    }

    StreamErrorKind::Other
}

/// What the streaming path needs to explain a sampling control the model refused: the same
/// inputs `chat_request` hands [`explain_rejected_sampling_control`]. The explanation runs here,
/// inside the stream's own error formatting, rather than upstream of it: an explained error has
/// no field a gateway answering in `OpenAI`'s shape could not also set, so nothing downstream can
/// tell one apart after the fact.
pub struct StreamErrorContext {
    pub model: AnthropicModelVariant,
    pub model_from_default: bool,
    pub controls: Vec<&'static str>,
}

fn format_anthropic_stream_error(error: OpenAIError, context: &StreamErrorContext) -> OpenAIError {
    // A refused sampling control is explained the way `chat_request` explains it, and keeps the
    // `invalid_request_error` type and the `code` the explanation sets.
    let error = match explain_rejected_sampling_control(
        &context.model,
        context.model_from_default,
        &context.controls,
        error,
    ) {
        Ok(explained) => return explained,
        Err(error) => error,
    };

    let OpenAIError::ApiError(api_error) = error else {
        return error;
    };

    // A `not_found_error` arrives already explained by `explain_model_not_found`, which names the
    // model and the parameter to change. Returning it untouched keeps that explanation, and keeps
    // the `not_found_error` type a downstream check can still read.
    if api_error.r#type.as_deref() == Some("not_found_error") {
        return OpenAIError::ApiError(api_error);
    }

    // Anthropic's own message is carried through as the cause in every arm: the kind says what to
    // do about the failure, and the cause is the only thing that says which request it was.
    let (message, kind) = match classify_stream_error(&api_error) {
        StreamErrorKind::RateLimit => (
            format!(
                "Anthropic API rate limit exceeded ({}). Check your limits at https://console.anthropic.com/settings/limits and retry shortly.",
                api_error.message
            ),
            "AnthropicRateLimitError",
        ),
        StreamErrorKind::Overloaded => (
            format!(
                "Anthropic is overloaded and shed the request ({}). Retry with backoff — the model is temporarily unavailable rather than misconfigured.",
                api_error.message
            ),
            "AnthropicOverloadedError",
        ),
        StreamErrorKind::Authentication => (
            format!(
                "Anthropic rejected the API key ({}). Check the key the model is configured with at https://console.anthropic.com/settings/keys.",
                api_error.message
            ),
            "AnthropicAuthenticationError",
        ),
        StreamErrorKind::Permission => (
            format!(
                "The Anthropic API key is not permitted to make this request ({}). Grant it access to the model and workspace the request names, or configure the model with a key that has it.",
                api_error.message
            ),
            "AnthropicPermissionError",
        ),
        StreamErrorKind::Other => (
            format!("Anthropic streaming error: {}", api_error.message),
            "AnthropicStreamError",
        ),
    };

    OpenAIError::ApiError(ApiError {
        message,
        r#type: Some(kind.to_string()),
        param: api_error.param,
        code: api_error.code,
    })
}

/// Easy way to create stream. Reduce boiler plate. [`CreateChatCompletionStreamResponse`] has no builder pattern.
fn create_anthropic_stream_response(
    id: &str,
    model: &str,
    usage: Option<CompletionUsage>,
    choice: Option<ChatChoiceStream>,
) -> Result<CreateChatCompletionStreamResponse, OpenAIError> {
    let choices = match choice {
        Some(c) => vec![c],
        None => vec![],
    };

    crate::streaming_utils::create_stream_response(id, model, choices, usage)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The streaming context of a request that forwarded `controls`, for a configured model.
    fn context_with(controls: Vec<&'static str>) -> StreamErrorContext {
        StreamErrorContext {
            model: "claude-sonnet-5".to_string(),
            model_from_default: false,
            controls,
        }
    }

    #[test]
    fn a_signature_or_an_empty_thinking_delta_yields_no_chunk() {
        for payload in [
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"abc"}}"#,
        ] {
            let MessageCreateStreamResponse::ContentBlockDelta { delta, .. } =
                serde_json::from_str(payload).expect("thinking delta should deserialize")
            else {
                panic!("expected a content block delta");
            };
            let out = delta.into_completion(Some(&MessageRole::Assistant), None);
            assert!(out.is_none(), "{payload} must yield no chunk: {out:?}");
        }
    }

    #[test]
    fn a_thinking_delta_yields_reasoning_content_only() {
        let MessageCreateStreamResponse::ContentBlockDelta { delta, .. } = serde_json::from_str(
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"The user wants"}}"#,
        )
        .expect("a thinking delta") else {
            panic!("expected a content block delta");
        };
        let out = delta
            .into_completion(Some(&MessageRole::Assistant), None)
            .expect("a thinking fragment yields a chunk");
        assert_eq!(out.reasoning_content.as_deref(), Some("The user wants"));
        assert_eq!(out.content, None);
    }

    /// A thinking block that starts without a signature still parses.
    #[test]
    fn a_thinking_block_start_without_a_signature_parses() {
        let event: MessageCreateStreamResponse = serde_json::from_str(
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}"#,
        )
        .expect("a thinking block start");
        let MessageCreateStreamResponse::ContentBlockStart { content_block, .. } = event else {
            panic!("expected a content block start");
        };
        assert_eq!(content_block.into_completion(0).reasoning_content, None);
    }

    /// The streamed and non-streamed forms of one synthetic reply carry the same reasoning and
    /// answer. Redacted thinking and signatures are dropped in both.
    #[tokio::test]
    async fn streamed_and_non_streamed_replies_carry_the_same_reasoning() {
        let events = [
            r#"{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-5","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":1}}}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"The user asks for 17 + 25."}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":" That is 42."}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"EqQBCkgIAR"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"content_block_start","index":1,"content_block":{"type":"redacted_thinking","data":"EmwKAhgB"}}"#,
            r#"{"type":"content_block_stop","index":1}"#,
            r#"{"type":"content_block_start","index":2,"content_block":{"type":"text","text":""}}"#,
            r#"{"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":"17 + 25"}}"#,
            r#"{"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":" = 42"}}"#,
            r#"{"type":"content_block_stop","index":2}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":30}}"#,
            r#"{"type":"message_stop"}"#,
        ];
        let response = r#"{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-5","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":30},"content":[
            {"type":"thinking","thinking":"The user asks for 17 + 25. That is 42.","signature":"EqQBCkgIAR"},
            {"type":"redacted_thinking","data":"EmwKAhgB"},
            {"type":"text","text":"17 + 25 = 42"}
        ]}"#;

        let events: Vec<Result<MessageCreateStreamResponse, OpenAIError>> = events
            .iter()
            .map(|event| Ok(serde_json::from_str(event).expect("a stream event")))
            .collect();
        let chunks: Vec<_> = transform_stream(
            Box::pin(futures::stream::iter(events)),
            context_with(vec![]),
        )
        .collect()
        .await;
        let deltas: Vec<_> = chunks
            .into_iter()
            .flat_map(|chunk| chunk.expect("a chunk").choices)
            .map(|choice| choice.delta)
            .collect();

        for delta in &deltas {
            assert!(
                delta.reasoning_content.is_none() || delta.content.is_none(),
                "a chunk carries both: {delta:?}"
            );
            assert_ne!(delta.reasoning_content.as_deref(), Some(""));
        }
        let last_reasoning = deltas
            .iter()
            .rposition(|d| d.reasoning_content.is_some())
            .expect("a reasoning chunk");
        let first_answer = deltas
            .iter()
            .position(|d| d.content.as_deref().is_some_and(|c| !c.is_empty()))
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

        let response: super::super::types::MessageCreateResponse =
            serde_json::from_str(response).expect("a response");
        let response = async_openai::types::chat::CreateChatCompletionResponse::try_from(response)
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

    /// The tool calls that a client assembles from `events`, as `(index, id, name, arguments)`:
    /// the chunks of one index make one call.
    async fn assembled_tool_calls(events: &[&str]) -> Vec<(u32, String, String, String)> {
        let events: Vec<Result<MessageCreateStreamResponse, OpenAIError>> = events
            .iter()
            .map(|event| Ok(serde_json::from_str(event).expect("a stream event")))
            .collect();
        let chunks: Vec<_> = transform_stream(
            Box::pin(futures::stream::iter(events)),
            context_with(vec![]),
        )
        .collect()
        .await;

        let mut calls: std::collections::BTreeMap<u32, (String, String, String)> =
            std::collections::BTreeMap::new();
        for chunk in chunks {
            let chunk = chunk.expect("a chunk");
            for choice in chunk.choices {
                for call in choice.delta.tool_calls.unwrap_or_default() {
                    let entry = calls.entry(call.index).or_default();
                    if let Some(id) = call.id {
                        entry.0 = id;
                    }
                    if let Some(function) = call.function {
                        if let Some(name) = function.name {
                            entry.1 = name;
                        }
                        entry.2.push_str(&function.arguments.unwrap_or_default());
                    }
                }
            }
        }
        calls
            .into_iter()
            .map(|(index, (id, name, arguments))| (index, id, name, arguments))
            .collect()
    }

    /// Two `tool_use` blocks in one message, after a text block, are two `OpenAI` tool calls: each
    /// has its own index, so their arguments are not joined into one call.
    #[tokio::test]
    async fn parallel_tool_use_blocks_stream_as_separate_tool_calls() {
        let calls = assembled_tool_calls(&[
            r#"{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"model":"claude-haiku-4-5","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":1}}}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Running both."}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_a","name":"sql","input":{}}}"#,
            r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"query\":"}}"#,
            r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"\"SELECT 1\"}"}}"#,
            r#"{"type":"content_block_stop","index":1}"#,
            r#"{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_b","name":"sql","input":{}}}"#,
            r#"{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"query\":\"SELECT 2\"}"}}"#,
            r#"{"type":"content_block_stop","index":2}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":20}}"#,
            r#"{"type":"message_stop"}"#,
        ])
        .await;

        assert_eq!(
            calls,
            [
                (
                    0,
                    "toolu_a".to_string(),
                    "sql".to_string(),
                    r#"{"query":"SELECT 1"}"#.to_string()
                ),
                (
                    1,
                    "toolu_b".to_string(),
                    "sql".to_string(),
                    r#"{"query":"SELECT 2"}"#.to_string()
                ),
            ]
        );
    }

    /// An event type Anthropic adds after this client was written is skipped: the stream around
    /// it still answers in full.
    #[tokio::test]
    async fn an_unknown_event_type_is_skipped() {
        let events: Vec<Result<MessageCreateStreamResponse, OpenAIError>> = [
            r#"{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"model":"claude-haiku-4-5","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":1}}}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"po"}}"#,
            r#"{"type":"future_event","detail":"a field no client knows"}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ng"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":2}}"#,
            r#"{"type":"message_stop"}"#,
        ]
        .iter()
        .map(|event| Ok(serde_json::from_str(event).expect("a stream event")))
        .collect();
        let chunks: Vec<_> = transform_stream(
            Box::pin(futures::stream::iter(events)),
            context_with(vec![]),
        )
        .collect()
        .await;

        let mut text = String::new();
        let mut finish_reasons = Vec::new();
        for chunk in chunks {
            let chunk = chunk.expect("no event fails the stream");
            for choice in chunk.choices {
                text.push_str(&choice.delta.content.unwrap_or_default());
                finish_reasons.extend(choice.finish_reason);
            }
        }
        assert_eq!(text, "pong");
        assert_eq!(finish_reasons, [FinishReason::Stop]);
    }

    /// The `usage` of a streamed event, from its JSON as Anthropic sends it.
    fn event_usage(event: &str) -> Usage {
        match serde_json::from_str(event).expect("a stream event") {
            MessageCreateStreamResponse::MessageStart { message } => message.usage,
            MessageCreateStreamResponse::MessageDelta { usage, .. } => usage,
            other => panic!("expected an event with usage: {other:?}"),
        }
    }

    /// The usage of a stream: its `message_start`, merged with its `message_delta`.
    fn streamed_usage(start: &str, delta: &str) -> CompletionUsage {
        let mut usage = event_usage(start).into();
        merge_cumulative_usage(&mut usage, event_usage(delta));
        usage
    }

    fn cached_tokens(usage: &CompletionUsage) -> Option<u32> {
        usage
            .prompt_tokens_details
            .as_ref()
            .and_then(|details| details.cached_tokens)
    }

    /// A `message_delta` that repeats the input and cache counts reports totals: they are not
    /// added to the counts of `message_start` again.
    #[test]
    fn message_delta_input_counts_are_not_counted_twice() {
        let usage = streamed_usage(
            r#"{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"model":"claude-haiku-4-5","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":6,"cache_creation_input_tokens":0,"cache_read_input_tokens":8546,"output_tokens":1}}}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"input_tokens":6,"cache_creation_input_tokens":0,"cache_read_input_tokens":8546,"output_tokens":12}}"#,
        );

        assert_eq!(usage.prompt_tokens, 8552);
        assert_eq!(cached_tokens(&usage), Some(8546));
        assert_eq!(usage.completion_tokens, 12);
        assert_eq!(usage.total_tokens, 8564);
    }

    /// A `message_delta` with only `output_tokens` keeps the input counts of `message_start`, and
    /// its `output_tokens` is the total, not an increment to the `message_start` count.
    #[test]
    fn message_delta_with_only_output_tokens_keeps_the_input_counts() {
        let usage = streamed_usage(
            r#"{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"model":"claude-haiku-4-5","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":25,"cache_read_input_tokens":3,"output_tokens":1}}}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":15}}"#,
        );

        assert_eq!(usage.prompt_tokens, 28);
        assert_eq!(cached_tokens(&usage), Some(3));
        assert_eq!(usage.completion_tokens, 15);
        assert_eq!(usage.total_tokens, 43);
    }

    #[test]
    fn merged_usage_total_saturates() {
        let mut usage = CompletionUsage {
            prompt_tokens: u32::MAX - 1,
            completion_tokens: 0,
            total_tokens: u32::MAX - 1,
            prompt_tokens_details: None,
            completion_tokens_details: None,
        };

        merge_cumulative_usage(
            &mut usage,
            Usage {
                output_tokens: 2,
                ..Usage::default()
            },
        );

        assert_eq!(usage.prompt_tokens, u32::MAX - 1);
        assert_eq!(usage.completion_tokens, 2);
        assert_eq!(usage.total_tokens, u32::MAX);
    }

    /// The streaming path explains a model-not-found upstream of `transform_stream`, so the
    /// explanation has to survive this function. It did not: the fallback arm re-types every
    /// `ApiError` as `AnthropicStreamError`, which both buried the actionable message behind a
    /// `Anthropic streaming error:` prefix and made a downstream check for `not_found_error`
    /// unreachable.
    #[test]
    fn an_explained_model_not_found_passes_through_unchanged() {
        let explained = crate::anthropic::explain_model_not_found(
            "claude-sonnet-4-6",
            true,
            true,
            OpenAIError::ApiError(ApiError {
                message: "model: claude-sonnet-4-6".to_string(),
                r#type: Some("not_found_error".to_string()),
                param: None,
                code: None,
            }),
        );
        let OpenAIError::ApiError(before) = &explained else {
            panic!("the explanation must stay an ApiError");
        };
        let expected = before.message.clone();

        let OpenAIError::ApiError(after) =
            format_anthropic_stream_error(explained, &context_with(vec![]))
        else {
            panic!("formatting must not change the error variant");
        };

        assert_eq!(after.message, expected);
        assert_eq!(after.r#type.as_deref(), Some("not_found_error"));
    }

    /// Anthropic's answer to a sampling control the model does not accept, as the SSE client
    /// delivers it: a typed `invalid_request_error` with no `param` and no `code`.
    fn temperature_rejected() -> OpenAIError {
        OpenAIError::ApiError(ApiError {
            message: "`temperature` is deprecated for this model.".to_string(),
            r#type: Some("invalid_request_error".to_string()),
            param: None,
            code: None,
        })
    }

    /// A refused sampling control is explained here, inside the stream's own formatting, where
    /// the fallback arm would otherwise re-type it as every other `invalid_request_error`.
    #[test]
    fn a_rejected_control_is_explained_before_the_fallback_arm() {
        let OpenAIError::ApiError(after) = format_anthropic_stream_error(
            temperature_rejected(),
            &context_with(vec!["temperature"]),
        ) else {
            panic!("formatting must not change the error variant");
        };

        assert!(
            after.message.contains("'claude-sonnet-5'")
                && after.message.contains("Remove `temperature`"),
            "the explanation names the model and the control: {}",
            after.message
        );
        assert_eq!(after.r#type.as_deref(), Some("invalid_request_error"));
        assert_eq!(after.code.as_deref(), Some("invalid_request_error"));
        assert_eq!(after.param.as_deref(), Some("temperature"));
    }

    /// The same answer to a request that forwarded no control is not a refused control — it is
    /// whatever Anthropic says it is — and takes the generic arm. So does a gateway's
    /// `invalid_request_error` that happens to carry `param` and `code`: those are public fields,
    /// never a mark of an explanation, and the explanation keys on the forwarded controls alone.
    #[test]
    fn an_unexplained_invalid_request_is_still_retyped() {
        let gateway_shaped = OpenAIError::ApiError(ApiError {
            message: "messages: at least one message is required".to_string(),
            r#type: Some("invalid_request_error".to_string()),
            param: Some("messages".to_string()),
            code: Some("invalid_request_error".to_string()),
        });

        for (error, context) in [
            (temperature_rejected(), context_with(vec![])),
            (temperature_rejected(), context_with(vec!["top_p"])),
            (gateway_shaped, context_with(vec!["temperature"])),
        ] {
            let OpenAIError::ApiError(before) = &error else {
                panic!("the fixture is an ApiError");
            };
            let cause = before.message.clone();

            let OpenAIError::ApiError(after) = format_anthropic_stream_error(error, &context)
            else {
                panic!("formatting must not change the error variant");
            };

            assert_eq!(after.r#type.as_deref(), Some("AnthropicStreamError"));
            assert!(
                after.message.contains(&cause),
                "the cause must survive: {}",
                after.message
            );
        }
    }

    /// The `type` decides, and a message is never consulted when there is one. An
    /// `invalid_request_error` echoes the caller's own request detail back, which is the shape a
    /// message test reads wrong — it must classify the same whatever that detail happens to say.
    #[test]
    fn a_typed_error_is_never_classified_from_its_message() {
        for message in [
            "tools.0.name: `lookup_429` is invalid",
            "messages.0.content.0.text: expected a string, got 403",
            "system: the prompt may not ask for too many requests",
        ] {
            assert_eq!(
                classify_stream_error(&ApiError {
                    message: message.to_string(),
                    r#type: Some("invalid_request_error".to_string()),
                    param: None,
                    code: None,
                }),
                StreamErrorKind::Other,
                "{message}"
            );
        }
    }

    /// A model id whose snapshot date contains `403` is what makes the pass-through above
    /// load-bearing rather than cosmetic: without it the explanation is replaced by a generic
    /// one, and an error carrying no `type` at all falls to the message tests, where such an id
    /// reads as a credential failure.
    #[test]
    fn a_model_id_containing_403_is_not_reported_as_an_auth_failure() {
        let explained = crate::anthropic::explain_model_not_found(
            "claude-3-5-sonnet-20240403",
            false,
            true,
            OpenAIError::ApiError(ApiError {
                message: "model: claude-3-5-sonnet-20240403".to_string(),
                r#type: Some("not_found_error".to_string()),
                param: None,
                code: None,
            }),
        );

        let OpenAIError::ApiError(after) =
            format_anthropic_stream_error(explained, &context_with(vec![]))
        else {
            panic!("formatting must not change the error variant");
        };

        assert!(
            after.message.contains("does not serve that model id"),
            "the model-not-found explanation must survive: {}",
            after.message
        );
        assert!(
            !after.message.contains("authentication failed"),
            "a model id is not a credential problem: {}",
            after.message
        );
    }
}
