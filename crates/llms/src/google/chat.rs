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
use crate::google::{openai_api_error, openai_error, to_completion_usage};
use async_openai::error::{ApiError, OpenAIError};
use async_openai::types::chat::{
    ChatChoice, ChatChoiceStream, ChatCompletionMessageToolCall,
    ChatCompletionMessageToolCallChunk, ChatCompletionMessageToolCalls,
    ChatCompletionRequestAssistantMessage, ChatCompletionRequestAssistantMessageContent,
    ChatCompletionRequestAssistantMessageContentPart, ChatCompletionRequestDeveloperMessageContent,
    ChatCompletionRequestDeveloperMessageContentPart, ChatCompletionRequestMessage,
    ChatCompletionRequestSystemMessageContent, ChatCompletionRequestSystemMessageContentPart,
    ChatCompletionRequestToolMessageContent, ChatCompletionRequestToolMessageContentPart,
    ChatCompletionRequestUserMessageContent, ChatCompletionRequestUserMessageContentPart,
    ChatCompletionResponseMessage, ChatCompletionResponseStream, ChatCompletionStreamResponseDelta,
    ChatCompletionToolChoiceOption, ChatCompletionTools, CompletionUsage,
    CreateChatCompletionRequest, CreateChatCompletionResponse, CreateChatCompletionStreamResponse,
    FinishReason, FunctionCall, FunctionCallStream, FunctionType, ReasoningEffort, ResponseFormat,
    Role, StopConfiguration, ToolChoiceAllowedMode, ToolChoiceOptions,
};
use async_trait::async_trait;
use chat_api::ApiErrorKind;
use futures::Stream;
use futures::StreamExt;
use google_genai::generate::{GenerateContentRequest, GenerateContentResponse, PromptFeedback};
use google_genai::types::{
    Blob, Candidate, Content, FinishReason as GeminiFinishReason, FunctionCallingConfig,
    FunctionCallingMode, FunctionDeclaration, FunctionResponse, GenerationConfig, Part,
    ThinkingConfig, Tool, ToolConfig,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::time::SystemTime;

use super::Google;

// This is a dummy thought signature that is used to skip thought signature validation.
// ref: https://ai.google.dev/gemini-api/docs/thought-signatures#faqs
const DUMMY_THOUGHT_SIGNATURE: &str = "skip_thought_signature_validator";

const NO_ANSWER: &str = "Gemini sent a response without an answer. Send the request again.";
const CUT_SHORT: &str = "Gemini's answer ended before it was complete. Send the request again.";

#[async_trait]
impl Chat for Google {
    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        let candidates = req.n.map_or(1, u32::from);
        let google_req = convert_to_google_request(req)?;

        let stream = self
            .client
            .stream_generate_content(&self.model, google_req)
            .await
            .map_err(openai_error)?;

        Ok(Box::pin(convert_google_stream_to_openai(
            stream, candidates,
        )))
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let google_req = convert_to_google_request(req)?;

        let response = self
            .client
            .generate_content(&self.model, google_req)
            .await
            .map_err(openai_error)?;

        convert_google_response_to_openai(response, &self.model)
    }
}

/// Refuses a request that Gemini cannot be sent whole.
fn unsupported(param: &str, message: &str) -> OpenAIError {
    OpenAIError::ApiError(ApiError {
        message: message.to_string(),
        r#type: Some(ApiErrorKind::InvalidRequest.error_type().to_string()),
        param: Some(param.to_string()),
        code: None,
    })
}

fn text_part(text: String) -> Part {
    Part::Text {
        text,
        thought: false,
    }
}

fn convert_to_google_request(
    req: CreateChatCompletionRequest,
) -> Result<GenerateContentRequest, OpenAIError> {
    let CreateChatCompletionRequest {
        messages,
        reasoning_effort,
        tools,
        tool_choice,
        max_tokens,
        max_completion_tokens,
        temperature,
        top_p,
        n,
        stop,
        seed,
        frequency_penalty,
        presence_penalty,
        response_format,
        // `prompt_cache_key` among the rest: Gemini's `cachedContent` names a resource that Spice's
        // own credentials can read, so a client must not choose it.
        ..
    } = req;

    let (system, contents) = convert_messages(messages)?;
    let mut google_req = if contents.is_empty() {
        // Gemini needs at least one turn, so instructions sent alone are the user's turn.
        GenerateContentRequest::new(vec![Content {
            role: Some("user".to_string()),
            parts: system,
        }])
    } else if system.is_empty() {
        GenerateContentRequest::new(contents)
    } else {
        GenerateContentRequest::new(contents).with_system_instruction(Content {
            role: None,
            parts: system,
        })
    };

    let (response_mime_type, response_json_schema) = match response_format {
        None | Some(ResponseFormat::Text) => (None, None),
        Some(ResponseFormat::JsonObject) => (Some("application/json".to_string()), None),
        Some(ResponseFormat::JsonSchema { json_schema }) => (
            Some("application/json".to_string()),
            Some(json_schema.schema),
        ),
    };
    let generation_config = GenerationConfig {
        temperature,
        top_p,
        top_k: None,
        candidate_count: n.map(u32::from),
        max_output_tokens: max_completion_tokens.or(max_tokens),
        stop_sequences: stop.map(|stop| match stop {
            StopConfiguration::String(sequence) => vec![sequence],
            StopConfiguration::StringArray(sequences) => sequences,
        }),
        response_mime_type,
        response_json_schema,
        seed,
        frequency_penalty,
        presence_penalty,
        // Gemini returns its thinking, as thought parts, only when the request includes thoughts.
        // A request that asks for reasoning through `reasoning_effort` includes them; an unset
        // effort and `none` do not, because a model without thinking refuses the setting.
        thinking_config: reasoning_effort
            .is_some_and(|effort| !matches!(effort, ReasoningEffort::None))
            .then_some(ThinkingConfig {
                include_thoughts: Some(true),
                thinking_budget: None,
            }),
    };
    if generation_config != GenerationConfig::default() {
        google_req = google_req.with_generation_config(generation_config);
    }

    if let Some((tool, config)) = convert_tools(tools.unwrap_or_default(), tool_choice)? {
        google_req = google_req.with_tools(vec![tool]);
        if let Some(config) = config {
            google_req = google_req.with_tool_config(ToolConfig {
                function_calling_config: Some(config),
            });
        }
    }

    Ok(google_req)
}

/// Splits `messages` into the system instruction's parts and the turns of the conversation.
fn convert_messages(
    messages: Vec<ChatCompletionRequestMessage>,
) -> Result<(Vec<Part>, Vec<Content>), OpenAIError> {
    let mut system = Vec::new();
    let mut contents: Vec<Content> = Vec::new();
    // Gemini matches a tool's result to its call by function name, which a tool message lacks.
    let mut functions: HashMap<String, String> = HashMap::new();
    let mut last_was_tool = false;

    for message in messages {
        let is_tool = matches!(message, ChatCompletionRequestMessage::Tool(_));
        match message {
            ChatCompletionRequestMessage::System(msg) => match msg.content {
                ChatCompletionRequestSystemMessageContent::Text(text) => {
                    system.push(text_part(text));
                }
                ChatCompletionRequestSystemMessageContent::Array(parts) => {
                    system.extend(parts.into_iter().map(|part| match part {
                        ChatCompletionRequestSystemMessageContentPart::Text(t) => text_part(t.text),
                    }));
                }
            },
            ChatCompletionRequestMessage::Developer(msg) => match msg.content {
                ChatCompletionRequestDeveloperMessageContent::Text(text) => {
                    system.push(text_part(text));
                }
                ChatCompletionRequestDeveloperMessageContent::Array(parts) => {
                    system.extend(parts.into_iter().map(|part| match part {
                        ChatCompletionRequestDeveloperMessageContentPart::Text(t) => {
                            text_part(t.text)
                        }
                    }));
                }
            },
            ChatCompletionRequestMessage::User(msg) => contents.push(Content {
                role: Some("user".to_string()),
                parts: match msg.content {
                    ChatCompletionRequestUserMessageContent::Text(text) => vec![text_part(text)],
                    ChatCompletionRequestUserMessageContent::Array(parts) => parts
                        .into_iter()
                        .map(convert_user_part)
                        .collect::<Result<_, _>>()?,
                },
            }),
            ChatCompletionRequestMessage::Assistant(msg) => {
                let parts = convert_assistant_message(msg, &mut functions)?;
                if !parts.is_empty() {
                    contents.push(Content {
                        role: Some("model".to_string()),
                        parts,
                    });
                }
            }
            ChatCompletionRequestMessage::Tool(msg) => {
                let text = match msg.content {
                    ChatCompletionRequestToolMessageContent::Text(text) => text,
                    ChatCompletionRequestToolMessageContent::Array(parts) => parts
                        .into_iter()
                        .map(|part| match part {
                            ChatCompletionRequestToolMessageContentPart::Text(t) => t.text,
                        })
                        .collect(),
                };
                let result = serde_json::from_str(&text).unwrap_or(Value::String(text));
                let part = Part::FunctionResponse {
                    function_response: FunctionResponse {
                        name: functions
                            .get(&msg.tool_call_id)
                            .unwrap_or(&msg.tool_call_id)
                            .clone(),
                        id: Some(msg.tool_call_id),
                        response: serde_json::Map::from_iter([("result".to_string(), result)]),
                    },
                    thought_signature: Some(DUMMY_THOUGHT_SIGNATURE.to_string()),
                };
                // Gemini takes the results of one turn's calls together, in one turn.
                match contents.last_mut() {
                    Some(results) if last_was_tool => results.parts.push(part),
                    _ => contents.push(Content {
                        role: Some("user".to_string()),
                        parts: vec![part],
                    }),
                }
            }
            ChatCompletionRequestMessage::Function(_) => {
                return Err(unsupported(
                    "messages",
                    "Gemini models do not take messages with the deprecated role `function`. Send the result as a message with the role `tool`.",
                ));
            }
        }
        last_was_tool = is_tool;
    }

    Ok((system, contents))
}

fn convert_user_part(
    part: ChatCompletionRequestUserMessageContentPart,
) -> Result<Part, OpenAIError> {
    match part {
        ChatCompletionRequestUserMessageContentPart::Text(t) => Ok(text_part(t.text)),
        ChatCompletionRequestUserMessageContentPart::ImageUrl(image) => image
            .image_url
            .url
            .strip_prefix("data:")
            .and_then(|url| url.split_once(";base64,"))
            .map(|(mime_type, data)| Part::InlineData {
                inline_data: Blob {
                    mime_type: mime_type.to_string(),
                    data: data.to_string(),
                },
            })
            .ok_or_else(|| {
                unsupported(
                    "messages",
                    "Gemini models take an image only as a base64 data URL. Send `image_url.url` as `data:image/png;base64,...`.",
                )
            }),
        ChatCompletionRequestUserMessageContentPart::InputAudio(_)
        | ChatCompletionRequestUserMessageContentPart::File(_) => Err(unsupported(
            "messages",
            "Gemini models take only `text` and `image_url` content in a user message.",
        )),
    }
}

/// The parts of the model's turn: its text, then its calls. Records which function each call names.
fn convert_assistant_message(
    msg: ChatCompletionRequestAssistantMessage,
    functions: &mut HashMap<String, String>,
) -> Result<Vec<Part>, OpenAIError> {
    let texts = match msg.content {
        None => Vec::new(),
        Some(ChatCompletionRequestAssistantMessageContent::Text(text)) => vec![text],
        Some(ChatCompletionRequestAssistantMessageContent::Array(parts)) => parts
            .into_iter()
            .map(|part| match part {
                ChatCompletionRequestAssistantMessageContentPart::Text(t) => t.text,
                ChatCompletionRequestAssistantMessageContentPart::Refusal(r) => r.refusal,
            })
            .collect(),
    };
    // Gemini refuses a part with empty text, which OpenAI clients send beside tool calls.
    let mut parts: Vec<Part> = texts
        .into_iter()
        .filter(|text| !text.is_empty())
        .map(text_part)
        .collect();

    for call in msg.tool_calls.unwrap_or_default() {
        let ChatCompletionMessageToolCalls::Function(ChatCompletionMessageToolCall {
            id,
            function: FunctionCall { name, arguments },
        }) = call
        else {
            return Err(unsupported(
                "messages",
                "Gemini models do not take calls of custom tools. Use tools of type `function`.",
            ));
        };
        let args = if arguments.trim().is_empty() {
            serde_json::Map::new()
        } else {
            serde_json::from_str(&arguments).map_err(|e| {
                unsupported(
                    "messages",
                    &format!(
                        "The arguments of the call to the tool `{name}` are not a JSON object: {e}"
                    ),
                )
            })?
        };
        functions.insert(id.clone(), name.clone());
        parts.push(Part::FunctionCall {
            function_call: google_genai::types::FunctionCall {
                id: Some(id),
                name,
                args,
            },
            thought_signature: Some(DUMMY_THOUGHT_SIGNATURE.to_string()),
        });
    }
    Ok(parts)
}

/// The function declarations and which of them the model may or must call, or `None` when the
/// request offers no tools.
fn convert_tools(
    tools: Vec<ChatCompletionTools>,
    tool_choice: Option<ChatCompletionToolChoiceOption>,
) -> Result<Option<(Tool, Option<FunctionCallingConfig>)>, OpenAIError> {
    let mut declarations = tools
        .into_iter()
        .map(|tool| match tool {
            ChatCompletionTools::Function(tool) => Ok(FunctionDeclaration {
                name: tool.function.name,
                description: tool.function.description.unwrap_or_default(),
                parameters_json_schema: tool.function.parameters,
            }),
            ChatCompletionTools::Custom(_) => Err(unsupported(
                "tools",
                "Gemini models do not take custom tools. Use tools of type `function`.",
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if declarations.is_empty() {
        return Ok(None);
    }

    let config = |mode, names| {
        Some(FunctionCallingConfig {
            mode: Some(mode),
            allowed_function_names: names,
        })
    };
    let config = match tool_choice {
        None => None,
        Some(ChatCompletionToolChoiceOption::Mode(ToolChoiceOptions::None)) => {
            config(FunctionCallingMode::None, None)
        }
        Some(ChatCompletionToolChoiceOption::Mode(ToolChoiceOptions::Auto)) => {
            config(FunctionCallingMode::Auto, None)
        }
        Some(ChatCompletionToolChoiceOption::Mode(ToolChoiceOptions::Required)) => {
            config(FunctionCallingMode::Any, None)
        }
        Some(ChatCompletionToolChoiceOption::Function(choice)) => {
            config(FunctionCallingMode::Any, Some(vec![choice.function.name]))
        }
        Some(ChatCompletionToolChoiceOption::AllowedTools(choice)) => {
            let allowed: Vec<&str> = choice
                .allowed_tools
                .tools
                .iter()
                .filter_map(|tool| tool.pointer("/function/name")?.as_str())
                .collect();
            // Gemini takes a list of names only when a call is required, so the tools left out are
            // not offered at all.
            declarations.retain(|declaration| allowed.contains(&declaration.name.as_str()));
            if declarations.is_empty() {
                return Err(unsupported(
                    "tool_choice",
                    "`tool_choice.allowed_tools` names none of the request's tools.",
                ));
            }
            match choice.allowed_tools.mode {
                ToolChoiceAllowedMode::Auto => config(FunctionCallingMode::Auto, None),
                ToolChoiceAllowedMode::Required => config(FunctionCallingMode::Any, None),
            }
        }
        Some(ChatCompletionToolChoiceOption::Custom(_)) => {
            return Err(unsupported(
                "tool_choice",
                "Gemini models do not take custom tools. Use tools of type `function`.",
            ));
        }
    };

    Ok(Some((
        Tool {
            function_declarations: Some(declarations),
        },
        config,
    )))
}

/// What one candidate of a response, or of one chunk of a stream, holds.
#[derive(Default)]
struct Answer {
    content: Option<String>,
    reasoning: Option<String>,
    tool_calls: Vec<ChatCompletionMessageToolCall>,
}

impl Answer {
    /// Reads `content`. A call without an id of its own gets one made of `call_prefix` and its
    /// place among the candidate's calls, of which there have been `calls_before`.
    fn new(content: Content, call_prefix: &str, calls_before: u32) -> Self {
        let mut answer = Self::default();
        let mut next_call = calls_before;
        for part in content.parts {
            match part {
                Part::Text { text, thought } => {
                    let joined = if thought {
                        &mut answer.reasoning
                    } else {
                        &mut answer.content
                    };
                    joined.get_or_insert_default().push_str(&text);
                }
                Part::FunctionCall { function_call, .. } => {
                    answer.tool_calls.push(ChatCompletionMessageToolCall {
                        id: function_call
                            .id
                            .filter(|id| !id.is_empty())
                            .unwrap_or_else(|| format!("{call_prefix}_{next_call}")),
                        function: FunctionCall {
                            name: function_call.name,
                            arguments: Value::Object(function_call.args).to_string(),
                        },
                    });
                    next_call += 1;
                }
                _ => {}
            }
        }
        answer.reasoning = answer.reasoning.filter(|reasoning| !reasoning.is_empty());
        answer
    }
}

/// The candidate's finish reason, or the error it stopped with. `called` says whether it has
/// called a tool.
fn finish_reason(
    reason: Option<GeminiFinishReason>,
    message: Option<&str>,
    called: bool,
) -> Result<Option<FinishReason>, OpenAIError> {
    let Some(reason) = reason else {
        return Ok(None);
    };
    Ok(Some(match reason {
        GeminiFinishReason::MaxTokens | GeminiFinishReason::Continuation => FinishReason::Length,
        GeminiFinishReason::Safety
        | GeminiFinishReason::Recitation
        | GeminiFinishReason::Blocklist
        | GeminiFinishReason::ProhibitedContent
        | GeminiFinishReason::Spii
        | GeminiFinishReason::ModelArmor
        | GeminiFinishReason::ImageSafety
        | GeminiFinishReason::ImageProhibitedContent
        | GeminiFinishReason::ImageRecitation => FinishReason::ContentFilter,
        GeminiFinishReason::MalformedFunctionCall
        | GeminiFinishReason::UnexpectedToolCall
        | GeminiFinishReason::TooManyToolCalls
        | GeminiFinishReason::MalformedResponse => {
            let cause = match reason {
                GeminiFinishReason::MalformedFunctionCall => "it wrote a malformed function call",
                GeminiFinishReason::UnexpectedToolCall => "it called a tool it was not offered",
                GeminiFinishReason::TooManyToolCalls => "it called too many tools in a row",
                _ => "it wrote a malformed response",
            };
            let detail = message.map(|m| format!(" ({m})")).unwrap_or_default();
            return Err(openai_api_error(format!(
                "Gemini did not finish its answer: {cause}{detail}. Send the request again."
            )));
        }
        GeminiFinishReason::Stop
        | GeminiFinishReason::Other
        | GeminiFinishReason::FinishReasonUnspecified
        | GeminiFinishReason::ImageOther
        | GeminiFinishReason::NoImage
        | GeminiFinishReason::Unknown => {
            if called {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            }
        }
    }))
}

/// The error for a prompt that Gemini blocked, which it answers without a candidate.
fn blocked_prompt(feedback: Option<&PromptFeedback>) -> Option<OpenAIError> {
    let feedback = feedback?;
    let reason = feedback.block_reason.as_deref()?;
    let detail = feedback
        .block_reason_message
        .as_deref()
        .map(|message| format!(": {message}"))
        .unwrap_or_default();
    Some(OpenAIError::ApiError(ApiError {
        message: format!("Gemini blocked the prompt ({reason}){detail}"),
        r#type: Some(ApiErrorKind::InvalidRequest.error_type().to_string()),
        param: Some("messages".to_string()),
        code: Some("content_filter".to_string()),
    }))
}

#[expect(clippy::cast_possible_truncation)]
fn unix_seconds() -> Result<u32, OpenAIError> {
    Ok(SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?
        .as_secs() as u32)
}

fn call_prefix(response_id: &str, index: u32) -> String {
    format!("call_{response_id}_{index}")
}

fn convert_google_response_to_openai(
    response: GenerateContentResponse,
    model: &str,
) -> Result<CreateChatCompletionResponse, OpenAIError> {
    if response.candidates.is_empty() {
        return Err(blocked_prompt(response.prompt_feedback.as_ref())
            .unwrap_or_else(|| openai_api_error(NO_ANSWER)));
    }

    let id = response
        .response_id
        .unwrap_or_else(|| "unknown".to_string());
    let choices = (0..)
        .zip(response.candidates)
        .map(|(place, candidate)| {
            let index = candidate.index.unwrap_or(place);
            let answer = Answer::new(candidate.content, &call_prefix(&id, index), 0);
            let finish_reason = finish_reason(
                candidate.finish_reason,
                candidate.finish_message.as_deref(),
                !answer.tool_calls.is_empty(),
            )?;
            if finish_reason.is_none() {
                return Err(openai_api_error(CUT_SHORT));
            }
            Ok(ChatChoice {
                index,
                message: ChatCompletionResponseMessage {
                    reasoning_content: answer.reasoning,
                    role: Role::Assistant,
                    content: answer.content,
                    tool_calls: (!answer.tool_calls.is_empty()).then(|| {
                        answer
                            .tool_calls
                            .into_iter()
                            .map(ChatCompletionMessageToolCalls::Function)
                            .collect()
                    }),
                    annotations: None,
                    function_call: None,
                    refusal: None,
                    audio: None,
                },
                finish_reason,
                logprobs: None,
            })
        })
        .collect::<Result<_, OpenAIError>>()?;

    Ok(CreateChatCompletionResponse {
        id,
        model: model.to_string(),
        usage: response.usage_metadata.as_ref().map(to_completion_usage),
        created: unix_seconds()?,
        choices,
        system_fingerprint: None,
        object: "chat.completion".to_string(),
        service_tier: None,
    })
}

/// What a stream's later chunks depend on from its earlier ones.
#[derive(Default)]
struct StreamState {
    id: String,
    model: String,
    /// How many tools each candidate seen so far has called, by its index.
    calls: HashMap<u32, u32>,
    /// How many candidates the request asked for, and how many have finished.
    requested: u32,
    finished: HashSet<u32>,
    /// The latest usage. Gemini repeats the running usage in every chunk, but Spice counts a request
    /// and its tokens each time a chunk carries it, so it is sent once: with the last candidate's
    /// finish, or else at the end of the stream.
    usage: Option<CompletionUsage>,
    usage_sent: bool,
    failed: bool,
}

impl StreamState {
    fn chunk(
        &self,
        choices: Vec<ChatChoiceStream>,
        usage: Option<CompletionUsage>,
    ) -> Result<CreateChatCompletionStreamResponse, OpenAIError> {
        Ok(CreateChatCompletionStreamResponse {
            id: self.id.clone(),
            model: self.model.clone(),
            usage,
            created: unix_seconds()?,
            choices,
            system_fingerprint: None,
            object: "chat.completion.chunk".to_string(),
            service_tier: None,
        })
    }

    fn convert(
        &mut self,
        response: GenerateContentResponse,
    ) -> Result<Vec<CreateChatCompletionStreamResponse>, OpenAIError> {
        if response.candidates.is_empty()
            && let Some(blocked) = blocked_prompt(response.prompt_feedback.as_ref())
        {
            return Err(blocked);
        }
        if let Some(id) = response.response_id {
            self.id = id;
        } else if self.id.is_empty() {
            self.id = "unknown".to_string();
        }
        if let Some(model) = response.model_version {
            self.model = model;
        }
        let usage = response.usage_metadata.as_ref().map(to_completion_usage);

        let choices = (0..)
            .zip(response.candidates)
            .map(|(place, candidate)| self.convert_candidate(place, candidate))
            .collect::<Result<Vec<_>, _>>()?;
        self.finished.extend(
            choices
                .iter()
                .filter(|choice| choice.finish_reason.is_some())
                .map(|choice| choice.index),
        );
        let all_finished =
            u32::try_from(self.finished.len()).is_ok_and(|finished| finished >= self.requested);
        let final_usage = usage
            .clone()
            .filter(|_| all_finished && !choices.is_empty() && !self.usage_sent);
        self.usage_sent |= final_usage.is_some();
        self.usage = usage.or(self.usage.take());

        if choices.is_empty() {
            return Ok(Vec::new());
        }
        let (first, second) = split_reasoning(self.chunk(choices, final_usage)?);
        Ok(std::iter::once(first).chain(second).collect())
    }

    /// What follows the last event: the usage not sent yet, or an error when an answer is missing or
    /// has no finish reason, which Gemini gives every candidate that stopped.
    fn end(&mut self) -> Result<Vec<CreateChatCompletionStreamResponse>, OpenAIError> {
        if self.failed {
            return Ok(Vec::new());
        }
        if self.calls.is_empty() {
            return Err(openai_api_error(NO_ANSWER));
        }
        if self.finished.len() < self.calls.len() {
            return Err(openai_api_error(CUT_SHORT));
        }
        match self.usage.take().filter(|_| !self.usage_sent) {
            Some(usage) => Ok(vec![self.chunk(Vec::new(), Some(usage))?]),
            None => Ok(Vec::new()),
        }
    }

    fn convert_candidate(
        &mut self,
        place: u32,
        candidate: Candidate,
    ) -> Result<ChatChoiceStream, OpenAIError> {
        let index = candidate.index.unwrap_or(place);
        let calls = self.calls.entry(index).or_default();
        let answer = Answer::new(candidate.content, &call_prefix(&self.id, index), *calls);
        let tool_calls: Vec<_> = answer
            .tool_calls
            .into_iter()
            .map(|call| {
                let chunk = ChatCompletionMessageToolCallChunk {
                    index: *calls,
                    id: Some(call.id),
                    r#type: Some(FunctionType::Function),
                    function: Some(FunctionCallStream {
                        name: Some(call.function.name),
                        arguments: Some(call.function.arguments),
                    }),
                };
                *calls += 1;
                chunk
            })
            .collect();
        let finish_reason = finish_reason(
            candidate.finish_reason,
            candidate.finish_message.as_deref(),
            *calls > 0,
        )?;

        Ok(ChatChoiceStream {
            index,
            delta: ChatCompletionStreamResponseDelta {
                reasoning_content: answer.reasoning,
                role: Some(Role::Assistant),
                content: answer.content,
                tool_calls: (!tool_calls.is_empty()).then_some(tool_calls),
                function_call: None,
                refusal: None,
            },
            finish_reason,
            logprobs: None,
        })
    }
}

fn convert_google_stream_to_openai(
    stream: Pin<Box<dyn Stream<Item = google_genai::Result<GenerateContentResponse>> + Send>>,
    candidates: u32,
) -> impl Stream<Item = Result<CreateChatCompletionStreamResponse, OpenAIError>> {
    let state = StreamState {
        requested: candidates,
        ..StreamState::default()
    };
    stream
        .map(Some)
        .chain(futures::stream::iter([None]))
        .scan(state, |state, item| {
            let chunks = match item {
                Some(Ok(response)) => state.convert(response),
                Some(Err(e)) => Err(openai_error(e)),
                None => state.end(),
            };
            let chunks: Vec<Result<_, OpenAIError>> = match chunks {
                Ok(chunks) => chunks.into_iter().map(Ok).collect(),
                Err(e) => {
                    state.failed = true;
                    vec![Err(e)]
                }
            };
            futures::future::ready(Some(futures::stream::iter(chunks)))
        })
        .flatten()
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
        .expect("the request converts")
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
            Ok(serde_json::from_value(json!({
                "candidates": [{
                    "content": {"role": "model", "parts": [{"text": " = 42"}]},
                    "finishReason": "STOP"
                }]
            }))
            .expect("the last chunk")),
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
            convert_google_stream_to_openai(Box::pin(futures::stream::iter(chunks)), 1)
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
        assert_ne!(reasoning, "");
        assert_eq!(streamed_reasoning, reasoning);
        assert_eq!(Some(streamed_content.as_str()), message.content.as_deref());
    }

    #[test]
    fn a_reply_without_thoughts_has_no_reasoning_content() {
        let response: GenerateContentResponse = serde_json::from_value(serde_json::json!({
            "candidates": [{
                "content": {"role": "model", "parts": [{"text": "42"}]},
                "finishReason": "STOP"
            }]
        }))
        .expect("a response");
        let response = convert_google_response_to_openai(response, "gemini-2.5-flash")
            .expect("the response converts");
        assert_eq!(response.choices[0].message.reasoning_content, None);
        assert_eq!(response.choices[0].message.content.as_deref(), Some("42"));
    }
}
