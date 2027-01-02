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

//! The chat-completion contract.
//!
//! A chat model answers a completion request, optionally streaming. Implemented by
//! provider crates; called by the runtime's `/v1/chat` endpoint, NSQL, the tool loop and
//! search — none of which name a provider.

use std::pin::Pin;

use async_openai::{
    error::{ApiError, OpenAIError, StreamError},
    types::chat::{
        ChatChoice, ChatCompletionRequestAssistantMessage,
        ChatCompletionRequestAssistantMessageContent, ChatCompletionRequestDeveloperMessage,
        ChatCompletionRequestDeveloperMessageContent,
        ChatCompletionRequestDeveloperMessageContentPart, ChatCompletionRequestFunctionMessage,
        ChatCompletionRequestMessage, ChatCompletionRequestSystemMessage,
        ChatCompletionRequestToolMessage, ChatCompletionRequestUserMessage,
        ChatCompletionRequestUserMessageArgs, ChatCompletionRequestUserMessageContent,
        ChatCompletionResponseMessage, ChatCompletionResponseStream, CreateChatCompletionRequest,
        CreateChatCompletionRequestArgs, CreateChatCompletionResponse, Role,
    },
};
use async_stream::stream;
use async_trait::async_trait;
use futures::Stream;
use snafu::Snafu;
use spicepod::component::model::ModelSource;
use tracing_futures::Instrument;

use crate::streaming_utils::generate_stream_id;

pub mod model_info;
pub mod streaming_utils;
pub mod wire;

#[derive(Debug, Snafu)]
// Selectors are `pub`: provider crates construct e.g. `FailedToRunModelSnafu` across the
// crate boundary, which the in-crate definition never had to allow.
#[snafu(visibility(pub))]
pub enum Error {
    /// The provider's error can quote the request URL, built from the model's `endpoint`,
    /// so URL credentials are removed from it: the message is logged and reported by
    /// `/v1/models`.
    #[snafu(display(
        "Failed to check the status of the model. An error occurred: {} Verify the model configuration.",
        redact::redact_message_credentials(&source.to_string())
    ))]
    HealthCheckError {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to run the model. An error occurred: {source} Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    FailedToRunModel {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to find the Local model at '{expected_path}'. Verify the model exists, and try again."
    ))]
    LocalModelNotFound { expected_path: String },

    #[snafu(display(
        "Failed to find the Local model config at '{expected_path}'. Verify the model config exists, and try again."
    ))]
    LocalModelConfigNotFound { expected_path: String },

    #[snafu(display(
        "Failed to find the Local tokenizer at '{expected_path}'. Verify the tokenizer exists, and try again."
    ))]
    LocalTokenizerNotFound { expected_path: String },

    /// A `file:` model names no weights: its folder and its `files` hold none. The weights can
    /// still arrive, for example on a volume filled after Spice starts, so it is not a
    /// configuration error, and the load is retried.
    #[snafu(display(
        "Found no model weights at '{path}'. Point `from` at a `.gguf` or `.safetensors` file, or at a folder that holds one. See: https://spiceai.org/docs/components/models/filesystem"
    ))]
    LocalWeightsNotFound { path: String },

    /// The weights of a `file:` model need another file, and neither its folder nor its `files`
    /// hold one. Retried, as [`Error::LocalWeightsNotFound`] is.
    #[snafu(display(
        "The model weights '{weights}' need a `{file}`, and the model has none. Put `{file}` beside the weights and point `from` at their folder, or list it in the model's `files`. See: https://spiceai.org/docs/components/models/filesystem"
    ))]
    LocalModelFileNotProvided { weights: String, file: &'static str },

    #[snafu(display(
        "Failed to load the model. An error occurred: {source} Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    FailedToLoadModel {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Loading the model would take more memory than its devices have free. Memory can be freed
    /// while Spice runs, so it is not a configuration error, and the load is retried.
    #[snafu(display(
        "The model needs more memory than is available. Free memory, run Spice on a machine with more, or use a smaller model, such as a GGUF quantization of this one. See: https://spiceai.org/docs/components/models"
    ))]
    ModelDoesNotFitMemory {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The model's provider refused, or could not be reached for, the exchange that gives the
    /// model its access token. The source names the provider, its reason and where to look, so it
    /// is the whole message.
    #[snafu(display("{source}"))]
    FailedToAuthenticate {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Downloading the model's files failed. The source names the file, the repository, the
    /// cause and the fix, so it is the whole message.
    #[snafu(display("{source}"))]
    FailedToDownloadModel {
        source: Box<dyn std::error::Error + Send + Sync>,
        /// Whether only a Spicepod change clears it (see [`Error::is_configuration_error`]).
        configuration: bool,
    },

    #[snafu(display(
        "Unsupported value for `model_type` parameter. {source}  Verify the `model_type` parameter, and try again"
    ))]
    UnsupportedModelType {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Architecture '{architecture}' in {file} is not supported by this Spice release. Upgrade Spice, or use a GGUF of a supported architecture: https://spiceai.org/docs/components/models#gguf-architectures"
    ))]
    UnsupportedArchitecture { architecture: String, file: String },

    #[snafu(display(
        "The specified model identifier '{model}' is not valid for the source '{model_source}'. Verify the model exists, and try again."
    ))]
    ModelNotFound { model: String, model_source: String },

    #[snafu(display(
        "A model identifier must be provided for source '{model_source}' via `from: {model_source}:<model_id>`"
    ))]
    ModelNotProvided { model_source: String },

    #[snafu(display(
        "Failed to load model tokenizer. An error occurred: {source} Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    FailedToLoadTokenizer {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// `from` is shown without the credentials a URL in it can carry: the message is logged
    /// and reported by `/v1/models`. It is redacted as a whole source, so a secret with a
    /// space in it goes too.
    #[snafu(display(
        "An unsupported model source was specified in the 'from' parameter: '{}'. Specify a valid source, like 'openai', and try again. For details, visit: https://spiceai.org/docs/components/models",
        redact::redact_source_credentials(from)
    ))]
    UnknownModelSource { from: String },

    #[snafu(display(
        "The specified model, '{from}', does not support executing the task '{task}'. Select a different model or task, and try again."
    ))]
    UnsupportedTaskForModel { from: String, task: String },

    #[snafu(display(
        "Model '{model}' is a decision model and does not support chat completions. Use POST /v1/decisions, or the SQL decision functions such as ai_if, instead. See: https://spiceai.org/docs/components/models"
    ))]
    EvaluateOnlyModel { model: String },

    #[snafu(display("Invalid value for parameter {param}. {message}"))]
    InvalidParamValueError { param: String, message: String },

    #[snafu(display(
        "Model '{model}' sets params.{param}, but spiced is running in cluster mode, where the scheduler assigns ranks. Remove distributed_backend, node_rank, nodes, and head_url from '{model}'."
    ))]
    ClusterAssignsRanks { model: String, param: &'static str },

    #[snafu(display("Expected `param.{param_key}`, but it was not provided"))]
    MissingParamError { param_key: &'static str },

    #[snafu(display(
        "Failed to find weights for the model. Expected tensors with a file extension of: {extensions}. Verify the model is correctly configured, and try again."
    ))]
    ModelMissingWeights { extensions: String },

    #[snafu(display(
        "Failed to load a file specified for the model. Could not find the file: {file_url}. Verify the `files` parameters for the model, and try again."
    ))]
    ModelFileMissing { file_url: String },

    #[snafu(display(
        "Refusing to load model weight file '{path}': '.{extension}' is a Python pickle format \
         that executes arbitrary code on load (CVE-class: untrusted pickle deserialization → RCE). \
         Convert the model to `.safetensors` or `.gguf`, or set `params.trust_pickle: true` if the \
         file source is fully trusted."
    ))]
    UnsafePickleWeight { path: String, extension: String },

    #[snafu(display(
        "Invalid parameters for model '{model}': {source} Verify the model parameters, and try again."
    ))]
    ModelParameterFailed {
        model: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Model '{from}' does not support the OpenAI Responses API. Change the model provider to 'openai' to use the Responses API or use the Chat Completions API."
    ))]
    ResponsesNotSupported { from: ModelSource },

    #[snafu(display(
        "The tool '{tool}' was not found. Verify the Spicepod configuration, and view the tools documentation at https://spiceai.org/docs/components/tools"
    ))]
    ToolNotFound { tool: String },

    #[snafu(display(
        "Model '{model}' is split across nodes over connections that are neither authenticated nor encrypted, so it loads only when spiced runs with `--allow-insecure-connections`. Start spiced with `--allow-insecure-connections` on every node in `nodes`, and only on a trusted private network: any host that reaches a node can read and change what the nodes send each other, and with llama.cpp, use the node's GPU."
    ))]
    InsecureConnectionsNotAllowed { model: String },

    /// A model split across nodes that each load its weights named no quantization in `files`,
    /// and the Hub's listing was not read, so this node chose among what its own cache holds.
    /// `reason` says why only the cache was read, as a clause, and `pinned` is the `files`
    /// entries that load `quantization`.
    #[snafu(display(
        "Model '{model}' is split across nodes by mistral.rs, which has each node load the weights itself, and {reason}, so this node chose quantization {quantization} among what its Hugging Face cache holds, and another node's cache need not hold the same. Name the quantization in the model's `files`, so that every node loads the same quantization: `files: [{pinned}]`. See: https://spiceai.org/docs/components/models/huggingface"
    ))]
    SplitModelChoseFromCache {
        model: String,
        quantization: String,
        pinned: String,
        reason: String,
        /// Whether a retry cannot clear it: `HF_HUB_OFFLINE` or `TRANSFORMERS_OFFLINE` is set,
        /// so only the `files` it names or a restart without them can. With the Hub out of reach
        /// instead, a later load can read its listing.
        configuration: bool,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether the error is a mistake in the model's Spicepod configuration, or in how spiced
    /// was started, which only a change to either can clear. A refusal from the provider is not
    /// one: a missing model, a bad key or an exhausted quota can be fixed on the provider's side.
    #[must_use]
    pub fn is_configuration_error(&self) -> bool {
        match self {
            Self::LocalModelNotFound { .. }
            | Self::LocalModelConfigNotFound { .. }
            | Self::LocalTokenizerNotFound { .. }
            | Self::UnsupportedModelType { .. }
            | Self::UnsupportedArchitecture { .. }
            | Self::ModelNotProvided { .. }
            | Self::UnknownModelSource { .. }
            | Self::UnsupportedTaskForModel { .. }
            | Self::EvaluateOnlyModel { .. }
            | Self::InvalidParamValueError { .. }
            | Self::ClusterAssignsRanks { .. }
            | Self::MissingParamError { .. }
            | Self::ModelMissingWeights { .. }
            | Self::UnsafePickleWeight { .. }
            | Self::ModelParameterFailed { .. }
            | Self::ResponsesNotSupported { .. }
            // Only restarting spiced with `--allow-insecure-connections` clears it.
            | Self::InsecureConnectionsNotAllowed { .. } => true,
            Self::FailedToDownloadModel { configuration, .. }
            | Self::SplitModelChoseFromCache { configuration, .. } => *configuration,
            // A loader can wrap a configuration error, such as rejected pickle weights.
            Self::FailedToLoadModel { source } => source
                .downcast_ref::<Self>()
                .is_some_and(Self::is_configuration_error),
            Self::HealthCheckError { .. }
            | Self::LocalWeightsNotFound { .. }
            | Self::LocalModelFileNotProvided { .. }
            | Self::ModelDoesNotFitMemory { .. }
            | Self::FailedToRunModel { .. }
            | Self::ModelNotFound { .. }
            | Self::FailedToLoadTokenizer { .. }
            | Self::ModelFileMissing { .. }
            | Self::FailedToAuthenticate { .. }
            | Self::ToolNotFound { .. } => false,
        }
    }
}

/// The kind of failure a provider's [`ApiError`] reports.
///
/// Providers put the kind in either field: `OpenAI` sends `type: invalid_request_error`
/// with a more specific `code` such as `missing_required_parameter` or `invalid_api_key`,
/// and Anthropic sends a `type` alone. `code` is the more specific of the two, so it is
/// read first, and `type` only when `code` names no kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiErrorKind {
    /// The request was refused as invalid.
    InvalidRequest,
    /// The provider did not accept the model's credentials.
    Authentication,
    /// The credentials were accepted but may not do what was asked.
    PermissionDenied,
    /// The requested resource, for example a model or a stored response, does not exist.
    NotFound,
    /// The provider is throttling requests.
    RateLimited,
    /// The account has no quota left.
    InsufficientQuota,
    /// The model cannot serve requests now, for example while it loads; a later request may.
    Unavailable,
}

impl ApiErrorKind {
    /// The kind `error` reports, or `None` when neither its `code` nor its `type` names one.
    #[must_use]
    pub fn of(error: &ApiError) -> Option<Self> {
        Self::named(error.code.as_deref()).or_else(|| Self::named(error.r#type.as_deref()))
    }

    /// The error `type` that [`Self::of`] reads back as `self`, for a provider whose own
    /// errors do not have the `OpenAI` shape.
    #[must_use]
    pub fn error_type(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request_error",
            Self::Authentication => "authentication_error",
            Self::PermissionDenied => "permission_error",
            Self::NotFound => "not_found_error",
            Self::RateLimited => "rate_limit_error",
            Self::InsufficientQuota => "insufficient_quota",
            Self::Unavailable => "service_unavailable",
        }
    }

    fn named(name: Option<&str>) -> Option<Self> {
        match name? {
            "invalid_request_error" => Some(Self::InvalidRequest),
            "invalid_api_key" | "authentication_error" => Some(Self::Authentication),
            "permission_error" => Some(Self::PermissionDenied),
            "not_found_error" => Some(Self::NotFound),
            "rate_limit_exceeded" | "rate_limit_error" => Some(Self::RateLimited),
            "insufficient_quota" => Some(Self::InsufficientQuota),
            "service_unavailable" => Some(Self::Unavailable),
            _ => None,
        }
    }
}

const ANSWER_CUT_SHORT: &str =
    "the connection to the model's endpoint failed before its answer was complete";
const UNREADABLE_ANSWER: &str = "the model's endpoint sent a response that Spice could not read";

/// What a client is told when `model`'s endpoint gave no answer to pass on, or `None` when
/// `error` is not such a failure.
///
/// The error's own text can name the endpoint's address or quote its response, which a client
/// of this runtime may not know, so the message leaves it out. `runtime.task_history` has it.
#[must_use]
pub fn endpoint_failure_message(model: &str, error: &OpenAIError) -> Option<String> {
    let cause = match error {
        OpenAIError::Reqwest(e) if e.is_timeout() => "the model's endpoint did not answer in time",
        OpenAIError::Reqwest(e) if e.is_connect() => "Spice could not reach the model's endpoint",
        OpenAIError::Reqwest(_) => ANSWER_CUT_SHORT,
        OpenAIError::JSONDeserialize(..) => UNREADABLE_ANSWER,
        OpenAIError::StreamError(e) => match **e {
            StreamError::EventStream(_) => ANSWER_CUT_SHORT,
            StreamError::UnknownEvent(_) => UNREADABLE_ANSWER,
        },
        _ => return None,
    };
    Some(format!(
        "Failed to run model '{model}': {cause}. Check that the endpoint is running and that Spice can reach it, then try again. See: https://spiceai.org/docs/components/models"
    ))
}

#[derive(Default)]
pub struct QueryGenerationContext {
    pub failed_attempts: Vec<FailedAttempt>,
}

pub struct FailedAttempt {
    pub attempted_query: String,
    pub error_message: String,
}

impl FailedAttempt {
    #[must_use]
    pub fn new(attempted_query: String, error_message: String) -> Self {
        Self {
            attempted_query,
            error_message,
        }
    }
}

/// Additional methods (beyond [`Chat`]), whereby a model can provide improved results for SQL code generation.
pub trait SqlGeneration: Sync + Send {
    /// Builds the completion request that asks the model for SQL.
    ///
    /// # Errors
    ///
    /// Returns [`OpenAIError`] when the request cannot be constructed.
    fn create_request_for_query(
        &self,
        model_id: &str,
        query: &str,
        context: &QueryGenerationContext,
    ) -> Result<CreateChatCompletionRequest, OpenAIError>;

    /// Extracts the generated SQL from the model's response, or `None` when it produced
    /// nothing usable.
    ///
    /// # Errors
    ///
    /// Returns [`OpenAIError`] when the response cannot be read.
    fn parse_response(
        &self,
        resp: CreateChatCompletionResponse,
    ) -> Result<Option<String>, OpenAIError>;
}

/// Convert a structured [`ChatCompletionRequestMessage`] to a basic string. Useful for basic
/// [`Chat::run`] but reduces optional configuration provided by callers.
#[must_use]
pub fn message_to_content(message: &ChatCompletionRequestMessage) -> String {
    match message {
        ChatCompletionRequestMessage::User(ChatCompletionRequestUserMessage {
            content, ..
        }) => match content {
            ChatCompletionRequestUserMessageContent::Text(text) => text.clone(),
            ChatCompletionRequestUserMessageContent::Array(array) => {
                let x: Vec<_> = array
                    .iter()
                    .map(|p| match p {
                        async_openai::types::chat::ChatCompletionRequestUserMessageContentPart::Text(t) => {
                            t.text.clone()
                        }
                        async_openai::types::chat::ChatCompletionRequestUserMessageContentPart::ImageUrl(
                            i,
                        ) => i.image_url.url.clone(),
                        async_openai::types::chat::ChatCompletionRequestUserMessageContentPart::InputAudio(
                            a
                        ) => a.input_audio.data.clone(),
                        async_openai::types::chat::ChatCompletionRequestUserMessageContentPart::File(
                            f
                        ) => serde_json::to_string(&f.file).unwrap_or_default(),
                    })
                    .collect();
                x.join("\n")
            }
        },
        ChatCompletionRequestMessage::System(ChatCompletionRequestSystemMessage {
            content,
            ..
        }) => match content {
            async_openai::types::chat::ChatCompletionRequestSystemMessageContent::Text(t) => {
                t.clone()
            }
            async_openai::types::chat::ChatCompletionRequestSystemMessageContent::Array(parts) => {
                let x: Vec<_> = parts
                    .iter()
                    .map(|p| match p {
                        async_openai::types::chat::ChatCompletionRequestSystemMessageContentPart::Text(t) => {
                            t.text.clone()
                        }
                    })
                    .collect();
                x.join("\n")
            }
        },
        ChatCompletionRequestMessage::Tool(ChatCompletionRequestToolMessage {
            content, ..
        }) => match content {
            async_openai::types::chat::ChatCompletionRequestToolMessageContent::Text(t) => {
                t.clone()
            }
            async_openai::types::chat::ChatCompletionRequestToolMessageContent::Array(parts) => {
                let x: Vec<_> = parts
                    .iter()
                    .map(|p| match p {
                        async_openai::types::chat::ChatCompletionRequestToolMessageContentPart::Text(
                            t,
                        ) => t.text.clone(),
                    })
                    .collect();
                x.join("\n")
            }
        },
        ChatCompletionRequestMessage::Assistant(ChatCompletionRequestAssistantMessage {
            content,
            ..
        }) => match content {
            Some(ChatCompletionRequestAssistantMessageContent::Text(s)) => s.clone(),
            Some(ChatCompletionRequestAssistantMessageContent::Array(parts)) => {
                let x: Vec<_> = parts
                        .iter()
                        .map(|p| match p {
                            async_openai::types::chat::ChatCompletionRequestAssistantMessageContentPart::Text(t) => {
                                t.text.clone()
                            }
                            async_openai::types::chat::ChatCompletionRequestAssistantMessageContentPart::Refusal(i) => {
                                i.refusal.clone()
                            }
                        })
                        .collect();
                x.join("\n")
            }
            // An assistant turn with no textual content is protocol-valid: it is how a
            // client replays a tool call in conversation history, carrying `tool_calls`
            // and no prose. It therefore arrives from request input, and aborting the
            // task on it takes down a request a caller is entitled to make. Empty text
            // is what this conversion means for such a turn — it is lossy by contract
            // and discards the tool metadata of every other arm too — and it is what
            // the `Function` arm below already answers for a missing body.
            None => String::new(),
        },
        ChatCompletionRequestMessage::Function(ChatCompletionRequestFunctionMessage {
            content,
            ..
        }) => content.clone().unwrap_or_default(),
        ChatCompletionRequestMessage::Developer(ChatCompletionRequestDeveloperMessage {
            content,
            ..
        }) => match content {
            ChatCompletionRequestDeveloperMessageContent::Text(t) => t.clone(),
            ChatCompletionRequestDeveloperMessageContent::Array(parts) => {
                let x: Vec<_> = parts
                    .iter()
                    .map(|p| {
                        let ChatCompletionRequestDeveloperMessageContentPart::Text(t) = p;
                        t.text.clone()
                    })
                    .collect();
                x.join("\n")
            }
        },
    }
}

#[async_trait]
pub trait Chat: Sync + Send {
    fn as_sql(&self) -> Option<&dyn SqlGeneration>;
    async fn run(&self, prompt: String) -> Result<Option<String>> {
        // Deliberately not instrumented: the call inherits the caller's span, and adding
        // an explicit `.instrument(Span::current())` here nests a second span that breaks
        // propagation to the parent rather than preserving it.
        self.chat_request(
            CreateChatCompletionRequestArgs::default()
                .messages(vec![
                    ChatCompletionRequestUserMessageArgs::default()
                        .content(prompt)
                        .build()
                        .map_err(|e| Error::FailedToRunModel {
                            source: Box::new(e),
                        })?
                        .into(),
                ])
                .build()
                .map_err(|e| Error::FailedToRunModel {
                    source: Box::new(e),
                })?,
        )
        .await
        .map_err(|e| Error::FailedToRunModel {
            source: Box::new(e),
        })
        .map(|resp| {
            resp.choices
                .into_iter()
                .next()
                .and_then(|c| c.message.content)
        })
    }

    /// A basic health check to ensure the model can process future [`Self::run`]
    /// requests. Default implementation is a basic call to [`Self::run`].
    async fn health(&self) -> Result<()> {
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "health", input = "health");

        if let Err(e) = self
            .chat_request(CreateChatCompletionRequest {
                // Cannot be set too low. Some providers will error if it cannot complete in < `max_completion_tokens`.
                max_completion_tokens: Some(100),
                messages: vec![ChatCompletionRequestMessage::User(
                    ChatCompletionRequestUserMessage {
                        name: None,
                        content: ChatCompletionRequestUserMessageContent::Text("ping.".to_string()),
                    },
                )],
                ..Default::default()
            })
            .instrument(span.clone())
            .await
        {
            tracing::error!(target: "task_history", parent: &span, "{e}");
            return Err(Error::HealthCheckError {
                source: Box::new(e),
            });
        }
        Ok(())
    }

    async fn stream<'a>(
        &self,
        prompt: String,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Option<String>>> + Send>>> {
        let resp = self.run(prompt).await;
        Ok(Box::pin(stream! { yield resp }))
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        let model_id = req.model.clone();
        let prompt = req
            .messages
            .iter()
            .map(message_to_content)
            .collect::<Vec<String>>()
            .join("\n");

        // `stream()` inherits the caller's span; instrumenting it here would interfere
        // with propagation to the parent rather than adding context.
        let stream = self.stream(prompt).await.map_err(|e| {
            OpenAIError::ApiError(ApiError {
                message: e.to_string(),
                r#type: None,
                param: None,
                code: None,
            })
        })?;

        Ok(crate::streaming_utils::string_stream_to_chat_stream(
            model_id, stream,
        ))
    }

    /// An OpenAI-compatible interface for the `v1/chat/completion` `Chat` trait. If not implemented, the default
    /// implementation will be constructed based on the trait's [`run`] method.
    #[expect(deprecated)]
    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let model_id = req.model.clone();
        let prompt = req
            .messages
            .iter()
            .map(message_to_content)
            .collect::<Vec<String>>()
            .join("\n");

        // `run()` inherits the caller's span; instrumenting it here would interfere with
        // propagation to the parent rather than adding context.
        let choices: Vec<ChatChoice> = match self.run(prompt).await.map_err(|e| {
            OpenAIError::ApiError(ApiError {
                message: e.to_string(),
                r#type: None,
                param: None,
                code: None,
            })
        })? {
            Some(resp) => vec![ChatChoice {
                message: ChatCompletionResponseMessage {
                    reasoning_content: None,
                    content: Some(resp),
                    tool_calls: None,
                    role: Role::System,
                    audio: None,
                    function_call: None,
                    refusal: None,
                    annotations: None,
                },
                index: 0,
                finish_reason: None,
                logprobs: None,
            }],
            None => vec![],
        };

        Ok(CreateChatCompletionResponse {
            id: generate_stream_id(&model_id),
            choices,
            model: model_id,
            created: 0,
            system_fingerprint: None,
            object: "list".to_string(),
            usage: None,
            service_tier: None,
        })
    }

    /// The model's token limits, as far as it reports them: a local model's context size,
    /// or what a hosted model's provider reports in its model metadata. Each limit is `None`
    /// when it is not known — never an estimate, since a client sizes its context management
    /// and its answers by them.
    ///
    /// Asked when the model loads and each time `/v1/models` lists it. A hosted model reads
    /// its provider's model metadata once per endpoint and keeps it, so only the first call
    /// may wait on the provider.
    ///
    /// A type that wraps another `Chat` must forward this to the model it wraps: the default
    /// answers no limits, which would hide the inner model's.
    async fn token_limits(&self) -> TokenLimits {
        TokenLimits::default()
    }
}

/// A model's token limits. Each is `None` when the model or its provider does not report it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TokenLimits {
    /// The most tokens one request can hold, prompt and answer together.
    pub context_window: Option<u64>,
    /// The most tokens one answer can hold, where the provider or engine enforces such a
    /// cap. Never derived from the context window.
    pub max_output_tokens: Option<u64>,
}

#[cfg(test)]
mod tests {
    use async_openai::types::chat::{
        ChatCompletionMessageToolCall, ChatCompletionMessageToolCalls,
        ChatCompletionRequestAssistantMessage, ChatCompletionRequestAssistantMessageContent,
        ChatCompletionRequestMessage, ChatCompletionRequestUserMessage,
        ChatCompletionRequestUserMessageContent, CreateChatCompletionRequest, FunctionCall,
    };

    use super::{ApiErrorKind, Chat, Error, Result, SqlGeneration, message_to_content};
    use async_openai::error::ApiError;

    /// A provider error quoting the request URL keeps the URL, without its credentials, and
    /// the `)` that closes it.
    #[test]
    fn health_check_message_leaves_out_url_credentials() {
        let error = Error::HealthCheckError {
            source: "http error: error sending request for url (http://127.0.0.1:1/v1?api_key=abc123/chat/completions)".into(),
        };
        assert_eq!(
            error.to_string(),
            "Failed to check the status of the model. An error occurred: http error: error sending request for url (http://127.0.0.1:1/v1?api_key=***) Verify the model configuration."
        );
    }

    /// The message is logged and reported by `/v1/models`, so a credential in the URL a
    /// model's `from` names stays out of it, and the rest of the source stays in.
    #[test]
    fn unknown_model_source_message_leaves_out_url_credentials() {
        let error = Error::UnknownModelSource {
            from: "https://alice:hunter2@models.example.com/v1?api_key=abc123&region=us"
                .to_string(),
        };
        assert_eq!(
            error.to_string(),
            "An unsupported model source was specified in the 'from' parameter: 'https://models.example.com/v1?api_key=***&region=us'. Specify a valid source, like 'openai', and try again. For details, visit: https://spiceai.org/docs/components/models"
        );
    }

    /// `from` is a whole source, so the URL in it runs to its end: a password, token or
    /// query value with a space in it stays out of the message, after a connector prefix
    /// too.
    #[test]
    fn unknown_model_source_message_leaves_out_credentials_with_spaces() {
        let cases = [
            (
                "openai:https://alice:MY PASSWORD@models.example.invalid/v1",
                "openai:https://models.example.invalid/v1",
            ),
            (
                "custom:https://models.example.invalid/v1?api_key=MY KEY&region=us",
                "custom:https://models.example.invalid/v1?api_key=***&region=us",
            ),
            (
                "https://MY TOKEN@models.example.invalid/v1",
                "https://models.example.invalid/v1",
            ),
        ];
        let messages: Vec<String> = cases
            .iter()
            .map(|(from, _)| {
                Error::UnknownModelSource {
                    from: (*from).to_string(),
                }
                .to_string()
            })
            .collect();
        let expected: Vec<String> = cases
            .iter()
            .map(|(_, shown)| {
                format!(
                    "An unsupported model source was specified in the 'from' parameter: '{shown}'. Specify a valid source, like 'openai', and try again. For details, visit: https://spiceai.org/docs/components/models"
                )
            })
            .collect();
        assert_eq!(messages, expected);
    }

    #[test]
    fn each_error_type_reads_back_as_its_kind() {
        for kind in [
            ApiErrorKind::InvalidRequest,
            ApiErrorKind::Authentication,
            ApiErrorKind::PermissionDenied,
            ApiErrorKind::NotFound,
            ApiErrorKind::RateLimited,
            ApiErrorKind::InsufficientQuota,
            ApiErrorKind::Unavailable,
        ] {
            let error = ApiError {
                message: String::new(),
                r#type: Some(kind.error_type().to_string()),
                param: None,
                code: None,
            };
            assert_eq!(ApiErrorKind::of(&error), Some(kind));
        }
    }

    /// A tool-call-only assistant turn, in the shape a client replays one.
    #[expect(deprecated)]
    fn assistant_tool_call_turn() -> ChatCompletionRequestMessage {
        ChatCompletionRequestMessage::Assistant(ChatCompletionRequestAssistantMessage {
            content: None,
            refusal: None,
            name: None,
            audio: None,
            reasoning_content: None,
            tool_calls: Some(vec![ChatCompletionMessageToolCalls::Function(
                ChatCompletionMessageToolCall {
                    id: "call_123".to_string(),
                    function: FunctionCall {
                        name: "lookup".to_string(),
                        arguments: r#"{"q":"spice"}"#.to_string(),
                    },
                },
            )]),
            function_call: None,
        })
    }

    fn user_turn(text: &str) -> ChatCompletionRequestMessage {
        ChatCompletionRequestMessage::User(ChatCompletionRequestUserMessage {
            name: None,
            content: ChatCompletionRequestUserMessageContent::Text(text.to_string()),
        })
    }

    /// Regression test for #13207.
    #[test]
    fn an_assistant_turn_carrying_only_tool_calls_flattens_to_empty_text() {
        assert_eq!(
            message_to_content(&assistant_tool_call_turn()),
            "",
            "a tool-call-only assistant turn has no textual content to contribute"
        );
    }

    /// The assistant arms that carry text answer with it, so the content-less
    /// case above is the only assistant turn that flattens to nothing - the
    /// `Function` arm separately defaults a missing body to empty text.
    #[test]
    #[expect(deprecated)]
    fn an_assistant_turn_that_carries_text_still_answers_with_it() {
        let spoken =
            ChatCompletionRequestMessage::Assistant(ChatCompletionRequestAssistantMessage {
                content: Some(ChatCompletionRequestAssistantMessageContent::Text(
                    "the answer is 4".to_string(),
                )),
                refusal: None,
                name: None,
                audio: None,
                reasoning_content: None,
                tool_calls: None,
                function_call: None,
            });
        assert_eq!(message_to_content(&spoken), "the answer is 4");
    }

    /// Captures the prompt the default `chat_request` body flattens: it maps every
    /// message through `message_to_content` before a provider sees one.
    #[derive(Default)]
    struct PromptCapturingChat {
        seen: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl Chat for PromptCapturingChat {
        fn as_sql(&self) -> Option<&dyn SqlGeneration> {
            None
        }

        async fn run(&self, prompt: String) -> Result<Option<String>> {
            self.seen
                .lock()
                .expect("prompt capture was poisoned")
                .push(prompt.clone());
            Ok(Some(prompt))
        }
    }

    /// Regression test for #13207, through the production path: `chat_request`
    /// flattens every message before a provider sees one, so asserting on the
    /// flattened prompt covers the converter *and* its caller.
    #[tokio::test]
    async fn a_request_replaying_a_tool_call_completes_instead_of_panicking() {
        let chat = PromptCapturingChat::default();
        let response = chat
            .chat_request(CreateChatCompletionRequest {
                messages: vec![
                    user_turn("what is 2 + 2"),
                    assistant_tool_call_turn(),
                    user_turn("thanks"),
                ],
                ..Default::default()
            })
            .await
            .expect("a replayed tool call is protocol-valid and must not fail the request");

        // The tool-call turn contributes an empty line between the two it sits between.
        let flattened = "what is 2 + 2\n\nthanks";

        let seen = chat.seen.lock().expect("prompt capture was poisoned");
        assert_eq!(
            seen.as_slice(),
            [flattened],
            "every message reaches the provider as one flattened prompt"
        );
        assert_eq!(
            response
                .choices
                .first()
                .and_then(|choice| choice.message.content.as_deref()),
            Some(flattened),
        );
    }

    /// The only place this wording lives; `/v1/chat/completions` renders this variant
    /// rather than composing its own sentence.
    #[test]
    fn evaluate_only_model_names_the_endpoint_to_use() {
        let message = Error::EvaluateOnlyModel {
            model: "jev".to_string(),
        }
        .to_string();
        assert!(message.contains("'jev'"), "{message}");
        assert!(message.contains("POST /v1/decisions"), "{message}");
        assert!(
            message.contains("does not support chat completions"),
            "{message}"
        );
        assert!(message.contains("https://spiceai.org/docs"), "{message}");
    }
}
