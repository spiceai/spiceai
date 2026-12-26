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

//! [`AsyncScalarUDFImpl`] definitions for AI chat completion function.

use arrow::array::{Array, ArrayRef, StringArray};
use arrow_schema::DataType;
#[cfg(test)]
use async_openai::error::ApiError;
use async_openai::error::OpenAIError;
#[cfg(test)]
use async_openai::types::chat::{
    ChatChoice, ChatCompletionResponseMessage, CompletionUsage, CreateChatCompletionResponse,
    CreateChatCompletionStreamResponse, FinishReason, Role,
};
use async_openai::types::chat::{
    ChatCompletionRequestUserMessageArgs, ChatCompletionStreamOptions,
    CreateChatCompletionRequestArgs,
};

use datafusion::common::cast::as_string_array;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion::logical_expr::{DocSection, Documentation, ScalarFunctionArgs};
use datafusion::scalar::ScalarValue;
use datafusion::{
    common::{Result as DataFusionResult, exec_err},
    logical_expr::{ColumnarValue, ScalarUDFImpl, Signature, TypeSignature, Volatility},
};
use futures::StreamExt;
use runtime_request_context::{AsyncMarker, RequestContext};
use runtime_status::{RuntimeStatus, unavailable_model_message};
use tracing::{Instrument, Level};

use async_trait::async_trait;
use llms::chat::{Chat, endpoint_failure_message};
use model_capabilities::{Capability, CapabilityStore, require};
use runtime_rate_control::RateController;

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, LazyLock};
use std::time::Instant;
use tokio::sync::RwLock;

// Security and performance constants
const MAX_MESSAGE_SIZE: usize = 1_000_000; // 1MB per message
const MAX_BATCH_SIZE: usize = 1000; // Maximum rows per batch

pub static AI_UDF_NAME: &str = "ai";
runtime_udfs_api::register_spice_function!(AI_SPICE_FUNCTION, AI_UDF_NAME);
pub static DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| {
    Documentation {
    doc_section: DocSection::default(),
    description: "Generates AI responses for text using a specified chat model".to_string(),
    syntax_example: "ai(message, model_name)".to_string(),
    sql_example: Some("SELECT ai('Hello, how are you?', 'gpt-4')".to_string()),
    arguments: Some(vec![
        ("message".to_string(), "The message string to send to the AI model.".to_string()),
        (
            "model_name".to_string(),
            "The name of the chat model to use as defined in the Spicepod (optional if only one model is configured).".to_string(),
        ),
    ]),
    alternative_syntax: Some(vec!["ai('What is the weather like today?')".to_string()]),
    related_udfs: None,
}
});

pub static SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    Signature::one_of(
        vec![
            // ai(message)
            TypeSignature::Exact(vec![DataType::Utf8]),
            // ai(message, model_name)
            TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8]),
        ],
        Volatility::Volatile, // Volatile because AI model responses are non-deterministic for the same input
    )
});

pub type ChatModelStore = HashMap<String, Arc<dyn Chat>>;
pub type RateControllerStore = HashMap<String, Arc<RateController>>;

pub struct Ai {
    model_store: Arc<RwLock<ChatModelStore>>,
    capabilities: Arc<RwLock<CapabilityStore>>,
    rate_controllers: Arc<RwLock<RateControllerStore>>,
    /// Explains a configured model that is missing from `model_store`. A model that failed to
    /// load, or has not finished loading, is never inserted there, so without its status a lookup
    /// miss reads as "no such model".
    model_status: Arc<RuntimeStatus>,
    /// Under zero retention a model error's text, which can quote the prompt, is returned to the
    /// caller and not logged.
    zero_data_retention: bool,
    // store a pointer to use for Hash/Eq since UDTF impls require this trait bound but we cannot feasibly make `RwLock<ChatModelStore>` implement them.
    ptr: u64,
}

impl std::fmt::Debug for Ai {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ai")
            .field("model_store", &"<ChatModelStore>")
            .finish()
    }
}

impl PartialEq for Ai {
    fn eq(&self, other: &Self) -> bool {
        self.ptr == other.ptr
    }
}

impl Eq for Ai {}

impl Hash for Ai {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.ptr.hash(state);
    }
}

impl Ai {
    #[must_use]
    pub fn new(
        model_store: Arc<RwLock<ChatModelStore>>,
        capabilities: Arc<RwLock<CapabilityStore>>,
        rate_controllers: Arc<RwLock<RateControllerStore>>,
        model_status: Arc<RuntimeStatus>,
    ) -> Self {
        let ptr = Arc::as_ptr(&model_store).addr() as u64;
        Self {
            model_store,
            capabilities,
            rate_controllers,
            model_status,
            zero_data_retention: false,
            ptr,
        }
    }

    /// Log no model error's text, as `runtime.zero_data_retention: enabled` requires.
    #[must_use]
    pub fn with_zero_data_retention(mut self, zero_data_retention: bool) -> Self {
        self.zero_data_retention = zero_data_retention;
        self
    }

    /// Why each configured model that cannot serve is absent from the model store, ordered by
    /// model name.
    fn unavailable_model_reasons(&self) -> Vec<String> {
        let mut statuses: Vec<_> = self.model_status.get_model_statuses().into_iter().collect();
        statuses.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        statuses
            .into_iter()
            .filter_map(|(name, model_status)| unavailable_model_message(&name, Some(model_status)))
            .collect()
    }

    #[must_use]
    pub fn into_async_udf(self) -> AsyncScalarUDF {
        AsyncScalarUDF::new(Arc::new(self))
    }

    async fn get_default_model_name(&self) -> DataFusionResult<String> {
        let model_store = self.model_store.read().await;
        let models: Vec<String> = model_store.keys().cloned().collect();

        match models.len() {
            0 => {
                let reasons = self.unavailable_model_reasons();
                if reasons.is_empty() {
                    exec_err!("{AI_UDF_NAME}: No chat models configured in Spicepod")
                } else {
                    exec_err!("{AI_UDF_NAME}: {}", reasons.join("; "))
                }
            }
            1 => Ok(models[0].clone()),
            _ => exec_err!(
                "{AI_UDF_NAME}: Multiple chat models configured. Please specify model name as second argument"
            ),
        }
    }
}

impl ScalarUDFImpl for Ai {
    fn name(&self) -> &'static str {
        AI_UDF_NAME
    }

    fn signature(&self) -> &Signature {
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DataFusionResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        exec_err!("AI UDF can only be called from async contexts. Use the async interface instead.")
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&DOCUMENTATION)
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for Ai {
    /// `DataFusion` otherwise hands an async function whole input batches (8192 rows by
    /// default), which the batch cap below would reject.
    fn ideal_batch_size(&self) -> Option<usize> {
        Some(MAX_BATCH_SIZE)
    }

    async fn invoke_async_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> DataFusionResult<ColumnarValue> {
        // Start timing for explain analyze metrics
        let start_time = Instant::now();

        // Security: Validate argument count
        if args.args.is_empty() || args.args.len() > 2 {
            return exec_err!(
                "{AI_UDF_NAME} expects one or two arguments: message and optional model_name"
            );
        }

        // Security: Validate number of rows
        if args.number_rows > MAX_BATCH_SIZE {
            return exec_err!(
                "{AI_UDF_NAME} batch size ({}) exceeds maximum allowed ({})",
                args.number_rows,
                MAX_BATCH_SIZE
            );
        }

        let model_name = if args.args.len() == 2 {
            let model_arg = &args.args[1];
            match model_arg {
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(model_name))) => {
                    // Security: Validate model name (prevent injection)
                    if model_name.is_empty() || model_name.len() > 256 {
                        return exec_err!("{AI_UDF_NAME} invalid model name length");
                    }
                    model_name.clone()
                }
                _ => {
                    return exec_err!("{AI_UDF_NAME} unsupported model parameter: {model_arg}");
                }
            }
        } else {
            self.get_default_model_name().await?
        };

        let capabilities = self.capabilities.read().await;
        let model_store = self.model_store.read().await;
        let Ok(model) = require(&capabilities, &model_store, &model_name, Capability::Chat) else {
            if let Some(reason) = self.model_status.unavailable_model_reason(&model_name) {
                return exec_err!("{AI_UDF_NAME}: {reason}");
            }
            return exec_err!(
                "{AI_UDF_NAME} cannot find model '{}'. Available models: {}",
                model_name,
                model_store.keys().cloned().collect::<Vec<_>>().join(", ")
            );
        };
        drop(model_store);
        drop(capabilities);

        // Look up per-model rate controller for concurrency control
        let rate_controller = {
            let rc_store = self.rate_controllers.read().await;
            rc_store.get(&model_name).cloned()
        };

        // Only convert the message argument to array (not the model name)
        // The model name is always a scalar and shouldn't be part of the columnar data
        let message_array = match &args.args[0] {
            ColumnarValue::Array(arr) => Arc::clone(arr),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(args.number_rows)?,
        };

        // Fallback parallelism from DataFusion config when no rate controller is configured
        let fallback_parallelism = args.config_options.execution.target_partitions;

        // Format the input to show the full UDF call: ai('message', 'model')
        let input = if args.args.len() == 2 {
            format!(
                "ai({}, {})",
                Self::format_arg(&args.args[0]),
                Self::format_arg(&args.args[1])
            )
        } else {
            format!("ai({})", Self::format_arg(&args.args[0]))
        };

        // Create the 'ai' span that will contain all model_call operations
        // model_call internally emits ai_completion spans to task_history
        // Hierarchy: sql_query → ai → model_call (which emits ai_completion)
        let ai_span = tracing::span!(
            target: "task_history",
            Level::INFO,
            "ai",
            input = %input,
            model = %model_name,
            rows = %args.number_rows
        );

        let result = self
            .process_messages(
                model,
                &model_name,
                message_array,
                rate_controller,
                fallback_parallelism,
            )
            .instrument(ai_span)
            .await;

        // Emit timing metrics for explain analyze
        let elapsed = start_time.elapsed();
        #[expect(clippy::cast_possible_truncation)]
        let elapsed_compute_ns = elapsed.as_nanos() as u64;

        // Log metrics in a format consistent with DataFusion explain analyze
        tracing::debug!(
            target: "datafusion::physical_plan::metrics",
            elapsed_compute = elapsed_compute_ns,
            rows_produced = args.number_rows,
            "ai UDF execution metrics"
        );

        Ok(ColumnarValue::from(result?))
    }
}

impl Ai {
    /// Formats a `ColumnarValue` argument as SQL syntax for tracing
    fn format_arg(arg: &ColumnarValue) -> String {
        match arg {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(s))) => format!("'{s}'"),
            ColumnarValue::Scalar(ScalarValue::Utf8(None)) => "NULL".to_string(),
            ColumnarValue::Array(_) => "<array>".to_string(),
            ColumnarValue::Scalar(_) => format!("{arg:?}"),
        }
    }

    async fn call_model(
        model: &Arc<dyn Chat>,
        _model_name: &str,
        message: &str,
        row_index: usize,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Sync + Send>> {
        use std::time::Instant;

        // Security: Validate message size before processing
        if message.len() > MAX_MESSAGE_SIZE {
            return Err(format!(
                "Message size ({} bytes) exceeds maximum allowed size ({} bytes)",
                message.len(),
                MAX_MESSAGE_SIZE
            )
            .into());
        }

        let model_call_start = Instant::now();
        tracing::debug!("Starting AI model call for message: {}", message);

        let mut stream = model
            .chat_stream(
                CreateChatCompletionRequestArgs::default()
                    .messages(vec![
                        ChatCompletionRequestUserMessageArgs::default()
                            .content(message)
                            .build()
                            .map_err(|e| DataFusionError::External(Box::new(e)))?
                            .into(),
                    ])
                    .stream(true)
                    .stream_options(ChatCompletionStreamOptions {
                        include_usage: Some(true),
                        include_obfuscation: None,
                    })
                    .build()?,
            )
            .await?;

        // Performance: Pre-allocate with estimated size to reduce reallocations
        let mut complete_response = String::with_capacity(512);
        let max_response_size = MAX_MESSAGE_SIZE * 2;

        // Performance: Process stream chunks efficiently with cancellation support
        while let Some(chunk_result) = stream.next().await {
            // Yield to allow tokio to cancel this task if needed (e.g., query timeout)
            tokio::task::yield_now().await;

            let chunk = chunk_result?;

            // Performance: Use iterator directly to avoid intermediate allocations
            for choice in chunk.choices {
                if let Some(ref content) = choice.delta.content {
                    let new_len = complete_response.len() + content.len();

                    // Security: Check accumulated response size
                    if new_len > max_response_size {
                        return Err("Response size exceeds maximum allowed size".into());
                    }

                    // Performance: push_str is optimized for string concatenation
                    complete_response.push_str(content);
                }
            }
        }

        let model_call_elapsed = model_call_start.elapsed();

        // Emit per-row timing metrics for explain analyze
        #[expect(clippy::cast_possible_truncation)]
        let elapsed_ns = model_call_elapsed.as_nanos() as u64;
        tracing::debug!(
            target: "datafusion::physical_plan::metrics",
            row = row_index,
            elapsed_ns,
            response_len = complete_response.len(),
            "ai model call completed"
        );

        Ok(if complete_response.is_empty() {
            None
        } else {
            Some(complete_response)
        })
    }

    async fn process_messages(
        &self,
        model: Arc<dyn Chat>,
        model_name: &str,
        message_array: ArrayRef,
        rate_controller: Option<Arc<RateController>>,
        fallback_parallelism: usize,
    ) -> DataFusionResult<ArrayRef> {
        let message_array = as_string_array(&message_array)?;
        let array_len = message_array.len();

        // Security: Validate batch size
        if array_len > MAX_BATCH_SIZE {
            return exec_err!(
                "Batch size ({}) exceeds maximum allowed size ({})",
                array_len,
                MAX_BATCH_SIZE
            );
        }

        if array_len == 0 {
            return Ok(Arc::new(StringArray::from(Vec::<Option<String>>::new())) as ArrayRef);
        }

        // Always use parallel processing - LLM calls are I/O heavy, not compute heavy
        // Parallel processing benefits even small batches due to I/O wait times
        self.process_messages_parallel(
            &model,
            model_name,
            message_array,
            rate_controller,
            fallback_parallelism,
        )
        .await
    }

    // Performance: Optimized parallel processing - always used since LLM calls are I/O heavy
    async fn process_messages_parallel(
        &self,
        model: &Arc<dyn Chat>,
        model_name: &str,
        message_array: &StringArray,
        rate_controller: Option<Arc<RateController>>,
        fallback_parallelism: usize,
    ) -> DataFusionResult<ArrayRef> {
        use futures::stream::{self, StreamExt};

        let array_len = message_array.len();

        // When a rate controller is present, it handles backpressure via its semaphore
        // and token bucket. Set buffer_unordered high and let the rate controller manage concurrency.
        // Without a rate controller, fall back to DataFusion's target_partitions.
        let parallelism = if rate_controller.is_some() {
            array_len
        } else {
            std::cmp::min(fallback_parallelism, array_len)
        };

        // Collect messages into owned strings to avoid lifetime issues with async
        let messages: Vec<(usize, Option<String>)> = message_array
            .iter()
            .enumerate()
            .map(|(idx, msg_opt)| (idx, msg_opt.map(std::string::ToString::to_string)))
            .collect();

        // Clone model_name once outside the iterator to avoid repeated allocations
        let model_name_str = model_name.to_string();
        let zero_data_retention = self.zero_data_retention;

        let ctx = RequestContext::current(AsyncMarker::new().await);
        let results: Result<Vec<(usize, Option<String>)>, DataFusionError> = stream::iter(messages)
            .map(|(row_index, message_str)| {
                let model = Arc::clone(model);
                let model_name_str = model_name_str.clone();
                let rate_controller = rate_controller.clone();

                Arc::clone(&ctx).scope(async move {
                    // Yield to allow tokio to cancel this task if needed (e.g., query timeout or user cancellation)
                    tokio::task::yield_now().await;

                    // Acquire rate limit permit before calling model.
                    // The permit is held for the duration of the model call and
                    // dropped automatically at the end of this closure.
                    let _permit = if let Some(ref rc) = rate_controller {
                        Some(
                            rc.acquire()
                                .await
                                .map_err(|e| DataFusionError::External(Box::new(e)))?,
                        )
                    } else {
                        None
                    };

                    let result = if let Some(message) = message_str {
                        // call_model internally calls chat_stream, which emits ai_completion spans
                        // Hierarchy: sql_query → ai → model_call (emits ai_completion to task_history)
                        match Self::call_model(&model, &model_name_str, &message, row_index).await {
                            Ok(Some(result)) => Ok(Some(result)),
                            Ok(None) => {
                                tracing::debug!(
                                    "AI model returned empty response for row {}",
                                    row_index
                                );
                                Ok(None)
                            }
                            Err(e) => {
                                if zero_data_retention {
                                    tracing::error!(
                                        "AI model error for row {row_index}. runtime.zero_data_retention is enabled, so the error is returned to the caller and not logged."
                                    );
                                } else {
                                    tracing::error!("AI model error for row {}: {}", row_index, e);
                                }
                                let endpoint_failure = e
                                    .downcast_ref::<OpenAIError>()
                                    .and_then(|e| endpoint_failure_message(&model_name_str, e));
                                Err(DataFusionError::External(
                                    endpoint_failure.map_or(e, Into::into),
                                ))
                            }
                        }
                    } else {
                        Ok::<Option<String>, DataFusionError>(None)
                    };
                    result.map(|r| (row_index, r))
                })
            })
            .buffer_unordered(parallelism)
            .collect::<Vec<Result<(usize, Option<String>), DataFusionError>>>()
            .await
            .into_iter()
            .collect();

        let mut results = results?;

        // Restore original order by sorting by row_index
        results.sort_by_key(|(idx, _)| *idx);

        // Extract just the results, now in the correct order
        let ordered_results: Vec<Option<String>> =
            results.into_iter().map(|(_, result)| result).collect();

        // debug assertion only
        {
            debug_assert_eq!(
                ordered_results.len(),
                array_len,
                "Result array length must match input array length"
            );
        }

        Ok(Arc::new(StringArray::from(ordered_results)) as ArrayRef)
    }
}

#[cfg(test)]
// Allow various lints in test code for simplicity and readability.
// Test code prioritizes clarity over strict lint compliance.
#[expect(
    clippy::clone_on_ref_ptr,
    clippy::uninlined_format_args,
    // Test fixtures pick a concurrency for the mock model; nothing here is
    // sized from spiced's CPU entitlement.
    clippy::disallowed_methods
)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use async_openai::types::chat::{
        ChatChoiceStream, ChatCompletionRequestMessage, ChatCompletionRequestSystemMessageContent,
        ChatCompletionRequestUserMessageContent, ChatCompletionResponseStream,
        ChatCompletionStreamResponseDelta, CreateChatCompletionRequest,
    };
    use datafusion::config::ConfigOptions;
    use datafusion::logical_expr::{ScalarFunctionArgs, ScalarUDFImpl, Volatility};
    use runtime_status::ComponentStatus;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    // Mock Chat implementation for testing
    struct MockChat {
        name: String,
    }

    #[async_trait]
    impl Chat for MockChat {
        fn as_sql(&self) -> Option<&dyn llms::chat::nsql::SqlGeneration> {
            None
        }

        async fn run(&self, prompt: String) -> llms::chat::Result<Option<String>> {
            Ok(Some(format!("Response from {}: {}", self.name, prompt)))
        }

        async fn chat_stream(
            &self,
            req: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, async_openai::error::OpenAIError> {
            // Extract the prompt from the request
            let prompt = req
                .messages
                .first()
                .and_then(|msg| match msg {
                    ChatCompletionRequestMessage::System(sys_msg) => match &sys_msg.content {
                        ChatCompletionRequestSystemMessageContent::Text(text) => Some(text.clone()),
                        ChatCompletionRequestSystemMessageContent::Array(_) => {
                            Some("Array content".to_string())
                        }
                    },
                    ChatCompletionRequestMessage::User(user_msg) => match &user_msg.content {
                        ChatCompletionRequestUserMessageContent::Text(text) => Some(text.clone()),
                        ChatCompletionRequestUserMessageContent::Array(_) => {
                            Some("Array content".to_string())
                        }
                    },
                    _ => None,
                })
                .unwrap_or_default();

            let response_text = format!("Response from {}: {}", self.name, prompt);
            let usage = Some(CompletionUsage {
                prompt_tokens: 10,
                completion_tokens: 20,
                total_tokens: 30,
                prompt_tokens_details: None,
                completion_tokens_details: None,
            });

            // Use shared streaming utilities - return the complete response as a single chunk
            Ok(llms::streaming_utils::create_mock_streaming_response(
                self.name.clone(),
                vec![response_text],
                usage,
            ))
        }

        async fn chat_request(
            &self,
            req: CreateChatCompletionRequest,
        ) -> Result<CreateChatCompletionResponse, async_openai::error::OpenAIError> {
            // Extract the prompt from the request
            let prompt = req
                .messages
                .first()
                .and_then(|msg| match msg {
                    ChatCompletionRequestMessage::System(sys_msg) => match &sys_msg.content {
                        ChatCompletionRequestSystemMessageContent::Text(text) => Some(text.clone()),
                        ChatCompletionRequestSystemMessageContent::Array(_) => {
                            Some("Array content".to_string())
                        }
                    },
                    ChatCompletionRequestMessage::User(user_msg) => match &user_msg.content {
                        ChatCompletionRequestUserMessageContent::Text(text) => Some(text.clone()),
                        ChatCompletionRequestUserMessageContent::Array(_) => {
                            Some("Array content".to_string())
                        }
                    },
                    _ => None,
                })
                .unwrap_or_default();

            let response_text = format!("Response from {}: {}", self.name, prompt);

            Ok(CreateChatCompletionResponse {
                id: "test-chat-id".to_string(),
                model: self.name.clone(),
                object: "chat.completion".to_string(),
                created: 0,
                choices: vec![ChatChoice {
                    index: 0,
                    message: ChatCompletionResponseMessage {
                        reasoning_content: None,
                        content: Some(response_text),
                        role: Role::Assistant,
                        #[expect(deprecated)]
                        function_call: None,
                        tool_calls: None,
                        refusal: None,
                        audio: None,
                        annotations: None,
                    },
                    finish_reason: Some(FinishReason::Stop),
                    logprobs: None,
                }],
                usage: Some(CompletionUsage {
                    prompt_tokens: 10,
                    completion_tokens: 20,
                    total_tokens: 30,
                    prompt_tokens_details: None,
                    completion_tokens_details: None,
                }),
                #[expect(deprecated)]
                system_fingerprint: None,
                service_tier: None,
            })
        }
    }

    fn empty_rate_controllers() -> Arc<RwLock<RateControllerStore>> {
        Arc::new(RwLock::new(HashMap::new()))
    }

    fn create_test_model_store() -> Arc<RwLock<ChatModelStore>> {
        let mut store = HashMap::new();
        let model = MockChat {
            name: "test-model".to_string(),
        };
        store.insert("test-model".to_string(), Arc::new(model) as Arc<dyn Chat>);
        Arc::new(RwLock::new(store))
    }

    #[test]
    fn test_ai_udf_signature() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let sig = udf.signature();
        // Check that we have a OneOf signature with multiple options
        match &sig.type_signature {
            datafusion::logical_expr::TypeSignature::OneOf(sigs) => {
                assert_eq!(sigs.len(), 2);
            }
            _ => panic!("Expected OneOf signature"),
        }

        let return_type = udf
            .return_type(&[DataType::Utf8])
            .expect("should return Utf8 type");
        assert_eq!(return_type, DataType::Utf8);
    }

    #[tokio::test]
    async fn test_default_model_selection() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let default_model = udf
            .get_default_model_name()
            .await
            .expect("should get default model");
        assert_eq!(default_model, "test-model");
    }

    #[tokio::test]
    async fn test_multiple_models_error() {
        let mut store = HashMap::new();

        let model1 = MockChat {
            name: "model1".to_string(),
        };
        let model2 = MockChat {
            name: "model2".to_string(),
        };

        store.insert("model1".to_string(), Arc::new(model1) as Arc<dyn Chat>);
        store.insert("model2".to_string(), Arc::new(model2) as Arc<dyn Chat>);

        let model_store = Arc::new(RwLock::new(store));
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let result = udf.get_default_model_name().await;
        assert!(result.is_err());
        assert!(
            result
                .expect_err("should error with multiple models")
                .to_string()
                .contains("Multiple chat models configured")
        );
    }

    #[tokio::test]
    async fn test_no_models_error() {
        let store = HashMap::new();
        let model_store = Arc::new(RwLock::new(store));
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let result = udf.get_default_model_name().await;
        assert!(result.is_err());
        assert!(
            result
                .expect_err("should error with no models")
                .to_string()
                .contains("No chat models configured")
        );
    }

    /// An `ai()` UDF with no loaded chat model, whose configured models report `models`.
    fn ai_with_model_statuses(models: &[(&str, ComponentStatus)]) -> Ai {
        let status = RuntimeStatus::new();
        for (name, model_status) in models {
            status.update_model(name, model_status.clone());
        }
        Ai::new(
            Arc::default(),
            Arc::default(),
            empty_rate_controllers(),
            status,
        )
    }

    fn scalar_args(message: &str, model: Option<&str>) -> ScalarFunctionArgs {
        let mut args = vec![ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            message.to_string(),
        )))];
        if let Some(model) = model {
            args.push(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                model.to_string(),
            ))));
        }
        ScalarFunctionArgs {
            args,
            arg_fields: vec![],
            number_rows: 1,
            return_field: Arc::new(Field::new("result", DataType::Utf8, false)),
            config_options: Arc::new(ConfigOptions::default()),
        }
    }

    // regression test for #14394
    #[tokio::test]
    async fn model_that_failed_to_load_reports_its_load_failure() {
        let udf = ai_with_model_statuses(&[(
            "deepseek",
            ComponentStatus::error_with_message("Insufficient Balance"),
        )]);

        // Named (`ai('hi', 'deepseek')`) and defaulted (`ai('hi')`) alike.
        for model in [Some("deepseek"), None] {
            let err = udf
                .invoke_async_with_args(scalar_args("hi", model))
                .await
                .expect_err("a model that failed to load cannot serve the call");

            assert_eq!(
                err.to_string(),
                "Execution error: ai: Model 'deepseek' failed to load, so it cannot serve requests. Cause: Insufficient Balance",
                "model argument: {model:?}"
            );
        }
    }

    #[tokio::test]
    async fn named_model_without_a_status_is_still_not_found() {
        let status = RuntimeStatus::new();
        status.update_model("test-model", ComponentStatus::Ready);
        let udf = Ai::new(
            create_test_model_store(),
            Arc::default(),
            empty_rate_controllers(),
            status,
        );

        let err = udf
            .invoke_async_with_args(scalar_args("hi", Some("unknown")))
            .await
            .expect_err("an unconfigured model cannot serve the call");

        assert_eq!(
            err.to_string(),
            "Execution error: ai cannot find model 'unknown'. Available models: test-model"
        );
    }

    #[tokio::test]
    async fn default_model_reports_every_configured_model_that_cannot_serve() {
        let udf = ai_with_model_statuses(&[
            ("zeta", ComponentStatus::Initializing),
            ("alpha", ComponentStatus::error_with_message("boom")),
            ("removed", ComponentStatus::Disabled),
        ]);

        let err = udf
            .get_default_model_name()
            .await
            .expect_err("no loaded chat model can serve the call");

        assert_eq!(
            err.to_string(),
            "Execution error: ai: Model 'alpha' failed to load, so it cannot serve requests. Cause: boom; Model 'zeta' is still loading. Retry once it is ready."
        );
    }

    #[tokio::test]
    async fn default_model_with_no_unavailable_model_keeps_the_not_configured_error() {
        // A loaded evaluate-only model reports `Ready` but never enters the chat model store.
        let udf = ai_with_model_statuses(&[("evaluator", ComponentStatus::Ready)]);

        let err = udf
            .get_default_model_name()
            .await
            .expect_err("no chat model is configured");

        assert_eq!(
            err.to_string(),
            "Execution error: ai: No chat models configured in Spicepod"
        );
    }

    #[test]
    fn test_udf_name() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        assert_eq!(udf.name(), "ai");
    }

    #[test]
    fn test_documentation() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let docs = udf.documentation().expect("should have documentation");
        assert_eq!(
            docs.description,
            "Generates AI responses for text using a specified chat model"
        );
        assert_eq!(docs.syntax_example, "ai(message, model_name)");
    }

    #[test]
    fn test_return_type_variations() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        // Test with single Utf8 argument
        let return_type1 = udf
            .return_type(&[DataType::Utf8])
            .expect("should return Utf8 for single arg");
        assert_eq!(return_type1, DataType::Utf8);

        // Test with two Utf8 arguments
        let return_type2 = udf
            .return_type(&[DataType::Utf8, DataType::Utf8])
            .expect("should return Utf8 for two args");
        assert_eq!(return_type2, DataType::Utf8);

        // Test with LargeUtf8
        let return_type3 = udf
            .return_type(&[DataType::LargeUtf8])
            .expect("should return Utf8 for LargeUtf8");
        assert_eq!(return_type3, DataType::Utf8);
    }

    #[test]
    fn test_non_async_invoke_with_args_error() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let args = ScalarFunctionArgs {
            args: vec![],
            arg_fields: vec![],
            number_rows: 0,
            return_field: Arc::new(Field::new("result", DataType::Utf8, false)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args);
        assert!(result.is_err());
        assert!(
            result
                .expect_err("should error when called non-async")
                .to_string()
                .contains("can only be called from async contexts")
        );
    }

    // Additional Mock Chat implementation that can return errors
    struct ErrorMockChat;

    #[async_trait]
    impl Chat for ErrorMockChat {
        fn as_sql(&self) -> Option<&dyn llms::chat::nsql::SqlGeneration> {
            None
        }

        async fn run(&self, _prompt: String) -> llms::chat::Result<Option<String>> {
            Err(llms::chat::Error::FailedToRunModel {
                source: "Mock error for testing".into(),
            })
        }

        async fn chat_stream(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, async_openai::error::OpenAIError> {
            Err(async_openai::error::OpenAIError::ApiError(ApiError {
                message: "Mock error for testing".to_string(),
                r#type: None,
                param: None,
                code: None,
            }))
        }

        async fn chat_request(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<CreateChatCompletionResponse, async_openai::error::OpenAIError> {
            Err(async_openai::error::OpenAIError::ApiError(ApiError {
                message: "Mock error for testing".to_string(),
                r#type: None,
                param: None,
                code: None,
            }))
        }
    }

    // Mock Chat that returns None responses
    struct NullMockChat;

    #[async_trait]
    impl Chat for NullMockChat {
        fn as_sql(&self) -> Option<&dyn llms::chat::nsql::SqlGeneration> {
            None
        }

        async fn run(&self, _prompt: String) -> llms::chat::Result<Option<String>> {
            Ok(None)
        }

        async fn chat_stream(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, async_openai::error::OpenAIError> {
            use async_stream::stream;

            // Create a stream that yields empty content
            let stream = stream! {
                // Yield empty content chunk
                yield Ok(CreateChatCompletionStreamResponse {
                    id: "null-stream-id".to_string(),
                    model: "null-model".to_string(),
                    object: "chat.completion.chunk".to_string(),
                    created: 0,
                    choices: vec![ChatChoiceStream {
                        index: 0,
                        delta: ChatCompletionStreamResponseDelta {
                            reasoning_content: None,
                            content: None, // Empty content
                            role: Some(Role::Assistant),
                            tool_calls: None,
                            refusal: None,
                            #[expect(deprecated)]
                            function_call: None,
                        },
                        finish_reason: None,
                        logprobs: None,
                    }],
                    usage: None,
                    #[expect(deprecated)]
                    system_fingerprint: None,
                    service_tier: None,
                });

                // Yield final chunk with usage
                yield Ok(CreateChatCompletionStreamResponse {
                    id: "null-stream-id".to_string(),
                    model: "null-model".to_string(),
                    object: "chat.completion.chunk".to_string(),
                    created: 0,
                    choices: vec![],
                    usage: Some(CompletionUsage {
                        prompt_tokens: 5,
                        completion_tokens: 0,
                        total_tokens: 5,
                        prompt_tokens_details: None,
                        completion_tokens_details: None,
                    }),
                    #[expect(deprecated)]
                    system_fingerprint: None,
                    service_tier: None,
                });
            };

            Ok(Box::pin(stream))
        }

        async fn chat_request(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<CreateChatCompletionResponse, async_openai::error::OpenAIError> {
            Ok(CreateChatCompletionResponse {
                id: "null-chat-id".to_string(),
                model: "null-model".to_string(),
                object: "chat.completion".to_string(),
                created: 0,
                choices: vec![ChatChoice {
                    index: 0,
                    message: ChatCompletionResponseMessage {
                        reasoning_content: None,
                        content: None, // This represents a null/empty response
                        role: Role::Assistant,
                        #[expect(deprecated)]
                        function_call: None,
                        tool_calls: None,
                        refusal: None,
                        audio: None,
                        annotations: None,
                    },
                    finish_reason: Some(FinishReason::Stop),
                    logprobs: None,
                }],
                usage: Some(CompletionUsage {
                    prompt_tokens: 5,
                    completion_tokens: 0, // No completion tokens for null response
                    total_tokens: 5,
                    prompt_tokens_details: None,
                    completion_tokens_details: None,
                }),
                #[expect(deprecated)]
                system_fingerprint: None,
                service_tier: None,
            })
        }
    }

    fn create_multi_model_store() -> Arc<RwLock<ChatModelStore>> {
        let mut store = HashMap::new();

        store.insert(
            "gpt-4".to_string(),
            Arc::new(MockChat {
                name: "gpt-4".to_string(),
            }) as Arc<dyn Chat>,
        );
        store.insert(
            "claude".to_string(),
            Arc::new(MockChat {
                name: "claude".to_string(),
            }) as Arc<dyn Chat>,
        );
        store.insert(
            "error-model".to_string(),
            Arc::new(ErrorMockChat) as Arc<dyn Chat>,
        );
        store.insert(
            "null-model".to_string(),
            Arc::new(NullMockChat) as Arc<dyn Chat>,
        );

        Arc::new(RwLock::new(store))
    }

    #[tokio::test]
    async fn test_process_single_message() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let model_store_guard = model_store.read().await;
        let model = model_store_guard
            .get("test-model")
            .expect("should get test-model");

        let messages = Arc::new(arrow::array::StringArray::from(vec![Some("Hello")]));
        let result = udf
            .process_messages(
                Arc::clone(model),
                "test-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await
            .expect("should process messages");

        let string_array = result
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");
        assert_eq!(string_array.len(), 1);
        assert_eq!(string_array.value(0), "Response from test-model: Hello");
    }

    #[tokio::test]
    async fn test_process_multiple_messages() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let model_store_guard = model_store.read().await;
        let model = model_store_guard
            .get("test-model")
            .expect("should get test-model");

        let messages = Arc::new(arrow::array::StringArray::from(vec![
            Some("Hello"),
            Some("How are you?"),
            Some("Goodbye"),
        ]));
        let result = udf
            .process_messages(
                Arc::clone(model),
                "test-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await
            .expect("should invoke async");

        let string_array = result
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");
        assert_eq!(string_array.len(), 3);
        assert_eq!(string_array.value(0), "Response from test-model: Hello");
        assert_eq!(
            string_array.value(1),
            "Response from test-model: How are you?"
        );
        assert_eq!(string_array.value(2), "Response from test-model: Goodbye");
    }

    #[tokio::test]
    async fn test_process_messages_with_nulls() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let model_store_guard = model_store.read().await;
        let model = model_store_guard
            .get("test-model")
            .expect("should get test-model");

        let messages = Arc::new(arrow::array::StringArray::from(vec![
            Some("Hello"),
            None,
            Some("Goodbye"),
        ]));
        let result = udf
            .process_messages(
                Arc::clone(model),
                "test-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await
            .expect("should invoke async");

        let string_array = result
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");
        assert_eq!(string_array.len(), 3);
        assert_eq!(string_array.value(0), "Response from test-model: Hello");
        assert!(string_array.is_null(1));
        assert_eq!(string_array.value(2), "Response from test-model: Goodbye");
    }

    #[tokio::test]
    async fn test_process_messages_with_model_error() {
        let model_store = create_multi_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let model_store_guard = model_store.read().await;
        let model = model_store_guard
            .get("error-model")
            .expect("should get error-model");

        let messages = Arc::new(arrow::array::StringArray::from(vec![Some("Hello")]));
        let result = udf
            .process_messages(
                Arc::clone(model),
                "error-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await;

        assert!(result.is_err());
        assert!(
            result
                .expect_err("should error with mock error")
                .to_string()
                .contains("Mock error for testing")
        );
    }

    #[tokio::test]
    async fn test_process_messages_with_null_response() {
        let model_store = create_multi_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let model_store_guard = model_store.read().await;
        let model = model_store_guard
            .get("null-model")
            .expect("should get null-model");

        let messages = Arc::new(arrow::array::StringArray::from(vec![Some("Hello")]));
        let result = udf
            .process_messages(
                Arc::clone(model),
                "null-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await
            .expect("should invoke async");

        let string_array = result
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");
        assert_eq!(string_array.len(), 1);
        assert!(string_array.is_null(0));
    }

    #[test]
    fn test_debug_implementation() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let debug_str = format!("{:?}", udf);
        assert!(debug_str.contains("Ai"));
        assert!(debug_str.contains("ChatModelStore"));
    }

    #[test]
    fn test_into_async_udf() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let async_udf = udf.into_async_udf();
        let scalar_udf = async_udf.into_scalar_udf();

        assert_eq!(scalar_udf.name(), "ai");
    }

    #[test]
    fn test_signature_volatility() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let sig = udf.signature();
        assert_eq!(sig.volatility, Volatility::Volatile);
    }

    #[test]
    fn test_signature_type_signatures() {
        let sig = &*SIGNATURE;

        // Check that we have the expected number of type signatures
        match &sig.type_signature {
            datafusion::logical_expr::TypeSignature::OneOf(sigs) => {
                assert_eq!(sigs.len(), 2);

                // Check single argument signature
                match &sigs[0] {
                    datafusion::logical_expr::TypeSignature::Exact(types) => {
                        assert_eq!(types.len(), 1);
                        assert_eq!(types[0], DataType::Utf8);
                    }
                    _ => panic!("Expected Exact signature"),
                }

                // Check two argument signature
                match &sigs[1] {
                    datafusion::logical_expr::TypeSignature::Exact(types) => {
                        assert_eq!(types.len(), 2);
                        assert_eq!(types[0], DataType::Utf8);
                        assert_eq!(types[1], DataType::Utf8);
                    }
                    _ => panic!("Expected Exact signature"),
                }
            }
            _ => panic!("Expected OneOf signature"),
        }
    }

    #[tokio::test]
    async fn test_ai_span_parent_child_relationship() {
        use tracing::Level;

        // This test verifies that the AI UDF properly accepts and uses parent span context
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let model_store_guard = model_store.read().await;
        let model = model_store_guard
            .get("test-model")
            .expect("should get test-model");

        // Create a parent span to simulate sql_query span
        let _sql_query_span = tracing::span!(Level::INFO, "sql_query", query = "SELECT ai('test')");

        // Test that process_messages can accept and use a parent span without errors
        let messages = Arc::new(arrow::array::StringArray::from(vec![Some("Hello test")]));
        let result = udf
            .process_messages(
                Arc::clone(model),
                "test-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await;

        // The test passes if process_messages executes without error using the parent span
        assert!(
            result.is_ok(),
            "process_messages should succeed with parent span"
        );

        let response_array = result.expect("should get result");
        let string_array = response_array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");

        assert_eq!(string_array.len(), 1);
        assert_eq!(
            string_array.value(0),
            "Response from test-model: Hello test"
        );
    }

    #[tokio::test]
    async fn test_invoke_with_columnar_message_and_scalar_model() {
        // This test verifies the fix for the "all columns in a record batch must have
        // the same length" error. When calling ai(column, 'model'), the first argument
        // is a columnar array and the second is a scalar model name.

        let model_store = create_multi_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        // Simulate a query like: SELECT ai(title, 'gpt-4') FROM pulls LIMIT 3
        // where title is a column (array) and 'gpt-4' is a scalar literal
        let message_array = ColumnarValue::Array(Arc::new(arrow::array::StringArray::from(vec![
            Some("First message"),
            Some("Second message"),
            Some("Third message"),
        ])));
        let model_name_scalar = ColumnarValue::Scalar(ScalarValue::Utf8(Some("gpt-4".to_string())));

        let args = ScalarFunctionArgs {
            args: vec![message_array, model_name_scalar],
            arg_fields: vec![],
            number_rows: 3,
            return_field: Arc::new(Field::new("result", DataType::Utf8, false)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        // This should not fail with "all columns in a record batch must have the same length"
        let result = udf.invoke_async_with_args(args).await;

        assert!(
            result.is_ok(),
            "invoke_async_with_args should handle columnar message + scalar model: {:?}",
            result.err()
        );

        let response_array = result.expect("should get result");
        let ColumnarValue::Array(response_array) = response_array else {
            panic!("expected Array result");
        };

        let string_array = response_array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");

        // Verify we got 3 responses (matching the input array length)
        assert_eq!(string_array.len(), 3);
        assert_eq!(string_array.value(0), "Response from gpt-4: First message");
        assert_eq!(string_array.value(1), "Response from gpt-4: Second message");
        assert_eq!(string_array.value(2), "Response from gpt-4: Third message");
    }

    #[tokio::test]
    async fn test_invoke_with_scalar_message_and_scalar_model_multiple_rows() {
        // This test verifies the fix for queries like:
        // SELECT LocationID, ai('hi', 'gpt-4o') FROM taxi_zones_direct LIMIT 5
        // where both arguments are scalar literals but need to be applied to multiple rows

        let model_store = create_multi_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        // Simulate: SELECT ai('hi', 'gpt-4') FROM table LIMIT 5
        // Both arguments are scalars, but the function is called for 5 rows
        let message_scalar = ColumnarValue::Scalar(ScalarValue::Utf8(Some("hi".to_string())));
        let model_name_scalar = ColumnarValue::Scalar(ScalarValue::Utf8(Some("gpt-4".to_string())));

        let args = ScalarFunctionArgs {
            args: vec![message_scalar, model_name_scalar],
            arg_fields: vec![],
            number_rows: 5,
            return_field: Arc::new(Field::new("result", DataType::Utf8, false)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        // This should not fail with "all columns in a record batch must have the same length"
        let result = udf.invoke_async_with_args(args).await;

        assert!(
            result.is_ok(),
            "invoke_async_with_args should handle scalar message + scalar model for multiple rows: {:?}",
            result.err()
        );

        let response_array = result.expect("should get result");
        let ColumnarValue::Array(response_array) = response_array else {
            panic!("expected Array result");
        };

        let string_array = response_array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");

        // Verify we got 5 responses (matching the number_rows)
        assert_eq!(string_array.len(), 5);
        // All responses should be the same since the input is the same
        for i in 0..5 {
            assert_eq!(string_array.value(i), "Response from gpt-4: hi");
        }
    }

    #[tokio::test]
    async fn test_parallel_processing_with_multiple_messages() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let model_store_guard = model_store.read().await;
        let model = model_store_guard
            .get("test-model")
            .expect("should get test-model");

        let messages = Arc::new(arrow::array::StringArray::from(vec![
            Some("Message 1"),
            Some("Message 2"),
            Some("Message 3"),
            Some("Message 4"),
            Some("Message 5"),
        ]));

        let result = udf
            .process_messages(
                Arc::clone(model),
                "test-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await
            .expect("should process messages in parallel");

        let string_array = result
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");

        assert_eq!(string_array.len(), 5);
        for i in 0..5 {
            assert_eq!(
                string_array.value(i),
                format!("Response from test-model: Message {}", i + 1)
            );
        }
    }

    /// Time is paused, so the 10 s model calls and the 500 ms bound are exact rather than raced.
    #[tokio::test(start_paused = true)]
    async fn test_cancellation_support() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::time::{Duration, sleep, timeout};

        // Mock Chat that simulates long-running operations, counting the calls that start
        // and the ones that run to completion.
        struct SlowMockChat {
            started: Arc<AtomicUsize>,
            completed: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl Chat for SlowMockChat {
            fn as_sql(&self) -> Option<&dyn llms::chat::nsql::SqlGeneration> {
                None
            }

            async fn run(&self, _prompt: String) -> llms::chat::Result<Option<String>> {
                self.started.fetch_add(1, Ordering::SeqCst);
                sleep(Duration::from_secs(10)).await;
                self.completed.fetch_add(1, Ordering::SeqCst);
                Ok(Some("Should be cancelled".to_string()))
            }

            async fn chat_stream(
                &self,
                _req: CreateChatCompletionRequest,
            ) -> Result<ChatCompletionResponseStream, async_openai::error::OpenAIError>
            {
                use async_stream::stream;

                self.started.fetch_add(1, Ordering::SeqCst);
                let completed = Arc::clone(&self.completed);
                let stream = stream! {
                    // Yield a chunk
                    yield Ok(CreateChatCompletionStreamResponse {
                        id: "slow-id".to_string(),
                        model: "slow-model".to_string(),
                        object: "chat.completion.chunk".to_string(),
                        created: 0,
                        choices: vec![ChatChoiceStream {
                            index: 0,
                            delta: ChatCompletionStreamResponseDelta {
                                reasoning_content: None,
                                content: Some("Starting...".to_string()),
                                role: Some(Role::Assistant),
                                tool_calls: None,
                                refusal: None,
                                #[expect(deprecated)]
                                function_call: None,
                            },
                            finish_reason: None,
                            logprobs: None,
                        }],
                        usage: None,
                        #[expect(deprecated)]
                        system_fingerprint: None,
                        service_tier: None,
                    });

                    // Simulate a long delay between chunks
                    sleep(Duration::from_secs(10)).await;
                    completed.fetch_add(1, Ordering::SeqCst);

                    yield Ok(CreateChatCompletionStreamResponse {
                        id: "slow-id".to_string(),
                        model: "slow-model".to_string(),
                        object: "chat.completion.chunk".to_string(),
                        created: 0,
                        choices: vec![],
                        usage: None,
                        #[expect(deprecated)]
                        system_fingerprint: None,
                        service_tier: None,
                    });
                };

                Ok(Box::pin(stream))
            }

            async fn chat_request(
                &self,
                _req: CreateChatCompletionRequest,
            ) -> Result<CreateChatCompletionResponse, async_openai::error::OpenAIError>
            {
                self.started.fetch_add(1, Ordering::SeqCst);
                sleep(Duration::from_secs(10)).await;
                self.completed.fetch_add(1, Ordering::SeqCst);
                Err(async_openai::error::OpenAIError::ApiError(ApiError {
                    message: "Should be cancelled".to_string(),
                    r#type: None,
                    param: None,
                    code: None,
                }))
            }
        }

        let started = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let mut store = HashMap::new();
        store.insert(
            "slow-model".to_string(),
            Arc::new(SlowMockChat {
                started: Arc::clone(&started),
                completed: Arc::clone(&completed),
            }) as Arc<dyn Chat>,
        );
        let model_store = Arc::new(RwLock::new(store));
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let messages = Arc::new(StringArray::from(vec![
            Some("Message 1"),
            Some("Message 2"),
            Some("Message 3"),
        ]));

        let model_store_read = model_store.read().await;
        let model = model_store_read
            .get("slow-model")
            .expect("should get slow-model");

        // A bound far shorter than the model calls: dropping the timed-out future is the
        // cancellation a query timeout or a user's cancel delivers.
        let result = timeout(
            Duration::from_millis(500),
            udf.process_messages(Arc::clone(model), "slow-model", messages, None, 3),
        )
        .await;
        result.expect_err("10 s model calls cannot finish inside a 500 ms bound");
        assert_eq!(
            started.load(Ordering::SeqCst),
            3,
            "every message's model call was in flight when the bound expired"
        );

        // Well past the calls' own 10 s: a call left running detached would finish now.
        sleep(Duration::from_secs(20)).await;
        assert_eq!(
            completed.load(Ordering::SeqCst),
            0,
            "cancelling the AI function must cancel its in-flight model calls, not detach them"
        );
    }

    #[tokio::test]
    async fn test_response_size_limit() {
        // Mock Chat that returns very large responses
        struct LargeResponseMockChat;

        #[async_trait]
        impl Chat for LargeResponseMockChat {
            fn as_sql(&self) -> Option<&dyn llms::chat::nsql::SqlGeneration> {
                None
            }

            async fn run(&self, _prompt: String) -> llms::chat::Result<Option<String>> {
                Ok(Some("x".repeat(MAX_MESSAGE_SIZE * 2 + 1)))
            }

            async fn chat_stream(
                &self,
                _req: CreateChatCompletionRequest,
            ) -> Result<ChatCompletionResponseStream, async_openai::error::OpenAIError>
            {
                // Create a stream with multiple chunks that accumulate to exceed the limit
                // First chunk is within limit, second chunk pushes it over
                let chunk1 = "x".repeat(MAX_MESSAGE_SIZE + 1);
                let chunk2 = "y".repeat(MAX_MESSAGE_SIZE + 1);

                Ok(llms::streaming_utils::create_mock_streaming_response(
                    "large-model".to_string(),
                    vec![chunk1, chunk2],
                    None,
                ))
            }

            async fn chat_request(
                &self,
                _req: CreateChatCompletionRequest,
            ) -> Result<CreateChatCompletionResponse, async_openai::error::OpenAIError>
            {
                Err(async_openai::error::OpenAIError::ApiError(ApiError {
                    message: "Not implemented".to_string(),
                    r#type: None,
                    param: None,
                    code: None,
                }))
            }
        }

        let mut store = HashMap::new();
        store.insert(
            "large-model".to_string(),
            Arc::new(LargeResponseMockChat) as Arc<dyn Chat>,
        );
        let model_store = Arc::new(RwLock::new(store));
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let messages = Arc::new(StringArray::from(vec![Some("test")]));

        let model_store_read = model_store.read().await;
        let model = model_store_read
            .get("large-model")
            .expect("should get large-model");

        let result = udf
            .process_messages(
                Arc::clone(model),
                "large-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await;

        assert!(result.is_err());
        let err_msg = result
            .expect_err("should return error for oversized response")
            .to_string();
        assert!(
            err_msg.contains("Response size exceeds maximum"),
            "Expected response size validation error, got: {}",
            err_msg
        );
    }

    #[tokio::test]
    async fn test_parallelism_calculation() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        // Test with batch size larger than MIN_PARALLEL_THRESHOLD
        let messages = Arc::new(StringArray::from(vec![
            Some("Message 1"),
            Some("Message 2"),
            Some("Message 3"),
            Some("Message 4"),
            Some("Message 5"),
        ]));

        let model_store_read = model_store.read().await;
        let model = model_store_read
            .get("test-model")
            .expect("should get test-model");

        let result = udf
            .process_messages(
                Arc::clone(model),
                "test-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await;

        assert!(result.is_ok());
        let result_array = result.expect("should process messages successfully");
        let string_array = result_array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");

        assert_eq!(string_array.len(), 5);
        for i in 0..5 {
            assert_eq!(
                string_array.value(i),
                format!("Response from test-model: Message {}", i + 1)
            );
        }
    }

    #[tokio::test]
    async fn test_mixed_null_and_valid_messages() {
        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store.clone(),
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        // Mix of valid messages and nulls
        let messages = Arc::new(StringArray::from(vec![
            Some("Message 1"),
            None,
            Some("Message 3"),
            None,
            Some("Message 5"),
        ]));

        let model_store_read = model_store.read().await;
        let model = model_store_read
            .get("test-model")
            .expect("should get test-model");

        let result = udf
            .process_messages(
                Arc::clone(model),
                "test-model",
                messages,
                None,
                std::thread::available_parallelism().map_or(4, std::num::NonZero::get),
            )
            .await;

        assert!(result.is_ok());
        let result_array = result.expect("should process mixed null and valid messages");
        let string_array = result_array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");

        assert_eq!(string_array.len(), 5);
        assert_eq!(string_array.value(0), "Response from test-model: Message 1");
        assert!(string_array.is_null(1));
        assert_eq!(string_array.value(2), "Response from test-model: Message 3");
        assert!(string_array.is_null(3));
        assert_eq!(string_array.value(4), "Response from test-model: Message 5");
    }

    #[tokio::test]
    async fn test_metrics_emission() {
        // This test verifies that the AI UDF executes successfully and emits metrics.
        // The metrics are logged via tracing::debug! with target "datafusion::physical_plan::metrics"
        // In a real environment with proper tracing setup, these would be captured by monitoring systems.

        let model_store = create_test_model_store();
        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let message_scalar =
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Test metrics".to_string())));
        let model_scalar = ColumnarValue::Scalar(ScalarValue::Utf8(Some("test-model".to_string())));

        let args = ScalarFunctionArgs {
            args: vec![message_scalar, model_scalar],
            arg_fields: vec![],
            number_rows: 1,
            return_field: Arc::new(arrow_schema::Field::new("result", DataType::Utf8, false)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        let result = udf
            .invoke_async_with_args(args)
            .await
            .expect("UDF should execute successfully");

        // Verify we got a result back
        let ColumnarValue::Array(result) = result else {
            panic!("expected Array result");
        };

        let string_array = result
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");

        assert_eq!(string_array.len(), 1);
        assert!(string_array.value(0).contains("Response from test-model"));

        // Note: Metrics are emitted via tracing::debug! calls in invoke_async_with_args
        // and process_single_message_stream. These can be verified by enabling debug logging
        // and checking for events with target "datafusion::physical_plan::metrics"
    }

    // ---- Rate-limited concurrency tests ----

    /// A mock Chat that tracks max concurrent calls.
    struct ConcurrencyTrackingChat {
        name: String,
        concurrent: Arc<std::sync::atomic::AtomicUsize>,
        max_concurrent: Arc<std::sync::atomic::AtomicUsize>,
        delay: std::time::Duration,
    }

    #[async_trait]
    impl Chat for ConcurrencyTrackingChat {
        fn as_sql(&self) -> Option<&dyn llms::chat::nsql::SqlGeneration> {
            None
        }

        async fn chat_stream(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, async_openai::error::OpenAIError> {
            use std::sync::atomic::Ordering;

            // Track concurrent calls
            let current = self.concurrent.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_concurrent.fetch_max(current, Ordering::SeqCst);

            // Simulate LLM latency
            tokio::time::sleep(self.delay).await;

            self.concurrent.fetch_sub(1, Ordering::SeqCst);

            let response_text = format!("Response from {}", self.name);
            Ok(llms::streaming_utils::create_mock_streaming_response(
                self.name.clone(),
                vec![response_text],
                None,
            ))
        }

        async fn chat_request(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<CreateChatCompletionResponse, async_openai::error::OpenAIError> {
            Ok(CreateChatCompletionResponse {
                id: "test".to_string(),
                model: self.name.clone(),
                object: "chat.completion".to_string(),
                created: 0,
                choices: vec![],
                usage: None,
                #[expect(deprecated)]
                system_fingerprint: None,
                service_tier: None,
            })
        }
    }

    #[tokio::test]
    async fn test_rate_limited_concurrency() {
        use std::num::NonZeroU32;
        use std::sync::atomic::Ordering;

        let concurrent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_concurrent = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let model: Arc<dyn Chat> = Arc::new(ConcurrencyTrackingChat {
            name: "rate-limited-model".to_string(),
            concurrent: Arc::clone(&concurrent),
            max_concurrent: Arc::clone(&max_concurrent),
            delay: std::time::Duration::from_millis(100),
        });

        let mut store = HashMap::new();
        store.insert("rate-limited-model".to_string(), Arc::clone(&model));
        let model_store = Arc::new(RwLock::new(store));

        // Create rate controller with max 2 concurrent requests
        let rate_controller = RateController::builder()
            .with_max_concurrent_requests(2)
            .add_quota(governor::Quota::per_minute(
                NonZeroU32::new(10000).expect("non-zero"),
            ))
            .build();

        let mut rc_store = HashMap::new();
        rc_store.insert("rate-limited-model".to_string(), rate_controller);
        let rate_controllers = Arc::new(RwLock::new(rc_store));

        let udf = Ai::new(
            model_store,
            Arc::default(),
            rate_controllers,
            RuntimeStatus::new(),
        );

        let messages = Arc::new(arrow::array::StringArray::from(vec![
            Some("msg1"),
            Some("msg2"),
            Some("msg3"),
            Some("msg4"),
            Some("msg5"),
            Some("msg6"),
        ]));

        let result = udf
            .process_messages(
                model,
                "rate-limited-model",
                messages,
                Some(
                    RateController::builder()
                        .with_max_concurrent_requests(2)
                        .add_quota(governor::Quota::per_minute(
                            NonZeroU32::new(10000).expect("non-zero"),
                        ))
                        .build(),
                ),
                100, // high fallback - should not be the bottleneck
            )
            .await
            .expect("should process messages");

        let string_array = result
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");

        // All 6 messages should complete
        assert_eq!(string_array.len(), 6);
        for i in 0..6 {
            assert!(
                string_array
                    .value(i)
                    .contains("Response from rate-limited-model"),
                "Row {} should have response",
                i
            );
        }

        // Max concurrency should be at most 2 (rate controller enforces this)
        let observed_max = max_concurrent.load(Ordering::SeqCst);
        assert!(
            observed_max <= 2,
            "Max concurrent calls should be <= 2, but was {}",
            observed_max
        );
    }

    #[tokio::test]
    async fn test_no_rate_controller_uses_fallback_parallelism() {
        let concurrent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_concurrent = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let model: Arc<dyn Chat> = Arc::new(ConcurrencyTrackingChat {
            name: "no-rc-model".to_string(),
            concurrent: Arc::clone(&concurrent),
            max_concurrent: Arc::clone(&max_concurrent),
            delay: std::time::Duration::from_millis(50),
        });

        let mut store = HashMap::new();
        store.insert("no-rc-model".to_string(), Arc::clone(&model));
        let model_store = Arc::new(RwLock::new(store));

        let udf = Ai::new(
            model_store,
            Arc::default(),
            empty_rate_controllers(),
            RuntimeStatus::new(),
        );

        let messages = Arc::new(arrow::array::StringArray::from(vec![
            Some("msg1"),
            Some("msg2"),
            Some("msg3"),
            Some("msg4"),
        ]));

        let result = udf
            .process_messages(
                model,
                "no-rc-model",
                messages,
                None, // No rate controller
                2,    // Fallback parallelism of 2
            )
            .await
            .expect("should process messages");

        let string_array = result
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("should cast to StringArray");
        assert_eq!(string_array.len(), 4);

        // Without rate controller, parallelism is min(fallback=2, batch=4) = 2
        let observed_max = max_concurrent.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            observed_max <= 2,
            "Max concurrent calls should be <= 2 (fallback parallelism), but was {}",
            observed_max
        );
    }

    /// `ai()` as a GROUP BY or ORDER BY key, with [`AsyncCallPlacement`] registered as the
    /// runtime does.
    ///
    /// [`AsyncCallPlacement`]: crate::async_placement::AsyncCallPlacement
    #[tokio::test]
    async fn ai_in_group_by_and_order_by() {
        use arrow::array::{Int32Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use arrow::util::pretty::pretty_format_batches;
        use arrow_schema::Schema;
        use datafusion::prelude::SessionContext;

        let ctx = SessionContext::new();
        ctx.register_udf(
            Ai::new(
                create_test_model_store(),
                Arc::default(),
                empty_rate_controllers(),
                RuntimeStatus::new(),
            )
            .into_async_udf()
            .into_scalar_udf(),
        );
        ctx.add_optimizer_rule(Arc::new(crate::async_placement::AsyncCallPlacement));
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("category", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["toys", "books", "toys", "games"])),
            ],
        )
        .expect("should create RecordBatch");
        ctx.register_batch("t", batch)
            .expect("should register table");

        let query = async |sql: &str| {
            let batches = ctx
                .sql(sql)
                .await
                .expect("should plan")
                .collect()
                .await
                .expect("should execute");
            pretty_format_batches(&batches)
                .expect("should format")
                .to_string()
        };

        assert_eq!(
            query("SELECT ai(category) AS c, count(*) AS n FROM t GROUP BY c ORDER BY c").await,
            "\
+---------------------------------+---+
| c                               | n |
+---------------------------------+---+
| Response from test-model: books | 1 |
| Response from test-model: games | 1 |
| Response from test-model: toys  | 2 |
+---------------------------------+---+"
        );
        assert_eq!(
            query("SELECT id FROM t ORDER BY ai(category) DESC, id").await,
            "\
+----+
| id |
+----+
| 1  |
| 3  |
| 4  |
| 2  |
+----+"
        );
    }
}
