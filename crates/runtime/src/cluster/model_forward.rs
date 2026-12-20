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

//! A model the scheduler places on the executors runs there, never on the scheduler. The
//! scheduler forwards each chat request for it to the executor that holds it as rank 0, which
//! runs it on its local model and streams the answer back.
//!
//! The request travels as a Flight `DoAction` to the executor's Flight server: the connection
//! the scheduler already sends executor-bound scans over, which cluster mTLS secures. The
//! executor runs it only for the scheduler (see [`may_forward`]). Neither side logs a request
//! or an answer.

use std::pin::Pin;
use std::sync::Arc;

use arrow_flight::Action;
use async_openai::error::{ApiError, OpenAIError};
use async_openai::types::chat::{
    ChatCompletionResponseStream, CreateChatCompletionRequest, CreateChatCompletionResponse,
    CreateChatCompletionStreamResponse,
};
use async_trait::async_trait;
use futures::{Stream, StreamExt};
use llms::chat::{Chat, TokenLimits, nsql::SqlGeneration};
use runtime_cluster::{ExecutorRegistry, RankZero};
use runtime_proto::HeldModelState;
use runtime_request_context::{AsyncMarker, RequestContext};
use serde::{Deserialize, Serialize};
use tonic::{Request, Response, Status};

use super::model_placement::ModelPlacements;
use super::peer::{ClusterPeerRole, cluster_peer_role};

/// The Flight action that runs a chat request on the model an executor holds as rank 0.
pub(crate) const CHAT_ACTION: &str = "ClusterModelChat";

type ReplyStream = Pin<Box<dyn Stream<Item = Result<arrow_flight::Result, Status>> + Send>>;

/// What the scheduler sends the executor: the model, the request after the scheduler's own
/// processing (its defaults and tools), and whether to stream the answer.
#[derive(Debug, Serialize, Deserialize)]
struct ForwardedRequest {
    model: String,
    stream: bool,
    request: CreateChatCompletionRequest,
}

/// One message of the executor's answer.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ForwardedReply {
    Response(Box<CreateChatCompletionResponse>),
    Chunk(Box<CreateChatCompletionStreamResponse>),
    Error(ApiError),
}

/// Whether the cluster node that sent a request, by its `role`, may have this executor run a
/// model for it: the scheduler, identified by its certificate under cluster mTLS, or any node of
/// a cluster that runs without mTLS (`--allow-insecure-connections`), where no node is
/// identified. This is the rule for `executor_table()`, the other request only the scheduler
/// sends an executor. A peer executor, or a request that did not arrive on an executor's Flight
/// server, may not.
pub(crate) fn may_forward(role: Option<ClusterPeerRole>) -> bool {
    matches!(
        role,
        Some(ClusterPeerRole::Scheduler | ClusterPeerRole::Unauthenticated)
    )
}

/// Runs a forwarded chat request on the model this executor serves as rank 0, and streams the
/// answer back: one message for a request that does not stream, one per chunk for one that
/// does. A failure of the model is sent as a message too, with the error the model gave.
pub(crate) async fn serve(
    placements: &ModelPlacements,
    request: Request<Action>,
) -> Result<Response<ReplyStream>, Status> {
    let context = RequestContext::current(AsyncMarker::new().await);
    if !may_forward(cluster_peer_role(&context)) {
        return Err(Status::permission_denied(
            "Only the cluster scheduler may run a model on an executor.",
        ));
    }
    // The parse error is not quoted: it can hold part of the request.
    let forwarded: ForwardedRequest = serde_json::from_slice(&request.get_ref().body)
        .map_err(|_| Status::invalid_argument("The model request is not a valid chat request."))?;
    let Some(model) = placements.served(&forwarded.model) else {
        return Err(Status::unavailable(format!(
            "Model '{}' is not loaded as rank 0 on this executor.",
            forwarded.model
        )));
    };
    let replies: ReplyStream = if forwarded.stream {
        match model.chat_stream(forwarded.request).await {
            Ok(chunks) => Box::pin(chunks.map(|chunk| {
                encode(&match chunk {
                    Ok(chunk) => ForwardedReply::Chunk(Box::new(chunk)),
                    Err(e) => ForwardedReply::Error(api_error_of(e)),
                })
            })),
            Err(e) => one(encode(&ForwardedReply::Error(api_error_of(e)))),
        }
    } else {
        let reply = match model.chat_request(forwarded.request).await {
            Ok(response) => ForwardedReply::Response(Box::new(response)),
            Err(e) => ForwardedReply::Error(api_error_of(e)),
        };
        one(encode(&reply))
    };
    Ok(Response::new(Box::pin(context.scope_stream(replies))))
}

fn one(reply: Result<arrow_flight::Result, Status>) -> ReplyStream {
    Box::pin(futures::stream::once(async move { reply }))
}

fn encode(reply: &ForwardedReply) -> Result<arrow_flight::Result, Status> {
    serde_json::to_vec(reply)
        .map(|body| arrow_flight::Result { body: body.into() })
        .map_err(|e| Status::internal(format!("Could not encode the model's answer: {e}")))
}

/// The error a client of the scheduler gets for `error`: the model's own API error as it gave
/// it, so its kind is kept, or else one with its message.
fn api_error_of(error: OpenAIError) -> ApiError {
    match error {
        OpenAIError::ApiError(api) => api,
        other => api_error(other.to_string()),
    }
}

fn api_error(message: String) -> ApiError {
    ApiError {
        message,
        r#type: None,
        param: None,
        code: None,
    }
}

/// A chat model on the scheduler that forwards each request to the executor that holds the
/// model as rank 0. The scheduler applies its own defaults and tools above it, as for any model.
pub(crate) struct ForwardedChat {
    model: String,
    registry: Arc<ExecutorRegistry>,
}

impl ForwardedChat {
    pub(crate) fn new(model: impl Into<String>, registry: Arc<ExecutorRegistry>) -> Self {
        Self {
            model: model.into(),
            registry,
        }
    }

    /// Sends `request` to the model's rank 0 and returns the messages of its answer.
    async fn forward(
        &self,
        request: CreateChatCompletionRequest,
        stream: bool,
    ) -> Result<tonic::Streaming<arrow_flight::Result>, OpenAIError> {
        let executor = serving_executor(&self.model, self.registry.rank_zero(&self.model))
            .map_err(|message| OpenAIError::ApiError(api_error(message)))?;
        let client = self
            .registry
            .flight_sql_clients_handle()
            .read()
            .await
            .get(&executor)
            .cloned()
            .ok_or_else(|| {
                OpenAIError::ApiError(api_error(format!(
                    "Executor '{executor}', which serves model '{}', is not connected to the scheduler. Retry once it is.",
                    self.model
                )))
            })?;
        let body = serde_json::to_vec(&ForwardedRequest {
            model: self.model.clone(),
            stream,
            request,
        })
        .map_err(|e| {
            OpenAIError::InvalidArgument(format!(
                "Could not encode the request for model '{}': {e}",
                self.model
            ))
        })?;
        let mut flight = client.inner().clone();
        flight
            .do_action(Action {
                r#type: CHAT_ACTION.to_string(),
                body: body.into(),
            })
            .await
            .map(Response::into_inner)
            .map_err(|status| {
                OpenAIError::ApiError(api_error(format!(
                    "Executor '{executor}' did not run model '{}': {}",
                    self.model,
                    status.message()
                )))
            })
    }
}

/// The executor that serves `model` by its `rank_zero`, or why no executor serves it now.
fn serving_executor(model: &str, rank_zero: Option<RankZero>) -> Result<String, String> {
    let Some(RankZero { executor, held }) = rank_zero else {
        return Err(format!(
            "Model '{model}' is not loaded on any executor yet. Retry once it is ready."
        ));
    };
    match held.state() {
        HeldModelState::Ready => Ok(executor),
        HeldModelState::Error => Err(format!(
            "Model '{model}' failed to load on executor '{executor}', so it cannot serve requests. Cause: {}",
            held.error
        )),
        HeldModelState::Loading | HeldModelState::Unspecified => Err(format!(
            "Model '{model}' is still loading on executor '{executor}'. Retry once it is ready."
        )),
    }
}

/// The answer in `reply`, or the error it carries.
fn decode(reply: Result<arrow_flight::Result, Status>) -> Result<ForwardedReply, OpenAIError> {
    let reply = reply.map_err(|status| {
        OpenAIError::ApiError(api_error(format!(
            "The executor's answer ended early: {}",
            status.message()
        )))
    })?;
    // The parse error is not quoted: it can hold part of the answer.
    serde_json::from_slice(&reply.body).map_err(|_| {
        OpenAIError::ApiError(api_error(
            "The executor's answer could not be read.".to_string(),
        ))
    })
}

#[async_trait]
impl Chat for ForwardedChat {
    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }

    /// Ready once the executor that holds the model as rank 0 reports it loaded: the scheduler's
    /// status of the model follows that report, so the scheduler sends no request to check.
    async fn health(&self) -> llms::chat::Result<()> {
        Ok(())
    }

    async fn token_limits(&self) -> TokenLimits {
        self.registry
            .rank_zero(&self.model)
            .map_or_default(|rank_zero| TokenLimits {
                context_window: rank_zero.held.context_window,
                max_output_tokens: rank_zero.held.max_output_tokens,
            })
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let mut replies = self.forward(req, false).await?;
        match replies.next().await.map(decode).transpose()? {
            Some(ForwardedReply::Response(response)) => Ok(*response),
            Some(ForwardedReply::Error(error)) => Err(OpenAIError::ApiError(error)),
            Some(ForwardedReply::Chunk(_)) | None => {
                Err(OpenAIError::ApiError(api_error(format!(
                    "The executor that serves model '{}' sent no answer.",
                    self.model
                ))))
            }
        }
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        let replies = self.forward(req, true).await?;
        Ok(Box::pin(replies.map(|reply| match decode(reply)? {
            ForwardedReply::Chunk(chunk) => Ok(*chunk),
            ForwardedReply::Error(error) => Err(OpenAIError::ApiError(error)),
            ForwardedReply::Response(_) => Err(OpenAIError::ApiError(api_error(
                "The executor answered a streamed request with a whole response.".to_string(),
            ))),
        })))
    }
}

#[cfg(test)]
mod tests {
    use runtime_proto::HeldModel;

    use super::*;

    #[test]
    fn only_the_scheduler_or_an_unauthenticated_cluster_may_run_a_model_on_an_executor() {
        assert!(may_forward(Some(ClusterPeerRole::Scheduler)));
        assert!(
            may_forward(Some(ClusterPeerRole::Unauthenticated)),
            "a cluster without mTLS identifies no node, as for executor_table()"
        );
        assert!(
            !may_forward(Some(ClusterPeerRole::Executor)),
            "a peer executor may not"
        );
        assert!(
            !may_forward(None),
            "nor a request that did not arrive on an executor's Flight server"
        );
    }

    fn rank_zero(state: HeldModelState, error: &str) -> RankZero {
        let mut held = HeldModel {
            model: "qwen".to_string(),
            sequence: 3,
            rank: 0,
            ranks: vec!["127.0.0.1".to_string()],
            error: error.to_string(),
            ..HeldModel::default()
        };
        held.set_state(state);
        RankZero {
            executor: "executor-0".to_string(),
            held,
        }
    }

    #[test]
    fn a_request_before_rank_0_is_ready_says_which_model_and_executor() {
        assert_eq!(
            serving_executor("qwen", None),
            Err("Model 'qwen' is not loaded on any executor yet. Retry once it is ready.".into())
        );
        assert_eq!(
            serving_executor("qwen", Some(rank_zero(HeldModelState::Loading, ""))),
            Err(
                "Model 'qwen' is still loading on executor 'executor-0'. Retry once it is ready."
                    .into()
            )
        );
        assert_eq!(
            serving_executor("qwen", Some(rank_zero(HeldModelState::Error, "out of memory"))),
            Err("Model 'qwen' failed to load on executor 'executor-0', so it cannot serve requests. Cause: out of memory".into())
        );
        assert_eq!(
            serving_executor("qwen", Some(rank_zero(HeldModelState::Ready, ""))),
            Ok("executor-0".to_string())
        );
    }

    #[test]
    fn an_answer_and_an_error_reach_the_scheduler_as_the_executor_sent_them() {
        let response: CreateChatCompletionResponse = serde_json::from_value(serde_json::json!({
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "created": 1,
            "model": "qwen",
            "choices": [{
                "index": 0,
                "message": { "role": "assistant", "content": "144" },
                "finish_reason": "stop"
            }]
        }))
        .expect("a response");
        let sent = encode(&ForwardedReply::Response(Box::new(response.clone())));
        match decode(sent).expect("decoded") {
            ForwardedReply::Response(got) => assert_eq!(*got, response),
            other => panic!("expected the response, got {other:?}"),
        }

        let refused = ApiError {
            message: "max_tokens is too large".to_string(),
            r#type: Some("invalid_request_error".to_string()),
            param: Some("max_tokens".to_string()),
            code: None,
        };
        let sent = encode(&ForwardedReply::Error(refused));
        match decode(sent).expect("decoded") {
            ForwardedReply::Error(got) => {
                assert_eq!(got.message, "max_tokens is too large");
                assert_eq!(
                    got.r#type.as_deref(),
                    Some("invalid_request_error"),
                    "the kind is kept, so the scheduler answers with the same status"
                );
            }
            other => panic!("expected the error, got {other:?}"),
        }
    }
}
