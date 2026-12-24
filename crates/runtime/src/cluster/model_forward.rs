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
//! runs it on its local model and streams the answer back. Every other executor, such as one
//! that runs the `ai()` function in a stage of a distributed query, sends its requests for the
//! model to the scheduler, which forwards them the same way.
//!
//! The scheduler's request travels as a Flight `DoAction` to the executor's Flight server: the
//! connection the scheduler already sends executor-bound scans over, which cluster mTLS secures.
//! The executor runs it only for the scheduler (see [`may_forward`]). An executor's request
//! travels on its connection to the scheduler's cluster service, which it resolves secrets over
//! and which cluster mTLS secures too. The scheduler relays it only for a connected executor
//! that presents the certificate it registered with. No node logs a request or an answer.

use std::pin::Pin;
use std::sync::Arc;

use arrow_flight::Action;
use async_openai::error::{ApiError, OpenAIError};
use async_openai::types::chat::{
    ChatCompletionResponseStream, CreateChatCompletionRequest, CreateChatCompletionResponse,
    CreateChatCompletionStreamResponse,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use llms::chat::{ApiErrorKind, Chat, TokenLimits, nsql::SqlGeneration};
use runtime_cluster::{ExecutorRegistry, ModelGroup, RankState};
use runtime_proto::ModelChatRequest;
use runtime_request_context::{AsyncMarker, RequestContext};
use serde::{Deserialize, Serialize};
use tonic::{Request, Response, Status};

use super::model_placement::{ModelPlacements, SchedulerLink};
use super::peer::{ClusterPeerRole, cluster_peer_role};

/// The Flight action that runs a chat request on the model an executor holds as rank 0.
pub(crate) const CHAT_ACTION: &str = "ClusterModelChat";

type ReplyStream = Pin<Box<dyn Stream<Item = Result<arrow_flight::Result, Status>> + Send>>;

/// The messages of an answer, each an encoded [`ForwardedReply`].
pub(crate) type ReplyBodies = Pin<Box<dyn Stream<Item = Result<Bytes, Status>> + Send>>;

/// What the node that forwards a request sends: the model, the request after that node's own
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
    let replies: ReplyBodies = if forwarded.stream {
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
    let replies = replies.map(|body| body.map(|body| arrow_flight::Result { body }));
    Ok(Response::new(Box::pin(context.scope_stream(replies))))
}

/// Relays a request that an executor sent for a model this scheduler places on the executors
/// to the executor that holds the model as rank 0, and returns that executor's answer as it gave
/// it. A request this scheduler cannot forward now is answered with why, as one message.
pub(crate) async fn relay(
    registry: Arc<ExecutorRegistry>,
    body: &[u8],
) -> Result<ReplyBodies, Status> {
    // The parse error is not quoted: it can hold part of the request.
    let forwarded: ForwardedRequest = serde_json::from_slice(body)
        .map_err(|_| Status::invalid_argument("The model request is not a valid chat request."))?;
    let chat = ForwardedChat::new(forwarded.model, registry);
    Ok(
        match chat.forward(forwarded.request, forwarded.stream).await {
            Ok(replies) => replies,
            Err(e) => one(encode(&ForwardedReply::Error(api_error_of(e)))),
        },
    )
}

fn one(reply: Result<Bytes, Status>) -> ReplyBodies {
    Box::pin(futures::stream::once(async move { reply }))
}

fn encode(reply: &ForwardedReply) -> Result<Bytes, Status> {
    serde_json::to_vec(reply)
        .map(Bytes::from)
        .map_err(|e| Status::internal(format!("Could not encode the model's answer: {e}")))
}

/// `request` for `model`, encoded to forward.
fn encode_request(
    model: &str,
    stream: bool,
    request: CreateChatCompletionRequest,
) -> Result<Vec<u8>, OpenAIError> {
    serde_json::to_vec(&ForwardedRequest {
        model: model.to_string(),
        stream,
        request,
    })
    .map_err(|e| {
        OpenAIError::InvalidArgument(format!(
            "Could not encode the request for model '{model}': {e}"
        ))
    })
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

/// An error for a model that cannot serve requests now and may once its placement settles.
fn unavailable(message: String) -> ApiError {
    ApiError {
        r#type: Some(ApiErrorKind::Unavailable.error_type().to_string()),
        ..api_error(message)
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
    ) -> Result<ReplyBodies, OpenAIError> {
        let executor = serving_executor(&self.model, self.registry.model_group(&self.model))
            .map_err(OpenAIError::ApiError)?;
        let client = self
            .registry
            .flight_sql_clients_handle()
            .read()
            .await
            .get(&executor)
            .cloned()
            .ok_or_else(|| {
                OpenAIError::ApiError(unavailable(format!(
                    "Executor '{executor}', which serves model '{}', is not connected to the scheduler. Retry once it is.",
                    self.model
                )))
            })?;
        let body = encode_request(&self.model, stream, request)?;
        let mut flight = client.inner().clone();
        flight
            .do_action(Action {
                r#type: CHAT_ACTION.to_string(),
                body: body.into(),
            })
            .await
            .map(|response| -> ReplyBodies {
                Box::pin(
                    response
                        .into_inner()
                        .map(|reply| reply.map(|reply| reply.body)),
                )
            })
            .map_err(|status| {
                let message = format!(
                    "Executor '{executor}' did not run model '{}': {}",
                    self.model,
                    status.message()
                );
                OpenAIError::ApiError(if status.code() == tonic::Code::Unavailable {
                    unavailable(message)
                } else {
                    api_error(message)
                })
            })
    }
}

/// The executor that serves `model`, rank 0 of its `group`, or why the group cannot serve it
/// now: a rank failed to load, or it still loads or has no executor, which may settle.
fn serving_executor(model: &str, group: Option<ModelGroup>) -> Result<String, ApiError> {
    let Some(group) = group else {
        return Err(unavailable(format!(
            "Model '{model}' is not loaded on any executor yet. Retry once it is ready."
        )));
    };
    let Some(rank) = group.not_ready() else {
        return group
            .rank_zero_executor()
            .map(str::to_string)
            .ok_or_else(|| api_error(format!("Model '{model}' has no executor for rank 0.")));
    };
    let executor = rank.executor.as_deref().unwrap_or_default();
    let error = rank.held.as_ref().map_or("", |held| held.error.as_str());
    Err(match (rank.rank, rank.state()) {
        (0, RankState::Error) => api_error(format!(
            "Model '{model}' failed to load on executor '{executor}', so it cannot serve requests. Cause: {error}"
        )),
        (0, _) => unavailable(format!(
            "Model '{model}' is still loading on executor '{executor}'. Retry once it is ready."
        )),
        (r, RankState::Error) => api_error(format!(
            "Model '{model}' failed to load rank {r} on executor '{executor}', so it cannot serve requests. Cause: {error}"
        )),
        (r, RankState::Missing) => unavailable(format!(
            "Model '{model}' has no executor for rank {r} ({}), so it cannot serve requests. Retry once the scheduler places it again.",
            rank.host
        )),
        (r, _) => unavailable(format!(
            "Model '{model}' is still loading rank {r} on executor '{executor}'. Retry once it is ready."
        )),
    })
}

/// The answer in `reply`, or the error it carries.
fn decode(reply: Result<Bytes, Status>) -> Result<ForwardedReply, OpenAIError> {
    let reply = reply.map_err(|status| {
        OpenAIError::ApiError(api_error(format!(
            "The executor's answer ended early: {}",
            status.message()
        )))
    })?;
    // The parse error is not quoted: it can hold part of the answer.
    serde_json::from_slice(&reply).map_err(|_| {
        OpenAIError::ApiError(api_error(
            "The executor's answer could not be read.".to_string(),
        ))
    })
}

/// The whole response in the first of `replies`, the answer to a request that does not stream.
async fn whole_answer(
    model: &str,
    mut replies: ReplyBodies,
) -> Result<CreateChatCompletionResponse, OpenAIError> {
    match replies.next().await.map(decode).transpose()? {
        Some(ForwardedReply::Response(response)) => Ok(*response),
        Some(ForwardedReply::Error(error)) => Err(OpenAIError::ApiError(error)),
        Some(ForwardedReply::Chunk(_)) | None => Err(OpenAIError::ApiError(api_error(format!(
            "The executor that serves model '{model}' sent no answer."
        )))),
    }
}

/// The chunks in `replies`, the answer to a request that streams.
fn streamed_answer(replies: ReplyBodies) -> ChatCompletionResponseStream {
    Box::pin(replies.map(|reply| match decode(reply)? {
        ForwardedReply::Chunk(chunk) => Ok(*chunk),
        ForwardedReply::Error(error) => Err(OpenAIError::ApiError(error)),
        ForwardedReply::Response(_) => Err(OpenAIError::ApiError(api_error(
            "The executor answered a streamed request with a whole response.".to_string(),
        ))),
    }))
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
        whole_answer(&self.model, self.forward(req, false).await?).await
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        Ok(streamed_answer(self.forward(req, true).await?))
    }
}

/// A chat model on an executor that does not serve it as rank 0: it sends each request to the
/// scheduler, which forwards it to the executor that does. This executor applies its own
/// defaults and tools above it, as for any model. On an executor that holds the model as a rank
/// other than 0, it keeps that rank's share of the model, through which this executor serves
/// its GPU to rank 0.
pub(crate) struct SchedulerChat {
    model: String,
    link: SchedulerLink,
    share: Option<Arc<dyn Chat>>,
}

impl SchedulerChat {
    pub(crate) fn new(model: impl Into<String>, link: SchedulerLink) -> Self {
        Self {
            model: model.into(),
            link,
            share: None,
        }
    }

    /// Keeps `share`, this executor's share of the model as a rank other than 0, for as long as
    /// the model is loaded: its health is the model's on this executor.
    pub(crate) fn holding(self, share: Arc<dyn Chat>) -> Self {
        Self {
            share: Some(share),
            ..self
        }
    }

    /// Sends `request` to the scheduler and returns the messages of rank 0's answer.
    async fn forward(
        &self,
        request: CreateChatCompletionRequest,
        stream: bool,
    ) -> Result<ReplyBodies, OpenAIError> {
        let body = encode_request(&self.model, stream, request)?;
        let mut client = self.link.client.clone();
        client
            .model_chat(ModelChatRequest {
                executor_id: self.link.executor_id.clone(),
                body,
            })
            .await
            .map(|response| -> ReplyBodies {
                Box::pin(
                    response
                        .into_inner()
                        .map(|reply| reply.map(|reply| Bytes::from(reply.body))),
                )
            })
            .map_err(|status| {
                let message = format!(
                    "The scheduler did not run model '{}': {}",
                    self.model,
                    status.message()
                );
                OpenAIError::ApiError(if status.code() == tonic::Code::Unavailable {
                    unavailable(message)
                } else {
                    api_error(message)
                })
            })
    }
}

#[async_trait]
impl Chat for SchedulerChat {
    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }

    /// Healthy without a request: the scheduler answers one with why rank 0 cannot serve it
    /// yet. On a rank other than 0, healthy while this executor serves its GPU to rank 0.
    async fn health(&self) -> llms::chat::Result<()> {
        match &self.share {
            Some(share) => share.health().await,
            None => Ok(()),
        }
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        whole_answer(&self.model, self.forward(req, false).await?).await
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        Ok(streamed_answer(self.forward(req, true).await?))
    }
}

#[cfg(test)]
mod tests {
    use runtime_cluster::GroupRank;
    use runtime_proto::{HeldModel, HeldModelState};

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

    fn rank(rank: usize, executor: Option<&str>, state: HeldModelState, error: &str) -> GroupRank {
        let held = executor.map(|_| {
            let mut held = HeldModel {
                model: "qwen".to_string(),
                sequence: 3,
                rank: u32::try_from(rank).unwrap_or_default(),
                ranks: vec!["127.0.0.1".to_string(), "127.0.0.2".to_string()],
                error: error.to_string(),
                ..HeldModel::default()
            };
            held.set_state(state);
            held
        });
        GroupRank {
            rank,
            host: format!("127.0.0.{}", rank + 1),
            executor: executor.map(str::to_string),
            held,
        }
    }

    /// The executor, or the error's kind and message, of `serving_executor`.
    fn outcome(served: Result<String, ApiError>) -> Result<String, (Option<ApiErrorKind>, String)> {
        served.map_err(|e| (ApiErrorKind::of(&e), e.message))
    }

    /// `outcome` for a model placed with `ranks`.
    fn serving(
        model: &str,
        ranks: Vec<GroupRank>,
    ) -> Result<String, (Option<ApiErrorKind>, String)> {
        outcome(serving_executor(
            model,
            Some(ModelGroup { sequence: 3, ranks }),
        ))
    }

    fn later(message: &str) -> Result<String, (Option<ApiErrorKind>, String)> {
        Err((Some(ApiErrorKind::Unavailable), message.to_string()))
    }

    fn failed(message: &str) -> Result<String, (Option<ApiErrorKind>, String)> {
        Err((None, message.to_string()))
    }

    #[test]
    fn a_request_before_each_rank_is_ready_says_which_model_rank_and_executor() {
        assert_eq!(
            outcome(serving_executor("qwen", None)),
            later("Model 'qwen' is not loaded on any executor yet. Retry once it is ready.")
        );
        assert_eq!(
            serving(
                "qwen",
                vec![rank(0, Some("executor-0"), HeldModelState::Loading, "")]
            ),
            later(
                "Model 'qwen' is still loading on executor 'executor-0'. Retry once it is ready."
            )
        );
        assert_eq!(
            serving(
                "qwen",
                vec![rank(
                    0,
                    Some("executor-0"),
                    HeldModelState::Error,
                    "out of memory"
                )]
            ),
            failed(
                "Model 'qwen' failed to load on executor 'executor-0', so it cannot serve requests. Cause: out of memory"
            )
        );
        assert_eq!(
            serving(
                "qwen",
                vec![rank(0, Some("executor-0"), HeldModelState::Ready, "")]
            ),
            Ok("executor-0".to_string())
        );
        let ready = rank(0, Some("executor-0"), HeldModelState::Ready, "");
        assert_eq!(
            serving(
                "qwen",
                vec![
                    ready.clone(),
                    rank(1, None, HeldModelState::Unspecified, "")
                ]
            ),
            later(
                "Model 'qwen' has no executor for rank 1 (127.0.0.2), so it cannot serve requests. Retry once the scheduler places it again."
            )
        );
        assert_eq!(
            serving(
                "qwen",
                vec![
                    ready.clone(),
                    rank(1, Some("executor-1"), HeldModelState::Loading, "")
                ]
            ),
            later(
                "Model 'qwen' is still loading rank 1 on executor 'executor-1'. Retry once it is ready."
            )
        );
        assert_eq!(
            serving(
                "qwen",
                vec![
                    ready.clone(),
                    rank(1, Some("executor-1"), HeldModelState::Error, "no GPU")
                ]
            ),
            failed(
                "Model 'qwen' failed to load rank 1 on executor 'executor-1', so it cannot serve requests. Cause: no GPU"
            )
        );
        assert_eq!(
            serving(
                "qwen",
                vec![
                    ready,
                    rank(1, Some("executor-1"), HeldModelState::Ready, "")
                ]
            ),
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
