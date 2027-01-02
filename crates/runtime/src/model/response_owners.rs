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

//! Binds what a Responses API provider stores to the caller Spice returned it to.
//!
//! A provider that keeps responses (`OpenAI`, Azure `OpenAI`, `xAI`) gives each response and
//! each of its output items an id, and a later request that names one of those ids has the
//! provider read the stored input and output back into the conversation: a
//! `previous_response_id`, an `item_reference` input item, a reasoning input item sent by id
//! without its encrypted content, or an MCP approval response naming its request. A
//! `conversation` names a conversation stored at the provider the same way. Every Spice model
//! calls its provider with one account, so to the provider every caller is the same: an id
//! alone would let any caller continue any other caller's conversation and read what it holds.
//!
//! [`ResponseOwners`] records, for each id Spice returns, the caller it returned it to, and
//! [`OwnedResponses`] refuses a request that names an id it did not return to that caller.
//! An id Spice never returned, or no longer holds, is refused the same way, so a refusal
//! does not say whether another caller's response exists. Spice never returns a conversation
//! id (conversations are created at the provider, outside Spice), so it cannot tell whose a
//! conversation is, and refuses every `conversation`.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_openai::error::{ApiError, OpenAIError};
use async_openai::types::responses::{
    CreateResponse, InputItem, InputParam, Item as ResponseItem, OutputItem, Response,
    ResponseStream, ResponseStreamEvent,
};
use async_trait::async_trait;
use futures::Stream;
use llms::chat::nsql::SqlGeneration;
use llms::responses::{Responses, Result as ResponsesResult};
use runtime_request_context::{AsyncMarker, RequestContext};

use super::tool_trace::CallerScope;

/// Bound on the summed weight of every recorded id (see [`entry_weight`]). At the bound, the
/// least recently used id is evicted, and a request that names it is refused as one naming
/// an id Spice never returned. A newly returned id is always kept (see
/// [`ResponseOwners::with_capacity`]).
const MAX_CAPACITY_BYTES: u64 = 64 * 1024 * 1024;

/// The bytes an entry is counted as: its id, the caller's id, and the entry's own overhead.
fn entry_weight(id: &str, owner: &CallerScope) -> u32 {
    let owner_len = match owner {
        CallerScope::Anonymous => 0,
        CallerScope::Principal(id) => id.len(),
    };
    u32::try_from(64 + id.len() + owner_len).unwrap_or(u32::MAX)
}

/// The caller each provider response and output item id was returned to, for every
/// Responses API model of a runtime, so that a conversation may move between models served by
/// the same provider.
pub(crate) struct ResponseOwners {
    owners: moka::sync::Cache<String, CallerScope>,
}

impl Default for ResponseOwners {
    fn default() -> Self {
        Self::with_capacity(MAX_CAPACITY_BYTES)
    }
}

impl ResponseOwners {
    /// Owners bounded to `max_capacity_bytes` of summed entry weight.
    ///
    /// The cache uses plain LRU eviction. Its default, `TinyLFU`, also has an admission policy
    /// that, once the cache is full, drops a new entry unless its key was looked up more often
    /// than the entries it would evict. A response id is new when it is recorded, so at the
    /// bound about half of the ids Spice returned were never kept, and their callers' own
    /// continuations were refused. LRU admits every new id and evicts the least recently used.
    fn with_capacity(max_capacity_bytes: u64) -> Self {
        Self {
            owners: moka::sync::Cache::builder()
                .weigher(|id: &String, owner: &CallerScope| entry_weight(id, owner))
                .max_capacity(max_capacity_bytes)
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .build(),
        }
    }

    /// Records that `id` was returned to `owner`. An id is returned to one caller only, so a
    /// recorded id keeps its first owner.
    fn record(&self, id: &str, owner: &CallerScope) {
        if id.is_empty() {
            return;
        }
        // Inserts only when the id is not recorded yet.
        self.owners.get_with_by_ref(id, || owner.clone());
    }

    /// Records the ids of `response` and of each of its output items as `owner`'s.
    fn record_response(&self, response: &Response, owner: &CallerScope) {
        self.record(&response.id, owner);
        for item in &response.output {
            self.record_item(item, owner);
        }
    }

    fn record_item(&self, item: &OutputItem, owner: &CallerScope) {
        if let Some(id) = output_item_id(item) {
            self.record(&id, owner);
        }
    }

    /// Whether `id` was returned to `caller`.
    fn is_owned_by(&self, id: &str, caller: &CallerScope) -> bool {
        self.owners.get(id).is_some_and(|owner| owner == *caller)
    }

    /// The first stored state `request` names that was not returned to `caller`.
    fn first_unowned(&self, request: &CreateResponse, caller: &CallerScope) -> Option<Unowned> {
        if request.conversation.is_some() {
            return Some(Unowned::Conversation);
        }
        if let Some(id) = &request.previous_response_id
            && !self.is_owned_by(id, caller)
        {
            return Some(Unowned::PreviousResponse(id.clone()));
        }
        if let InputParam::Items(items) = &request.input {
            for item in items {
                if let Some(id) = stored_item_id(item)
                    && !self.is_owned_by(id, caller)
                {
                    return Some(Unowned::Item(id.to_string()));
                }
            }
        }
        None
    }
}

/// Stored provider state a request names that Spice did not return to its caller.
#[derive(Debug, PartialEq, Eq)]
enum Unowned {
    /// `previous_response_id`, naming this response.
    PreviousResponse(String),
    /// An input item naming this stored item.
    Item(String),
    /// `conversation`, which Spice never returns and so never serves.
    Conversation,
}

/// The id of the stored item the provider reads back for `item`, when it reads one.
///
/// An `item_reference` is only an id. A reasoning item sent by id without its encrypted
/// content carries only the summary the caller saw: the provider reads the reasoning itself
/// from its store. An MCP approval response names the approval request, which the provider
/// reads back with the call it approves. Every other item carries its whole content, so the
/// provider has no stored item to read for it.
fn stored_item_id(item: &InputItem) -> Option<&str> {
    match item {
        InputItem::ItemReference(reference) => Some(reference.id.as_str()),
        InputItem::Item(ResponseItem::Reasoning(reasoning))
            if reasoning.encrypted_content.is_none() =>
        {
            reasoning.id.as_deref()
        }
        InputItem::Item(ResponseItem::McpApprovalResponse(response)) => {
            Some(response.approval_request_id.as_str())
        }
        InputItem::Item(_) | InputItem::EasyMessage(_) => None,
    }
}

/// The id of an output item, as the provider sent it. Each item type holds it in its own
/// field, so it is read from the item's wire form, which every type shares.
fn output_item_id(item: &OutputItem) -> Option<String> {
    let value = serde_json::to_value(item).ok()?;
    value.get("id")?.as_str().map(ToString::to_string)
}

/// The refusal of a request that names stored state Spice did not return to the caller. For
/// an id, it is the same whether the id belongs to another caller or to none, so it does not
/// say which.
fn unowned_error(unowned: &Unowned) -> OpenAIError {
    let (message, param, code) = match unowned {
        Unowned::PreviousResponse(id) => (
            unowned_id_message("Previous response", id),
            "previous_response_id",
            "previous_response_not_found",
        ),
        Unowned::Item(id) => (unowned_id_message("Item", id), "input", "item_not_found"),
        Unowned::Conversation => (
            CONVERSATION_MESSAGE.to_string(),
            "conversation",
            "unsupported_parameter",
        ),
    };
    OpenAIError::ApiError(ApiError {
        message,
        r#type: Some("invalid_request_error".to_string()),
        param: Some(param.to_string()),
        code: Some(code.to_string()),
    })
}

const CONVERSATION_MESSAGE: &str = "Parameter `conversation` is not supported. Spice cannot tell which caller a provider conversation belongs to. Continue with `previous_response_id`, or send the conversation's earlier turns in `input`. See https://spiceai.org/docs/api/HTTP/post-responses";

fn unowned_id_message(subject: &str, id: &str) -> String {
    format!(
        "{subject} with id '{id}' not found. Spice continues only a response it returned to the same caller since it started. Send the conversation's earlier turns in `input` instead. See https://spiceai.org/docs/api/HTTP/post-responses"
    )
}

/// A Responses model that serves each caller only the stored responses and items Spice
/// returned to it (see the module documentation).
pub(crate) struct OwnedResponses {
    inner: Arc<dyn Responses>,
    owners: Arc<ResponseOwners>,
}

impl OwnedResponses {
    pub(crate) fn new(inner: Arc<dyn Responses>, owners: Arc<ResponseOwners>) -> Self {
        Self { inner, owners }
    }

    /// The caller of the current request, or the refusal of `request` when it names an id
    /// Spice did not return to that caller.
    async fn authorize(&self, request: &CreateResponse) -> Result<CallerScope, OpenAIError> {
        let context = RequestContext::current(AsyncMarker::new().await);
        let caller = CallerScope::of(&context);
        match self.owners.first_unowned(request, &caller) {
            Some(unowned) => Err(unowned_error(&unowned)),
            None => Ok(caller),
        }
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl Responses for OwnedResponses {
    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        self.inner.as_sql()
    }

    async fn run(&self, prompt: String) -> ResponsesResult<Option<String>> {
        self.inner.run(prompt).await
    }

    async fn health(&self) -> ResponsesResult<()> {
        self.inner.health().await
    }

    async fn responses_stream(&self, req: CreateResponse) -> Result<ResponseStream, OpenAIError> {
        let caller = self.authorize(&req).await?;
        let stream = self.inner.responses_stream(req).await?;
        Ok(Box::pin(OwnedResponseStream {
            inner: stream,
            owners: Arc::clone(&self.owners),
            caller,
        }))
    }

    async fn responses_request(&self, req: CreateResponse) -> Result<Response, OpenAIError> {
        let caller = self.authorize(&req).await?;
        let response = self.inner.responses_request(req).await?;
        self.owners.record_response(&response, &caller);
        Ok(response)
    }
}

/// A streamed response that records, as it passes, the ids it gives the caller.
struct OwnedResponseStream {
    inner: ResponseStream,
    owners: Arc<ResponseOwners>,
    caller: CallerScope,
}

impl OwnedResponseStream {
    fn observe(&self, event: &ResponseStreamEvent) {
        match event {
            ResponseStreamEvent::ResponseCreated(event) => {
                self.owners.record_response(&event.response, &self.caller);
            }
            ResponseStreamEvent::ResponseInProgress(event) => {
                self.owners.record_response(&event.response, &self.caller);
            }
            ResponseStreamEvent::ResponseCompleted(event) => {
                self.owners.record_response(&event.response, &self.caller);
            }
            ResponseStreamEvent::ResponseFailed(event) => {
                self.owners.record_response(&event.response, &self.caller);
            }
            ResponseStreamEvent::ResponseIncomplete(event) => {
                self.owners.record_response(&event.response, &self.caller);
            }
            ResponseStreamEvent::ResponseOutputItemAdded(event) => {
                self.owners.record_item(&event.item, &self.caller);
            }
            ResponseStreamEvent::ResponseOutputItemDone(event) => {
                self.owners.record_item(&event.item, &self.caller);
            }
            _ => {}
        }
    }
}

impl Stream for OwnedResponseStream {
    type Item = Result<ResponseStreamEvent, OpenAIError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = self.inner.as_mut().poll_next(cx);
        if let Poll::Ready(Some(Ok(event))) = &polled {
            self.observe(event);
        }
        polled
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn principal(id: &str) -> CallerScope {
        CallerScope::Principal(id.to_string())
    }

    fn request(body: serde_json::Value) -> CreateResponse {
        serde_json::from_value(body).expect("a valid Responses request")
    }

    fn response(id: &str, item_id: &str) -> Response {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "object": "response",
            "created_at": 1,
            "model": "m",
            "status": "completed",
            "output": [{
                "type": "message",
                "id": item_id,
                "role": "assistant",
                "status": "completed",
                "content": [{"type": "output_text", "annotations": [], "text": "noted"}]
            }],
            "parallel_tool_calls": true,
            "tool_choice": "auto",
            "tools": [],
            "metadata": {}
        }))
        .expect("a valid Responses response")
    }

    /// Ownership is decided per caller: the owner, another principal, the anonymous scope, and
    /// an id never recorded, for both kinds of reference a request can make.
    #[test]
    fn only_the_caller_an_id_was_returned_to_may_name_it() {
        let owners = ResponseOwners::default();
        let alice = principal("apikey:alice");
        let bob = principal("apikey:bob");
        owners.record_response(&response("resp_a", "msg_a"), &alice);

        let continues = request(serde_json::json!({
            "model": "m", "input": "next", "previous_response_id": "resp_a"
        }));
        assert_eq!(owners.first_unowned(&continues, &alice), None);
        assert_eq!(
            owners.first_unowned(&continues, &bob),
            Some(Unowned::PreviousResponse("resp_a".to_string()))
        );
        assert_eq!(
            owners.first_unowned(&continues, &CallerScope::Anonymous),
            Some(Unowned::PreviousResponse("resp_a".to_string()))
        );

        let references = request(serde_json::json!({
            "model": "m",
            "input": [{"type": "item_reference", "id": "msg_a"}]
        }));
        assert_eq!(owners.first_unowned(&references, &alice), None);
        assert_eq!(
            owners.first_unowned(&references, &bob),
            Some(Unowned::Item("msg_a".to_string()))
        );

        let unknown = request(serde_json::json!({
            "model": "m", "input": "next", "previous_response_id": "resp_never"
        }));
        assert_eq!(
            owners.first_unowned(&unknown, &alice),
            Some(Unowned::PreviousResponse("resp_never".to_string()))
        );

        let fresh = request(serde_json::json!({"model": "m", "input": "hello"}));
        assert_eq!(owners.first_unowned(&fresh, &bob), None);
    }

    /// An id keeps the caller it was first returned to.
    #[test]
    fn a_recorded_id_keeps_its_first_owner() {
        let owners = ResponseOwners::default();
        let alice = principal("apikey:alice");
        let bob = principal("apikey:bob");
        owners.record_response(&response("resp_a", "msg_a"), &alice);
        owners.record_response(&response("resp_a", "msg_a"), &bob);
        assert!(owners.is_owned_by("resp_a", &alice));
        assert!(!owners.is_owned_by("resp_a", &bob));
    }

    #[test]
    fn the_refusal_names_the_id_and_the_fix() {
        let OpenAIError::ApiError(error) =
            unowned_error(&Unowned::PreviousResponse("resp_x".to_string()))
        else {
            panic!("an API error");
        };
        assert_eq!(error.r#type.as_deref(), Some("invalid_request_error"));
        assert_eq!(error.param.as_deref(), Some("previous_response_id"));
        assert_eq!(error.code.as_deref(), Some("previous_response_not_found"));
        assert_eq!(
            error.message,
            "Previous response with id 'resp_x' not found. Spice continues only a response it returned to the same caller since it started. Send the conversation's earlier turns in `input` instead. See https://spiceai.org/docs/api/HTTP/post-responses"
        );
    }

    /// A reasoning item sent by id without its content, and an MCP approval of a request,
    /// make the provider read a stored item back, so they are checked as an `item_reference`
    /// is. A reasoning item that carries its encrypted content, and an item sent whole, are not.
    #[test]
    fn items_the_provider_reads_back_by_id_are_checked() {
        let owners = ResponseOwners::default();
        let alice = principal("apikey:alice");
        let bob = principal("apikey:bob");
        owners.record("rs_a", &alice);
        owners.record("mcpr_a", &alice);

        let reasoning = request(serde_json::json!({
            "model": "m",
            "input": [
                {"type": "reasoning", "id": "rs_a", "summary": []},
                {"role": "user", "content": "go on"}
            ]
        }));
        assert_eq!(owners.first_unowned(&reasoning, &alice), None);
        assert_eq!(
            owners.first_unowned(&reasoning, &bob),
            Some(Unowned::Item("rs_a".to_string()))
        );

        let encrypted = request(serde_json::json!({
            "model": "m",
            "input": [{"type": "reasoning", "id": "rs_a", "summary": [], "encrypted_content": "e"}]
        }));
        assert_eq!(owners.first_unowned(&encrypted, &bob), None);

        let approval = request(serde_json::json!({
            "model": "m",
            "input": [{"type": "mcp_approval_response", "approval_request_id": "mcpr_a", "approve": true}]
        }));
        assert_eq!(owners.first_unowned(&approval, &alice), None);
        assert_eq!(
            owners.first_unowned(&approval, &bob),
            Some(Unowned::Item("mcpr_a".to_string()))
        );

        let whole = request(serde_json::json!({
            "model": "m",
            "input": [{
                "type": "message", "id": "msg_other", "role": "assistant", "status": "completed",
                "content": [{"type": "output_text", "annotations": [], "text": "hi"}]
            }]
        }));
        assert_eq!(owners.first_unowned(&whole, &bob), None);
    }

    /// Spice returns no conversation ids, so every `conversation` is refused, in both forms.
    #[test]
    fn a_conversation_is_always_refused() {
        let owners = ResponseOwners::default();
        let alice = principal("apikey:alice");
        for conversation in [
            serde_json::json!("conv_a"),
            serde_json::json!({"id": "conv_a"}),
        ] {
            let continues = request(serde_json::json!({
                "model": "m", "input": "next", "conversation": conversation
            }));
            assert_eq!(
                owners.first_unowned(&continues, &alice),
                Some(Unowned::Conversation)
            );
            assert_eq!(
                owners.first_unowned(&continues, &CallerScope::Anonymous),
                Some(Unowned::Conversation)
            );
        }
        let OpenAIError::ApiError(error) = unowned_error(&Unowned::Conversation) else {
            panic!("an API error");
        };
        assert_eq!(error.param.as_deref(), Some("conversation"));
        assert_eq!(error.code.as_deref(), Some("unsupported_parameter"));
    }

    /// Once the bound is reached, a newly returned id is still kept, and the least recently
    /// used one is evicted instead.
    #[test]
    fn a_full_cache_keeps_every_new_id() {
        let alice = principal("apikey:alice");
        // Room for about 100 entries.
        let owners =
            ResponseOwners::with_capacity(u64::from(entry_weight("id_0000", &alice)) * 100);
        for round in 0..5 {
            for i in 0..1_000 {
                let id = format!("id_{round}{i:03}");
                owners.record(&id, &alice);
                owners.owners.run_pending_tasks();
                assert!(
                    owners.is_owned_by(&id, &alice),
                    "the id just returned, {id}, was dropped"
                );
            }
        }
        assert!(!owners.is_owned_by("id_0000", &alice));
    }
}
