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
#![allow(clippy::missing_errors_doc)]
use async_openai::{
    Client,
    error::{ApiError, OpenAIError, WrappedError},
};
use reqwest::{StatusCode, header::HeaderValue};
use types::{MessageCreateParams, validate_model_variant};

mod chat;
mod list_models;
mod messages;
mod types;
mod types_stream;

pub use list_models::AnthropicModelLister;
pub use messages::AnthropicMessages;
pub use types::AnthropicModelVariant;

use crate::config::{GenericAuthMechanism, HostedModelConfig};

pub struct Anthropic {
    client: Client<HostedModelConfig>,
    model: AnthropicModelVariant,
    /// Whether [`Anthropic::model`] came from [`DEFAULT_ANTHROPIC_MODEL`] because the
    /// configuration named no model. Anthropic answers a request for a model it no longer serves
    /// with a `not_found_error` whose entire message is `model: <id>`, which is unactionable for
    /// an id the user never chose — see [`explain_model_not_found`].
    model_from_default: bool,
    /// Whether the requests go to Anthropic itself rather than to an `endpoint` the configuration
    /// named. Against Anthropic the `/messages` route always exists, so a `not_found_error` can
    /// only be about the model; a gateway that does not route the request can answer the same way,
    /// so there the model is one of two candidate causes.
    endpoint_from_default: bool,
}

static ANTHROPIC_API_BASE: &str = "https://api.anthropic.com/v1";
/// The model used when no model id is configured. Two requirements, and the second is easy to miss:
///
/// 1. Anthropic still serves it. A retired default fails every request from a configuration that
///    names no model, which is what happened to `claude-3-5-sonnet-latest`.
/// 2. It still accepts the sampling controls [`chat`] forwards *individually*. Anthropic answers
///    ``temperature` is deprecated for this model.`` on its newest generation, so a default there
///    would break any configuration that sets `temperature`, `top_p`, or `top_logprobs` — see
///    <https://github.com/spiceai/spiceai/issues/13564>. This is the newest Sonnet that does not.
///
/// It is not a model on which every request this adapter can build succeeds, and no served model
/// is: every Claude 4 and later model rejects `temperature` and `top_p` set *together*, and rejects
/// a trailing assistant turn, both of which the converter still forwards
/// (<https://github.com/spiceai/spiceai/issues/13579>). Those shapes fail here where they used to
/// fail as `not_found_error`, because the id this replaced was retired and served nothing at all.
pub static DEFAULT_ANTHROPIC_MODEL: &str = "claude-sonnet-4-6";
static ANTHROPIC_API_VERSION: &str = "2023-06-01";

/// Reads Anthropic's error envelope from a server error, such as the 529 it answers with while it
/// is overloaded. `async-openai` reads the envelope of a refusal only, and takes the whole body of
/// a server error as the message. A body in another shape is left to it.
fn read_server_error(status: StatusCode, body: &[u8]) -> Option<ApiError> {
    if !status.is_server_error() {
        return None;
    }
    serde_json::from_slice::<WrappedError>(body)
        .ok()
        .map(|wrapped| wrapped.error)
}

impl Anthropic {
    pub fn new(
        auth: GenericAuthMechanism,
        model: Option<&str>,
        api_base: Option<&str>,
        version: Option<&str>,
    ) -> Result<Self, OpenAIError> {
        let value = HeaderValue::from_str(version.unwrap_or(ANTHROPIC_API_VERSION))
            .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?;
        let variant = validate_model_variant(model.unwrap_or(DEFAULT_ANTHROPIC_MODEL))?;
        let model_from_default = model.is_none();
        let endpoint_from_default = api_base.is_none();
        let cfg = HostedModelConfig::from_url(api_base.unwrap_or(ANTHROPIC_API_BASE))
            .with_auth(auth)
            .with_header_value("anthropic-version", value)
            .with_header_value(
                "anthropic-beta",
                HeaderValue::from_static("structured-outputs-2025-11-13"),
            );

        Ok(Self {
            client: crate::error_body::client(cfg, read_server_error),
            model: variant,
            model_from_default,
            endpoint_from_default,
        })
    }
}

impl Anthropic {
    /// Sends the `anthropic-workspace-id` header, which Anthropic requires for API keys that are
    /// not scoped to a single workspace. `None` leaves the client unchanged.
    pub fn with_workspace_id(mut self, workspace_id: Option<&str>) -> Result<Self, OpenAIError> {
        let Some(workspace_id) = workspace_id else {
            return Ok(self);
        };
        let value = HeaderValue::from_str(workspace_id)
            .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?;
        let cfg = self
            .client
            .config()
            .clone()
            .with_header_value("anthropic-workspace-id", value);
        self.client = crate::error_body::client(cfg, read_server_error);
        Ok(self)
    }
}

const ANTHROPIC_DOCS: &str = "https://spiceai.org/docs/components/models/anthropic";

/// The message for a `not_found_error` that Anthropic answered a request to `action` with: see
/// [`explain_model_not_found`].
fn model_not_found_message(
    action: &str,
    model: &str,
    model_from_default: bool,
    endpoint_from_default: bool,
) -> String {
    // Reads as a clause of the sentences below, so it carries its own leading comma.
    let default_note = if model_from_default {
        ", and that id is the built-in default used when no model id is configured"
    } else {
        ""
    };

    if endpoint_from_default {
        format!(
            "Failed to {action} with Anthropic model '{model}': Anthropic does not \
             serve that model id{default_note}. Anthropic retires model ids over time — set \
             `from: anthropic:<model_id>` to a model your Anthropic API key can reach. \
             See: {ANTHROPIC_DOCS}"
        )
    } else {
        format!(
            "Failed to {action} with Anthropic model '{model}': the API at the \
             configured `endpoint` reports no such model{default_note}. Check both \
             `from: anthropic:<model_id>` and `endpoint` — an endpoint that does not route \
             `/messages` answers with this same error. See: {ANTHROPIC_DOCS}"
        )
    }
}

/// Replaces the message of a `not_found_error` with one that names the model and the parameter to
/// change. Anthropic sends `model: <id>` and nothing else, so the raw error says neither what went
/// wrong nor what to do — and when `model_from_default` is set it names a model the user has never
/// seen.
///
/// `endpoint_from_default` decides how confidently the model can be blamed. Anthropic itself always
/// routes `/messages`, so against it a `not_found_error` is about the model and nothing else. A
/// gateway named by `endpoint` answers the same way when it does not route the request at all, so
/// there the message has to offer both causes rather than send the reader to `from` alone.
///
/// Every other error is returned untouched, and the `ApiError` variant is preserved so callers
/// classifying the failure still see the same error kind.
fn explain_model_not_found(
    model: &str,
    model_from_default: bool,
    endpoint_from_default: bool,
    err: OpenAIError,
) -> OpenAIError {
    let mut api_error = match err {
        OpenAIError::ApiError(api_error)
            if api_error.r#type.as_deref() == Some("not_found_error") =>
        {
            api_error
        }
        other => return other,
    };

    api_error.message = model_not_found_message(
        "run a chat completion",
        model,
        model_from_default,
        endpoint_from_default,
    );

    OpenAIError::ApiError(api_error)
}

/// The sampling controls a request forwards to Anthropic, by the request field carrying each.
///
/// `top_k` is deliberately absent: no `OpenAI` request field maps onto it, so the converter never
/// sets it (see `MessageCreateParams::try_from`).
fn forwarded_sampling_controls(params: &MessageCreateParams) -> Vec<&'static str> {
    let mut controls = Vec::new();
    if params.temperature.is_some() {
        controls.push("temperature");
    }
    if params.top_p.is_some() {
        controls.push("top_p");
    }
    controls
}

/// Anthropic's documented answer to a sampling control the model does not accept.
fn rejected_control_sentence(control: &str) -> String {
    format!("`{control}` is deprecated for this model.")
}

/// Replaces the message of an `invalid_request_error` Anthropic answers to a sampling control the
/// model no longer accepts with one that names the model, the control, and where to remove it.
///
/// Anthropic's newest generation rejects `temperature` and `top_p` outright — not a degraded
/// result, a `400` on every request — and its error says only ``temperature` is deprecated for
/// this model.``: it names no model, and does not say that the value reaches the request from the
/// model's `params` as readily as from the request itself
/// (<https://github.com/spiceai/spiceai/issues/13564>).
///
/// `invalid_request_error` is the type Anthropic uses for *every* malformed request, and its
/// message echoes request detail the caller wrote, so the type alone cannot say a control was the
/// problem and the message is never searched for one. The rejection is recognised only when the
/// whole message is Anthropic's documented sentence for a control this adapter actually forwarded
/// (`controls`) — an echoed tool name or message fragment cannot equal that sentence.
///
/// Returns the explained error as `Ok`, and every other error untouched as `Err`, so a caller
/// that formats errors further (the streaming path) knows which ones are already explained
/// without reading a field for it — `param` and `code` are public `OpenAI` fields a gateway can
/// set too. The `ApiError` variant and its `type` are preserved either way, so callers
/// classifying the failure still see the same error kind.
fn explain_rejected_sampling_control(
    model: &str,
    model_from_default: bool,
    controls: &[&'static str],
    err: OpenAIError,
) -> Result<OpenAIError, OpenAIError> {
    let mut api_error = match err {
        OpenAIError::ApiError(api_error)
            if api_error.r#type.as_deref() == Some("invalid_request_error") =>
        {
            api_error
        }
        other => return Err(other),
    };

    let Some(control) = controls
        .iter()
        .copied()
        .find(|control| api_error.message == rejected_control_sentence(control))
    else {
        return Err(OpenAIError::ApiError(api_error));
    };

    // Reads as a clause of the sentence below, so it carries its own leading comma.
    let default_note = if model_from_default {
        ", and that id is the built-in default used when no model id is configured"
    } else {
        ""
    };

    api_error.message = format!(
        "Failed to run a chat completion with Anthropic model '{model}': the model does not \
         accept the `{control}` parameter{default_note}. Remove `{control}` from the request and \
         from the model's `params` (as `{control}`, `anthropic_{control}` or `openai_{control}`), \
         or set `from: anthropic:<model_id>` to a model that accepts it. Cause: {cause} \
         See: {ANTHROPIC_DOCS}",
        cause = api_error.message,
    );
    // The model refused what the caller asked for, so it is the caller's request that is invalid,
    // which `ApiErrorKind::of` reads from `code` before `type`. `param` names the control for a
    // caller that reads fields rather than prose.
    api_error.param = Some(control.to_string());
    api_error.code = Some("invalid_request_error".to_string());

    Ok(OpenAIError::ApiError(api_error))
}

#[cfg(test)]
mod tests {
    use super::{
        ANTHROPIC_DOCS, Anthropic, DEFAULT_ANTHROPIC_MODEL, explain_model_not_found,
        explain_rejected_sampling_control, forwarded_sampling_controls, rejected_control_sentence,
        types::{MessageCreateParams, validate_model_variant},
    };
    use crate::config::GenericAuthMechanism;
    use async_openai::error::{ApiError, OpenAIError};
    use async_openai::types::chat::{
        ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
        CreateChatCompletionRequestArgs,
    };

    /// The error Anthropic answers with for a model it no longer serves: `model: <id>` and nothing
    /// else. Captured from
    /// <https://github.com/spiceai/spiceai/actions/runs/32968145550>, where the retired default
    /// failed every Anthropic test in the suite.
    fn model_not_found(model: &str) -> OpenAIError {
        OpenAIError::ApiError(ApiError {
            message: format!("model: {model}"),
            r#type: Some("not_found_error".to_string()),
            param: None,
            code: Some("404".to_string()),
        })
    }

    fn message_of(err: &OpenAIError) -> String {
        match err {
            OpenAIError::ApiError(api_error) => api_error.message.clone(),
            other => panic!("expected an ApiError, got {other:?}"),
        }
    }

    #[test]
    fn default_model_not_found_names_the_parameter_to_set() {
        let err = explain_model_not_found(
            DEFAULT_ANTHROPIC_MODEL,
            true,
            true,
            model_not_found(DEFAULT_ANTHROPIC_MODEL),
        );
        let message = message_of(&err);

        assert!(
            message.contains(&format!("'{DEFAULT_ANTHROPIC_MODEL}'")),
            "the message must name the model that was not found: {message}"
        );
        assert!(
            message.contains("built-in default"),
            "the user never chose this id, so the message must say where it came from: {message}"
        );
        assert!(
            message.contains("`from: anthropic:<model_id>`"),
            "the message must name the parameter to set: {message}"
        );
        assert!(
            message.contains(ANTHROPIC_DOCS),
            "the message must link the docs: {message}"
        );
        assert!(
            !message.contains('\n'),
            "a user-facing message stays on one line: {message}"
        );
    }

    #[test]
    fn configured_model_not_found_does_not_blame_the_default() {
        let err = explain_model_not_found(
            "claude-3-5-sonnet-latest",
            false,
            true,
            model_not_found("claude-3-5-sonnet-latest"),
        );
        let message = message_of(&err);

        assert!(
            message.contains("'claude-3-5-sonnet-latest'"),
            "the message must name the model that was not found: {message}"
        );
        assert!(
            !message.contains("built-in default"),
            "this id came from the configuration, so the message must not call it the default: \
             {message}"
        );
        assert!(
            message.contains("`from: anthropic:<model_id>`") && message.contains(ANTHROPIC_DOCS),
            "the message must name the parameter to check and link the docs: {message}"
        );
        assert!(
            !message.contains('\n'),
            "a user-facing message stays on one line: {message}"
        );
    }

    #[test]
    fn not_found_error_keeps_its_error_kind() {
        let err = explain_model_not_found(
            DEFAULT_ANTHROPIC_MODEL,
            true,
            true,
            model_not_found(DEFAULT_ANTHROPIC_MODEL),
        );

        let OpenAIError::ApiError(api_error) = err else {
            panic!("rewriting the message must not change the error variant");
        };
        assert_eq!(
            api_error.r#type.as_deref(),
            Some("not_found_error"),
            "a caller classifying the failure must still see the same error type"
        );
        assert_eq!(api_error.code.as_deref(), Some("404"));
    }

    #[test]
    fn other_errors_are_left_alone() {
        // A different `type` on the same variant: an authentication failure has nothing to do with
        // the model id, and rewriting it would send the reader to the wrong parameter.
        let auth_error = OpenAIError::ApiError(ApiError {
            message: "invalid x-api-key".to_string(),
            r#type: Some("authentication_error".to_string()),
            param: None,
            code: None,
        });
        assert_eq!(
            message_of(&explain_model_not_found(
                DEFAULT_ANTHROPIC_MODEL,
                true,
                true,
                auth_error
            )),
            "invalid x-api-key"
        );

        // An `ApiError` with no `type` at all, which is what a proxy in front of Anthropic may
        // return.
        let untyped = OpenAIError::ApiError(ApiError {
            message: "Not Found".to_string(),
            r#type: None,
            param: None,
            code: None,
        });
        assert_eq!(
            message_of(&explain_model_not_found(
                DEFAULT_ANTHROPIC_MODEL,
                true,
                true,
                untyped
            )),
            "Not Found"
        );

        // A variant that carries no `type` to test.
        let invalid_argument = OpenAIError::InvalidArgument("Image URL not supported".to_string());
        match explain_model_not_found(DEFAULT_ANTHROPIC_MODEL, true, true, invalid_argument) {
            OpenAIError::InvalidArgument(message) => {
                assert_eq!(message, "Image URL not supported");
            }
            other => panic!("expected the error to pass through untouched, got {other:?}"),
        }
    }

    /// Anthropic itself always routes `/messages`, so a `not_found_error` from it is about the
    /// model. An `endpoint` the configuration named answers the same way when it does not route the
    /// request at all, so blaming `from` alone there would send the reader to the wrong parameter.
    #[test]
    fn a_configured_endpoint_is_named_as_the_other_candidate_cause() {
        let against_anthropic = message_of(&explain_model_not_found(
            DEFAULT_ANTHROPIC_MODEL,
            true,
            true,
            model_not_found(DEFAULT_ANTHROPIC_MODEL),
        ));
        assert!(
            against_anthropic.contains("Anthropic does not serve that model id"),
            "against Anthropic the model is the only cause: {against_anthropic}"
        );
        assert!(
            !against_anthropic.contains("`endpoint`"),
            "no endpoint was configured, so naming one would be noise: {against_anthropic}"
        );

        let against_endpoint = message_of(&explain_model_not_found(
            DEFAULT_ANTHROPIC_MODEL,
            true,
            false,
            model_not_found(DEFAULT_ANTHROPIC_MODEL),
        ));
        assert!(
            against_endpoint.contains("`endpoint`"),
            "a configured endpoint is the other candidate cause and must be named: \
             {against_endpoint}"
        );
        assert!(
            against_endpoint.contains("`from: anthropic:<model_id>`"),
            "the model is still a candidate cause: {against_endpoint}"
        );
        assert!(
            !against_endpoint.contains("Anthropic does not serve"),
            "the request never reached Anthropic, so it cannot be quoted as the source of the \
             verdict: {against_endpoint}"
        );
        assert!(
            !against_endpoint.contains('\n'),
            "a user-facing message stays on one line: {against_endpoint}"
        );
    }

    /// The endpoint the flag reports has to be the one the requests actually go to.
    #[test]
    fn endpoint_from_default_tracks_whether_an_endpoint_was_named() {
        let default = Anthropic::new(GenericAuthMechanism::from_api_key("key"), None, None, None)
            .expect("the default endpoint must be constructible");
        assert!(default.endpoint_from_default);

        let configured = Anthropic::new(
            GenericAuthMechanism::from_api_key("key"),
            None,
            Some("https://gateway.example/v1"),
            None,
        )
        .expect("a named endpoint must be constructible");
        assert!(!configured.endpoint_from_default);
    }

    /// The explanation above is only reachable if the flag it keys on is wired to the argument, and
    /// nothing else in the crate reads that flag.
    #[test]
    fn model_from_default_tracks_whether_a_model_was_named() {
        let defaulted = Anthropic::new(GenericAuthMechanism::from_api_key("key"), None, None, None)
            .expect("the default model must be constructible");
        assert!(defaulted.model_from_default);
        assert_eq!(defaulted.model, DEFAULT_ANTHROPIC_MODEL);

        let configured = Anthropic::new(
            GenericAuthMechanism::from_api_key("key"),
            Some("claude-haiku-4-5"),
            None,
            None,
        )
        .expect("a named model must be constructible");
        assert!(!configured.model_from_default);
        assert_eq!(configured.model, "claude-haiku-4-5");
    }

    /// A retired default can only be caught against the live API — the integration suite in
    /// `crates/llms/tests` does that. What is checkable here is that the id is one the runtime
    /// will accept at all, since `Anthropic::new` validates it and would otherwise fail every
    /// configuration that names no model.
    #[test]
    fn the_default_model_is_a_valid_model_id() {
        assert!(
            validate_model_variant(DEFAULT_ANTHROPIC_MODEL).is_ok(),
            "the default model must pass the model-id validation in `Anthropic::new`"
        );
    }

    /// Anthropic's answer to a sampling control the model does not accept, exactly as the live API
    /// returns it (measured in <https://github.com/spiceai/spiceai/issues/13564>): a bare
    /// `invalid_request_error` with no `param` and no `code`.
    fn rejected_control(control: &str) -> OpenAIError {
        OpenAIError::ApiError(ApiError {
            message: rejected_control_sentence(control),
            r#type: Some("invalid_request_error".to_string()),
            param: None,
            code: None,
        })
    }

    fn params_for(configure: impl FnOnce(&mut CreateChatCompletionRequest)) -> MessageCreateParams {
        let mut request = CreateChatCompletionRequestArgs::default()
            .model("claude-sonnet-5")
            .messages(vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("hello")
                    .build()
                    .expect("build the user message")
                    .into(),
            ])
            .build()
            .expect("build the request");
        configure(&mut request);
        MessageCreateParams::try_from(("claude-sonnet-5".to_string(), request))
            .expect("a request with one sampling control converts")
    }

    /// Only the controls the converter actually puts on the wire can be blamed for a rejection, and
    /// the list is read from the converted request so it cannot drift from the conversion. One
    /// control per request: Claude 4 and later reject `temperature` and `top_p` set together.
    #[test]
    fn forwarded_sampling_controls_are_read_from_the_converted_request() {
        assert_eq!(
            forwarded_sampling_controls(&params_for(|_| {})),
            [] as [&str; 0]
        );
        assert_eq!(
            forwarded_sampling_controls(&params_for(|r| r.temperature = Some(0.2))),
            ["temperature"]
        );
        assert_eq!(
            forwarded_sampling_controls(&params_for(|r| r.top_p = Some(0.9))),
            ["top_p"]
        );
    }

    #[test]
    fn a_rejected_control_names_the_model_the_control_and_where_to_remove_it() {
        let err = explain_rejected_sampling_control(
            "claude-sonnet-5",
            false,
            &["temperature"],
            rejected_control("temperature"),
        )
        .expect("a forwarded control's rejection is explained");
        let message = message_of(&err);

        assert!(
            message.contains("'claude-sonnet-5'"),
            "the message must name the model that refused the control: {message}"
        );
        assert!(
            message.contains("Remove `temperature` from the request and from the model's `params` (as `temperature`, `anthropic_temperature` or `openai_temperature`)"),
            "the message must name the control and both places it can come from: {message}"
        );
        assert!(
            message.contains("`from: anthropic:<model_id>`"),
            "switching model is the other remedy and must be named: {message}"
        );
        assert!(
            message.contains("`temperature` is deprecated for this model."),
            "Anthropic's own wording is the diagnostic and must survive as the cause: {message}"
        );
        assert!(
            !message.contains("built-in default"),
            "this id came from the configuration, so the message must not call it the default: \
             {message}"
        );
        assert!(
            message.contains(ANTHROPIC_DOCS),
            "the message must link the docs: {message}"
        );
        assert!(
            !message.contains('\n'),
            "a user-facing message stays on one line: {message}"
        );
    }

    #[test]
    fn a_rejected_control_on_the_default_model_says_where_the_id_came_from() {
        let message = message_of(
            &explain_rejected_sampling_control(
                DEFAULT_ANTHROPIC_MODEL,
                true,
                &["top_p"],
                rejected_control("top_p"),
            )
            .expect("a forwarded control's rejection is explained"),
        );

        assert!(
            message.contains("built-in default"),
            "the user never chose this id, so the message must say where it came from: {message}"
        );
        assert!(
            message.contains("Remove `top_p`"),
            "the control is named whichever one it is: {message}"
        );
    }

    /// The explanation keeps the error kind Anthropic sent, and names it in `code` too, so the
    /// HTTP layer reports the caller's own invalid request as a client error.
    #[test]
    fn a_rejected_control_reports_as_a_client_error() {
        let OpenAIError::ApiError(api_error) = explain_rejected_sampling_control(
            "claude-sonnet-5",
            false,
            &["temperature"],
            rejected_control("temperature"),
        )
        .expect("a forwarded control's rejection is explained") else {
            panic!("rewriting the message must not change the error variant");
        };

        assert_eq!(api_error.r#type.as_deref(), Some("invalid_request_error"));
        assert_eq!(api_error.code.as_deref(), Some("invalid_request_error"));
        assert_eq!(api_error.param.as_deref(), Some("temperature"));
    }

    /// The rejection is recognised by the whole message equalling Anthropic's documented sentence
    /// for a control this request forwarded — never by searching the message, which echoes request
    /// detail the caller wrote.
    #[test]
    fn an_invalid_request_that_is_not_a_rejected_forwarded_control_is_left_alone() {
        // The request forwarded no control, so no control can be the cause — whatever the text.
        let not_forwarded = explain_rejected_sampling_control(
            "claude-sonnet-5",
            false,
            &[],
            rejected_control("temperature"),
        )
        .expect_err("no forwarded control, nothing to explain");
        assert_eq!(
            message_of(&not_forwarded),
            rejected_control_sentence("temperature")
        );

        // A different control than the one forwarded.
        let other_control = explain_rejected_sampling_control(
            "claude-sonnet-5",
            false,
            &["top_p"],
            rejected_control("temperature"),
        )
        .expect_err("a control the request did not forward cannot be the cause");
        assert_eq!(
            message_of(&other_control),
            rejected_control_sentence("temperature")
        );

        // An echoed request fragment that merely contains the sentence.
        let echoed_message = format!(
            "tools.0.description: {}",
            rejected_control_sentence("temperature")
        );
        let echoed = OpenAIError::ApiError(ApiError {
            message: echoed_message.clone(),
            r#type: Some("invalid_request_error".to_string()),
            param: None,
            code: None,
        });
        assert_eq!(
            message_of(
                &explain_rejected_sampling_control(
                    "claude-sonnet-5",
                    false,
                    &["temperature"],
                    echoed
                )
                .expect_err("a message that merely contains the sentence is not the sentence")
            ),
            echoed_message
        );

        // Other error kinds pass through whatever they say.
        let other_kind = OpenAIError::ApiError(ApiError {
            message: rejected_control_sentence("temperature"),
            r#type: Some("authentication_error".to_string()),
            param: None,
            code: None,
        });
        assert_eq!(
            api_error_type(
                &explain_rejected_sampling_control(
                    "claude-sonnet-5",
                    false,
                    &["temperature"],
                    other_kind
                )
                .expect_err("another error kind is never a refused control")
            ),
            Some("authentication_error".to_string())
        );
    }

    fn api_error_type(err: &OpenAIError) -> Option<String> {
        match err {
            OpenAIError::ApiError(api_error) => api_error.r#type.clone(),
            other => panic!("expected an ApiError, got {other:?}"),
        }
    }
}
