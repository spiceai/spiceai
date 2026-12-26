/*
Copyright 2026 The Spice.ai OSS Authors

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

#![expect(
    clippy::expect_used,
    reason = "a failed set-up in a test should name itself and stop"
)]

//! The requests an `azure:` model sends to its Azure `OpenAI` resource.
//!
//! The expected URLs are the ones `OpenAI`'s own Azure client builds: an operation of a deployment
//! is under `/openai/deployments/{deployment}`, and the Responses API is under `/openai`.
//! <https://github.com/openai/openai-python/blob/feea9da036222246eecef6fcdd8778c57734be6b/src/openai/lib/azure.py>

use std::sync::Arc;

use async_openai::config::Config;
use async_openai::types::chat::{
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
    CreateChatCompletionRequestArgs,
};
use async_openai::types::responses::CreateResponseArgs;
use chat_api::Chat;
use llms::openai::{
    ChatBackend, Openai, new_azure_client_with_chat_backend, new_azure_client_with_token_provider,
    new_openai_client,
};
use llms::responses::Responses;
use token_provider::StaticTokenProvider;
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

const DEPLOYMENT: &str = "my-deployment";
const VERSION: &str = "2025-04-01-preview";

fn chat_request(stream: bool) -> CreateChatCompletionRequest {
    CreateChatCompletionRequestArgs::default()
        .model("m")
        .stream(stream)
        .messages([ChatCompletionRequestUserMessageArgs::default()
            .content("hi")
            .build()
            .expect("user message")
            .into()])
        .build()
        .expect("chat request")
}

/// The path, query and body `model` of every request `client` makes for a completion, a streamed
/// completion, a response and a streamed response. The endpoint refuses them all.
async fn requests<C: Config + Clone + Send + Sync>(
    server: &MockServer,
    client: &Openai<C>,
) -> Vec<(String, String, String)> {
    let response = CreateResponseArgs::default()
        .model("m")
        .input("hi")
        .build()
        .expect("response request");
    client
        .chat_request(chat_request(false))
        .await
        .map(|_| ())
        .expect_err("refused");
    client
        .chat_stream(chat_request(true))
        .await
        .map(|_| ())
        .expect_err("refused");
    client
        .responses_request(response.clone())
        .await
        .map(|_| ())
        .expect_err("refused");
    client
        .responses_stream(response)
        .await
        .map(|_| ())
        .expect_err("refused");

    let sent = server.received_requests().await.expect("recorded requests");
    server.reset().await;
    refuse_everything(server).await;
    sent.iter()
        .map(|request| {
            let body: serde_json::Value = request.body_json().expect("a JSON body");
            (
                request.url.path().to_string(),
                request.url.query().unwrap_or_default().to_string(),
                body["model"].as_str().unwrap_or_default().to_string(),
            )
        })
        .collect()
}

async fn refuse_everything(server: &MockServer) {
    Mock::given(any())
        .respond_with(ResponseTemplate::new(400).set_body_string("refused"))
        .mount(server)
        .await;
}

#[tokio::test]
async fn each_api_is_asked_at_its_own_url_and_a_response_names_the_deployment() {
    let server = MockServer::start().await;
    refuse_everything(&server).await;
    let chat = (
        format!("/openai/deployments/{DEPLOYMENT}/chat/completions"),
        format!("api-version={VERSION}"),
        "gpt-4o-mini".to_string(),
    );
    let response = (
        "/openai/responses".to_string(),
        format!("api-version={VERSION}"),
        DEPLOYMENT.to_string(),
    );

    for (backend, completion) in [
        (ChatBackend::ChatCompletions, &chat),
        (ChatBackend::Responses, &response),
    ] {
        let expected = [completion, completion, &response, &response].map(Clone::clone);
        // The Azure portal shows the endpoint with a slash at its end.
        for endpoint in [server.uri(), format!("{}/", server.uri())] {
            let key = new_azure_client_with_chat_backend(
                "gpt-4o-mini".to_string(),
                Some(&endpoint),
                Some(VERSION),
                Some(DEPLOYMENT),
                None,
                Some("key"),
                backend,
            )
            .expect("Azure client");
            assert_eq!(
                requests(&server, &key).await,
                expected,
                "{backend:?} {endpoint}"
            );

            let token = new_azure_client_with_token_provider(
                "gpt-4o-mini".to_string(),
                &endpoint,
                Some(VERSION),
                Some(DEPLOYMENT),
                Arc::new(StaticTokenProvider::new("token".into())),
                backend,
            )
            .expect("Azure client with a token");
            assert_eq!(
                requests(&server, &token).await,
                expected,
                "{backend:?} {endpoint}, with a token"
            );
        }
    }
}

/// A key read from a file often ends in a line break, which an HTTP header cannot carry.
#[test]
fn a_credential_a_header_cannot_carry_is_an_error_that_names_it() {
    let azure = |entra_token: Option<&str>, api_key: Option<&str>| {
        new_azure_client_with_chat_backend(
            "gpt-4o-mini".to_string(),
            Some("https://my-resource.openai.azure.com"),
            Some(VERSION),
            None,
            entra_token,
            api_key,
            ChatBackend::ChatCompletions,
        )
        .map(|_| ())
        .map_err(|e| e.to_string())
    };
    let openai = |api_key: Option<&str>, org: Option<&str>, project: Option<&str>| {
        new_openai_client("gpt-4o-mini".to_string(), None, api_key, org, project, None)
            .map(|_| ())
            .map_err(|e| e.to_string())
    };

    for (result, name) in [
        (azure(None, Some("secret-key\n")), "API key"),
        (azure(Some("secret-key\n"), None), "Microsoft Entra token"),
        (openai(Some("secret-key\n"), None, None), "API key"),
        (openai(None, Some("secret-key\n"), None), "organization ID"),
        (openai(None, None, Some("secret-key\n")), "project ID"),
    ] {
        let error = result.expect_err(name);
        assert!(
            error.contains(&format!(
                "The {name} has a character that an HTTP header cannot carry, such as a line break at its end."
            )),
            "{error}"
        );
        assert!(!error.contains("secret-key"), "{error}");
    }
    assert_eq!(azure(None, Some("key")), Ok(()));
    assert_eq!(openai(Some("key"), Some("org"), Some("project")), Ok(()));
}
