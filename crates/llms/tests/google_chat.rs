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

#![expect(
    clippy::expect_used,
    reason = "a failed set-up in a test should name itself and stop"
)]

//! What a `google:` model sends to Vertex AI, and what a caller gets back.
//!
//! A local server stands in for Vertex AI. The expected requests and the responses it serves follow
//! Google's own description of the API, its
//! [discovery document](https://aiplatform.googleapis.com/$discovery/rest?version=v1).

use std::net::Ipv4Addr;
use std::sync::Arc;

use async_openai::error::OpenAIError;
use async_openai::types::chat::{
    CreateChatCompletionRequest, CreateChatCompletionResponse, CreateChatCompletionStreamResponse,
};
use chat_api::{ApiErrorKind, Chat};
use futures::StreamExt;
use llms::google::Google;
use secrecy::SecretString;
use serde_json::{Value, json};
use token_provider::StaticTokenProvider;
use tokio::net::{TcpListener, TcpSocket};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn request(body: Value) -> CreateChatCompletionRequest {
    serde_json::from_value(body).expect("a chat completion request")
}

fn hi() -> CreateChatCompletionRequest {
    request(json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]}))
}

fn model(server: &MockServer) -> Google {
    model_at(server.uri())
}

fn model_at(address: String) -> Google {
    let token = Arc::new(StaticTokenProvider::new(SecretString::from("token")));
    let client = google_genai::Client::with_bearer_token(token, address).expect("a client");
    Google::from_client(client, "gemini")
}

/// A server that answers a completion with `whole`, and a streamed one with an event for each of
/// `chunks`. With a `status` other than 200, both get `whole`.
async fn vertex(status: u16, whole: &Value, chunks: &[Value]) -> MockServer {
    let server = MockServer::start().await;
    let events: String = chunks
        .iter()
        .flat_map(|chunk| {
            [
                "data: ".to_string(),
                chunk.to_string(),
                "\r\n\r\n".to_string(),
            ]
        })
        .collect();
    Mock::given(method("POST"))
        .and(path("/models/gemini:generateContent"))
        .respond_with(ResponseTemplate::new(status).set_body_json(whole))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/models/gemini:streamGenerateContent"))
        .respond_with(
            ResponseTemplate::new(status).set_body_string(if status == 200 {
                events
            } else {
                whole.to_string()
            }),
        )
        .mount(&server)
        .await;
    server
}

fn answer(parts: &Value) -> Value {
    json!({"candidates": [{"content": {"role": "model", "parts": parts}, "finishReason": "STOP"}]})
}

/// The body Vertex AI receives for `body`, the same whether or not the answer is streamed.
async fn sent(body: Value) -> Value {
    let reply = answer(&json!([{"text": "ok"}]));
    let server = vertex(200, &reply, std::slice::from_ref(&reply)).await;
    let model = model(&server);
    model
        .chat_request(request(body.clone()))
        .await
        .expect("a completion");
    model
        .chat_stream(request(body))
        .await
        .expect("a stream")
        .collect::<Vec<_>>()
        .await;
    let mut bodies: Vec<Value> = server
        .received_requests()
        .await
        .expect("recorded requests")
        .iter()
        .map(|request| request.body_json().expect("a JSON body"))
        .collect();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0], bodies[1]);
    bodies.remove(0)
}

async fn complete(reply: Value) -> Result<CreateChatCompletionResponse, OpenAIError> {
    let server = vertex(200, &reply, &[]).await;
    model(&server).chat_request(hi()).await
}

async fn stream(chunks: &[Value]) -> Vec<Result<CreateChatCompletionStreamResponse, OpenAIError>> {
    let server = vertex(200, &Value::Null, chunks).await;
    model(&server)
        .chat_stream(hi())
        .await
        .expect("a stream")
        .collect()
        .await
}

fn refused(result: Result<impl std::fmt::Debug, OpenAIError>) -> async_openai::error::ApiError {
    match result {
        Err(OpenAIError::ApiError(error)) => error,
        other => panic!("expected an ApiError, got {other:?}"),
    }
}

#[tokio::test]
async fn the_request_settings_are_sent() {
    let schema = json!({
        "type": "object",
        "properties": {"a": {"type": ["integer", "null"]}},
        "required": ["a"],
        "additionalProperties": false
    });
    let body = sent(json!({
        "model": "m",
        "messages": [
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "hi"},
            {"role": "developer", "content": [{"type": "text", "text": "Use JSON."}]}
        ],
        "max_completion_tokens": 9,
        "temperature": 0.25,
        "top_p": 0.5,
        "n": 2,
        "stop": "END",
        "seed": 5,
        "frequency_penalty": 0.5,
        "presence_penalty": -0.25,
        "response_format": {"type": "json_schema", "json_schema": {"name": "x", "schema": schema}},
        "prompt_cache_key": "projects/p/locations/global/cachedContents/c"
    }))
    .await;
    assert_eq!(
        body,
        json!({
            "systemInstruction": {"parts": [{"text": "Be brief."}, {"text": "Use JSON."}]},
            "contents": [{"role": "user", "parts": [{"text": "hi"}]}],
            "generationConfig": {
                "maxOutputTokens": 9,
                "temperature": 0.25,
                "topP": 0.5,
                "candidateCount": 2,
                "stopSequences": ["END"],
                "seed": 5,
                "frequencyPenalty": 0.5,
                "presencePenalty": -0.25,
                "responseMimeType": "application/json",
                "responseJsonSchema": schema
            }
        })
    );

    let body = sent(json!({
        "model": "m",
        "messages": [{"role": "system", "content": "Say hi."}],
        "max_tokens": 7,
        "stop": ["A", "B"],
        "response_format": {"type": "json_object"}
    }))
    .await;
    assert_eq!(
        body,
        json!({
            "contents": [{"role": "user", "parts": [{"text": "Say hi."}]}],
            "generationConfig": {
                "maxOutputTokens": 7,
                "stopSequences": ["A", "B"],
                "responseMimeType": "application/json"
            }
        })
    );
}

/// The parameters use JSON Schema that Gemini's own `Schema` type has no form for, such as a list of
/// types. All functions go in one tool.
#[tokio::test]
async fn tools_and_the_tool_choice_are_sent() {
    let parameters = json!({
        "type": "object",
        "properties": {"days": {"type": ["integer", "null"], "enum": [1, 2, null]}},
        "additionalProperties": false
    });
    let tool = |name: &str| {
        json!({"type": "function", "function": {
            "name": name, "description": "d", "parameters": parameters
        }})
    };
    let declared =
        |name: &str| json!({"name": name, "description": "d", "parametersJsonSchema": parameters});
    let both = json!([declared("a"), declared("b")]);
    let function = |name: &str| json!({"type": "function", "function": {"name": name}});
    let allowed = |mode: &str| json!({"type": "allowed_tools", "allowed_tools": {"mode": mode, "tools": [function("b")]}});
    for (choice, declarations, config) in [
        (Value::Null, &both, Value::Null),
        (json!("auto"), &both, json!({"mode": "AUTO"})),
        (json!("none"), &both, json!({"mode": "NONE"})),
        (json!("required"), &both, json!({"mode": "ANY"})),
        (
            function("a"),
            &both,
            json!({"mode": "ANY", "allowedFunctionNames": ["a"]}),
        ),
        (
            allowed("auto"),
            &json!([declared("b")]),
            json!({"mode": "AUTO"}),
        ),
        (
            allowed("required"),
            &json!([declared("b")]),
            json!({"mode": "ANY"}),
        ),
    ] {
        let mut chat = json!({
            "model": "m",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [tool("a"), tool("b")]
        });
        if !choice.is_null() {
            chat["tool_choice"] = choice.clone();
        }
        let body = sent(chat).await;
        assert_eq!(
            body["tools"],
            json!([{"functionDeclarations": declarations}]),
            "{choice}"
        );
        assert_eq!(
            body["toolConfig"]["functionCallingConfig"], config,
            "{choice}"
        );
    }
}

/// Gemini takes only the roles `user` and `model`, wants the results of one turn's calls in one
/// turn, and matches each to its call by function name.
#[tokio::test]
async fn a_conversation_with_tool_calls_is_sent_as_gemini_turns() {
    let call = |id: &str, city: &str| {
        json!({"id": id, "type": "function", "function": {
            "name": "weather", "arguments": json!({"city": city}).to_string()
        }})
    };
    let mut body = sent(json!({
        "model": "m",
        "messages": [
            {"role": "user", "content": "Oslo and Rome?"},
            {"role": "assistant", "content": "", "tool_calls": [call("1", "Oslo"), call("2", "Rome")]},
            {"role": "tool", "tool_call_id": "1", "content": "{\"t\":1}"},
            {"role": "tool", "tool_call_id": "2", "content": "sunny, 25 C"},
            {"role": "assistant", "content": "Cold, and sunny."},
            {"role": "user", "content": "Thanks"}
        ]
    }))
    .await;
    for content in body["contents"].as_array_mut().expect("contents") {
        for part in content["parts"].as_array_mut().expect("parts") {
            part.as_object_mut()
                .expect("a part")
                .remove("thoughtSignature");
        }
    }
    let called = |id: &str, city: &str| json!({"functionCall": {"id": id, "name": "weather", "args": {"city": city}}});
    let result = |id: &str, value: Value| json!({"functionResponse": {"id": id, "name": "weather", "response": {"result": value}}});
    assert_eq!(
        body["contents"],
        json!([
            {"role": "user", "parts": [{"text": "Oslo and Rome?"}]},
            {"role": "model", "parts": [called("1", "Oslo"), called("2", "Rome")]},
            {"role": "user", "parts": [result("1", json!({"t": 1})), result("2", json!("sunny, 25 C"))]},
            {"role": "model", "parts": [{"text": "Cold, and sunny."}]},
            {"role": "user", "parts": [{"text": "Thanks"}]}
        ])
    );
}

#[tokio::test]
async fn an_image_is_sent_and_content_gemini_cannot_take_is_refused() {
    let user = |part: Value| {
        json!({"model": "m", "messages": [
            {"role": "user", "content": [{"type": "text", "text": "what is it"}, part]}
        ]})
    };
    let image = |url: &str| user(json!({"type": "image_url", "image_url": {"url": url}}));
    assert_eq!(
        sent(image("data:image/png;base64,iVBORw0KGgo=")).await["contents"][0]["parts"],
        json!([
            {"text": "what is it"},
            {"inlineData": {"mimeType": "image/png", "data": "iVBORw0KGgo="}}
        ])
    );

    let server = MockServer::start().await;
    for chat in [
        image("https://example.com/a.png"),
        user(json!({"type": "input_audio", "input_audio": {"data": "AA==", "format": "wav"}})),
    ] {
        let error = refused(model(&server).chat_request(request(chat)).await);
        assert_eq!(
            ApiErrorKind::of(&error),
            Some(ApiErrorKind::InvalidRequest),
            "{error}"
        );
    }
    assert_eq!(
        server.received_requests().await.map(|sent| sent.len()),
        Some(0)
    );
}

/// Gemini streams each call whole, in a chunk of its own, and ends with a chunk that has none.
#[tokio::test]
async fn two_calls_of_one_function_stay_two_calls() {
    let call = |city: &str| json!({"functionCall": {"name": "weather", "args": {"city": city}}});
    let whole = json!({
        "responseId": "r",
        "candidates": [{
            "content": {"role": "model", "parts": [call("Oslo"), call("Rome")]},
            "finishReason": "STOP"
        }]
    });
    let chunk = |parts: Value| json!({"responseId": "r", "candidates": [{"content": {"role": "model", "parts": parts}}]});
    let mut last = chunk(json!([{"text": ""}]));
    last["candidates"][0]["finishReason"] = json!("STOP");

    let completion = serde_json::to_value(complete(whole).await.expect("a completion"))
        .expect("a completion as JSON");
    let message = &completion["choices"][0];
    let calls: Vec<Value> = [("call_r_0_0", "Oslo"), ("call_r_0_1", "Rome")]
        .into_iter()
        .map(|(id, city)| {
            json!({"id": id, "type": "function", "function": {
                "name": "weather", "arguments": json!({"city": city}).to_string()
            }})
        })
        .collect();
    assert_eq!(message["message"]["tool_calls"], json!(calls));
    assert_eq!(message["finish_reason"], "tool_calls");

    let chunks = stream(&[
        chunk(json!([call("Oslo")])),
        chunk(json!([call("Rome")])),
        last,
    ])
    .await;
    let mut streamed = Vec::new();
    let mut finish = Value::Null;
    for chunk in chunks {
        let chunk = serde_json::to_value(chunk.expect("a chunk")).expect("a chunk as JSON");
        let choice = &chunk["choices"][0];
        streamed.extend(
            choice["delta"]["tool_calls"]
                .as_array()
                .cloned()
                .unwrap_or_default(),
        );
        finish = choice["finish_reason"].clone();
    }
    let expected: Vec<Value> = calls
        .into_iter()
        .enumerate()
        .map(|(index, mut call)| {
            call["index"] = json!(index);
            call
        })
        .collect();
    assert_eq!(streamed, expected);
    assert_eq!(finish, "tool_calls");
}

/// Each candidate is one the discovery document allows, and none needs `content.parts`.
#[tokio::test]
async fn every_way_a_candidate_can_stop_is_read() {
    let candidate = |reason: &str| {
        json!({"candidates": [{
            "content": {"role": "model"},
            "finishReason": reason,
            "finishMessage": "why",
            "safetyRatings": [
                {"category": "HARM_CATEGORY_CIVIC_INTEGRITY", "probability": "NEGLIGIBLE"}
            ]
        }]})
    };
    for (reason, expected) in [
        ("STOP", "stop"),
        ("OTHER", "stop"),
        ("ADDED_LATER", "stop"),
        ("MAX_TOKENS", "length"),
        ("SAFETY", "content_filter"),
        ("RECITATION", "content_filter"),
        ("BLOCKLIST", "content_filter"),
        ("PROHIBITED_CONTENT", "content_filter"),
        ("SPII", "content_filter"),
        ("MODEL_ARMOR", "content_filter"),
    ] {
        let completion = complete(candidate(reason)).await.expect("a completion");
        let completion = serde_json::to_value(completion).expect("a completion as JSON");
        assert_eq!(
            completion["choices"][0]["finish_reason"], expected,
            "{reason}"
        );

        let chunks = stream(&[candidate(reason)]).await;
        assert_eq!(chunks.len(), 1, "{reason}");
        let chunk = serde_json::to_value(chunks[0].as_ref().expect("a chunk")).expect("JSON");
        assert_eq!(chunk["choices"][0]["finish_reason"], expected, "{reason}");
    }

    for (reason, cause) in [
        (
            "MALFORMED_FUNCTION_CALL",
            "it wrote a malformed function call",
        ),
        (
            "UNEXPECTED_TOOL_CALL",
            "it called a tool it was not offered",
        ),
        ("TOO_MANY_TOOL_CALLS", "it called too many tools in a row"),
        ("MALFORMED_RESPONSE", "it wrote a malformed response"),
    ] {
        let expected =
            format!("Gemini did not finish its answer: {cause} (why). Send the request again.");
        assert_eq!(refused(complete(candidate(reason)).await).message, expected);
        let mut chunks = stream(&[candidate(reason)]).await;
        assert_eq!(chunks.len(), 1);
        assert_eq!(refused(chunks.remove(0)).message, expected);
    }
}

#[tokio::test]
async fn a_blocked_prompt_is_an_invalid_request_that_says_why() {
    let blocked = json!({
        "promptFeedback": {
            "blockReason": "PROHIBITED_CONTENT",
            "blockReasonMessage": "The prompt was blocked."
        },
        "usageMetadata": {"promptTokenCount": 10, "totalTokenCount": 10}
    });
    let completion = refused(complete(blocked.clone()).await);
    let mut chunks = stream(&[blocked]).await;
    assert_eq!(chunks.len(), 1);
    for error in [completion, refused(chunks.remove(0))] {
        assert_eq!(
            error.message,
            "Gemini blocked the prompt (PROHIBITED_CONTENT): The prompt was blocked."
        );
        assert_eq!(ApiErrorKind::of(&error), Some(ApiErrorKind::InvalidRequest));
        assert_eq!(error.code.as_deref(), Some("content_filter"));
    }
}

/// `totalTokenCount` is the sum of the prompt, candidate, tool result and thought counts, and the
/// prompt's count already holds the cached tokens.
#[tokio::test]
async fn usage_counts_each_token_once_and_a_stream_reports_it_once() {
    let usage = |candidates: u32, thoughts: u32| {
        json!({
            "promptTokenCount": 100,
            "cachedContentTokenCount": 80,
            "toolUsePromptTokenCount": 3,
            "candidatesTokenCount": candidates,
            "thoughtsTokenCount": thoughts,
            "totalTokenCount": 103 + candidates + thoughts
        })
    };
    let with_usage = |usage: Value| {
        let mut reply = answer(&json!([{"text": "ok"}]));
        reply["usageMetadata"] = usage;
        reply
    };
    let expected = json!({
        "prompt_tokens": 103,
        "completion_tokens": 12,
        "total_tokens": 115,
        "prompt_tokens_details": {"cached_tokens": 80},
        "completion_tokens_details": {"reasoning_tokens": 7}
    });
    let as_json = |usage| {
        let mut usage = serde_json::to_value(usage).expect("usage as JSON");
        for details in ["prompt_tokens_details", "completion_tokens_details"] {
            usage[details]
                .as_object_mut()
                .expect("token details")
                .retain(|_, count| !count.is_null());
        }
        usage
    };

    let completion = complete(with_usage(usage(5, 7)))
        .await
        .expect("a completion");
    assert_eq!(as_json(completion.usage), expected);

    let running = |candidates| {
        let mut reply = with_usage(usage(candidates, 7));
        reply["candidates"][0]
            .as_object_mut()
            .expect("a candidate")
            .remove("finishReason");
        reply
    };
    // Usage comes with the finish, where a round of tool calls reads it, or in a chunk after it.
    let late = json!({"usageMetadata": usage(5, 7)});
    for (events, finish) in [
        (vec![running(1), running(3), with_usage(usage(5, 7))], 2),
        (vec![running(1), answer(&json!([{"text": "ok"}])), late], 1),
    ] {
        let chunks: Vec<_> = stream(&events)
            .await
            .into_iter()
            .collect::<Result<_, _>>()
            .expect("the stream ends well");
        assert_eq!(chunks.len(), 3);
        assert!(chunks[..2].iter().all(|chunk| chunk.usage.is_none()));
        assert!(chunks[finish].choices[0].finish_reason.is_some());
        assert_eq!(as_json(chunks[2].usage.clone()), expected);
    }
}

/// With `n` answers, the first to finish is not the end.
#[tokio::test]
async fn usage_follows_the_last_of_several_candidates() {
    let finish = |index: u32, total: u32| {
        json!({
            "candidates": [{
                "content": {"role": "model", "parts": [{"text": "ok"}]},
                "finishReason": "STOP",
                "index": index
            }],
            "usageMetadata": {"totalTokenCount": total}
        })
    };
    let server = vertex(200, &Value::Null, &[finish(1, 4), finish(0, 9)]).await;
    let mut chat = hi();
    chat.n = Some(2);
    let chunks: Vec<_> = model(&server)
        .chat_stream(chat)
        .await
        .expect("a stream")
        .map(|chunk| chunk.expect("a chunk"))
        .map(|chunk| (chunk.choices[0].index, chunk.usage.map(|u| u.total_tokens)))
        .collect()
        .await;
    assert_eq!(chunks, [(1, None), (0, Some(9))]);
}

/// An empty response, or a stream that stops before a finish reason, is never a complete answer.
#[tokio::test]
async fn a_missing_or_unfinished_answer_is_an_error() {
    let no_answer = "Gemini sent a response without an answer. Send the request again.";
    let cut_short = "Gemini's answer ended before it was complete. Send the request again.";
    let usage_only = json!({"usageMetadata": {"promptTokenCount": 1, "totalTokenCount": 1}});
    for reply in [json!({}), usage_only.clone()] {
        assert_eq!(refused(complete(reply).await).message, no_answer);
    }

    let unfinished =
        json!({"candidates": [{"content": {"role": "model", "parts": [{"text": "par"}]}}]});
    for reply in [json!({"candidates": [{}]}), unfinished.clone()] {
        assert_eq!(refused(complete(reply).await).message, cut_short);
    }
    for (events, chunks_before, message) in [
        (vec![], 0, no_answer),
        (vec![usage_only], 0, no_answer),
        (vec![unfinished], 1, cut_short),
    ] {
        let mut chunks = stream(&events).await;
        assert_eq!(chunks.len(), chunks_before + 1);
        assert_eq!(refused(chunks.remove(chunks_before)).message, message);
    }
}

/// An unknown kind of part is passed over. A function call that cannot be read is an error, never an
/// answer without the call.
#[tokio::test]
async fn a_malformed_function_call_part_is_an_error() {
    let unknown = json!([{"executableCode": {"code": "1"}}, {"text": "ok"}]);
    let completion = complete(answer(&unknown)).await.expect("a completion");
    assert_eq!(completion.choices[0].message.content.as_deref(), Some("ok"));

    let malformed = answer(&json!([{"functionCall": {"name": "weather", "args": "bad"}}]));
    let mut chunks = stream(std::slice::from_ref(&malformed)).await;
    assert_eq!(chunks.len(), 1);
    for error in [
        complete(malformed).await.map(|_| ()),
        chunks.remove(0).map(|_| ()),
    ] {
        assert!(
            matches!(error, Err(OpenAIError::JSONDeserialize(..))),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn a_refusal_keeps_its_status_and_message() {
    for (status, kind) in [
        (400, Some(ApiErrorKind::InvalidRequest)),
        (401, Some(ApiErrorKind::Authentication)),
        (403, Some(ApiErrorKind::PermissionDenied)),
        (404, Some(ApiErrorKind::NotFound)),
        (429, Some(ApiErrorKind::RateLimited)),
        (500, None),
        (503, None),
    ] {
        let error = json!({"error": {"code": status, "message": "Google said no.", "status": "X"}});
        for body in [error.clone(), json!([error])] {
            let server = vertex(status, &body, &[]).await;
            let completion = refused(model(&server).chat_request(hi()).await);
            let Err(OpenAIError::ApiError(streamed)) = model(&server).chat_stream(hi()).await
            else {
                panic!("a refused request returned a stream");
            };
            for error in [completion, streamed] {
                assert_eq!(error.message, "Google said no.");
                assert_eq!(ApiErrorKind::of(&error), kind, "{status}");
            }
        }
    }

    // An error can also arrive after the answer began.
    let mut chunks = stream(&[
        answer(&json!([{"text": "par"}])),
        json!({"error": {"code": 429, "message": "Out of capacity.", "status": "RESOURCE_EXHAUSTED"}}),
    ])
    .await;
    assert_eq!(chunks.len(), 2);
    let error = refused(chunks.remove(1));
    assert_eq!(error.message, "Out of capacity.");
    assert_eq!(ApiErrorKind::of(&error), Some(ApiErrorKind::RateLimited));
}

/// Nothing listens at the address. The error is the kind that Spice's APIs describe without the
/// endpoint's address.
#[tokio::test]
async fn an_unreachable_endpoint_is_a_connection_error() {
    // The client end of an open connection holds its port and does not listen on it.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a free port");
    let held = TcpSocket::new_v4().expect("a socket");
    // Linux may give a port that `connect` chose to the request too, which then reaches itself.
    held.bind((Ipv4Addr::LOCALHOST, 0).into())
        .expect("a second free port");
    let held = held
        .connect(listener.local_addr().expect("the listener's address"))
        .await
        .expect("a connection");
    let address = held.local_addr().expect("the client's address");
    let model = model_at(format!("http://{address}"));
    match model.chat_request(hi()).await {
        Err(OpenAIError::Reqwest(error)) => {
            assert!(error.is_connect(), "{error}");
            assert!(!error.is_timeout(), "{error}");
            assert!(!error.to_string().contains("127.0.0.1"), "{error}");
        }
        other => panic!("expected a connection error, got {other:?}"),
    }
}
