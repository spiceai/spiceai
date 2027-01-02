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

//! The HTTP client that hosted model endpoints are reached with, and the bounds it holds an
//! endpoint to.
//!
//! An endpoint has [`Limits::connect_timeout`] to accept a connection and
//! [`Limits::read_timeout`] to start its answer and then to send each next part of it, so a
//! stream runs for as long as data keeps arriving. A response is read whole, up to
//! [`Limits::max_response_bytes`] once decoded, unless it is the successful answer to a request
//! that asked for a stream; then each of its server-sent events is held to that size instead,
//! and all of its events together to [`Limits::max_stream_bytes`]. Without that bound on the
//! whole stream, an endpoint that kept sending events would grow every copy of the answer that
//! is kept as it streams (the text gathered for task history and for a caller that asked for
//! the whole answer) until the runtime ran out of memory. A stream the endpoint closes before
//! its answer is whole ends with an error ([`AnswerProgress`]).
//!
//! A request is sent again only when the endpoint never received it, as [`http_retry`]
//! describes.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use async_openai::Client;
use async_openai::config::Config;
use async_openai::error::OpenAIError;
use async_openai::middleware::HttpRequestFactory;
use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use http_body_limit::Limit;
use reqwest::{Response, ResponseBuilderExt};
use serde::Deserialize;
use serde::de::IgnoredAny;
use snafu::prelude::*;

/// How long a model endpoint may take to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a model endpoint may take to start its answer, and then to send each next part of
/// it.
const READ_TIMEOUT: Duration = Duration::from_mins(10);

/// The most of a model response held in memory: a non-streamed body once decoded, or one
/// server-sent event of a stream.
const MAX_RESPONSE_BYTES: usize = 256 * 1024 * 1024;

/// The most bytes all the server-sent events of one streamed answer may hold together.
///
/// A model's longest answers are a few hundred thousand tokens, which their events carry in
/// tens of megabytes, so this is several times what any answer needs.
const MAX_STREAM_BYTES: usize = 256 * 1024 * 1024;

/// The most choices of one streamed answer that are followed to their finish reason, so an endpoint
/// cannot grow that record without end. `OpenAI` accepts at most 128 choices in a request.
const MAX_FOLLOWED_CHOICES: usize = 1024;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The timeouts and the size bounds a model endpoint is held to.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) connect_timeout: Duration,
    pub(crate) read_timeout: Duration,
    /// The most of a non-streamed body once decoded, or of one server-sent event of a stream.
    pub(crate) max_response_bytes: usize,
    /// The most of all the server-sent events of one streamed answer together.
    pub(crate) max_stream_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connect_timeout: CONNECT_TIMEOUT,
            read_timeout: READ_TIMEOUT,
            max_response_bytes: MAX_RESPONSE_BYTES,
            max_stream_bytes: MAX_STREAM_BYTES,
        }
    }
}

impl Limits {
    /// A `reqwest` client with these timeouts, under the egress policy and the [`http_retry`]
    /// policy of [`crate::provider::guarded_client_builder`].
    #[expect(
        clippy::expect_used,
        reason = "the egress policy, the retry policy and the timeouts add no failure: the build fails only where `reqwest::Client::new()` panics"
    )]
    pub(crate) fn http_client(&self) -> reqwest::Client {
        crate::provider::guarded_client_builder()
            .connect_timeout(self.connect_timeout)
            .read_timeout(self.read_timeout)
            .build()
            .expect("build an HTTP client for a model endpoint")
    }
}

/// An `async-openai` client that sends each request once, through a [`BoundedService`].
pub(crate) fn client<C: Config>(config: C, limits: Limits) -> Client<C> {
    let service = BoundedService::new(limits);
    Client::build(service.http_client().clone(), config).with_http_service(service)
}

/// Sends each request to the endpoint once, as `async-openai`'s `ReqwestService` does, and holds
/// its response to [`Limits::max_response_bytes`] and [`Limits::max_stream_bytes`].
#[derive(Clone, Debug)]
pub(crate) struct BoundedService {
    client: reqwest::Client,
    max_response_bytes: usize,
    max_stream_bytes: usize,
}

impl BoundedService {
    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            client: limits.http_client(),
            max_response_bytes: limits.max_response_bytes,
            max_stream_bytes: limits.max_stream_bytes,
        }
    }

    pub(crate) fn http_client(&self) -> &reqwest::Client {
        &self.client
    }
}

impl tower::Service<HttpRequestFactory> for BoundedService {
    type Response = Response;
    type Error = OpenAIError;
    type Future = Pin<Box<dyn Future<Output = Result<Response, OpenAIError>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: HttpRequestFactory) -> Self::Future {
        let client = self.client.clone();
        let max_bytes = self.max_response_bytes;
        let max_stream_bytes = self.max_stream_bytes;
        Box::pin(async move {
            let request = request.build().await?;
            let asked = AskedStream::of(&request);
            let response = client
                .execute(request)
                .await
                .map_err(OpenAIError::Reqwest)?;
            match asked {
                Some(asked) if response.status().is_success() => {
                    Ok(limit_events(response, max_bytes, max_stream_bytes, asked))
                }
                _ => read_whole(response, max_bytes).await,
            }
        })
    }
}

/// The streamed answer a request asks for, which a Chat Completions, Responses or Messages
/// request does with `"stream": true` in its JSON body. The server chooses the content type it
/// answers with, so only the request decides whether a response is read as a stream.
#[derive(Clone, Copy, Debug)]
struct AskedStream {
    /// How many choices the answer has: a Chat Completions request's `n`, or 1.
    choices: usize,
}

impl AskedStream {
    /// `None` when `request` does not ask for a stream.
    fn of(request: &reqwest::Request) -> Option<Self> {
        #[derive(Deserialize)]
        struct Body {
            stream: Option<bool>,
            n: Option<usize>,
        }
        let body: Body = serde_json::from_slice(request.body()?.as_bytes()?).ok()?;
        (body.stream == Some(true)).then(|| Self {
            choices: body.n.unwrap_or(1),
        })
    }
}

/// `response` with its body read whole, up to `max_bytes` once decoded.
async fn read_whole(response: Response, max_bytes: usize) -> Result<Response, OpenAIError> {
    http_body_limit::buffer(response, Limit::Size(max_bytes))
        .await
        .map_err(|error| match error {
            http_body_limit::Error::Read { source } => OpenAIError::Reqwest(source),
            error => OpenAIError::Boxed(Box::new(error)),
        })
}

/// `response` with its body passed on a line at a time, each server-sent event in it held to
/// `max_event_bytes`, and the whole body to `max_stream_bytes`.
///
/// `eventsource-stream` parses its whole buffer again for each chunk it receives, so a line that
/// arrives in many chunks would cost time quadratic in its length. Passed whole lines, it parses
/// each line once.
fn limit_events(
    response: Response,
    max_event_bytes: usize,
    max_stream_bytes: usize,
    asked: AskedStream,
) -> Response {
    // The builder carries only the URL, which cannot fail to set.
    let (mut parts, ()) = http::Response::builder()
        .url(response.url().clone())
        .body(())
        .unwrap_or_default()
        .into_parts();
    parts.status = response.status();
    parts.version = response.version();
    parts.headers = response.headers().clone();
    let mut endpoint = response.url().clone();
    endpoint.set_query(None);
    endpoint.set_fragment(None);
    let body = event_lines(
        Box::pin(response.bytes_stream()),
        EventLines::new(max_event_bytes, max_stream_bytes),
        AnswerProgress::new(asked),
        endpoint.to_string(),
    );
    Response::from(http::Response::from_parts(
        parts,
        reqwest::Body::wrap_stream(body),
    ))
}

/// `chunks` split by `lines`, ending with an error at the first event past its cap, at the first
/// byte past the cap on the whole stream, or when the endpoint closes the stream before its
/// answer is whole.
fn event_lines<S>(
    chunks: Pin<Box<S>>,
    lines: EventLines,
    progress: AnswerProgress,
    endpoint: String,
) -> impl Stream<Item = Result<Bytes, BoxError>> + Send + 'static
where
    S: Stream<Item = reqwest::Result<Bytes>> + Send + 'static,
{
    struct State<S> {
        chunks: Pin<Box<S>>,
        /// `None` once the stream has ended.
        lines: Option<EventLines>,
        progress: AnswerProgress,
        /// An error to return after the lines returned with it.
        refused: Option<TooLarge>,
        endpoint: String,
    }

    impl<S> State<S> {
        fn refuse<E>(mut self, error: E) -> (Result<Bytes, BoxError>, Self)
        where
            E: std::error::Error + Send + Sync + 'static,
        {
            // The reader of the body reports only that it failed, so say why here.
            tracing::warn!(
                "Failed to read a streamed answer from the model endpoint '{}', so the answer was \
                 cut short. Cause: {error}",
                self.endpoint
            );
            self.lines = None;
            (Err(error.into()), self)
        }
    }

    let state = State {
        chunks,
        lines: Some(lines),
        progress,
        refused: None,
        endpoint,
    };
    futures::stream::unfold(state, |mut state| async move {
        if let Some(error) = state.refused.take() {
            return Some(state.refuse(error));
        }
        loop {
            let lines = state.lines.as_mut()?;
            match state.chunks.next().await {
                Some(Ok(chunk)) => {
                    let (complete, refused) = lines.push(&chunk);
                    state.refused = refused;
                    if let Some(complete) = complete {
                        state.progress.read_lines(&complete);
                        return Some((Ok(complete), state));
                    }
                    if let Some(error) = state.refused.take() {
                        return Some(state.refuse(error));
                    }
                }
                Some(Err(error)) => {
                    state.lines = None;
                    return Some((Err(error.into()), state));
                }
                None => {
                    let rest = state.lines.take()?.finish();
                    if let Some(rest) = &rest {
                        state.progress.read_line(rest);
                    }
                    if !state.progress.is_whole() {
                        return Some(state.refuse(EndedEarly));
                    }
                    // The stream's reader holds an event back until it sees whether an LF follows
                    // its last CR, so finish that line ending.
                    let rest = rest
                        .or_else(|| state.progress.after_cr.then(|| Bytes::from_static(b"\n")))?;
                    return Some((Ok(rest), state));
                }
            }
        }
    })
}

/// The part of a streamed answer that passed its cap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    /// One server-sent event.
    Event,
    /// All the events of the stream together.
    Stream,
}

impl std::fmt::Display for Part {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Part::Event => "one server-sent event",
            Part::Stream => "the streamed answer",
        })
    }
}

#[derive(Debug, Snafu)]
#[snafu(display("{part} is larger than {limit} bytes"))]
struct TooLarge {
    part: Part,
    limit: usize,
}

#[derive(Debug, Snafu)]
#[snafu(display(
    "the endpoint closed the stream before the answer was complete. Send the request again, and \
     if this repeats, check the endpoint's logs"
))]
struct EndedEarly;

/// Follows a streamed answer to tell whether the endpoint finished it, since an endpoint that
/// stops part-way, such as one that restarts behind a gateway, can close the response as cleanly
/// as one that is done.
///
/// An answer is whole once the endpoint sent any of these:
/// - `[DONE]`, which ends a Chat Completions stream;
/// - a finish reason for each choice asked for, for the compatible servers that omit `[DONE]`;
/// - the last event of a Responses or Messages stream;
/// - an error, or an event that is not the JSON expected here. The stream's reader reports
///   those itself, so the stream already fails.
#[derive(Debug)]
struct AnswerProgress {
    asked: AskedStream,
    /// The data of the event being received, its lines joined by LF.
    data: Vec<u8>,
    /// Whether the event being received is a `keepalive`, which the stream's reader skips.
    keepalive: bool,
    /// Whether the last line read ended with a CR, which an LF next to it joins.
    after_cr: bool,
    /// Whether an event that ends any answer has arrived.
    ended: bool,
    /// Whether each choice has sent its finish reason. A choice can send more after it, such as
    /// content filter results. Holds at most [`MAX_FOLLOWED_CHOICES`].
    finished: BTreeMap<u32, bool>,
}

impl AnswerProgress {
    fn new(asked: AskedStream) -> Self {
        Self {
            asked,
            data: Vec::new(),
            keepalive: false,
            after_cr: false,
            ended: false,
            finished: BTreeMap::new(),
        }
    }

    /// Reads whole lines, as [`EventLines::push`] returns them.
    fn read_lines(&mut self, mut lines: &[u8]) {
        if std::mem::take(&mut self.after_cr) {
            lines = lines.strip_prefix(b"\n").unwrap_or(lines);
        }
        while !self.ended
            && let Some(end) = lines.iter().position(|byte| matches!(byte, b'\r' | b'\n'))
        {
            self.read_line(&lines[..end]);
            let ending = lines[end];
            lines = &lines[end + 1..];
            if ending == b'\r' {
                self.after_cr = lines.is_empty();
                lines = lines.strip_prefix(b"\n").unwrap_or(lines);
            }
        }
    }

    /// Reads one line, without its ending. An empty line ends an event.
    fn read_line(&mut self, line: &[u8]) {
        if line.is_empty() {
            let data = std::mem::take(&mut self.data);
            let keepalive = std::mem::take(&mut self.keepalive);
            if !data.is_empty() && !keepalive {
                self.read_event(&data);
            }
            return;
        }
        if let Some(name) = line.strip_prefix(b"event:") {
            self.keepalive = name.strip_prefix(b" ").unwrap_or(name) == b"keepalive";
            return;
        }
        let Some(value) = line.strip_prefix(b"data:") else {
            return;
        };
        let value = value.strip_prefix(b" ").unwrap_or(value);
        if value == b"[DONE]" {
            self.ended = true;
            return;
        }
        if !self.data.is_empty() {
            self.data.push(b'\n');
        }
        self.data.extend_from_slice(value);
    }

    fn read_event(&mut self, data: &[u8]) {
        #[derive(Deserialize)]
        struct Event {
            r#type: Option<String>,
            error: Option<IgnoredAny>,
            choices: Option<Vec<Choice>>,
        }
        #[derive(Deserialize)]
        struct Choice {
            #[serde(default)]
            index: u32,
            finish_reason: Option<IgnoredAny>,
        }

        let Ok(event) = serde_json::from_slice::<Event>(data) else {
            self.ended = true;
            return;
        };
        self.ended |= event.error.is_some()
            || matches!(
                event.r#type.as_deref(),
                Some(
                    "response.completed"
                        | "response.incomplete"
                        | "response.failed"
                        | "message_stop"
                        | "error"
                )
            );
        for choice in event.choices.into_iter().flatten() {
            if self.finished.len() < MAX_FOLLOWED_CHOICES
                || self.finished.contains_key(&choice.index)
            {
                *self.finished.entry(choice.index).or_default() |= choice.finish_reason.is_some();
            }
        }
    }

    fn is_whole(&self) -> bool {
        self.ended
            || (self.finished.len() >= self.asked.choices.clamp(1, MAX_FOLLOWED_CHOICES)
                && self.finished.values().all(|done| *done))
    }
}

/// Splits a server-sent event stream after its last complete line, and counts the bytes of the
/// event being received and of the whole stream. A line ends at LF, CR or CRLF, and an empty
/// line ends an event, as `eventsource-stream` reads them.
struct EventLines {
    max_event_bytes: usize,
    max_stream_bytes: usize,
    /// The bytes of the stream received so far, each byte counted.
    stream_bytes: usize,
    /// The start of a line whose end has not arrived.
    partial: BytesMut,
    /// The bytes of the event being received, each CRLF counted once.
    event_bytes: usize,
    /// Whether the last byte was a CR, which an LF next to it joins as one line ending.
    after_cr: bool,
    /// Whether nothing has arrived since the last line ending.
    line_empty: bool,
}

impl EventLines {
    fn new(max_event_bytes: usize, max_stream_bytes: usize) -> Self {
        Self {
            max_event_bytes,
            max_stream_bytes,
            stream_bytes: 0,
            partial: BytesMut::new(),
            event_bytes: 0,
            after_cr: false,
            line_empty: true,
        }
    }

    /// Adds `chunk`, and returns the lines it completes, if it completes any, and the error for
    /// an event or a stream that grows past its cap. The lines returned with that error end
    /// before the byte that passed the cap.
    fn push(&mut self, chunk: &Bytes) -> (Option<Bytes>, Option<TooLarge>) {
        let mut complete = 0;
        let mut refused = None;
        for (i, &byte) in chunk.iter().enumerate() {
            self.stream_bytes += 1;
            if self.stream_bytes > self.max_stream_bytes {
                refused = Some(
                    TooLargeSnafu {
                        part: Part::Stream,
                        limit: self.max_stream_bytes,
                    }
                    .build(),
                );
                break;
            }
            if std::mem::take(&mut self.after_cr) && byte == b'\n' {
                complete = i + 1;
                continue;
            }
            self.event_bytes += 1;
            if self.event_bytes > self.max_event_bytes {
                refused = Some(
                    TooLargeSnafu {
                        part: Part::Event,
                        limit: self.max_event_bytes,
                    }
                    .build(),
                );
                break;
            }
            if matches!(byte, b'\r' | b'\n') {
                if self.line_empty {
                    self.event_bytes = 0;
                }
                self.line_empty = true;
                self.after_cr = byte == b'\r';
                complete = i + 1;
            } else {
                self.line_empty = false;
            }
        }
        let lines = if complete == 0 {
            None
        } else if self.partial.is_empty() {
            Some(chunk.slice(..complete))
        } else {
            let mut lines = std::mem::take(&mut self.partial);
            lines.extend_from_slice(&chunk[..complete]);
            Some(lines.freeze())
        };
        if refused.is_none() {
            self.partial.extend_from_slice(&chunk[complete..]);
        }
        (lines, refused)
    }

    /// The start of a line that the stream ended inside.
    fn finish(self) -> Option<Bytes> {
        (!self.partial.is_empty()).then(|| self.partial.freeze())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use async_openai::config::OpenAIConfig;
    use async_openai::types::chat::{
        ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
        CreateChatCompletionRequestArgs,
    };
    use rstest::rstest;
    use serde_json::json;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    fn limits(max_response_bytes: usize) -> Limits {
        Limits {
            max_response_bytes,
            ..Limits::default()
        }
    }

    fn chat_client(api_base: String, limits: Limits) -> Client<OpenAIConfig> {
        client(
            OpenAIConfig::new()
                .with_api_base(api_base)
                .with_api_key("key"),
            limits,
        )
    }

    /// A chat request, which asks for a stream as Spice's callers do: `async-openai` is built
    /// with `byot`, so `create_stream` sends the request's own `stream`.
    fn chat_request(stream: bool) -> CreateChatCompletionRequest {
        CreateChatCompletionRequestArgs::default()
            .model("model")
            .stream(stream)
            .messages([ChatCompletionRequestUserMessageArgs::default()
                .content("hi")
                .build()
                .expect("a user message")
                .into()])
            .build()
            .expect("a chat request")
    }

    fn reply(text: &str) -> String {
        json!({
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "created": 1,
            "model": "model",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": text},
                "finish_reason": "stop"
            }]
        })
        .to_string()
    }

    fn chunk(text: &str) -> serde_json::Value {
        json!({
            "id": "chatcmpl-1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "model",
            "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]
        })
    }

    /// `data` as one server-sent event, a `data:` field for each of its lines.
    fn event(data: &str, ending: &str) -> String {
        let mut event = String::new();
        for line in data.lines() {
            event.push_str("data: ");
            event.push_str(line);
            event.push_str(ending);
        }
        event.push_str(ending);
        event
    }

    fn gzip(body: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(body).expect("compress the body");
        encoder.finish().expect("finish the gzip stream")
    }

    async fn serve(response: ResponseTemplate) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(response)
            .mount(&server)
            .await;
        server
    }

    #[rstest]
    #[case::plain(false)]
    #[case::gzip(true)]
    #[tokio::test]
    async fn a_reply_is_read_up_to_the_cap_and_refused_past_it(#[case] compressed: bool) {
        let reply = reply("hello");
        let response = if compressed {
            ResponseTemplate::new(200)
                .insert_header("content-encoding", "gzip")
                .set_body_raw(gzip(reply.as_bytes()), "application/json")
        } else {
            ResponseTemplate::new(200).set_body_raw(reply.clone(), "application/json")
        };
        let server = serve(response).await;

        let answer = chat_client(server.uri(), limits(reply.len()))
            .chat()
            .create(chat_request(false))
            .await
            .expect("a reply of exactly the cap is read");
        assert_eq!(answer.choices[0].message.content.as_deref(), Some("hello"));

        let error = chat_client(server.uri(), limits(reply.len() - 1))
            .chat()
            .create(chat_request(false))
            .await
            .expect_err("a reply one byte past the cap is refused");
        assert_eq!(
            error.to_string(),
            format!(
                "the response body is larger than the {} bytes that is read from one HTTP response",
                reply.len() - 1
            )
        );
    }

    #[tokio::test]
    async fn a_non_streamed_request_answered_with_events_is_read_whole_under_the_cap() {
        let events: String = (0..20)
            .map(|_| event(&chunk("a").to_string(), "\n"))
            .collect();
        let cap = events.len() / 2;
        let server =
            serve(ResponseTemplate::new(200).set_body_raw(events, "text/event-stream")).await;

        let error = chat_client(server.uri(), limits(cap))
            .chat()
            .create(chat_request(false))
            .await
            .expect_err("a body past the cap is refused, whatever its content type");
        assert_eq!(
            error.to_string(),
            format!(
                "the response body is larger than the {cap} bytes that is read from one HTTP response"
            )
        );
    }

    #[tokio::test]
    async fn an_endpoint_that_never_answers_times_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a local port");
        let address = listener.local_addr().expect("read the bound address");
        let server = tokio::spawn(async move {
            let (_connection, _) = listener.accept().await.expect("accept the request");
            std::future::pending::<()>().await;
        });
        let limits = Limits {
            read_timeout: Duration::from_millis(200),
            ..Limits::default()
        };

        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            chat_client(format!("http://{address}"), limits)
                .chat()
                .create(chat_request(false)),
        )
        .await
        .expect("the read timeout ends the request");
        server.abort();
        assert!(
            matches!(&outcome, Err(OpenAIError::Reqwest(error)) if error.is_timeout()),
            "{outcome:?}"
        );
    }

    #[rstest]
    #[case::one_line(chunk(&"b".repeat(400)).to_string(), false)]
    #[case::many_lines(
        serde_json::to_string_pretty(&chunk(&"b".repeat(100))).expect("JSON"),
        true
    )]
    #[tokio::test]
    async fn a_streamed_event_past_the_cap_ends_the_stream(
        #[case] large: String,
        #[case] each_line_under_the_cap: bool,
    ) {
        let cap = 250;
        let small = event(&chunk("a").to_string(), "\n");
        let large = event(&large, "\n");
        assert!(small.len() <= cap && large.len() > cap);
        assert_eq!(
            large.lines().all(|line| line.len() < cap),
            each_line_under_the_cap
        );
        let server = serve(ResponseTemplate::new(200).set_body_raw(
            format!("{small}{large}data: [DONE]\n\n"),
            "text/event-stream",
        ))
        .await;

        let mut stream = chat_client(server.uri(), limits(cap))
            .chat()
            .create_stream(chat_request(true))
            .await
            .expect("the stream opens");
        let first = stream
            .next()
            .await
            .expect("an event")
            .expect("the event under the cap is read");
        assert_eq!(first.choices[0].delta.content.as_deref(), Some("a"));
        let error = stream
            .next()
            .await
            .expect("an item")
            .expect_err("the event past the cap is refused");
        // The stream reader keeps only the transport's own description of a body that failed.
        assert_eq!(
            error.to_string(),
            "stream failed: EventStream error: Transport error: error decoding response body"
        );
        assert!(
            stream.next().await.is_none(),
            "the stream ends at the refusal"
        );
    }

    #[tokio::test]
    async fn a_stream_of_events_under_the_cap_is_read_however_long() {
        let texts = ["a", "b", "c", "d", "e", "f"];
        let events: Vec<String> = texts
            .iter()
            .zip(["\n", "\r\n", "\r"].iter().cycle())
            .map(|(text, ending)| event(&chunk(text).to_string(), ending))
            .collect();
        let cap = events.iter().map(String::len).max().expect("events");
        let body = events.concat() + "data: [DONE]\n\n";
        assert!(body.len() > cap);
        let server =
            serve(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")).await;

        let chunks: Vec<_> = chat_client(server.uri(), limits(cap))
            .chat()
            .create_stream(chat_request(true))
            .await
            .expect("the stream opens")
            .collect()
            .await;
        let read: Vec<String> = chunks
            .into_iter()
            .map(|item| {
                item.expect("an event under the cap").choices[0]
                    .delta
                    .content
                    .clone()
                    .unwrap_or_default()
            })
            .collect();
        assert_eq!(read, texts);
    }

    /// An event of exactly the cap passes and one byte more is refused, whichever line ending
    /// it uses and however it is split into chunks.
    #[test]
    fn an_event_is_held_to_the_cap() {
        for ending in ["\n", "\r\n", "\r"] {
            let one = event("x", ending);
            // Each of the event's two line endings counts once, a CRLF included.
            let counted = one.len() - 2 * (ending.len() - 1);
            let stream = one.repeat(2);
            for size in [1, 2, 3, stream.len()] {
                let read = |cap| {
                    let mut lines = EventLines::new(cap, usize::MAX);
                    stream
                        .as_bytes()
                        .chunks(size)
                        .find_map(|chunk| lines.push(&Bytes::copy_from_slice(chunk)).1)
                        .map_or(Ok(()), Err)
                };
                read(counted).unwrap_or_else(|error| {
                    panic!("{ending:?} in chunks of {size}: events of the cap pass: {error}")
                });
                let error =
                    read(counted - 1).expect_err("an event one byte past the cap is refused");
                assert_eq!((error.part, error.limit), (Part::Event, counted - 1));
            }
        }
    }

    /// A stream of exactly the cap passes and one byte more is refused, every event in it under
    /// the event cap, whichever line ending it uses and however it is split into chunks. The lines
    /// passed on with the refusal end before the byte that passed the cap.
    #[test]
    fn a_stream_is_held_to_the_cap() {
        for ending in ["\n", "\r\n", "\r"] {
            let one = event("x", ending);
            let stream = one.repeat(3);
            for size in [1, 2, 3, stream.len()] {
                let read = |cap| {
                    let mut lines = EventLines::new(one.len(), cap);
                    let mut passed = Vec::new();
                    for chunk in stream.as_bytes().chunks(size) {
                        let (complete, refused) = lines.push(&Bytes::copy_from_slice(chunk));
                        passed.extend_from_slice(complete.as_deref().unwrap_or_default());
                        if let Some(error) = refused {
                            return (passed, Some(error));
                        }
                    }
                    (passed, None)
                };
                let (passed, refused) = read(stream.len());
                assert!(
                    refused.is_none(),
                    "{ending:?} in chunks of {size}: a stream of the cap passes"
                );
                assert_eq!(passed, stream.as_bytes(), "{ending:?} in chunks of {size}");

                let (passed, refused) = read(stream.len() - 1);
                let error = refused.expect("a stream one byte past the cap is refused");
                assert_eq!(
                    (error.part, error.limit),
                    (Part::Stream, stream.len() - 1),
                    "{ending:?} in chunks of {size}"
                );
                assert!(
                    stream.as_bytes()[..stream.len() - 1].starts_with(&passed),
                    "{ending:?} in chunks of {size}: only bytes under the cap are passed on"
                );
            }
        }
    }

    /// The items a client reads from a stream of `body`: each chunk's text, or the error.
    async fn read_stream(body: String) -> Vec<Result<String, String>> {
        read_answer(chat_request(true), body).await
    }

    async fn read_answer(
        request: CreateChatCompletionRequest,
        body: String,
    ) -> Vec<Result<String, String>> {
        let server =
            serve(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")).await;
        chat_client(server.uri(), Limits::default())
            .chat()
            .create_stream(request)
            .await
            .expect("the stream opens")
            .map(|item| {
                item.map(|chunk| {
                    chunk
                        .choices
                        .iter()
                        .filter_map(|choice| choice.delta.content.clone())
                        .collect()
                })
                .map_err(|error| error.to_string())
            })
            .collect()
            .await
    }

    /// A chunk of `choices`, each its index, text and finish reason.
    fn choices(choices: &[(u32, &str, Option<&str>)]) -> String {
        let mut chunk = chunk("");
        chunk["choices"] = choices
            .iter()
            .map(|(index, text, finish_reason)| {
                json!({"index": index, "delta": {"content": text}, "finish_reason": finish_reason})
            })
            .collect();
        event(&chunk.to_string(), "\n")
    }

    #[rstest]
    #[case::between_events(choices(&[(0, "a", None)]))]
    #[case::inside_an_event(choices(&[(0, "a", None)]) + "data: {\"id\":\"chatcmpl-1\",\"obj")]
    #[case::before_the_blank_line_of_the_last_event(
        choices(&[(0, "a", None)]) + choices(&[(0, "b", Some("stop"))]).trim_end()
    )]
    #[case::one_choice_of_two_unfinished(
        choices(&[(0, "a", None), (1, "", None)]) + &choices(&[(0, "", Some("stop"))])
    )]
    #[tokio::test]
    async fn a_stream_closed_before_its_answer_is_whole_ends_with_an_error(#[case] body: String) {
        let items = read_stream(body).await;
        assert_eq!(items[0], Ok("a".to_string()));
        assert_eq!(
            items.last(),
            Some(&Err(
                "stream failed: EventStream error: Transport error: error decoding response body"
                    .to_string()
            )),
            "{items:?}"
        );
        assert_eq!(items.iter().filter(|item| item.is_err()).count(), 1);
    }

    #[rstest]
    #[case::done_without_a_finish_reason(choices(&[(0, "a", None)]) + "data: [DONE]\n\n")]
    #[case::done_without_a_line_ending(choices(&[(0, "a", None)]) + "data: [DONE]")]
    #[case::a_finish_reason_without_done(choices(&[(0, "a", Some("stop"))]))]
    #[case::content_after_the_finish_reason(
        choices(&[(0, "a", Some("stop"))]) + &choices(&[(0, "", None)])
    )]
    #[tokio::test]
    async fn a_stream_that_ends_its_answer_has_no_error(#[case] body: String) {
        let items = read_stream(body).await;
        assert_eq!(items[0], Ok("a".to_string()));
        assert!(items.iter().all(Result::is_ok), "{items:?}");
    }

    /// Whether an answer is whole does not depend on the line endings, on how its bytes were
    /// split, or on how many `data:` lines an event uses.
    #[test]
    fn an_answer_is_followed_however_its_stream_is_split() {
        let unfinished = serde_json::to_string_pretty(&chunk("a")).expect("JSON");
        let finished = unfinished.replace("null", "\"stop\"");
        assert_ne!(unfinished, finished);
        for (events, whole) in [
            (vec![unfinished.as_str()], false),
            (vec![&unfinished, &finished], true),
            (
                vec![r#"{"type":"response.output_text.delta","delta":"a"}"#],
                false,
            ),
            (vec![r#"{"type":"response.completed"}"#], true),
            (vec![r#"{"type":"response.incomplete"}"#], true),
            (vec![r#"{"type":"response.failed"}"#], true),
            (vec![r#"{"type":"content_block_delta","index":0}"#], false),
            (vec![r#"{"type":"message_stop"}"#], true),
            (vec![r#"{"error":{"message":"overloaded"}}"#], true),
            (vec![], false),
        ] {
            for ending in ["\n", "\r\n", "\r"] {
                let stream: String = events.iter().map(|data| event(data, ending)).collect();
                for size in [1, 2, 3, stream.len().max(1)] {
                    let mut lines = EventLines::new(4096, usize::MAX);
                    let mut progress = AnswerProgress::new(AskedStream { choices: 1 });
                    for chunk in stream.as_bytes().chunks(size) {
                        if let (Some(complete), _) = lines.push(&Bytes::copy_from_slice(chunk)) {
                            progress.read_lines(&complete);
                        }
                    }
                    assert_eq!(
                        progress.is_whole(),
                        whole,
                        "{events:?} with {ending:?} in chunks of {size}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn a_stream_past_its_cap_ends_though_each_event_is_under_the_event_cap() {
        let events: Vec<String> = (0..20)
            .map(|_| event(&chunk("a").to_string(), "\n"))
            .collect();
        let max_event_bytes = events.iter().map(String::len).max().expect("events");
        // The first two events fit; the third passes the cap on the whole stream.
        let max_stream_bytes = events[0].len() + events[1].len() + 1;
        let body = events.concat() + "data: [DONE]\n\n";
        let server =
            serve(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")).await;

        let items: Vec<_> = chat_client(
            server.uri(),
            Limits {
                max_response_bytes: max_event_bytes,
                max_stream_bytes,
                ..Limits::default()
            },
        )
        .chat()
        .create_stream(chat_request(true))
        .await
        .expect("the stream opens")
        .collect()
        .await;
        assert_eq!(items.len(), 3, "two events, then the refusal");
        for item in &items[..2] {
            let read = item
                .as_ref()
                .expect("an event under the stream cap is read");
            assert_eq!(read.choices[0].delta.content.as_deref(), Some("a"));
        }
        let error = items[2]
            .as_ref()
            .expect_err("the event that passes the stream cap is refused");
        // The stream reader keeps only the transport's own description of a body that failed.
        assert_eq!(
            error.to_string(),
            "stream failed: EventStream error: Transport error: error decoding response body"
        );
    }

    #[tokio::test]
    async fn a_keepalive_event_does_not_end_an_answer() {
        let keepalive = "event: keepalive\ndata: ping\n\n";
        let cut = format!("{keepalive}{}{keepalive}", choices(&[(0, "a", None)]));
        let items = read_stream(cut).await;
        assert_eq!(items[0], Ok("a".to_string()));
        assert!(items[1].is_err() && items.len() == 2, "{items:?}");
    }

    /// The stream's reader waits for the byte after a CR, so an event whose last CR ends the body
    /// would be dropped with its text.
    #[rstest]
    #[case::between_cr_and_lf("\r\n", 1)]
    #[case::cr_line_endings("\r", 0)]
    #[tokio::test]
    async fn an_answer_that_ends_with_a_cr_is_read_whole(
        #[case] ending: &str,
        #[case] cut_bytes: usize,
    ) {
        let first = event(&chunk("a").to_string(), ending);
        let last = event(&chunk("b").to_string().replace("null", "\"stop\""), ending);
        let mut body = first + &last;
        body.truncate(body.len() - cut_bytes);
        assert!(body.ends_with('\r'));
        assert_eq!(
            read_stream(body).await,
            [Ok("a".to_string()), Ok("b".to_string())]
        );
    }

    /// A stream without `[DONE]` is whole only once every choice the request asked for finished.
    #[rstest]
    #[case::one_of_two(choices(&[(0, "a", Some("stop"))]), false)]
    #[case::both(
        choices(&[(0, "a", Some("stop"))]) + &choices(&[(1, "b", Some("stop"))]),
        true
    )]
    #[case::one_of_two_and_done(
        choices(&[(0, "a", Some("stop"))]) + "data: [DONE]\n\n",
        true
    )]
    #[tokio::test]
    async fn each_requested_choice_has_to_finish(#[case] body: String, #[case] whole: bool) {
        let mut request = chat_request(true);
        request.n = Some(2);
        let items = read_answer(request, body).await;
        assert_eq!(items[0], Ok("a".to_string()));
        assert_eq!(items.iter().all(Result::is_ok), whole, "{items:?}");
    }

    #[test]
    fn the_choices_followed_are_bounded() {
        let mut progress = AnswerProgress::new(AskedStream { choices: 1 });
        for index in 0..2 * MAX_FOLLOWED_CHOICES {
            progress.read_event(
                json!({"choices": [{"index": index, "finish_reason": null}]})
                    .to_string()
                    .as_bytes(),
            );
        }
        assert_eq!(progress.finished.len(), MAX_FOLLOWED_CHOICES);
        assert!(!progress.is_whole());
    }

    #[test]
    fn only_whole_lines_are_passed_on() {
        let mut lines = EventLines::new(1024, usize::MAX);
        let mut push = |chunk: &'static str| {
            let (complete, refused) = lines.push(&Bytes::from_static(chunk.as_bytes()));
            assert!(refused.is_none(), "under the cap");
            complete
        };
        assert_eq!(push("data: ab"), None);
        assert_eq!(push("c\r"), Some(Bytes::from_static(b"data: abc\r")));
        assert_eq!(push("\n\ndata"), Some(Bytes::from_static(b"\n\n")));
        assert_eq!(lines.finish(), Some(Bytes::from_static(b"data")));
    }
}
