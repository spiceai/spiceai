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

//! Delivery to a Drasi HTTP source.

use std::time::Duration;

use async_trait::async_trait;
use reqwest::StatusCode;
use snafu::prelude::*;

use crate::config::redact_url;
use crate::element::ChangeOp;
use crate::error::{BuildClientSnafu, Result, Retryable};
use crate::model::{BatchEventRequest, EventResponse, HttpSourceChange};
use crate::transport::{DeliveryTarget, DrasiTransport, PreparedChange};

/// Largest response body, after content decoding, read from a Drasi source.
///
/// Drasi answers a batch with a small JSON object: a success flag, a count
/// message and at most one failure message. 1 MiB leaves room for a failure
/// message that quotes a large property value while still bounding what a
/// misbehaving or hostile endpoint can make the runtime buffer, including a
/// compressed body that would expand without limit.
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
pub struct HttpTransport {
    client: reqwest::Client,
    /// Fully-resolved `…/sources/{source_id}/events/batch`.
    batch_url: String,
    target: DeliveryTarget,
}

impl HttpTransport {
    /// # Errors
    ///
    /// Returns an error if the HTTP client cannot be constructed.
    pub fn try_new(
        dataset: &str,
        source_id: &str,
        endpoint: &url::Url,
        request_timeout: Duration,
    ) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(request_timeout)
            .build()
            .context(BuildClientSnafu { dataset })?;

        // Built by hand rather than with `Url::join`, which would drop a path
        // prefix on the configured endpoint (`http://host/drasi` + `sources/…`
        // resolves to `http://host/sources/…`).
        let base = endpoint.as_str().trim_end_matches('/');
        let batch_url = format!("{base}/sources/{source_id}/events/batch");

        Ok(Self {
            client,
            batch_url,
            target: DeliveryTarget {
                dataset: dataset.to_string(),
                source_id: source_id.to_string(),
                // reqwest turns `user:pass@` in the authority into a working
                // `Authorization: Basic` header, so this URL can hold a secret.
                endpoint: redact_url(endpoint.as_str()),
            },
        })
    }
}

/// Whether a status code could succeed on an identical retry.
///
/// 4xx means the request itself was rejected — a malformed payload, or a source
/// id that does not match the one the target was configured with. 5xx, 408 and
/// 429 are server-side or load conditions that can clear.
fn classify(status: StatusCode) -> Retryable {
    if status.is_server_error()
        || status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
    {
        Retryable::Transient
    } else {
        Retryable::Permanent
    }
}

#[derive(Debug)]
enum BodyError {
    /// The decoded body exceeds the limit.
    TooLarge,
    Read(reqwest::Error),
}

/// Reads a response body, failing once its decoded size exceeds `limit` bytes.
///
/// `reqwest` decodes gzip, Brotli, zstd and deflate bodies transparently, so the
/// wire size says nothing about the decoded size: the limit is enforced on each
/// decoded chunk as it arrives, before it is buffered. A declared
/// `Content-Length` over the limit is rejected before any of the body is read.
async fn read_bounded_body(
    mut response: reqwest::Response,
    limit: usize,
) -> std::result::Result<Vec<u8>, BodyError> {
    // `content_length` is the decoded length when reqwest decompresses, and
    // `None` when it cannot know it, so it is only an early reject.
    if let Some(declared) = response.content_length()
        && declared > u64::try_from(limit).unwrap_or(u64::MAX)
    {
        return Err(BodyError::TooLarge);
    }

    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(BodyError::Read)? {
        if chunk.len() > limit.saturating_sub(body.len()) {
            return Err(BodyError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[async_trait]
impl DrasiTransport for HttpTransport {
    async fn deliver(&self, changes: &[PreparedChange]) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }

        let events = changes
            .iter()
            .map(|change| match change.op {
                ChangeOp::Insert => HttpSourceChange::Insert {
                    element: (&change.node).into(),
                    timestamp: change.timestamp_ns,
                },
                ChangeOp::Update => HttpSourceChange::Update {
                    element: (&change.node).into(),
                    timestamp: change.timestamp_ns,
                },
                ChangeOp::Delete => HttpSourceChange::Delete {
                    id: &change.node.id,
                    labels: Some(change.node.labels.as_ref()),
                    timestamp: change.timestamp_ns,
                },
            })
            .collect();

        let response = self
            .client
            .post(&self.batch_url)
            .json(&BatchEventRequest { events })
            .send()
            .await
            .map_err(|e| {
                // The target already contains the redacted endpoint.
                self.target
                    .error(format!("{}.", e.without_url()), Retryable::Transient)
            })?;

        let status = response.status();
        if !status.is_success() {
            return Err(self
                .target
                .error(format!("Drasi returned HTTP {status}."), classify(status)));
        }

        // A 200 does not mean every event landed: when only some fail, Drasi
        // still answers 200 with `"success": true` and reports the count in
        // `message`, setting `error` to the last failure. There is no per-event
        // result, so a partial failure cannot be narrowed to the events that
        // failed — the whole batch is redelivered instead. That is safe because
        // both formats are idempotent per element id.
        let body = read_bounded_body(response, MAX_RESPONSE_BYTES)
            .await
            .map_err(|e| match e {
                BodyError::TooLarge => self.target.error(
                    format!(
                        "Drasi returned a response larger than {} KiB, which is not a Drasi source response. \
                        Confirm the endpoint points at the Drasi source's HTTP port.",
                        MAX_RESPONSE_BYTES / 1024
                    ),
                    // An incomplete acknowledgement cannot confirm delivery.
                    // Keep the batch available for retry.
                    Retryable::Transient,
                ),
                BodyError::Read(e) => self.target.error(
                    format!(
                        "Drasi returned a response that could not be read: {}.",
                        e.without_url()
                    ),
                    Retryable::Transient,
                ),
            })?;
        let body: EventResponse = serde_json::from_slice(&body).map_err(|e| {
            self.target.error(
                format!(
                    "Drasi returned an unexpected response at JSON line {}, column {}.",
                    e.line(),
                    e.column()
                ),
                Retryable::Transient,
            )
        })?;

        // Nothing from `body` is quoted into the error below, and that is
        // deliberate. Drasi's per-event rejection text names the offending
        // element and its property *values* — which are the replicated row. This
        // error becomes a log line, and the change stream turns it into the
        // dataset's `error_message` in `GET /v1/datasets?status=true`, so
        // quoting it would republish row data to a surface weaker than the
        // permission to read the table. Only fixed vocabulary and counts are
        // reported; the per-event detail stays in the Drasi server's own log,
        // where the data already is. Same reasoning as `describe_bulk_failure`
        // in the Elasticsearch index writer.
        if body.error.is_some() {
            return Err(self.target.error(
                format!(
                    "Drasi accepted the batch of {} change(s) but reported that some of them failed. \
                    Check the Drasi source's log for the rejected events.",
                    changes.len()
                ),
                Retryable::Transient,
            ));
        }

        if !body.success {
            return Err(self.target.error(
                format!(
                    "Drasi rejected the batch of {} change(s). \
                    Check the Drasi source's log for the rejected events.",
                    changes.len()
                ),
                Retryable::Permanent,
            ));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_errors_and_load_signals_are_retryable() {
        assert_eq!(
            classify(StatusCode::SERVICE_UNAVAILABLE),
            Retryable::Transient,
            "503 is what Drasi answers when its durability buffer is full"
        );
        assert_eq!(
            classify(StatusCode::INTERNAL_SERVER_ERROR),
            Retryable::Transient
        );
        assert_eq!(classify(StatusCode::REQUEST_TIMEOUT), Retryable::Transient);
        assert_eq!(
            classify(StatusCode::TOO_MANY_REQUESTS),
            Retryable::Transient
        );
    }

    /// A 400 is a source-id mismatch or a malformed payload; retrying it just
    /// stalls replication.
    #[test]
    fn client_errors_are_permanent() {
        assert_eq!(classify(StatusCode::BAD_REQUEST), Retryable::Permanent);
        assert_eq!(classify(StatusCode::NOT_FOUND), Retryable::Permanent);
        assert_eq!(classify(StatusCode::UNAUTHORIZED), Retryable::Permanent);
    }

    #[test]
    fn batch_url_preserves_a_path_prefix_on_the_endpoint() {
        let transport = HttpTransport::try_new(
            "orders",
            "spice-cdc",
            &url::Url::parse("http://drasi:9000/ingress/").expect("valid url"),
            Duration::from_secs(5),
        )
        .expect("builds");

        assert_eq!(
            transport.batch_url,
            "http://drasi:9000/ingress/sources/spice-cdc/events/batch"
        );
    }

    /// `DeliveryTarget.endpoint` is rendered into every delivery error, which is
    /// logged and becomes the dataset's public `error_message` — and reqwest
    /// turns HTTP userinfo into a working `Authorization: Basic` header, so this
    /// is a configuration an operator would really write.
    #[test]
    fn endpoint_credentials_never_reach_a_delivery_error() {
        let transport = HttpTransport::try_new(
            "orders",
            "spice-cdc",
            &url::Url::parse("http://spice:S3cret@drasi:9000").expect("valid url"),
            Duration::from_secs(5),
        )
        .expect("builds");

        let rendered = transport
            .target
            .error("boom".to_string(), Retryable::Transient)
            .to_string();

        assert!(!rendered.contains("S3cret"), "password leaked: {rendered}");
        assert!(!rendered.contains("spice:"), "username leaked: {rendered}");
        assert!(rendered.contains("drasi:9000"), "host lost: {rendered}");
    }

    /// A failed request reports the endpoint without its query and fragment
    /// credentials, both in the endpoint the error names and in the transport
    /// error it quotes, which otherwise repeats the full request URL.
    #[tokio::test]
    async fn query_credentials_never_reach_a_transport_error() {
        // Bound, then dropped, so nothing listens on the port and the request
        // is refused.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("binds a local port")
            .local_addr()
            .expect("has a local address")
            .port();
        let endpoint = url::Url::parse(&format!(
            "http://127.0.0.1:{port}/drasi?token=t0k3n&X-Amz-Signature=s1gn&code=c0de&region=us-east-1#secret=fr4g"
        ))
        .expect("valid url");

        let rendered = deliver_to(&endpoint)
            .await
            .expect_err("nothing listens on the endpoint")
            .to_string();

        for secret in ["t0k3n", "s1gn", "c0de", "fr4g"] {
            assert!(!rendered.contains(secret), "{secret} leaked: {rendered}");
        }
        assert!(
            rendered.contains(&format!("at http://127.0.0.1:{port}/drasi?***:")),
            "endpoint lost: {rendered}"
        );
        assert!(
            rendered.contains("error sending request"),
            "cause lost: {rendered}"
        );
    }

    #[test]
    fn batch_url_is_built_from_the_source_id() {
        let transport = HttpTransport::try_new(
            "orders",
            "spice-cdc",
            &url::Url::parse("http://drasi:9000").expect("valid url"),
            Duration::from_secs(5),
        )
        .expect("builds");

        assert_eq!(
            transport.batch_url,
            "http://drasi:9000/sources/spice-cdc/events/batch"
        );
    }

    /// Serves exactly one HTTP response, written verbatim, and returns the
    /// endpoint it listens on.
    async fn serve_once(response: Vec<u8>) -> url::Url {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binds a local port");
        let addr = listener.local_addr().expect("has a local address");
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accepts");
            // Read the request headers and body; the request is small, and the
            // response is written once the body has arrived.
            let mut request = Vec::new();
            let mut buf = [0u8; 8192];
            loop {
                let n = socket.read(&mut buf).await.expect("reads request");
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
                if request_complete(&request) {
                    break;
                }
            }
            // The client may close as soon as it rejects the body.
            let _ = socket.write_all(&response).await;
            let _ = socket.shutdown().await;
        });
        url::Url::parse(&format!("http://{addr}")).expect("valid url")
    }

    fn request_complete(request: &[u8]) -> bool {
        let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
            return false;
        };
        let headers = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
        let length = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(0);
        request.len() >= end + 4 + length
    }

    fn one_change() -> Vec<PreparedChange> {
        vec![PreparedChange {
            op: ChangeOp::Delete,
            node: crate::model::NodeElement {
                id: "orders:1".to_string(),
                labels: vec!["orders".to_string()].into(),
                properties: serde_json::Map::new(),
            },
            timestamp_ns: None,
        }]
    }

    fn chunked_response(chunks: &[&[u8]]) -> Vec<u8> {
        let mut out = b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n".to_vec();
        for chunk in chunks {
            out.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
            out.extend_from_slice(chunk);
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b"0\r\n\r\n");
        out
    }

    async fn deliver_to(endpoint: &url::Url) -> Result<()> {
        HttpTransport::try_new("orders", "spice-cdc", endpoint, Duration::from_secs(5))
            .expect("builds")
            .deliver(&one_change())
            .await
    }

    #[tokio::test]
    async fn normal_success_response_is_accepted() {
        let endpoint = serve_once(chunked_response(&[
            br#"{"success":true,"message":"Processed 1 events"}"#,
        ]))
        .await;
        deliver_to(&endpoint)
            .await
            .expect("a normal Drasi response is accepted");
    }

    /// A chunked body carries no length, so the limit has to hold while
    /// streaming: the body is a valid JSON object that would parse fine if read
    /// in full.
    #[tokio::test]
    async fn oversized_chunked_response_leaves_the_batch_retryable() {
        let padding = vec![b'a'; MAX_RESPONSE_BYTES];
        let endpoint = serve_once(chunked_response(&[
            br#"{"success":true,"message":""#,
            &padding,
            br#""}"#,
        ]))
        .await;
        let err = deliver_to(&endpoint)
            .await
            .expect_err("an oversized body is rejected");
        assert_eq!(err.retryable(), Retryable::Transient, "{err}");
        assert!(err.to_string().contains("larger than 1024 KiB"), "{err}");
    }

    #[tokio::test]
    async fn oversized_declared_length_is_rejected_before_reading() {
        // Declares more than the limit but sends nothing: the rejection must
        // come from the header, not from reading the body.
        let endpoint = serve_once(
            format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                MAX_RESPONSE_BYTES + 1
            )
            .into_bytes(),
        )
        .await;
        let err = deliver_to(&endpoint)
            .await
            .expect_err("an oversized declared length is rejected");
        assert_eq!(err.retryable(), Retryable::Transient, "{err}");
    }

    #[tokio::test]
    async fn body_at_the_limit_is_read() {
        let prefix = br#"{"success":true,"message":""#;
        let suffix = br#""}"#;
        let padding = vec![b'a'; MAX_RESPONSE_BYTES - prefix.len() - suffix.len()];
        let endpoint = serve_once(chunked_response(&[prefix, &padding, suffix])).await;
        deliver_to(&endpoint)
            .await
            .expect("a body of exactly the limit is accepted");
    }

    #[tokio::test]
    async fn empty_batch_is_not_sent() {
        let transport = HttpTransport::try_new(
            "orders",
            "spice-cdc",
            // Port 1 is not listening; reaching the network would error.
            &url::Url::parse("http://127.0.0.1:1").expect("valid url"),
            Duration::from_millis(50),
        )
        .expect("builds");

        transport
            .deliver(&[])
            .await
            .expect("an empty batch short-circuits without a request");
    }
}
