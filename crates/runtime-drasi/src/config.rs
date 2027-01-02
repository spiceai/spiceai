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

use std::time::Duration;

use crate::element::ElementMapping;

/// Default per-request timeout when `drasi_request_timeout` is unset.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How many attempts a bounded retry makes before giving up.
///
/// Applies to [`OnDeliveryError::Skip`] and [`OnDeliveryError::Fail`];
/// [`OnDeliveryError::Block`] retries transient failures without a ceiling.
pub const BOUNDED_ATTEMPTS: usize = 8;

/// What the change stream does when a change cannot be delivered.
///
/// A *permanent* failure — a rejected payload, or a change with no Drasi
/// equivalent — never retries under any policy, because an identical retry
/// produces an identical rejection. Only the transient case is affected by the
/// choice below.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnDeliveryError {
    /// Retry transient failures indefinitely. No change is lost; the stream
    /// stalls while Drasi is unreachable and the source's replication log grows
    /// behind the unacknowledged position.
    #[default]
    Block,
    /// Retry up to [`BOUNDED_ATTEMPTS`], then log, count, and let the change
    /// through undelivered.
    Skip,
    /// Retry up to [`BOUNDED_ATTEMPTS`], then fail the change stream.
    Fail,
}

/// Where and how a dataset's changes reach Drasi.
#[derive(Debug, Clone)]
pub enum TransportConfig {
    Http {
        /// The Drasi HTTP source's own listener — not the Drasi Server
        /// management API port.
        endpoint: url::Url,
        request_timeout: Duration,
    },
    Redis {
        url: String,
        /// The stream the Drasi platform source reads.
        stream_key: String,
    },
}

/// Everything the forwarder needs for one dataset.
#[derive(Debug, Clone)]
pub struct DrasiSinkConfig {
    /// Dataset name, used in log lines and error messages.
    pub dataset: String,
    /// The Drasi source id. Must match a source already declared on the Drasi
    /// side; the HTTP route rejects a mismatch and Drasi never auto-creates one.
    pub source_id: String,
    pub mapping: ElementMapping,
    pub transport: TransportConfig,
    pub on_delivery_error: OnDeliveryError,
}

/// Strips the credential-bearing parts of a URL before it reaches a log line or
/// an error message.
///
/// A URL carries a credential in its userinfo (`http://user:password@host`,
/// which reqwest turns into a working `Authorization: Basic` header), in its
/// query (`?token=...`, `?code=...`, `?subscription-key=...`, or a bare
/// `?<key>` with no `=`), or in its fragment. Delivery errors are logged and
/// become the dataset's public `error_message`, so no transport may retain any
/// of them.
///
/// The userinfo and fragment are removed. The query is replaced whole with
/// `***` rather than filtered by key name: a credential can sit under any key,
/// or be the key itself, so a list of secret-looking names cannot be complete.
/// The endpoint is rebuilt from the parsed URL instead of being handed to a
/// string scanner, which cannot locate the query of a `redis://host:port?...`
/// URL (no `/` before the `?`) reliably. The scheme, host, port and path that
/// make a delivery failure diagnosable are kept.
#[must_use]
pub fn redact_url(raw: &str) -> String {
    if let Ok(mut parsed) = url::Url::parse(raw) {
        if parsed.password().is_some() {
            let _ = parsed.set_password(None);
        }
        if !parsed.username().is_empty() {
            let _ = parsed.set_username("");
        }
        parsed.set_fragment(None);
        let had_query = parsed.query().is_some_and(|query| !query.is_empty());
        parsed.set_query(None);
        // Without an authority (`redis:user:pass@host`, a missing `//`) the
        // userinfo was parsed as part of the path and was not removed above.
        if !parsed.has_authority() && parsed.path().contains('@') {
            return "<url>".to_string();
        }
        let mut redacted = parsed.to_string();
        if had_query {
            redacted.push_str("?***");
        }
        return redacted;
    }

    // Unparseable, so neither the authority nor the query can be located
    // reliably. Echo it only when it cannot contain userinfo, a query or a
    // fragment at all, which keeps a plain typo diagnosable without risking a
    // credential.
    if raw.contains(['@', '?', '#']) {
        "<url>".to_string()
    } else {
        raw.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Delivery errors are logged and become the dataset's public
    /// `error_message`, so neither transport may carry a credential into one.
    #[test]
    fn credentials_are_stripped_from_every_scheme() {
        for raw in [
            "redis://admin:hunter2@cache.internal:6379",
            "http://admin:hunter2@drasi.internal:9000",
            "rediss://admin:hunter2@cache.internal:6379",
        ] {
            let redacted = redact_url(raw);
            assert!(!redacted.contains("hunter2"), "password leaked from {raw}");
            assert!(!redacted.contains("admin"), "username leaked from {raw}");
            assert!(redacted.contains("internal"), "host lost from {raw}");
        }
    }

    #[test]
    fn credential_free_url_survives_intact() {
        assert_eq!(
            redact_url("redis://cache.internal:6379"),
            "redis://cache.internal:6379"
        );
    }

    /// An unparseable value that could still hold userinfo is replaced
    /// wholesale rather than truncated.
    #[test]
    fn unparseable_url_with_userinfo_is_replaced_wholesale() {
        assert_eq!(redact_url("not a url@secret"), "<url>");
    }

    /// Query and fragment credentials are as reusable as a password, so they
    /// are removed too, while the host and path that make a delivery failure
    /// diagnosable are kept.
    #[test]
    fn query_and_fragment_credentials_are_stripped() {
        assert_eq!(
            redact_url(
                "http://u:p@drasi.internal:9000/drasi?token=t0k&X-Amz-Signature=s1g\
                 &api%5Fkey=k3y&region=us-east-1#secret=fr4g"
            ),
            "http://drasi.internal:9000/drasi?***"
        );
        assert_eq!(
            redact_url("rediss://cache.internal:6379/0?password=hunter2#opaque-fragment"),
            "rediss://cache.internal:6379/0?***"
        );
    }

    /// A credential can sit under any query key, or be a key with no value, so
    /// the query is replaced whole rather than filtered by key name.
    #[test]
    fn query_credentials_under_any_key_are_stripped() {
        let raw = "http://drasi.internal:9000/drasi?code=c0de&subscription-key=subk3y\
                   &bare-s3cret;token=semi&jwt=jwt-v4lue";
        let redacted = redact_url(raw);
        assert_eq!(redacted, "http://drasi.internal:9000/drasi?***");
        for secret in ["c0de", "subk3y", "bare-s3cret", "semi", "jwt-v4lue"] {
            assert!(!redacted.contains(secret), "{secret} leaked from {raw}");
        }
        assert_eq!(
            redact_url("http://drasi.internal:9000/drasi?bare-s3cret"),
            "http://drasi.internal:9000/drasi?***"
        );
        // An empty query carries nothing, so nothing is marked.
        assert_eq!(
            redact_url("http://drasi.internal:9000/drasi?"),
            "http://drasi.internal:9000/drasi"
        );
    }

    /// A `redis://` URL has no `/` before its query, and an `@` inside the
    /// query must neither hide the host nor expose a later value.
    #[test]
    fn redis_query_with_at_sign_keeps_the_host_and_drops_the_query() {
        assert_eq!(
            redact_url("redis://127.0.0.1:6379?a@b&password=hunter2"),
            "redis://127.0.0.1:6379?***"
        );
        assert_eq!(
            redact_url("redis://admin:pw@127.0.0.1:6379?a@b&password=hunter2"),
            "redis://127.0.0.1:6379?***"
        );
    }

    /// An unparseable value that could still hold a query or fragment is
    /// replaced wholesale rather than truncated. A URL without an authority
    /// keeps its scheme and path but not its query or fragment, and is
    /// replaced wholesale when its path could hold userinfo.
    #[test]
    fn unrecognized_url_with_query_or_fragment_is_redacted() {
        assert_eq!(redact_url("http://drasi:port/?token=secret"), "<url>");
        assert_eq!(redact_url("http://drasi:port/#secret"), "<url>");
        assert_eq!(
            redact_url("htp:/drasi:9000?token=secret"),
            "htp:/drasi:9000?***"
        );
        assert_eq!(redact_url("htp:/drasi:9000#secret"), "htp:/drasi:9000");
        assert_eq!(redact_url("redis:admin:hunter2@cache:6379"), "<url>");
    }

    /// A plain typo carries no credential, so it stays diagnosable.
    #[test]
    fn unparseable_url_without_userinfo_is_echoed() {
        assert_eq!(redact_url("htp:/drasi:9000"), "htp:/drasi:9000");
    }
}
