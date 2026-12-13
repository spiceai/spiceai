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

//! The instance that served a response, named on HTTP and Arrow Flight responses
//! to callers that authentication admitted (never on the open probe routes
//! `/health` and `/v1/ready`), so a caller behind a load balancer can tell which
//! replica answered.

use std::sync::LazyLock;

use axum::http::{HeaderMap, HeaderName, HeaderValue};

/// Response header naming the instance that served the request: its
/// [`util::instance_id::instance_id`] (the pod name on Kubernetes).
pub const SPICE_INSTANCE_ID_HEADER: &str = "spice-instance-id";

/// Built once: the identity does not change while the process runs.
static INSTANCE_ID_HEADER_VALUE: LazyLock<Option<HeaderValue>> =
    LazyLock::new(|| instance_id_header_value(util::instance_id::instance_id()));

/// The header value for `instance_id`, or `None`, after one warning, when it
/// cannot be sent as a header value.
fn instance_id_header_value(instance_id: &str) -> Option<HeaderValue> {
    if is_sendable(instance_id)
        && let Ok(value) = HeaderValue::from_str(instance_id)
    {
        Some(value)
    } else {
        tracing::warn!("{}", invalid_instance_id_message(instance_id));
        None
    }
}

/// Whether `value` is a field value both HTTP/2 and gRPC ASCII metadata accept,
/// which `HeaderValue::from_str` alone does not check: not empty, printable
/// ASCII (gRPC's `1*( %x20-%x7E )`, so no tab), and no space at either end
/// (RFC 9113 §8.2.1 makes a response with one malformed).
fn is_sendable(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with(' ')
        && !value.ends_with(' ')
        && value.bytes().all(|b| (0x20..=0x7E).contains(&b))
}

/// The docs that describe `SPICE_INSTANCE_ID`, as the runtime's other
/// instance-identity messages link them.
const INSTANCE_ID_DOCS: &str = "https://spiceai.org/docs/features/distributed-query";

fn invalid_instance_id_message(instance_id: &str) -> String {
    format!(
        "Failed to name this instance in the `Spice-Instance-Id` response header, so responses do not say which instance served them. Cause: the instance ID '{}' is not a valid HTTP header value. Set `{}` to printable ASCII characters with no space at either end (for example the pod name). See: {INSTANCE_ID_DOCS}",
        instance_id.escape_debug(),
        util::instance_id::SPICE_INSTANCE_ID
    )
}

/// Names this instance on a response, under [`SPICE_INSTANCE_ID_HEADER`].
///
/// Each protocol's server calls it on responses to callers that authentication
/// and the request-origin check did not refuse, failures included.
pub fn attach_instance_id(headers: &mut HeaderMap) {
    if let Some(value) = INSTANCE_ID_HEADER_VALUE.as_ref() {
        headers.insert(
            HeaderName::from_static(SPICE_INSTANCE_ID_HEADER),
            value.clone(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_instance_id_is_sent_as_it_is() {
        let value = instance_id_header_value("spiceai-7d9c5b6f4-x2kqp").expect("a valid value");
        assert_eq!(value.to_str().expect("ascii"), "spiceai-7d9c5b6f4-x2kqp");
    }

    #[test]
    fn an_instance_id_that_is_not_a_header_value_is_not_sent() {
        // CR/LF and non-ASCII are not field values at all; a space or tab at
        // either end makes an HTTP/2 response malformed (RFC 9113 §8.2.1); gRPC
        // ASCII metadata is `1*( %x20-%x7E )`, so no tab and not empty.
        for instance_id in [
            "pod\n1", "pöd-1", " pod-1", "pod-1 ", "\tpod-1", "pod\t1", "",
        ] {
            assert!(
                instance_id_header_value(instance_id).is_none(),
                "{instance_id:?} must not be sent"
            );
        }
    }

    #[test]
    fn an_instance_id_with_an_inner_space_is_sent() {
        let value = instance_id_header_value("spice 0").expect("a valid value");
        assert_eq!(value.to_str().expect("ascii"), "spice 0");
    }

    #[test]
    fn the_warning_names_the_value_and_the_fix() {
        assert_eq!(
            invalid_instance_id_message("pod\n1"),
            "Failed to name this instance in the `Spice-Instance-Id` response header, so responses do not say which instance served them. Cause: the instance ID 'pod\\n1' is not a valid HTTP header value. Set `SPICE_INSTANCE_ID` to printable ASCII characters with no space at either end (for example the pod name). See: https://spiceai.org/docs/features/distributed-query"
        );
    }

    #[test]
    fn attach_names_this_instance() {
        // The instance ID comes from the test's environment, so an ID that
        // cannot be sent leaves the header out.
        let instance_id = util::instance_id::instance_id();
        let mut headers = HeaderMap::new();
        attach_instance_id(&mut headers);
        assert_eq!(
            headers
                .get(SPICE_INSTANCE_ID_HEADER)
                .map(|value| value.to_str().expect("ascii")),
            is_sendable(instance_id).then_some(instance_id)
        );
    }
}
