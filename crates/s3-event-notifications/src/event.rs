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

//! Parse S3 Event Notifications as delivered to SQS.
//!
//! Supports the three bodies operators actually see on a queue:
//! direct S3 → SQS (`Records`), S3 → SNS → SQS (SNS envelope with a nested
//! `Message`), and `EventBridge` S3 events (`detail.bucket` / `detail.object`).
//! An S3 `s3:TestEvent` used when a notification is first attached has no
//! object and yields an empty list so the consumer can drop it.

use percent_encoding::percent_decode_str;
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectEventKind {
    Created,
    Removed,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ObjectEvent {
    pub event_name: String,
    pub kind: ObjectEventKind,
    pub bucket: String,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    InvalidJson { detail: String },
    Unrecognized { detail: String },
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidJson { detail } => {
                write!(f, "SQS message body is not JSON: {detail}")
            }
            Self::Unrecognized { detail } => {
                write!(
                    f,
                    "SQS message body is not an S3 event notification: {detail}"
                )
            }
        }
    }
}

impl std::error::Error for ParseError {}

/// Parse one SQS message body into zero or more object events.
///
/// # Errors
///
/// Returns [`ParseError::InvalidJson`] when the body is not JSON, and
/// [`ParseError::Unrecognized`] when it is JSON but not an S3 / SNS /
/// `EventBridge` notification (so a poison payload is visible rather than
/// silently treated as a test event).
pub fn parse_notification_body(body: &str) -> Result<Vec<S3ObjectEvent>, ParseError> {
    let value: Value = serde_json::from_str(body).map_err(|e| ParseError::InvalidJson {
        detail: e.to_string(),
    })?;
    parse_notification_value(&value)
}

fn parse_notification_value(value: &Value) -> Result<Vec<S3ObjectEvent>, ParseError> {
    if is_s3_test_event(value) {
        return Ok(Vec::new());
    }

    if let Some(message) = value.get("Message").and_then(Value::as_str) {
        let inner: Value = serde_json::from_str(message).map_err(|e| ParseError::InvalidJson {
            detail: format!("SNS Message is not JSON: {e}"),
        })?;
        return parse_notification_value(&inner);
    }

    if let Some(records) = value.get("Records").and_then(Value::as_array) {
        return records.iter().map(parse_s3_record).collect();
    }

    if value.get("detail").is_some() {
        return Ok(vec![parse_eventbridge_detail(value)?]);
    }

    Err(ParseError::Unrecognized {
        detail: "expected an S3 `Records` array, an SNS `Message`, or an EventBridge `detail`"
            .to_string(),
    })
}

fn is_s3_test_event(value: &Value) -> bool {
    value.get("Event").and_then(Value::as_str) == Some("s3:TestEvent")
        || value.get("eventName").and_then(Value::as_str) == Some("s3:TestEvent")
}

fn parse_s3_record(record: &Value) -> Result<S3ObjectEvent, ParseError> {
    // Direct S3→SQS and SNS-unwrapped S3 records set `eventSource` to
    // `aws:s3`. A Records body from another service that happens to carry
    // `s3.bucket` / `s3.object` is not an S3 object event.
    match record
        .get("eventSource")
        .and_then(Value::as_str)
        .map(str::trim)
    {
        Some("aws:s3") => {}
        other => {
            return Err(ParseError::Unrecognized {
                detail: s3_record_source_error_detail(other),
            });
        }
    }
    let event_name = record
        .get("eventName")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    let bucket = record
        .pointer("/s3/bucket/name")
        .and_then(Value::as_str)
        .ok_or_else(|| ParseError::Unrecognized {
            detail: "S3 record is missing `s3.bucket.name`".to_string(),
        })
        .and_then(|name| checked_bucket(name, "s3.bucket.name"))?;
    let encoded_key = record
        .pointer("/s3/object/key")
        .and_then(Value::as_str)
        .ok_or_else(|| ParseError::Unrecognized {
            detail: "S3 record is missing `s3.object.key`".to_string(),
        })?;

    Ok(S3ObjectEvent {
        kind: event_kind(&event_name),
        event_name,
        bucket,
        key: checked_key(decode_s3_key(encoded_key), "s3.object.key")?,
    })
}

fn parse_eventbridge_detail(value: &Value) -> Result<S3ObjectEvent, ParseError> {
    // S3 EventBridge notifications set `source` to `aws.s3`. Any other
    // EventBridge envelope that happens to carry `detail.bucket` /
    // `detail.object` is not an S3 object event.
    match value.get("source").and_then(Value::as_str).map(str::trim) {
        Some("aws.s3") => {}
        other => {
            return Err(ParseError::Unrecognized {
                detail: eventbridge_source_error_detail(other),
            });
        }
    }
    let event_name = value
        .get("detail-type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|detail_type| !detail_type.is_empty())
        .ok_or_else(|| ParseError::Unrecognized {
            detail: "EventBridge event is missing `detail-type`".to_string(),
        })?
        .to_string();
    let bucket = value
        .pointer("/detail/bucket/name")
        .and_then(Value::as_str)
        .ok_or_else(|| ParseError::Unrecognized {
            detail: "EventBridge detail is missing `detail.bucket.name`".to_string(),
        })
        .and_then(|name| checked_bucket(name, "detail.bucket.name"))?;
    // EventBridge delivers `detail.object.key` unencoded. Do not run it through
    // `decode_s3_key` (`+` → space, `%xx` decode) or the object path is wrong.
    let key = value
        .pointer("/detail/object/key")
        .and_then(Value::as_str)
        .ok_or_else(|| ParseError::Unrecognized {
            detail: "EventBridge detail is missing `detail.object.key`".to_string(),
        })
        .and_then(|key| checked_key(key.to_string(), "detail.object.key"))?;

    Ok(S3ObjectEvent {
        kind: event_kind(&event_name),
        event_name,
        bucket,
        key,
    })
}

/// Longest S3 bucket name. Buckets named today are at most 63 characters, but
/// general purpose buckets created in `us-east-1` before 1 March 2018 could
/// have names up to 255 characters, and those still send notifications. See:
/// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html>
const MAX_BUCKET_NAME_BYTES: usize = 255;

/// Longest S3 object key, in UTF-8 bytes. See:
/// <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html>
const MAX_OBJECT_KEY_BYTES: usize = 1024;

/// Most characters of an unexpected `source` / `eventSource` value quoted in a
/// parse error, so a forged message cannot make the error (and the log line
/// that carries it) arbitrarily large.
const MAX_QUOTED_SOURCE_CHARS: usize = 64;

/// A bucket name S3 could have sent. A longer one is not from S3, and is
/// rejected without quoting it.
fn checked_bucket(name: &str, field: &str) -> Result<String, ParseError> {
    if name.len() > MAX_BUCKET_NAME_BYTES {
        return Err(ParseError::Unrecognized {
            detail: format!(
                "`{field}` is {} bytes, longer than the {MAX_BUCKET_NAME_BYTES}-byte S3 bucket name limit",
                name.len()
            ),
        });
    }
    Ok(name.to_string())
}

/// An object key S3 could have sent. A longer one is not from S3, and is
/// rejected without quoting it.
fn checked_key(key: String, field: &str) -> Result<String, ParseError> {
    if key.len() > MAX_OBJECT_KEY_BYTES {
        return Err(ParseError::Unrecognized {
            detail: format!(
                "`{field}` is {} bytes, longer than the {MAX_OBJECT_KEY_BYTES}-byte S3 object key limit",
                key.len()
            ),
        });
    }
    Ok(key)
}

/// `value` cut to [`MAX_QUOTED_SOURCE_CHARS`] characters, with `…` when cut.
fn quoted_source(value: &str) -> String {
    match value.char_indices().nth(MAX_QUOTED_SOURCE_CHARS) {
        Some((end, _)) => format!("{}…", &value[..end]),
        None => value.to_string(),
    }
}

fn eventbridge_source_error_detail(source: Option<&str>) -> String {
    match source.filter(|got| !got.is_empty()) {
        Some(got) => format!(
            "EventBridge event `source` must be `aws.s3`, not '{}'",
            quoted_source(got)
        ),
        None => "EventBridge event `source` must be `aws.s3`".to_string(),
    }
}

fn s3_record_source_error_detail(source: Option<&str>) -> String {
    match source.filter(|got| !got.is_empty()) {
        Some(got) => format!(
            "S3 record `eventSource` must be `aws:s3`, not '{}'",
            quoted_source(got)
        ),
        None => "S3 record `eventSource` must be `aws:s3`".to_string(),
    }
}

#[must_use]
pub fn event_kind(event_name: &str) -> ObjectEventKind {
    let name = event_name.to_ascii_lowercase();
    if name.contains("objectcreated") || name.contains("object created") {
        ObjectEventKind::Created
    } else if name.contains("objectremoved")
        || name.contains("object deleted")
        || name.contains("objectdeleted")
    {
        ObjectEventKind::Removed
    } else {
        ObjectEventKind::Other
    }
}

/// S3 encodes object keys in notifications (`%20` / `+` for space).
#[must_use]
pub fn decode_s3_key(encoded: &str) -> String {
    let plus_as_space = encoded.replace('+', " ");
    percent_decode_str(&plus_as_space)
        .decode_utf8_lossy()
        .into_owned()
}

/// `s3://bucket/prefix` for a bucket and a key prefix as [`matches_prefix`]
/// takes them (trailing `/`, or empty for the bucket root), for log lines.
#[must_use]
pub fn prefix_display(bucket: &str, key_prefix: &str) -> String {
    if key_prefix.is_empty() {
        format!("s3://{bucket}")
    } else {
        format!("s3://{bucket}/{}", key_prefix.trim_end_matches('/'))
    }
}

/// Whether `event` names an object in `bucket` under `key_prefix`. An empty
/// prefix matches every key in the bucket.
#[must_use]
pub fn matches_prefix(event: &S3ObjectEvent, bucket: &str, key_prefix: &str) -> bool {
    if event.bucket != bucket {
        return false;
    }
    if key_prefix.is_empty() {
        return true;
    }
    event.key.starts_with(key_prefix)
}

#[cfg(test)]
mod tests {
    use super::*;

    const S3_PUT_BODY: &str = r#"{
        "Records": [{
            "eventSource": "aws:s3",
            "eventName": "ObjectCreated:Put",
            "s3": {
                "bucket": {"name": "my-bucket"},
                "object": {"key": "events/year%3D2026/data+file.parquet"}
            }
        }]
    }"#;

    const SNS_WRAPPED: &str = r#"{
        "Type": "Notification",
        "Message": "{\"Records\":[{\"eventSource\":\"aws:s3\",\"eventName\":\"ObjectCreated:CompleteMultipartUpload\",\"s3\":{\"bucket\":{\"name\":\"my-bucket\"},\"object\":{\"key\":\"events/part.parquet\"}}}]}"
    }"#;

    const EVENTBRIDGE_CREATED: &str = r#"{
        "source": "aws.s3",
        "detail-type": "Object Created",
        "detail": {
            "bucket": {"name": "my-bucket"},
            "object": {"key": "events/eb.parquet"}
        }
    }"#;

    const EVENTBRIDGE_DELETED: &str = r#"{
        "source": "aws.s3",
        "detail-type": "Object Deleted",
        "detail": {
            "bucket": {"name": "my-bucket"},
            "object": {"key": "events/gone.parquet"}
        }
    }"#;

    const TEST_EVENT: &str = r#"{
        "Service": "Amazon S3",
        "Event": "s3:TestEvent",
        "Bucket": "my-bucket"
    }"#;

    #[test]
    fn parse_direct_s3_put_decodes_key() {
        let events = parse_notification_body(S3_PUT_BODY).expect("valid S3 notification");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, ObjectEventKind::Created);
        assert_eq!(events[0].bucket, "my-bucket");
        assert_eq!(events[0].key, "events/year=2026/data file.parquet");
    }

    #[test]
    fn parse_sns_wrapped_notification() {
        let events = parse_notification_body(SNS_WRAPPED).expect("valid SNS notification");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, ObjectEventKind::Created);
        assert_eq!(events[0].key, "events/part.parquet");
    }

    #[test]
    fn parse_eventbridge_created_and_deleted() {
        let created =
            parse_notification_body(EVENTBRIDGE_CREATED).expect("valid EventBridge create");
        assert_eq!(created[0].kind, ObjectEventKind::Created);
        assert_eq!(created[0].key, "events/eb.parquet");

        let deleted =
            parse_notification_body(EVENTBRIDGE_DELETED).expect("valid EventBridge delete");
        assert_eq!(deleted[0].kind, ObjectEventKind::Removed);
        assert_eq!(deleted[0].key, "events/gone.parquet");
    }

    #[test]
    fn parse_s3_test_event_is_empty() {
        let events = parse_notification_body(TEST_EVENT).expect("test event is valid");
        assert_eq!(events, [] as [S3ObjectEvent; 0]);
    }

    #[test]
    fn parse_rejects_unrecognized_json() {
        let err = parse_notification_body(r#"{"hello":"world"}"#)
            .expect_err("unrecognized JSON must fail closed");
        assert!(matches!(err, ParseError::Unrecognized { .. }));
    }

    #[test]
    fn parse_rejects_invalid_json() {
        let err = parse_notification_body("not-json").expect_err("invalid JSON must fail");
        assert!(matches!(err, ParseError::InvalidJson { .. }));
    }

    #[test]
    fn prefix_filter_matches_nested_keys_only() {
        let event = S3ObjectEvent {
            event_name: "ObjectCreated:Put".into(),
            kind: ObjectEventKind::Created,
            bucket: "my-bucket".into(),
            key: "events/2026/a.parquet".into(),
        };
        assert!(matches_prefix(&event, "my-bucket", "events/"));
        assert!(!matches_prefix(&event, "other-bucket", "events/"));
        assert!(!matches_prefix(&event, "my-bucket", "other/"));
        assert!(matches_prefix(&event, "my-bucket", ""));
        assert!(
            !matches_prefix(
                &S3ObjectEvent {
                    event_name: "ObjectCreated:Put".into(),
                    kind: ObjectEventKind::Created,
                    bucket: "my-bucket".into(),
                    key: "events".into(),
                },
                "my-bucket",
                "events/"
            ),
            "object key `events` is not under prefix `events/`"
        );
    }

    #[test]
    fn parse_records_rejects_non_s3_event_source() {
        let err = parse_notification_body(
            r#"{
                "Records": [{
                    "eventSource": "aws:sns",
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": "my-bucket"},
                        "object": {"key": "events/a.parquet"}
                    }
                }]
            }"#,
        )
        .expect_err("non-S3 Records eventSource must fail closed");
        assert!(matches!(err, ParseError::Unrecognized { .. }));
        assert_eq!(
            s3_record_source_error_detail(Some("aws:sns")),
            "S3 record `eventSource` must be `aws:s3`, not 'aws:sns'"
        );
        assert!(
            err.to_string().contains("`eventSource`") && err.to_string().contains("`aws:s3`"),
            "error must name the required Records eventSource, got: {err}"
        );
        assert!(
            !err.to_string().contains("events/a.parquet"),
            "error must not treat a non-S3 Records body as an object event, got: {err}"
        );
    }

    #[test]
    fn parse_records_rejects_missing_event_source() {
        let err = parse_notification_body(
            r#"{
                "Records": [{
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": "my-bucket"},
                        "object": {"key": "events/a.parquet"}
                    }
                }]
            }"#,
        )
        .expect_err("missing Records eventSource must fail closed");
        assert!(matches!(err, ParseError::Unrecognized { .. }));
        assert_eq!(
            s3_record_source_error_detail(None),
            "S3 record `eventSource` must be `aws:s3`"
        );
        assert!(
            err.to_string().contains("`eventSource`") && err.to_string().contains("`aws:s3`"),
            "error must name the required Records eventSource, got: {err}"
        );
    }

    #[test]
    fn parse_eventbridge_rejects_non_s3_source() {
        let err = parse_notification_body(
            r#"{
                "source": "not.aws.s3",
                "detail-type": "Object Created",
                "detail": {
                    "bucket": {"name": "my-bucket"},
                    "object": {"key": "events/a.parquet"}
                }
            }"#,
        )
        .expect_err("non-S3 EventBridge source must fail closed");
        assert!(matches!(err, ParseError::Unrecognized { .. }));
        assert_eq!(
            eventbridge_source_error_detail(Some("not.aws.s3")),
            "EventBridge event `source` must be `aws.s3`, not 'not.aws.s3'"
        );
        assert!(
            err.to_string().contains("`source`") && err.to_string().contains("`aws.s3`"),
            "error must name the required EventBridge source, got: {err}"
        );
        assert!(
            !err.to_string().contains("events/a.parquet"),
            "error must not treat a non-S3 EventBridge body as an object event, got: {err}"
        );
    }

    #[test]
    fn parse_eventbridge_rejects_missing_source() {
        let err = parse_notification_body(
            r#"{
                "detail-type": "Object Created",
                "detail": {
                    "bucket": {"name": "my-bucket"},
                    "object": {"key": "events/a.parquet"}
                }
            }"#,
        )
        .expect_err("missing EventBridge source must fail closed");
        assert!(matches!(err, ParseError::Unrecognized { .. }));
        assert_eq!(
            eventbridge_source_error_detail(None),
            "EventBridge event `source` must be `aws.s3`"
        );
        assert!(
            err.to_string().contains("`source`") && err.to_string().contains("`aws.s3`"),
            "error must name the required EventBridge source, got: {err}"
        );
    }

    #[test]
    fn parse_eventbridge_rejects_missing_detail_type() {
        let err = parse_notification_body(
            r#"{
                "source": "aws.s3",
                "detail": {
                    "bucket": {"name": "my-bucket"},
                    "object": {"key": "events/x.parquet"}
                }
            }"#,
        )
        .expect_err("missing detail-type must fail closed");
        assert!(matches!(err, ParseError::Unrecognized { .. }));
        assert!(
            err.to_string().contains("detail-type"),
            "error must name the missing field, got: {err}"
        );
    }

    #[test]
    fn parse_eventbridge_preserves_literal_plus_in_key() {
        let events = parse_notification_body(
            r#"{
                "source": "aws.s3",
                "detail-type": "Object Created",
                "detail": {
                    "bucket": {"name": "my-bucket"},
                    "object": {"key": "events/data+file.parquet"}
                }
            }"#,
        )
        .expect("valid EventBridge notification");
        assert_eq!(events[0].key, "events/data+file.parquet");
    }

    #[test]
    fn object_removed_delete_is_removed() {
        assert_eq!(event_kind("ObjectRemoved:Delete"), ObjectEventKind::Removed);
        assert_eq!(
            event_kind("ObjectRemoved:DeleteMarkerCreated"),
            ObjectEventKind::Removed
        );
        assert_eq!(event_kind("s3:ObjectCreated:*"), ObjectEventKind::Created);
    }

    fn eventbridge_body(source: &str, bucket: &str, key: &str) -> String {
        serde_json::json!({
            "source": source,
            "detail-type": "Object Created",
            "detail": {"bucket": {"name": bucket}, "object": {"key": key}}
        })
        .to_string()
    }

    fn records_body(bucket: &str, encoded_key: &str) -> String {
        serde_json::json!({"Records": [{
            "eventSource": "aws:s3",
            "eventName": "ObjectCreated:Put",
            "s3": {"bucket": {"name": bucket}, "object": {"key": encoded_key}}
        }]})
        .to_string()
    }

    #[test]
    fn object_key_is_limited_to_s3_maximum_bytes() {
        // 512 two-byte characters is exactly 1024 bytes: the S3 maximum.
        let at_limit = "é".repeat(512);
        let events = parse_notification_body(&eventbridge_body("aws.s3", "my-bucket", &at_limit))
            .expect("a 1024-byte key is a valid S3 key");
        assert_eq!(events[0].key, at_limit);

        let over = format!("{at_limit}x");
        let err = parse_notification_body(&eventbridge_body("aws.s3", "my-bucket", &over))
            .expect_err("a 1025-byte key cannot come from S3");
        assert_eq!(
            err.to_string(),
            "SQS message body is not an S3 event notification: `detail.object.key` is 1025 bytes, longer than the 1024-byte S3 object key limit"
        );

        // A Records key is limited after decoding: 1024 `%41` escapes are
        // 3072 encoded bytes but a 1024-byte key.
        let encoded = "%41".repeat(1024);
        let events = parse_notification_body(&records_body("my-bucket", &encoded))
            .expect("a key that decodes to 1024 bytes is valid");
        assert_eq!(events[0].key, "A".repeat(1024));
        let err = parse_notification_body(&records_body("my-bucket", &format!("{encoded}B")))
            .expect_err("a key that decodes to 1025 bytes cannot come from S3");
        assert_eq!(
            err.to_string(),
            "SQS message body is not an S3 event notification: `s3.object.key` is 1025 bytes, longer than the 1024-byte S3 object key limit"
        );
    }

    #[test]
    fn bucket_name_is_limited_to_s3_maximum_bytes() {
        // A legacy us-east-1 bucket name may be up to 255 characters.
        let at_limit = "b".repeat(255);
        let events = parse_notification_body(&eventbridge_body("aws.s3", &at_limit, "k"))
            .expect("a 255-byte legacy bucket name is valid");
        assert_eq!(events[0].bucket, at_limit);
        let events = parse_notification_body(&records_body(&at_limit, "k"))
            .expect("a 255-byte legacy bucket name is valid");
        assert_eq!(events[0].bucket, at_limit);

        let over = "b".repeat(256);
        let err = parse_notification_body(&eventbridge_body("aws.s3", &over, "k"))
            .expect_err("a 256-byte bucket name cannot come from S3");
        assert_eq!(
            err.to_string(),
            "SQS message body is not an S3 event notification: `detail.bucket.name` is 256 bytes, longer than the 255-byte S3 bucket name limit"
        );
        let err = parse_notification_body(&records_body(&over, "k"))
            .expect_err("a 256-byte bucket name cannot come from S3");
        assert_eq!(
            err.to_string(),
            "SQS message body is not an S3 event notification: `s3.bucket.name` is 256 bytes, longer than the 255-byte S3 bucket name limit"
        );
    }

    #[test]
    fn unexpected_source_is_quoted_at_most_64_characters() {
        let long_source = "é".repeat(10_000);
        let err = parse_notification_body(&eventbridge_body(&long_source, "my-bucket", "k"))
            .expect_err("a non-S3 source must fail closed");
        assert_eq!(
            err.to_string(),
            format!(
                "SQS message body is not an S3 event notification: EventBridge event `source` must be `aws.s3`, not '{}…'",
                "é".repeat(64)
            )
        );
    }
}
