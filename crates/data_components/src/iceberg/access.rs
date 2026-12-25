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

//! Recognizes an Iceberg error that means a service refused Spice's credentials,
//! and says which service refused them and which parameters to change.
//!
//! `iceberg::Error` has no kind for this and no accessor for its context, so the
//! HTTP status a REST catalog answered is read from the error's text. A refusal by
//! the object store carries a typed `opendal::Error` in its source chain.

use std::error::Error as StdError;
use std::fmt;

use datafusion::error::DataFusionError;
use snafu::prelude::*;

/// The longest reason quoted from a service's answer, in bytes.
const MAX_REASON_BYTES: usize = 1000;

/// A service that refused the credentials Spice sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessRefusal {
    /// The REST catalog, or the `OAuth2` token endpoint in front of it.
    Catalog {
        status: u16,
        /// What the service said, when its answer held a readable message.
        reason: Option<String>,
    },
    /// The object store that holds the table's files.
    ObjectStore {
        service: StorageService,
        /// The store's own error code, such as `SignatureDoesNotMatch`.
        code: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageService {
    S3,
    Gcs,
    Other,
}

impl AccessRefusal {
    /// The refusal `error` reports, or `None` when it reports something else.
    #[must_use]
    pub fn of(error: &iceberg::Error) -> Option<Self> {
        object_store_refusal(error).or_else(|| catalog_refusal(error))
    }
}

impl fmt::Display for AccessRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Catalog { status, reason } => {
                // The reason is quoted as sent, final period included, because secrets
                // are redacted from the finished message by matching them whole.
                let reason = match reason.as_deref() {
                    Some(reason) if reason.ends_with('.') => format!(": {reason}"),
                    Some(reason) => format!(": {reason}."),
                    None => ".".to_string(),
                };
                if *status == 403 {
                    write!(
                        f,
                        "The Iceberg catalog denied access (HTTP 403){reason} Grant the configured identity access to the catalog's namespaces and tables, or change the credentials: "
                    )?;
                } else {
                    write!(
                        f,
                        "The Iceberg catalog did not accept the credentials (HTTP {status}){reason} Verify the credentials: "
                    )?;
                }
                write!(
                    f,
                    "`iceberg_token` or `iceberg_oauth2_credential`, or the AWS credentials when `iceberg_sigv4_enabled` is set. See: https://spiceai.org/docs/components/catalogs/iceberg"
                )
            }
            Self::ObjectStore { service, code } => {
                let code = code.as_deref().map_or_default(|code| format!(" ({code})"));
                let parameters = match service {
                    StorageService::S3 => {
                        "`iceberg_s3_access_key_id` and `iceberg_s3_secret_access_key`, or the IAM role,"
                    }
                    StorageService::Gcs => "`iceberg_gcs_credentials` or `iceberg_gcs_token`",
                    StorageService::Other => "the storage credentials",
                };
                write!(
                    f,
                    "The object store denied access to the table's files{code}. Verify that {parameters} can read them. If the catalog supplies the storage credentials, grant the access there. See: https://spiceai.org/docs/components/data-connectors/iceberg"
                )
            }
        }
    }
}

/// A query could not read a table because a service refused Spice's credentials.
#[derive(Debug, Snafu)]
#[snafu(display("Failed to read the Iceberg table '{table}'. {refusal}"))]
pub struct TableAccessRefused {
    table: String,
    refusal: AccessRefusal,
}

/// Replaces an Iceberg error that reports refused credentials with one that names
/// `table` and the parameters to change. Any other error is returned unchanged.
#[must_use]
pub fn name_refused_table(table: &impl fmt::Display, error: DataFusionError) -> DataFusionError {
    let DataFusionError::External(external) = error else {
        return error;
    };
    match external.downcast::<iceberg::Error>() {
        Ok(source) => match AccessRefusal::of(&source) {
            // Clients print an error's sources after its message, so the raw error is
            // not kept as one.
            Some(refusal) => DataFusionError::External(Box::new(TableAccessRefused {
                table: table.to_string(),
                refusal,
            })),
            None => DataFusionError::External(source),
        },
        Err(external) => DataFusionError::External(external),
    }
}

fn object_store_refusal(error: &iceberg::Error) -> Option<AccessRefusal> {
    let mut cause: Option<&(dyn StdError + 'static)> = Some(error);
    while let Some(current) = cause {
        if let Some(refused) = current.downcast_ref::<opendal::Error>()
            && refused.kind() == opendal::ErrorKind::PermissionDenied
        {
            let text = refused.to_string();
            let service = if text.contains("service: s3") {
                StorageService::S3
            } else if text.contains("service: gcs") {
                StorageService::Gcs
            } else {
                StorageService::Other
            };
            return Some(AccessRefusal::ObjectStore {
                service,
                code: s3_error_code(&text),
            });
        }
        cause = current.source();
    }
    None
}

/// The `code` of the `S3Error { code: "…", … }` that ends an S3 error's text.
fn s3_error_code(text: &str) -> Option<String> {
    let (_, body) = text.rsplit_once("S3Error { code: \"")?;
    let (code, _) = body.split_once('"')?;
    (!code.is_empty() && code.chars().all(|c| c.is_ascii_alphanumeric())).then(|| code.to_string())
}

/// Reads the three shapes the REST client gives a refusal, from the start of the
/// text so that a status quoted in a response body is never taken for the status:
///
/// - a catalog request: `Unexpected, context: { status: 401 Unauthorized, headers: {…}, json: <body> } => …`
/// - a token request with an `OAuth2` error body: `Unexpected, context: { code: 401 Unauthorized, operation: auth, url: …, json: <body> } => …`
/// - a token request with an Iceberg error body: `DataInvalid, context: { type: …, code: 401 } => <message>`
fn catalog_refusal(error: &iceberg::Error) -> Option<AccessRefusal> {
    let text = error.to_string();
    let context = text.split_once(", context: { ")?.1;
    let (status, reason) = match error.kind() {
        iceberg::ErrorKind::Unexpected => {
            let status = context
                .strip_prefix("status: ")
                .or_else(|| context.strip_prefix("code: "))?;
            let body = context
                .split_once(", json: ")
                .and_then(|(_, rest)| rest.rsplit_once(" } => "))
                .map(|(body, _)| body);
            (status, body.and_then(response_reason))
        }
        iceberg::ErrorKind::DataInvalid => {
            let (_, status) = context
                .strip_prefix("type: ")?
                .split_once(" } => ")?
                .0
                .split_once(", code: ")?;
            (status, readable(error.message()))
        }
        _ => return None,
    };
    let status: u16 = status.get(..3)?.parse().ok()?;
    matches!(status, 401 | 403).then_some(AccessRefusal::Catalog { status, reason })
}

/// The message in a response body: Iceberg's `error.message`, `OAuth2`'s
/// `error_description` or `error`, or the body itself when it is plain text.
fn response_reason(body: &str) -> Option<String> {
    let Ok(json) = serde_json::from_str::<serde_json::Value>(body) else {
        return readable(body);
    };
    [
        "/error/message",
        "/error_description",
        "/error",
        "/message",
        "/Message",
    ]
    .into_iter()
    .find_map(|pointer| json.pointer(pointer).and_then(serde_json::Value::as_str))
    .and_then(readable)
}

/// `text` when it can be quoted exactly as sent on one line, or `None` when it is
/// blank, a web page, too long, padded or holds control characters.
///
/// Nothing is trimmed, cut or replaced: secrets are redacted from the finished
/// message by matching them whole, so an edited reason could show a secret the
/// service echoed in it.
fn readable(text: &str) -> Option<String> {
    let quotable = !text.is_empty()
        && text.len() <= MAX_REASON_BYTES
        && text.trim() == text
        && !text.contains(char::is_control)
        && !text.starts_with('<');
    quotable.then(|| text.to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use iceberg::{Catalog, CatalogBuilder, ErrorKind};
    use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::catalog_filter::TableSelector;
    use crate::iceberg::provider::IcebergCatalogProvider;

    const FIX: &str = "`iceberg_token` or `iceberg_oauth2_credential`, or the AWS credentials when `iceberg_sigv4_enabled` is set. See: https://spiceai.org/docs/components/catalogs/iceberg";

    /// The message a catalog fails to load with when its REST client, given `props`,
    /// gets `answer` for the first request to `at`.
    async fn load_message(at: &str, answer: ResponseTemplate, props: &[(&str, &str)]) -> String {
        let server = MockServer::start().await;
        for verb in ["GET", "POST"] {
            Mock::given(method(verb))
                .and(path(at))
                .respond_with(answer.clone())
                .mount(&server)
                .await;
        }
        let mut props: HashMap<String, String> = props
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect();
        props.insert(REST_CATALOG_PROP_URI.to_string(), server.uri());
        let catalog: Arc<dyn Catalog> = Arc::new(
            RestCatalogBuilder::default()
                .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
                .load("rest", props)
                .await
                .expect("the REST client is built without a request"),
        );
        IcebergCatalogProvider::try_new(catalog, None, &TableSelector::new(None, None), None)
            .await
            .expect_err("a refused catalog does not load")
            .to_string()
    }

    #[tokio::test]
    async fn a_refused_catalog_request_names_the_credentials_to_change() {
        let token = [("token", "t")];
        let config = "/v1/config";

        // Cloudflare R2 answers in plain text (#8774).
        let plain = ResponseTemplate::new(401).set_body_string("Unauthorized");
        assert_eq!(
            load_message(config, plain, &token).await,
            format!(
                "The Iceberg catalog did not accept the credentials (HTTP 401): Unauthorized. Verify the credentials: {FIX}"
            )
        );

        let denied = ResponseTemplate::new(403).set_body_json(serde_json::json!({
            "error": {"message": "Principal lacks LIST_NAMESPACES.", "type": "ForbiddenException", "code": 403}
        }));
        assert_eq!(
            load_message(config, denied, &token).await,
            format!(
                "The Iceberg catalog denied access (HTTP 403): Principal lacks LIST_NAMESPACES. Grant the configured identity access to the catalog's namespaces and tables, or change the credentials: {FIX}"
            )
        );

        // A quoted reason is whole, so that redaction can find a token echoed in it.
        for (end, period) in [("", "."), ("..", "")] {
            let echoed = format!("Invalid bearer token: {}{end}", "x".repeat(400));
            let answer = ResponseTemplate::new(401).set_body_string(echoed.clone());
            assert_eq!(
                load_message(config, answer, &token).await,
                format!(
                    "The Iceberg catalog did not accept the credentials (HTTP 401): {echoed}{period} Verify the credentials: {FIX}"
                )
            );
        }

        // An empty body, a proxy's web page, an overlong body and one that would need
        // editing give no reason.
        for answer in [
            ResponseTemplate::new(401),
            ResponseTemplate::new(401).set_body_string("x".repeat(MAX_REASON_BYTES + 1)),
            ResponseTemplate::new(401).set_body_string("bad secret "),
            ResponseTemplate::new(401).set_body_string("bad\nsecret"),
            ResponseTemplate::new(401).set_body_string("<html>Sign in</html>"),
        ] {
            assert_eq!(
                load_message(config, answer, &token).await,
                format!(
                    "The Iceberg catalog did not accept the credentials (HTTP 401). Verify the credentials: {FIX}"
                )
            );
        }
    }

    #[tokio::test]
    async fn a_refused_oauth2_credential_is_not_reported_as_invalid_data() {
        let credential = [("credential", "id:wrong")];
        let tokens = "/v1/oauth/tokens";
        for (body, reason) in [
            (
                serde_json::json!({"error": {"message": "Credentials given were invalid.", "type": "NotAuthorizedException", "code": 401}}),
                "Credentials given were invalid",
            ),
            (
                serde_json::json!({"error": "invalid_client", "error_description": "Client authentication failed"}),
                "Client authentication failed",
            ),
        ] {
            assert_eq!(
                load_message(
                    tokens,
                    ResponseTemplate::new(401).set_body_json(body),
                    &credential
                )
                .await,
                format!(
                    "The Iceberg catalog did not accept the credentials (HTTP 401): {reason}. Verify the credentials: {FIX}"
                )
            );
        }
    }

    /// Another status stays what it was, also when the body quotes a refusal.
    #[tokio::test]
    async fn another_status_is_not_a_refusal() {
        let answer = ResponseTemplate::new(500).set_body_json(serde_json::json!({
            "error": {"message": "context: { status: 401 Unauthorized", "type": "X", "code": 500}
        }));
        let message = load_message("/v1/config", answer, &[("token", "t")]).await;
        assert!(
            message.starts_with("An unknown error occurred while interacting"),
            "{message}"
        );
    }

    fn storage_error(refused: opendal::Error) -> DataFusionError {
        let io = iceberg::Error::new(ErrorKind::Unexpected, "Failure in doing io operation")
            .with_source(refused);
        // The manifest cache shares one failure behind an `Arc`.
        let cached = iceberg::Error::new(
            ErrorKind::Unexpected,
            "Failed to load manifest list in cache",
        )
        .with_source(Arc::new(io));
        DataFusionError::External(Box::new(cached))
    }

    #[test]
    fn refused_storage_credentials_name_the_table_and_the_parameters() {
        let s3 = opendal::Error::new(
            opendal::ErrorKind::PermissionDenied,
            r#"S3Error { code: "SignatureDoesNotMatch", message: "The request signature we calculated does not match.", resource: "", request_id: "R1" }"#,
        )
        .with_context("service", "s3");
        assert_eq!(
            name_refused_table(&"ice.sales.orders", storage_error(s3)).to_string(),
            "External error: Failed to read the Iceberg table 'ice.sales.orders'. The object store denied access to the table's files (SignatureDoesNotMatch). Verify that `iceberg_s3_access_key_id` and `iceberg_s3_secret_access_key`, or the IAM role, can read them. If the catalog supplies the storage credentials, grant the access there. See: https://spiceai.org/docs/components/data-connectors/iceberg"
        );

        let gcs = opendal::Error::new(opendal::ErrorKind::PermissionDenied, "denied")
            .with_context("service", "gcs");
        assert_eq!(
            name_refused_table(&"orders", storage_error(gcs)).to_string(),
            "External error: Failed to read the Iceberg table 'orders'. The object store denied access to the table's files. Verify that `iceberg_gcs_credentials` or `iceberg_gcs_token` can read them. If the catalog supplies the storage credentials, grant the access there. See: https://spiceai.org/docs/components/data-connectors/iceberg"
        );
    }

    #[test]
    fn other_query_errors_are_unchanged() {
        let missing = || {
            storage_error(
                opendal::Error::new(opendal::ErrorKind::NotFound, "NoSuchKey")
                    .with_context("service", "s3"),
            )
        };
        assert_eq!(
            name_refused_table(&"t", missing()).to_string(),
            missing().to_string()
        );
        let plan = || DataFusionError::Plan("status: 401 Unauthorized".to_string());
        assert_eq!(
            name_refused_table(&"t", plan()).to_string(),
            plan().to_string()
        );
    }
}
