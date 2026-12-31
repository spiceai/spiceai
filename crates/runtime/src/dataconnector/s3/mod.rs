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

use super::{
    ConnectorComponent, ConnectorParams, DataConnector, DataConnectorError, DataConnectorFactory,
    DataConnectorResult, ParameterSpec, Parameters,
    federated::FederatedTableProvider,
    listing::{self, ListingTableConnector},
    parameters::{
        self, Validator,
        aws::{AuthValidator, RegionValidator, S3EndpointValidator},
    },
};
use crate::dataconnector::ConnectorContext;

mod changes;
mod object_key;

use app::App;

use crate::{
    component::dataset::DatasetSpec,
    dataconnector::listing::{LISTING_TABLE_PARAMETERS, ObjectVersionType},
};
use async_trait::async_trait;
use data_components::cdc::{AccelerationContents, ChangesStream};

use snafu::prelude::*;
use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::string::String;
use std::sync::{Arc, LazyLock};
use url::Url;

pub(crate) static PREFIX: &str = "s3";

static VALIDATORS: LazyLock<
    Vec<Box<dyn Validator<Error = parameters::aws::Error> + Send + Sync + 'static>>,
> = LazyLock::new(|| {
    vec![
        Box::new(S3EndpointValidator),
        Box::new(RegionValidator),
        Box::new(AuthValidator),
    ]
});

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "S3 auth method 'key' requires an AWS access secret. Specify an access secret with the `s3_secret` parameter. For details, visit: https://spiceai.org/docs/components/data-connectors/s3#auth"
    ))]
    NoAccessSecret,

    #[snafu(display(
        "S3 auth method 'key' requires an AWS access key. Specify an access key with the `s3_key` parameter. For details, visit: https://spiceai.org/docs/components/data-connectors/s3#auth"
    ))]
    NoAccessKey,

    #[snafu(display(
        "Unsupported S3 auth method '{method}'. Use 'public', 'iam_role', or 'key' for `s3_auth` parameter. For details, visit: https://spiceai.org/docs/components/data-connectors/s3#auth"
    ))]
    UnsupportedAuthenticationMethod { method: String },

    #[snafu(display(
        "The '{parameter}' parameter requires `s3_auth` set to '{auth}'. For details, visit: https://spiceai.org/docs/components/data-connectors/s3#auth"
    ))]
    InvalidAuthParameterCombination { parameter: String, auth: String },

    #[snafu(display(
        "The `s3_endpoint` parameter must be a HTTP/S URL, but '{endpoint}' was provided. For details, visit: https://spiceai.org/docs/components/data-connectors/s3#params"
    ))]
    InvalidEndpoint { endpoint: String },

    #[snafu(display(
        "The `s3_region` parameter must be a valid AWS region code, but '{region}' was provided. For details, visit: https://spiceai.org/docs/components/data-connectors/s3#params"
    ))]
    InvalidRegion { region: String },

    #[snafu(display(
        "The `s3_region` parameter requires a lowercase AWS region code, but '{region}' was provided. Spice will automatically convert the region code to lowercase. For details, visit: https://spiceai.org/docs/components/data-connectors/s3#params"
    ))]
    InvalidRegionCorrected { region: String },

    #[snafu(display(
        "IAM role authentication failed. Are you sure you're running in an environment with an IAM role? {source} For details, visit: https://spiceai.org/docs/components/data-connectors/s3#auth"
    ))]
    InvalidIAMRoleAuthentication {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "The '{endpoint}' is a HTTP URL, but `allow_http` is not enabled. Set the parameter `allow_http: true` and retry. For details, visit: https://spiceai.org/docs/components/data-connectors/s3#params"
    ))]
    InsecureEndpointWithoutAllowHTTP { endpoint: String },
}

#[derive(Clone)]
pub struct S3 {
    pub(crate) params: Parameters,
    pub(crate) app: Option<Arc<App>>,
    pub(crate) tokio_io_runtime: tokio::runtime::Handle,
}

impl S3 {
    /// Creates a new `S3` connector with the given parameters, app, and I/O runtime handle.
    #[must_use]
    pub fn new(
        params: Parameters,
        app: Option<Arc<App>>,
        tokio_io_runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            params,
            app,
            tokio_io_runtime,
        }
    }
}

impl std::fmt::Debug for S3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S3(params: {:?})", self.params)
    }
}

#[derive(Default, Copy, Clone)]
pub struct S3Factory {}

impl S3Factory {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

pub const S3_DOCS: &str = "https://spiceai.org/docs/components/data-connectors/s3";

pub static PARAMETERS: LazyLock<Vec<ParameterSpec>> = LazyLock::new(|| {
    let mut all_parameters = Vec::new();
    all_parameters.extend_from_slice(&[
            ParameterSpec::component("region")
                .description("AWS region for the S3 bucket (e.g. 'us-east-1').")
                .examples(&["us-east-1", "eu-west-1"])
                .help_link(S3_DOCS)
                .secret(),
            ParameterSpec::component("endpoint")
                .description("Custom S3-compatible endpoint URL. Leave empty for AWS S3.")
                .examples(&["https://s3.us-east-1.amazonaws.com", "http://minio.local:9000"])
                .help_link(S3_DOCS)
                .secret(),
            ParameterSpec::component("url_style")
                .description("Controls S3 URL addressing style. Supported values: 'vhost' and 'path'. When not set, auto-detected from the endpoint.")
                .one_of(&["vhost", "path"])
                .help_link(S3_DOCS),
            ParameterSpec::component("key")
                .description("AWS access key ID (used when auth='key').")
                .help_link(S3_DOCS)
                .secret(),
            ParameterSpec::component("secret")
                .description("AWS secret access key (used when auth='key').")
                .help_link(S3_DOCS)
                .secret(),
            ParameterSpec::component("session_token")
                .description("Temporary AWS session token (used with STS credentials).")
                .help_link(S3_DOCS)
                .secret(),
            ParameterSpec::component("auth")
                .description("Configures the authentication method for S3. Supported methods are: public (i.e. no auth), iam_role, key.")
                .one_of(&["public", "iam_role", "key"])
                .examples(&["iam_role", "key"])
                .help_link(S3_DOCS)
                .secret(),
            ParameterSpec::component("iam_role_source")
                .description("IAM role credential source (used when auth is 'iam_role' or unset, i.e. default IAM-based auth). 'auto' uses the default AWS credential chain, 'metadata' uses only instance/container metadata (IMDS, ECS, EKS/IRSA), 'env' uses only environment variables.")
                .one_of(&["auto", "metadata", "env"])
                .help_link(S3_DOCS),
            ParameterSpec::component("versioning")
                .description("Enables S3 object versioning support when set to 'enabled'. Defaults to 'enabled'.")
                .default("enabled")
                .help_link(S3_DOCS),
            ParameterSpec::component("changes_queue_url")
                .description("SQS queue URL subscribed to S3 event notifications for `refresh_mode: changes`. Must be a queue URL, not an ARN. The queue must be exclusive to this dataset.")
                .examples(&["https://sqs.us-east-1.amazonaws.com/123456789012/s3-events"])
                .help_link(S3_DOCS)
                .secret(),
            ParameterSpec::component("changes_region")
                .description("AWS region of the SQS queue. Defaults to the region in `s3_changes_queue_url`, then `s3_region`.")
                .examples(&["us-east-1"])
                .help_link(S3_DOCS),
            ParameterSpec::component("changes_key_prefix")
                .description("Object-key prefix to apply from the SQS queue and listing backfill. Defaults to the dataset `from` prefix. Must be equal to or nested under the dataset path.")
                .examples(&["events/year=2026/"])
                .help_link(S3_DOCS),
            ParameterSpec::component("changes_backfill_interval")
                .description("How often to list the dataset prefix and apply objects not yet reflected, so SQS downtime does not permanently miss objects. Must be greater than 0.")
                .default("1h")
                .examples(&["1h", "30m"])
                .help_link(S3_DOCS),
            ParameterSpec::component("on_object_removed")
                .description("What to do with `s3:ObjectRemoved:*` notifications. `ignore` leaves deleted objects in the accelerator. `rebuild` replaces the accelerator from the listing prefix (`history_unavailable`); this is not a row-level delete.")
                .one_of(&["ignore", "rebuild"])
                .default("ignore")
                .help_link(S3_DOCS),
            ParameterSpec::runtime("client_timeout")
                .description("The timeout setting for S3 client.")
                .examples(&["30s"])
                .help_link(S3_DOCS),
            ParameterSpec::runtime("allow_http")
                .description("Allow HTTP protocol for S3 endpoint.")
                .is_boolean()
                .help_link(S3_DOCS),
        ]);
    all_parameters.extend_from_slice(LISTING_TABLE_PARAMETERS);
    all_parameters
});

impl DataConnectorFactory for S3Factory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        mut params: ConnectorParams,
        context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = super::NewDataConnectorResult> + Send + 'a>> {
        if let Some(endpoint) = params.parameters.get("endpoint").expose().ok()
            && endpoint.ends_with('/')
        {
            tracing::warn!(
                "Trimming trailing '/' from S3 endpoint {}",
                redact::redact_url_credentials(endpoint)
            );
            params.parameters.insert(
                "endpoint".to_string(),
                endpoint.trim_end_matches('/').to_string().into(),
            );
        }

        if let Some(versioning) = params.parameters.get("versioning").expose().ok()
            && !matches!(versioning, "enabled" | "disabled")
        {
            tracing::warn!(
                "Invalid S3 versioning setting '{versioning}'. Defaulting to 'enabled'."
            );
            params
                .parameters
                .insert("versioning".to_string(), "enabled".to_string().into());
        }

        Box::pin(async move {
            for validator in VALIDATORS.iter() {
                validator.validate(&mut params).await?;
            }

            // Initialize AWS SDK credentials for IAM role authentication.
            // Skip initialization only for 'public' and 'key' auth methods which use
            // explicit credentials. When auth is unset, attempt to load credentials from
            // the environment (including IRSA web identity tokens, ECS container credentials,
            // and IMDS) so that IAM-based access works by default.
            if let Some("public" | "key") = params.parameters.get("auth").expose().ok() {
                // Skip AWS SDK initialization - use explicit auth method directly
            } else {
                let iam_role_source = params.parameters.get("iam_role_source").expose().ok();
                if let Some("metadata" | "env") = iam_role_source {
                    // Restricted IAM role source - build a custom config instead
                    // of using the global SDK config. The object store registry
                    // will handle the restricted source when building credentials.
                } else {
                    let region = params
                        .parameters
                        .get("region")
                        .expose()
                        .ok()
                        .map(ToString::to_string);
                    // Always probe the default AWS credential chain so env-only setups
                    // (IRSA, EC2 IMDS, AWS_ACCESS_KEY_ID/AWS_REGION env vars, etc.) keep
                    // working when the user did not put `region` into spicepod params.
                    // The bridge logs internal probe failures at debug level, so we only
                    // surface a WARN here when the user explicitly configured a `region`
                    // (signalling AWS auth intent) but no credentials were resolved.
                    if let Err(err) = aws_sdk_credential_bridge::get_or_init_sdk_config_with_region(
                        region.as_deref(),
                    )
                    .await
                    {
                        tracing::warn!(
                            "Unable to initialize AWS credentials for S3 connector: {err}"
                        );
                    } else if region.is_some()
                        && aws_sdk_credential_bridge::get_sdk_config().is_none()
                    {
                        tracing::warn!(
                            "S3 connector configured with `region` but no AWS credentials were resolved from the environment; falling back to anonymous access. Set `auth: public` to silence this warning, or configure AWS credentials (env vars, ~/.aws/credentials, IAM role)."
                        );
                    }
                }
            }

            let app = Some(context.app());
            let s3 = S3 {
                params: params.parameters,
                app,
                tokio_io_runtime: params.io_runtime,
            };
            Ok(Arc::new(s3) as Arc<dyn DataConnector>)
        })
    }

    fn prefix(&self) -> &'static str {
        PREFIX
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        &PARAMETERS
    }

    fn source_identity(
        &self,
        params: &runtime_parameters::Parameters,
    ) -> Result<Option<Vec<(String, String)>>, String> {
        Ok(Some(data_connector_api::source_identity_of(
            params,
            &["endpoint"],
        )))
    }
}

impl std::fmt::Display for S3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{PREFIX}")
    }
}

#[async_trait]
impl ListingTableConnector for S3 {
    fn object_versioning_type(&self) -> Option<ObjectVersionType> {
        if self.params.get("versioning").expose().ok() == Some("disabled") {
            return None;
        }

        Some(ObjectVersionType::Version)
    }

    /// S3 returns a stable `ETag` (and, with versioning enabled, a version ID) on
    /// `HEAD`, so an unchanged object can be served from cache.
    fn supports_single_file_version_cache(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_params(&self) -> &Parameters {
        &self.params
    }

    fn supports_changes_stream(&self) -> bool {
        // Always true so `refresh_mode: changes` without `s3_changes_queue_url`
        // fails in `validate_dataset` with an S3-specific message instead of
        // the generic "does not support changes" error.
        true
    }

    fn validate_dataset(&self, dataset: &DatasetSpec) -> DataConnectorResult<()> {
        changes::validate_s3_changes_config(&self.params, dataset)
    }

    async fn changes_stream(
        &self,
        context: &dyn ConnectorContext,
        federated_table: Arc<dyn FederatedTableProvider>,
        dataset: &DatasetSpec,
        acceleration: AccelerationContents,
    ) -> Option<ChangesStream> {
        changes::s3_changes_stream(self, context, federated_table, dataset, acceleration).await
    }

    fn get_tokio_io_runtime(&self) -> tokio::runtime::Handle {
        self.tokio_io_runtime.clone()
    }

    fn get_object_store_url(
        &self,
        dataset: &DatasetSpec,
        url: Option<&str>,
    ) -> DataConnectorResult<Url> {
        let url = url.unwrap_or(dataset.from.as_str());
        let mut s3_url =
            Url::parse(url)
                .boxed()
                .context(super::InvalidConfigurationSnafu {
                    dataconnector: format!("{self}"),
                    message: format!("The specified URL is not valid: {url}. Ensure the URL is valid and try again. For details, visit: https://spiceai.org/docs/components/data-connectors/{PREFIX}#from"),
                    connector_component: ConnectorComponent::from(dataset)
                })?;

        s3_url.set_fragment(Some(&listing::build_fragments(
            &self.params,
            vec![
                "region",
                "endpoint",
                "url_style",
                "key",
                "secret",
                "client_timeout",
                "allow_http",
                "auth",
                "session_token",
                "iam_role_source",
            ],
        )));

        listing::scope_dataset_store_url(&mut s3_url, dataset, &self.to_string())?;
        Ok(s3_url)
    }

    fn get_app(&self) -> Option<Arc<App>> {
        self.app.clone()
    }

    fn handle_object_store_error(
        &self,
        dataset: &DatasetSpec,
        error: object_store::Error,
    ) -> DataConnectorError {
        match error {
            object_store::Error::Generic { source, .. } => {
                // A timeout arrives in the same `Generic` variant as an authentication failure,
                // so it is classified first — otherwise the `auth` check below attributes it to
                // the configured credentials.
                if let Some(message) = listing::object_store_timeout_message(
                    source.as_ref(),
                    "S3",
                    self.params.get("client_timeout").expose().ok(),
                    S3_DOCS,
                ) {
                    return DataConnectorError::UnableToConnectInternal {
                        dataconnector: format!("{self}"),
                        connector_component: ConnectorComponent::from(dataset),
                        source: message.into(),
                    };
                }

                let credentials_can_explain = listing::credentials_can_explain(
                    listing::object_store_failure(source.as_ref()),
                );
                let source = self.params.redact_error_source(source);
                if credentials_can_explain
                    && self.params.get("auth").expose().ok() == Some("iam_role")
                {
                    let err = Error::InvalidIAMRoleAuthentication { source };

                    DataConnectorError::InvalidConfiguration {
                        dataconnector: format!("{self}"),
                        message: format!("{err}"),
                        connector_component: ConnectorComponent::from(dataset),
                        source: err.into(),
                    }
                } else {
                    DataConnectorError::UnableToConnectInternal {
                        dataconnector: format!("{self}"),
                        connector_component: ConnectorComponent::from(dataset),
                        source,
                    }
                }
            }
            error => DataConnectorError::UnableToConnectInternal {
                dataconnector: format!("{self}"),
                connector_component: ConnectorComponent::from(dataset),
                source: self.params.redact_error_source(error.into()),
            },
        }
    }
}

data_connector_api::register_data_connector!("s3", S3Factory);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        builder::RuntimeBuilder,
        component::dataset::{Dataset, builder::DatasetBuilder},
    };
    use app::AppBuilder;
    use object_store::client::{HttpError, HttpErrorKind};
    use runtime_secrets::Secrets;
    use tokio::sync::RwLock;

    fn create_test_connector(params: Parameters) -> S3 {
        S3 {
            params,
            app: None,
            tokio_io_runtime: tokio::runtime::Handle::current(),
        }
    }

    async fn create_test_parameters(params: Vec<(String, secrecy::SecretString)>) -> Parameters {
        Parameters::try_new(
            "s3_test",
            params,
            PREFIX,
            Arc::new(RwLock::new(Secrets::new())),
            PARAMETERS.as_ref(),
        )
        .await
        .expect("valid S3 test parameters")
    }

    async fn create_test_dataset(from: &str) -> Dataset {
        DatasetBuilder::try_new(from.to_string(), "test")
            .expect("dataset builder should be created")
            .with_app(Arc::new(AppBuilder::new("test").build()))
            .with_runtime(Arc::new(RuntimeBuilder::new().build().await))
            .build()
            .expect("dataset should be built")
    }

    #[tokio::test]
    async fn test_handle_object_store_error_surfaces_timeout() {
        let params = create_test_parameters(vec![]).await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        // A body-read timeout: object_store classifies this as HttpErrorKind::Timeout
        // and flattens it into Error::Generic before it reaches the connector.
        let error = object_store::Error::Generic {
            store: "S3",
            source: Box::new(HttpError::new(
                HttpErrorKind::Timeout,
                std::io::Error::new(std::io::ErrorKind::TimedOut, "request timed out"),
            )),
        };

        let message = connector
            .handle_object_store_error(&dataset, error)
            .to_string();
        assert!(
            message.contains("client_timeout"),
            "timeout error should mention client_timeout, got: {message}"
        );
        assert!(
            message.contains("timed out"),
            "timeout error should say it timed out, got: {message}"
        );
    }

    #[tokio::test]
    async fn test_handle_object_store_error_timeout_includes_configured_value() {
        let params = create_test_parameters(vec![(
            "client_timeout".to_string(),
            "120s".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        let error = object_store::Error::Generic {
            store: "S3",
            source: Box::new(HttpError::new(
                HttpErrorKind::Timeout,
                std::io::Error::new(std::io::ErrorKind::TimedOut, "request timed out"),
            )),
        };

        let message = connector
            .handle_object_store_error(&dataset, error)
            .to_string();
        assert!(
            message.contains("120s"),
            "timeout error should surface the configured client_timeout, got: {message}"
        );
    }

    #[tokio::test]
    async fn test_handle_object_store_error_non_timeout_is_not_misreported() {
        let params = create_test_parameters(vec![]).await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        // A decode error is NOT a timeout — it must not be reported as one. (Phillip's
        // concern: typed detection must not mislead users into the wrong fix.)
        let error = object_store::Error::Generic {
            store: "S3",
            source: Box::new(HttpError::new(
                HttpErrorKind::Decode,
                std::io::Error::other("malformed response body"),
            )),
        };

        let message = connector
            .handle_object_store_error(&dataset, error)
            .to_string();
        assert!(
            !message.contains("client_timeout"),
            "non-timeout error must not be reported as a timeout, got: {message}"
        );
    }

    /// An `InvalidConfiguration` error is permanent, so a short outage must not become one.
    #[tokio::test]
    async fn an_unavailable_store_is_not_an_iam_role_failure() {
        let params =
            create_test_parameters(vec![("s3_auth".to_string(), "iam_role".to_string().into())])
                .await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        for (status, blames_the_role) in [
            ("503 Service Unavailable", false),
            ("404 Not Found", false),
            ("403 Forbidden", true),
        ] {
            let error = connector.handle_object_store_error(
                &dataset,
                object_store::Error::Generic {
                    store: "S3",
                    source: format!("Server returned non-2xx status code: {status}: ").into(),
                },
            );
            let message = error.to_string();
            assert!(message.contains(status), "{message}");
            assert_eq!(
                message.contains("IAM role authentication failed"),
                blames_the_role,
                "{message}"
            );
            assert_eq!(error.is_retriable(), !blames_the_role, "{message}");
        }
    }

    #[tokio::test]
    async fn handle_object_store_error_redacts_s3_403_access_key() {
        const KEY: &str = "AKIAMINREPRO0000TEST";
        let params = create_test_parameters(vec![
            ("key".to_string(), KEY.to_string().into()),
            (
                "secret".to_string(),
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
                    .to_string()
                    .into(),
            ),
        ])
        .await;
        let connector = create_test_connector(params);
        let dataset = create_test_dataset("s3://spice-datasets-gjezag77s0hu/tpch/nation/").await;

        let body = format!(
            "Server returned non-2xx status code: 403 Forbidden: \
             <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error><Code>InvalidAccessKeyId</Code>\
             <Message>The AWS Access Key Id you provided does not exist in our records.</Message>\
             <AWSAccessKeyId>{KEY}</AWSAccessKeyId></Error>"
        );
        let error = object_store::Error::Generic {
            store: "S3",
            source: body.into(),
        };

        let message = connector
            .handle_object_store_error(&dataset, error)
            .to_string();
        assert!(
            !message.contains(KEY),
            "resolved S3 access key leaked in dataset error: {message}"
        );
        assert!(
            !message.contains("wJalrXUtnFEMI"),
            "resolved S3 secret leaked in dataset error: {message}"
        );
        assert!(
            message.contains("InvalidAccessKeyId") || message.contains("403"),
            "redacted error should still name the S3 failure: {message}"
        );
    }

    #[tokio::test]
    async fn handle_object_store_error_redacts_s3_403_signature() {
        const KEY: &str = "AKIAMINREPRO0000TEST";
        const SIGNATURE: &str = "7a9c3e1f0b2d4e6a8c0e1f3b5d7a9c1e2f4b6d8a";
        let params = create_test_parameters(vec![
            ("key".to_string(), KEY.to_string().into()),
            (
                "secret".to_string(),
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
                    .to_string()
                    .into(),
            ),
        ])
        .await;
        let connector = create_test_connector(params);
        let dataset = create_test_dataset("s3://spice-datasets-gjezag77s0hu/tpch/nation/").await;

        let body = format!(
            "Server returned non-2xx status code: 403 Forbidden: \
             <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error><Code>SignatureDoesNotMatch</Code>\
             <Message>The request signature we calculated does not match the signature you provided. Check your key and signing method.</Message>\
             <AWSAccessKeyId>{KEY}</AWSAccessKeyId>\
             <StringToSign>AWS4-HMAC-SHA256\n20261130T031900Z</StringToSign>\
             <CanonicalRequest>GET\n/tpch/nation/</CanonicalRequest>\
             <SignatureProvided>{SIGNATURE}</SignatureProvided></Error>"
        );
        let error = object_store::Error::Generic {
            store: "S3",
            source: body.into(),
        };

        let message = connector
            .handle_object_store_error(&dataset, error)
            .to_string();
        assert!(
            !message.contains(KEY),
            "resolved S3 access key leaked in dataset error: {message}"
        );
        assert!(
            !message.contains(SIGNATURE),
            "S3 SignatureProvided leaked in dataset error: {message}"
        );
        assert!(
            !message.contains("wJalrXUtnFEMI"),
            "resolved S3 secret leaked in dataset error: {message}"
        );
        assert!(
            message.contains("SignatureDoesNotMatch") || message.contains("403"),
            "redacted error should still name the S3 failure: {message}"
        );
    }

    #[tokio::test]
    async fn test_url_style_not_set_omits_fragment() {
        let params = create_test_parameters(vec![]).await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        let object_store_url = connector
            .get_object_store_url(&dataset, None)
            .expect("object store URL should be constructed");

        // When url_style is not set, it should not appear in fragments (auto-detect at runtime)
        let fragment = object_store_url.fragment().unwrap_or("");
        assert!(
            !fragment.contains("url_style"),
            "url_style should not be in fragment when not set, got: {fragment}"
        );
    }

    #[tokio::test]
    async fn test_url_style_vhost_is_included_in_fragments() {
        let params = create_test_parameters(vec![(
            "s3_url_style".to_string(),
            "vhost".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        let object_store_url = connector
            .get_object_store_url(&dataset, None)
            .expect("object store URL should be constructed");

        assert_eq!(object_store_url.fragment(), Some("url_style=vhost"));
    }

    #[tokio::test]
    async fn test_url_style_path_is_included_in_fragments() {
        let params = create_test_parameters(vec![(
            "s3_url_style".to_string(),
            "path".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        let object_store_url = connector
            .get_object_store_url(&dataset, None)
            .expect("object store URL should be constructed");

        assert_eq!(object_store_url.fragment(), Some("url_style=path"));
    }

    #[tokio::test]
    async fn test_iam_role_source_included_in_fragments_when_set() {
        let params = create_test_parameters(vec![(
            "s3_iam_role_source".to_string(),
            "metadata".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        let object_store_url = connector
            .get_object_store_url(&dataset, None)
            .expect("object store URL should be constructed");

        assert_eq!(
            object_store_url.fragment(),
            Some("iam_role_source=metadata")
        );
    }

    #[tokio::test]
    async fn test_iam_role_source_omitted_from_fragments_when_unset() {
        let params = create_test_parameters(vec![]).await;
        let connector = create_test_connector(params);
        let dataset =
            create_test_dataset("s3://spice-datasets-gjezag77s0hu/taxi_small_samples/").await;

        let object_store_url = connector
            .get_object_store_url(&dataset, None)
            .expect("object store URL should be constructed");

        let fragment = object_store_url.fragment().unwrap_or("");
        assert!(
            !fragment.contains("iam_role_source"),
            "iam_role_source should not be in fragment when not set, got: {fragment}"
        );
    }
}
