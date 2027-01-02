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

use app::App;
use data_connector_api::ConnectorContext;
use data_connector_api::listing::{
    LISTING_TABLE_PARAMETERS, ListingTableConnector, ObjectVersionType, build_fragments,
    credentials_can_explain, object_store_failure, object_store_timeout_message,
};
use data_connector_api::parameters::{Validator, gcs::GcsAuthValidator};
use data_connector_api::{
    ConnectorComponent, ConnectorParams, DataConnector, DataConnectorError, DataConnectorFactory,
    DataConnectorResult,
};
use runtime_component::dataset::DatasetSpec;
use runtime_parameters::{ParameterSpec, Parameters};
use snafu::prelude::*;
use std::any::Any;
use std::clone::Clone;
use std::future::Future;
use std::pin::Pin;
use std::string::String;
use std::sync::{Arc, LazyLock};
use tokio::runtime::Handle;
use url::Url;

static PREFIX: &str = "gcs";

const GCS_DOCS: &str = "https://spiceai.org/docs/components/data-connectors/gcs";

static VALIDATORS: LazyLock<
    Vec<
        Box<
            dyn Validator<Error = data_connector_api::parameters::gcs::Error>
                + Send
                + Sync
                + 'static,
        >,
    >,
> = LazyLock::new(|| vec![Box::new(GcsAuthValidator)]);

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "The specified URL is not valid: {url}. Ensure the URL is valid and try again. {source}"
    ))]
    UnableToParseURL {
        url: String,
        source: url::ParseError,
    },

    #[snafu(display(
        "GCS service account authentication failed. Verify your service account credentials are correct. {source} For details, visit: https://spiceai.org/docs/components/data-connectors/gcs#auth"
    ))]
    ServiceAccountAuthenticationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "GCS application default credentials authentication failed. Ensure you have valid ADC configured. {source} For details, visit: https://spiceai.org/docs/components/data-connectors/gcs#auth"
    ))]
    ApplicationDefaultCredentialsAuthenticationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

pub struct GoogleCloudStorage {
    params: Parameters,
    app: Option<Arc<App>>,
    tokio_io_runtime: Handle,
}

impl std::fmt::Debug for GoogleCloudStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GoogleCloudStorage(params: {:?})", self.params)
    }
}

#[derive(Default, Clone)]
pub struct GoogleCloudStorageFactory {}

impl GoogleCloudStorageFactory {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

static PARAMETERS: LazyLock<Vec<ParameterSpec>> = LazyLock::new(|| {
    let mut all_parameters = Vec::new();
    all_parameters.extend_from_slice(&[
        ParameterSpec::component("service_account_path")
            .description("Path to a GCS service account JSON key file.")
            .secret(),
        ParameterSpec::component("service_account_key")
            .description("GCS service account JSON key as a string.")
            .secret(),
        ParameterSpec::component("application_default_credentials")
            .description("Use Google Application Default Credentials for authentication. If GOOGLE_APPLICATION_CREDENTIALS env var is set, uses that path.")
            .is_boolean()
            .default("false"),
        ParameterSpec::runtime("allow_http")
            .description("Allow insecure HTTP connections.")
            .is_boolean()
            .default("false"),
        ParameterSpec::component("max_retries")
            .description("The maximum number of retries.")
            .default("3"),
        ParameterSpec::component("retry_timeout")
            .description("Retry timeout."),
        ParameterSpec::component("backoff_initial_duration")
            .description("Initial backoff duration."),
        ParameterSpec::component("backoff_max_duration")
            .description("Maximum backoff duration."),
        ParameterSpec::component("backoff_base")
            .description("The base of the exponential to use"),
        ParameterSpec::component("skip_signature")
            .description("Skip signing requests. Used for public buckets.")
            .is_boolean(),
        ParameterSpec::runtime("client_timeout")
            .description("The timeout setting for GCS client."),
    ]);
    all_parameters.extend_from_slice(LISTING_TABLE_PARAMETERS);
    all_parameters
});

impl DataConnectorFactory for GoogleCloudStorageFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        mut params: ConnectorParams,
        context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = data_connector_api::NewDataConnectorResult> + Send + 'a>> {
        Box::pin(async move {
            // Run all validators
            for validator in VALIDATORS.iter() {
                validator.validate(&mut params).await?;
            }

            let app = Some(context.app());
            let gcs = GoogleCloudStorage {
                params: params.parameters,
                app,
                tokio_io_runtime: params.io_runtime,
            };
            Ok(Arc::new(gcs) as Arc<dyn DataConnector>)
        })
    }

    fn prefix(&self) -> &'static str {
        PREFIX
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        &PARAMETERS
    }
}

impl std::fmt::Display for GoogleCloudStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{PREFIX}")
    }
}

impl ListingTableConnector for GoogleCloudStorage {
    fn object_versioning_type(&self) -> Option<ObjectVersionType> {
        // Not `Version`: without Object Versioning, a replaced generation answers 404, which a
        // refresh does not retry. A mismatched `ETag` answers 412, which it does.
        Some(ObjectVersionType::ETag)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_params(&self) -> &Parameters {
        &self.params
    }

    fn get_tokio_io_runtime(&self) -> Handle {
        self.tokio_io_runtime.clone()
    }

    fn get_object_store_url(
        &self,
        dataset: &DatasetSpec,
        url: Option<&str>,
    ) -> DataConnectorResult<Url> {
        let url = url.unwrap_or(dataset.from.as_str());

        let mut gcs_url =
            Url::parse(url)
                .boxed()
                .context(data_connector_api::InvalidConfigurationSnafu {
                    dataconnector: format!("{self}"),
                    message: format!("The specified URL is not valid: {url}. Ensure the URL is valid and try again. For details, visit: https://spiceai.org/docs/components/data-connectors/{PREFIX}#from"),
                    connector_component: ConnectorComponent::from(dataset)
                })?;

        let params = build_fragments(
            &self.params,
            vec![
                "service_account_path",
                "service_account_key",
                "application_default_credentials",
                "allow_http",
                "max_retries",
                "retry_timeout",
                "backoff_initial_duration",
                "backoff_max_duration",
                "backoff_base",
                "skip_signature",
                "client_timeout",
            ],
        );
        gcs_url.set_fragment(Some(&params));
        data_connector_api::listing::scope_dataset_store_url(
            &mut gcs_url,
            dataset,
            &self.to_string(),
        )?;
        Ok(gcs_url)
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
                // A timeout arrives in the same `Generic` variant as an authentication failure, so
                // it is classified first: the credential checks below key off which credentials
                // are configured, not off what failed, and would report a network timeout as a bad
                // service account.
                if let Some(message) = object_store_timeout_message(
                    source.as_ref(),
                    "GCS",
                    self.params.get("client_timeout").expose().ok(),
                    GCS_DOCS,
                ) {
                    return DataConnectorError::UnableToConnectInternal {
                        dataconnector: format!("{self}"),
                        connector_component: ConnectorComponent::from(dataset),
                        source: message.into(),
                    };
                }

                let credentials_can_explain =
                    credentials_can_explain(object_store_failure(source.as_ref()));
                let source = self.params.redact_error_source(source);
                let has_service_account_path = self
                    .params
                    .get("service_account_path")
                    .expose()
                    .ok()
                    .is_some();
                let has_service_account_key = self
                    .params
                    .get("service_account_key")
                    .expose()
                    .ok()
                    .is_some();
                let has_application_default_credentials = self
                    .params
                    .get("application_default_credentials")
                    .expose()
                    .ok()
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));

                if credentials_can_explain && (has_service_account_path || has_service_account_key)
                {
                    let err = Error::ServiceAccountAuthenticationFailed { source };
                    DataConnectorError::InvalidConfiguration {
                        dataconnector: format!("{self}"),
                        message: format!("{err}"),
                        connector_component: ConnectorComponent::from(dataset),
                        source: err.into(),
                    }
                } else if credentials_can_explain && has_application_default_credentials {
                    let err = Error::ApplicationDefaultCredentialsAuthenticationFailed { source };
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

/// The name used to identify this connector in configuration.
pub const CONNECTOR_NAME: &str = "gcs";

/// Returns a new instance of the `GoogleCloudStorage` connector factory.
#[must_use]
pub fn factory() -> Arc<dyn DataConnectorFactory> {
    GoogleCloudStorageFactory::new_arc()
}

// Self-register into `data-connector-api`'s linkme `DATA_CONNECTOR_REGISTRATIONS` slice. Any binary/tool that
// should see this connector must force-link the crate (`use connector_gcs as _;`) -- a plain
// Cargo dependency won't link the slice static. See `register_data_connector!` docs.
data_connector_api::register_data_connector!(
    register_gcs_connector,
    GCS_CONNECTOR_REGISTRATION,
    CONNECTOR_NAME,
    GoogleCloudStorageFactory
);

#[cfg(test)]
mod tests {
    use super::*;
    use app::AppBuilder;
    use object_store::client::{HttpError, HttpErrorKind};
    use runtime::builder::RuntimeBuilder;
    use runtime::component::dataset::Dataset;
    use runtime::component::dataset::builder::DatasetBuilder;
    use runtime_secrets::Secrets;
    use tokio::sync::RwLock;

    fn create_test_connector(params: Parameters) -> GoogleCloudStorage {
        GoogleCloudStorage {
            params,
            app: None,
            tokio_io_runtime: Handle::current(),
        }
    }

    /// Component parameters must be passed `gcs_`-prefixed and runtime parameters unprefixed —
    /// `Parameters::try_new` silently drops a key on the wrong side of that rule, which would
    /// leave a credential unset and quietly turn the tests below into no-ops.
    async fn create_test_parameters(params: Vec<(String, secrecy::SecretString)>) -> Parameters {
        Parameters::try_new(
            "gcs_test",
            params,
            PREFIX,
            Arc::new(RwLock::new(Secrets::new())),
            PARAMETERS.as_ref(),
        )
        .await
        .expect("valid GCS test parameters")
    }

    async fn create_test_dataset() -> Dataset {
        DatasetBuilder::try_new("gs://bucket/path/".to_string(), "test")
            .expect("dataset builder should be created")
            .with_app(Arc::new(AppBuilder::new("test").build()))
            .with_runtime(Arc::new(RuntimeBuilder::new().build().await))
            .build()
            .expect("dataset should be built")
    }

    /// `object_store` flattens a transport failure into `Error::Generic`, keeping the
    /// classification only as a typed `HttpError` in the source chain.
    fn generic_error(kind: HttpErrorKind) -> object_store::Error {
        object_store::Error::Generic {
            store: "GoogleCloudStorage",
            source: Box::new(HttpError::new(
                kind,
                std::io::Error::other("upstream transport failure"),
            )),
        }
    }

    /// A timed-out request arrives in the same `Generic` variant an authentication failure does,
    /// so classifying it by which credential is configured reports a working service account as
    /// broken and never names the parameter that resolves it (#12793).
    #[tokio::test]
    async fn a_timeout_is_not_reported_as_a_service_account_failure() {
        let params = create_test_parameters(vec![(
            "gcs_service_account_path".to_string(),
            "/etc/gcp/service-account.json".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset = create_test_dataset().await;

        let message = connector
            .handle_object_store_error(&dataset, generic_error(HttpErrorKind::Timeout))
            .to_string();

        assert!(
            message.contains("client_timeout"),
            "a timeout should point at client_timeout, got: {message}"
        );
        assert!(
            !message.contains("authentication failed"),
            "a timeout must not be reported as an authentication failure, got: {message}"
        );
    }

    /// Application default credentials are a separate branch and must lose to the timeout check
    /// for the same reason.
    #[tokio::test]
    async fn a_timeout_is_not_reported_against_application_default_credentials() {
        let params = create_test_parameters(vec![(
            "gcs_application_default_credentials".to_string(),
            "true".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset = create_test_dataset().await;

        let message = connector
            .handle_object_store_error(&dataset, generic_error(HttpErrorKind::Timeout))
            .to_string();

        assert!(
            message.contains("client_timeout") && !message.contains("authentication failed"),
            "a timeout with ADC configured must not be blamed on it, got: {message}"
        );
    }

    /// The timeout check must not swallow the classification it runs ahead of: a `Generic` error
    /// that is *not* a timeout is still reported against the configured credential.
    #[tokio::test]
    async fn a_non_timeout_error_still_reports_the_configured_auth_method() {
        let params = create_test_parameters(vec![(
            "gcs_service_account_path".to_string(),
            "/etc/gcp/service-account.json".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset = create_test_dataset().await;

        let message = connector
            .handle_object_store_error(&dataset, generic_error(HttpErrorKind::Decode))
            .to_string();

        assert!(
            message.contains("service account authentication failed"),
            "a non-timeout error should keep its auth classification, got: {message}"
        );
        assert!(
            !message.contains("client_timeout"),
            "a non-timeout error must not be reported as a timeout, got: {message}"
        );
    }

    /// The message names the number to raise, not just the parameter.
    #[tokio::test]
    async fn a_timeout_surfaces_the_configured_client_timeout() {
        let params = create_test_parameters(vec![(
            "client_timeout".to_string(),
            "120s".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset = create_test_dataset().await;

        let message = connector
            .handle_object_store_error(&dataset, generic_error(HttpErrorKind::Timeout))
            .to_string();

        assert!(
            message.contains("120s"),
            "the configured client_timeout should be surfaced, got: {message}"
        );
    }

    #[tokio::test]
    async fn handle_object_store_error_redacts_gcs_401_service_account_key() {
        const KEY: &str = concat!(
            r#"{"type":"service_account","private_key_id":"gcs-repro-key-id-0001","#,
            r#""private_key":"-----BEGIN PRIVATE KEY-----\nGCSREPROCANARY0001\n-----END PRIVATE KEY-----\n"}"#
        );
        let params = create_test_parameters(vec![(
            "gcs_service_account_key".to_string(),
            KEY.to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset = create_test_dataset().await;
        let body = format!(
            "Error performing GET https://storage.googleapis.com/bucket/path: \
             Client error with status 401 Unauthorized: \
             {{\"error\":{{\"code\":401,\"message\":\"Invalid Credentials\",\"status\":\"UNAUTHENTICATED\"}}}} \
             invalid jwt {KEY}"
        );
        let error = object_store::Error::Generic {
            store: "GCS",
            source: body.into(),
        };
        let message = connector
            .handle_object_store_error(&dataset, error)
            .to_string();
        assert!(
            !message.contains(KEY),
            "resolved GCS service account key leaked in dataset error: {message}"
        );
        assert!(
            !message.contains("GCSREPROCANARY0001"),
            "GCS private key canary leaked in dataset error: {message}"
        );
        assert!(
            message.contains("401")
                || message.contains("Unauthorized")
                || message.contains("authentication failed"),
            "redacted error should still name the GCS failure: {message}"
        );
    }
}
