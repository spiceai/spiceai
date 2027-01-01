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

use app::App;
use data_connector_api::ConnectorContext;
use data_connector_api::listing::{
    LISTING_TABLE_PARAMETERS, ListingTableConnector, ObjectStoreFailure, ObjectVersionType,
    build_fragments, object_store_failure, object_store_timeout_message,
};
use data_connector_api::parameters::{
    Validator,
    azure::{
        AzureAccountValidator, AzureAuthValidator, AzureEndpointValidator, AzureSasTokenNormalizer,
    },
};
use data_connector_api::{
    ConnectorComponent, ConnectorParams, DataConnector, DataConnectorError, DataConnectorFactory,
    DataConnectorResult,
};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::DataFusionError;
use runtime_component::dataset::DatasetSpec;
use runtime_object_store::build_azure_object_store;
use runtime_parameters::{ParameterSpec, Parameters};
use snafu::prelude::*;
use std::any::Any;
use std::clone::Clone;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::string::String;
use std::sync::{Arc, LazyLock};
use tokio::runtime::Handle;
use url::{Url, form_urlencoded};

static PREFIX: &str = "abfs";

const ABFS_DOCS: &str = "https://spiceai.org/docs/components/data-connectors/abfs";

const TOKEN_NOT_ISSUED: &str = "The token endpoint did not issue a token.";

const MSI_ENDPOINT_ADVICE: &str = "Verify that `abfs_msi_endpoint` is the URL of a managed identity endpoint and that it is available.";

static VALIDATORS: LazyLock<
    Vec<
        Box<
            dyn Validator<Error = data_connector_api::parameters::azure::Error>
                + Send
                + Sync
                + 'static,
        >,
    >,
> = LazyLock::new(|| {
    vec![
        Box::new(AzureSasTokenNormalizer),
        Box::new(AzureEndpointValidator),
        Box::new(AzureAccountValidator),
        Box::new(AzureAuthValidator),
    ]
});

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
        "Azure managed identity authentication failed. Are you sure you're running in an environment with a managed identity? {source} For details, visit: https://spiceai.org/docs/components/data-connectors/abfs#auth"
    ))]
    ManagedIdentityAuthenticationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Azure client credentials authentication failed. Verify your client_id, client_secret, and tenant_id are correct. {source} For details, visit: https://spiceai.org/docs/components/data-connectors/abfs#auth"
    ))]
    ClientCredentialsAuthenticationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Azure SAS token authentication failed. Verify your sas_string is valid and not expired. {source} For details, visit: https://spiceai.org/docs/components/data-connectors/abfs#auth"
    ))]
    SasAuthenticationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl AzureBlobFS {
    fn is_set(&self, parameter: &str) -> bool {
        self.params.get(parameter).expose().ok().is_some()
    }

    fn is_true(&self, parameter: &str) -> bool {
        self.params
            .get(parameter)
            .expose()
            .ok()
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    }

    /// What to check when Azure refuses a request, by the credentials the dataset sets.
    fn refused_advice(&self) -> &'static str {
        if self.is_true("skip_signature") {
            "The dataset sets `abfs_skip_signature`, so the request carried no credentials. Verify that the container allows public access, or configure credentials."
        } else if self.is_set("access_key") {
            "Verify that `abfs_access_key` is a current key of the storage account."
        } else if self.is_set("sas_string") {
            "Verify that `abfs_sas_string` has not expired and grants the read and list permissions."
        } else if self.is_set("bearer_token") {
            "Verify that `abfs_bearer_token` has not expired and that its user has the 'Storage Blob Data Reader' role."
        } else if self.is_set("client_id") {
            "Verify `abfs_client_id`, `abfs_client_secret` and `abfs_tenant_id`, and that the application has the 'Storage Blob Data Reader' role."
        } else if self.is_true("use_cli")
            || self.is_set("msi_endpoint")
            || self.is_set("federated_token_file")
        {
            "Verify that the identity has the 'Storage Blob Data Reader' role on the storage account."
        } else {
            "The dataset sets no credentials, so Spice used those of its environment. Verify that they have the 'Storage Blob Data Reader' role, or configure credentials."
        }
    }

    /// The message for a failure whose cause is known, or `None`.
    fn failure_message(&self, source: &(dyn std::error::Error + 'static)) -> Option<String> {
        // `object_store` asks for a token before it sends the request that needs one.
        let for_token = source
            .to_string()
            .contains("Error performing token request");
        let (problem, advice) = match object_store_failure(source) {
            // `object_store` gives a managed identity endpoint 1 s to accept a connection, whatever
            // `client_timeout` is.
            ObjectStoreFailure::TimedOut if for_token && self.is_set("msi_endpoint") => {
                (TOKEN_NOT_ISSUED, MSI_ENDPOINT_ADVICE)
            }
            ObjectStoreFailure::Unreachable
            | ObjectStoreFailure::Unavailable
            | ObjectStoreFailure::NotFound
                if for_token =>
            {
                (
                    TOKEN_NOT_ISSUED,
                    if self.is_set("msi_endpoint") {
                        MSI_ENDPOINT_ADVICE
                    } else {
                        "Verify the dataset's credentials, and that the network allows connections to the token endpoint."
                    },
                )
            }
            ObjectStoreFailure::TimedOut => {
                return object_store_timeout_message(
                    source,
                    "Azure",
                    self.params.get("client_timeout").expose().ok(),
                    ABFS_DOCS,
                );
            }
            ObjectStoreFailure::Unreachable => (
                "Azure did not answer.",
                "Verify `abfs_account` and `abfs_endpoint`, and that the network allows the connection.",
            ),
            ObjectStoreFailure::Unavailable => (
                "Azure Blob Storage cannot serve the request at the moment.",
                "If this continues, check the storage account's status and request limits.",
            ),
            ObjectStoreFailure::Refused => ("Azure refused the request.", self.refused_advice()),
            ObjectStoreFailure::NotFound => (
                "The container or file does not exist.",
                "Verify `from` and `abfs_account`.",
            ),
            ObjectStoreFailure::Other => return None,
        };
        Some(format!(
            "{problem} {advice} For details, visit: {ABFS_DOCS}. Cause: {}",
            self.params.redact_error_message(&source.to_string())
        ))
    }

    /// Builds each store the dataset reads once, which sends no request, so that settings no store
    /// accepts are refused here. A reload removes the table that the last accepted settings serve
    /// once the connector is created, and the stores the dataset reads are built after that.
    fn check_store_settings(&self, dataset: &DatasetSpec) -> DataConnectorResult<()> {
        self.check_store_of(dataset, dataset.from.as_str())?;
        let Some(schema_source) = dataset.params.get("schema_source_path") else {
            return Ok(());
        };
        let names_account = |url: &str| Url::parse(url).is_ok_and(|url| !url.username().is_empty());
        // The emulator has an account of its own.
        if !self.is_set("account")
            && !self.is_true("use_emulator")
            && names_account(&dataset.from)
            && !names_account(schema_source)
        {
            return Err(self.refused(
                dataset,
                "`schema_source_path` names no storage account. Set `abfs_account`, or write it as 'abfs://<container>@<account>.dfs.core.windows.net/<path>'.",
            ));
        }
        self.check_store_of(dataset, schema_source)
    }

    fn refused(&self, dataset: &DatasetSpec, cause: &str) -> DataConnectorError {
        DataConnectorError::InvalidConfigurationNoSource {
            dataconnector: format!("{self}"),
            message: format!(
                "{} Verify `from` and the dataset's `params`. For details, visit: {ABFS_DOCS}#params",
                self.params.redact_error_message(cause)
            ),
            connector_component: ConnectorComponent::from(dataset),
        }
    }

    fn check_store_of(&self, dataset: &DatasetSpec, from: &str) -> DataConnectorResult<()> {
        let mut url = self.get_object_store_url(dataset, Some(from))?;
        let settings: HashMap<String, String> =
            form_urlencoded::parse(url.fragment().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
        url.set_fragment(None);
        let refused = |cause: String| self.refused(dataset, &cause);
        if !matches!(
            Url::parse(from).as_ref().map(Url::scheme),
            Ok("abfs" | "abfss")
        ) {
            return Err(refused(format!(
                "'{from}' is not an 'abfs://' or 'abfss://' URL."
            )));
        }
        ListingTableUrl::parse(from).map_err(|error| refused(format!("{error}.")))?;
        url.set_scheme("abfss")
            .map_err(|()| refused(format!("'{from}' is not an Azure URL.")))?;
        build_azure_object_store(&url, &settings, self.tokio_io_runtime.clone())
            .map(|_| ())
            .map_err(|error| refused(format!("{error}.")))
    }

    fn unable_to_connect(&self, dataset: &DatasetSpec, message: String) -> DataConnectorError {
        DataConnectorError::UnableToConnectInternal {
            dataconnector: format!("{self}"),
            connector_component: ConnectorComponent::from(dataset),
            source: message.into(),
        }
    }
}

pub struct AzureBlobFS {
    params: Parameters,
    app: Option<Arc<App>>,
    tokio_io_runtime: Handle,
}

impl std::fmt::Debug for AzureBlobFS {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AzureBlobFS(params: {:?})", self.params)
    }
}

#[derive(Default, Clone)]
pub struct AzureBlobFSFactory {}

impl AzureBlobFSFactory {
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
        ParameterSpec::component("account")
            .description("Azure Storage account name.")
            .secret(),
        ParameterSpec::component("container_name")
            .description("Azure Storage container name.")
            .secret(),
        ParameterSpec::component("access_key")
            .description("Azure Storage account access key.")
            .secret(),
        ParameterSpec::component("bearer_token")
            .description("Bearer token to use in Azure requests.")
            .secret(),
        ParameterSpec::component("client_id")
            .description("Azure client ID.")
            .secret(),
        ParameterSpec::component("client_secret")
            .description("Azure client secret.")
            .secret(),
        ParameterSpec::component("tenant_id")
            .description("Azure tenant ID.")
            .secret(),
        ParameterSpec::component("sas_string")
            .description("Azure SAS string.")
            .secret(),
        ParameterSpec::component("endpoint")
            .description("Azure Storage endpoint.")
            .secret(),
        ParameterSpec::component("use_emulator")
            .description("Use the Azure Storage emulator.")
            .is_boolean()
            .default("false"),
        ParameterSpec::component("use_fabric_endpoint")
            .description("Use the Azure Storage fabric endpoint.")
            .is_boolean()
            .default("false"),
        ParameterSpec::runtime("allow_http")
            .description("Allow insecure HTTP connections.")
            .is_boolean()
            .default("false"),
        ParameterSpec::component("authority_host")
            .description("Sets an alternative authority host."),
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
        ParameterSpec::component("proxy_url")
            .description("Proxy URL to use when connecting"),
        ParameterSpec::component("proxy_ca_certificate")
            .description("CA certificate for the proxy.")
            .secret(),
        ParameterSpec::component("proxy_excludes")
            .description("Set list of hosts to exclude from proxy connections"),
        ParameterSpec::component("msi_endpoint")
            .description("Sets the endpoint for acquiring managed identity tokens.")
            .secret(),
        ParameterSpec::component("federated_token_file")
            .description("Sets a file path for acquiring Azure federated identity token in Kubernetes"),
        ParameterSpec::component("use_cli")
            .is_boolean()
            .description("Set if the Azure CLI should be used for acquiring access tokens."),
        ParameterSpec::component("skip_signature")
            .description("Skip fetching credentials and skip signing requests. Used for interacting with public containers.")
            .is_boolean(),
        ParameterSpec::component("disable_tagging")
            .description("Ignore any tags provided to put_opts")
            .is_boolean(),
        ParameterSpec::runtime("client_timeout")
            .description("The timeout setting for Azure client."),
        ParameterSpec::component("versioning")
            .description("Enables Azure blob versioning support when set to 'enabled'. Defaults to 'disabled'.")
            .default("disabled"),
    ]);
    all_parameters.extend_from_slice(LISTING_TABLE_PARAMETERS);
    all_parameters
});

impl DataConnectorFactory for AzureBlobFSFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        mut params: ConnectorParams,
        context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = data_connector_api::NewDataConnectorResult> + Send + 'a>> {
        // Validate versioning parameter early
        if let Some(versioning) = params.parameters.get("versioning").expose().ok()
            && !matches!(versioning, "enabled" | "disabled")
        {
            tracing::warn!(
                "Invalid Azure versioning setting '{versioning}'. Defaulting to 'disabled'."
            );
            params
                .parameters
                .insert("versioning".to_string(), "disabled".to_string().into());
        }

        Box::pin(async move {
            // Run all validators
            for validator in VALIDATORS.iter() {
                validator.validate(&mut params).await?;
            }

            let app = Some(context.app());
            let azure = AzureBlobFS {
                params: params.parameters,
                app,
                tokio_io_runtime: params.io_runtime,
            };
            if let ConnectorComponent::Dataset(dataset) = &params.component {
                azure.check_store_settings(dataset)?;
            }
            Ok(Arc::new(azure) as Arc<dyn DataConnector>)
        })
    }

    fn prefix(&self) -> &'static str {
        PREFIX
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        &PARAMETERS
    }
}

impl std::fmt::Display for AzureBlobFS {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{PREFIX}")
    }
}

impl ListingTableConnector for AzureBlobFS {
    fn object_versioning_type(&self) -> Option<ObjectVersionType> {
        if self.params.get("versioning").expose().ok() != Some("enabled") {
            return None;
        }

        Some(ObjectVersionType::Version)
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

        let mut azure_url =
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
                "account",
                "container_name",
                "access_key",
                "bearer_token",
                "client_id",
                "client_secret",
                "tenant_id",
                "sas_string",
                "endpoint",
                "use_emulator",
                "use_fabric_endpoint",
                "allow_http",
                "authority_host",
                "max_retries",
                "retry_timeout",
                "backoff_initial_duration",
                "backoff_max_duration",
                "backoff_base",
                "proxy_url",
                "proxy_ca_certificate",
                "proxy_excludes",
                "msi_endpoint",
                "federated_token_file",
                "use_cli",
                "skip_signature",
                "disable_tagging",
                "client_timeout",
            ],
        );
        azure_url.set_fragment(Some(&params));
        data_connector_api::listing::scope_dataset_store_url(
            &mut azure_url,
            dataset,
            &self.to_string(),
        )?;
        Ok(azure_url)
    }

    fn get_app(&self) -> Option<Arc<App>> {
        self.app.clone()
    }

    fn handle_listing_error(
        &self,
        dataset: &DatasetSpec,
        error: DataFusionError,
    ) -> DataConnectorError {
        if let DataFusionError::ObjectStore(error) = &error
            && let Some(message) = self.failure_message(error.as_ref())
        {
            return self.unable_to_connect(dataset, message);
        }
        DataConnectorError::UnableToConnectInternal {
            dataconnector: format!("{self}"),
            connector_component: ConnectorComponent::from(dataset),
            source: self.params.redact_error_source(error.into()),
        }
    }

    fn handle_object_store_error(
        &self,
        dataset: &DatasetSpec,
        error: object_store::Error,
    ) -> DataConnectorError {
        // A failure with a known cause comes first: the checks below key off which credentials
        // are configured, not off what failed, and their error is permanent.
        if let Some(message) = self.failure_message(&error) {
            return self.unable_to_connect(dataset, message);
        }

        let object_store::Error::Generic { source, .. } = error else {
            return DataConnectorError::UnableToConnectInternal {
                dataconnector: format!("{self}"),
                connector_component: ConnectorComponent::from(dataset),
                source: self.params.redact_error_source(error.into()),
            };
        };

        let source = self.params.redact_error_source(source);
        let err = if self.is_set("msi_endpoint") || self.is_true("use_cli") {
            Error::ManagedIdentityAuthenticationFailed { source }
        } else if self.is_set("client_id") {
            Error::ClientCredentialsAuthenticationFailed { source }
        } else if self.is_set("sas_string") {
            Error::SasAuthenticationFailed { source }
        } else {
            return DataConnectorError::UnableToConnectInternal {
                dataconnector: format!("{self}"),
                connector_component: ConnectorComponent::from(dataset),
                source,
            };
        };
        DataConnectorError::InvalidConfiguration {
            dataconnector: format!("{self}"),
            message: format!("{err}"),
            connector_component: ConnectorComponent::from(dataset),
            source: err.into(),
        }
    }
}

/// The name used to identify this connector in configuration.
pub const CONNECTOR_NAME: &str = "abfs";

/// Returns a new instance of the `AzureBlobFS` connector factory.
#[must_use]
pub fn factory() -> Arc<dyn DataConnectorFactory> {
    AzureBlobFSFactory::new_arc()
}

// Self-register into `data-connector-api`'s linkme `DATA_CONNECTOR_REGISTRATIONS` slice. Any binary/tool that
// should see this connector must force-link the crate (`use connector_abfs as _;`) -- a plain
// Cargo dependency won't link the slice static. See `register_data_connector!` docs.
data_connector_api::register_data_connector!(
    register_abfs_connector,
    ABFS_CONNECTOR_REGISTRATION,
    CONNECTOR_NAME,
    AzureBlobFSFactory
);

#[cfg(test)]
mod tests {
    use super::*;
    use app::AppBuilder;
    use datafusion::common::TableReference;
    use object_store::client::{HttpError, HttpErrorKind};
    use runtime::builder::RuntimeBuilder;
    use runtime::component::dataset::Dataset;
    use runtime::component::dataset::builder::DatasetBuilder;
    use runtime_secrets::Secrets;
    use tokio::sync::RwLock;

    fn create_test_connector(params: Parameters) -> AzureBlobFS {
        AzureBlobFS {
            params,
            app: None,
            tokio_io_runtime: Handle::current(),
        }
    }

    /// Component parameters must be passed `abfs_`-prefixed and runtime parameters unprefixed —
    /// `Parameters::try_new` silently drops a key on the wrong side of that rule, which would
    /// leave a credential unset and quietly turn the tests below into no-ops.
    async fn create_test_parameters(params: Vec<(String, secrecy::SecretString)>) -> Parameters {
        Parameters::try_new(
            "abfs_test",
            params,
            PREFIX,
            Arc::new(RwLock::new(Secrets::new())),
            PARAMETERS.as_ref(),
        )
        .await
        .expect("valid ABFS test parameters")
    }

    async fn create_test_dataset() -> Dataset {
        DatasetBuilder::try_new("abfs://container/path/".to_string(), "test")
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
            store: "MicrosoftAzure",
            source: Box::new(HttpError::new(
                kind,
                std::io::Error::other("upstream transport failure"),
            )),
        }
    }

    /// A timed-out request arrives in the same `Generic` variant an authentication failure does,
    /// so classifying it by which credential is configured reports a working `client_id` as
    /// broken and never names the parameter that resolves it (#12793).
    #[tokio::test]
    async fn a_timeout_is_not_reported_as_a_client_credentials_failure() {
        let params = create_test_parameters(vec![(
            "abfs_client_id".to_string(),
            "00000000-0000-0000-0000-000000000000".to_string().into(),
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

    /// The same holds for the SAS and managed-identity branches: every credential the connector
    /// keys off must lose to the timeout check, not just the first one.
    #[tokio::test]
    async fn a_timeout_is_not_reported_against_any_configured_credential() {
        for credential in ["abfs_sas_string", "abfs_msi_endpoint"] {
            let params =
                create_test_parameters(vec![(credential.to_string(), "value".to_string().into())])
                    .await;
            let connector = create_test_connector(params);
            let dataset = create_test_dataset().await;

            let message = connector
                .handle_object_store_error(&dataset, generic_error(HttpErrorKind::Timeout))
                .to_string();

            assert!(
                message.contains("client_timeout") && !message.contains("authentication failed"),
                "a timeout with {credential} configured must not be blamed on it, got: {message}"
            );
        }
    }

    /// The timeout check must not swallow the classification it runs ahead of: a `Generic` error
    /// that is *not* a timeout is still reported against the configured credential.
    #[tokio::test]
    async fn a_non_timeout_error_still_reports_the_configured_auth_method() {
        let params = create_test_parameters(vec![(
            "abfs_client_id".to_string(),
            "00000000-0000-0000-0000-000000000000".to_string().into(),
        )])
        .await;
        let connector = create_test_connector(params);
        let dataset = create_test_dataset().await;

        let message = connector
            .handle_object_store_error(&dataset, generic_error(HttpErrorKind::Decode))
            .to_string();

        assert!(
            message.contains("client credentials authentication failed"),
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

    /// Every request Azure can fail, as the text and the retry decision the dataset gets.
    /// `source` is `object_store`'s own wording; `object_store_failure` is tested against the crate.
    #[tokio::test]
    async fn a_failure_names_its_cause_and_stays_retriable() {
        let refused = "Error performing GET REDACTED in 1ms - Server returned non-2xx status code: 403 Forbidden: ";
        let busy = "Error performing HEAD REDACTED in 1ms - Server returned non-2xx status code: 503 Service Unavailable: ";
        let missing = "Error performing GET REDACTED in 1ms - Server returned non-2xx status code: 404 Not Found: ";
        let token_missing = "Error performing token request: Error performing GET REDACTED in 1ms - Server returned non-2xx status code: 404 Not Found: ";
        let token_busy = "Error performing token request: Error performing POST REDACTED in 1ms - Server returned non-2xx status code: 503 Service Unavailable: ";
        for (parameter, value, source, expected) in [
            (
                "abfs_sas_string",
                "sv=1&sig=c2ln",
                refused,
                "Verify that `abfs_sas_string` has not expired",
            ),
            (
                "abfs_access_key",
                "a2V5",
                refused,
                "Verify that `abfs_access_key` is a current key",
            ),
            (
                "abfs_bearer_token",
                "token",
                refused,
                "Verify that `abfs_bearer_token` has not expired",
            ),
            (
                "abfs_client_id",
                "id",
                refused,
                "Verify `abfs_client_id`, `abfs_client_secret` and `abfs_tenant_id`",
            ),
            (
                "abfs_use_cli",
                "true",
                refused,
                "Verify that the identity has the 'Storage Blob Data Reader' role",
            ),
            (
                "abfs_skip_signature",
                "true",
                refused,
                "The dataset sets `abfs_skip_signature`",
            ),
            (
                "abfs_account",
                "account",
                refused,
                "The dataset sets no credentials",
            ),
            (
                "abfs_sas_string",
                "sv=1&sig=c2ln",
                busy,
                "Azure Blob Storage cannot serve the request at the moment.",
            ),
            (
                "abfs_client_id",
                "id",
                busy,
                "Azure Blob Storage cannot serve the request at the moment.",
            ),
            (
                "abfs_sas_string",
                "sv=1&sig=c2ln",
                missing,
                "The container or file does not exist.",
            ),
            (
                "abfs_msi_endpoint",
                "http://169.254.169.254/token",
                token_missing,
                "The token endpoint did not issue a token. Verify that `abfs_msi_endpoint` is the URL",
            ),
            (
                "abfs_client_id",
                "id",
                token_busy,
                "The token endpoint did not issue a token. Verify the dataset's credentials",
            ),
        ] {
            let params =
                create_test_parameters(vec![(parameter.to_string(), value.to_string().into())])
                    .await;
            let connector = create_test_connector(params);
            let dataset = create_test_dataset().await;
            let error = || object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: source.into(),
            };
            for result in [
                connector.handle_object_store_error(&dataset, error()),
                connector.handle_listing_error(
                    &dataset,
                    DataFusionError::ObjectStore(Box::new(error())),
                ),
            ] {
                let message = result.to_string();
                assert!(message.contains(expected), "{parameter}: {message}");
                assert!(
                    message.contains(source.trim_end()),
                    "{parameter}: {message}"
                );
                assert!(
                    !message.contains("authentication failed"),
                    "{parameter}: {message}"
                );
                assert!(result.is_retriable(), "{parameter}: {message}");
            }
        }
    }

    #[tokio::test]
    async fn settings_that_no_store_accepts_are_refused_for_good() {
        for (from, parameter, value, refusal) in [
            (
                "abfs://container/path/",
                "client_timeout",
                "soon",
                Some("Unable to parse timeout: soon"),
            ),
            (
                "abfs://container@account.unknown-host.example/path/",
                "client_timeout",
                "5s",
                Some("account.unknown-host.example"),
            ),
            (
                "abfs://container@account.dfs.core.windows.net/path//2026/",
                "client_timeout",
                "5s",
                Some("empty path segment"),
            ),
            (
                "abfs://container@account.dfs.core.windows.net/path/",
                "client_timeout",
                "5s",
                None,
            ),
            (
                "abfs://container@account.dfs.core.windows.net/a b/50%25/*.csv",
                "client_timeout",
                "5s",
                None,
            ),
            ("abfs://container/path/", "client_timeout", "5s", None),
        ] {
            let mut settings = vec![(parameter.to_string(), value.to_string().into())];
            if !from.contains('@') {
                settings.push(("abfs_account".to_string(), "account".to_string().into()));
            }
            let connector = create_test_connector(create_test_parameters(settings).await);
            let dataset = DatasetSpec::new(from, TableReference::bare("orders"));
            match (connector.check_store_settings(&dataset), refusal) {
                (Ok(()), None) => {}
                (Err(error), Some(refusal)) => {
                    assert!(error.to_string().contains(refusal), "{from}: {error}");
                    assert!(!error.is_retriable(), "{from}: {error}");
                }
                (result, _) => panic!("{from} with {value}: {result:?}"),
            }
        }
    }

    /// `object_store` gives a managed identity endpoint 1 s to accept a connection, so a longer
    /// `client_timeout` would not help.
    #[tokio::test]
    async fn a_managed_identity_timeout_names_the_endpoint() {
        #[derive(Debug, Snafu)]
        #[snafu(display("Error performing token request: {source}"))]
        struct TokenRequest {
            source: HttpError,
        }
        let params = create_test_parameters(vec![
            (
                "abfs_msi_endpoint".to_string(),
                "http://10.0.0.1/token".to_string().into(),
            ),
            ("client_timeout".to_string(), "25s".to_string().into()),
        ])
        .await;
        let dataset = DatasetSpec::new("abfs://container/path/", TableReference::bare("orders"));
        let error = create_test_connector(params).handle_object_store_error(
            &dataset,
            object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: Box::new(TokenRequest {
                    source: HttpError::new(
                        HttpErrorKind::Timeout,
                        std::io::Error::other("connection timed out"),
                    ),
                }),
            },
        );
        let message = error.to_string();
        assert!(
            message.contains("Verify that `abfs_msi_endpoint`"),
            "{message}"
        );
        assert!(!message.contains("client_timeout"), "{message}");
        assert!(error.is_retriable(), "{message}");
    }

    #[tokio::test]
    async fn a_schema_source_names_its_own_account_and_an_azure_scheme() {
        let connector = create_test_connector(create_test_parameters(Vec::new()).await);
        let mut dataset = DatasetSpec::new(
            "abfs://container@account.dfs.core.windows.net/path/",
            TableReference::bare("orders"),
        );
        for (schema_source, accepted) in [
            (
                "abfs://container@account.dfs.core.windows.net/path/a.csv",
                true,
            ),
            ("abfs://container/path/a.csv", false),
            (
                "abfsss://container@account.dfs.core.windows.net/path/a.csv",
                false,
            ),
        ] {
            dataset
                .params
                .insert("schema_source_path".to_string(), schema_source.to_string());
            let checked = connector.check_store_settings(&dataset);
            assert_eq!(checked.is_ok(), accepted, "{schema_source}: {checked:?}");
        }

        let emulator = create_test_connector(
            create_test_parameters(vec![(
                "abfs_use_emulator".to_string(),
                "true".to_string().into(),
            )])
            .await,
        );
        dataset.params.insert(
            "schema_source_path".to_string(),
            "abfs://container/path/a.csv".to_string(),
        );
        emulator
            .check_store_settings(&dataset)
            .expect("the emulator has an account of its own");
    }
}
