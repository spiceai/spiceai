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

//! Spark Connect data connector for Spice.ai runtime.
//!
//! This crate provides the Spark Connect connector implementation, allowing
//! Spice.ai to connect to Apache Spark clusters as data sources.
//!
//! This connector is extracted from the runtime crate to enable faster
//! incremental builds - changes to this connector only require rebuilding
//! this crate, not the entire runtime.

use async_trait::async_trait;
use data_components::Read;
use data_components::spark_connect::SparkConnect;
use data_connector_api::ConnectorContext;
use data_connector_api::{
    ConnectorComponent, ConnectorParams, DataConnector, DataConnectorError, DataConnectorFactory,
    DataConnectorResult,
};
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use runtime_component::dataset::DatasetSpec;
use runtime_parameters::{ParameterSpec, Parameters};
use snafu::prelude::*;
use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "The `spark_remote` parameter is required. Set it to the address of a Spark Connect server, such as 'sc://<host>:15002'. See: https://spiceai.org/docs/components/data-connectors/spark"
    ))]
    MissingSparkRemote,

    // The value can hold a token, so the message must not quote it.
    #[snafu(display(
        "The `spark_remote` parameter is invalid. {source} See: https://spiceai.org/docs/components/data-connectors/spark"
    ))]
    InvalidEndpoint {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("{source}"))]
    UnableToConstructSparkConnect {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Spark Connect data connector.
pub struct Spark {
    read_provider: Arc<dyn Read>,
}

impl std::fmt::Debug for Spark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Spark").finish_non_exhaustive()
    }
}

impl Spark {
    async fn new(params: Parameters) -> Result<Self> {
        let conn = params.get("remote").expose().ok();
        let Some(conn) = conn else {
            return MissingSparkRemoteSnafu.fail();
        };
        SparkConnect::validate_connection_string(conn).context(InvalidEndpointSnafu)?;
        let spark = SparkConnect::from_connection(conn)
            .await
            .context(UnableToConstructSparkConnectSnafu)?;
        Ok(Self {
            read_provider: Arc::new(spark),
        })
    }
}

/// Factory for creating Spark connector instances.
#[derive(Default, Copy, Clone)]
pub struct SparkFactory {}

impl SparkFactory {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

const PARAMETERS: &[ParameterSpec] = &[ParameterSpec::component("remote").secret().required()];

impl DataConnectorFactory for SparkFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        _context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = data_connector_api::NewDataConnectorResult> + Send + 'a>> {
        Box::pin(async move {
            match Spark::new(params.parameters).await {
                Ok(spark_connector) => Ok(Arc::new(spark_connector) as Arc<dyn DataConnector>),
                Err(e) => match e {
                    Error::MissingSparkRemote | Error::InvalidEndpoint { source: _ } => {
                        Err(DataConnectorError::InvalidConfiguration {
                            dataconnector: "spark".to_string(),
                            connector_component: params.component.clone(),
                            message: e.to_string(),
                            source: e.into(),
                        }
                        .into())
                    }
                    Error::UnableToConstructSparkConnect { source } => {
                        Err(DataConnectorError::UnableToConnectInternal {
                            dataconnector: "spark".to_string(),
                            connector_component: params.component.clone(),
                            source,
                        }
                        .into())
                    }
                },
            }
        })
    }

    fn prefix(&self) -> &'static str {
        "spark"
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        PARAMETERS
    }
}

/// The name used to identify this connector in configuration.
pub const CONNECTOR_NAME: &str = "spark";

/// Returns a new instance of the `Spark` connector factory.
#[must_use]
pub fn factory() -> Arc<dyn DataConnectorFactory> {
    SparkFactory::new_arc()
}

#[derive(Debug, Snafu)]
enum ReadProviderError {
    #[snafu(display("Unable to get read provider for {dataconnector}: {source}"))]
    UnableToGetReadProvider {
        dataconnector: &'static str,
        connector_component: ConnectorComponent,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl From<ReadProviderError> for DataConnectorError {
    fn from(err: ReadProviderError) -> Self {
        match err {
            ReadProviderError::UnableToGetReadProvider {
                dataconnector,
                connector_component,
                source,
            } => DataConnectorError::UnableToGetReadProvider {
                dataconnector: dataconnector.to_string(),
                connector_component,
                source,
            },
        }
    }
}

#[async_trait]
impl DataConnector for Spark {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        _context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        let table_reference = TableReference::from(dataset.path());
        Ok(self
            .read_provider
            .table_provider(table_reference)
            .await
            .context(UnableToGetReadProviderSnafu {
                dataconnector: "spark",
                connector_component: ConnectorComponent::from(dataset),
            })?)
    }
}

// Self-register into `data-connector-api`'s linkme `DATA_CONNECTOR_REGISTRATIONS` slice. Any binary/tool that
// should see this connector must force-link the crate (`use connector_spark as _;`) -- a plain
// Cargo dependency won't link the slice static. See `register_data_connector!` docs.
data_connector_api::register_data_connector!(
    register_spark_connector,
    SPARK_CONNECTOR_REGISTRATION,
    CONNECTOR_NAME,
    SparkFactory
);

#[cfg(test)]
mod tests {
    use super::*;

    async fn error_for(remote: &str) -> String {
        let params = Parameters::new(
            vec![("remote".to_string(), remote.to_string().into())],
            "spark",
            PARAMETERS,
        );
        Spark::new(params)
            .await
            .expect_err("the address cannot be read")
            .to_string()
    }

    #[tokio::test]
    async fn an_unreadable_address_is_named_and_not_quoted() {
        for remote in [
            "https://h.example:15002/;token=canary-token",
            "sc://h.example/;token=canary-token",
            "h.example;token=canary-token",
        ] {
            let message = error_for(remote).await;
            assert!(!message.contains("canary-token"), "{message}");
            assert!(!message.contains("h.example"), "{message}");
            assert!(
                message.starts_with("The `spark_remote` parameter is invalid. "),
                "{message}"
            );
        }
    }
}
