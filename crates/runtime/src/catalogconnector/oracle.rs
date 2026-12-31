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

//! Oracle catalog connector.
//!
//! Connects to an Oracle database and provides schema/table
//! discovery via Oracle dictionary view queries.

use super::{CatalogConnector, ConnectorComponent, ParameterSpec};
use crate::{
    Runtime,
    component::catalog::{Catalog, table_selector},
    dataconnector::parameters::ConnectorParams,
};
use async_trait::async_trait;
use data_components::RefreshableCatalogProvider;
use data_components::oracle::connection::{
    OracleConnectionParams, OracleDirectConnectionParamsBuilder,
};
use data_components::oracle::provider::OracleCatalogProvider;
use data_components::oracle::wallet;
use runtime_parameters::Parameters;
use snafu::IntoError;
use snafu::prelude::*;
use std::any::Any;
use std::sync::Arc;

pub const PREFIX: &str = "oracle";
const DEFAULT_WALLET_PATH: &str = ".oracle";

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Missing required parameter: '{parameter}'. Specify a value."))]
    MissingParameter { parameter: String },

    #[snafu(display("Invalid port value: {port}"))]
    FailedToParsePort { port: String },

    #[snafu(display("Failed to create Oracle wallet directory: {path}. {source}"))]
    FailedToCreateWalletDirectory {
        path: String,
        source: std::io::Error,
    },

    #[snafu(display("Failed to decode Oracle wallet certificate from base64. {source}"))]
    FailedToDecodeWalletCert { source: base64::DecodeError },

    #[snafu(display("Failed to write Oracle wallet certificate file: {path}. {source}"))]
    FailedToWriteWalletFile {
        path: String,
        source: std::io::Error,
    },
}

pub const PARAMETERS: &[ParameterSpec] = &[
    ParameterSpec::component("connection_string")
        .secret()
        .description("The Oracle connection string."),
    ParameterSpec::component("username")
        .secret()
        .description("The Oracle username for authentication."),
    ParameterSpec::component("password")
        .secret()
        .description("The Oracle password for authentication."),
    ParameterSpec::component("host").description("The Oracle host address."),
    ParameterSpec::component("port").description("The Oracle port number."),
    ParameterSpec::component("service_name").description("The Oracle service name."),
    ParameterSpec::component("wallet_sso_cert")
        .secret()
        .description("Path to Oracle wallet certificate file or wallet directory."),
    ParameterSpec::component("wallet")
        .secret()
        .description("Path to Oracle wallet directory for mTLS connections."),
];

/// A catalog connector for Oracle, providing access to schemas and tables
/// within an Oracle database.
#[derive(Clone)]
pub struct OracleCatalog {
    params: ConnectorParams,
}

impl OracleCatalog {
    #[must_use]
    pub fn new_connector(params: ConnectorParams) -> Arc<dyn CatalogConnector> {
        Arc::new(Self { params })
    }

    fn build_connection_params(
        params: &Parameters,
    ) -> std::result::Result<OracleConnectionParams, Error> {
        let username = params
            .get("username")
            .expose()
            .ok_or_else(|p| MissingParameterSnafu { parameter: p.0 }.build())?;

        let password = params
            .get("password")
            .expose()
            .ok_or_else(|p| MissingParameterSnafu { parameter: p.0 }.build())?;

        if let Some(connection_string) = params.get("connection_string").expose().ok() {
            return Ok(OracleConnectionParams::new(
                username,
                password,
                connection_string,
            ));
        }

        let host = params
            .get("host")
            .expose()
            .ok_or_else(|p| MissingParameterSnafu { parameter: p.0 }.build())?;

        let mut builder = OracleDirectConnectionParamsBuilder::new(host, username, password);

        if let Some(port_str) = params.get("port").expose().ok() {
            let port = port_str.parse::<u16>().map_err(|_| {
                FailedToParsePortSnafu {
                    port: port_str.to_string(),
                }
                .build()
            })?;
            builder.port(port);
        }

        if let Some(service_name) = params.get("service_name").expose().ok() {
            builder.service_name(service_name);
        }

        Ok(builder.build())
    }

    /// Writes the decoded `cwallet.sso` certificate to the wallet path. Every
    /// catalog writes its own: one component's invalid certificate never fails
    /// another, and a corrected certificate is written on the next load.
    fn save_wallet_cert(
        cert_base64_str: &str,
        wallet_path: &str,
    ) -> std::result::Result<(), Error> {
        wallet::write_wallet_certificate(cert_base64_str, wallet_path).map_err(Error::from)
    }
}

impl From<wallet::Error> for Error {
    fn from(error: wallet::Error) -> Self {
        match error {
            wallet::Error::DecodeCertificate { source } => {
                FailedToDecodeWalletCertSnafu.into_error(source)
            }
            wallet::Error::CreateDirectory { path, source } => {
                FailedToCreateWalletDirectorySnafu { path }.into_error(source)
            }
            wallet::Error::WriteFile { path, source } => {
                FailedToWriteWalletFileSnafu { path }.into_error(source)
            }
        }
    }
}

#[async_trait]
impl CatalogConnector for OracleCatalog {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn writes_unsupported(&self, catalog: &Catalog) -> Option<String> {
        Some(super::connector_only_reads(catalog))
    }

    fn parameters(&self) -> Option<&Parameters> {
        Some(&self.params.parameters)
    }

    async fn refreshable_catalog_provider(
        self: Arc<Self>,
        _runtime: Arc<Runtime>,
        catalog: &Catalog,
    ) -> super::Result<Arc<dyn RefreshableCatalogProvider>> {
        let connector_component = ConnectorComponent::from(catalog);

        let conn_params = Self::build_connection_params(&self.params.parameters).map_err(|e| {
            super::Error::UnableToGetCatalogProvider {
                connector: PREFIX.to_string(),
                connector_component: connector_component.clone(),
                source: Box::new(e),
            }
        })?;

        let mut wallet_path_opt = self.params.parameters.get("wallet").expose().ok();

        if let Some(wallet_sso_cert) = self.params.parameters.get("wallet_sso_cert").expose().ok() {
            let wallet_path = wallet_path_opt.unwrap_or(DEFAULT_WALLET_PATH);
            Self::save_wallet_cert(wallet_sso_cert, wallet_path).map_err(|e| {
                super::Error::UnableToGetCatalogProvider {
                    connector: PREFIX.to_string(),
                    connector_component: connector_component.clone(),
                    source: Box::new(e),
                }
            })?;
            wallet_path_opt = Some(wallet_path);
        }

        let pool = data_components::oracle::connection::connect(&conn_params, wallet_path_opt)
            .await
            .map_err(|e| super::Error::UnableToGetCatalogProvider {
                connector: PREFIX.to_string(),
                connector_component: connector_component.clone(),
                source: Box::new(e),
            })?;

        let pool = Arc::new(pool);

        let catalog_provider = Arc::new(OracleCatalogProvider::new(
            catalog.name.clone(),
            pool,
            table_selector(catalog),
        ));

        catalog_provider
            .refresh()
            .await
            .map_err(|e| super::Error::UnableToGetCatalogProvider {
                connector: PREFIX.to_string(),
                connector_component,
                source: e,
            })?;

        Ok(catalog_provider as Arc<dyn RefreshableCatalogProvider>)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use secrecy::SecretString;

    fn make_params(pairs: Vec<(&str, &str)>) -> Parameters {
        Parameters::new(
            pairs
                .into_iter()
                .map(|(k, v)| (k.to_string(), SecretString::from(v.to_string())))
                .collect(),
            PREFIX,
            PARAMETERS,
        )
    }

    #[test]
    fn test_build_connection_params_from_connection_string() {
        let params = make_params(vec![
            ("username", "admin"),
            ("password", "pass"),
            ("connection_string", "//myhost:1521/ORCLPDB1"),
        ]);
        let conn =
            OracleCatalog::build_connection_params(&params).expect("should build from conn str");
        assert_eq!(conn.connect_string, "//myhost:1521/ORCLPDB1");
        assert_eq!(conn.username, "admin");
        assert_eq!(conn.password, "pass");
    }

    #[test]
    fn test_build_connection_params_from_individual_params() {
        let params = make_params(vec![
            ("username", "admin"),
            ("password", "pass"),
            ("host", "myhost"),
            ("port", "1521"),
            ("service_name", "ORCLPDB1"),
        ]);
        let conn = OracleCatalog::build_connection_params(&params)
            .expect("should build from individual params");
        assert_eq!(conn.connect_string, "//myhost:1521/ORCLPDB1");
    }

    #[test]
    fn test_build_connection_params_defaults() {
        let params = make_params(vec![
            ("username", "admin"),
            ("password", "pass"),
            ("host", "myhost"),
        ]);
        let conn =
            OracleCatalog::build_connection_params(&params).expect("should build with defaults");
        // Default port 1521, default service XEPDB1
        assert_eq!(conn.connect_string, "//myhost:1521/XEPDB1");
    }

    fn expect_missing_parameter(params: &Parameters, expected: &str) {
        let err = OracleCatalog::build_connection_params(params)
            .expect_err("build_connection_params should fail when a required parameter is absent");
        assert!(
            matches!(&err, Error::MissingParameter { parameter } if parameter == expected),
            "expected MissingParameter for '{expected}', got {err:?}"
        );
        assert_eq!(
            err.to_string(),
            format!("Missing required parameter: '{expected}'. Specify a value.")
        );
    }

    #[test]
    fn test_build_connection_params_missing_username() {
        let params = make_params(vec![("password", "pass"), ("host", "myhost")]);
        expect_missing_parameter(&params, "oracle_username");
    }

    #[test]
    fn test_build_connection_params_missing_password() {
        let params = make_params(vec![("username", "admin"), ("host", "myhost")]);
        expect_missing_parameter(&params, "oracle_password");
    }

    #[test]
    fn test_build_connection_params_missing_host() {
        let params = make_params(vec![("username", "admin"), ("password", "pass")]);
        expect_missing_parameter(&params, "oracle_host");
    }

    #[test]
    fn test_build_connection_params_invalid_port() {
        let params = make_params(vec![
            ("username", "admin"),
            ("password", "pass"),
            ("host", "myhost"),
            ("port", "not_a_number"),
        ]);
        let err = OracleCatalog::build_connection_params(&params)
            .expect_err("should fail with invalid port");
        assert!(
            matches!(&err, Error::FailedToParsePort { port } if port == "not_a_number"),
            "expected FailedToParsePort for 'not_a_number', got {err:?}"
        );
        assert_eq!(err.to_string(), "Invalid port value: not_a_number");
    }
}
