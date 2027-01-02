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

//! `ClickHouse` data connector for Spice.ai runtime.
//!
//! This crate provides the `ClickHouse` connector implementation, allowing
//! Spice.ai to connect to `ClickHouse` databases as data sources.
//!
//! This connector is extracted from the runtime crate to enable faster
//! incremental builds - changes to this connector only require rebuilding
//! this crate, not the entire runtime.

mod block_to_arrow;
mod conn;
mod dialect;
mod factory;
mod federation;
mod pool;

use async_trait::async_trait;
use clickhouse_rs::Options;
use data_components::Read;
use data_connector_api::ConnectorContext;
use data_connector_api::{
    ConnectorComponent, ConnectorParams, DataConnector, DataConnectorError, DataConnectorFactory,
    DataConnectorResult, NewDataConnectorResult,
};
use datafusion::datasource::TableProvider;
use datafusion_table_providers::sql::db_connection_pool::Error as DbConnectionPoolError;
use factory::ClickhouseTableFactory;
use ns_lookup::verify_ns_lookup_and_tcp_connect;
use pool::ClickhouseConnectionPool;
use runtime_component::dataset::DatasetSpec;
use runtime_parameters::{ParamLookup, ParameterSpec, Parameters};
use secrecy::ExposeSecret;
use snafu::prelude::*;
use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::str::ParseBoolError;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Failed to connect to ClickHouse. Verify your connection configuration, and try again. {source}"
    ))]
    UnableToCreateClickhouseConnectionPool { source: DbConnectionPoolError },

    #[snafu(display(
        "An invalid connection string value was provided. Verify the connection string is valid, and try again. {source}"
    ))]
    InvalidConnectionStringError {
        source: clickhouse_rs::errors::Error,
    },

    #[snafu(display(
        "Failed to connect to ClickHouse over TLS. Verify your TLS configuration, and try again. {source}"
    ))]
    ConnectionTlsError {
        source: clickhouse_rs::errors::ConnectionError,
    },

    #[snafu(display(
        "An invalid connection string value was provided. Verify the connection string is valid, and try again. {source}"
    ))]
    UnableToParseConnectionString { source: url::ParseError },

    // from url::Url: If this URL is cannot-be-a-base or does not have a host, do nothing and return Err.
    // so, this error is only possible if the URL is not a valid URL.
    #[snafu(display(
        "Failed to sanitize the connection string. Verify the connection string is valid, and try again."
    ))]
    UnableToSanitizeConnectionString,

    #[snafu(display(
        "Failed to authenticate with the ClickHouse. Ensure that the username and password are correctly configured. For details, visit: https://spiceai.org/docs/components/data-connectors/clickhouse#configuration"
    ))]
    InvalidUsernameOrPasswordError {
        source: clickhouse_rs::errors::Error,
    },

    #[snafu(display(
        "Unable to connect to ClickHouse on {host}:{port}. Ensure that the host and port are correctly configured, and that the host is reachable."
    ))]
    InvalidHostOrPortError {
        source: Box<dyn std::error::Error + Sync + Send>,
        host: String,
        port: String,
    },

    #[snafu(display(
        "Missing required parameter: '{parameter_name}'. Specify a value. For details, visit: https://spiceai.org/docs/components/data-connectors/clickhouse#configuration"
    ))]
    MissingRequiredParameterForConnection { parameter_name: String },

    #[snafu(display(
        "An invalid value was provided for the parameter '{parameter_name}'. Specify a value of 'true' or 'false'. For details, visit: https://spiceai.org/docs/components/data-connectors/clickhouse#configuration"
    ))]
    InvalidSecureParameterValueError {
        parameter_name: String,
        source: ParseBoolError,
    },

    #[snafu(display(
        "An invalid value was provided for the parameter 'clickhouse_connection_timeout'. Specify a valid integer value. {source}"
    ))]
    InvalidConnectionTimeoutValue { source: std::num::ParseIntError },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// `ClickHouse` data connector.
#[derive(Debug)]
pub struct Clickhouse {
    clickhouse_factory: ClickhouseTableFactory,
}

/// Factory for creating `ClickHouse` connector instances.
#[derive(Default, Copy, Clone)]
pub struct ClickhouseFactory {}

impl ClickhouseFactory {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

const PARAMETERS: &[ParameterSpec] = &[
    // clickhouse_connection_string
    ParameterSpec::component("connection_string").secret()
        .description("The connection string to use to connect to the Clickhouse server. This can be used instead of providing individual connection parameters."),
    // clickhouse_pass
    ParameterSpec::component("pass").secret().description("The password to use to connect to the Clickhouse server."),
    // clickhouse_user
    ParameterSpec::component("user").description("The username to use to connect to the Clickhouse server."),
    // clickhouse_host
    ParameterSpec::component("host").description("The hostname of the Clickhouse server."),
    // clickhouse_tcp_port
    ParameterSpec::component("tcp_port").description("The port of the Clickhouse server."),
    // clickhouse_db
    ParameterSpec::component("db").description("The database to use on the Clickhouse server."),
    // clickhouse_secure
    ParameterSpec::component("secure").description("Whether to use a secure connection to the Clickhouse server."),
    // connection_timeout
    ParameterSpec::runtime("connection_timeout").description("The connection timeout in milliseconds.")
];

// https://github.com/apache/datafusion-sqlparser-rs/blob/87d19073/src/keywords.rs#L1054
const RESERVED_KEYWORDS: &[&str] = &["PREWHERE", "SETTINGS", "FORMAT"];

impl DataConnectorFactory for ClickhouseFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        _context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
        Box::pin(async move {
            match get_config_from_params(params.parameters).await {
                Ok(config) => {
                    let pool = ClickhouseConnectionPool::new(
                        config.options,
                        config.db,
                        config.compute_context,
                    );
                    let clickhouse_factory = ClickhouseTableFactory::new(Arc::new(pool));
                    Ok(Arc::new(Clickhouse { clickhouse_factory }) as Arc<dyn DataConnector>)
                }

                Err(e) => match e {
                    Error::InvalidUsernameOrPasswordError { .. } => Err(
                        DataConnectorError::UnableToConnectInvalidUsernameOrPassword {
                            dataconnector: "clickhouse".to_string(),
                            connector_component: params.component,
                        }
                        .into(),
                    ),
                    Error::InvalidHostOrPortError {
                        host,
                        port,
                        source: _,
                    } => Err(DataConnectorError::UnableToConnectInvalidHostOrPort {
                        dataconnector: "clickhouse".to_string(),
                        connector_component: params.component,
                        host,
                        port,
                    }
                    .into()),
                    Error::ConnectionTlsError { source: _ } => {
                        Err(DataConnectorError::UnableToConnectTlsError {
                            dataconnector: "clickhouse".to_string(),
                            connector_component: params.component,
                        }
                        .into())
                    }
                    _ => Err(DataConnectorError::UnableToConnectInternal {
                        dataconnector: "clickhouse".to_string(),
                        connector_component: params.component,
                        source: Box::new(e),
                    }
                    .into()),
                },
            }
        })
    }

    fn prefix(&self) -> &'static str {
        "clickhouse"
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        PARAMETERS
    }

    fn reserved_keywords(&self) -> &'static [&'static str] {
        RESERVED_KEYWORDS
    }
}

/// The name used to identify this connector in configuration.
pub const CONNECTOR_NAME: &str = "clickhouse";

/// Returns a new instance of the `ClickHouse` connector factory.
#[must_use]
pub fn factory() -> Arc<dyn DataConnectorFactory> {
    ClickhouseFactory::new_arc()
}

#[async_trait]
impl DataConnector for Clickhouse {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        _context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        Ok(
            Read::table_provider(&self.clickhouse_factory, dataset.path().into())
                .await
                .context(UnableToGetReadProviderSnafu {
                    dataconnector: "clickhouse",
                    connector_component: ConnectorComponent::from(dataset),
                })?,
        )
    }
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

const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) struct ClickhouseConfig {
    pub(crate) options: Options,
    pub(crate) db: Arc<str>,
    pub(crate) compute_context: String,
}

impl ClickhouseConfig {
    pub fn new(options: Options, db: Arc<str>, compute_context: String) -> Self {
        Self {
            options,
            db,
            compute_context,
        }
    }
}

/// Returns a `ClickhouseConfig` based on user-provided parameters.
async fn get_config_from_params(params: Parameters) -> Result<ClickhouseConfig> {
    let mut db: Arc<str> = "default".into();
    let connection_string = match params.get("connection_string") {
        ParamLookup::Present(clickhouse_connection_string) => {
            clickhouse_connection_string.expose_secret().to_string()
        }
        ParamLookup::Absent(_) => {
            let user = params.get("user").expose().ok_or_else(|p| {
                Error::MissingRequiredParameterForConnection {
                    parameter_name: p.0,
                }
            })?;
            let password = params
                .get("pass")
                .expose()
                .ok()
                .map_or_default(ToString::to_string);
            let host = params.get("host").expose().ok_or_else(|p| {
                Error::MissingRequiredParameterForConnection {
                    parameter_name: p.0,
                }
            })?;
            let port = params.get("tcp_port").expose().ok_or_else(|p| {
                Error::MissingRequiredParameterForConnection {
                    parameter_name: p.0,
                }
            })?;

            let port_in_usize = u16::from_str(port)
                .map_err(std::convert::Into::into)
                .context(InvalidHostOrPortSnafu { host, port })?;
            verify_ns_lookup_and_tcp_connect(host, port_in_usize)
                .await
                .map_err(std::convert::Into::into)
                .context(InvalidHostOrPortSnafu { host, port })?;
            let db_param = params.get("db").expose().ok_or_else(|p| {
                Error::MissingRequiredParameterForConnection {
                    parameter_name: p.0,
                }
            })?;

            format!("tcp://{user}:{password}@{host}:{port}/{db_param}")
        }
    };

    if let Some(db_name) = get_database_from_url(&connection_string) {
        db = db_name.into();
    }

    let mut sanitized_connection_string =
        Url::parse(&connection_string).context(UnableToParseConnectionStringSnafu)?;
    sanitized_connection_string
        .set_password(None)
        .map_err(|()| Error::UnableToSanitizeConnectionString)?;

    let mut options =
        Options::from_str(&connection_string).context(InvalidConnectionStringSnafu)?;
    if !connection_string.contains("connection_timeout") {
        // Default timeout of 500ms is not enough in some cases.
        options = options.connection_timeout(DEFAULT_CONNECTION_TIMEOUT);
    }

    if let Some(connection_timeout) = params.get("connection_timeout").expose().ok() {
        let connection_timeout = connection_timeout
            .parse::<u64>()
            .context(InvalidConnectionTimeoutValueSnafu)?;
        options = options.connection_timeout(Duration::from_millis(connection_timeout));
    }

    let secure = params
        .get("secure")
        .expose()
        .ok()
        .map(str::parse)
        .transpose()
        .context(InvalidSecureParameterValueSnafu {
            parameter_name: "clickhouse_secure".to_string(),
        })?;
    options = options.secure(secure.unwrap_or(true));

    Ok(ClickhouseConfig::new(
        options,
        db,
        sanitized_connection_string.to_string(),
    ))
}

/// Extracts the database name from a Clickhouse URL.
///
/// This function parses the URL and attempts to extract the database name from the path.
/// It returns `Some(database_name)` if a valid database name is found, or `None` if no
/// database is specified or the path is empty.
fn get_database_from_url(url_str: &str) -> Option<String> {
    let url = Url::parse(url_str).ok()?;
    match url.path_segments() {
        None => None,
        Some(mut segments) => {
            let head = segments.next();

            if segments.next().is_some() {
                return None;
            }

            match head {
                Some(database) if !database.is_empty() => Some(database.to_string()),
                _ => None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_database_from_url() {
        let test_cases = vec![
            ("tcp://user:pass@host:9000/mydb", Some("mydb")),
            ("tcp://user:pass@host:9000/", None),
            ("tcp://user:pass@host:9000", None),
            (
                "tcp://user:pass@host:9000/db_name_with_underscores",
                Some("db_name_with_underscores"),
            ),
            (
                "tcp://user:pass@host:9000/db-name-with-hyphens",
                Some("db-name-with-hyphens"),
            ),
            (
                "tcp://user:pass@host:9000/dbNameWithCamelCase",
                Some("dbNameWithCamelCase"),
            ),
            (
                "tcp://user:pass@host:9000/DB_NAME_WITH_UPPERCASE",
                Some("DB_NAME_WITH_UPPERCASE"),
            ),
            (
                "tcp://user:pass@host:9000/db123WithNumbers",
                Some("db123WithNumbers"),
            ),
        ];

        for (url_str, expected_db) in test_cases {
            match get_database_from_url(url_str) {
                Some(db) => assert_eq!(
                    db,
                    expected_db.expect("Expected a database name"),
                    "Unexpected result for URL: {url_str}"
                ),
                None => assert_eq!(expected_db, None, "Unexpected result for URL: {url_str}"),
            }
        }
    }

    #[test]
    fn test_get_database_from_url_with_invalid_path() {
        let result = get_database_from_url("tcp://user:pass@host:9000/db/invalid");
        assert!(result.is_none(), "Expected None for invalid path");
    }

    /// The longest server name, time zone or other protocol string `clickhouse-rs` accepts.
    const PROTOCOL_STRING_LIMIT: u64 = 1 << 20;

    fn uvarint(mut value: u64) -> Vec<u8> {
        let mut bytes = Vec::new();
        loop {
            let low = u8::try_from(value & 0x7f).expect("seven bits fit in a byte");
            value >>= 7;
            if value == 0 {
                bytes.push(low);
                return bytes;
            }
            bytes.push(low | 0x80);
        }
    }

    #[tokio::test]
    async fn a_server_name_longer_than_the_limit_fails_the_connection() {
        use datafusion_table_providers::sql::db_connection_pool::DbConnectionPool;
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a local listener");
        let port = listener.local_addr().expect("listener address").port();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept the client");
            drop(listener);
            socket
                .set_read_timeout(Some(Duration::from_secs(30)))
                .expect("set a read timeout");
            let mut client_hello = [0_u8; 4096];
            let read = socket
                .read(&mut client_hello)
                .expect("read the client hello");
            assert!(read > 0, "the client sends its hello first");
            // A server hello packet whose name is declared one byte over the limit.
            let mut hello = uvarint(0);
            hello.extend(uvarint(PROTOCOL_STRING_LIMIT + 1));
            socket.write_all(&hello).expect("send the server hello");
            let _ = socket.read_to_end(&mut Vec::new());
        });

        let options = Options::from_str(&format!("tcp://default@127.0.0.1:{port}/default"))
            .expect("connection options")
            .connection_timeout(Duration::from_secs(5));
        let pool =
            crate::pool::ClickhouseConnectionPool::new(options, "default".into(), String::new());
        let Err(err) = pool.connect().await else {
            panic!("the connection must fail");
        };
        let Some(crate::pool::Error::ConnectionFailed { source }) =
            err.downcast_ref::<crate::pool::Error>()
        else {
            panic!("expected a connection failure, got: {err}");
        };
        // A protocol error found while reading a packet surfaces as an I/O error of kind `Other`;
        // a short read would leave the client waiting until the connection timeout.
        let clickhouse_rs::errors::Error::Io(io_error) = source else {
            panic!("expected a protocol error, got: {source}");
        };
        assert_eq!(io_error.kind(), std::io::ErrorKind::Other, "{io_error}");
        assert!(
            io_error.to_string().contains(&format!(
                "longer than the {PROTOCOL_STRING_LIMIT}-byte limit"
            )),
            "{io_error}"
        );

        drop(pool);
        server.join().expect("the server thread finishes");
    }

    /// A query after one whose result cannot be read gets a connection of its own. The
    /// first connection's went back to the pool half-read, and the next query panicked.
    #[tokio::test]
    async fn a_result_that_cannot_be_read_does_not_break_the_next_query() {
        use datafusion_table_providers::sql::db_connection_pool::DbConnectionPool;
        use futures::TryStreamExt;
        use std::io::{Read, Write};

        /// A `Data` packet of one block with a one-byte column named `c`.
        fn data_packet(type_name: &str, values: &[u8]) -> Vec<u8> {
            let mut packet = vec![1, 0, 1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0, 1];
            packet.extend(uvarint(values.len() as u64));
            packet.extend([1, b'c']);
            packet.extend(uvarint(type_name.len() as u64));
            packet.extend(type_name.as_bytes());
            packet.extend(values);
            packet
        }

        // The server sends a block without rows first, then the rows.
        let mut readable = data_packet("UInt8", &[]);
        readable.extend(data_packet("UInt8", &[42]));
        readable.push(5); // End of stream.
        // The first query's answer cannot be read, on whichever connection it arrives.
        let answers = Arc::new(std::sync::Mutex::new(vec![
            readable,
            data_packet("Unreadable", &[]),
        ]));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a local listener");
        let port = listener.local_addr().expect("listener address").port();
        std::thread::spawn(move || {
            for socket in listener.incoming() {
                let mut socket = socket.expect("accept the client");
                let answers = Arc::clone(&answers);
                std::thread::spawn(move || {
                    let mut request = [0_u8; 4096];
                    while socket.read(&mut request).is_ok_and(|read| read > 0) {
                        let reply = match request[0] {
                            // Hello: a one-letter name, a version and a revision.
                            0 => vec![0, 1, b'm', 1, 1, 1],
                            1 => answers
                                .lock()
                                .expect("lock the answers")
                                .pop()
                                .expect("one answer per query"),
                            // Ping.
                            4 => vec![4],
                            // A cancelled query ends the connection.
                            _ => return,
                        };
                        socket.write_all(&reply).expect("answer the client");
                    }
                });
            }
        });

        let options = Options::from_str(&format!(
            "tcp://default@127.0.0.1:{port}/default?compression=none"
        ))
        .expect("connection options");
        let pool =
            crate::pool::ClickhouseConnectionPool::new(options, "default".into(), String::new());
        let connection = pool.connect().await.expect("connect");
        let connection = connection.as_async().expect("an async connection");

        let error = connection
            .query_arrow("SELECT c", &[], None)
            .await
            .map(|_| ())
            .expect_err("the first result has a type the driver cannot read");
        assert!(error.to_string().contains("Unreadable"), "{error}");

        let batches: Vec<_> = connection
            .query_arrow("SELECT c", &[], None)
            .await
            .expect("the second query gets a readable result")
            .try_collect()
            .await
            .expect("the second result is read to its end");
        assert_eq!(
            batches
                .iter()
                .map(arrow::array::RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
    }

    /// A data packet with one column `c` of `rows` rows, whose bytes are `values`.
    fn data_packet(rows: u64, column_type: &str, values: &[u8]) -> Vec<u8> {
        let string = |text: &str| [uvarint(text.len() as u64), text.into()].concat();
        // The block's info: field 1 is `is_overflows`, field 2 the bucket, and 0 ends it.
        let info = [&[1, 0, 2][..], &(-1_i32).to_le_bytes(), &[0]].concat();
        [
            uvarint(1),
            string(""),
            info,
            uvarint(1),
            uvarint(rows),
            string("c"),
            string(column_type),
            values.to_vec(),
        ]
        .concat()
    }

    /// Reads the client's hello to its end: the packet type, the client's name, three version
    /// numbers, then the database, the user and the password.
    fn read_client_hello(socket: &mut impl std::io::Read) {
        fn number(socket: &mut impl std::io::Read) -> u64 {
            let mut value = 0;
            for shift in (0..64).step_by(7) {
                let mut byte = [0];
                socket.read_exact(&mut byte).expect("read a number");
                value |= u64::from(byte[0] & 0x7f) << shift;
                if byte[0] & 0x80 == 0 {
                    break;
                }
            }
            value
        }
        fn string(socket: &mut impl std::io::Read) {
            let length = usize::try_from(number(socket)).expect("a short string");
            socket
                .read_exact(&mut vec![0; length])
                .expect("read a string");
        }
        assert_eq!(number(socket), 0, "the client sends its hello first");
        string(socket);
        for _ in 0..3 {
            number(socket);
        }
        for _ in 0..3 {
            string(socket);
        }
    }

    /// Queries a local server that answers with `answer`, and returns the query's error.
    /// `parameters` ends the connection string.
    async fn error_of_a_query_answered_with(answer: Vec<u8>, parameters: &str) -> String {
        use datafusion_table_providers::sql::db_connection_pool::DbConnectionPool;
        use std::io::{Read, Write};

        const PING: u8 = 4;
        const PONG: u64 = 4;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a local listener");
        let port = listener.local_addr().expect("listener address").port();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept the client");
            drop(listener);
            socket
                .set_read_timeout(Some(Duration::from_secs(30)))
                .expect("set a read timeout");
            read_client_hello(&mut socket);
            // A hello of revision 1, which carries no time zone, display name or patch.
            let hello = [uvarint(0), uvarint(1), b"s".to_vec(), vec![1, 1, 1]].concat();
            socket.write_all(&hello).expect("send the server hello");
            loop {
                // A ping is its packet type alone; the rest of a query is not read.
                let mut packet_type = [0];
                socket
                    .read_exact(&mut packet_type)
                    .expect("read a packet type");
                if packet_type != [PING] {
                    break;
                }
                socket.write_all(&uvarint(PONG)).expect("send a pong");
            }
            socket.write_all(&answer).expect("answer the query");
            let _ = socket.read_to_end(&mut Vec::new());
        });

        let url = format!("tcp://default@127.0.0.1:{port}/default{parameters}");
        let options = Options::from_str(&url)
            .expect("connection options")
            .connection_timeout(Duration::from_secs(5))
            .ping_timeout(Duration::from_secs(5));
        let pool =
            crate::pool::ClickhouseConnectionPool::new(options, "default".into(), String::new());
        let connection = pool.connect().await.expect("the server accepts the client");
        let tables = connection
            .as_async()
            .expect("an async connection")
            .tables("default");
        let error = tokio::time::timeout(Duration::from_secs(20), tables)
            .await
            .expect("the query ends")
            .expect_err("the query must fail");
        drop(connection);
        drop(pool);
        server.join().expect("the server thread finishes");
        error.to_string()
    }

    /// Each is refused as it is read; a client that trusts it panics, or waits for the bytes.
    #[tokio::test]
    async fn a_block_its_bytes_do_not_back_fails_the_query() {
        let longs = |values: &[u64]| -> Vec<u8> {
            values
                .iter()
                .flat_map(|value| value.to_le_bytes())
                .collect()
        };
        // A dictionary of one key, 7, then `count` indexes into it.
        let indexes = |count: u8| {
            let zeros = vec![0; count.into()];
            [
                &longs(&[1, 0x600, 1])[..],
                &[7],
                &longs(&[count.into()]),
                &zeros,
            ]
            .concat()
        };
        let other_count = "LowCardinality key count differs from the row count";
        // The name of a temporary table comes before the block.
        let long_table_name = [uvarint(1), uvarint(PROTOCOL_STRING_LIMIT + 1)].concat();
        for (answer, expected) in [
            (
                long_table_name,
                format!("longer than the {PROTOCOL_STRING_LIMIT}-byte limit"),
            ),
            (
                data_packet(u64::MAX / 4, "UInt64", &[]),
                "column size overflows usize".to_string(),
            ),
            (
                data_packet(2, "Array(UInt8)", &longs(&[2, 1])),
                "array offsets decrease".to_string(),
            ),
            (
                data_packet(1, "FixedString(0)", &[]),
                "FixedString needs a positive length".to_string(),
            ),
            (
                data_packet(2, "LowCardinality(UInt8)", &indexes(1)),
                other_count.to_string(),
            ),
            (
                data_packet(2, "LowCardinality(UInt8)", &indexes(3)),
                other_count.to_string(),
            ),
        ] {
            let error = error_of_a_query_answered_with(answer, "").await;
            assert!(error.contains(&expected), "expected {expected:?}: {error}");
        }
    }

    /// A data packet whose block is one LZ4 frame: a checksum, the method, the frame's size from
    /// the method on, the size it decodes to, and the LZ4 bytes.
    fn compressed_data_packet(checksum: [u8; 16], size: u32, decoded: u32, lz4: &[u8]) -> Vec<u8> {
        const LZ4: u8 = 0x82;
        [
            &uvarint(1)[..],
            &uvarint(0),
            &checksum,
            &[LZ4],
            &size.to_le_bytes(),
            &decoded.to_le_bytes(),
            lz4,
        ]
        .concat()
    }

    /// The checksum is checked after the sizes, so only the last frame needs a true one.
    #[tokio::test]
    async fn a_compressed_frame_with_sizes_it_does_not_hold_fails_the_query() {
        const HEADER: u32 = 9;
        const MOST_LZ4_DECODES: u32 = i32::MAX.unsigned_abs();
        const ANY_RATIO: u32 = 64 << 20;
        // A block with one string, 23 bytes long, and the CityHash128 of its frame when that
        // declares 24.
        let block = b"\xf0\x08\x01\0\x02\xff\xff\xff\xff\0\x01\x01\x01s\x06String\x03abc";
        let checksum = [
            160, 115, 100, 159, 79, 8, 156, 118, 166, 85, 216, 189, 185, 176, 205, 193,
        ];
        let size = HEADER + u32::try_from(block.len()).expect("a short block");
        let none = [0; 16];
        for (answer, expected) in [
            // Large enough to hold that much at LZ4's highest ratio, 255.
            (
                compressed_data_packet(
                    none,
                    HEADER + MOST_LZ4_DECODES / 255 + 1,
                    MOST_LZ4_DECODES + 1,
                    &[],
                ),
                "decompressed data too big",
            ),
            (
                compressed_data_packet(none, size, ANY_RATIO + 1, block),
                "decompressed data too big",
            ),
            (
                compressed_data_packet(none, HEADER - 1, 23, &[]),
                "compressed data too small",
            ),
            (
                compressed_data_packet(checksum, size, 24, block),
                "can't decompress data",
            ),
        ] {
            let error = error_of_a_query_answered_with(answer, "?compression=lz4").await;
            assert!(error.contains(expected), "expected {expected:?}: {error}");
        }
    }
}

// Self-register into `data-connector-api`'s linkme `DATA_CONNECTOR_REGISTRATIONS` slice. Any binary/tool that
// should see this connector must force-link the crate (`use connector_clickhouse as _;`) -- a plain
// Cargo dependency won't link the slice static. See `register_data_connector!` docs.
data_connector_api::register_data_connector!(
    register_clickhouse_connector,
    CLICKHOUSE_CONNECTOR_REGISTRATION,
    CONNECTOR_NAME,
    ClickhouseFactory
);
