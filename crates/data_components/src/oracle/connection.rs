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

use bb8::CustomizeConnection;
use bb8_oracle::OracleConnectionManager;
use oracle::{Connection, Connector};
use parking_lot::Mutex;
use snafu::ResultExt;
use std::sync::Arc;
use std::time::Instant;
use util::single_line;

use crate::oracle::{ConnectionSnafu, OracleInitSnafu, TaskJoinSnafu};

#[derive(Debug)]
pub struct OracleConnectionPool {
    pool: bb8::Pool<OracleConnectionManager>,
    last_error: LastConnectionError,
}

/// The pool's last connection error, for any caller, unless it has opened a connection since. The
/// pool retries until the caller's wait ends, and then reports only that the wait timed out.
#[derive(Debug, Clone, Default)]
struct LastConnectionError(Arc<Mutex<Option<(Instant, String)>>>);

impl bb8::ErrorSink<bb8_oracle::Error> for LastConnectionError {
    fn sink(&self, error: bb8_oracle::Error) {
        let reason = match error {
            bb8_oracle::Error::Database(e) => e
                .db_error()
                .map_or_else(|| e.to_string(), |db| db.message().to_string()),
            bb8_oracle::Error::Panic(e) => e.to_string(),
        };
        *self.0.lock() = Some((Instant::now(), reason));
    }

    fn boxed_clone(&self) -> Box<dyn bb8::ErrorSink<bb8_oracle::Error>> {
        Box::new(self.clone())
    }
}

impl LastConnectionError {
    fn clear(&self) {
        *self.0.lock() = None;
    }

    /// The error for a wait that began at `started` and ended without a connection. An error from
    /// before the wait may be from an earlier outage, so it is not given as the reason.
    fn explain(&self, started: Instant, error: bb8::RunError<bb8_oracle::Error>) -> super::Error {
        if !matches!(error, bb8::RunError::TimedOut) {
            return super::Error::ConnectionPoolError {
                source: error.into(),
            };
        }
        match &*self.0.lock() {
            Some((at, reason)) if *at >= started => super::Error::ConnectionTimedOut {
                reason: single_line(reason).trim_end_matches('.').to_string(),
            },
            _ => super::Error::NoConnectionAvailable,
        }
    }
}

impl OracleConnectionPool {
    pub async fn get(&self) -> super::Result<bb8::PooledConnection<'_, OracleConnectionManager>> {
        let started = Instant::now();
        self.pool
            .get()
            .await
            .map_err(|err| self.last_error.explain(started, err))
    }

    /// Like [`get`](Self::get) but returns a `'static` connection (tied to an
    /// internal `Arc`-clone of the pool) so it can be moved into
    /// `tokio::task::spawn_blocking` to run synchronous OCI calls off the async
    /// runtime thread.
    pub async fn get_owned(
        &self,
    ) -> super::Result<bb8::PooledConnection<'static, OracleConnectionManager>> {
        let started = Instant::now();
        self.pool
            .get_owned()
            .await
            .map_err(|err| self.last_error.explain(started, err))
    }
}

#[derive(Debug)]
pub struct SetTimezoneCustomizer {
    pub timezone: String,
    last_error: LastConnectionError,
}

#[async_trait::async_trait]
impl CustomizeConnection<Arc<Connection>, bb8_oracle::Error> for SetTimezoneCustomizer {
    fn on_acquire<'a>(
        &'a self,
        conn: &'a mut Arc<Connection>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), bb8_oracle::Error>> + Send + 'a>> {
        let sql = format!("ALTER SESSION SET TIME_ZONE = '{}'", self.timezone);
        // `rust-oracle`'s `execute` is a synchronous OCI call that blocks the
        // calling thread; run it on the blocking pool (with an owned `Arc`-clone
        // of the connection) so every pool acquire doesn't stall the async
        // runtime thread.
        let conn = Arc::clone(conn);
        let last_error = self.last_error.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                conn.execute(&sql, &[])
                    .map(|_| ())
                    .map_err(bb8_oracle::Error::Database)
            })
            .await
            // A join failure (task panic/cancel) maps to the pool's dedicated
            // `Panic` variant.
            .map_err(bb8_oracle::Error::Panic)??;
            last_error.clear();
            Ok(())
        })
    }
}

#[derive(Debug)]
pub struct OracleConnectionParams {
    pub username: String,
    pub password: String,
    pub connect_string: String,
}

impl OracleConnectionParams {
    #[must_use]
    pub fn new(username: &str, password: &str, connect_string: &str) -> Self {
        Self {
            username: username.to_string(),
            password: password.to_string(),
            connect_string: connect_string.to_string(),
        }
    }
}

/// Default TCP port for Oracle Database (commonly used in on-prem/self-managed installations).
const DEFAULT_PORT: u16 = 1521;

/// `XEPDB1` is the default pluggable database (PDB) name in Oracle Database XE 18c/21c and later versions.
static DEFAULT_SERVICE_NAME: &str = "XEPDB1";

/// Builds Oracle connection parameters for direct TCP connections using host, port, and service name.
pub struct OracleDirectConnectionParamsBuilder {
    host: String,
    username: String,
    password: String,
    port: Option<u16>,
    service_name: Option<String>,
}

impl OracleDirectConnectionParamsBuilder {
    pub fn new(
        host: impl Into<String>,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            username: username.into(),
            password: password.into(),
            port: None,
            service_name: None,
        }
    }

    pub fn port(&mut self, port: u16) -> &mut Self {
        self.port = Some(port);
        self
    }

    pub fn service_name(&mut self, service_name: impl Into<String>) -> &mut Self {
        self.service_name = Some(service_name.into());
        self
    }

    #[must_use]
    pub fn build(self) -> OracleConnectionParams {
        let connect_string = format!(
            "//{}:{}/{}",
            self.host,
            self.port.unwrap_or(DEFAULT_PORT),
            self.service_name
                .unwrap_or_else(|| DEFAULT_SERVICE_NAME.to_string())
        );

        OracleConnectionParams {
            username: self.username,
            password: self.password,
            connect_string,
        }
    }
}

pub async fn connect(
    params: &OracleConnectionParams,
    wallet_path: Option<&str>,
) -> super::Result<OracleConnectionPool> {
    if let Some(wallet_path) = wallet_path {
        // Initializes Oracle client library with the specified wallet directory
        // Note: this is applied for the first connection only, if library is already initialized, dynamically changing wallet directory has no effect
        let initialized_here = oracle::InitParams::new()
            .oracle_client_config_dir(wallet_path)
            .context(OracleInitSnafu)?
            .init()
            .context(OracleInitSnafu)?;

        if initialized_here {
            tracing::info!("Using wallet directory for Oracle data connector: {wallet_path}");
        } else {
            tracing::debug!(
                "Oracle client library was already initialized, using existing configuration"
            );
        }
    }

    let connector = Connector::new(
        params.username.clone(),
        params.password.clone(),
        params.connect_string.clone(),
    );

    // Verify the connection. The driver blocks its thread for as long as the server takes to answer.
    let first = connector.clone();
    tokio::task::spawn_blocking(move || first.connect().map(drop))
        .await
        .context(TaskJoinSnafu)?
        .context(ConnectionSnafu)?;

    let last_error = LastConnectionError::default();
    let manager = OracleConnectionManager::from_connector(connector);

    let pool = bb8::Pool::builder()
        // Spice uses UTC timezone for timestamp data. Set preferred timezone for automated datatype conversion to correctly handle TIMESTAMP WITH LOCAL TIME ZONE data types
        .connection_customizer(Box::new(SetTimezoneCustomizer {
            timezone: "UTC".to_string(),
            last_error: last_error.clone(),
        }))
        .error_sink(Box::new(last_error.clone()))
        .build(manager)
        .await
        .map_err(|err| super::Error::ConnectionPoolError { source: err.into() })?;

    Ok(OracleConnectionPool { pool, last_error })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bb8::{ErrorSink, RunError};
    use std::time::Duration;

    #[test]
    fn a_timeout_gives_only_a_reason_from_the_same_wait_and_after_the_last_connection() {
        let last_error = LastConnectionError::default();
        let started = Instant::now();
        let busy = "No connection to the Oracle server was available within 30 seconds. The server may have stopped answering, or running queries may hold all of the connections. For details, visit: https://spiceai.org/docs/components/data-connectors/oracle";
        assert_eq!(
            last_error.explain(started, RunError::TimedOut).to_string(),
            busy
        );

        last_error.sink(bb8_oracle::Error::Database(oracle::Error::new(
            oracle::ErrorKind::OciError,
            "ORA-12541: Cannot connect.\nHelp: https://docs.oracle.com/error-help/db/ora-12541/",
        )));
        assert_eq!(
            last_error.explain(started, RunError::TimedOut).to_string(),
            "Failed to connect to the Oracle server within 30 seconds. Check that the server is running and that the connection parameters are correct. For details, visit: https://spiceai.org/docs/components/data-connectors/oracle. The last connection error in that time: ORA-12541: Cannot connect. Help: https://docs.oracle.com/error-help/db/ora-12541/"
        );

        let later = Instant::now() + Duration::from_secs(1);
        assert_eq!(
            last_error.explain(later, RunError::TimedOut).to_string(),
            busy
        );

        last_error.clear();
        assert_eq!(
            last_error.explain(started, RunError::TimedOut).to_string(),
            busy
        );
    }
}
