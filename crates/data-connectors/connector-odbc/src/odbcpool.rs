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

use crate::odbcconn::ODBCConnection;
use crate::odbcconn::{ODBCDbConnection, ODBCParameter, SqlCheck};
use crate::postgres_session;
use async_trait::async_trait;
use datafusion_table_providers::sql::db_connection_pool::{DbConnectionPool, JoinPushDown};
use datafusion_table_providers::util::zoned_timestamps::ZonedTimestamps;
use odbc_api::{Connection, ConnectionOptions, Environment, sys::AttrConnectionPooling};
use secrecy::{ExposeSecret, SecretBox, SecretString};
use sha2::{Digest, Sha256};
use snafu::prelude::*;
use std::sync::OnceLock;
use std::{
    collections::HashMap,
    fmt::Write,
    sync::{Arc, LazyLock},
};

static ENV: LazyLock<Environment> = LazyLock::new(|| unsafe {
    // Enable connection pooling. Let driver decide wether the attributes of two connection
    // are similar enough to change the attributes of a pooled one, to fit the requested
    // connection, or if it is cheaper to create a new Connection from scratch.
    // See <https://docs.microsoft.com/en-us/sql/odbc/reference/develop-app/driver-aware-connection-pooling>
    if let Err(e) = Environment::set_connection_pooling(AttrConnectionPooling::DriverAware) {
        tracing::error!("Failed to set ODBC connection pooling: {e}");
    }
    match Environment::new() {
        Ok(env) => env,
        Err(e) => {
            panic!("Failed to create ODBC environment: {e}");
        }
    }
});

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Missing ODBC connection string parameter: odbc_connection_string"))]
    MissingConnectionString {},

    #[snafu(display("Invalid parameter: {parameter_name}"))]
    InvalidParameterError { parameter_name: String },

    #[snafu(display("Failed to prepare the ODBC connection for its server: {source}"))]
    PostgresSession { source: postgres_session::Error },

    #[snafu(display(
        "The ODBC pool handed out a connection without preparing it for its server. Report a bug \
         at https://github.com/spiceai/spiceai/issues"
    ))]
    ServerNotPrepared,
}

pub struct ODBCPool {
    pool: &'static Environment,
    params: Arc<HashMap<String, SecretString>>,
    connection_string: String,
    connection_id: String,
    sql_check: Option<SqlCheck>,
    /// Set by the first connection: the rule of zoned timestamps of a `PostgreSQL` server, or
    /// `None` for another one. One pool reaches one server.
    zoned_timestamps: Arc<OnceLock<Option<ZonedTimestamps>>>,
}

fn hash_string(val: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(val);
    hasher.finalize().iter().fold(String::new(), |mut hash, b| {
        let _ = write!(hash, "{b:02x}");
        hash
    })
}

impl ODBCPool {
    // Creates a new instance of `ODBCPool`.
    ///
    /// # Errors
    ///
    /// Returns an error if there is a problem creating the connection pool.
    pub fn new(params: HashMap<String, SecretString>) -> Result<Self, Error> {
        let connection_string = params
            .get("connection_string")
            .map(SecretBox::expose_secret)
            .map(ToString::to_string)
            .context(MissingConnectionStringSnafu)?;

        // hash the connection string to get a comparable connection ID
        // we do this to prevent exposing secrets in the EXPLAIN ... plan when using federated JoinPushDown
        let connection_id = hash_string(&connection_string);

        Ok(Self {
            params: params.into(),
            connection_string,
            connection_id,
            pool: &ENV,
            sql_check: None,
            zoned_timestamps: Arc::new(OnceLock::new()),
        })
    }

    /// The rule of zoned timestamps for the pool's tables: the server's, for a connection to
    /// `PostgreSQL`, whose session every connection runs in UTC
    /// ([`postgres_session::prepare_connection`]), and `None` for any other server, whose
    /// tables send each time as the dialect writes it.
    ///
    /// The first connection the pool opens finds the rule; this opens one if the pool has not.
    ///
    /// # Errors
    ///
    /// When the pool cannot open a connection.
    pub async fn zoned_timestamps(
        &self,
    ) -> Result<Option<ZonedTimestamps>, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(rule) = self.zoned_timestamps.get() {
            return Ok(rule.clone());
        }
        drop(DbConnectionPool::<Connection<'static>, ODBCParameter>::connect(self).await?);
        match self.zoned_timestamps.get() {
            Some(rule) => Ok(rule.clone()),
            None => Err(Box::new(Error::ServerNotPrepared)),
        }
    }

    /// Runs `sql_check` on the SQL text of every statement before a
    /// connection sends it.
    #[must_use]
    pub fn with_sql_check(mut self, sql_check: Option<SqlCheck>) -> Self {
        self.sql_check = sql_check;
        self
    }

    #[must_use]
    pub fn odbc_environment(&self) -> &'static Environment {
        self.pool
    }
}

#[async_trait]
impl<'a> DbConnectionPool<Connection<'a>, ODBCParameter> for ODBCPool
where
    'a: 'static,
{
    async fn connect(
        &self,
    ) -> Result<Box<ODBCDbConnection<'a>>, Box<dyn std::error::Error + Send + Sync>> {
        // Connecting and preparing the session are blocking calls into the driver.
        let env = self.pool;
        let connection_string = self.connection_string.clone();
        let zoned_timestamps = Arc::clone(&self.zoned_timestamps);
        let (cxn, postgres) = tokio::task::spawn_blocking(
            move || -> Result<(Connection<'static>, bool), Box<dyn std::error::Error + Send + Sync>> {
                let cxn = env.connect_with_connection_string(
                    &connection_string,
                    ConnectionOptions::default(),
                )?;
                let postgres = postgres_session::prepare_connection(&cxn, &zoned_timestamps)
                    .context(PostgresSessionSnafu)?;
                Ok((cxn, postgres))
            },
        )
        .await??;

        let odbc_cxn = ODBCConnection {
            conn: Arc::new(cxn.into()),
            params: Arc::clone(&self.params),
            sql_check: self.sql_check,
            postgres_session_in_utc: postgres,
        };

        Ok(Box::new(odbc_cxn))
    }

    fn join_push_down(&self) -> JoinPushDown {
        JoinPushDown::AllowedFor(self.connection_id.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::ODBCPool;
    use secrecy::SecretString;
    use std::collections::HashMap;

    /// A pool that cannot open a connection gives its tables no rule, rather than the rule of a
    /// server other than `PostgreSQL`: only a prepared connection decides which rule applies.
    #[tokio::test]
    async fn a_pool_that_cannot_connect_has_no_rule_to_give() {
        let pool = ODBCPool::new(HashMap::from([(
            "connection_string".to_string(),
            SecretString::from("Driver={Spice test driver that is not installed};Server=127.0.0.1"),
        )]))
        .expect("a pool");
        pool.zoned_timestamps()
            .await
            .expect_err("no driver, so no connection and no rule");
        assert!(
            pool.zoned_timestamps.get().is_none(),
            "a failed connection decides nothing"
        );
    }
}
