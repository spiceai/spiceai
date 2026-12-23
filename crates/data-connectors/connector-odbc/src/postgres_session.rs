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

//! The session of an ODBC connection to `PostgreSQL`.
//!
//! `DataFusion` evaluates `date_trunc`, `extract` and casts on a timestamp in UTC, and reads
//! text with an offset as its instant. `PostgreSQL` evaluates them in the session time zone,
//! which defaults to the server's, the database's or the role's, and its ODBC driver reads a
//! `timestamptz` as the time on the session's clock. The `PostgreSQL` connector runs every
//! session in UTC and sends a time in a named zone by the rule of [`ZonedTimestamps`]. An ODBC
//! connection does both when its driver reports that the server is `PostgreSQL`, whatever the
//! driver is named and whatever `sql_dialect` says.

use std::sync::OnceLock;

use datafusion_table_providers::util::zoned_timestamps::ZonedTimestamps;
use odbc_api::{Connection, Cursor};
use snafu::prelude::*;

/// The name the `PostgreSQL` ODBC driver (psqlODBC) reports for the server (`SQL_DBMS_NAME`).
pub const POSTGRES_DBMS_NAME: &str = "PostgreSQL";

/// The statement every connection to `PostgreSQL` runs before Spice sends it a query, as the
/// `PostgreSQL` connector's connections do; `PostgreSQL` and Amazon Redshift both document it.
pub const SET_SESSION_TIME_ZONE: &str = "SET timezone TO 'UTC'";

/// The server's version and the session's time zone, in one round trip. Schema-qualified,
/// so a `version()` or `current_setting()` of the user's in `search_path` cannot answer.
pub const SERVER_SQL: &str = "SELECT pg_catalog.version(), pg_catalog.current_setting('TimeZone')";

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "the ODBC driver did not report the name of its server (`SQL_DBMS_NAME`), which Spice \
         reads on every connection to learn whether the server is PostgreSQL, whose sessions it \
         runs in UTC: {source}"
    ))]
    ServerName { source: odbc_api::Error },

    #[snafu(display(
        "the connection's driver {connection} that the server is PostgreSQL, and the pool's \
         first connection's {pool}; Spice uses one ODBC pool only for one server"
    ))]
    MixedServers {
        connection: &'static str,
        pool: &'static str,
    },

    #[snafu(display(
        "the server refused `{SET_SESSION_TIME_ZONE}`, which Spice runs on every connection to \
         PostgreSQL so that the server computes times as Spice does: {source}"
    ))]
    SetTimeZone { source: odbc_api::Error },

    #[snafu(display(
        "the server did not answer `{SERVER_SQL}`, which Spice reads to learn the server's \
         version and to check that the session is in UTC: {source}"
    ))]
    ReadServer { source: odbc_api::Error },

    #[snafu(display("the server answered `{SERVER_SQL}` without a version and a time zone"))]
    NoServerRow,

    #[snafu(display(
        "the session runs in the time zone '{time_zone}' after `{SET_SESSION_TIME_ZONE}`. Spice \
         sends times only to a session in UTC, so that the server answers as Spice computes. \
         Check that the server, or a proxy in front of it, keeps the time zone a session sets"
    ))]
    SessionNotUtc { time_zone: String },
}

/// Prepares a new connection before anything else uses it. A connection to `PostgreSQL` runs
/// [`SET_SESSION_TIME_ZONE`], then reads [`SERVER_SQL`] and checks that the session is in UTC:
/// each connection, since a proxy in front of the server may keep the time zone for one and
/// not another. The first one of a pool sets `rule` to the rule of the server's version. A
/// connection to another server sets `rule` to `None`. Returns whether the server is
/// `PostgreSQL`, whose session now runs in UTC.
///
/// # Errors
///
/// When the driver does not say whether the server is `PostgreSQL`, when a connection to
/// `PostgreSQL` cannot be prepared, or when the connection reaches another kind of server than
/// the pool's first did: the connection must not be used.
pub(crate) fn prepare_connection(
    cxn: &Connection<'_>,
    rule: &OnceLock<Option<ZonedTimestamps>>,
) -> Result<bool, Error> {
    let postgres = cxn
        .database_management_system_name()
        .context(ServerNameSnafu)?
        == POSTGRES_DBMS_NAME;
    if postgres {
        cxn.execute(SET_SESSION_TIME_ZONE, (), None)
            .context(SetTimeZoneSnafu)?;
        let (version, time_zone) = read_server(cxn)?;
        ensure!(is_utc(&time_zone), SessionNotUtcSnafu { time_zone });
        rule.get_or_init(|| Some(ZonedTimestamps::for_server(&version)));
    } else {
        rule.get_or_init(|| None);
    }
    agrees_with_pool(postgres, rule)?;
    Ok(postgres)
}

/// One pool reaches one server. A connection that finds another kind of server than the pool's
/// first did is refused, so that no table sends SQL written for a session in UTC to a session
/// that is not, or the other way around.
fn agrees_with_pool(postgres: bool, rule: &OnceLock<Option<ZonedTimestamps>>) -> Result<(), Error> {
    let pool_is_postgres = matches!(rule.get(), Some(Some(_)));
    let says = |yes: bool| if yes { "reports" } else { "does not report" };
    ensure!(
        pool_is_postgres == postgres,
        MixedServersSnafu {
            connection: says(postgres),
            pool: if pool_is_postgres { "did" } else { "did not" },
        }
    );
    Ok(())
}

fn read_server(cxn: &Connection<'_>) -> Result<(String, String), Error> {
    let mut cursor = cxn
        .execute(SERVER_SQL, (), None)
        .context(ReadServerSnafu)?
        .context(NoServerRowSnafu)?;
    let mut row = cursor
        .next_row()
        .context(ReadServerSnafu)?
        .context(NoServerRowSnafu)?;
    let mut text = |column: u16| -> Result<Option<String>, Error> {
        let mut buf = Vec::new();
        let present = row.get_text(column, &mut buf).context(ReadServerSnafu)?;
        Ok(present.then(|| String::from_utf8_lossy(&buf).into_owned()))
    };
    let version = text(1)?;
    let time_zone = text(2)?;
    version.zip(time_zone).context(NoServerRowSnafu)
}

/// `PostgreSQL` reports the zone as it was set; `Etc/UTC` is the same zone.
fn is_utc(time_zone: &str) -> bool {
    time_zone.eq_ignore_ascii_case("UTC") || time_zone.eq_ignore_ascii_case("Etc/UTC")
}

#[cfg(test)]
mod tests {
    use super::{Error, agrees_with_pool, is_utc};
    use datafusion_table_providers::util::zoned_timestamps::ZonedTimestamps;
    use std::sync::OnceLock;

    /// A connection must find the kind of server the pool's first connection found: a
    /// `PostgreSQL` connection in a pool whose tables have no rule would get SQL written for
    /// any session, and one of another server in a pool with the rule SQL written for a session
    /// in UTC.
    #[test]
    fn a_pool_refuses_a_connection_to_another_kind_of_server() {
        let postgres_pool = OnceLock::from(Some(ZonedTimestamps::postgres()));
        let other_pool = OnceLock::from(None);
        agrees_with_pool(true, &postgres_pool).expect("PostgreSQL in a PostgreSQL pool");
        agrees_with_pool(false, &other_pool).expect("another server in its own pool");
        assert_eq!(
            agrees_with_pool(true, &other_pool)
                .expect_err("PostgreSQL in another server's pool")
                .to_string(),
            "the connection's driver reports that the server is PostgreSQL, and the pool's \
             first connection's did not; Spice uses one ODBC pool only for one server"
        );
        assert_eq!(
            agrees_with_pool(false, &postgres_pool)
                .expect_err("another server in a PostgreSQL pool")
                .to_string(),
            "the connection's driver does not report that the server is PostgreSQL, and the \
             pool's first connection's did; Spice uses one ODBC pool only for one server"
        );
    }

    /// The messages a user reads when a connection to `PostgreSQL` cannot be prepared: each
    /// names the statement and the reason, and the zone one names the zone and what to check.
    #[test]
    fn a_refused_session_says_what_failed_and_why() {
        assert_eq!(
            Error::SessionNotUtc {
                time_zone: "Asia/Seoul".to_string()
            }
            .to_string(),
            "the session runs in the time zone 'Asia/Seoul' after `SET timezone TO 'UTC'`. \
             Spice sends times only to a session in UTC, so that the server answers as Spice \
             computes. Check that the server, or a proxy in front of it, keeps the time zone a \
             session sets"
        );
        assert_eq!(
            Error::NoServerRow.to_string(),
            "the server answered `SELECT pg_catalog.version(), \
             pg_catalog.current_setting('TimeZone')` without a version and a time zone"
        );
        for (zone, utc) in [
            ("UTC", true),
            ("utc", true),
            ("Etc/UTC", true),
            ("GMT", false),
            ("UTC+0", false),
            ("Asia/Seoul", false),
            ("", false),
        ] {
            assert_eq!(is_utc(zone), utc, "{zone}");
        }
    }
}
