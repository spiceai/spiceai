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

//! The Oracle catalog: which tables it lists, what they answer, how it follows changes in the
//! database, and what an outage does to it. An in-process test, because the runners of the
//! `spicescript` suite have no Oracle client library.

use std::{collections::HashMap, sync::Arc, time::Duration};

use app::AppBuilder;
use data_components::oracle::{
    OracleTableProvider,
    connection::{OracleConnectionParams, connect},
    oracle_connector,
};
use datafusion::common::TableReference;
use runtime::Runtime;
use spicepod::{component::catalog::Catalog, param::Params};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
};
use util::{RetryError, fibonacci_backoff::FibonacciBackoffBuilder, retry};

use super::{common, failures_of, id_and_value};
use crate::{
    configure_test_datafusion, init_tracing,
    utils::{register_test_connectors, runtime_ready_check, test_request_context},
};

const CONTAINER: &str = "runtime-integration-test-oracle-catalog";
const READER_PASSWORD: &str = "R3ader_Pass123";

const MAIN_TABLES: &str = "select table_schema, table_name from information_schema.tables \
     where table_catalog = 'ora' and table_schema <> 'information_schema' order by 1, 2";
const READER_TABLES: &str = "select table_schema, table_name from information_schema.tables \
     where table_catalog = 'reader' and table_schema <> 'information_schema' order by 1, 2";
const ITEM_COLUMNS: &str = "select table_name, count(*) from information_schema.columns \
     where table_catalog = 'ora' and table_schema = 'CATALOG_A' and table_name = 'ITEMS' group by 1";

/// Relays TCP connections to Oracle. While it is down, it closes the open ones and every new one.
struct Relay {
    port: u16,
    up: watch::Sender<bool>,
}

impl Relay {
    async fn start(target: u16) -> Result<Self, anyhow::Error> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let (up, watched) = watch::channel(true);
        tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                let mut watched = watched.clone();
                if !*watched.borrow_and_update() {
                    continue;
                }
                tokio::spawn(async move {
                    let Ok(mut server) = TcpStream::connect(("127.0.0.1", target)).await else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
                        _ = watched.changed() => {}
                    }
                });
            }
        });
        Ok(Self { port, up })
    }
}

fn execute(port: u16, statements: &[&str]) -> Result<(), anyhow::Error> {
    let client = oracle_connector::new(
        common::ORACLE_USERNAME,
        common::ORACLE_ROOT_PASSWORD,
        format!("//localhost:{port}/FREEPDB1"),
    )
    .connect()?;
    for statement in statements {
        client
            .execute(statement, &[])
            .map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
    }
    client.commit()?;
    Ok(())
}

fn create_users_and_tables(port: u16) -> Result<(), anyhow::Error> {
    // A retry after a failure part of the way starts again.
    for user in ["CATALOG_A", "\"catalog_b\"", "CATALOG_READER"] {
        execute(
            port,
            &[&format!(
                "BEGIN EXECUTE IMMEDIATE 'DROP USER {user} CASCADE'; EXCEPTION WHEN OTHERS THEN \
                 IF SQLCODE != -1918 THEN RAISE; END IF; END;"
            )],
        )?;
    }
    execute(
        port,
        &[
            "CREATE USER CATALOG_A IDENTIFIED BY \"Own3r_Pass123\"",
            "GRANT UNLIMITED TABLESPACE TO CATALOG_A",
            "CREATE USER \"catalog_b\" IDENTIFIED BY \"Own3r_Pass123\"",
            "GRANT UNLIMITED TABLESPACE TO \"catalog_b\"",
            &format!("CREATE USER CATALOG_READER IDENTIFIED BY \"{READER_PASSWORD}\""),
            "GRANT CREATE SESSION TO CATALOG_READER",
            "CREATE TABLE CATALOG_A.ITEMS (ID NUMBER(9) PRIMARY KEY, NAME VARCHAR2(20))",
            "INSERT INTO CATALOG_A.ITEMS VALUES (1, 'one')",
            "INSERT INTO CATALOG_A.ITEMS VALUES (2, NULL)",
            "INSERT INTO CATALOG_A.ITEMS VALUES (3, 'three')",
            "GRANT SELECT ON CATALOG_A.ITEMS TO CATALOG_READER",
            "CREATE TABLE \"catalog_b\".ITEMS (ID NUMBER(9), V VARCHAR2(20))",
            "INSERT INTO \"catalog_b\".ITEMS VALUES (7, 'b')",
            "CREATE TABLE CATALOG_A.\"Order.Lines\" (\"OrderId\" NUMBER(9), \"select\" NUMBER(9))",
            "INSERT INTO CATALOG_A.\"Order.Lines\" VALUES (1, 10)",
            "INSERT INTO CATALOG_A.\"Order.Lines\" VALUES (2, NULL)",
            "CREATE VIEW CATALOG_A.NAMED_ITEMS AS SELECT ID, NAME FROM CATALOG_A.ITEMS WHERE NAME IS NOT NULL",
            "CREATE TABLE CATALOG_A.EMPTY_TABLE (ID NUMBER(9), V VARCHAR2(20))",
            "CREATE TABLE CATALOG_A.SECRET (ID NUMBER(9))",
            "CREATE TABLE CATALOG_A.TMP_LOAD (ID NUMBER(9))",
            "CREATE TABLE CATALOG_A.PERIODS (YM INTERVAL YEAR TO MONTH, DS INTERVAL DAY TO SECOND)",
            // Oracle keeps part of each of these two in a table of its own, which the catalog must not list.
            "CREATE TABLE CATALOG_A.INDEXED (ID NUMBER(9) PRIMARY KEY, V VARCHAR2(4000)) \
             ORGANIZATION INDEX PCTTHRESHOLD 10 OVERFLOW",
            "INSERT INTO CATALOG_A.INDEXED VALUES (1, 'x')",
            "CREATE TYPE CATALOG_A.NUMBER_LIST AS TABLE OF NUMBER",
            "CREATE TABLE CATALOG_A.WITH_LIST (ID NUMBER(9), L CATALOG_A.NUMBER_LIST) \
             NESTED TABLE L STORE AS LIST_STORAGE",
            "INSERT INTO CATALOG_A.WITH_LIST VALUES (1, CATALOG_A.NUMBER_LIST(4, 5))",
            // Oracle moves a column that becomes visible again to the end.
            "CREATE TABLE CATALOG_A.REORDERED (A VARCHAR2(5), B VARCHAR2(5))",
            "INSERT INTO CATALOG_A.REORDERED VALUES ('a', 'b')",
            "ALTER TABLE CATALOG_A.REORDERED MODIFY (A INVISIBLE)",
            "ALTER TABLE CATALOG_A.REORDERED MODIFY (A VISIBLE)",
        ],
    )
}

fn catalog(name: &str, username: &str, password: &str, port: u16) -> Catalog {
    let mut catalog = Catalog::new("oracle".to_string(), name.to_string());
    catalog.params = Some(Params::from_string_map(HashMap::from([
        ("oracle_host".to_string(), "127.0.0.1".to_string()),
        ("oracle_port".to_string(), port.to_string()),
        ("oracle_service_name".to_string(), "FREEPDB1".to_string()),
        ("oracle_username".to_string(), username.to_string()),
        ("oracle_password".to_string(), password.to_string()),
    ])));
    catalog
}

/// Repeats a query until it gives the expected rows, and returns what it last gave if it never does.
async fn eventually(
    rt: &Runtime,
    query: &str,
    expected: &[&str],
    timeout: Duration,
) -> Option<String> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let actual = id_and_value(rt, query).await;
        if matches!(&actual, Ok(rows) if rows == expected) {
            return None;
        }
        if tokio::time::Instant::now() >= deadline {
            return Some(format!(
                "{query}\nafter {timeout:?}, expected {expected:?}\ngot      {actual:?}"
            ));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn listing_failures(rt: &Runtime) -> Vec<String> {
    failures_of(
        rt,
        &[
            (
                MAIN_TABLES,
                &[
                    "CATALOG_A EMPTY_TABLE",
                    "CATALOG_A INDEXED",
                    "CATALOG_A ITEMS",
                    "CATALOG_A NAMED_ITEMS",
                    "CATALOG_A Order.Lines",
                    "CATALOG_A REORDERED",
                    "CATALOG_A WITH_LIST",
                    "catalog_b ITEMS",
                ],
            ),
            (READER_TABLES, &["CATALOG_A ITEMS"]),
            (
                r#"select "ID", "NAME" from ora."CATALOG_A"."ITEMS" order by 1"#,
                &["1 one", "2 NULL", "3 three"],
            ),
            (r#"select * from ora."catalog_b"."ITEMS""#, &["7 b"]),
            (
                r#"select * from ora."CATALOG_A"."Order.Lines" order by 1"#,
                &["1 10", "2 NULL"],
            ),
            (
                r#"select "OrderId", "select" from ora."CATALOG_A"."Order.Lines" where "select" > 1"#,
                &["1 10"],
            ),
            (
                r#"select * from ora."CATALOG_A"."NAMED_ITEMS" order by 1"#,
                &["1 one", "3 three"],
            ),
            (
                r#"select count(*), max("V") from ora."CATALOG_A"."EMPTY_TABLE""#,
                &["0 NULL"],
            ),
            (r#"select * from ora."CATALOG_A"."INDEXED""#, &["1 x"]),
            (
                r#"select "ID", 'list' from ora."CATALOG_A"."WITH_LIST""#,
                &["1 list"],
            ),
            (r#"select * from ora."CATALOG_A"."REORDERED""#, &["b a"]),
            (
                r#"select a."NAME", b."V" from ora."CATALOG_A"."ITEMS" a
                   join ora."catalog_b"."ITEMS" b on a."ID" + 6 = b."ID""#,
                &["one b"],
            ),
            (
                r#"select "ID", "NAME" from reader."CATALOG_A"."ITEMS" where "ID" = 3"#,
                &["3 three"],
            ),
        ],
    )
    .await
}

/// The catalogs follow new, dropped, renamed and altered tables and changed grants at their own
/// refresh, and a query asked before the change sees it too.
async fn refresh_failures(rt: &Runtime, port: u16) -> Result<Vec<String>, anyhow::Error> {
    execute(
        port,
        &[
            "CREATE TABLE CATALOG_A.LATER (ID NUMBER(9), V VARCHAR2(20))",
            "INSERT INTO CATALOG_A.LATER VALUES (1, 'new')",
            "DROP VIEW CATALOG_A.NAMED_ITEMS",
            "DROP TABLE CATALOG_A.EMPTY_TABLE",
            "ALTER TABLE CATALOG_A.ITEMS ADD (ADDED NUMBER(9) DEFAULT 7)",
            "DROP TABLE \"catalog_b\".ITEMS",
            "CREATE TABLE \"catalog_b\".RENAMED (ID NUMBER(9), V VARCHAR2(20))",
            "GRANT SELECT ON CATALOG_A.LATER TO CATALOG_READER",
            "REVOKE SELECT ON CATALOG_A.ITEMS FROM CATALOG_READER",
        ],
    )?;
    let refreshes = Duration::from_secs(100);
    let mut failures = Vec::new();
    failures.extend(
        eventually(
            rt,
            MAIN_TABLES,
            &[
                "CATALOG_A INDEXED",
                "CATALOG_A ITEMS",
                "CATALOG_A LATER",
                "CATALOG_A Order.Lines",
                "CATALOG_A REORDERED",
                "CATALOG_A WITH_LIST",
                "catalog_b RENAMED",
            ],
            refreshes,
        )
        .await,
    );
    failures.extend(eventually(rt, READER_TABLES, &["CATALOG_A LATER"], refreshes).await);
    failures.extend(eventually(rt, ITEM_COLUMNS, &["ITEMS 3"], refreshes).await);
    failures.extend(
        failures_of(
            rt,
            &[
                (
                    r#"select "ID", "ADDED" from ora."CATALOG_A"."ITEMS" order by 1"#,
                    &["1 7", "2 7", "3 7"],
                ),
                (r#"select * from reader."CATALOG_A"."LATER""#, &["1 new"]),
            ],
        )
        .await,
    );
    if let Ok(rows) = id_and_value(rt, r#"select * from ora."catalog_b"."ITEMS""#).await {
        failures.push(format!("a dropped table still answers: {rows:?}"));
    }
    Ok(failures)
}

/// While Oracle cannot be reached, a query fails with Oracle's reason and the catalog keeps its
/// tables. Afterwards the same runtime answers again.
async fn outage_failures(rt: &Runtime, relay: &Relay) -> Vec<String> {
    let mut failures = Vec::new();
    relay.up.send_replace(false);
    match id_and_value(
        rt,
        r#"select max("ID"), 'down' from ora."CATALOG_A"."ITEMS""#,
    )
    .await
    {
        Err(e)
            if e.to_string()
                .contains("Failed to connect to the Oracle server within 30 seconds")
                && e.to_string()
                    .contains("The last connection error in that time: ORA-") => {}
        other => failures.push(format!("a query during an outage gave {other:?}")),
    }
    failures.extend(
        failures_of(rt, &[(ITEM_COLUMNS, &["ITEMS 3"])])
            .await
            .into_iter()
            .map(|failure| format!("during an outage: {failure}")),
    );
    relay.up.send_replace(true);
    failures.extend(
        eventually(
            rt,
            r#"select max("ID"), 'up' from ora."CATALOG_A"."ITEMS""#,
            &["3 up"],
            Duration::from_secs(60),
        )
        .await,
    );
    failures
}

/// Eleven callers wait for a pool of ten through an outage. Once Oracle is back, ten hold the
/// connections, so the eleventh must hear that the pool is busy, not why connecting failed before.
async fn busy_pool_failure(relay: &Relay) -> Result<Option<String>, anyhow::Error> {
    let params = OracleConnectionParams::new(
        common::ORACLE_USERNAME,
        common::ORACLE_ROOT_PASSWORD,
        &format!("//127.0.0.1:{}/FREEPDB1", relay.port),
    );
    let pool = connect(&params, None).await?;
    relay.up.send_replace(false);
    let (results, ()) = tokio::join!(
        futures::future::join_all((0..11).map(|_| pool.get_owned())),
        async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            relay.up.send_replace(true);
        }
    );
    let errors: Vec<String> = results
        .iter()
        .filter_map(|result| result.as_ref().err().map(ToString::to_string))
        .collect();
    let expected = "No connection to the Oracle server was available within 30 seconds. The server may have stopped answering, or running queries may hold all of the connections. For details, visit: https://spiceai.org/docs/components/data-connectors/oracle";
    Ok((errors != [expected]).then(|| format!("a busy pool gave {errors:?}")))
}

/// A table of unsupported types is there, so the catalog must not say that it does not exist.
async fn unsupported_table_failure(port: u16) -> Result<Option<String>, anyhow::Error> {
    let params = OracleConnectionParams::new(
        common::ORACLE_USERNAME,
        common::ORACLE_ROOT_PASSWORD,
        &format!("//127.0.0.1:{port}/FREEPDB1"),
    );
    let pool = Arc::new(connect(&params, None).await?);
    let table = TableReference::partial("CATALOG_A", "PERIODS");
    let message = match OracleTableProvider::new(pool, &table).await {
        Ok(_) => "the table loaded".to_string(),
        Err(e) => e.to_string(),
    };
    let expected = "Failed to retrieve schema: Spice supports none of the column types of table 'CATALOG_A.PERIODS' (INTERVAL DAY(2) TO SECOND(6), INTERVAL YEAR(2) TO MONTH). For the supported types, visit: https://spiceai.org/docs/components/data-connectors/oracle#types";
    Ok((message != expected).then(|| format!("PERIODS: {message}")))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oracle_test_catalog() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;

    test_request_context()
        .scope(async {
            let container = common::start_oracle_docker_container(CONTAINER).await?;
            let port = container.host_port(1521)?;
            retry(
                FibonacciBackoffBuilder::new().max_retries(Some(5)).build(),
                || async { create_users_and_tables(port).map_err(RetryError::transient) },
            )
            .await?;
            let relay = Relay::start(port).await?;

            let mut main = catalog(
                "ora",
                common::ORACLE_USERNAME,
                common::ORACLE_ROOT_PASSWORD,
                relay.port,
            );
            main.include = vec!["CATALOG_A.*".to_string(), "catalog_b.*".to_string()];
            main.exclude = vec!["CATALOG_A.SECRET".to_string(), "*.TMP_*".to_string()];
            let mut reader = catalog("reader", "CATALOG_READER", READER_PASSWORD, relay.port);
            reader.include = vec!["CATALOG_A.*".to_string()];

            let app = AppBuilder::new("oracle_catalog_test")
                .with_catalog(main)
                .with_catalog(reader)
                .build();
            configure_test_datafusion();
            let rt = Runtime::builder().with_app(app).build().await;
            tokio::time::timeout(
                Duration::from_mins(1),
                Arc::new(rt.clone()).load_components(),
            )
            .await
            .map_err(|_| anyhow::anyhow!("Timed out waiting for the catalogs to load"))?;
            runtime_ready_check(&rt).await;

            let mut failures = listing_failures(&rt).await;
            failures.extend(unsupported_table_failure(port).await?);
            failures.extend(refresh_failures(&rt, port).await?);
            failures.extend(outage_failures(&rt, &relay).await);
            failures.extend(busy_pool_failure(&relay).await?);

            container.cleanup().await;
            anyhow::ensure!(failures.is_empty(), "{}", failures.join("\n\n"));
            Ok(())
        })
        .await
}

/// A server that accepts a connection and does not answer must not stop everything else on the
/// runtime. This test's runtime has one thread, so a timer that fires first shows that it is free.
#[tokio::test]
async fn oracle_test_connecting_does_not_hold_the_runtime() -> Result<(), anyhow::Error> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    let server = std::thread::spawn(move || {
        let connection = listener.accept();
        std::thread::sleep(Duration::from_secs(5));
        drop(connection);
    });

    let params =
        OracleConnectionParams::new("user", "password", &format!("//127.0.0.1:{port}/SERVICE"));
    let connecting = connect(&params, None);
    tokio::pin!(connecting);
    tokio::select! {
        biased;
        result = &mut connecting => {
            anyhow::bail!("connecting held the runtime's thread until it ended: {:?}", result.err());
        }
        () = tokio::time::sleep(Duration::from_millis(500)) => {}
    }

    let error = connecting
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a server that never answers let Spice connect"))?;
    server
        .join()
        .map_err(|_| anyhow::anyhow!("the server's thread panicked"))?;
    anyhow::ensure!(
        error
            .to_string()
            .starts_with("Failed to establish connection: "),
        "{error}"
    );
    Ok(())
}
