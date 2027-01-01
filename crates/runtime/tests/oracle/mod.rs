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

use std::sync::Arc;

use data_components::oracle::oracle_connector;
use util::{RetryError, fibonacci_backoff::FibonacciBackoffBuilder, retry};

use crate::init_tracing;
use crate::oracle::common::{
    make_oracle_cloud_dataset, make_oracle_dataset, start_oracle_docker_container,
};
use crate::utils::{
    register_test_connectors, runtime_ready_check, test_request_context, verify_env_secret_exists,
};

pub mod common;

use super::*;
use app::AppBuilder;
use runtime::Runtime;
use tracing::instrument;

const ORACLE_DOCKER_CONTAINER: &str = "runtime-integration-test-oracle";

#[instrument]
async fn init_oracle_db(port: u16) -> Result<(), anyhow::Error> {
    let connector = oracle_connector::new(
        common::ORACLE_USERNAME,
        common::ORACLE_ROOT_PASSWORD,
        format!("//localhost:{port}/FREEPDB1"),
    );

    let client = connector.connect()?;

    // TIMESTAMP(0) WITH LOCAL TIME ZONE data types rely on the current time zone when inserting data.
    // Set a specific test time zone to ensure consistent results.
    let _ = client.execute("ALTER SESSION SET TIME_ZONE = '-07:00'", &[])?;

    // Oracle does not support DROP IF EXISTS syntax
    for table in ["TEST_TABLE", "test_table", "CASE_COLUMNS"] {
        client.execute(
            &format!(
                r#"
        BEGIN
        EXECUTE IMMEDIATE 'DROP TABLE "{table}"';
        EXCEPTION
        WHEN OTHERS THEN
            IF SQLCODE != -942 THEN
                RAISE;
            END IF;
        END;
        "#
            ),
            &[],
        )?;
    }

    // Create test table
    client.execute(
        r#"
            CREATE TABLE "TEST_TABLE" (
                "ID"                        NUMBER PRIMARY KEY,
                "VAL_NUMBER"                NUMBER(10, 2),
                "VAL_INTEGER"               NUMBER(18),
                "VAL_DECIMAL"               DECIMAL(18,4),
                "VAL_FLOAT"                 FLOAT(24),
                "VAL_DOUBLE"                FLOAT(53),
                "VAL_CHAR"                  CHAR(10),
                "VAL_NCHAR"                 NCHAR(10),
                "VAL_VARCHAR2"              VARCHAR2(50),
                "VAL_NVARCHAR2"             NVARCHAR2(50),
                "VAL_CLOB"                  CLOB,
                "VAL_NCLOB"                 NCLOB,
                "VAL_DATE"                  DATE,
                "VAL_TIMESTAMP"             TIMESTAMP(6),
                "VAL_TIMESTAMP_TZ"          TIMESTAMP(6) WITH TIME ZONE,
                "VAL_TIMESTAMP_LOCAL_TZ"    TIMESTAMP(0) WITH LOCAL TIME ZONE,
                "VAL_BINARY_FLOAT"          BINARY_FLOAT,
                "VAL_BINARY_DOUBLE"         BINARY_DOUBLE,
                "VAL_RAW"                   RAW(16),
                "VAL_BLOB"                  BLOB,
                "VAL_BOOL"                  CHAR(1)
            )
            "#,
        &[],
    )?;

    // Insert row 1
    client
        .execute(
            r#"
            INSERT INTO "TEST_TABLE" (
                "ID", "VAL_NUMBER", "VAL_INTEGER", "VAL_DECIMAL", "VAL_FLOAT", "VAL_DOUBLE",
                "VAL_CHAR", "VAL_NCHAR", "VAL_VARCHAR2", "VAL_NVARCHAR2",
                "VAL_CLOB", "VAL_NCLOB", "VAL_DATE", "VAL_TIMESTAMP", "VAL_TIMESTAMP_TZ", "VAL_TIMESTAMP_LOCAL_TZ",
                "VAL_BINARY_FLOAT", "VAL_BINARY_DOUBLE", "VAL_RAW", "VAL_BLOB",
                "VAL_BOOL"
            ) VALUES (
                1, 123.45, 123456789012345678, 555.1234, 3.14, 2.71828,
                'abc', N'def', 'ghi', N'jkl',
                -- VAL_DATE carries a time-of-day: an Oracle DATE is a datetime, and a date-only
                -- mapping would silently truncate this to midnight (regression test for #12096).
                'clobtext', N'nclobtext', TO_DATE('2024-06-27 14:32:11', 'YYYY-MM-DD HH24:MI:SS'), TIMESTAMP '2024-06-27 10:00:00', TIMESTAMP '2024-06-27 10:00:00 -07:00', TIMESTAMP '2024-06-27 10:00:00',
                1.23, 4.56, hextoraw('DEADBEEFDEADBEEFDEADBEEFDEADBEEF'), EMPTY_BLOB(),
                'Y'
            )
            "#,
            &[],
        )?;

    // Insert row 2
    client
        .execute(
            r#"
            INSERT INTO "TEST_TABLE" (
                "ID", "VAL_NUMBER", "VAL_INTEGER", "VAL_DECIMAL", "VAL_FLOAT", "VAL_DOUBLE",
                "VAL_CHAR", "VAL_NCHAR", "VAL_VARCHAR2", "VAL_NVARCHAR2",
                "VAL_CLOB", "VAL_NCLOB", "VAL_DATE", "VAL_TIMESTAMP", "VAL_TIMESTAMP_TZ", "VAL_TIMESTAMP_LOCAL_TZ",
                "VAL_BINARY_FLOAT", "VAL_BINARY_DOUBLE", "VAL_RAW", "VAL_BLOB",
                "VAL_BOOL"
            ) VALUES (
                2, 987.65, -999, 9999.4321, 2.71, 3.14159,
                'xyz', N'pqr', 'stu', N'vwx',
                'clobtext2', N'nclobtext2', DATE '2025-01-01', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-01 00:00:00 +00:00', TIMESTAMP '2025-01-01 00:00:00',
                9.87, 6.54, hextoraw('11223344556677889900AABBCCDDEEFF'), EMPTY_BLOB(),
                'N'
            )
            "#,
            &[],
        )?;

    // Insert row 3 (NULLs)
    client
        .execute(
            r#"
            INSERT INTO "TEST_TABLE" (
                "ID", "VAL_NUMBER", "VAL_INTEGER", "VAL_DECIMAL", "VAL_FLOAT", "VAL_DOUBLE",
                "VAL_CHAR", "VAL_NCHAR", "VAL_VARCHAR2", "VAL_NVARCHAR2",
                "VAL_CLOB", "VAL_NCLOB", "VAL_DATE", "VAL_TIMESTAMP", "VAL_TIMESTAMP_TZ", "VAL_TIMESTAMP_LOCAL_TZ",
                "VAL_BINARY_FLOAT", "VAL_BINARY_DOUBLE", "VAL_RAW", "VAL_BLOB",
                "VAL_BOOL"
            ) VALUES (
                3, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, EMPTY_BLOB(),
                NULL
            )
            "#,
            &[],
        )?;

    // Names that differ from another name only in case. Oracle folds an unquoted name to upper
    // case, so an unquoted `test_table` is "TEST_TABLE" and an unquoted `id` is "ID".
    for statement in [
        r#"CREATE TABLE "test_table" ("ID" NUMBER(18) PRIMARY KEY, "kind" VARCHAR2(20))"#,
        r#"INSERT INTO "test_table" VALUES (11, 'b')"#,
        r#"INSERT INTO "test_table" VALUES (12, 'a')"#,
        r#"INSERT INTO "test_table" VALUES (13, NULL)"#,
        r#"CREATE TABLE "CASE_COLUMNS" ("id" NUMBER(18) PRIMARY KEY, "ID" NUMBER(18), "at" VARCHAR2(20), "Mixed Case" VARCHAR2(20))"#,
        r#"INSERT INTO "CASE_COLUMNS" VALUES (1, 300, 'x', 'p')"#,
        r#"INSERT INTO "CASE_COLUMNS" VALUES (2, 200, 'y', 'q')"#,
        r#"INSERT INTO "CASE_COLUMNS" VALUES (3, 100, NULL, NULL)"#,
    ] {
        client.execute(statement, &[])?;
    }

    // Values that need every digit: a plain `NUMBER` is read at scale 20.
    for statement in [
        "BEGIN EXECUTE IMMEDIATE 'DROP TABLE NUMBERS'; EXCEPTION WHEN OTHERS THEN \
         IF SQLCODE != -942 THEN RAISE; END IF; END;",
        "CREATE TABLE NUMBERS (ID NUMBER(18) PRIMARY KEY, PLAIN NUMBER, SCALE_12 NUMBER(38, 12), HUNDREDS NUMBER(5, -2))",
        "INSERT INTO NUMBERS VALUES (1, 1, 1, 100)",
        "INSERT INTO NUMBERS VALUES (2, -123.45, -0.000000000001, -12300)",
        "INSERT INTO NUMBERS VALUES (3, 123456789012345678, 12345678901234567890123456.123456789012, 9999900)",
        "INSERT INTO NUMBERS VALUES (4, 0.00000000000000000001, 0, 0)",
        "INSERT INTO NUMBERS VALUES (5, 2/3, 0.1, 149)",
        "INSERT INTO NUMBERS VALUES (6, NULL, NULL, NULL)",
    ] {
        client.execute(statement, &[])?;
    }

    // Values with a time zone region name, which Oracle stores as the region and not as an offset.
    for statement in [
        "BEGIN EXECUTE IMMEDIATE 'DROP TABLE REGION_TIMES'; EXCEPTION WHEN OTHERS THEN \
         IF SQLCODE != -942 THEN RAISE; END IF; END;",
        "CREATE TABLE REGION_TIMES (ID NUMBER(18) PRIMARY KEY, AT TIMESTAMP(6) WITH TIME ZONE, AT_SECONDS TIMESTAMP(0) WITH TIME ZONE)",
        "INSERT INTO REGION_TIMES VALUES (1, TIMESTAMP '2026-03-26 21:17:00.123456 UTC', TIMESTAMP '2026-03-26 21:17:00 UTC')",
        "INSERT INTO REGION_TIMES VALUES (2, TIMESTAMP '2024-06-27 10:00:00 America/Chicago', TIMESTAMP '2024-06-27 10:00:00 America/Chicago')",
        "INSERT INTO REGION_TIMES VALUES (3, TIMESTAMP '2024-01-27 10:00:00 America/Chicago', TIMESTAMP '2024-01-27 10:00:00 America/Chicago')",
        "INSERT INTO REGION_TIMES VALUES (4, TIMESTAMP '2024-06-27 10:00:00 +05:30', TIMESTAMP '2024-06-27 10:00:00 +05:30')",
        "INSERT INTO REGION_TIMES VALUES (5, NULL, NULL)",
    ] {
        client.execute(statement, &[])?;
    }

    // Values on which Oracle and Spice answer the same filter differently.
    for statement in [
        "BEGIN EXECUTE IMMEDIATE 'DROP TABLE FILTERS'; EXCEPTION WHEN OTHERS THEN \
         IF SQLCODE != -942 THEN RAISE; END IF; END;",
        "CREATE TABLE FILTERS (ID NUMBER(18) PRIMARY KEY, N NUMBER(9), S VARCHAR2(20), DOC CLOB, AT DATE, BF BINARY_FLOAT)",
        "INSERT INTO FILTERS VALUES (1, 3, 'a', 'x', DATE '2024-01-01', 1.5)",
        "INSERT INTO FILTERS VALUES (2, 2, 'B', 'y', DATE '2024-06-01', -1)",
        "INSERT INTO FILTERS VALUES (3, -3, 'ab', 'z', DATE '1999-12-31', BINARY_FLOAT_NAN)",
        "INSERT INTO FILTERS VALUES (4, NULL, NULL, NULL, NULL, NULL)",
    ] {
        client.execute(statement, &[])?;
    }

    // The most columns an Oracle table can have by default, types that Spice cannot read, a view
    // that takes Oracle 3 seconds to answer, and one that keeps it busy without end for the row with
    // ID 1. That one counts rows, because Oracle does not stop its own SLEEP when interrupted.
    for statement in [
        "BEGIN EXECUTE IMMEDIATE 'DROP TABLE WIDE'; EXCEPTION WHEN OTHERS THEN \
         IF SQLCODE != -942 THEN RAISE; END IF; END;",
        "DECLARE c CLOB; v CLOB; BEGIN \
         FOR k IN 1..1000 LOOP \
           c := c || CASE WHEN k > 1 THEN ',' END || 'C' || k || ' NUMBER(9)'; \
           v := v || CASE WHEN k > 1 THEN ',' END || k; \
         END LOOP; \
         EXECUTE IMMEDIATE 'CREATE TABLE WIDE (' || c || ')'; \
         EXECUTE IMMEDIATE 'INSERT INTO WIDE VALUES (' || v || ')'; END;",
        "BEGIN EXECUTE IMMEDIATE 'DROP TABLE UNSUPPORTED_TYPES'; EXCEPTION WHEN OTHERS THEN \
         IF SQLCODE != -942 THEN RAISE; END IF; END;",
        "CREATE TABLE UNSUPPORTED_TYPES (ID NUMBER(18), YM INTERVAL YEAR TO MONTH, DS INTERVAL DAY TO SECOND, UR UROWID, F BFILE, NAME VARCHAR2(10))",
        "INSERT INTO UNSUPPORTED_TYPES VALUES (1, INTERVAL '1' YEAR, INTERVAL '1' DAY, NULL, NULL, 'kept')",
        "CREATE OR REPLACE FUNCTION SLOW_NUMBER RETURN NUMBER IS BEGIN DBMS_SESSION.SLEEP(3); RETURN 1; END;",
        "CREATE OR REPLACE VIEW SLOW_VIEW AS SELECT SLOW_NUMBER() AS ID FROM DUAL",
        "CREATE OR REPLACE FUNCTION ENDLESS_COUNT RETURN NUMBER IS N NUMBER; BEGIN \
         SELECT COUNT(*) INTO N FROM ALL_OBJECTS A, ALL_OBJECTS B, ALL_OBJECTS C, ALL_OBJECTS D; RETURN N; END;",
        "CREATE OR REPLACE VIEW ENDLESS_VIEW AS SELECT ID, CASE WHEN ID = 1 THEN ENDLESS_COUNT() ELSE 7 END AS N \
         FROM (SELECT CAST(LEVEL - 1 AS NUMBER(9)) AS ID FROM DUAL CONNECT BY LEVEL <= 2)",
    ] {
        client.execute(statement, &[])?;
    }

    // Commit
    client.execute("COMMIT", &[])?;

    Ok(())
}

#[tokio::test]
async fn oracle_test_direct_connection() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;

    test_request_context()
        .scope(async {
            let running_container =
                start_oracle_docker_container(ORACLE_DOCKER_CONTAINER)
                    .await
                    .map_err(|e| {
                        tracing::error!("start_oracle_docker_container: {e}");
                        e
                    })?;
            let port = running_container.host_port(1521)?;
            tracing::debug!("Container started");

            let retry_strategy = FibonacciBackoffBuilder::new().max_retries(Some(5)).build();
            retry(retry_strategy, || async {
                init_oracle_db(port)
                    .await
                    .map_err(RetryError::transient)
            })
            .await
            .map_err(|e| {
                tracing::error!("Failed to initialize Oracle database: {e}");
                e
            })?;

            let federated_ds = make_oracle_dataset("\"TEST_TABLE\"", "test_tbl", port);
            let mut accelerated_ds = make_oracle_dataset("\"TEST_TABLE\"", "test_tbl_accelerated", port);
            accelerated_ds.acceleration = Some(spicepod::acceleration::Acceleration::default());

            let app = AppBuilder::new("oracle_integration_test")
                .with_dataset(federated_ds)
                // Verify that accelerated table can be successfully loaded
                .with_dataset(accelerated_ds)
                .with_dataset(make_oracle_dataset("\"test_table\"", "lower_case_table", port))
                .with_dataset(make_oracle_dataset("\"CASE_COLUMNS\"", "case_columns", port))
                .with_dataset(make_oracle_dataset("\"NUMBERS\"", "numbers", port))
                .with_dataset(make_oracle_dataset("\"REGION_TIMES\"", "region_times", port))
                .with_dataset(make_oracle_dataset("\"FILTERS\"", "filters", port))
                .with_dataset(make_oracle_dataset("\"WIDE\"", "wide", port))
                .with_dataset(make_oracle_dataset(
                    "\"UNSUPPORTED_TYPES\"",
                    "unsupported_types",
                    port,
                ))
                .with_dataset(make_oracle_dataset("\"SLOW_VIEW\"", "slow_view", port))
                .with_dataset(make_oracle_dataset("\"ENDLESS_VIEW\"", "endless_view", port))
                .build();

            configure_test_datafusion();
            let rt = Runtime::builder()
                .with_app(app)
                .build()
                .await;

            let cloned_rt = Arc::new(rt.clone());

            // Set a timeout for the test
            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::Error::msg("Timed out waiting for datasets to load"));
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            run_and_snapshot_query(
                &rt,
                "describe test_tbl",
                "schema",
            )
            .await?;

            run_and_snapshot_query(
                &rt,
                r#"select 
                    "ID"::BIGINT as ID,
                    "VAL_NUMBER", 
                    "VAL_DECIMAL", 
                    "VAL_FLOAT", 
                    "VAL_DOUBLE", 
                    "VAL_INTEGER", 
                    "VAL_CHAR", 
                    "VAL_NCHAR", 
                    "VAL_VARCHAR2", 
                    "VAL_NVARCHAR2", 
                    "VAL_CLOB", 
                    "VAL_NCLOB", 
                    "VAL_DATE", 
                    "VAL_TIMESTAMP", 
                    "VAL_TIMESTAMP_TZ", 
                    "VAL_TIMESTAMP_LOCAL_TZ", 
                    "VAL_BINARY_FLOAT", 
                    "VAL_BINARY_DOUBLE", 
                    "VAL_RAW", 
                    "VAL_BLOB", 
                    "VAL_BOOL" 
                 from test_tbl"#,
                "data",
            )
            .await?;

            run_and_snapshot_query(
                &rt,
                r#"explain select "VAL_NUMBER", "VAL_DECIMAL", "VAL_FLOAT" from test_tbl where "VAL_NUMBER" = 123.45 AND "VAL_FLOAT" > 2.8 AND "VAL_INTEGER" >= 123456789012345678 AND "VAL_DECIMAL" < 10000 AND "VAL_VARCHAR2" = 'ghi' AND "VAL_BOOL" = 'Y' limit 1"#,
                "filters_pushdown_query_plan",
            )
            .await?;

            run_and_snapshot_query(
                &rt,
                r#"select "VAL_NUMBER", "VAL_DECIMAL", "VAL_FLOAT" from test_tbl where "VAL_NUMBER" = 123.45 AND "VAL_FLOAT" > 2.8 AND "VAL_INTEGER" >= 123456789012345678 AND "VAL_DECIMAL" < 10000 AND "VAL_VARCHAR2" = 'ghi' AND "VAL_BOOL" = 'Y' limit 1"#,
                "filters_pushdown_query_result",
            )
            .await?;

            // Sort pushdown: verify ORDER BY is pushed into the federated SQL and SortExec is removed
            run_and_snapshot_query(
                &rt,
                r#"explain select "ID", "VAL_NUMBER", "VAL_VARCHAR2" from test_tbl order by "VAL_NUMBER" desc limit 2"#,
                "sort_pushdown_plan",
            )
            .await?;

            run_and_snapshot_query(
                &rt,
                r#"select "ID", "VAL_NUMBER", "VAL_VARCHAR2" from test_tbl order by "VAL_NUMBER" desc limit 2"#,
                "sort_pushdown_result",
            )
            .await?;

            let mut failures = name_case_failures(&rt).await;
            failures.extend(number_failures(&rt).await);
            failures.extend(region_time_failures(&rt).await);
            failures.extend(filter_failures(&rt).await);
            failures.extend(schema_failures(&rt).await);
            failures.extend(no_column_failures(&rt).await);
            failures.extend(slow_query_failure(&rt).await);
            failures.extend(cancelled_query_failure(&rt).await);

            running_container.cleanup().await;

            anyhow::ensure!(failures.is_empty(), "{}", failures.join("\n\n"));

            Ok(())
        })
        .await
}

/// Reads tables and columns whose names differ from another name only in case, and returns every
/// query that failed or whose rows are not the ones `init_oracle_db` inserted.
async fn name_case_failures(rt: &Runtime) -> Vec<String> {
    let cases: [(&str, &[&str]); 5] = [
        (
            r#"select "ID"::BIGINT as n from lower_case_table order by "ID""#,
            &[
                "+----+", "| n  |", "+----+", "| 11 |", "| 12 |", "| 13 |", "+----+",
            ],
        ),
        (
            r#"select "ID"::BIGINT as n, "kind" from lower_case_table order by "kind" nulls first"#,
            &[
                "+----+------+",
                "| n  | kind |",
                "+----+------+",
                "| 13 |      |",
                "| 12 | a    |",
                "| 11 | b    |",
                "+----+------+",
            ],
        ),
        (
            r#"select "id"::BIGINT as lower, "ID"::BIGINT as upper from case_columns order by "id""#,
            &[
                "+-------+-------+",
                "| lower | upper |",
                "+-------+-------+",
                "| 1     | 300   |",
                "| 2     | 200   |",
                "| 3     | 100   |",
                "+-------+-------+",
            ],
        ),
        (
            r#"select "id"::BIGINT as lower from case_columns order by "id" desc limit 2"#,
            &[
                "+-------+",
                "| lower |",
                "+-------+",
                "| 3     |",
                "| 2     |",
                "+-------+",
            ],
        ),
        (
            r#"select "at", "Mixed Case" from case_columns where "at" = 'y' and "id" = 2"#,
            &[
                "+----+------------+",
                "| at | Mixed Case |",
                "+----+------------+",
                "| y  | q          |",
                "+----+------------+",
            ],
        ),
    ];

    let mut failures = Vec::new();
    for (query, expected) in cases {
        let expected = expected.join("\n");
        match query_to_table(rt, query).await {
            Ok(actual) if actual == expected => {}
            Ok(actual) => failures.push(format!("{query}\nexpected\n{expected}\ngot\n{actual}")),
            Err(e) => failures.push(format!("{query}\nfailed: {e}")),
        }
    }
    failures
}

/// Reads `TIMESTAMP WITH TIME ZONE` values stored with a region name, and returns every query whose
/// rows are not the inserted instants in UTC. Chicago is at UTC-5 in June and at UTC-6 in January.
async fn region_time_failures(rt: &Runtime) -> Vec<String> {
    failures_of(
        rt,
        &[
            (
                r#"select "ID" as id, "AT"::VARCHAR as t from region_times order by "ID""#,
                &[
                    "1 2026-03-26T21:17:00.123456Z",
                    "2 2024-06-27T15:00:00Z",
                    "3 2024-01-27T16:00:00Z",
                    "4 2024-06-27T04:30:00Z",
                    "5 NULL",
                ],
            ),
            (
                r#"select "ID" as id, "AT_SECONDS"::VARCHAR as t from region_times order by "ID""#,
                &[
                    "1 2026-03-26T21:17:00Z",
                    "2 2024-06-27T15:00:00Z",
                    "3 2024-01-27T16:00:00Z",
                    "4 2024-06-27T04:30:00Z",
                    "5 NULL",
                ],
            ),
            // Oracle sorts these rows itself.
            (
                r#"select "ID" as id, "AT"::VARCHAR as t from region_times order by "AT" desc nulls last limit 3"#,
                &[
                    "1 2026-03-26T21:17:00.123456Z",
                    "2 2024-06-27T15:00:00Z",
                    "4 2024-06-27T04:30:00Z",
                ],
            ),
        ],
    )
    .await
}

/// Filters that Oracle would reject or answer with other rows, and returns every query whose rows
/// are not the inserted ones that match.
async fn filter_failures(rt: &Runtime) -> Vec<String> {
    failures_of(
        rt,
        &[
            // 3 / 2 is 1 in Spice and 1.5 in Oracle.
            (
                r#"select "ID" as id, "N" as n from filters where "N" / 2 = 1 order by "ID""#,
                &["1 3", "2 2"],
            ),
            (
                r#"select "ID" as id, "N" as n from filters where "N" % 2 = 1 order by "ID""#,
                &["1 3"],
            ),
            // Oracle reads '' as NULL.
            (
                r#"select "ID" as id, "S" as s from filters where "S" > '' order by "ID""#,
                &["1 a", "2 B", "3 ab"],
            ),
            (
                r#"select "ID" as id, "S" as s from filters where character_length("S") = 1 order by "ID""#,
                &["1 a", "2 B"],
            ),
            (
                r#"select "ID" as id, "N" as n from filters where "N"::VARCHAR = '-3'"#,
                &["3 -3"],
            ),
            (
                r#"select "ID" as id, "DOC" as doc from filters where "DOC" = 'y'"#,
                &["2 y"],
            ),
            (
                r#"select "ID" as id, "N" as n from filters where date_part('year', "AT") = 2024 order by "ID""#,
                &["1 3", "2 2"],
            ),
            // NaN sorts above every number, in Oracle too.
            (
                r#"select "ID" as id, "S" as s from filters where "BF" > 0.1 order by "ID""#,
                &["1 a", "3 ab"],
            ),
            // Oracle evaluates this one.
            (
                r#"select "ID" as id, "S" as s from filters where "N" >= 2 and "S" = 'a'"#,
                &["1 a"],
            ),
        ],
    )
    .await
}

/// Every column of a table with 1,000 is read, and only the columns of supported types.
async fn schema_failures(rt: &Runtime) -> Vec<String> {
    failures_of(
        rt,
        &[
            (r#"select "C1", "C1000" from wide"#, &["1 1000"]),
            (
                "select table_name, count(*) from information_schema.columns \
                 where table_name in ('wide', 'unsupported_types') group by 1 order by 1",
                &["unsupported_types 2", "wide 1000"],
            ),
            ("select * from unsupported_types", &["1 kept"]),
        ],
    )
    .await
}

/// A query that needs no column of a table still counts its rows, and that table's columns do not
/// take the place of another's.
async fn no_column_failures(rt: &Runtime) -> Vec<String> {
    failures_of(
        rt,
        &[
            (
                r#"select f."ID" + 0 as id, f."N" as n from lower_case_table l cross join filters f where f."N" = 2"#,
                &["2 2", "2 2", "2 2"],
            ),
            (
                r#"select l."ID" + 0 as id, l."kind" as kind from lower_case_table l cross join (select 1 from filters limit 2) f where l."kind" = 'b'"#,
                &["11 b", "11 b"],
            ),
            (
                "select 'x' as x, 'y' as y from lower_case_table",
                &["x y", "x y", "x y"],
            ),
        ],
    )
    .await
}

/// While Oracle works on a query, the thread that waits for it must be free for others. The test's
/// runtime has one thread, so a timer that fires before the slow query returns shows that it is.
async fn slow_query_failure(rt: &Runtime) -> Option<String> {
    let slow = query_to_table(rt, r#"select "ID"::BIGINT as id from slow_view"#);
    tokio::pin!(slow);
    let timer = tokio::time::sleep(std::time::Duration::from_millis(500));
    tokio::select! {
        biased;
        result = &mut slow => {
            return Some(format!("a slow Oracle query held the runtime's thread: {result:?}"));
        }
        () = timer => {}
    }
    match slow.await {
        Ok(table) if table.contains("| 1  |") => None,
        other => Some(format!("slow_view: {other:?}")),
    }
}

/// Cancelled queries give their connections back at once. There are as many as the dataset's pool
/// has connections, each would keep its own without end, and a query waits 30 seconds for one.
async fn cancelled_query_failure(rt: &Runtime) -> Option<String> {
    let endless = futures::future::join_all((0..10).map(|_| {
        query_to_table(
            rt,
            r#"select "N"::BIGINT as n from endless_view where "ID" = 1"#,
        )
    }));
    if let Ok(results) = tokio::time::timeout(std::time::Duration::from_secs(3), endless).await {
        return Some(format!("endless_view answered: {results:?}"));
    }
    match query_to_table(
        rt,
        r#"select "N"::BIGINT as n from endless_view where "ID" = 0"#,
    )
    .await
    {
        Ok(table) if table.contains("| 7 |") => None,
        other => Some(format!("after 10 cancelled queries: {other:?}")),
    }
}

/// Reads `NUMBER` columns, and returns every query whose rows are not the values `init_oracle_db`
/// inserted. 2/3 has more digits than the scale of 20, and rounds as Oracle's own `CAST` does.
async fn number_failures(rt: &Runtime) -> Vec<String> {
    let cases: [(&str, &[&str]); 4] = [
        (
            r#"select "ID" as id, "PLAIN"::VARCHAR as n from numbers order by "ID""#,
            &[
                "1 1.00000000000000000000",
                "2 -123.45000000000000000000",
                "3 123456789012345678.00000000000000000000",
                "4 0.00000000000000000001",
                "5 0.66666666666666666667",
                "6 NULL",
            ],
        ),
        (
            r#"select "ID" as id, "SCALE_12"::VARCHAR as n from numbers order by "ID""#,
            &[
                "1 1.000000000000",
                "2 -0.000000000001",
                "3 12345678901234567890123456.123456789012",
                "4 0.000000000000",
                "5 0.100000000000",
                "6 NULL",
            ],
        ),
        // Oracle itself rounds 149 to 100 when it stores it in a NUMBER(5, -2).
        (
            r#"select "ID" as id, "HUNDREDS"::BIGINT as n from numbers order by "ID""#,
            &["1 100", "2 -12300", "3 9999900", "4 0", "5 100", "6 NULL"],
        ),
        // Spice evaluates this filter itself, on the values it accelerated.
        (
            r#"select "ID"::BIGINT as id, "VAL_VARCHAR2" as n from test_tbl_accelerated where "ID" = 2"#,
            &["2 stu"],
        ),
    ];

    failures_of(rt, &cases).await
}

/// Runs queries with two columns, and returns every one that failed or gave other rows.
async fn failures_of(rt: &Runtime, cases: &[(&str, &[&str])]) -> Vec<String> {
    let mut failures = Vec::new();
    for (query, expected) in cases {
        match id_and_value(rt, query).await {
            Ok(actual) if actual == *expected => {}
            Ok(actual) => {
                failures.push(format!(
                    "{query}\nexpected {expected:?}\ngot      {actual:?}"
                ));
            }
            Err(e) => failures.push(format!("{query}\nfailed: {e}")),
        }
    }
    failures
}

/// The rows of a query with two columns, each row as its values separated by a space.
async fn id_and_value(rt: &Runtime, query: &str) -> Result<Vec<String>, anyhow::Error> {
    use arrow::util::display::{ArrayFormatter, FormatOptions};

    let result = rt.datafusion().query_builder(query).build().run().await?;
    let batches = result.data.try_collect::<Vec<_>>().await?;

    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for batch in &batches {
        let id = ArrayFormatter::try_new(batch.column(0), &options)?;
        let value = ArrayFormatter::try_new(batch.column(1), &options)?;
        for row in 0..batch.num_rows() {
            rows.push(format!("{} {}", id.value(row), value.value(row)));
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn oracle_test_cloud_mtls() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;

    for env_var in [
        "ORACLE_CLOUD_CONNECTION_STRING",
        "ORACLE_CLOUD_USERNAME",
        "ORACLE_CLOUD_PASSWORD",
        "ORACLE_CLOUD_WALLET_SSO_CERT",
    ] {
        verify_env_secret_exists(env_var)
            .await
            .map_err(anyhow::Error::msg)?;
    }

    test_request_context()
        .scope(async {
            let ds = make_oracle_cloud_dataset("\"NATION\"", "nation");

            let app = AppBuilder::new("oracle_cloud_test")
                .with_dataset(ds)
                .build();

            configure_test_datafusion();
            let rt = Runtime::builder().with_app(app).build().await;

            let cloned_rt = Arc::new(rt.clone());

            // Set a timeout for the test
            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::Error::msg("Timed out waiting for datasets to load"));
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            run_and_snapshot_query(
                &rt,
                "select N_NAME, N_COMMENT from nation order by N_NAME limit 5",
                "oracle_cloud_query_result",
            )
            .await?;

            Ok(())
        })
        .await
}

async fn run_and_snapshot_query(
    rt: &Runtime,
    query: &str,
    test_name: &str,
) -> Result<(), anyhow::Error> {
    let formatted = query_to_table(rt, query).await?;
    insta::assert_snapshot!(test_name, formatted);
    Ok(())
}

async fn query_to_table(rt: &Runtime, query: &str) -> Result<String, anyhow::Error> {
    let query_result = rt
        .datafusion()
        .query_builder(query)
        .build()
        .run()
        .await
        .map_err(|e| anyhow::anyhow!(e))?;

    let data = query_result.data.try_collect::<Vec<_>>().await?;

    Ok(arrow::util::pretty::pretty_format_batches(&data)
        .map_err(|e| anyhow::Error::msg(e.to_string()))?
        .to_string())
}
