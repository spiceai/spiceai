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

//! Integration tests for DELETE and UPDATE DML operations through the Spice runtime
//! with a Postgres source.
//!
//! Tests cover two access patterns:
//!
//! - **Write-through (no acceleration)**: The dataset is backed directly by Postgres
//!   with `access: ReadWrite`. DML goes straight to Postgres.
//!
//! - **Write-through with `Cayenne` acceleration**: The dataset has a `Cayenne` local
//!   accelerator and `write_mode: WriteThrough`. For non-Cayenne engines this falls
//!   through to `FederatedOnly` (DML to Postgres only); an explicit refresh re-syncs
//!   the `Cayenne` accelerator afterward.
//!
//! The key regression being tested: `DataFusion`'s `PushDownFilter` optimizer moves
//! `Filter` nodes into `TableScan.filters`. The Spice runtime's
//! `CacheInvalidationExtensionPlanner` must extract those filters correctly so that
//! DELETE/UPDATE WHERE clauses are not silently dropped.

use std::{collections::HashMap, sync::Arc, time::Duration};

use app::AppBuilder;
use datafusion::{
    assert_batches_eq, common::TableReference, execution::context::SessionContext,
    logical_expr::dml::InsertOp, physical_plan::collect,
};
use datafusion_table_providers::{
    postgres::PostgresTableFactory,
    sql::db_connection_pool::dbconnection::DbConnection,
    util::{column_reference::ColumnReference, on_conflict::OnConflict},
};
use futures::TryStreamExt;
use secrecy::ExposeSecret;
use spicepod::{
    acceleration::{Acceleration, RefreshMode, WriteMode},
    component::{access::AccessMode, dataset::Dataset},
    param::{ParamValue, Params},
};
use tokio_postgres::error::SqlState;

use crate::{
    configure_test_datafusion, init_tracing,
    postgres::common::{self, get_pg_params},
    utils::{register_test_connectors, run_query, runtime_ready_check, test_request_context},
};

// ── helpers ──────────────────────────────────────────────────────────────────

/// Build a Postgres-backed dataset with `access: ReadWrite` (no acceleration).
pub(super) fn write_through_dataset(port: usize, table: &str, name: &str) -> Dataset {
    let mut ds = Dataset::new(format!("postgres:{table}"), name.to_string());
    ds.access = AccessMode::ReadWrite;
    ds.params = Some(Params::from_string_map(
        get_pg_params(port)
            .into_iter()
            .map(|(k, v)| (k, v.expose_secret().to_string()))
            .collect::<HashMap<String, String>>(),
    ));
    ds
}

/// Build a Postgres-backed dataset with `Cayenne` acceleration, write-through mode,
/// and upsert on the `id` primary key.
fn write_through_duckdb_dataset(port: usize, table: &str, name: &str) -> Dataset {
    let mut ds = write_through_dataset(port, table, name);
    ds.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        refresh_mode: Some(RefreshMode::Full),
        write_mode: WriteMode::WriteThrough,
        ..Acceleration::default()
    });
    ds
}

/// Start the runtime with a single dataset and wait until it is ready.
pub(super) async fn start_runtime(
    dataset: Dataset,
) -> Result<Arc<runtime::Runtime>, anyhow::Error> {
    register_test_connectors().await;
    let app = AppBuilder::new("postgres_dml_test")
        .with_dataset(dataset)
        .build();

    configure_test_datafusion();
    let rt = Arc::new(runtime::Runtime::builder().with_app(app).build().await);

    tokio::select! {
        () = tokio::time::sleep(Duration::from_mins(2)) => {
            return Err(anyhow::anyhow!("Timed out waiting for datasets to load"));
        }
        () = Arc::clone(&rt).load_components() => {}
    }

    runtime_ready_check(&rt).await;
    Ok(rt)
}

/// Seed three rows into the named Postgres table.
async fn seed_items(
    pool: &datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool,
    table: &str,
) -> Result<(), anyhow::Error> {
    let conn = pool
        .connect_direct()
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    conn.conn
        .execute(
            &format!(
                "CREATE TABLE {table} (id INT PRIMARY KEY, name TEXT NOT NULL, value INT NOT NULL)"
            ),
            &[],
        )
        .await?;
    conn.conn
        .execute(
            &format!(
                "INSERT INTO {table} VALUES (1, 'alpha', 10), (2, 'beta', 20), (3, 'gamma', 30)"
            ),
            &[],
        )
        .await?;
    Ok(())
}

/// Trigger a full refresh of the named dataset and wait for it to complete.
async fn refresh_dataset(rt: &runtime::Runtime, name: &str) -> Result<(), anyhow::Error> {
    let notifier = rt
        .datafusion()
        .refresh_table(&TableReference::from(name), None)
        .await?;
    notifier
        .ok_or_else(|| anyhow::anyhow!("no completion notifier for {name}"))?
        .wait()
        .await;
    Ok(())
}

/// Query rows directly from Postgres to verify the source state.
async fn pg_rows(
    pool: &datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool,
    table: &str,
) -> Result<Vec<arrow::array::RecordBatch>, anyhow::Error> {
    let conn = pool
        .connect_direct()
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let async_conn = conn
        .as_async()
        .ok_or_else(|| anyhow::anyhow!("no async conn"))?;
    let batches = async_conn
        .query_arrow(
            &format!("SELECT id, name, value FROM {table} ORDER BY id"),
            &[],
            None,
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?
        .try_collect::<Vec<_>>()
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(batches)
}

// ── write-through (no acceleration) tests ────────────────────────────────────

/// DELETE with a WHERE clause must remove only the matching row, not all rows.
///
/// Regression: `DataFusion`'s `PushDownFilter` moved the WHERE predicate into
/// TableScan.filters. `extract_dml_filters` only checked Filter nodes, so the
/// WHERE clause was silently dropped and all rows were deleted.
#[tokio::test]
async fn test_postgres_write_through_delete_with_where() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = usize::from(container.host_port(5432)?);
            let pool = common::get_postgres_connection_pool(port, None).await?;
            seed_items(&pool, "items").await?;

            let rt = start_runtime(write_through_dataset(port, "items", "items")).await?;

            // Delete only id=2
            let result = run_query(&rt, "DELETE FROM items WHERE id = 2").await?;
            assert_batches_eq!(
                &[
                    "+-------+",
                    "| count |",
                    "+-------+",
                    "| 1     |",
                    "+-------+",
                ],
                &result
            );

            // Verify via Spice
            let rows = run_query(&rt, "SELECT id, name, value FROM items ORDER BY id").await?;
            assert_batches_eq!(
                &[
                    "+----+-------+-------+",
                    "| id | name  | value |",
                    "+----+-------+-------+",
                    "| 1  | alpha | 10    |",
                    "| 3  | gamma | 30    |",
                    "+----+-------+-------+",
                ],
                &rows
            );

            // Verify directly in Postgres
            let pg_result = pg_rows(&pool, "items").await?;
            assert_batches_eq!(
                &[
                    "+----+-------+-------+",
                    "| id | name  | value |",
                    "+----+-------+-------+",
                    "| 1  | alpha | 10    |",
                    "| 3  | gamma | 30    |",
                    "+----+-------+-------+",
                ],
                &pg_result
            );

            Ok(())
        })
        .await
}

/// UPDATE with a WHERE clause must modify only the matching row.
///
/// Same regression as DELETE: the WHERE predicate in TableScan.filters was
/// ignored, causing all rows to be updated.
#[tokio::test]
async fn test_postgres_write_through_update_with_where() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = usize::from(container.host_port(5432)?);
            let pool = common::get_postgres_connection_pool(port, None).await?;
            seed_items(&pool, "items").await?;

            let rt = start_runtime(write_through_dataset(port, "items", "items")).await?;

            // Update only id=1
            let result = run_query(
                &rt,
                "UPDATE items SET name = 'updated', value = 99 WHERE id = 1",
            )
            .await?;
            assert_batches_eq!(
                &[
                    "+-------+",
                    "| count |",
                    "+-------+",
                    "| 1     |",
                    "+-------+",
                ],
                &result
            );

            // Verify via Spice
            let rows = run_query(&rt, "SELECT id, name, value FROM items ORDER BY id").await?;
            assert_batches_eq!(
                &[
                    "+----+---------+-------+",
                    "| id | name    | value |",
                    "+----+---------+-------+",
                    "| 1  | updated | 99    |",
                    "| 2  | beta    | 20    |",
                    "| 3  | gamma   | 30    |",
                    "+----+---------+-------+",
                ],
                &rows
            );

            // Verify directly in Postgres
            let pg_result = pg_rows(&pool, "items").await?;
            assert_batches_eq!(
                &[
                    "+----+---------+-------+",
                    "| id | name    | value |",
                    "+----+---------+-------+",
                    "| 1  | updated | 99    |",
                    "| 2  | beta    | 20    |",
                    "| 3  | gamma   | 30    |",
                    "+----+---------+-------+",
                ],
                &pg_result
            );

            Ok(())
        })
        .await
}

/// DELETE without a WHERE clause must delete all rows.
#[tokio::test]
async fn test_postgres_write_through_delete_all() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = usize::from(container.host_port(5432)?);
            let pool = common::get_postgres_connection_pool(port, None).await?;
            seed_items(&pool, "items").await?;

            let rt = start_runtime(write_through_dataset(port, "items", "items")).await?;

            let result = run_query(&rt, "DELETE FROM items").await?;
            assert_batches_eq!(
                &[
                    "+-------+",
                    "| count |",
                    "+-------+",
                    "| 3     |",
                    "+-------+",
                ],
                &result
            );

            let rows = run_query(&rt, "SELECT id FROM items ORDER BY id").await?;
            assert_batches_eq!(&["++", "++"], &rows);

            Ok(())
        })
        .await
}

// ── Cayenne-accelerated write-through tests ────────────────────────────────────

/// DELETE with WHERE on a Cayenne-accelerated dataset with write-through mode.
///
/// For `Cayenne` + Full refresh, `WriteThrough` falls through to `FederatedOnly`:
/// the DELETE is routed to Postgres only. A manual refresh is triggered to
/// re-sync the `Cayenne` accelerator from the updated Postgres source, after
/// which queries through the runtime read the correct (post-delete) data.
#[tokio::test]
async fn test_postgres_cayenne_accel_delete_with_where() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = usize::from(container.host_port(5432)?);
            let pool = common::get_postgres_connection_pool(port, None).await?;
            seed_items(&pool, "items").await?;

            let rt = start_runtime(write_through_duckdb_dataset(port, "items", "items")).await?;

            // Delete only id=3
            let result = run_query(&rt, "DELETE FROM items WHERE id = 3").await?;
            assert_batches_eq!(
                &[
                    "+-------+",
                    "| count |",
                    "+-------+",
                    "| 1     |",
                    "+-------+",
                ],
                &result
            );

            // Postgres source reflects the deletion
            let pg_result = pg_rows(&pool, "items").await?;
            assert_batches_eq!(
                &[
                    "+----+-------+-------+",
                    "| id | name  | value |",
                    "+----+-------+-------+",
                    "| 1  | alpha | 10    |",
                    "| 2  | beta  | 20    |",
                    "+----+-------+-------+",
                ],
                &pg_result
            );

            // Re-sync the Cayenne accelerator from the updated Postgres source
            refresh_dataset(&rt, "items").await?;

            // Accelerator reflects the deletion
            let rows = run_query(&rt, "SELECT id, name, value FROM items ORDER BY id").await?;
            assert_batches_eq!(
                &[
                    "+----+-------+-------+",
                    "| id | name  | value |",
                    "+----+-------+-------+",
                    "| 1  | alpha | 10    |",
                    "| 2  | beta  | 20    |",
                    "+----+-------+-------+",
                ],
                &rows
            );

            Ok(())
        })
        .await
}

/// UPDATE with WHERE on a Cayenne-accelerated dataset with write-through mode.
///
/// Same `FederatedOnly` routing as the delete test: UPDATE goes to Postgres, then
/// an explicit refresh re-syncs `Cayenne`.
#[tokio::test]
async fn test_postgres_cayenne_accel_update_with_where() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = usize::from(container.host_port(5432)?);
            let pool = common::get_postgres_connection_pool(port, None).await?;
            seed_items(&pool, "items").await?;

            let rt = start_runtime(write_through_duckdb_dataset(port, "items", "items")).await?;

            // Update only id=2
            let result = run_query(
                &rt,
                "UPDATE items SET name = 'modified', value = 42 WHERE id = 2",
            )
            .await?;
            assert_batches_eq!(
                &[
                    "+-------+",
                    "| count |",
                    "+-------+",
                    "| 1     |",
                    "+-------+",
                ],
                &result
            );

            // Postgres source reflects the update
            let pg_result = pg_rows(&pool, "items").await?;
            assert_batches_eq!(
                &[
                    "+----+----------+-------+",
                    "| id | name     | value |",
                    "+----+----------+-------+",
                    "| 1  | alpha    | 10    |",
                    "| 2  | modified | 42    |",
                    "| 3  | gamma    | 30    |",
                    "+----+----------+-------+",
                ],
                &pg_result
            );

            // Re-sync the Cayenne accelerator from the updated Postgres source
            refresh_dataset(&rt, "items").await?;

            // Accelerator reflects the update
            let rows = run_query(&rt, "SELECT id, name, value FROM items ORDER BY id").await?;
            assert_batches_eq!(
                &[
                    "+----+----------+-------+",
                    "| id | name     | value |",
                    "+----+----------+-------+",
                    "| 1  | alpha    | 10    |",
                    "| 2  | modified | 42    |",
                    "| 3  | gamma    | 30    |",
                    "+----+----------+-------+",
                ],
                &rows
            );

            Ok(())
        })
        .await
}

/// UPDATE without a WHERE clause must update all rows.
///
/// Same `FederatedOnly` routing: UPDATE goes to Postgres, explicit refresh
/// re-syncs `Cayenne`.
#[tokio::test]
async fn test_postgres_cayenne_accel_update_all() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = usize::from(container.host_port(5432)?);
            let pool = common::get_postgres_connection_pool(port, None).await?;
            seed_items(&pool, "items").await?;

            let rt = start_runtime(write_through_duckdb_dataset(port, "items", "items")).await?;

            let result = run_query(&rt, "UPDATE items SET value = 0").await?;
            assert_batches_eq!(
                &[
                    "+-------+",
                    "| count |",
                    "+-------+",
                    "| 3     |",
                    "+-------+",
                ],
                &result
            );

            let pg_result = pg_rows(&pool, "items").await?;
            assert_batches_eq!(
                &[
                    "+----+-------+-------+",
                    "| id | name  | value |",
                    "+----+-------+-------+",
                    "| 1  | alpha | 0     |",
                    "| 2  | beta  | 0     |",
                    "| 3  | gamma | 0     |",
                    "+----+-------+-------+",
                ],
                &pg_result
            );

            // Re-sync the Cayenne accelerator from the updated Postgres source
            refresh_dataset(&rt, "items").await?;

            // Accelerator reflects the bulk update
            let rows = run_query(&rt, "SELECT id, name, value FROM items ORDER BY id").await?;
            assert_batches_eq!(
                &[
                    "+----+-------+-------+",
                    "| id | name  | value |",
                    "+----+-------+-------+",
                    "| 1  | alpha | 0     |",
                    "| 2  | beta  | 0     |",
                    "| 3  | gamma | 0     |",
                    "+----+-------+-------+",
                ],
                &rows
            );

            Ok(())
        })
        .await
}

// ── names and write modes ────────────────────────────────────────────────────

/// `UPDATE` and `DELETE` address the table the dataset names: the schema, table
/// and column names reach `PostgreSQL` as given, quotes included. A table of the
/// same name in the default schema keeps its rows, and `PostgreSQL` running the
/// same statements itself on a copy ends with the same rows.
#[tokio::test]
async fn test_postgres_dml_addresses_quoted_names_in_their_schema() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;

            let (target, decoy, oracle) =
                (r#"sales."it""ems""#, r#"public."it""ems""#, "sales.oracle");
            client.batch_execute("CREATE SCHEMA sales").await?;
            for table in [target, decoy, oracle] {
                client
                    .batch_execute(&format!(
                        r#"CREATE TABLE {table} (id INT PRIMARY KEY, "na""me" TEXT);
                           INSERT INTO {table} VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')"#
                    ))
                    .await?;
            }

            let rt = start_runtime(write_through_dataset(
                usize::from(port),
                target,
                "quoted_items",
            ))
            .await?;
            for statement in [
                r#"UPDATE {t} SET "na""me" = 'changed' WHERE "na""me" = 'beta'"#,
                r#"DELETE FROM {t} WHERE "na""me" = 'alpha'"#,
            ] {
                run_query(&rt, &statement.replace("{t}", "quoted_items")).await?;
                let changed = client
                    .execute(&statement.replace("{t}", oracle), &[])
                    .await?;
                assert_eq!(changed, 1, "{statement}");
            }

            let mut rows = Vec::new();
            for table in [target, decoy, oracle] {
                rows.push(
                    client
                        .query(
                            &format!(r#"SELECT id, "na""me" FROM {table} ORDER BY id"#),
                            &[],
                        )
                        .await?
                        .iter()
                        .map(|row| (row.get(0), row.get(1)))
                        .collect::<Vec<(i32, String)>>(),
                );
            }
            assert_eq!(rows[0], rows[2], "the rows of the dataset's table");
            assert_eq!(
                rows[1],
                [
                    (1, "alpha".to_string()),
                    (2, "beta".to_string()),
                    (3, "gamma".to_string())
                ],
                "the table of the same name in the default schema has to keep its rows"
            );

            rt.shutdown().await;
            container.cleanup().await;
            Ok(())
        })
        .await
}

/// `InsertOp::Replace` promises that an incoming row takes the place of the one
/// with its key. The writer can keep that promise only with an upsert target, so
/// without one it refuses instead of appending a second row or keeping the old.
#[tokio::test]
async fn test_postgres_replace_needs_an_upsert_target() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;
            let pool =
                Arc::new(common::get_postgres_connection_pool(usize::from(port), None).await?);
            #[expect(
                clippy::disallowed_methods,
                reason = "test fixture: only writes through the factory"
            )]
            let factory = PostgresTableFactory::new(Arc::clone(&pool));
            let ctx = SessionContext::new();

            let id = || ColumnReference::new(vec!["id".to_string()]);
            for (label, on_conflict, refused) in [
                ("no target", None, true),
                ("do nothing", Some(OnConflict::DoNothing(id())), true),
                ("upsert", Some(OnConflict::Upsert(id())), false),
            ] {
                // Without a unique key a plain append would go through, so a
                // refusal can only come from the writer.
                let key = if refused { "" } else { "PRIMARY KEY" };
                client
                    .batch_execute(&format!(
                        "DROP TABLE IF EXISTS replaced; \
                         CREATE TABLE replaced (id INT {key}, name TEXT); \
                         INSERT INTO replaced VALUES (1, 'old')"
                    ))
                    .await?;
                let provider = factory
                    .read_write_table_provider_with_on_conflict(
                        TableReference::bare("replaced"),
                        on_conflict,
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
                let input = ctx
                    .sql("SELECT arrow_cast(1, 'Int32') AS id, arrow_cast('new', 'Utf8') AS name")
                    .await?
                    .create_physical_plan()
                    .await?;

                let error = match provider
                    .insert_into(&ctx.state(), input, InsertOp::Replace)
                    .await
                {
                    Ok(plan) => {
                        collect(plan, ctx.task_ctx()).await?;
                        None
                    }
                    Err(e) => Some(e.strip_backtrace()),
                };
                let rows = client
                    .query("SELECT id, name FROM replaced ORDER BY id, name", &[])
                    .await?
                    .iter()
                    .map(|row| (row.get(0), row.get(1)))
                    .collect::<Vec<(i32, String)>>();

                let (expected_error, expected_name) = if refused {
                    (
                        Some(
                            "This feature is not implemented: InsertOp::Replace requires an \
                             on_conflict upsert target on the Postgres writer"
                                .to_string(),
                        ),
                        "old",
                    )
                } else {
                    (None, "new")
                };
                assert_eq!(
                    (error, rows),
                    (expected_error, vec![(1, expected_name.to_string())]),
                    "{label}"
                );
            }

            container.cleanup().await;
            Ok(())
        })
        .await
}

// ── connections ──────────────────────────────────────────────────────────────

/// A server without a free connection slot is up, so queries wait for one. A server that is
/// down fails a query at once.
#[tokio::test]
async fn test_postgres_queries_wait_for_a_slot_and_fail_when_the_server_is_down()
-> Result<(), anyhow::Error> {
    const QUERIES: usize = 6;
    const QUERIES_WHILE_DOWN: usize = 40;
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;
            client
                .batch_execute(&format!(
                    "CREATE VIEW slow AS SELECT 7 AS id, pg_sleep(1)::text AS slept; \
                     CREATE ROLE limited LOGIN PASSWORD '{}'; GRANT SELECT ON slow TO limited",
                    common::PG_PASSWORD
                ))
                .await?;

            let mut dataset = write_through_dataset(usize::from(port), "slow", "slow");
            dataset.access = AccessMode::Read;
            if let Some(params) = dataset.params.as_mut() {
                // One address: with two, the error of the last one tried hides the server's answer.
                for (key, value) in [("pg_user", "limited"), ("pg_host", "127.0.0.1")] {
                    params
                        .data
                        .insert(key.to_string(), ParamValue::String(value.to_string()));
                }
            }
            let rt = start_runtime(dataset).await?;

            // The role keeps the connections it has and gets no other.
            client
                .batch_execute("ALTER ROLE limited CONNECTION LIMIT 1")
                .await?;
            let open: i64 = client
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE usename = 'limited'",
                    &[],
                )
                .await?
                .get(0);
            assert!(
                (1..3).contains(&open),
                "{open} connections are open, so some of {QUERIES} queries need no new one"
            );
            let refused = tokio_postgres::Config::new()
                .host("127.0.0.1")
                .port(port)
                .user("limited")
                .password(common::PG_PASSWORD)
                .dbname("postgres")
                .connect(tokio_postgres::NoTls)
                .await
                .err()
                .and_then(|error| error.code().cloned());
            assert_eq!(refused, Some(SqlState::TOO_MANY_CONNECTIONS));
            let sql = |n: usize| format!("SELECT id + {n} AS id, slept FROM slow");
            let read = futures::future::join_all((0..QUERIES).map(|n| {
                let rt = Arc::clone(&rt);
                async move { run_query(&rt, &sql(n)).await }
            }))
            .await;
            for (n, batches) in read.into_iter().enumerate() {
                let id = (7 + n).to_string();
                let row = format!("| {id:<2} |       |");
                assert_batches_eq!(
                    [
                        "+----+-------+",
                        "| id | slept |",
                        "+----+-------+",
                        &row,
                        "+----+-------+"
                    ],
                    &batches?
                );
            }

            container.stop().await?;
            let started = std::time::Instant::now();
            for n in 0..QUERIES_WHILE_DOWN {
                let error = run_query(&rt, &sql(QUERIES + n))
                    .await
                    .expect_err("no server")
                    .to_string();
                assert!(
                    error.contains("Ensure the PostgreSQL server is running and reachable.")
                        && !error.contains("timed out"),
                    "query {n}: {error}"
                );
            }
            let elapsed = started.elapsed();
            eprintln!("{QUERIES_WHILE_DOWN} queries on the stopped server took {elapsed:?}");
            // Under half of the two minutes these take when the pool retries on its own.
            assert!(
                elapsed < Duration::from_secs(50),
                "{QUERIES_WHILE_DOWN} queries failed after {elapsed:?}"
            );

            rt.shutdown().await;
            container.cleanup().await;
            Ok(())
        })
        .await
}

#[tokio::test]
async fn test_postgres_pool_opens_the_idle_connections_asked_for() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;
            client
                .batch_execute(&format!(
                    "CREATE TABLE items (id INT); \
                     CREATE ROLE reader LOGIN PASSWORD '{}'; GRANT SELECT ON items TO reader",
                    common::PG_PASSWORD
                ))
                .await?;

            let mut dataset = write_through_dataset(usize::from(port), "items", "items");
            dataset.access = AccessMode::Read;
            if let Some(params) = dataset.params.as_mut() {
                for (key, value) in [("pg_user", "reader"), ("pg_connection_pool_min_idle", "5")] {
                    params
                        .data
                        .insert(key.to_string(), ParamValue::String(value.to_string()));
                }
            }
            let rt = start_runtime(dataset).await?;

            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let idle: i64 = client
                        .query_one(
                            "SELECT count(*) FROM pg_stat_activity \
                             WHERE usename = 'reader' AND state = 'idle'",
                            &[],
                        )
                        .await?
                        .get(0);
                    if idle >= 5 {
                        return anyhow::Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .map_err(|_| anyhow::anyhow!("fewer than the 5 idle connections asked for"))??;

            rt.shutdown().await;
            container.cleanup().await;
            Ok(())
        })
        .await
}
