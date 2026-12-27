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

use std::collections::HashMap;
use std::sync::Arc;

use crate::utils::{register_test_connectors, runtime_ready_check, test_request_context};
use crate::{configure_test_datafusion, init_tracing};
use adbc_core::{Connection as _, Database as _, Statement as _};
use app::AppBuilder;
use arrow::array::RecordBatch;
use data_components::adbc_helpers::{
    check_duckdb_version, driver_entrypoint, load_adbc_database, managed_duckdb_options,
};
use data_components::ducklake::execute_sql;
use datafusion::assert_batches_eq;
use futures::TryStreamExt;
use runtime::Runtime;
use spicepod::component::access::AccessMode;
use spicepod::component::catalog::Catalog;
use spicepod::component::dataset::Dataset;
use spicepod::param::Params;
use tempfile::TempDir;

/// Run `EXPLAIN` and return pretty-formatted output for snapshot comparison.
/// The join context hashes the lake's connection string, a temporary path
/// that differs on every run, so it is replaced with a placeholder.
async fn explain_plan(rt: &Runtime, sql: &str) -> String {
    let result = rt
        .datafusion()
        .query_builder(&format!("EXPLAIN {sql}"))
        .build()
        .run()
        .await
        .expect("EXPLAIN should succeed");
    let batches: Vec<RecordBatch> = result.data.try_collect().await.expect("collect");
    let plan = arrow::util::pretty::pretty_format_batches(&batches)
        .expect("format")
        .to_string();
    regex::Regex::new(r"compute_context=ducklake:[0-9a-f]{16}")
        .expect("valid regex")
        .replace_all(&plan, "compute_context=ducklake:<HASH>")
        .into_owned()
}

/// Opens an in-memory `DuckDB` connection with the `ducklake` extension loaded
/// and the lake at `metadata_path` attached under `alias`.
fn attach_ducklake(
    alias: &str,
    metadata_path: &str,
    data_path: &str,
) -> (
    adbc_driver_manager::ManagedDatabase,
    adbc_driver_manager::ManagedConnection,
) {
    let database = load_adbc_database(
        "duckdb",
        driver_entrypoint("duckdb"),
        managed_duckdb_options(":memory:", false),
    )
    .expect("open installed DuckDB");
    check_duckdb_version(&database, "ducklake").expect("supported version");
    let mut db = database.new_connection().expect("connect");
    data_components::ducklake::install_ducklake_extensions(&mut db).expect("install extensions");
    let escaped_metadata = metadata_path.replace('\'', "''");
    let escaped_data = data_path.replace('\'', "''");
    execute_sql(
        &mut db,
        &format!("ATTACH 'ducklake:{escaped_metadata}' AS {alias} (DATA_PATH '{escaped_data}')"),
    )
    .expect("attach ducklake");
    (database, db)
}

/// Bootstrap a `DuckLake` catalog at the given metadata path with test tables.
///
/// Creates tables: `orders`, `customers`, `products` under the `main` schema.
fn bootstrap_ducklake(metadata_path: &str, data_path: &str) {
    let (_database, mut db) = attach_ducklake("test_lake", metadata_path, data_path);

    execute_sql(
        &mut db,
        "CREATE TABLE test_lake.main.orders (id INTEGER, customer_id INTEGER, total DOUBLE)",
    )
    .expect("create orders");
    execute_sql(
        &mut db,
        "INSERT INTO test_lake.main.orders VALUES (1, 10, 99.99), (2, 20, 149.50), (3, 10, 25.00)",
    )
    .expect("insert orders");

    execute_sql(
        &mut db,
        "CREATE TABLE test_lake.main.customers (id INTEGER, name VARCHAR)",
    )
    .expect("create customers");
    execute_sql(
        &mut db,
        "INSERT INTO test_lake.main.customers VALUES (10, 'Alice'), (20, 'Bob')",
    )
    .expect("insert customers");

    execute_sql(
        &mut db,
        "CREATE TABLE test_lake.main.products (id INTEGER, name VARCHAR, price DOUBLE)",
    )
    .expect("create products");
    execute_sql(
        &mut db,
        "INSERT INTO test_lake.main.products VALUES (1, 'Widget', 9.99), (2, 'Gadget', 19.99)",
    )
    .expect("insert products");
}

async fn bootstrap_ducklake_async(metadata: String, data: String) {
    tokio::task::spawn_blocking(move || bootstrap_ducklake(&metadata, &data))
        .await
        .expect("bootstrap task");
}

fn make_ducklake_catalog_params(metadata_path: &str) -> Params {
    Params::from_string_map(HashMap::from([(
        "ducklake_connection_string".to_string(),
        metadata_path.to_string(),
    )]))
}

/// Tests that the `include` filter on a `DuckLake` catalog correctly limits
/// which tables are registered. Without the fix, all tables would appear.
#[tokio::test]
async fn ducklake_catalog_include_filter() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_path = tmp_dir.path().join("test.ducklake").display().to_string();
    let data_path = tmp_dir.path().join("data").display().to_string();
    std::fs::create_dir_all(&data_path)?;

    bootstrap_ducklake_async(metadata_path.clone(), data_path.clone()).await;

    test_request_context()
        .scope(async {
            // Register catalog with include filter: only main.orders and main.customers
            let mut catalog = Catalog::new("ducklake".to_string(), "test_lake".to_string());
            catalog.params = Some(make_ducklake_catalog_params(&metadata_path));
            catalog.include = vec!["main.orders".to_string(), "main.customers".to_string()];

            let app = AppBuilder::new("ducklake_include_test")
                .with_catalog(catalog)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            // Query information_schema to verify only included tables are registered
            let result = rt
                .datafusion()
                .query_builder(
                    "SELECT table_catalog, table_schema, table_name, table_type \
                     FROM information_schema.tables \
                     WHERE table_catalog = 'test_lake' \
                       AND table_schema != 'information_schema' \
                     ORDER BY table_name",
                )
                .build()
                .run()
                .await?;

            let results: Vec<RecordBatch> = result.data.try_collect().await?;

            // Only orders and customers should appear, NOT products
            assert_batches_eq!(
                &[
                    "+---------------+--------------+------------+------------+",
                    "| table_catalog | table_schema | table_name | table_type |",
                    "+---------------+--------------+------------+------------+",
                    "| test_lake     | main         | customers  | BASE TABLE |",
                    "| test_lake     | main         | orders     | BASE TABLE |",
                    "+---------------+--------------+------------+------------+",
                ],
                &results
            );

            // Verify included tables are queryable
            let result = rt
                .datafusion()
                .query_builder("SELECT id, name FROM test_lake.main.customers ORDER BY id")
                .build()
                .run()
                .await?;
            let results: Vec<RecordBatch> = result.data.try_collect().await?;
            assert_batches_eq!(
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 10 | Alice |",
                    "| 20 | Bob   |",
                    "+----+-------+",
                ],
                &results
            );

            Ok(())
        })
        .await
}

/// Tests that a `DuckLake` catalog without an `include` filter registers all tables.
#[tokio::test]
async fn ducklake_catalog_no_filter() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_path = tmp_dir
        .path()
        .join("test_all.ducklake")
        .display()
        .to_string();
    let data_path = tmp_dir.path().join("data_all").display().to_string();
    std::fs::create_dir_all(&data_path)?;

    bootstrap_ducklake_async(metadata_path.clone(), data_path.clone()).await;

    test_request_context()
        .scope(async {
            // Register catalog WITHOUT include filter — all tables should appear
            let mut catalog = Catalog::new("ducklake".to_string(), "all_tables".to_string());
            catalog.params = Some(make_ducklake_catalog_params(&metadata_path));

            let app = AppBuilder::new("ducklake_all_test")
                .with_catalog(catalog)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            // Query information_schema to verify ALL tables are registered
            let result = rt
                .datafusion()
                .query_builder(
                    "SELECT table_catalog, table_schema, table_name, table_type \
                     FROM information_schema.tables \
                     WHERE table_catalog = 'all_tables' \
                       AND table_schema != 'information_schema' \
                     ORDER BY table_name",
                )
                .build()
                .run()
                .await?;

            let results: Vec<RecordBatch> = result.data.try_collect().await?;

            assert_batches_eq!(
                &[
                    "+---------------+--------------+------------+------------+",
                    "| table_catalog | table_schema | table_name | table_type |",
                    "+---------------+--------------+------------+------------+",
                    "| all_tables    | main         | customers  | BASE TABLE |",
                    "| all_tables    | main         | orders     | BASE TABLE |",
                    "| all_tables    | main         | products   | BASE TABLE |",
                    "+---------------+--------------+------------+------------+",
                ],
                &results
            );

            // Verify a catalog table is queryable
            let result = rt
                .datafusion()
                .query_builder("SELECT id, total FROM all_tables.main.orders ORDER BY id")
                .build()
                .run()
                .await?;
            let results: Vec<RecordBatch> = result.data.try_collect().await?;
            assert_batches_eq!(
                &[
                    "+----+-------+",
                    "| id | total |",
                    "+----+-------+",
                    "| 1  | 99.99 |",
                    "| 2  | 149.5 |",
                    "| 3  | 25.0  |",
                    "+----+-------+",
                ],
                &results
            );

            // Verify single-table query is federated
            let plan = explain_plan(&rt, "SELECT id, total FROM all_tables.main.orders WHERE id > 1").await;
            insta::assert_snapshot!("read_only_catalog_single_table", plan);

            // Verify cross-table JOIN is federated
            let plan = explain_plan(
                &rt,
                "SELECT o.id, c.name, o.total FROM all_tables.main.orders o JOIN all_tables.main.customers c ON o.customer_id = c.id",
            ).await;
            insta::assert_snapshot!("read_only_catalog_cross_table_join", plan);

            Ok(())
        })
        .await
}

/// Tests that the `include` filter works with glob patterns.
#[tokio::test]
async fn ducklake_catalog_include_glob_pattern() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_path = tmp_dir
        .path()
        .join("test_glob.ducklake")
        .display()
        .to_string();
    let data_path = tmp_dir.path().join("data_glob").display().to_string();
    std::fs::create_dir_all(&data_path)?;

    bootstrap_ducklake_async(metadata_path.clone(), data_path.clone()).await;

    test_request_context()
        .scope(async {
            // Use glob pattern: main.o* should match only 'orders'
            let mut catalog = Catalog::new("ducklake".to_string(), "glob_lake".to_string());
            catalog.params = Some(make_ducklake_catalog_params(&metadata_path));
            catalog.include = vec!["main.o*".to_string()];

            let app = AppBuilder::new("ducklake_glob_test")
                .with_catalog(catalog)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            let result = rt
                .datafusion()
                .query_builder(
                    "SELECT table_catalog, table_schema, table_name, table_type \
                     FROM information_schema.tables \
                     WHERE table_catalog = 'glob_lake' \
                       AND table_schema != 'information_schema' \
                     ORDER BY table_name",
                )
                .build()
                .run()
                .await?;

            let results: Vec<RecordBatch> = result.data.try_collect().await?;

            assert_batches_eq!(
                &[
                    "+---------------+--------------+------------+------------+",
                    "| table_catalog | table_schema | table_name | table_type |",
                    "+---------------+--------------+------------+------------+",
                    "| glob_lake     | main         | orders     | BASE TABLE |",
                    "+---------------+--------------+------------+------------+",
                ],
                &results
            );

            Ok(())
        })
        .await
}

/// Tests that a standalone `DuckLake` dataset (registered individually, not via catalog)
/// is queryable.
#[tokio::test]
async fn ducklake_standalone_dataset() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_path = tmp_dir
        .path()
        .join("test_standalone.ducklake")
        .display()
        .to_string();
    let data_path = tmp_dir.path().join("data_standalone").display().to_string();
    std::fs::create_dir_all(&data_path)?;

    bootstrap_ducklake_async(metadata_path.clone(), data_path.clone()).await;

    test_request_context()
        .scope(async {
            // Register a standalone dataset using the ducklake data connector
            let mut dataset = Dataset::new(
                "ducklake:main.products".to_string(),
                "my_products".to_string(),
            );
            dataset.params = Some(Params::from_string_map(HashMap::from([(
                "ducklake_connection_string".to_string(),
                metadata_path.clone(),
            )])));

            let app = AppBuilder::new("ducklake_standalone_test")
                .with_dataset(dataset)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            let result = rt
                .datafusion()
                .query_builder("SELECT id, name, price FROM my_products ORDER BY id")
                .build()
                .run()
                .await?;
            let results: Vec<RecordBatch> = result.data.try_collect().await?;
            assert_batches_eq!(
                &[
                    "+----+--------+-------+",
                    "| id | name   | price |",
                    "+----+--------+-------+",
                    "| 1  | Widget | 9.99  |",
                    "| 2  | Gadget | 19.99 |",
                    "+----+--------+-------+",
                ],
                &results
            );

            Ok(())
        })
        .await
}

/// Tests that INSERT works on a standalone `DuckLake` dataset when `access: read_write` is set.
#[tokio::test]
async fn ducklake_standalone_read_write_insert() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_path = tmp_dir
        .path()
        .join("test_standalone_rw.ducklake")
        .display()
        .to_string();
    let data_path = tmp_dir
        .path()
        .join("data_standalone_rw")
        .display()
        .to_string();
    std::fs::create_dir_all(&data_path)?;

    bootstrap_ducklake_async(metadata_path.clone(), data_path.clone()).await;

    test_request_context()
        .scope(async {
            let mut dataset =
                Dataset::new("ducklake:main.orders".to_string(), "my_orders".to_string());
            dataset.params = Some(Params::from_string_map(HashMap::from([(
                "ducklake_connection_string".to_string(),
                metadata_path.clone(),
            )])));
            dataset.access = AccessMode::ReadWrite;

            let app = AppBuilder::new("ducklake_standalone_rw_test")
                .with_dataset(dataset)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            // Verify standalone dataset query is federated with read_write access
            let plan = explain_plan(&rt, "SELECT id, total FROM my_orders WHERE id > 1").await;
            insta::assert_snapshot!("read_write_standalone_single_table", plan);

            // Verify initial data
            let result = rt
                .datafusion()
                .query_builder("SELECT COUNT(*) AS cnt FROM my_orders")
                .build()
                .run()
                .await?;
            let results: Vec<RecordBatch> = result.data.try_collect().await?;
            assert_batches_eq!(
                &["+-----+", "| cnt |", "+-----+", "| 3   |", "+-----+",],
                &results
            );

            // INSERT a new row
            let insert_result = rt
                .datafusion()
                .query_builder(
                    "INSERT INTO my_orders (id, customer_id, total) VALUES (4, 30, 75.25)",
                )
                .build()
                .run()
                .await
                .map_err(|e| anyhow::anyhow!("INSERT failed: {e}"))?;
            let _: Vec<RecordBatch> = insert_result.data.try_collect().await?;

            // Verify the row was inserted
            let result = rt
                .datafusion()
                .query_builder("SELECT id, customer_id, total FROM my_orders ORDER BY id")
                .build()
                .run()
                .await?;
            let results: Vec<RecordBatch> = result.data.try_collect().await?;
            assert_batches_eq!(
                &[
                    "+----+-------------+-------+",
                    "| id | customer_id | total |",
                    "+----+-------------+-------+",
                    "| 1  | 10          | 99.99 |",
                    "| 2  | 20          | 149.5 |",
                    "| 3  | 10          | 25.0  |",
                    "| 4  | 30          | 75.25 |",
                    "+----+-------------+-------+",
                ],
                &results
            );

            Ok(())
        })
        .await
}

/// Runs a write statement and returns the row count it reports.
async fn run_write(rt: &Runtime, sql: &str) -> Result<Vec<RecordBatch>, anyhow::Error> {
    let result = rt
        .datafusion()
        .query_builder(sql)
        .build()
        .run()
        .await
        .map_err(|e| anyhow::anyhow!("`{sql}` failed: {e}"))?;
    result
        .data
        .try_collect()
        .await
        .map_err(|e| anyhow::anyhow!("`{sql}` failed: {e}"))
}

/// Two writable datasets and a catalog on one lake whose metadata is a local
/// file. `DuckDB` corrupts a file that two of its databases open in one
/// process, so every connector must write through the same one: each sees the
/// others' rows, and `DuckDB` can still open the lake afterwards.
#[tokio::test]
async fn ducklake_connectors_on_one_local_lake_keep_every_write() -> Result<(), anyhow::Error> {
    const WRITES: usize = 10;

    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_file = tmp_dir.path().join("test_shared.ducklake");
    let metadata_path = metadata_file.display().to_string();
    let data_path = tmp_dir.path().join("data_shared").display().to_string();
    std::fs::create_dir_all(&data_path)?;

    bootstrap_ducklake_async(metadata_path.clone(), data_path.clone()).await;

    test_request_context()
        .scope(async {
            // The second dataset names the same file another way, and asks for
            // the lake under another name.
            let link = tmp_dir.path().join("link.ducklake");
            std::os::unix::fs::symlink(&metadata_file, &link)?;
            let dataset = |table: &str, name: &str, params: &[(&str, String)]| {
                let mut dataset = Dataset::new(format!("ducklake:main.{table}"), name.to_string());
                dataset.params = Some(Params::from_string_map(
                    params
                        .iter()
                        .map(|(key, value)| ((*key).to_string(), value.clone()))
                        .collect(),
                ));
                dataset.access = AccessMode::ReadWrite;
                dataset
            };
            let mut catalog = Catalog::new("ducklake".to_string(), "lake".to_string());
            catalog.access = AccessMode::ReadWrite;
            catalog.params = Some(make_ducklake_catalog_params(&metadata_path));

            let app = AppBuilder::new("ducklake_shared_lake_test")
                .with_dataset(dataset(
                    "orders",
                    "my_orders",
                    &[("ducklake_connection_string", metadata_path.clone())],
                ))
                .with_dataset(dataset(
                    "customers",
                    "my_customers",
                    &[
                        ("ducklake_connection_string", link.display().to_string()),
                        ("ducklake_name", "other_name".to_string()),
                    ],
                ))
                .with_catalog(catalog)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);
            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }
            runtime_ready_check(&rt).await;

            for i in 0..WRITES {
                let id = 100 + i;
                run_write(&rt, &format!("INSERT INTO my_orders VALUES ({id}, 10, 1.0)")).await?;
                run_write(&rt, &format!("INSERT INTO my_customers VALUES ({id}, 'c{id}')")).await?;
                run_write(
                    &rt,
                    &format!("INSERT INTO lake.main.products VALUES ({id}, 'p{id}', 2.0)"),
                )
                .await?;
            }

            // Each table is read through a connector that did not write it.
            // The lake starts with 3 orders, 2 customers and 2 products.
            let counts = run_write(
                &rt,
                "SELECT (SELECT count(*) FROM lake.main.orders) AS orders, (SELECT count(*) FROM lake.main.customers) AS customers, (SELECT count(*) FROM lake.main.products) AS products",
            )
            .await?;
            let expected = [
                "+--------+-----------+----------+",
                "| orders | customers | products |",
                "+--------+-----------+----------+",
                "| 13     | 12        | 12       |",
                "+--------+-----------+----------+",
            ];
            assert_batches_eq!(&expected, &counts);
            Ok::<_, anyhow::Error>(())
        })
        .await?;

    // `DuckDB` alone reads the lake as Spice left it, from a copy: this process
    // still has the original open.
    let copy = tmp_dir.path().join("copy.ducklake");
    std::fs::copy(&metadata_file, &copy)?;
    let wal = tmp_dir.path().join("test_shared.ducklake.wal");
    if wal.exists() {
        std::fs::copy(&wal, tmp_dir.path().join("copy.ducklake.wal"))?;
    }
    let copy_path = copy.display().to_string();
    let rows = tokio::task::spawn_blocking(move || -> Result<Vec<String>, anyhow::Error> {
        let (_database, mut db) = attach_ducklake("test_lake", &copy_path, &data_path);
        let mut statement = db.new_statement()?;
        statement.set_sql_query(
            "SELECT concat_ws(',', (SELECT count(*) FROM test_lake.main.orders), (SELECT count(*) FROM test_lake.main.customers), (SELECT count(*) FROM test_lake.main.products))",
        )?;
        let mut rows = Vec::new();
        for batch in statement.execute()? {
            let batch = batch?;
            let column = arrow::compute::cast(batch.column(0), &arrow::datatypes::DataType::Utf8)?;
            rows.extend(
                arrow::array::AsArray::as_string::<i32>(column.as_ref())
                    .iter()
                    .flatten()
                    .map(ToString::to_string),
            );
        }
        Ok(rows)
    })
    .await??;
    assert_eq!(rows, ["13,12,12"]);
    Ok(())
}

/// Tests the write path of a standalone `DuckLake` dataset beyond a single
/// append: the row counts appends report (including none), and a write whose
/// input fails while it streams leaving the table as it was and the dataset
/// writable. Spice accepts only `INSERT INTO`, so overwrite is not reachable.
#[tokio::test]
async fn ducklake_standalone_append_counts_and_failed_write() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_path = tmp_dir
        .path()
        .join("test_standalone_writes.ducklake")
        .display()
        .to_string();
    let data_path = tmp_dir
        .path()
        .join("data_standalone_writes")
        .display()
        .to_string();
    std::fs::create_dir_all(&data_path)?;

    bootstrap_ducklake_async(metadata_path.clone(), data_path.clone()).await;

    test_request_context()
        .scope(async {
            let mut dataset =
                Dataset::new("ducklake:main.orders".to_string(), "my_orders".to_string());
            dataset.params = Some(Params::from_string_map(HashMap::from([(
                "ducklake_connection_string".to_string(),
                metadata_path.clone(),
            )])));
            dataset.access = AccessMode::ReadWrite;

            let app = AppBuilder::new("ducklake_standalone_writes_test")
                .with_dataset(dataset)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            let rows = || async {
                let result = rt
                    .datafusion()
                    .query_builder("SELECT id, customer_id, total FROM my_orders ORDER BY id")
                    .build()
                    .run()
                    .await?;
                let batches: Vec<RecordBatch> = result.data.try_collect().await?;
                Ok::<_, anyhow::Error>(batches)
            };

            // An append reports the rows it wrote.
            let count = run_write(
                &rt,
                "INSERT INTO my_orders (id, customer_id, total) VALUES (4, 30, 75.25), (5, 40, 1.5)",
            )
            .await?;
            assert_batches_eq!(
                &["+-------+", "| count |", "+-------+", "| 2     |", "+-------+",],
                &count
            );

            // A write whose input fails while it streams commits nothing. The
            // series is evaluated by Spice, not pushed to DuckDB (where integer
            // division by zero returns NULL), and divides by zero only on its
            // last row, so earlier batches reach the staging table first.
            let failed = run_write(
                &rt,
                "INSERT INTO my_orders SELECT 100000 + value, 1, CAST(10 / (20000 - value) AS DOUBLE) FROM generate_series(1, 20000)",
            )
            .await;
            assert!(
                failed
                    .as_ref()
                    .is_err_and(|e| e.to_string().contains("Divide by zero")),
                "expected the failing write to report division by zero, got {failed:?}"
            );
            assert_batches_eq!(
                &[
                    "+----+-------------+-------+",
                    "| id | customer_id | total |",
                    "+----+-------------+-------+",
                    "| 1  | 10          | 99.99 |",
                    "| 2  | 20          | 149.5 |",
                    "| 3  | 10          | 25.0  |",
                    "| 4  | 30          | 75.25 |",
                    "| 5  | 40          | 1.5   |",
                    "+----+-------------+-------+",
                ],
                &rows().await?
            );

            // An append with no rows reports 0 and changes nothing.
            let count = run_write(
                &rt,
                "INSERT INTO my_orders SELECT id, customer_id, total FROM my_orders WHERE false",
            )
            .await?;
            assert_batches_eq!(
                &["+-------+", "| count |", "+-------+", "| 0     |", "+-------+",],
                &count
            );

            // Writing still works after the rolled-back write.
            run_write(
                &rt,
                "INSERT INTO my_orders (id, customer_id, total) VALUES (7, 70, 7.0)",
            )
            .await?;
            assert_batches_eq!(
                &[
                    "+----+-------------+-------+",
                    "| id | customer_id | total |",
                    "+----+-------------+-------+",
                    "| 1  | 10          | 99.99 |",
                    "| 2  | 20          | 149.5 |",
                    "| 3  | 10          | 25.0  |",
                    "| 4  | 30          | 75.25 |",
                    "| 5  | 40          | 1.5   |",
                    "| 7  | 70          | 7.0   |",
                    "+----+-------------+-------+",
                ],
                &rows().await?
            );

            Ok(())
        })
        .await
}

/// Tests that INSERT works on a `DuckLake` catalog table when `access: read_write` is set.
#[tokio::test]
async fn ducklake_catalog_read_write_insert() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_path = tmp_dir
        .path()
        .join("test_rw.ducklake")
        .display()
        .to_string();
    let data_path = tmp_dir.path().join("data_rw").display().to_string();
    std::fs::create_dir_all(&data_path)?;

    bootstrap_ducklake_async(metadata_path.clone(), data_path.clone()).await;

    test_request_context()
        .scope(async {
            let mut catalog = Catalog::new("ducklake".to_string(), "rw_lake".to_string())
                .with_access(AccessMode::ReadWrite);
            catalog.params = Some(make_ducklake_catalog_params(&metadata_path));

            let app = AppBuilder::new("ducklake_rw_test")
                .with_catalog(catalog)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            // Verify initial data
            let result = rt
                .datafusion()
                .query_builder("SELECT COUNT(*) AS cnt FROM rw_lake.main.orders")
                .build()
                .run()
                .await?;
            let results: Vec<RecordBatch> = result.data.try_collect().await?;
            assert_batches_eq!(
                &[
                    "+-----+",
                    "| cnt |",
                    "+-----+",
                    "| 3   |",
                    "+-----+",
                ],
                &results
            );

            // Verify single-table query is federated even with read_write access
            let plan = explain_plan(&rt, "SELECT id, total FROM rw_lake.main.orders WHERE id > 1").await;
            insta::assert_snapshot!("read_write_catalog_single_table", plan);

            // Verify cross-table JOIN is federated as a single pushed-down query
            let plan = explain_plan(
                &rt,
                "SELECT o.id, c.name, o.total FROM rw_lake.main.orders o JOIN rw_lake.main.customers c ON o.customer_id = c.id",
            ).await;
            insta::assert_snapshot!("read_write_catalog_cross_table_join", plan);

            // INSERT a new row (drain the stream to ensure the INSERT completes)
            let insert_result = rt
                .datafusion()
                .query_builder(
                    "INSERT INTO rw_lake.main.orders (id, customer_id, total) VALUES (4, 30, 75.25)",
                )
                .build()
                .run()
                .await
                .map_err(|e| anyhow::anyhow!("INSERT failed: {e}"))?;
            let _: Vec<RecordBatch> = insert_result.data.try_collect().await?;

            // Verify the row was inserted
            let result = rt
                .datafusion()
                .query_builder(
                    "SELECT id, customer_id, total FROM rw_lake.main.orders ORDER BY id",
                )
                .build()
                .run()
                .await?;
            let results: Vec<RecordBatch> = result.data.try_collect().await?;
            assert_batches_eq!(
                &[
                    "+----+-------------+-------+",
                    "| id | customer_id | total |",
                    "+----+-------------+-------+",
                    "| 1  | 10          | 99.99 |",
                    "| 2  | 20          | 149.5 |",
                    "| 3  | 10          | 25.0  |",
                    "| 4  | 30          | 75.25 |",
                    "+----+-------------+-------+",
                ],
                &results
            );

            Ok(())
        })
        .await
}

/// A `DuckLake` catalog whose one table carries the strings the rewritten
/// built-ins are measured on: space-padded, character-padded, neither, and
/// NULL.
///
/// Deliberately a separate lake from [`bootstrap_ducklake`]: the tests above
/// assert the exact set of tables `information_schema` reports, so adding a
/// table to the shared fixture would change what they see.
fn bootstrap_ducklake_names(metadata_path: &str, data_path: &str) {
    let (_database, mut db) = attach_ducklake("name_lake", metadata_path, data_path);

    execute_sql(
        &mut db,
        "CREATE TABLE name_lake.main.names (id INTEGER, name VARCHAR)",
    )
    .expect("create names");
    execute_sql(
        &mut db,
        "INSERT INTO name_lake.main.names VALUES \
         (1, '  padded  '), (2, 'xyhelloyx'), (3, 'Alpha'), (4, NULL)",
    )
    .expect("insert names");
}

/// The `DuckDB` unparser dialect has to be installed on the **catalog** route,
/// not only the dataset one.
///
/// `DuckLake` is `DuckDB`, so the SQL a federated scan sends it has to be
/// spelled the way `DuckDB` spells it. Two `DataFusion` built-ins federate to a
/// name `DuckDB` does not have: `trim` reaches the unparser as `btrim` (its own
/// name — `trim` is only an alias), and `regexp_like` has to become
/// `regexp_matches`. Only the dialect rewrites either, and nothing withholds a
/// built-in from pushdown, so a catalog built with the stock dialect sends
/// `DuckDB` a statement it rejects with
/// `Catalog Error: Scalar Function with name btrim does not exist!`.
///
/// The dataset route in the same app is the control: it registers the same
/// table through the connector, which attaches the dialect at its own
/// construction site (`connector-ducklake/src/lib.rs`). The two routes must
/// therefore answer alike, and their disagreeing is the asymmetry this pins
/// (regression test for #13825).
///
/// The `base_sql` assertions are what make this a guard rather than a smoke
/// test. They read the statement `DuckDB` is actually asked to run, so the test
/// fails if the call stops being pushed down at all — which is the other way an
/// answer-only assertion could go green with the dialect removed.
#[tokio::test]
async fn ducklake_catalog_route_installs_the_duckdb_dialect() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("runtime=DEBUG,data_components=DEBUG"));
    register_test_connectors().await;

    let tmp_dir = TempDir::new()?;
    let metadata_path = tmp_dir
        .path()
        .join("test_names.ducklake")
        .display()
        .to_string();
    let data_path = tmp_dir.path().join("data_names").display().to_string();
    std::fs::create_dir_all(&data_path)?;

    let metadata = metadata_path.clone();
    let data = data_path.clone();
    tokio::task::spawn_blocking(move || bootstrap_ducklake_names(&metadata, &data)).await?;

    test_request_context()
        .scope(async {
            let mut catalog = Catalog::new("ducklake".to_string(), "name_lake".to_string());
            catalog.params = Some(make_ducklake_catalog_params(&metadata_path));

            let mut dataset =
                Dataset::new("ducklake:main.names".to_string(), "names_ds".to_string());
            dataset.params = Some(Params::from_string_map(HashMap::from([(
                "ducklake_connection_string".to_string(),
                metadata_path.clone(),
            )])));

            let app = AppBuilder::new("ducklake_dialect_test")
                .with_catalog(catalog)
                .with_dataset(dataset)
                .build();

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            let cloned_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    panic!("Timeout waiting for components to load");
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            let query = "SELECT id, trim(name) AS trimmed, \
                         regexp_like(name, 'ell') AS matched \
                         FROM {table} ORDER BY id";
            let catalog_query = query.replace("{table}", "name_lake.main.names");

            // `base_sql` is the statement the federated scan sends DuckDB, and
            // the only part of the plan that says how the call is spelled: the
            // logical plan above it names the DataFusion function either way.
            let plan = explain_plan(&rt, &catalog_query).await;
            let remote_sql: String = plan
                .split("base_sql=")
                .skip(1)
                .map(|tail| tail.split('\n').next().unwrap_or_default().to_string())
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                remote_sql.contains("trim(") && !remote_sql.contains("btrim("),
                "DuckDB has no `btrim`; the catalog route must push down `trim`. Plan was:\n{plan}"
            );
            assert!(
                remote_sql.contains("regexp_matches(") && !remote_sql.contains("regexp_like("),
                "DuckDB has no `regexp_like`; the catalog route must push down \
                 `regexp_matches`. Plan was:\n{plan}"
            );

            let from_catalog: Vec<RecordBatch> = rt
                .datafusion()
                .query_builder(&catalog_query)
                .build()
                .run()
                .await?
                .data
                .try_collect()
                .await?;

            assert_batches_eq!(
                &[
                    "+----+-----------+---------+",
                    "| id | trimmed   | matched |",
                    "+----+-----------+---------+",
                    "| 1  | padded    | false   |",
                    "| 2  | xyhelloyx | true    |",
                    "| 3  | Alpha     | false   |",
                    "| 4  |           |         |",
                    "+----+-----------+---------+",
                ],
                &from_catalog
            );

            // The dataset route over the same table, which carries the
            // dialect from its own construction site. Answering the same thing
            // is the point: a rewrite that reached DuckDB but changed the
            // answer would pass every assertion above and fail here.
            let from_dataset: Vec<RecordBatch> = rt
                .datafusion()
                .query_builder(&query.replace("{table}", "names_ds"))
                .build()
                .run()
                .await?
                .data
                .try_collect()
                .await?;

            assert_eq!(
                arrow::util::pretty::pretty_format_batches(&from_catalog)?.to_string(),
                arrow::util::pretty::pretty_format_batches(&from_dataset)?.to_string(),
                "the catalog and dataset routes over one DuckLake table must agree"
            );

            Ok(())
        })
        .await
}
