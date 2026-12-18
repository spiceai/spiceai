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

//! Cayenne catalog writes over Flight `DoPut`, read back through SQL. These start
//! the runtime's servers, so they live beside the HTTP API.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use crate::configure_test_datafusion;
use crate::utils::runtime_ready_check_with_timeout;
use crate::{
    RecordBatch, init_tracing,
    utils::{register_test_connectors, test_request_context, wait_until_true},
};
use app::AppBuilder;
use arrow::array::{Int64Array, StringViewArray};
use arrow_flight::{FlightClient, FlightDescriptor, encode::FlightDataEncoderBuilder};
use arrow_schema::{DataType, Field, Schema};
use cayenne::CayenneCatalogProvider;
use data_components::RefreshableCatalogProvider;
use datafusion::assert_batches_eq;
use futures::TryStreamExt;
use rand::RngExt as _;
use runtime::Runtime;
use runtime::auth::EndpointAuth;
use runtime::config::Config;
use runtime_auth::FlightBasicAuth;
use runtime_auth::api_key::ApiKeyAuth;
use spicepod::component::access::AccessMode;
use spicepod::component::catalog::Catalog;
use spicepod::component::runtime::ApiKey;
use spicepod::param::Params;
use tokio::time::sleep;
use tonic::transport::Channel;

/// Creates a Cayenne `Catalog` component with `read_write_create` access.
fn make_cayenne_catalog(catalog_name: &str, data_dir: &str, metadata_dir: &str) -> Catalog {
    let mut catalog = Catalog::new("cayenne".to_string(), catalog_name.to_string())
        .with_access(AccessMode::ReadWriteCreate);
    catalog.params = Some(Params::from_string_map(
        vec![
            ("cayenne_data_dir".to_string(), data_dir.to_string()),
            ("cayenne_metadata_dir".to_string(), metadata_dir.to_string()),
        ]
        .into_iter()
        .collect::<HashMap<String, String>>(),
    ));
    catalog
}

/// Run a SQL query and collect all result batches.
async fn run_query(rt: &Runtime, sql: &str) -> Result<Vec<RecordBatch>, String> {
    let result = rt
        .datafusion()
        .query_builder(sql)
        .build()
        .run()
        .await
        .map_err(|e| format!("query '{sql}' failed: {e}"))?;

    result
        .data
        .try_collect::<Vec<RecordBatch>>()
        .await
        .map_err(|e| format!("collecting results for '{sql}' failed: {e}"))
}

/// Run a SQL statement (DDL/DML) and discard results.
async fn exec(rt: &Runtime, sql: &str) -> Result<(), String> {
    run_query(rt, sql).await?;
    Ok(())
}

/// Send record batches to a Cayenne table via Flight `DoPut`.
async fn doput_to_table(
    client: &mut FlightClient,
    table_path: &[&str],
    batch: RecordBatch,
) -> Result<(), String> {
    let flight_descriptor = FlightDescriptor::new_path(
        table_path
            .iter()
            .map(std::string::ToString::to_string)
            .collect(),
    );

    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_flight_descriptor(Some(flight_descriptor))
        .build(futures::stream::iter(
            vec![Ok(batch)].into_iter().collect::<Vec<_>>(),
        ));

    let _response: Vec<_> = client
        .do_put(flight_data_stream)
        .await
        .map_err(|e| format!("do_put failed: {e}"))?
        .try_collect()
        .await
        .map_err(|e| format!("do_put response stream failed: {e}"))?;

    Ok(())
}

/// Build a `RecordBatch` with (id: Int64, name: `Utf8View`) columns.
fn make_batch(ids: &[i64], names: &[&str]) -> Result<RecordBatch, String> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(names.to_vec())),
        ],
    )
    .map_err(|e| format!("failed to create RecordBatch: {e}"))
}

/// Helper: `DoPut` data, refresh catalog, query, and assert expected output.
async fn doput_refresh_and_assert(
    client: &mut FlightClient,
    table_path: &[&str],
    rt: &Runtime,
    cayenne_provider: &CayenneCatalogProvider,
    ids: &[i64],
    names: &[&str],
    expected: &[&str],
) -> Result<(), String> {
    let batch = make_batch(ids, names)?;
    doput_to_table(client, table_path, batch).await?;

    cayenne_provider
        .refresh()
        .await
        .map_err(|e| format!("catalog refresh failed: {e}"))?;

    let batches = run_query(rt, "SELECT id, name FROM stlcyc.ns.items ORDER BY id").await?;

    let expected_vec: Vec<String> = expected
        .iter()
        .map(std::string::ToString::to_string)
        .collect();
    let expected_refs: Vec<&str> = expected_vec
        .iter()
        .map(std::string::String::as_str)
        .collect();
    assert_batches_eq!(&expected_refs, &batches);

    Ok(())
}

#[tokio::test]
#[ignore = "Requires non-distributed Cayenne catalog support: https://github.com/spiceai/spiceai/issues/9942"]
async fn test_cayenne_doput_upsert_cycle_stale() -> Result<(), String> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;

    let temp_dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let data_dir = temp_dir.path().join("data");
    let metadata_dir = temp_dir.path().join("metadata");

    test_request_context()
        .scope(async {
            let catalog = make_cayenne_catalog(
                "stlcyc",
                &data_dir.to_string_lossy(),
                &metadata_dir.to_string_lossy(),
            );

            let mut rng = rand::rng();
            let http_port: u16 = rng.random_range(50000..60000);
            let flight_port: u16 = http_port + 1;
            let metrics_port: u16 = http_port + 2;

            let api_config = Config::new()
                .with_http_bind_address(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), http_port))
                .with_flight_bind_address(SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    flight_port,
                ));

            let app = AppBuilder::new("cayenne_doput_upsert_cycle_stale_test")
                .with_catalog(catalog)
                .build();

            configure_test_datafusion();
            let registry = prometheus::Registry::new();
            let rt = Arc::new(
                Runtime::builder()
                    .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                    .with_metrics_server(
                        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), metrics_port),
                        registry,
                    )
                    .with_app(app)
                    .with_runtime_config(Config::default().with_caching_disabled())
                    .build()
                    .await,
            );

            let cloned_rt = Arc::clone(&rt);
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(30)) => {
                    return Err("Timeout waiting for components to load".to_string());
                }
                () = cloned_rt.load_components() => {}
            }
            runtime_ready_check_with_timeout(&rt, Duration::from_secs(30)).await;

            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("testkey:rw")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;
            let endpoint_auth = EndpointAuth::default().with_flight_basic_auth(auth);

            let server_rt = Arc::clone(&rt);
            tokio::spawn(async move {
                Box::pin(server_rt.start_servers(api_config, None, endpoint_auth)).await
            });

            wait_until_true(Duration::from_secs(10), || async {
                reqwest::get(format!("http://localhost:{http_port}/health"))
                    .await
                    .is_ok()
            })
            .await;

            let channel = {
                let start = std::time::Instant::now();
                loop {
                    if start.elapsed() > Duration::from_secs(30) {
                        return Err("Flight server not ready within 30s".to_string());
                    }
                    match Channel::from_shared(format!("http://localhost:{flight_port}"))
                        .map_err(|e| format!("invalid URI: {e}"))?
                        .connect()
                        .await
                    {
                        Ok(ch) => break ch,
                        Err(_) => sleep(Duration::from_millis(100)).await,
                    }
                }
            };

            let mut client = FlightClient::new(channel);
            client
                .add_header("authorization", "Bearer testkey")
                .map_err(|e| format!("failed to add auth header: {e}"))?;

            exec(&rt, "CREATE SCHEMA stlcyc.ns").await?;
            exec(
                &rt,
                "CREATE TABLE stlcyc.ns.items (
                    id BIGINT NOT NULL,
                    name VARCHAR,
                    PRIMARY KEY (id)
                )",
            )
            .await?;

            let table_path = &["stlcyc", "ns", "items"];

            let df = rt.datafusion();
            let catalog_provider = df
                .ctx
                .catalog("stlcyc")
                .ok_or("catalog 'stlcyc' not found")?;
            let cayenne_provider = catalog_provider
                .downcast_ref::<CayenneCatalogProvider>()
                .ok_or("failed to downcast to CayenneCatalogProvider")?;

            doput_refresh_and_assert(
                &mut client,
                table_path,
                &rt,
                cayenne_provider,
                &[1, 2],
                &["Alice", "Bob"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob   |",
                    "+----+-------+",
                ],
            )
            .await?;

            tokio::time::sleep(Duration::from_secs(1)).await;

            doput_refresh_and_assert(
                &mut client,
                table_path,
                &rt,
                cayenne_provider,
                &[1, 2],
                &["Alice2", "Bob2"],
                &[
                    "+----+--------+",
                    "| id | name   |",
                    "+----+--------+",
                    "| 1  | Alice2 |",
                    "| 2  | Bob2   |",
                    "+----+--------+",
                ],
            )
            .await?;

            tokio::time::sleep(Duration::from_secs(1)).await;

            doput_refresh_and_assert(
                &mut client,
                table_path,
                &rt,
                cayenne_provider,
                &[1, 2],
                &["Alice", "Bob"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob   |",
                    "+----+-------+",
                ],
            )
            .await?;

            Ok(())
        })
        .await
}

/// Helper struct that bundles everything needed to run Cayenne `DoPut` + SQL
/// operations against a local catalog backed runtime.
struct CayenneTestHarness {
    rt: Arc<Runtime>,
    cayenne_provider: *const CayenneCatalogProvider,
    client: FlightClient,
}

// Safety: The CayenneCatalogProvider pointer is derived from an Arc held by the
// runtime which outlives the harness. We only use it behind &self borrows and
// never send it across threads independently.
unsafe impl Send for CayenneTestHarness {}

impl CayenneTestHarness {
    /// Spin up a Cayenne-backed runtime with HTTP + Flight servers.
    async fn new(
        data_dir: &std::path::Path,
        metadata_dir: &std::path::Path,
    ) -> Result<Self, String> {
        let catalog = make_cayenne_catalog(
            "cyc",
            &data_dir.to_string_lossy(),
            &metadata_dir.to_string_lossy(),
        );

        let mut rng = rand::rng();
        let http_port: u16 = rng.random_range(50000..60000);
        let flight_port: u16 = http_port + 1;
        let metrics_port: u16 = http_port + 2;

        let api_config = Config::new()
            .with_http_bind_address(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), http_port))
            .with_flight_bind_address(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                flight_port,
            ));

        let app = AppBuilder::new("cayenne_comprehensive_test")
            .with_catalog(catalog)
            .build();

        configure_test_datafusion();
        let registry = prometheus::Registry::new();
        let rt = Arc::new(
            Runtime::builder()
                .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                .with_metrics_server(
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), metrics_port),
                    registry,
                )
                .with_app(app)
                .with_runtime_config(Config::default().with_caching_disabled())
                .build()
                .await,
        );

        let cloned_rt = Arc::clone(&rt);
        tokio::select! {
            () = tokio::time::sleep(Duration::from_secs(30)) => {
                return Err("Timeout waiting for components to load".to_string());
            }
            () = cloned_rt.load_components() => {}
        }
        runtime_ready_check_with_timeout(&rt, Duration::from_secs(30)).await;

        let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("testkey:rw")]))
            as Arc<dyn FlightBasicAuth + Send + Sync>;
        let endpoint_auth = EndpointAuth::default().with_flight_basic_auth(auth);

        let server_rt = Arc::clone(&rt);
        tokio::spawn(async move {
            Box::pin(server_rt.start_servers(api_config, None, endpoint_auth)).await
        });

        wait_until_true(Duration::from_secs(10), || async {
            reqwest::get(format!("http://localhost:{http_port}/health"))
                .await
                .is_ok()
        })
        .await;

        let channel = {
            let start = std::time::Instant::now();
            loop {
                if start.elapsed() > Duration::from_secs(30) {
                    return Err("Flight server not ready within 30s".to_string());
                }
                match Channel::from_shared(format!("http://localhost:{flight_port}"))
                    .map_err(|e| format!("invalid URI: {e}"))?
                    .connect()
                    .await
                {
                    Ok(ch) => break ch,
                    Err(_) => sleep(Duration::from_millis(100)).await,
                }
            }
        };

        let mut client = FlightClient::new(channel);
        client
            .add_header("authorization", "Bearer testkey")
            .map_err(|e| format!("failed to add auth header: {e}"))?;

        // Create the schema once
        exec(&rt, "CREATE SCHEMA cyc.ns").await?;

        let df = rt.datafusion();
        let catalog_provider = df.ctx.catalog("cyc").ok_or("catalog 'cyc' not found")?;
        let cayenne_provider = catalog_provider
            .downcast_ref::<CayenneCatalogProvider>()
            .ok_or("failed to downcast to CayenneCatalogProvider")?;

        Ok(Self {
            rt,
            cayenne_provider: std::ptr::from_ref(cayenne_provider),
            client,
        })
    }

    fn cayenne_provider(&self) -> &CayenneCatalogProvider {
        // Safety: pointer is valid for the lifetime of `self.rt`
        unsafe { &*self.cayenne_provider }
    }

    /// Create a fresh table with `(id BIGINT PK, name VARCHAR)`.
    async fn create_table(&self, table_name: &str) -> Result<(), String> {
        exec(
            &self.rt,
            &format!(
                "CREATE TABLE cyc.ns.{table_name} (
                    id BIGINT NOT NULL,
                    name VARCHAR,
                    PRIMARY KEY (id)
                )"
            ),
        )
        .await
    }

    /// `DoPut` a batch, refresh the catalog, then SELECT and assert.
    async fn doput_and_assert(
        &mut self,
        table_name: &str,
        ids: &[i64],
        names: &[&str],
        expected: &[&str],
    ) -> Result<(), String> {
        let batch = make_batch(ids, names)?;
        let table_path: Vec<&str> = vec!["cyc", "ns", table_name];
        doput_to_table(&mut self.client, &table_path, batch).await?;

        self.cayenne_provider()
            .refresh()
            .await
            .map_err(|e| format!("catalog refresh failed: {e}"))?;

        self.assert_query(table_name, expected).await
    }

    /// Run a SQL mutation (DELETE / UPDATE / INSERT INTO), refresh, and assert.
    async fn sql_mutate_and_assert(
        &self,
        sql: &str,
        table_name: &str,
        expected: &[&str],
    ) -> Result<(), String> {
        exec(&self.rt, sql).await?;

        self.cayenne_provider()
            .refresh()
            .await
            .map_err(|e| format!("catalog refresh failed: {e}"))?;

        self.assert_query(table_name, expected).await
    }

    /// SELECT all rows ordered by id and assert.
    async fn assert_query(&self, table_name: &str, expected: &[&str]) -> Result<(), String> {
        let batches = run_query(
            &self.rt,
            &format!("SELECT id, name FROM cyc.ns.{table_name} ORDER BY id"),
        )
        .await?;

        let expected_vec: Vec<String> = expected
            .iter()
            .map(std::string::ToString::to_string)
            .collect();
        let expected_refs: Vec<&str> = expected_vec
            .iter()
            .map(std::string::String::as_str)
            .collect();
        assert_batches_eq!(&expected_refs, &batches);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Comprehensive DoPut / DELETE / UPDATE edge-case test
// ---------------------------------------------------------------------------

/// Exercises every combination of INSERT (`DoPut`), SQL DELETE, and SQL UPDATE
/// against Cayenne tables with a PRIMARY KEY.
///
/// Each scenario uses its own table so failures are independent.
#[tokio::test]
#[ignore = "Requires non-distributed Cayenne catalog support: https://github.com/spiceai/spiceai/issues/9942"]
async fn test_cayenne_dml_comprehensive() -> Result<(), String> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;

    let temp_dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let data_dir = temp_dir.path().join("data");
    let metadata_dir = temp_dir.path().join("metadata");

    // Box::pin the inner future to heap-allocate it. The 17 test scenarios
    // produce a state machine struct too large for the default thread stack.
    test_request_context()
        .scope(Box::pin(async {
            let mut h = CayenneTestHarness::new(&data_dir, &metadata_dir).await?;

            // ---------------------------------------------------------------
            // S1  Basic insert – two rows
            // ---------------------------------------------------------------
            h.create_table("s1").await?;
            h.doput_and_assert(
                "s1",
                &[1, 2],
                &["Alice", "Bob"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob   |",
                    "+----+-------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S2  Upsert same PKs five times (extended cycle)
            // ---------------------------------------------------------------
            h.create_table("s2").await?;
            for round in 1..=5u32 {
                let name_a = format!("A{round}");
                let name_b = format!("B{round}");
                h.doput_and_assert(
                    "s2",
                    &[1, 2],
                    &[&name_a, &name_b],
                    &[
                        "+----+------+",
                        "| id | name |",
                        "+----+------+",
                        &format!("| 1  | {name_a:<4} |"),
                        &format!("| 2  | {name_b:<4} |"),
                        "+----+------+",
                    ],
                )
                .await
                .map_err(|e| format!("S2 round {round}: {e}"))?;
            }

            // ---------------------------------------------------------------
            // S3  Upsert with partial PK overlap (some new, some existing)
            // ---------------------------------------------------------------
            h.create_table("s3").await?;
            h.doput_and_assert(
                "s3",
                &[1, 2],
                &["Alice", "Bob"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob   |",
                    "+----+-------+",
                ],
            )
            .await?;
            // Upsert ids 2,3 - id 2 updated, id 3 inserted
            h.doput_and_assert(
                "s3",
                &[2, 3],
                &["Bob2", "Carol"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob2  |",
                    "| 3  | Carol |",
                    "+----+-------+",
                ],
            )
            .await?;
            // Upsert ids 1,3,4 - ids 1,3 updated, id 4 inserted
            h.doput_and_assert(
                "s3",
                &[1, 3, 4],
                &["Ax", "Cx", "Dave"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | Ax   |",
                    "| 2  | Bob2 |",
                    "| 3  | Cx   |",
                    "| 4  | Dave |",
                    "+----+------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S4  Insert then DELETE one specific row
            // ---------------------------------------------------------------
            h.create_table("s4").await?;
            h.doput_and_assert(
                "s4",
                &[1, 2, 3],
                &["Alice", "Bob", "Carol"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob   |",
                    "| 3  | Carol |",
                    "+----+-------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "DELETE FROM cyc.ns.s4 WHERE id = 2",
                "s4",
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 3  | Carol |",
                    "+----+-------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S5  Insert then DELETE all rows
            // ---------------------------------------------------------------
            h.create_table("s5").await?;
            h.doput_and_assert(
                "s5",
                &[1, 2],
                &["Alice", "Bob"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob   |",
                    "+----+-------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert("DELETE FROM cyc.ns.s5", "s5", &["++", "++"])
                .await?;

            // ---------------------------------------------------------------
            // S6  Insert -> DELETE one row -> re-insert same PK with new value
            // ---------------------------------------------------------------
            h.create_table("s6").await?;
            h.doput_and_assert(
                "s6",
                &[1, 2],
                &["Alice", "Bob"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob   |",
                    "+----+-------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "DELETE FROM cyc.ns.s6 WHERE id = 1",
                "s6",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 2  | Bob  |",
                    "+----+------+",
                ],
            )
            .await?;
            // Re-insert id=1 with different value
            h.doput_and_assert(
                "s6",
                &[1],
                &["Alice2"],
                &[
                    "+----+--------+",
                    "| id | name   |",
                    "+----+--------+",
                    "| 1  | Alice2 |",
                    "| 2  | Bob    |",
                    "+----+--------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S7  Insert -> SQL UPDATE one row
            // ---------------------------------------------------------------
            h.create_table("s7").await?;
            h.doput_and_assert(
                "s7",
                &[1, 2],
                &["Alice", "Bob"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "| 2  | Bob   |",
                    "+----+-------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "UPDATE cyc.ns.s7 SET name = 'Alice2' WHERE id = 1",
                "s7",
                &[
                    "+----+--------+",
                    "| id | name   |",
                    "+----+--------+",
                    "| 1  | Alice2 |",
                    "| 2  | Bob    |",
                    "+----+--------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S8  Insert -> UPDATE -> UPDATE again (chained updates)
            // ---------------------------------------------------------------
            h.create_table("s8").await?;
            h.doput_and_assert(
                "s8",
                &[1, 2],
                &["A", "B"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "UPDATE cyc.ns.s8 SET name = 'X' WHERE id = 1",
                "s8",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | X    |",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "UPDATE cyc.ns.s8 SET name = 'Y' WHERE id = 1",
                "s8",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | Y    |",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "UPDATE cyc.ns.s8 SET name = 'Z'",
                "s8",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | Z    |",
                    "| 2  | Z    |",
                    "+----+------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S9  Insert -> Upsert -> DELETE -> verify deletion post-upsert
            // ---------------------------------------------------------------
            h.create_table("s9").await?;
            h.doput_and_assert(
                "s9",
                &[1, 2],
                &["A", "B"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.doput_and_assert(
                "s9",
                &[1, 2],
                &["A2", "B2"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A2   |",
                    "| 2  | B2   |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "DELETE FROM cyc.ns.s9 WHERE id = 1",
                "s9",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 2  | B2   |",
                    "+----+------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S10  Interleaved: Insert 1,2 -> Upsert 1 -> Delete 2 -> Insert 3
            // ---------------------------------------------------------------
            h.create_table("s10").await?;
            h.doput_and_assert(
                "s10",
                &[1, 2],
                &["A", "B"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.doput_and_assert(
                "s10",
                &[1],
                &["A2"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A2   |",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "DELETE FROM cyc.ns.s10 WHERE id = 2",
                "s10",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A2   |",
                    "+----+------+",
                ],
            )
            .await?;
            h.doput_and_assert(
                "s10",
                &[3],
                &["C"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A2   |",
                    "| 3  | C    |",
                    "+----+------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S11  Upsert with NULL -> non-NULL -> back to NULL
            // ---------------------------------------------------------------
            h.create_table("s11").await?;
            {
                let schema = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("name", DataType::Utf8View, true),
                ]));
                let batch = RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int64Array::from(vec![1])),
                        Arc::new(StringViewArray::from(vec![None::<&str>])),
                    ],
                )
                .map_err(|e| format!("batch: {e}"))?;
                doput_to_table(&mut h.client, &["cyc", "ns", "s11"], batch).await?;
                h.cayenne_provider()
                    .refresh()
                    .await
                    .map_err(|e| e.to_string())?;
            }
            h.assert_query(
                "s11",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  |      |",
                    "+----+------+",
                ],
            )
            .await?;
            h.doput_and_assert(
                "s11",
                &[1],
                &["Alice"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | Alice |",
                    "+----+-------+",
                ],
            )
            .await?;
            {
                let schema = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("name", DataType::Utf8View, true),
                ]));
                let batch = RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int64Array::from(vec![1])),
                        Arc::new(StringViewArray::from(vec![None::<&str>])),
                    ],
                )
                .map_err(|e| format!("batch: {e}"))?;
                doput_to_table(&mut h.client, &["cyc", "ns", "s11"], batch).await?;
                h.cayenne_provider()
                    .refresh()
                    .await
                    .map_err(|e| e.to_string())?;
            }
            h.assert_query(
                "s11",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  |      |",
                    "+----+------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S12  DELETE -> Upsert deleted PK -> verify re-appears
            // ---------------------------------------------------------------
            h.create_table("s12").await?;
            h.doput_and_assert(
                "s12",
                &[1, 2],
                &["A", "B"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "DELETE FROM cyc.ns.s12 WHERE id = 1",
                "s12",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.doput_and_assert(
                "s12",
                &[1],
                &["A_new"],
                &[
                    "+----+-------+",
                    "| id | name  |",
                    "+----+-------+",
                    "| 1  | A_new |",
                    "| 2  | B     |",
                    "+----+-------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S13  DELETE all -> Insert -> verify
            // ---------------------------------------------------------------
            h.create_table("s13").await?;
            h.doput_and_assert(
                "s13",
                &[1, 2],
                &["A", "B"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert("DELETE FROM cyc.ns.s13", "s13", &["++", "++"])
                .await?;
            h.doput_and_assert(
                "s13",
                &[10, 20],
                &["X", "Y"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 10 | X    |",
                    "| 20 | Y    |",
                    "+----+------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S14  Single-row table - multiple upserts (8 rounds)
            // ---------------------------------------------------------------
            h.create_table("s14").await?;
            for round in 1..=8u32 {
                let name = format!("v{round}");
                h.doput_and_assert(
                    "s14",
                    &[1],
                    &[&name],
                    &[
                        "+----+------+",
                        "| id | name |",
                        "+----+------+",
                        &format!("| 1  | {name:<4} |"),
                        "+----+------+",
                    ],
                )
                .await
                .map_err(|e| format!("S14 round {round}: {e}"))?;
            }

            // ---------------------------------------------------------------
            // S15  Insert -> UPDATE -> DELETE updated row -> verify others
            // ---------------------------------------------------------------
            h.create_table("s15").await?;
            h.doput_and_assert(
                "s15",
                &[1, 2, 3],
                &["A", "B", "C"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B    |",
                    "| 3  | C    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "UPDATE cyc.ns.s15 SET name = 'B2' WHERE id = 2",
                "s15",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B2   |",
                    "| 3  | C    |",
                    "+----+------+",
                ],
            )
            .await?;
            h.sql_mutate_and_assert(
                "DELETE FROM cyc.ns.s15 WHERE id = 2",
                "s15",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 3  | C    |",
                    "+----+------+",
                ],
            )
            .await?;

            // ---------------------------------------------------------------
            // S16  Rapid back-to-back upserts (10 rounds, no sleep)
            // ---------------------------------------------------------------
            h.create_table("s16").await?;
            h.doput_and_assert(
                "s16",
                &[1],
                &["v0"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | v0   |",
                    "+----+------+",
                ],
            )
            .await?;
            for round in 1..=10u32 {
                let name = format!("v{round}");
                h.doput_and_assert(
                    "s16",
                    &[1],
                    &[&name],
                    &[
                        "+----+------+",
                        "| id | name |",
                        "+----+------+",
                        &format!("| 1  | {name:<4} |"),
                        "+----+------+",
                    ],
                )
                .await
                .map_err(|e| format!("S16 round {round}: {e}"))?;
            }

            // ---------------------------------------------------------------
            // S17  Mix: DoPut inserts + DoPut upsert + SQL DELETE + SQL UPDATE
            // ---------------------------------------------------------------
            h.create_table("s17").await?;
            h.doput_and_assert(
                "s17",
                &[1, 2, 3, 4, 5],
                &["A", "B", "C", "D", "E"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B    |",
                    "| 3  | C    |",
                    "| 4  | D    |",
                    "| 5  | E    |",
                    "+----+------+",
                ],
            )
            .await?;
            // Upsert ids 2,4 (overlap) + insert id 6 (new)
            h.doput_and_assert(
                "s17",
                &[2, 4, 6],
                &["B2", "D2", "F"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B2   |",
                    "| 3  | C    |",
                    "| 4  | D2   |",
                    "| 5  | E    |",
                    "| 6  | F    |",
                    "+----+------+",
                ],
            )
            .await?;
            // Delete ids 3,5
            h.sql_mutate_and_assert(
                "DELETE FROM cyc.ns.s17 WHERE id IN (3, 5)",
                "s17",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A    |",
                    "| 2  | B2   |",
                    "| 4  | D2   |",
                    "| 6  | F    |",
                    "+----+------+",
                ],
            )
            .await?;
            // Update remaining: set name = name || '!'
            h.sql_mutate_and_assert(
                "UPDATE cyc.ns.s17 SET name = name || '!'",
                "s17",
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | A!   |",
                    "| 2  | B2!  |",
                    "| 4  | D2!  |",
                    "| 6  | F!   |",
                    "+----+------+",
                ],
            )
            .await?;
            // DoPut upsert + new: ids 1 (existing) and 7 (new)
            h.doput_and_assert(
                "s17",
                &[1, 7],
                &["AX", "G"],
                &[
                    "+----+------+",
                    "| id | name |",
                    "+----+------+",
                    "| 1  | AX   |",
                    "| 2  | B2!  |",
                    "| 4  | D2!  |",
                    "| 6  | F!   |",
                    "| 7  | G    |",
                    "+----+------+",
                ],
            )
            .await?;

            Ok(())
        }))
        .await
}
