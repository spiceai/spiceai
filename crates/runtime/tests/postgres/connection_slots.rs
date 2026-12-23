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

//! Concurrent federated queries on a `PostgreSQL` server whose connection slots are
//! all taken.
//!
//! The server is up and refuses only new connections (SQLSTATE 53300), so a query that
//! finds every pooled connection busy waits for one of them. `source_stopped` is the
//! other half: with the server down, a query must not wait.

use std::{collections::HashMap, sync::Arc, time::Duration};

use app::AppBuilder;
use runtime::Runtime;
use secrecy::ExposeSecret;
use spicepod::{
    component::{caching::SQLResultsCacheConfig, dataset::Dataset},
    param::Params,
};
use tokio_postgres::{Client, error::SqlState};

use crate::{
    configure_test_datafusion, init_tracing,
    postgres::common::{self, get_pg_params, single_count},
    utils::{register_test_connectors, run_query, runtime_ready_check, test_request_context},
};

/// Every slot the server has. None is reserved for superusers.
const MAX_CONNECTIONS: usize = 10;

/// As many queries as the pool may open connections for, so each query that finds no
/// idle connection makes the pool ask the server for another one.
const QUERIES: usize = 8;

/// Each query holds its connection for 0.5 s, so the eight overlap.
const SEED: &str = "CREATE VIEW slow_source AS
     SELECT count(*) AS n FROM generate_series(1, 3), pg_sleep(0.5);";

/// Takes every slot that is left. The server's own refusal proves that none is.
async fn fill(port: u16) -> Result<Vec<Client>, anyhow::Error> {
    let mut held = Vec::new();
    loop {
        match common::connect(port).await {
            Ok(client) => held.push(client),
            Err(e) => {
                let code = e
                    .downcast_ref::<tokio_postgres::Error>()
                    .and_then(tokio_postgres::Error::code);
                anyhow::ensure!(
                    code == Some(&SqlState::TOO_MANY_CONNECTIONS),
                    "the server must refuse because it is full, got: {e:?}"
                );
                return Ok(held);
            }
        }
    }
}

#[tokio::test]
async fn concurrent_queries_wait_while_postgres_has_no_connection_slot_free()
-> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container =
                common::start_postgres_docker_container_with_max_connections(MAX_CONNECTIONS)
                    .await?;
            let scenario = async {
                let port = container.host_port(5432)?;
                let admin = common::connect(port).await?;
                admin.batch_execute(SEED).await?;

                let mut ds = Dataset::new(
                    "postgres:public.slow_source".to_string(),
                    "slow_source".to_string(),
                );
                ds.params = Some(Params::from_string_map(
                    get_pg_params(usize::from(port))
                        .into_iter()
                        .map(|(k, v)| (k, v.expose_secret().to_string()))
                        .chain([("connection_pool_size".to_string(), QUERIES.to_string())])
                        .collect::<HashMap<String, String>>(),
                ));

                register_test_connectors().await;
                // Every query has to reach the pool: a cached answer would hide the checkout.
                let app = AppBuilder::new("postgres_connection_slots")
                    .with_dataset(ds)
                    .with_sql_cache(SQLResultsCacheConfig {
                        enabled: false,
                        ..Default::default()
                    })
                    .build();
                configure_test_datafusion();
                let rt = Arc::new(Runtime::builder().with_app(app).build().await);
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_mins(2)) => {
                        anyhow::bail!("Timed out waiting for the dataset to load");
                    }
                    () = Arc::clone(&rt).load_components() => {}
                }
                runtime_ready_check(&rt).await;

                let held = fill(port).await?;
                let pooled: i64 = admin
                    .query_one(
                        "SELECT count(*) FROM pg_stat_activity
                         WHERE application_name LIKE 'Spice.ai%'",
                        &[],
                    )
                    .await?
                    .get(0);
                anyhow::ensure!(
                    (1..QUERIES.try_into()?).contains(&pooled),
                    "{QUERIES} queries must share fewer connections, Spice holds {pooled}"
                );

                let queries = (0..QUERIES).map(|_| run_query(&rt, "SELECT n FROM slow_source"));
                let outcomes = futures::future::join_all(queries).await;
                let mut failures = Vec::new();
                for (query, outcome) in outcomes.into_iter().enumerate() {
                    match outcome.and_then(|batches| single_count(&batches)) {
                        Ok(3) => {}
                        Ok(n) => failures.push(format!("query {query} counted {n} rows, not 3")),
                        Err(e) => failures.push(format!("query {query} failed: {e}")),
                    }
                }
                anyhow::ensure!(
                    failures.is_empty(),
                    "{} of {QUERIES} queries failed with {} slots held elsewhere:\n{}",
                    failures.len(),
                    held.len(),
                    failures.join("\n")
                );
                Ok(())
            }
            .await;
            container.remove_after(scenario).await
        })
        .await
}

/// As many queries on each dataset as its pool may open connections for.
const QUERIES_PER_DATASET: usize = 4;

/// Two roles, so that the server can tell the two pools apart.
const ROLES: [&str; 2] = ["reader_a", "reader_b"];

/// A dataset on the view of [`SEED`], with a pool of its own for `role`.
fn dataset_for(role: &str, port: u16) -> Dataset {
    let mut ds = Dataset::new(
        "postgres:public.slow_source".to_string(),
        format!("slow_{role}"),
    );
    ds.params = Some(Params::from_string_map(
        get_pg_params(usize::from(port))
            .into_iter()
            .map(|(k, v)| (k, v.expose_secret().to_string()))
            .chain([
                ("pg_user".to_string(), role.to_string()),
                (
                    "connection_pool_size".to_string(),
                    QUERIES_PER_DATASET.to_string(),
                ),
            ])
            .collect::<HashMap<String, String>>(),
    ));
    ds
}

/// Two datasets on one server are two pools that draw on the same connection slots. With
/// every slot taken, the queries of each dataset wait for a connection of their own pool,
/// at the same time as those of the other.
#[tokio::test]
async fn queries_on_two_datasets_wait_while_their_postgres_has_no_connection_slot_free()
-> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container =
                common::start_postgres_docker_container_with_max_connections(MAX_CONNECTIONS)
                    .await?;
            let scenario = async {
                let port = container.host_port(5432)?;
                let admin = common::connect(port).await?;
                admin.batch_execute(SEED).await?;
                for role in ROLES {
                    admin
                        .batch_execute(&format!(
                            "CREATE ROLE {role} LOGIN PASSWORD '{}';
                             GRANT SELECT ON slow_source TO {role};",
                            common::PG_PASSWORD
                        ))
                        .await?;
                }

                register_test_connectors().await;
                // Every query has to reach its pool: a cached answer would hide the checkout.
                let app = AppBuilder::new("postgres_connection_slots_two_datasets")
                    .with_dataset(dataset_for(ROLES[0], port))
                    .with_dataset(dataset_for(ROLES[1], port))
                    .with_sql_cache(SQLResultsCacheConfig {
                        enabled: false,
                        ..Default::default()
                    })
                    .build();
                configure_test_datafusion();
                let rt = Arc::new(Runtime::builder().with_app(app).build().await);
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_mins(2)) => {
                        anyhow::bail!("Timed out waiting for the datasets to load");
                    }
                    () = Arc::clone(&rt).load_components() => {}
                }
                runtime_ready_check(&rt).await;

                let held = fill(port).await?;
                anyhow::ensure!(
                    !held.is_empty(),
                    "the test must take the slots that are left"
                );
                for role in ROLES {
                    let pooled: i64 = admin
                        .query_one(
                            "SELECT count(*) FROM pg_stat_activity WHERE usename = $1",
                            &[&role],
                        )
                        .await?
                        .get(0);
                    anyhow::ensure!(
                        (1..QUERIES_PER_DATASET.try_into()?).contains(&pooled),
                        "{QUERIES_PER_DATASET} queries of {role} must share fewer connections, \
                         its pool holds {pooled}"
                    );
                }

                // Interleaved, so that the two pools wait at the same time.
                let sql: Vec<(&str, String)> = (0..QUERIES_PER_DATASET)
                    .flat_map(|_| ROLES)
                    .map(|role| (role, format!("SELECT n FROM slow_{role}")))
                    .collect();
                let outcomes =
                    futures::future::join_all(sql.iter().map(|(_, sql)| run_query(&rt, sql))).await;
                let mut failures = Vec::new();
                for ((role, _), outcome) in sql.iter().zip(outcomes) {
                    match outcome.and_then(|batches| single_count(&batches)) {
                        Ok(3) => {}
                        Ok(n) => {
                            failures.push(format!("a query of {role} counted {n} rows, not 3"));
                        }
                        Err(e) => failures.push(format!("a query of {role} failed: {e}")),
                    }
                }
                anyhow::ensure!(
                    failures.is_empty(),
                    "{} of {} queries failed with {} slots held elsewhere:\n{}",
                    failures.len(),
                    sql.len(),
                    held.len(),
                    failures.join("\n")
                );
                Ok(())
            }
            .await;
            container.remove_after(scenario).await
        })
        .await
}
