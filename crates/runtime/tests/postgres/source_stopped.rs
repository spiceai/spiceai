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

//! Queries on a federated `PostgreSQL` dataset after `PostgreSQL` stops under a
//! running runtime.
//!
//! The connection pool opens connections in background tasks. Unless a checkout
//! returns a failed connection attempt's error at once, and the pool's connection
//! retry is off, a query that finds no usable idle connection waits out the pool's
//! connection timeout (30 s) or a retry backoff of up to 15 s, then reports a pool
//! timeout instead of the connection error.

use std::{
    collections::HashMap,
    io::ErrorKind,
    sync::Arc,
    time::{Duration, Instant},
};

use app::AppBuilder;
use arrow::array::{Array, Int64Array};
use runtime::Runtime;
use secrecy::ExposeSecret;
use spicepod::{
    component::{caching::SQLResultsCacheConfig, dataset::Dataset},
    param::Params,
};
use tokio::net::TcpStream;

use crate::{
    configure_test_datafusion, init_tracing,
    postgres::common::{self, get_pg_params},
    utils::{register_test_connectors, run_query, runtime_ready_check, test_request_context},
};

/// Queries run in a row after the stop. Under a retry backoff, the eighth failure
/// came 12.8 s after the seventh, so ten covers every step of it.
const QUERIES_WHILE_STOPPED: usize = 10;

/// How long one query may take to fail. A refused connection fails in
/// milliseconds; the pool's timeout is 30 s and a retry backoff reaches 15 s.
const FAIL_WITHIN: Duration = Duration::from_secs(5);

/// How long the stopped container's published port may take to refuse connections.
const PORT_CLOSED_WITHIN: Duration = Duration::from_secs(30);

const SEED: &str = "DROP TABLE IF EXISTS stopped_source;
     CREATE TABLE stopped_source (id bigint PRIMARY KEY);
     INSERT INTO stopped_source SELECT g FROM generate_series(1, 3) g;";

fn count(batches: &[arrow::record_batch::RecordBatch]) -> Result<i64, anyhow::Error> {
    let batch = batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .ok_or_else(|| anyhow::anyhow!("no rows"))?;
    let counts = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow::anyhow!("count(*) is not Int64"))?;
    anyhow::ensure!(
        counts.len() == 1 && !counts.is_null(0),
        "expected one count"
    );
    Ok(counts.value(0))
}

/// Waits until `port` refuses connections, so the timed queries measure the pool
/// rather than a port that is still closing.
async fn wait_until_refused(port: u16) -> Result<(), anyhow::Error> {
    let deadline = Instant::now() + PORT_CLOSED_WITHIN;
    loop {
        let attempt = tokio::time::timeout(
            Duration::from_secs(1),
            TcpStream::connect(("127.0.0.1", port)),
        )
        .await;
        if let Ok(Err(e)) = &attempt
            && e.kind() == ErrorKind::ConnectionRefused
        {
            return Ok(());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "port {port} still did not refuse connections {PORT_CLOSED_WITHIN:?} after PostgreSQL stopped: {attempt:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn every_query_fails_fast_while_postgres_is_stopped() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            // Its own container, never `POSTGRES_TEST_PORT`: the test stops it.
            let container = common::start_postgres_docker_container().await?;
            let scenario = async {
                let port = container.host_port(5432)?;
                let client = common::connect(port).await?;
                client.batch_execute(SEED).await?;
                let expected: i64 = client
                    .query_one("SELECT count(*) FROM stopped_source", &[])
                    .await?
                    .get(0);

                let mut ds = Dataset::new(
                    "postgres:public.stopped_source".to_string(),
                    "stopped_source".to_string(),
                );
                ds.params = Some(Params::from_string_map(
                    get_pg_params(usize::from(port))
                        .into_iter()
                        .map(|(k, v)| (k, v.expose_secret().to_string()))
                        .collect::<HashMap<String, String>>(),
                ));

                register_test_connectors().await;
                // Every query has to reach the pool: a cached answer would hide the checkout.
                let app = AppBuilder::new("postgres_source_stopped")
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

                let query = "SELECT count(*) FROM stopped_source";
                let served = count(&run_query(&rt, query).await?)?;
                anyhow::ensure!(
                    served == expected,
                    "before the stop, Spice counted {served} rows and PostgreSQL {expected}"
                );

                container.stop().await?;
                wait_until_refused(port).await?;

                let mut failures = Vec::new();
                for attempt in 1..=QUERIES_WHILE_STOPPED {
                    let started = Instant::now();
                    let outcome = tokio::time::timeout(FAIL_WITHIN, run_query(&rt, query)).await;
                    let elapsed = started.elapsed();
                    match outcome {
                        Err(_) => failures.push(format!(
                            "query {attempt} was still waiting after {FAIL_WITHIN:?}"
                        )),
                        Ok(Ok(batches)) => failures.push(format!(
                            "query {attempt} answered with PostgreSQL stopped: {batches:?}"
                        )),
                        Ok(Err(e)) => {
                            let message = e.to_string();
                            eprintln!("query {attempt} failed after {elapsed:?}: {message}");
                            if !message.contains("error connecting to server") {
                                failures.push(format!(
                                    "query {attempt} failed without the connection error: {message}"
                                ));
                            }
                        }
                    }
                }
                anyhow::ensure!(failures.is_empty(), "{}", failures.join("\n"));
                Ok(())
            }
            .await;
            container.remove_after(scenario).await
        })
        .await
}
