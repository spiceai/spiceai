/*
Copyright 2024-2025 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIE OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use app::AppBuilder;
use runtime::Runtime;
use spicepod::{component::dataset::Dataset, param::Params};
use tokio::time::sleep;

use crate::{
    configure_test_datafusion, init_tracing,
    utils::{
        free_ports, register_test_connectors, runtime_ready_check_with_timeout,
        test_request_context,
    },
};

pub fn get_s3_dataset(s3_uri: &str, name: &str) -> Dataset {
    let mut dataset = Dataset::new(s3_uri, name);
    dataset.params = Some(Params::from_string_map(
        vec![
            ("file_format".to_string(), "parquet".to_string()),
            ("client_timeout".to_string(), "120s".to_string()),
        ]
        .into_iter()
        .collect(),
    ));
    dataset
}

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Starts the runtime's HTTP and Flight servers on ports the operating system
/// reports free, waits until the HTTP server answers `/health`, and returns its
/// port.
///
/// Both tests measure how long shutdown waits for an in-flight HTTP query, so
/// the HTTP server must be serving before the query is sent. A server that
/// failed to bind (its port taken by another process) leaves nothing in flight,
/// and shutdown would return at once; this returns that bind error instead.
async fn start_servers(rt: &Arc<Runtime>) -> Result<u16, anyhow::Error> {
    let [http_port, flight_port] = free_ports();
    tracing::debug!("Ports: http: {http_port}, flight: {flight_port}");

    let api_config = runtime::config::Config::new()
        .with_http_bind_address(SocketAddr::new(LOCALHOST, http_port))
        .with_flight_bind_address(SocketAddr::new(LOCALHOST, flight_port));

    let servers_rt = Arc::clone(rt);
    let mut servers = tokio::spawn(async move {
        Box::pin(servers_rt.start_servers(api_config, None, runtime::auth::EndpointAuth::no_auth()))
            .await
    });

    // The deadline covers each request too: a listener that accepts a connection
    // and never answers would otherwise hold a single `/health` request forever.
    let health_url = format!("http://{LOCALHOST}:{http_port}/health");
    let serving = async {
        while reqwest::get(&health_url).await.is_err() {
            sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::select! {
        // A bind error ends the server task at once; report it before any answer
        // on that port, which would come from another process.
        biased;
        outcome = &mut servers => {
            return match outcome? {
                Ok(()) => Err(anyhow::anyhow!(
                    "The runtime's servers stopped before the test sent its query"
                )),
                Err(e) => Err(anyhow::anyhow!("The runtime's servers failed to start: {e}")),
            };
        }
        answered = tokio::time::timeout(Duration::from_secs(10), serving) => {
            if answered.is_err() {
                servers.abort();
                anyhow::bail!(
                    "The HTTP server on port {http_port} did not answer /health within 10 seconds"
                );
            }
        }
    }

    Ok(http_port)
}

/// Test that the `shutdown_timeout` parameter is correctly applied:
/// 1. The runtime shutdown waits for 5 seconds for a long-running HTTP operation to complete.
/// 2. The runtime shutdown is forced after 5 seconds.
#[tokio::test]
async fn runtime_shutdown_timeout_force() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,runtime=debug,info"));
    register_test_connectors().await;

    test_request_context()
        .scope(async {

            let app = AppBuilder::new("lineitem")
                .with_dataset(get_s3_dataset(
                    "s3://spice-datasets-gjezag77s0hu/tpch_sf100/lineitem.parquet",
                    "lineitem",
                ))
                .with_shutdown_timeout("5s")
                .build();

            configure_test_datafusion();
            let rt =  Arc::new(Runtime::builder().with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                .with_app(app)
                .build()
                .await);
            let load_components_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::anyhow!("Timed out waiting for datasets to load"));
                }
                () = load_components_rt.load_components() => {}
            }

            runtime_ready_check_with_timeout(rt.as_ref(), Duration::from_secs(30)).await;
            let http_port = start_servers(&rt).await?;

            // Simulate a long running HTTP query
            let addr = format!("127.0.0.1:{http_port}");
            tokio::spawn(async move {
                let client = reqwest::Client::new();
                client.post(format!("http://{addr}/v1/sql"))
                    .body("SELECT AVG(l_quantity) FROM lineitem;")
                    .send()
                    .await
            });

            // Ensures that the HTTP query is started before the shutdown
            sleep(std::time::Duration::from_secs(1)).await;

            let start_time = std::time::Instant::now();

            tokio::select! {
                // Operation is expected to be completed within 5 seconds, add extra buffer to ensure test robustness
                () = tokio::time::sleep(std::time::Duration::from_secs(10)) => {
                    return Err(anyhow::anyhow!("Timed out waiting for runtime termination"));
                }
               () = rt.shutdown() => {}
            };
            let elapsed_time = start_time.elapsed();
            tracing::debug!("Runtime shutdown completed in {elapsed_time:?}");

            assert!(
                elapsed_time >= std::time::Duration::from_secs(5),
                "Runtime termination completed in {elapsed_time:?}, but expected to wait at least 5 seconds"
            );

            Ok(())
        })
        .await
}

/// Test graceful shutdown of the runtime:
/// 1. The runtime shutdown waits for a long-running HTTP operation to complete.
/// 2. Once the operation is completed within 5 seconds, the runtime termination is completed immediately.
#[tokio::test]
async fn runtime_shutdown_timeout_grace() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,runtime=debug,info"));
    register_test_connectors().await;

    test_request_context()
        .scope(async {

            let app = AppBuilder::new("lineitem")
                .with_dataset(get_s3_dataset(
                    "s3://spice-datasets-gjezag77s0hu/tpch_sf100/lineitem.parquet",
                    "lineitem",
                ))
                .with_shutdown_timeout("20s")
                .build();

            configure_test_datafusion();
            let rt =  Arc::new(Runtime::builder().with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                .with_app(app)
                .build()
                .await);
            let load_components_rt = Arc::clone(&rt);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::anyhow!("Timed out waiting for datasets to load"));
                }
                () = load_components_rt.load_components() => {}
            }

            runtime_ready_check_with_timeout(rt.as_ref(), Duration::from_secs(30)).await;
            let http_port = start_servers(&rt).await?;

            let start_time = std::time::Instant::now();

            // Simulate a long running HTTP query, that is finished (cancelled) after 5 seconds, 
            // ensure that the runtime is terminated as soon as the query is completed
            let addr = format!("127.0.0.1:{http_port}");
            tokio::spawn(async move {
                let client = reqwest::Client::new();
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    client.post(format!("http://{addr}/v1/sql"))
                        .body("SELECT AVG(l_quantity) FROM lineitem;")
                        .send()
                ).await
            });

            // Ensures that the HTTP query is started before the shutdown
            sleep(std::time::Duration::from_secs(1)).await;

            tokio::select! {
                // Operation is expected to be completed within 5 seconds, add extra buffer to ensure test robustness
                () = tokio::time::sleep(std::time::Duration::from_secs(10)) => {
                    return Err(anyhow::anyhow!("Timed out waiting for runtime termination"));
                }
               () = rt.shutdown() => {}
            };
            let elapsed_time = start_time.elapsed();

            tracing::debug!("Runtime shutdown completed in {elapsed_time:?}");

            assert!(
                elapsed_time >= std::time::Duration::from_secs(5),
                "Runtime termination completed in {elapsed_time:?}, but expected to wait 5 seconds for operation completion"
            );

            Ok(())
        })
        .await
}
