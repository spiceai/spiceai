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

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use arrow::array::{Int32Array, RecordBatch, StringArray};
use arrow_flight::{
    FlightClient, FlightDescriptor, PutResult, encode::FlightDataEncoderBuilder, error::FlightError,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::TableReference;
use futures::{Stream, TryStreamExt as _};
use runtime::{
    Runtime,
    auth::EndpointAuth,
    component::dataset::acceleration::{Acceleration, Engine},
    config::Config,
    datafusion::DataFusion,
    flight::RateLimits,
    internal_table::create_internal_accelerated_table,
};
use runtime_auth::FlightBasicAuth;
use runtime_secrets::Secrets;
use spicepod::component::{caching::SQLResultsCacheConfig, dataset::Dataset};
use tokio::{sync::RwLock, time::sleep};
use tonic::transport::Channel;

use crate::{
    configure_test_datafusion,
    utils::{free_ports, register_test_connectors, runtime_ready_check, wait_until_true},
};

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

mod do_get;
mod do_put;
mod prepared_statement_handles;
mod prepared_statements;
mod query_errors;
mod server_timing;
mod sidecar;
mod statement_substrait_plan;
mod statement_update;
mod trace_id;

/// The ports a test app's servers listen on.
struct ServerPorts {
    flight: u16,
    metrics: u16,
}

async fn start_spice_test_app(
    flight_auth: Option<Arc<dyn FlightBasicAuth + Send + Sync>>,
    rate_limits: Option<RateLimits>,
    test_dataset: Option<Dataset>,
) -> Result<(Channel, Arc<DataFusion>), anyhow::Error> {
    let (channel, df, _ports) =
        start_spice_test_app_with_metrics_port(flight_auth, rate_limits, test_dataset, None)
            .await?;
    Ok((channel, df))
}

/// Starts an app whose SQL results cache is configured.
///
/// Without a config the app has no cache provider at all and every query
/// reports `CacheDisabled`, which is what the tests that do not care about
/// caching want — so they keep passing `None` through the helpers above.
async fn start_spice_test_app_with_cache(
    flight_auth: Option<Arc<dyn FlightBasicAuth + Send + Sync>>,
    sql_cache: SQLResultsCacheConfig,
) -> Result<(Channel, Arc<DataFusion>), anyhow::Error> {
    let (channel, df, _ports) =
        start_spice_test_app_with_metrics_port(flight_auth, None, None, Some(sql_cache)).await?;
    Ok((channel, df))
}

async fn start_spice_test_app_with_metrics_port(
    flight_auth: Option<Arc<dyn FlightBasicAuth + Send + Sync>>,
    rate_limits: Option<RateLimits>,
    test_dataset: Option<Dataset>,
    sql_cache: Option<SQLResultsCacheConfig>,
) -> Result<(Channel, Arc<DataFusion>, ServerPorts), anyhow::Error> {
    // The operating system picks ports no socket holds, where a random draw from
    // a fixed range could take a port another test process is serving on. They
    // are released before the runtime binds them, so a short window remains, and
    // a bind failure in it is printed rather than dropped.
    let [http_port, flight_port, metrics_port] = free_ports();

    tracing::debug!("Ports: http: {http_port}, flight: {flight_port}, metrics: {metrics_port}");

    register_test_connectors().await;

    let api_config = Config::new()
        .with_http_bind_address(SocketAddr::new(LOCALHOST, http_port))
        .with_flight_bind_address(SocketAddr::new(LOCALHOST, flight_port));

    let registry = prometheus::Registry::new();

    configure_test_datafusion();
    let mut rt_builder = Runtime::builder()
        .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
        .with_metrics_server(SocketAddr::new(LOCALHOST, metrics_port), registry);

    if let Some(rate_limits) = rate_limits {
        rt_builder = rt_builder.with_rate_limits(rate_limits);
    }

    let mut app_builder = app::AppBuilder::new("test_app");
    if let Some(dataset) = test_dataset {
        app_builder = app_builder.with_dataset(dataset);
    }
    if let Some(sql_cache) = sql_cache {
        app_builder = app_builder.with_sql_cache(sql_cache);
    }
    let app = app_builder.build();
    let rt = Arc::new(rt_builder.with_app(app).build().await);

    let cloned_rt = Arc::clone(&rt);
    tokio::select! {
        () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
            return Err(anyhow::anyhow!("Timed out waiting for datasets to load"));
        }
        () = cloned_rt.load_components() => {}
    };

    runtime_ready_check(&rt).await;

    let df = rt.datafusion();

    let test_record_batch = test_record_batch()?;

    register_test_table(
        &df,
        test_record_batch.schema(),
        TableReference::parse_str("public.my_table"),
        Arc::clone(&rt),
    )
    .await?;

    let mut auth = EndpointAuth::default();

    if let Some(flight_auth) = flight_auth {
        auth = auth.with_flight_basic_auth(flight_auth);
    }

    // Start the servers. A bind failure would otherwise surface only as the
    // readiness timeout below, so print it; `eprintln!` because the test tracing
    // subscriber is thread-local.
    tokio::spawn(async move {
        if let Err(e) = Box::pin(rt.start_servers(api_config, None, auth)).await {
            eprintln!("The test app's servers stopped: {e}");
        }
    });

    // Wait for the servers to start
    tracing::info!("Waiting for servers to start...");
    wait_until_true(Duration::from_secs(10), || async {
        reqwest::get(format!("http://{LOCALHOST}:{http_port}/health"))
            .await
            .is_ok()
    })
    .await;

    // HTTP readiness does not mean the Flight server is ready, so connect to it
    // too: at the address it bound rather than `localhost`, which can resolve to
    // an address this server is not listening on.
    let endpoint = Channel::from_shared(format!("http://{LOCALHOST}:{flight_port}"))?;
    let start_time = std::time::Instant::now();
    let channel = loop {
        match endpoint.clone().connect().await {
            Ok(channel) => break channel,
            Err(e) if start_time.elapsed() > std::time::Duration::from_secs(30) => {
                return Err(anyhow::anyhow!(
                    "Flight server on port {flight_port} not ready within 30 seconds timeout: {e:?}"
                ));
            }
            Err(_) => sleep(std::time::Duration::from_millis(100)).await,
        }
    };

    Ok((
        channel,
        df,
        ServerPorts {
            flight: flight_port,
            metrics: metrics_port,
        },
    ))
}

fn test_record_batch() -> Result<RecordBatch, anyhow::Error> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Utf8, false),
    ]));

    RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .map_err(anyhow::Error::from)
}

fn create_flight_client(
    channel: Channel,
    api_key: Option<&str>,
) -> Result<FlightClient, anyhow::Error> {
    let mut client = FlightClient::new(channel);

    if let Some(api_key) = api_key {
        client
            .add_header("authorization", &format!("Bearer {api_key}"))
            .map_err(anyhow::Error::from)?;
    }

    Ok(client)
}

fn large_test_record_batch() -> Result<RecordBatch, anyhow::Error> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Utf8, false),
    ]));

    // Generate 35,000 rows of data
    let int_column = (1..=35_000).collect::<Vec<i32>>();
    let string_column = (1..=35_000)
        .map(|i| format!("row_{i}"))
        .collect::<Vec<String>>();

    RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(int_column)),
            Arc::new(StringArray::from(string_column)),
        ],
    )
    .map_err(anyhow::Error::from)
}

async fn register_test_table(
    datafusion: &Arc<DataFusion>,
    schema: SchemaRef,
    table_name: TableReference,
    runtime: Arc<Runtime>,
) -> Result<(), anyhow::Error> {
    let table = create_internal_accelerated_table(
        datafusion.runtime_status(),
        table_name.clone(),
        schema,
        None,
        Acceleration {
            engine: Engine::Cayenne,
            mode: runtime_acceleration::acceleration::Mode::Memory,
            ..Acceleration::default()
        },
        None,
        Arc::new(RwLock::new(Secrets::default())),
        runtime,
    )
    .await
    .map_err(anyhow::Error::from)?;

    datafusion
        .register_table_as_writable_and_with_schema(table_name, table.into_table())
        .map_err(anyhow::Error::from)?;

    Ok(())
}

async fn write_record_batches(
    client: &mut FlightClient,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<Vec<PutResult>, FlightError> {
    write_record_batches_to(client, "my_table", batches).await
}

async fn write_record_batches_to(
    client: &mut FlightClient,
    table: &str,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<Vec<PutResult>, FlightError> {
    let flight_descriptor = FlightDescriptor::new_path(vec![table.to_string()]);

    // collecting avoids a lifetime issue with the stream sending between threads
    #[expect(clippy::needless_collect)]
    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_flight_descriptor(Some(flight_descriptor))
        .build(futures::stream::iter(
            batches.into_iter().map(Ok).collect::<Vec<_>>(),
        ));

    let response: Vec<PutResult> = client
        .do_put(flight_data_stream)
        .await?
        .try_collect()
        .await?;

    Ok(response)
}

struct RepeatingStream {
    batch: RecordBatch,
}

impl Stream for RepeatingStream {
    type Item = Result<RecordBatch, FlightError>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(Some(Ok(self.batch.clone())))
    }
}
