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

use std::{collections::HashMap, num::NonZeroU32, path::Path, sync::Arc, time::Duration};

use crate::{
    flight::{
        RepeatingStream, create_flight_client, large_test_record_batch, start_spice_test_app,
        start_spice_test_app_with_metrics_port, test_record_batch, write_record_batches,
        write_record_batches_to,
    },
    init_tracing,
    utils::test_request_context,
};
use arrow::array::{Int64Array, RecordBatch};
use arrow_flight::{
    FlightDescriptor, PutResult, encode::FlightDataEncoderBuilder, error::FlightError,
    sql::client::FlightSqlServiceClient,
};
use arrow_schema::{DataType, Field, Schema};
use datafusion::assert_batches_eq;

use futures::stream::{self, TryStreamExt};
use governor::Quota;
use runtime::{datafusion::DataFusion, flight::RateLimits};
use runtime_auth::{FlightBasicAuth, api_key::ApiKeyAuth};
use spicepod::{
    acceleration::{Acceleration, Mode},
    component::{access::AccessMode, dataset::Dataset, runtime::ApiKey},
    param::Params,
};
use tokio::time::{sleep, timeout};
use tokio_stream::StreamExt;

#[tokio::test]
async fn test_flight_do_put_basic() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid:rw")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;

            let (channel, df) = start_spice_test_app(Some(auth), None, None).await?;

            let mut client = create_flight_client(channel, Some("valid"))?;

            let test_record_batch = test_record_batch()?;

            let response = write_record_batches(
                &mut client,
                // simulate two record batches / two FlightData messages
                vec![test_record_batch.clone(), test_record_batch].into_iter(),
            )
            .await?;

            let response_str = format!("{response:?}");
            insta::assert_snapshot!("do_put_basic_reponse", response_str);

            let query = df
                .query_builder("SELECT * from my_table")
                .build()
                .run()
                .await?;

            let results: Vec<RecordBatch> = query.data.try_collect::<Vec<RecordBatch>>().await?;
            let results_str =
                arrow::util::pretty::pretty_format_batches(&results).expect("pretty batches");
            insta::assert_snapshot!("do_put_basic_table_content", results_str);

            Ok(())
        })
        .await
}

#[tokio::test]
async fn test_do_put_stream_error() -> Result<(), Box<dyn std::error::Error>> {
    let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid:rw")]))
        as Arc<dyn FlightBasicAuth + Send + Sync>;

    let (channel, df) = start_spice_test_app(Some(auth), None, None).await?;

    let mut client = create_flight_client(channel, Some("valid"))?;

    let test_record_batch = test_record_batch()?;

    let repeating_stream = RepeatingStream {
        batch: test_record_batch.clone(),
    };

    // simulate a sending the same record batch every 250ms
    let delayed_stream = repeating_stream.then(|batch| async move {
        sleep(Duration::from_millis(250)).await;
        batch
    });

    let flight_descriptor = FlightDescriptor::new_path(vec!["my_table".to_string()]);
    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_flight_descriptor(Some(flight_descriptor))
        .build(delayed_stream);

    // simulate unexpected stream termination after 3 seconds
    let result = timeout(Duration::from_secs(3), async {
        let result: Result<Vec<PutResult>, FlightError> = client
            .do_put(flight_data_stream)
            .await
            .expect("to get result stream")
            .try_collect()
            .await;
        result
    })
    .await;

    assert!(
        result.is_err(),
        "Expected an error but got a successful result"
    );

    // Verify that no data was written to the table
    let query = df
        .query_builder("SELECT * from my_table")
        .build()
        .run()
        .await?;

    let results: Vec<RecordBatch> = query.data.try_collect::<Vec<RecordBatch>>().await?;
    let results_str = arrow::util::pretty::pretty_format_batches(&results).expect("pretty batches");
    insta::assert_snapshot!("stream_error_table_content", results_str);

    Ok(())
}

/// A `DoPut` without credentials that reached Spice through a proxy is refused. The test app
/// listens only on loopback and has no `runtime.auth`, so a direct request without credentials
/// is the local operator and may write; these carry a forwarding header (`X-Forwarded-For`,
/// `Forwarded`, `X-Real-IP` or `Via`) as gRPC metadata, which a loopback listener serves
/// read-only.
#[tokio::test]
async fn test_flight_do_put_no_auth() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    for (name, value) in [
        ("x-forwarded-for", "203.0.113.7"),
        ("forwarded", "for=203.0.113.7"),
        ("x-real-ip", "203.0.113.7"),
        ("via", "1.1 proxy.example"),
    ] {
        test_request_context()
            .scope_retry(3, || async {
                let (channel, _df) = start_spice_test_app(None, None, None).await?;

                let mut client = create_flight_client(channel, None)?;
                client.add_header(name, value)?;

                let response =
                    write_record_batches(&mut client, vec![test_record_batch()?].into_iter()).await;

                match response {
                    Err(FlightError::Tonic(status)) => {
                        assert_eq!(
                            status.code(),
                            tonic::Code::PermissionDenied,
                            "{name}: {status}"
                        );
                        assert_eq!(
                            status.message(),
                            runtime_auth::anonymous::write_route_refusal(),
                            "{name}"
                        );
                    }
                    other => {
                        panic!("expected the DoPut with `{name}` to be refused, got {other:?}")
                    }
                }

                Ok::<(), anyhow::Error>(())
            })
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_flight_do_put_ro_key() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;

            let (channel, _df) = start_spice_test_app(Some(auth), None, None).await?;

            let mut client = create_flight_client(channel, Some("valid"))?;

            let response =
                write_record_batches(&mut client, vec![test_record_batch()?].into_iter()).await;

            assert!(
                response.is_err(),
                "Expected an error but got a successful result"
            );

            Ok(())
        })
        .await
}

#[tokio::test]
async fn test_flight_do_put_rate_limit() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid:rw")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;

            let write_quota = Quota::with_period(Duration::from_secs(10))
                .expect("to create quota")
                .allow_burst(NonZeroU32::new(5).expect("should convert 5 to NonZeroU32"));

            let (channel, df) = start_spice_test_app(
                Some(auth),
                Some(RateLimits::new().with_flight_write_limit(write_quota)),
                None,
            )
            .await?;

            let mut client = create_flight_client(channel, Some("valid"))?;

            let test_record_batch = test_record_batch()?;

            // simulate 5 requests to reach rate limit
            for _ in 1..=5 {
                let _ =
                    write_record_batches(&mut client, vec![test_record_batch.clone()].into_iter())
                        .await?;
            }

            // rate limit error is expected next
            assert!(
                write_record_batches(&mut client, vec![test_record_batch.clone()].into_iter())
                    .await
                    .is_err(),
                "Expected an error but got a successful result"
            );

            // wait for the rate limit reset and perform another request attempt
            sleep(Duration::from_secs(10)).await;

            let _ = write_record_batches(&mut client, vec![test_record_batch.clone()].into_iter())
                .await?;

            let query = df
                .query_builder("SELECT * from my_table")
                .build()
                .run()
                .await?;

            let results: Vec<RecordBatch> = query.data.try_collect::<Vec<RecordBatch>>().await?;
            let results_str =
                arrow::util::pretty::pretty_format_batches(&results).expect("pretty batches");
            insta::assert_snapshot!("rate_limit_table_content", results_str);

            Ok(())
        })
        .await
}

/// A Flight SQL statement update is a write, so it draws on the same quota as ingestion.
#[tokio::test]
async fn test_flight_statement_update_rate_limit() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid:rw")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;

            let write_quota = Quota::with_period(Duration::from_mins(10))
                .expect("to create quota")
                .allow_burst(NonZeroU32::new(1).expect("1 is non-zero"));

            let (channel, _df) = start_spice_test_app(
                Some(auth),
                Some(RateLimits::new().with_flight_write_limit(write_quota)),
                None,
            )
            .await?;

            let mut client = FlightSqlServiceClient::new(channel);
            client.handshake("", "valid").await?;

            client.execute_update("SELECT 1".to_string(), None).await?;
            let limited = client
                .execute_update("SELECT 1".to_string(), None)
                .await
                .expect_err("the second statement update exceeds the write quota");
            assert!(
                limited.to_string().contains("Too many requests"),
                "expected the write rate-limit error, got: {limited}"
            );

            Ok(())
        })
        .await
}

#[tokio::test]
async fn test_metrics_endpoint_rate_limit_e2e() -> Result<(), anyhow::Error> {
    // End-to-end coverage that the wiring in `Runtime::start_servers` actually
    // applies `RateLimits::metrics_endpoint_limit` to the live HTTP listener.
    // Mirrors the structure of `test_flight_do_put_rate_limit` for the metrics
    // endpoint instead of Flight DoPut.
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let metrics_quota = Quota::with_period(Duration::from_mins(1))
                .expect("to create quota")
                .allow_burst(NonZeroU32::new(1).expect("should convert 1 to NonZeroU32"));

            let (_channel, _df, ports) = start_spice_test_app_with_metrics_port(
                None,
                Some(RateLimits::new().with_metrics_endpoint_limit(metrics_quota)),
                None,
                None,
            )
            .await?;

            let metrics_url = format!("http://127.0.0.1:{}/metrics", ports.metrics);
            let health_url = format!("http://127.0.0.1:{}/health", ports.metrics);
            let http_client = reqwest::Client::new();

            // First /metrics request consumes the only token in the bucket.
            let first = http_client.get(&metrics_url).send().await?;
            assert_eq!(first.status().as_u16(), 200, "first /metrics should be 200");

            // Second /metrics request must hit the limiter and include Retry-After.
            let second = http_client.get(&metrics_url).send().await?;
            assert_eq!(
                second.status().as_u16(),
                429,
                "second /metrics should be 429 (quota exhausted)"
            );
            assert!(
                second.headers().contains_key(reqwest::header::RETRY_AFTER),
                "429 response should include Retry-After header"
            );

            // /health must still bypass the limiter — readiness probes cannot be throttled.
            let health = http_client.get(&health_url).send().await?;
            assert_eq!(
                health.status().as_u16(),
                200,
                "/health must bypass the metrics rate limiter"
            );

            Ok(())
        })
        .await
}

#[tokio::test]
async fn test_flight_do_put_large_batch_slicing() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid:rw")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;

            let (channel, df) = start_spice_test_app(Some(auth), None, None).await?;

            let mut client = create_flight_client(channel, Some("valid"))?;

            // Simulate a normal batch, followed by a batch that exceeds the per-batch
            // row limit (35,000 rows), and then another normal batch. The large batch
            // should be automatically sliced rather than rejected.
            write_record_batches(
                &mut client,
                vec![
                    test_record_batch()?,
                    large_test_record_batch()?,
                    test_record_batch()?,
                ]
                .into_iter(),
            )
            .await?;

            let query = df
                .query_builder("SELECT count(*) AS row_count from my_table")
                .build()
                .run()
                .await?;

            let results: Vec<RecordBatch> = query.data.try_collect::<Vec<RecordBatch>>().await?;
            let results_str =
                arrow::util::pretty::pretty_format_batches(&results).expect("pretty batches");
            // 3 rows (test_record_batch) + 35,000 rows (large_test_record_batch) + 3 rows (test_record_batch) = 35,006
            insta::assert_snapshot!("large_batch_slicing_row_count", results_str);

            Ok(())
        })
        .await
}

#[tokio::test]
async fn test_do_put_read_timeout() -> Result<(), Box<dyn std::error::Error>> {
    let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid:rw")]))
        as Arc<dyn FlightBasicAuth + Send + Sync>;

    let (channel, df) = start_spice_test_app(Some(auth), None, None).await?;

    let mut client = create_flight_client(channel, Some("valid"))?;

    let record_batch_1 = test_record_batch()?;
    let record_batch_2 = record_batch_1.clone();
    let record_batch_3 = record_batch_1.clone();

    let first_batch =
        stream::once(async { Ok(record_batch_1) as Result<RecordBatch, FlightError> });
    // batch with 130s delay
    let second_batch = stream::once(async {
        sleep(Duration::from_secs(130)).await;
        Ok(record_batch_2) as Result<RecordBatch, FlightError>
    });
    let third_batch =
        stream::once(async { Ok(record_batch_3) as Result<RecordBatch, FlightError> });

    let flight_descriptor = FlightDescriptor::new_path(vec!["my_table".to_string()]);
    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_flight_descriptor(Some(flight_descriptor))
        .build(first_batch.chain(second_batch).chain(third_batch));

    let result: Result<Vec<PutResult>, FlightError> = client
        .do_put(flight_data_stream)
        .await
        .expect("to get result stream")
        .try_collect()
        .await;

    assert!(
        result.is_err(),
        "Expected an error but got a successful result"
    );

    // Verify that no data was written to the table
    let query = df
        .query_builder("SELECT * from my_table")
        .build()
        .run()
        .await?;

    let results: Vec<RecordBatch> = query.data.try_collect::<Vec<RecordBatch>>().await?;
    let results_str = arrow::util::pretty::pretty_format_batches(&results).expect("pretty batches");
    insta::assert_snapshot!("read_timeout_table_content", results_str);

    Ok(())
}

/// A `sink` dataset that takes writes, stored by Cayenne in files under `dir`. It has no
/// schema until its first write.
fn read_write_sink_dataset(name: &str, dir: &Path) -> Dataset {
    let mut dataset = Dataset::new(format!("sink:{name}"), name.to_string());
    dataset.access = AccessMode::ReadWrite;
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(Mode::File),
        params: Some(Params::from_string_map(HashMap::from([
            (
                "cayenne_file_path".to_string(),
                dir.join("data").to_string_lossy().to_string(),
            ),
            (
                "cayenne_metadata_dir".to_string(),
                dir.join("metadata").to_string_lossy().to_string(),
            ),
        ]))),
        ..Acceleration::default()
    });
    dataset
}

async fn run_sql(df: &Arc<DataFusion>, sql: &str) -> Result<Vec<RecordBatch>, anyhow::Error> {
    let result = df.query_builder(sql).build().run().await?;
    Ok(result.data.try_collect::<Vec<RecordBatch>>().await?)
}

/// A `sink` dataset is registered by its first write, with that write's schema. A Flight
/// `DoPut` must be able to be that first write, after which the dataset takes further
/// `DoPut`s and SQL writes like any other writable dataset.
#[tokio::test]
async fn test_flight_do_put_first_write_registers_sink_dataset() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let dir = tempfile::tempdir()?;
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid:rw")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;
            let (channel, df) = start_spice_test_app(
                Some(auth),
                None,
                Some(read_write_sink_dataset("sink_table", dir.path())),
            )
            .await?;
            let mut client = create_flight_client(channel, Some("valid"))?;

            write_record_batches_to(&mut client, "sink_table", [test_record_batch()?]).await?;
            assert_batches_eq!(
                [
                    "+---+---+",
                    "| a | b |",
                    "+---+---+",
                    "| 1 | a |",
                    "| 2 | b |",
                    "| 3 | c |",
                    "+---+---+",
                ],
                &run_sql(&df, "SELECT a, b FROM sink_table ORDER BY a").await?
            );

            write_record_batches_to(&mut client, "sink_table", [test_record_batch()?]).await?;
            run_sql(
                &df,
                "INSERT INTO sink_table SELECT CAST(4 AS INT) AS a, 'd' AS b",
            )
            .await?;
            assert_batches_eq!(
                [
                    "+---+---+",
                    "| a | b |",
                    "+---+---+",
                    "| 1 | a |",
                    "| 1 | a |",
                    "| 2 | b |",
                    "| 2 | b |",
                    "| 3 | c |",
                    "| 3 | c |",
                    "| 4 | d |",
                    "+---+---+",
                ],
                &run_sql(&df, "SELECT a, b FROM sink_table ORDER BY a, b").await?
            );

            // The first write fixed the schema, so a write of another shape is refused by
            // the schema check rather than failing to find the dataset.
            let other_shape = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("c", DataType::Int64, false)])),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )?;
            let refused = write_record_batches_to(&mut client, "sink_table", [other_shape])
                .await
                .expect_err("a write that does not match the registered schema is refused");
            assert!(
                refused.to_string().contains("Schema validation error"),
                "expected a schema validation error, got: {refused}"
            );

            Ok(())
        })
        .await
}

/// Concurrent first `DoPut`s to one `sink` dataset register it once, and every row of
/// both writes is stored.
#[tokio::test]
async fn test_flight_do_put_concurrent_first_writes_to_sink_dataset() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let dir = tempfile::tempdir()?;
            let auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid:rw")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;
            let (channel, df) = start_spice_test_app(
                Some(auth),
                None,
                Some(read_write_sink_dataset("sink_table", dir.path())),
            )
            .await?;
            let mut first = create_flight_client(channel.clone(), Some("valid"))?;
            let mut second = create_flight_client(channel, Some("valid"))?;

            let batch = test_record_batch()?;
            let (first_write, second_write) = tokio::join!(
                write_record_batches_to(&mut first, "sink_table", [batch.clone()]),
                write_record_batches_to(&mut second, "sink_table", [batch]),
            );
            first_write?;
            second_write?;

            assert_batches_eq!(
                [
                    "+-----------+",
                    "| row_count |",
                    "+-----------+",
                    "| 6         |",
                    "+-----------+",
                ],
                &run_sql(&df, "SELECT count(*) AS row_count FROM sink_table").await?
            );

            Ok(())
        })
        .await
}
