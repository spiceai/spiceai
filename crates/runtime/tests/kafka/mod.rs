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
use std::time::Duration;

use app::AppBuilder;
use arrow::array::{Int64Array, UInt64Array};
use data_components::kafka::{KafkaConfig, KafkaConsumer, SslIdentification};
use futures::TryStreamExt;
use rdkafka::Offset;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::topic_partition_list::TopicPartitionList;
use runtime::Runtime;
use serde_json::{Value, json};

pub mod bootstrap;
mod full_text;

use bootstrap::{
    create_kafka_topic_with_partitions, make_kafka_dataset, send_message_to_kafka_partition,
    send_messages_to_kafka, send_tombstone_to_kafka, start_kafka_docker_container,
};

use crate::configure_test_datafusion;
use crate::utils::runtime_ready_check;
use crate::{
    init_tracing,
    utils::{register_test_connectors, test_request_context},
};

const KAFKA_MESSAGE_PROCESSING_TIMEOUT: Duration = Duration::from_secs(30);

#[tokio::test]
async fn kafka_sasl_connect_test() -> anyhow::Result<()> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (running_container, producer) = start_kafka_docker_container(&[
                "orders",
                "schema_infer_test",
                "flattent_json_test",
            ])
            .await?;
            let port = running_container.host_port(19092)?;

            tracing::debug!("Container started");

            // Load test data for orders representing the simple case where all fields are present in the first topic message
            let orders_simple: Vec<serde_json::Value> =
                serde_json::from_str(include_str!("./test_data/orders_simple.json"))?;
            send_messages_to_kafka(&producer, "orders", &orders_simple).await?;

            // Load test data for orders representing a more complex schema inference case where
            // the first messages do not have all fields present and some contain nulls
            let orders_schema_infer: Vec<serde_json::Value> =
                serde_json::from_str(include_str!("./test_data/orders_schema_infer.json"))?;
            send_messages_to_kafka(&producer, "schema_infer_test", &orders_schema_infer).await?;

            // Load test data that contains complex json to test 'flatten_json' param
            let orders_nested: Vec<serde_json::Value> =
                serde_json::from_str(include_str!("./test_data/orders_nested.json"))?;
            send_messages_to_kafka(&producer, "flattent_json_test", &orders_nested).await?;

            let ds = make_kafka_dataset("orders", "kafka_orders", port, None);
            let options = [("schema_infer_max_records".to_string(), "3".to_string())].into();
            let ds_schema_infer = make_kafka_dataset(
                "schema_infer_test",
                "kafka_schema_infer_test",
                port,
                Some(options),
            );

            let options = [("flatten_json".to_string(), "true".to_string())].into();
            let ds_flatten_json = make_kafka_dataset(
                "flattent_json_test",
                "kafka_flattent_json_test",
                port,
                Some(options),
            );

            let app = AppBuilder::new("kafka_sasl_connect_test")
                .with_dataset(ds)
                .with_dataset(ds_schema_infer)
                .with_dataset(ds_flatten_json)
                .build();

            configure_test_datafusion();
            register_test_connectors().await;
            let rt = Runtime::builder().with_app(app).build().await;

            let cloned_rt = Arc::new(rt.clone());

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::Error::msg("Timed out waiting for datasets to load"));
                }
                () = cloned_rt.load_components() => {}
            }

            runtime_ready_check(&rt).await;

            for (table, expected_rows) in [
                ("kafka_orders", orders_simple.len()),
                ("kafka_schema_infer_test", orders_schema_infer.len()),
                ("kafka_flattent_json_test", orders_nested.len()),
            ] {
                wait_for_query_rows(&rt, &format!("select * from {table}"), expected_rows).await?;
            }

            for table in [
                "kafka_orders",
                "kafka_schema_infer_test",
                "kafka_flattent_json_test",
            ] {
                let schema_snapshot = format!("{table}_schema");
                let data_snapshot = format!("{table}_data");

                run_and_snapshot_query(&rt, &format!("describe {table}"), &schema_snapshot).await?;
                run_and_snapshot_query(
                    &rt,
                    &format!("select * from {table} order by order_id"),
                    &data_snapshot,
                )
                .await?;
            }

            rt.shutdown().await;
            drop(rt);

            running_container.cleanup().await;

            Ok(())
        })
        .await
}

/// Verifies that `fetch_latest_message` correctly returns the latest non-tombstone
/// message when the tail of the partition contains tombstones.
#[tokio::test]
async fn kafka_fetch_latest_message_with_tombstone_test() -> anyhow::Result<()> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (running_container, producer) =
                start_kafka_docker_container(&["fetch_latest_tombstone_test"]).await?;
            let port = running_container.host_port(19092)?;
            // Send two normal messages followed by a tombstone on the tail.
            let messages: Vec<serde_json::Value> = vec![
                json!({"id": 1, "schema": "v1"}),
                json!({"id": 2, "schema": "v2"}),
            ];
            send_messages_to_kafka(&producer, "fetch_latest_tombstone_test", &messages).await?;
            send_tombstone_to_kafka(&producer, "fetch_latest_tombstone_test", 0, "key3").await?;

            let kafka_config = KafkaConfig {
                brokers: format!("localhost:{port}"),
                security_protocol: "SASL_PLAINTEXT".to_string(),
                sasl_mechanism: bootstrap::KAFKA_SASL_MECHANISM.to_string(),
                sasl_username: Some(bootstrap::KAFKA_SASL_USERNAME.to_string()),
                sasl_password: Some(bootstrap::KAFKA_SASL_PASSWORD.to_string()),
                ssl_ca_location: None,
                ssl_certificate_location: None,
                ssl_key_location: None,
                ssl_key_password: None,
                enable_ssl_certificate_verification: true,
                ssl_endpoint_identification_algorithm: SslIdentification::None,
                consumer_group_id: None,
                metrics_store: None,
            };

            let result = KafkaConsumer::fetch_latest_message::<String, serde_json::Value>(
                "fetch_latest_tombstone_test",
                "fetch_latest_tombstone_test",
                &kafka_config,
                Duration::from_secs(10),
            )
            .await?;

            // Clean up container after test
            running_container.remove().await.map_err(|e| {
                tracing::error!("running_container.remove: {e}");
                anyhow::Error::msg(e.to_string())
            })?;

            assert!(
                result.is_some(),
                "fetch_latest_message should return a message"
            );
            let (key, value) = result.expect("fetch_latest_message should return the latest value");
            assert!(key.is_none(), "normal messages have no key");
            assert_eq!(
                value,
                json!({"id": 2, "schema": "v2"}),
                "latest non-tombstone should be the second message"
            );

            Ok(())
        })
        .await
}

/// Verifies backward scan skips a longer tombstone run at the partition tail.
#[tokio::test]
async fn kafka_fetch_latest_message_many_tombstones_test() -> anyhow::Result<()> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (running_container, producer) =
                start_kafka_docker_container(&["fetch_latest_many_tombstones_test"]).await?;
            let port = running_container.host_port(19092)?;

            let messages: Vec<serde_json::Value> = vec![
                json!({"id": 1, "schema": "v1"}),
                json!({"id": 2, "schema": "v2"}),
            ];
            send_messages_to_kafka(&producer, "fetch_latest_many_tombstones_test", &messages)
                .await?;

            for i in 0..5 {
                send_tombstone_to_kafka(
                    &producer,
                    "fetch_latest_many_tombstones_test",
                    0,
                    &format!("tombstone-{i}"),
                )
                .await?;
            }

            let kafka_config = KafkaConfig {
                brokers: format!("localhost:{port}"),
                security_protocol: "SASL_PLAINTEXT".to_string(),
                sasl_mechanism: bootstrap::KAFKA_SASL_MECHANISM.to_string(),
                sasl_username: Some(bootstrap::KAFKA_SASL_USERNAME.to_string()),
                sasl_password: Some(bootstrap::KAFKA_SASL_PASSWORD.to_string()),
                ssl_ca_location: None,
                ssl_certificate_location: None,
                ssl_key_location: None,
                ssl_key_password: None,
                enable_ssl_certificate_verification: true,
                ssl_endpoint_identification_algorithm: SslIdentification::None,
                consumer_group_id: None,
                metrics_store: None,
            };

            let result = KafkaConsumer::fetch_latest_message::<String, serde_json::Value>(
                "fetch_latest_many_tombstones_test",
                "fetch_latest_many_tombstones_test",
                &kafka_config,
                Duration::from_secs(10),
            )
            .await?;

            running_container.remove().await.map_err(|e| {
                tracing::error!("running_container.remove: {e}");
                anyhow::Error::msg(e.to_string())
            })?;

            let (key, value) = result.expect(
                "fetch_latest_message should skip multiple trailing tombstones and return a value",
            );
            assert!(key.is_none());
            assert_eq!(value, json!({"id": 2, "schema": "v2"}));

            Ok(())
        })
        .await
}

/// Verifies that `fetch_latest_message` inspects every partition and returns
/// the latest non-tombstone message by timestamp across all partitions.
#[tokio::test]
async fn kafka_fetch_latest_message_multi_partition_test() -> anyhow::Result<()> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (running_container, producer) =
                start_kafka_docker_container(&[]).await?;
            let port = running_container.host_port(19092)?;

            // Create a 2-partition topic explicitly.
            create_kafka_topic_with_partitions(
                &running_container,
                port,
                "fetch_latest_multi_partition_test",
                2,
            )
            .await?;

            // Send message to partition 0 with timestamp 1000.
            send_message_to_kafka_partition(
                &producer,
                "fetch_latest_multi_partition_test",
                0,
                1000,
                &json!({"id": 1, "schema": "v1"}),
            )
            .await?;

            // Send message to partition 1 with timestamp 2000.
            send_message_to_kafka_partition(
                &producer,
                "fetch_latest_multi_partition_test",
                1,
                2000,
                &json!({"id": 2, "schema": "v2"}),
            )
            .await?;

            // Send tombstone to partition 1 (timestamp uses the default broker/producer time).
            send_tombstone_to_kafka(
                &producer,
                "fetch_latest_multi_partition_test",
                1,
                "tombstone-key",
            )
            .await?;

            let kafka_config = KafkaConfig {
                brokers: format!("localhost:{port}"),
                security_protocol: "SASL_PLAINTEXT".to_string(),
                sasl_mechanism: bootstrap::KAFKA_SASL_MECHANISM.to_string(),
                sasl_username: Some(bootstrap::KAFKA_SASL_USERNAME.to_string()),
                sasl_password: Some(bootstrap::KAFKA_SASL_PASSWORD.to_string()),
                ssl_ca_location: None,
                ssl_certificate_location: None,
                ssl_key_location: None,
                ssl_key_password: None,
                enable_ssl_certificate_verification: true,
                ssl_endpoint_identification_algorithm: SslIdentification::None,
                consumer_group_id: None,
                metrics_store: None,
            };

            let result = KafkaConsumer::fetch_latest_message::<String, serde_json::Value>(
                "fetch_latest_multi_partition_test",
                "fetch_latest_multi_partition_test",
                &kafka_config,
                Duration::from_secs(10),
            )
            .await?;

            // Clean up container after test
            running_container.remove().await.map_err(|e| {
                tracing::error!("running_container.remove: {e}");
                anyhow::Error::msg(e.to_string())
            })?;

            assert!(
                result.is_some(),
                "fetch_latest_message should return a message across partitions"
            );
            let (key, value) = result.expect(
                "fetch_latest_message should return the newest non-tombstone across partitions",
            );
            assert!(key.is_none(), "normal messages have no key");
            assert_eq!(
                value,
                json!({"id": 2, "schema": "v2"}),
                "latest non-tombstone across all partitions should be the message with timestamp 2000"
            );

            Ok(())
        })
        .await
}

fn integration_kafka_config(port: u16) -> KafkaConfig {
    KafkaConfig {
        brokers: format!("localhost:{port}"),
        security_protocol: "SASL_PLAINTEXT".to_string(),
        sasl_mechanism: bootstrap::KAFKA_SASL_MECHANISM.to_string(),
        sasl_username: Some(bootstrap::KAFKA_SASL_USERNAME.to_string()),
        sasl_password: Some(bootstrap::KAFKA_SASL_PASSWORD.to_string()),
        ssl_ca_location: None,
        ssl_certificate_location: None,
        ssl_key_location: None,
        ssl_key_password: None,
        enable_ssl_certificate_verification: true,
        ssl_endpoint_identification_algorithm: SslIdentification::None,
        consumer_group_id: None,
        metrics_store: None,
    }
}

fn commit_group_past_start(
    port: u16,
    group_id: &str,
    topic: &str,
    next_offset: i64,
) -> anyhow::Result<()> {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", format!("localhost:{port}"))
        .set("group.id", group_id)
        .set("security.protocol", "SASL_PLAINTEXT")
        .set("sasl.mechanism", bootstrap::KAFKA_SASL_MECHANISM)
        .set("sasl.username", bootstrap::KAFKA_SASL_USERNAME)
        .set("sasl.password", bootstrap::KAFKA_SASL_PASSWORD)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest");
    let consumer: BaseConsumer = config.create()?;
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(topic, 0, Offset::Offset(next_offset))?;
    consumer.assign(&assignment)?;
    consumer.commit(&assignment, CommitMode::Sync)?;
    Ok(())
}

async fn collect_json_ids(consumer: &KafkaConsumer, n: usize) -> anyhow::Result<Vec<i64>> {
    let mut ids = Vec::with_capacity(n);
    for i in 0..n {
        let msg = tokio::time::timeout(
            Duration::from_secs(15),
            consumer.next_json::<Value, Value>(),
        )
        .await
        .map_err(|_| anyhow::anyhow!("timed out waiting for Kafka message {i}"))?
        .map_err(|e| anyhow::anyhow!("failed to read Kafka message {i}: {e}"))?
        .ok_or_else(|| anyhow::anyhow!("Kafka returned no message at {i}"))?;
        let id = msg
            .value()
            .get("id")
            .and_then(Value::as_i64)
            .ok_or_else(|| anyhow::anyhow!("Kafka message {i} had no numeric id"))?;
        ids.push(id);
    }
    Ok(ids)
}

/// A recorded checkpoint with no offsets must start at the beginning of the topic
/// even when the recorded consumer group has already committed past those messages.
#[tokio::test]
async fn kafka_empty_checkpoint_starts_from_the_beginning() -> anyhow::Result<()> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let topic = "empty_checkpoint_begin";
            let group = "recorded-empty-checkpoint";
            let (running_container, producer) = start_kafka_docker_container(&[topic]).await?;
            let port = running_container.host_port(19092)?;

            let messages: Vec<serde_json::Value> =
                vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})];
            send_messages_to_kafka(&producer, topic, &messages).await?;

            tokio::task::spawn_blocking(move || commit_group_past_start(port, group, topic, 3))
                .await??;

            let kafka_config = integration_kafka_config(port);
            let consumer =
                KafkaConsumer::create_with_existing_group_id(topic, group, &kafka_config, &[])?;
            consumer.subscribe(topic)?;

            let ids = collect_json_ids(&consumer, 3).await?;
            running_container.remove().await.map_err(|e| {
                tracing::error!("running_container.remove: {e}");
                anyhow::Error::msg(e.to_string())
            })?;

            anyhow::ensure!(
                ids == vec![1, 2, 3],
                "empty checkpoint must re-read from the beginning, got {ids:?}"
            );
            Ok(())
        })
        .await
}

pub(super) async fn wait_for_query_rows(
    rt: &Runtime,
    query: &str,
    expected_rows: usize,
) -> Result<(), anyhow::Error> {
    let start_time = std::time::Instant::now();
    let mut last_error = None;

    while start_time.elapsed() <= KAFKA_MESSAGE_PROCESSING_TIMEOUT {
        match query_row_count(rt, query).await {
            Ok(actual_rows) if actual_rows >= expected_rows => return Ok(()),
            Ok(actual_rows) => {
                last_error = Some(format!(
                    "query returned {actual_rows} rows; expected at least {expected_rows}"
                ));
            }
            Err(error) => last_error = Some(error.to_string()),
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    Err(anyhow::anyhow!(
        "Timed out waiting for Kafka query to return at least {expected_rows} rows within {}s. Last error: {}",
        KAFKA_MESSAGE_PROCESSING_TIMEOUT.as_secs(),
        last_error.unwrap_or_else(|| "none".to_string())
    ))
}

async fn query_row_count(rt: &Runtime, query: &str) -> Result<usize, anyhow::Error> {
    let count_query =
        format!("SELECT COUNT(*) AS row_count FROM ({query}) AS kafka_readiness_query");
    let query_result = rt
        .datafusion()
        .query_builder(&count_query)
        .build()
        .run()
        .await
        .map_err(|e| anyhow::anyhow!(e))?;

    let data = query_result.data.try_collect::<Vec<_>>().await?;
    let batch = data
        .first()
        .ok_or_else(|| anyhow::anyhow!("Kafka row count query returned no batches"))?;
    let column = batch.column(0);

    if let Some(array) = column.as_any().downcast_ref::<UInt64Array>() {
        if array.is_empty() {
            return Err(anyhow::anyhow!("Kafka row count query returned no rows"));
        }

        return usize::try_from(array.value(0))
            .map_err(|_| anyhow::anyhow!("Kafka row count overflowed usize"));
    }

    if let Some(array) = column.as_any().downcast_ref::<Int64Array>() {
        if array.is_empty() {
            return Err(anyhow::anyhow!("Kafka row count query returned no rows"));
        }

        return usize::try_from(array.value(0))
            .map_err(|_| anyhow::anyhow!("Kafka row count was negative or overflowed usize"));
    }

    Err(anyhow::anyhow!(
        "Kafka row count query returned unexpected column type {:?}",
        column.data_type()
    ))
}

async fn run_and_snapshot_query(
    rt: &Runtime,
    query: &str,
    test_name: &str,
) -> Result<(), anyhow::Error> {
    let query_result = rt
        .datafusion()
        .query_builder(query)
        .build()
        .run()
        .await
        .map_err(|e| anyhow::anyhow!(e))?;

    let data = query_result.data.try_collect::<Vec<_>>().await?;

    let formatted = arrow::util::pretty::pretty_format_batches(&data)
        .map_err(|e| anyhow::Error::msg(e.to_string()))?;
    insta::assert_snapshot!(test_name, formatted);
    Ok(())
}
