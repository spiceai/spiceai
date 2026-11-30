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

use super::{ConnectorParams, DataConnector, DataConnectorFactory, ParameterSpec, Parameters};
use crate::accelerated::refresh_task::changes::{CdcSchemaEvolution, install_cdc_schema_evolution};
use crate::component::dataset::acceleration::RefreshMode;
use crate::component::dataset::{DatasetSpec, OnSchemaChange};
use crate::dataconnector::parameters::ConnectorContext;
use crate::dataconnector::schema_projection::{ProjectionPolicy, parse_schema_projection};
use crate::dataconnector::{ConnectorComponent, kafka::SidecarOffsetCommitHook};
use crate::datafusion::refresh_sql;
use crate::schema_evolution::{
    SCHEMA_EVOLUTION_APPLIED, SCHEMA_EVOLUTION_DETECTED, SCHEMA_EVOLUTION_FAILED,
    evolution_allowed, schema_evolution_labels, widening_plan_kind,
};
use arrow::datatypes::SchemaRef;
use arrow_tools::schema_evolution::{self, EvolutionContext, SchemaEvolution};
use async_stream::stream;
use async_trait::async_trait;
use data_components::cdc::{AccelerationContents, ChangesStream};
use data_components::debezium::change_event::{ChangeEvent, ChangeEventKey};
use data_components::debezium::{self, change_event};
use data_components::debezium_kafka::DebeziumKafka;
use data_components::kafka::{KafkaConfig, KafkaConsumer, KafkaMetrics, KafkaOffset};
use data_components::schema_discovery::merge_inferred_and_declared_schemas;
use data_connector_api::federated::FederatedTableProvider;
use datafusion::datasource::TableProvider;
use futures::StreamExt;
use runtime_checkpoint_api::CheckpointError;
use runtime_checkpoint_api::debezium::{DebeziumCheckpoint, DebeziumCheckpointStore};
use runtime_metrics::component::MetricsProvider;
use serde::{Deserialize, Serialize};
use snafu::prelude::*;
use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

const SCHEMA_INFERENCE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Invalid value for 'debezium_transport': {transport}. Supported values: 'kafka' For details, visit: https://spiceai.org/docs/components/data-connectors/debezium#parameters"
    ))]
    InvalidTransport { transport: String },

    #[snafu(display(
        "Invalid value for 'debezium_message_format': {format}. Supported values: 'json' For details, visit: https://spiceai.org/docs/components/data-connectors/debezium#parameters"
    ))]
    InvalidMessageFormat { format: String },

    #[snafu(display(
        "Missing required parameter: 'debezium_kafka_bootstrap_servers'. Specify a value. For details, visit: https://spiceai.org/docs/components/data-connectors/debezium#parameters"
    ))]
    MissingKafkaBootstrapServers,

    #[snafu(display("Failed to generate Debezium refresh SQL: {source}"))]
    RefreshSql { source: refresh_sql::Error },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub struct Debezium {
    kafka_config: KafkaConfig,
    batching: (usize, Duration),
    schema_evolution: bool,
}

// Hand-written because `KafkaConfig` is not `Debug`.
impl std::fmt::Debug for Debezium {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Debezium")
            .field("kafka_config", &self.kafka_config)
            .field("batching", &self.batching)
            .field("schema_evolution", &self.schema_evolution)
            .finish_non_exhaustive()
    }
}

impl Debezium {
    #[expect(clippy::needless_pass_by_value)]
    pub fn new(params: Parameters) -> Result<Self> {
        let transport = params.get("transport").expose().ok().unwrap_or("kafka");

        let message_format = params.get("message_format").expose().ok().unwrap_or("json");

        if transport != "kafka" {
            return InvalidTransportSnafu {
                transport: transport.to_string(),
            }
            .fail();
        }
        if message_format != "json" {
            return InvalidMessageFormatSnafu {
                format: message_format.to_string(),
            }
            .fail();
        }

        let kafka_config = KafkaConfig {
            brokers: params
                .get("kafka_bootstrap_servers")
                .expose()
                .ok()
                .context(MissingKafkaBootstrapServersSnafu)?
                .to_string(),
            security_protocol: params
                .get("kafka_security_protocol")
                .expose()
                .ok()
                .unwrap_or("sasl_ssl")
                .to_string(),
            sasl_mechanism: params
                .get("kafka_sasl_mechanism")
                .expose()
                .ok()
                .unwrap_or("SCRAM-SHA-512")
                .to_string(),
            sasl_username: params
                .get("kafka_sasl_username")
                .expose()
                .ok()
                .map(ToString::to_string),
            sasl_password: params
                .get("kafka_sasl_password")
                .expose()
                .ok()
                .map(ToString::to_string),
            ssl_ca_location: params
                .get("kafka_ssl_ca_location")
                .expose()
                .ok()
                .map(ToString::to_string),
            ssl_certificate_location: params
                .get("kafka_ssl_certificate_location")
                .expose()
                .ok()
                .map(ToString::to_string),
            ssl_key_location: params
                .get("kafka_ssl_key_location")
                .expose()
                .ok()
                .map(ToString::to_string),
            ssl_key_password: params
                .get("kafka_ssl_key_password")
                .expose()
                .ok()
                .map(ToString::to_string),
            enable_ssl_certificate_verification: params
                .get("kafka_enable_ssl_certificate_verification")
                .expose()
                .ok()
                .unwrap_or("true")
                .to_string()
                .parse()
                .unwrap_or(true),
            ssl_endpoint_identification_algorithm: params
                .get("kafka_ssl_endpoint_identification_algorithm")
                .expose()
                .ok()
                .unwrap_or("https")
                .try_into()
                .unwrap_or_else(|()| {
                    tracing::warn!("Invalid value for 'kafka_ssl_endpoint_identification_algorithm'. Supported values: 'none', 'https'. Defaulting to 'https'.");
                    data_components::kafka::SslIdentification::Https
                }),
            consumer_group_id: params
                .get("kafka_consumer_group_id")
                .expose()
                .ok()
                .map(ToString::to_string),
            // Metrics instance that will be used by the Kafka consumer to update statistics
            metrics_store: Some(Arc::new(KafkaMetrics::new())),
        };

        let batch_max_size = params
            .get("batch_max_size")
            .expose()
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(10000);

        let batch_max_duration = params
            .get("batch_max_duration")
            .expose()
            .ok()
            .and_then(|v| fundu::parse_duration(v).ok())
            .unwrap_or(Duration::from_secs(1));

        let schema_evolution = params
            .get("schema_evolution")
            .expose()
            .ok()
            .unwrap_or("false")
            .to_string()
            .parse()
            .unwrap_or(false);

        Ok(Self {
            kafka_config,
            batching: (batch_max_size, batch_max_duration),
            schema_evolution,
        })
    }
}

#[derive(Default, Debug, Copy, Clone)]
pub struct DebeziumFactory {}

impl DebeziumFactory {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

const PARAMETERS: &[ParameterSpec] = &[
    ParameterSpec::component("transport")
        .required()
        .default("kafka")
        .description("The message broker transport to use. The default is kafka."),
    ParameterSpec::component("message_format")
        .required()
        .default("json")
        .description("The message format to use. The default is json."),
    ParameterSpec::runtime("kafka_bootstrap_servers")
        .required()
        .description(
            "A list of host/port pairs for establishing the initial Kafka cluster connection.",
        ),
     ParameterSpec::runtime("kafka_security_protocol")
        .default("sasl_ssl")
        .description("Security protocol for Kafka connections. Default: 'sasl_ssl'. Options: 'plaintext', 'ssl', 'sasl_plaintext', 'sasl_ssl'."),
    ParameterSpec::runtime("kafka_sasl_mechanism")
        .default("SCRAM-SHA-512")
        .description("SASL authentication mechanism. Default: 'SCRAM-SHA-512'. Options: 'PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'."),
    ParameterSpec::runtime("kafka_sasl_username")
        .secret()
        .description("SASL username."),
    ParameterSpec::runtime("kafka_sasl_password")
        .secret()
        .description("SASL password."),
    ParameterSpec::runtime("kafka_ssl_ca_location")
        .secret()
        .description("Path to the SSL/TLS CA certificate file for server verification."),
    ParameterSpec::runtime("kafka_ssl_certificate_location")
        .secret()
        .description("Path to the client SSL/TLS certificate file for mTLS authentication."),
    ParameterSpec::runtime("kafka_ssl_key_location")
        .secret()
        .description("Path to the client SSL/TLS private key file for mTLS authentication."),
    ParameterSpec::runtime("kafka_ssl_key_password")
        .secret()
        .description("Password for the client SSL/TLS private key, if encrypted."),
    ParameterSpec::runtime("kafka_enable_ssl_certificate_verification")
        .default("true")
        .description("Enable SSL/TLS certificate verification. Default: 'true'."),
    ParameterSpec::runtime("kafka_ssl_endpoint_identification_algorithm")
        .default("https")
        .description("SSL/TLS endpoint identification algorithm. Default: 'https'. Options: 'none', 'https'."),
    ParameterSpec::runtime("kafka_consumer_group_id")
        .description("Kafka consumer group id to use for this dataset. If not set, a unique id will be generated."),
    ParameterSpec::runtime("batch_max_size")
        .description("Maximum number of change events to batch together before processing")
        .default("10000"),
    ParameterSpec::runtime("batch_max_duration")
        .description("Maximum time to wait for a batch to fill before processing")
        .default("1s"),
    ParameterSpec::runtime("schema_evolution")
        .default("false")
        .description("Enable automatic schema evolution detection on reload. When true, the connector peeks at the latest Kafka message to detect schema changes. Default: false."),
];

impl DataConnectorFactory for DebeziumFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        _context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = super::NewDataConnectorResult> + Send + 'a>> {
        Box::pin(async move {
            let debezium = Debezium::new(params.parameters)?;
            Ok(Arc::new(debezium) as Arc<dyn DataConnector>)
        })
    }

    fn prefix(&self) -> &'static str {
        "debezium"
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        PARAMETERS
    }

    fn source_identity(
        &self,
        params: &runtime_parameters::Parameters,
    ) -> Result<Option<Vec<(String, String)>>, String> {
        Ok(Some(data_connector_api::source_identity_of(
            params,
            &["transport", "message_format", "kafka_bootstrap_servers"],
        )))
    }
}

data_connector_api::register_data_connector!("debezium", DebeziumFactory);

#[async_trait]
impl DataConnector for Debezium {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn resolve_refresh_mode(&self, refresh_mode: Option<RefreshMode>) -> RefreshMode {
        refresh_mode.unwrap_or(RefreshMode::Changes)
    }

    async fn read_provider(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> super::DataConnectorResult<Arc<dyn TableProvider>> {
        let Some(acceleration) = dataset
            .acceleration
            .as_ref()
            .filter(|acceleration| acceleration.enabled)
        else {
            return super::InvalidConfigurationNoSourceSnafu {
                dataconnector: "debezium",
                message: "The Debezium data connector requires an accelerated dataset. For details, visit: https://spiceai.org/docs/components/data-connectors/debezium",
                connector_component: ConnectorComponent::from(dataset),
            }
            .fail();
        };

        ensure!(
            self.resolve_refresh_mode(acceleration.refresh_mode) == RefreshMode::Changes,
            super::InvalidConfigurationNoSourceSnafu {
                dataconnector: "debezium",
                message: "The Debezium connector is only compatible with refresh mode 'changes'. For details, visit: https://spiceai.org/docs/components/data-connectors/debezium",
                connector_component: ConnectorComponent::from(dataset),
            }
        );

        let dataset_name = dataset.name.to_string();

        let debezium_kafka_sys = if dataset.is_file_accelerated() {
            Some(
                context
                    .debezium_checkpoint_store(dataset)
                    .await
                    .boxed()
                    .context(super::UnableToGetReadProviderSnafu {
                        dataconnector: "debezium",
                        connector_component: ConnectorComponent::from(dataset),
                    })?,
            )
        } else {
            tracing::warn!(
                dataset = %dataset_name,
                "Debezium dataset is not file-accelerated. Connector state is ephemeral and the stream will restart on every runtime restart"
            );
            None
        };

        let topic = dataset.path();

        let declared_schema = dataset.schema.clone();

        // `on_schema_change` != block implies the reload-time Kafka peek — the
        // legacy `schema_evolution` param is an alias for it. With the param set
        // but no policy, adoption stays blind (no widening validation): warn.
        let on_schema_change = dataset.on_schema_change;
        let schema_evolution_enabled =
            self.schema_evolution || !matches!(on_schema_change, OnSchemaChange::Block);
        if self.schema_evolution && matches!(on_schema_change, OnSchemaChange::Block) {
            tracing::warn!(
                dataset = %dataset_name,
                "`schema_evolution: true` without `on_schema_change` adopts the latest Kafka message schema blindly (no widening validation). Set `on_schema_change: append_new_columns` or `sync_all_columns` on the dataset to validate adoption"
            );
        }

        let metadata_from_accelerator =
            if let Some(debezium_kafka_sys) = debezium_kafka_sys.as_deref() {
                get_metadata_from_accelerator(debezium_kafka_sys)
                    .await
                    .boxed()
                    .context(super::UnableToGetReadProviderSnafu {
                        dataconnector: "debezium",
                        connector_component: ConnectorComponent::from(dataset),
                    })?
            } else {
                None
            };

        let (kafka_consumer, metadata, schema) = match metadata_from_accelerator {
            Some(metadata) => {
                if let Some(config_consumer_group_id) = &self.kafka_config.consumer_group_id {
                    ensure!(
                        config_consumer_group_id == &metadata.consumer_group_id,
                        super::InvalidConfigurationNoSourceSnafu {
                            dataconnector: "debezium",
                            message: format!(
                                "Locally accelerated data belongs to a different Kafka consumer group (was '{}', now '{config_consumer_group_id}'). Remove the acceleration file or rename the dataset to proceed.",
                                metadata.consumer_group_id
                            ),
                            connector_component: ConnectorComponent::from(dataset),
                        }
                    );
                }

                ensure!(
                    topic == metadata.topic,
                    super::InvalidConfigurationNoSourceSnafu {
                        dataconnector: "debezium",
                        message: format!(
                            "The topic has changed from {} to {topic}. The existing accelerator data may be out of date.",
                            metadata.topic
                        ), // TODO: what action can a user take from this error?
                        connector_component: ConnectorComponent::from(dataset),
                    }
                );

                let (metadata, schema) = if schema_evolution_enabled {
                    // Check for schema evolution by peeking at the latest Kafka message
                    refresh_schema_if_evolved(
                        metadata,
                        dataset,
                        topic,
                        &self.kafka_config,
                        debezium_kafka_sys.as_deref(),
                        declared_schema.as_ref(),
                        on_schema_change,
                    )
                    .await?
                } else {
                    let inferred = debezium::arrow::convert_fields_to_arrow_schema(
                        metadata.schema_fields.iter().collect(),
                    )
                    .boxed()
                    .context(super::UnableToGetReadProviderSnafu {
                        dataconnector: "debezium",
                        connector_component: ConnectorComponent::from(dataset),
                    })?;
                    let schema = merge_inferred_and_declared_schemas(
                        Arc::new(inferred),
                        declared_schema.as_ref(),
                    );
                    (metadata, schema)
                };

                // Build the consumer with the sidecar offsets already stashed so
                // the first rebalance callback after `subscribe` seeks before any
                // messages are delivered. An empty sidecar starts at the beginning,
                // not at the group-committed offset.
                let kafka_consumer = KafkaConsumer::create_for_checkpoint(
                    &dataset_name,
                    &metadata.consumer_group_id,
                    &self.kafka_config,
                    &metadata.offsets,
                )
                .boxed()
                .context(super::UnableToGetReadProviderSnafu {
                    dataconnector: "debezium",
                    connector_component: ConnectorComponent::from(dataset),
                })?;

                // Only the instance that reads the change stream joins the group.
                kafka_consumer.subscribe_on_read(topic);

                (kafka_consumer, metadata, schema)
            }
            None => {
                get_metadata_from_kafka(
                    dataset,
                    topic,
                    &self.kafka_config,
                    debezium_kafka_sys.as_deref(),
                    declared_schema.as_ref(),
                    schema_evolution_enabled,
                )
                .await?
            }
        };

        // JSON-nesting / declared-schema projection. Primary-key (Kafka key)
        // columns must be declared explicitly — never folded into the catch-all
        // — so CDC UPDATE/DELETE apply keeps working.
        let projection = parse_schema_projection(
            dataset,
            &ProjectionPolicy::new("debezium").with_required_columns(metadata.primary_keys.clone()),
        )?;
        let schema = match &projection {
            Some(p) => p.project_schema(schema),
            None => schema,
        };

        ensure!(
            !metadata.primary_keys.is_empty(),
            super::InvalidConfigurationNoSourceSnafu {
                dataconnector: "debezium",
                message: keyless_messages_message(),
                connector_component: ConnectorComponent::from(dataset),
            }
        );

        // Make the dataset's policy + key columns available to the CDC apply
        // loop for stream-time schema classification. The dataset registration
        // path may re-install with a richer constraint set; last write wins.
        install_cdc_schema_evolution(
            &dataset.name,
            CdcSchemaEvolution {
                policy: on_schema_change,
                constraint_columns: metadata.primary_keys.clone(),
            },
        );

        let refresh_sql = dataset.refresh_sql();
        let refresh_schema = if let Some(refresh_sql) = &refresh_sql {
            refresh_sql::parse_refresh_sql(dataset.name.clone(), refresh_sql.as_str(), schema)
                .map(|(_, schema)| schema)
                .boxed()
                .map_err(|e| super::DataConnectorError::InvalidConfiguration {
                    dataconnector: "debezium".to_string(),
                    message: format!("The refresh SQL is invalid: {e}"),
                    connector_component: ConnectorComponent::from(dataset),
                    source: e,
                })?
        } else {
            schema
        };

        // A row unchanged since a NOT NULL column was added keeps an older
        // event without it; that event takes the column's declared default.
        let column_defaults = debezium::arrow::column_defaults(&metadata.schema_fields);
        let mut debezium_kafka = DebeziumKafka::new(
            refresh_schema,
            metadata.primary_keys,
            kafka_consumer,
            self.batching,
            projection,
        )
        .with_dataset_name(dataset.name.to_string())
        .with_runtime_status(context.runtime_status())
        .with_column_defaults(column_defaults);

        if let Some(debezium_kafka_sys) = debezium_kafka_sys {
            debezium_kafka = debezium_kafka.with_offset_commit_hook(Arc::new(
                SidecarOffsetCommitHook::new(debezium_kafka_sys),
            ));
        }

        Ok(Arc::new(debezium_kafka))
    }

    fn supports_changes_stream(&self) -> bool {
        true
    }

    async fn changes_stream(
        &self,
        _context: &dyn ConnectorContext,
        federated_table: Arc<dyn FederatedTableProvider>,
        _dataset: &DatasetSpec,
        _acceleration: AccelerationContents,
    ) -> Option<ChangesStream> {
        Some(Box::pin(stream! {
            let table_provider = federated_table.table_provider().await;
            let Some(debezium_kafka) = table_provider.downcast_ref::<DebeziumKafka>() else {
                return;
            };

            let mut changes_stream = debezium_kafka.stream_changes();

            while let Some(item) = changes_stream.next().await {
                yield item;
            }
        }))
    }

    fn metrics_provider(&self) -> Option<Arc<dyn MetricsProvider>> {
        if let Some(metrics) = self.kafka_config.metrics_store.as_ref() {
            Some(Arc::new(super::kafka::KafkaMetricsProvider::new(
                Arc::clone(metrics),
            )))
        } else {
            None
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct DebeziumKafkaMetadata {
    pub(crate) consumer_group_id: String,
    pub(crate) topic: String,
    pub(crate) primary_keys: Vec<String>,
    pub(crate) schema_fields: Vec<change_event::Field>,
    #[serde(default)]
    pub(crate) offsets: Vec<KafkaOffset>,
}

/// The stored checkpoint, as the connector speaks it.
///
/// The durable form carries the change-event field descriptors as JSON; the connector
/// wants them typed, so the two differ by exactly that conversion.
async fn get_metadata_from_accelerator(
    debezium_kafka_sys: &dyn DebeziumCheckpointStore,
) -> Result<Option<DebeziumKafkaMetadata>, CheckpointError> {
    let Some(checkpoint) = debezium_kafka_sys.get().await? else {
        return Ok(None);
    };
    let schema_fields = serde_json::from_str(&checkpoint.schema_fields_json).map_err(|source| {
        CheckpointError::Store {
            source: Box::new(source),
        }
    })?;
    Ok(Some(DebeziumKafkaMetadata {
        consumer_group_id: checkpoint.consumer_group_id,
        topic: checkpoint.topic,
        primary_keys: checkpoint.primary_keys,
        schema_fields,
        offsets: checkpoint.offsets,
    }))
}

async fn set_metadata_to_accelerator(
    debezium_kafka_sys: &dyn DebeziumCheckpointStore,
    metadata: &DebeziumKafkaMetadata,
) -> Result<(), CheckpointError> {
    let schema_fields_json = serde_json::to_string(&metadata.schema_fields).map_err(|source| {
        CheckpointError::Store {
            source: Box::new(source),
        }
    })?;
    debezium_kafka_sys
        .upsert(&DebeziumCheckpoint {
            consumer_group_id: metadata.consumer_group_id.clone(),
            topic: metadata.topic.clone(),
            primary_keys: metadata.primary_keys.clone(),
            schema_fields_json,
            offsets: metadata.offsets.clone(),
        })
        .await
}

async fn get_metadata_from_kafka(
    dataset: &DatasetSpec,
    topic: &str,
    kafka_config: &KafkaConfig,
    debezium_kafka_sys: Option<&dyn DebeziumCheckpointStore>,
    declared_schema: Option<&SchemaRef>,
    schema_evolution: bool,
) -> super::DataConnectorResult<(KafkaConsumer, DebeziumKafkaMetadata, SchemaRef)> {
    let dataset_name = dataset.name.to_string();
    let kafka_consumer = KafkaConsumer::create_for_dataset(
        &dataset_name,
        kafka_config.consumer_group_id.clone(),
        kafka_config,
    )
    .boxed()
    .context(super::UnableToGetReadProviderSnafu {
        dataconnector: "debezium",
        connector_component: ConnectorComponent::from(dataset),
    })?;

    // Only the instance that reads the change stream joins the group.
    kafka_consumer.subscribe_on_read(topic);

    // Sample the schema with a temporary consumer. The real consumer is not polled
    // here: it starts each partition at the beginning when it is assigned.
    let (key, value) = if schema_evolution {
        fetch_latest_change_event(dataset, topic, kafka_config).await?
    } else {
        // Use a short-timeout peek via a temp consumer.  If no message is available
        // and the user declared column types, use those as the schema so the dataset
        // can register without waiting for data.
        let peek_timeout = if declared_schema.is_some() {
            Duration::from_secs(5)
        } else {
            SCHEMA_INFERENCE_TIMEOUT
        };
        let fetch_result = KafkaConsumer::fetch_latest_message::<ChangeEventKey, ChangeEvent>(
            &dataset.name.to_string(),
            topic,
            kafka_config,
            peek_timeout,
        )
        .await;

        match fetch_result {
            Ok(Some(pair)) => pair,
            Ok(None) | Err(data_components::kafka::Error::MetadataTopicNotFound { .. }) => {
                if let Some(declared) = declared_schema {
                    tracing::debug!(
                        dataset = %dataset_name,
                        "No Kafka message received; using declared schema for Debezium dataset"
                    );
                    let metadata = DebeziumKafkaMetadata {
                        consumer_group_id: kafka_consumer.group_id().to_string(),
                        topic: topic.to_string(),
                        primary_keys: primary_keys_from_acceleration(dataset),
                        schema_fields: vec![],
                        offsets: Vec::new(),
                    };
                    let (kafka_consumer, metadata) = record_metadata(
                        dataset,
                        topic,
                        kafka_config,
                        debezium_kafka_sys,
                        kafka_consumer,
                        metadata,
                    )
                    .await?;
                    let schema = recorded_schema(dataset, &metadata, Some(declared))?;
                    return Ok((kafka_consumer, metadata, schema));
                }
                return Err(super::DataConnectorError::UnableToGetReadProvider {
                    dataconnector: "debezium".to_string(),
                    source: format!("No message received from Kafka topic '{topic}'. Create the topic with data or declare `columns` with types to initialize without it.").into(),
                    connector_component: ConnectorComponent::from(dataset),
                });
            }
            Err(e) => {
                if let Some(declared) = declared_schema {
                    tracing::warn!(
                        dataset = %dataset_name,
                        "Failed to peek at Kafka topic for schema ({e}); using declared schema"
                    );
                    let metadata = DebeziumKafkaMetadata {
                        consumer_group_id: kafka_consumer.group_id().to_string(),
                        topic: topic.to_string(),
                        primary_keys: primary_keys_from_acceleration(dataset),
                        schema_fields: vec![],
                        offsets: Vec::new(),
                    };
                    let (kafka_consumer, metadata) = record_metadata(
                        dataset,
                        topic,
                        kafka_config,
                        debezium_kafka_sys,
                        kafka_consumer,
                        metadata,
                    )
                    .await?;
                    let schema = recorded_schema(dataset, &metadata, Some(declared))?;
                    return Ok((kafka_consumer, metadata, schema));
                }
                return Err(e).boxed().context(super::UnableToGetReadProviderSnafu {
                    dataconnector: "debezium",
                    connector_component: ConnectorComponent::from(dataset),
                });
            }
        }
    };

    let primary_keys = key
        .as_ref()
        .map(ChangeEventKey::get_primary_key)
        .unwrap_or_default();

    let Some(schema_fields) = value.get_schema_fields() else {
        return Err(super::DataConnectorError::UnableToGetReadProvider {
            dataconnector: "debezium".to_string(),
            source: "Could not get Arrow schema from Debezium message".into(), // TODO: what action can a user take from this error?
            connector_component: ConnectorComponent::from(dataset),
        });
    };

    let metadata = DebeziumKafkaMetadata {
        consumer_group_id: kafka_consumer.group_id().to_string(),
        topic: topic.to_string(),
        primary_keys,
        schema_fields: schema_fields.into_iter().cloned().collect(),
        offsets: Vec::new(),
    };

    let (kafka_consumer, metadata) = record_metadata(
        dataset,
        topic,
        kafka_config,
        debezium_kafka_sys,
        kafka_consumer,
        metadata,
    )
    .await?;
    // Another instance may have recorded the dataset's checkpoint first: read
    // with the fields it recorded.
    let schema = recorded_schema(dataset, &metadata, declared_schema)?;

    Ok((kafka_consumer, metadata, schema))
}

/// Record `proposed` as the dataset's checkpoint unless one is recorded
/// already, and return the consumer and checkpoint to read with.
///
/// Instances that start together on one shared state location each propose a
/// new consumer group; the location keeps the first one recorded, and an
/// instance whose proposal lost reads with that group from its recorded
/// offsets instead. A replica records nothing and keeps its proposal: it never
/// reads the change stream, so it never joins the group, and it reloads the
/// recorded checkpoint when it takes over writing.
async fn record_metadata(
    dataset: &DatasetSpec,
    topic: &str,
    kafka_config: &KafkaConfig,
    debezium_kafka_sys: Option<&dyn DebeziumCheckpointStore>,
    kafka_consumer: KafkaConsumer,
    proposed: DebeziumKafkaMetadata,
) -> super::DataConnectorResult<(KafkaConsumer, DebeziumKafkaMetadata)> {
    let Some(sys) = debezium_kafka_sys else {
        return Ok((kafka_consumer, proposed));
    };
    let recorded = record_metadata_to_accelerator(sys, &proposed)
        .await
        .boxed()
        .context(super::UnableToGetReadProviderSnafu {
            dataconnector: "debezium",
            connector_component: ConnectorComponent::from(dataset),
        })?;
    let Some(recorded) = recorded else {
        return Ok((kafka_consumer, proposed));
    };
    ensure!(
        recorded.topic == topic,
        super::InvalidConfigurationNoSourceSnafu {
            dataconnector: "debezium",
            message: format!(
                "The topic has changed from {} to {topic}. The existing accelerator data may be out of date.",
                recorded.topic
            ),
            connector_component: ConnectorComponent::from(dataset),
        }
    );
    // A checkpoint with no offsets holds nothing read yet: this consumer, in the
    // recorded group, starts each partition at the beginning. Either way the
    // caller reads with the recorded keys and schema.
    if recorded.consumer_group_id == proposed.consumer_group_id && recorded.offsets.is_empty() {
        return Ok((kafka_consumer, recorded));
    }
    let kafka_consumer = KafkaConsumer::create_for_checkpoint(
        &dataset.name.to_string(),
        &recorded.consumer_group_id,
        kafka_config,
        &recorded.offsets,
    )
    .boxed()
    .context(super::UnableToGetReadProviderSnafu {
        dataconnector: "debezium",
        connector_component: ConnectorComponent::from(dataset),
    })?;
    kafka_consumer.subscribe_on_read(topic);
    Ok((kafka_consumer, recorded))
}

/// The schema to read the dataset with: the change-event fields `metadata`
/// records, merged with the declared columns, or the declared columns alone when
/// it records none.
fn recorded_schema(
    dataset: &DatasetSpec,
    metadata: &DebeziumKafkaMetadata,
    declared_schema: Option<&SchemaRef>,
) -> super::DataConnectorResult<SchemaRef> {
    if metadata.schema_fields.is_empty()
        && let Some(declared) = declared_schema
    {
        return Ok(Arc::clone(declared));
    }
    let inferred =
        debezium::arrow::convert_fields_to_arrow_schema(metadata.schema_fields.iter().collect())
            .boxed()
            .context(super::UnableToGetReadProviderSnafu {
                dataconnector: "debezium",
                connector_component: ConnectorComponent::from(dataset),
            })?;
    Ok(merge_inferred_and_declared_schemas(
        Arc::new(inferred),
        declared_schema,
    ))
}

/// [`DebeziumCheckpointStore::get_or_record`], as the connector speaks it.
async fn record_metadata_to_accelerator(
    debezium_kafka_sys: &dyn DebeziumCheckpointStore,
    metadata: &DebeziumKafkaMetadata,
) -> Result<Option<DebeziumKafkaMetadata>, CheckpointError> {
    let schema_fields_json = serde_json::to_string(&metadata.schema_fields).map_err(|source| {
        CheckpointError::Store {
            source: Box::new(source),
        }
    })?;
    let Some(checkpoint) = debezium_kafka_sys
        .get_or_record(&DebeziumCheckpoint {
            consumer_group_id: metadata.consumer_group_id.clone(),
            topic: metadata.topic.clone(),
            primary_keys: metadata.primary_keys.clone(),
            schema_fields_json,
            offsets: metadata.offsets.clone(),
        })
        .await?
    else {
        return Ok(None);
    };
    let schema_fields = serde_json::from_str(&checkpoint.schema_fields_json).map_err(|source| {
        CheckpointError::Store {
            source: Box::new(source),
        }
    })?;
    Ok(Some(DebeziumKafkaMetadata {
        consumer_group_id: checkpoint.consumer_group_id,
        topic: checkpoint.topic,
        primary_keys: checkpoint.primary_keys,
        schema_fields,
        offsets: checkpoint.offsets,
    }))
}

/// Peek at the most recent message on `topic` using a temporary consumer.
/// Does not touch the real consumer or its group offsets.
async fn fetch_latest_change_event(
    dataset: &DatasetSpec,
    topic: &str,
    kafka_config: &KafkaConfig,
) -> super::DataConnectorResult<(Option<ChangeEventKey>, ChangeEvent)> {
    let dataset_name = dataset.name.to_string();

    match KafkaConsumer::fetch_latest_message::<ChangeEventKey, ChangeEvent>(
        &dataset.name.to_string(),
        topic,
        kafka_config,
        SCHEMA_INFERENCE_TIMEOUT,
    )
    .await
    {
        Ok(Some(pair)) => Ok(pair),
        Ok(None) => Err(super::DataConnectorError::UnableToGetReadProvider {
            dataconnector: "debezium".to_string(),
            source: format!(
                "No messages available on Kafka topic '{topic}' for dataset '{dataset_name}' within {SCHEMA_INFERENCE_TIMEOUT:?} while inferring schema (schema_evolution=true). Verify the topic exists and the Debezium connector is producing messages. For details, visit: https://spiceai.org/docs/components/data-connectors/debezium",
            )
            .into(),
            connector_component: ConnectorComponent::from(dataset),
        }),
        Err(e) => Err(e).boxed().context(super::UnableToGetReadProviderSnafu {
            dataconnector: "debezium",
            connector_component: ConnectorComponent::from(dataset),
        }),
    }
}

/// Peek at the latest Kafka message to detect schema evolution. If the schema has
/// changed from the cached metadata, update the stored metadata and return the fresh
/// schema. Falls back to the cached schema if the peek fails or no messages are available.
/// If `declared_schema` is provided, it is merged into whichever schema is chosen.
///
/// With `on_schema_change` != `block`, adoption is classifier-validated: only a
/// widening permitted by the policy adopts + persists the sidecar; anything
/// else keeps the cached schema with an actionable warning (`fail` errors).
/// `block` (legacy `schema_evolution: true`) keeps today's blind adoption.
async fn refresh_schema_if_evolved(
    metadata: DebeziumKafkaMetadata,
    dataset: &DatasetSpec,
    topic: &str,
    kafka_config: &KafkaConfig,
    debezium_kafka_sys: Option<&dyn DebeziumCheckpointStore>,
    declared_schema: Option<&SchemaRef>,
    on_schema_change: OnSchemaChange,
) -> super::DataConnectorResult<(DebeziumKafkaMetadata, SchemaRef)> {
    let dataset_name = dataset.name.to_string();

    let cached_schema =
        debezium::arrow::convert_fields_to_arrow_schema(metadata.schema_fields.iter().collect())
            .boxed()
            .context(super::UnableToGetReadProviderSnafu {
                dataconnector: "debezium",
                connector_component: ConnectorComponent::from(dataset),
            })?;

    // Try to peek at the latest Kafka message for the current schema
    let peek_result = KafkaConsumer::fetch_latest_message::<ChangeEventKey, ChangeEvent>(
        &dataset.name.to_string(),
        topic,
        kafka_config,
        SCHEMA_INFERENCE_TIMEOUT,
    )
    .await;

    let value = match peek_result {
        Ok(Some((_key, value))) => value,
        Ok(None) => {
            tracing::debug!(
                "Could not peek at latest Kafka message for schema check on dataset {dataset_name}. Using cached schema."
            );
            return Ok((
                metadata,
                merge_inferred_and_declared_schemas(Arc::new(cached_schema), declared_schema),
            ));
        }
        Err(e) => {
            tracing::debug!(
                "Failed to peek at latest Kafka message for schema check on dataset {dataset_name}: {e}. Using cached schema."
            );
            return Ok((
                metadata,
                merge_inferred_and_declared_schemas(Arc::new(cached_schema), declared_schema),
            ));
        }
    };

    let Some(fresh_fields) = value.get_schema_fields() else {
        return Ok((
            metadata,
            merge_inferred_and_declared_schemas(Arc::new(cached_schema), declared_schema),
        ));
    };

    let fresh_schema = match debezium::arrow::convert_fields_to_arrow_schema(fresh_fields.clone()) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(
                "Failed to convert fresh schema from Kafka for {dataset_name}: {e}. Using cached schema."
            );
            return Ok((
                metadata,
                merge_inferred_and_declared_schemas(Arc::new(cached_schema), declared_schema),
            ));
        }
    };

    if fresh_schema == cached_schema {
        return Ok((
            metadata,
            merge_inferred_and_declared_schemas(Arc::new(cached_schema), declared_schema),
        ));
    }

    if !matches!(on_schema_change, OnSchemaChange::Block) {
        let mut constraint_columns: Vec<String> = metadata.primary_keys.clone();
        for pk in primary_keys_from_acceleration(dataset) {
            if !constraint_columns.contains(&pk) {
                constraint_columns.push(pk);
            }
        }
        let ctx = EvolutionContext {
            constraint_columns: &constraint_columns,
        };
        match schema_evolution::classify(&cached_schema, &fresh_schema, &ctx) {
            SchemaEvolution::Identical => {
                // Immaterial difference (e.g. reordered fields): the cached
                // schema stays canonical.
                return Ok((
                    metadata,
                    merge_inferred_and_declared_schemas(Arc::new(cached_schema), declared_schema),
                ));
            }
            SchemaEvolution::Widening(plan) => {
                let kind = widening_plan_kind(&plan);
                let change = plan.describe();
                SCHEMA_EVOLUTION_DETECTED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, kind, "debezium_reload"),
                );
                if matches!(on_schema_change, OnSchemaChange::Fail) {
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, kind, "fail_policy"),
                    );
                    return Err(super::DataConnectorError::UnableToGetReadProvider {
                        dataconnector: "debezium".to_string(),
                        source: format!(
                            "schema change detected on Kafka topic '{topic}' ({change}) and `on_schema_change: fail` is set. \
                             Revert the source schema change, or set `on_schema_change: append_new_columns`/`sync_all_columns` to evolve"
                        )
                        .into(),
                        connector_component: ConnectorComponent::from(dataset),
                    });
                }
                if !evolution_allowed(on_schema_change, &plan) {
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, kind, "blocked_by_policy"),
                    );
                    tracing::warn!(
                        dataset = %dataset_name,
                        "widening schema change detected on Kafka topic '{topic}' ({change}) but `on_schema_change: {on_schema_change}` only evolves added columns; keeping the cached schema. Set `on_schema_change: sync_all_columns` to evolve types"
                    );
                    return Ok((
                        metadata,
                        merge_inferred_and_declared_schemas(
                            Arc::new(cached_schema),
                            declared_schema,
                        ),
                    ));
                }
                SCHEMA_EVOLUTION_APPLIED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, kind, "debezium_reload"),
                );
                tracing::info!(
                    dataset = %dataset_name,
                    "adopting widened Debezium schema: {change}"
                );
            }
            SchemaEvolution::Incompatible { reason } => {
                SCHEMA_EVOLUTION_DETECTED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, "incompatible", "debezium_reload"),
                );
                if matches!(on_schema_change, OnSchemaChange::Fail) {
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, "incompatible", "fail_policy"),
                    );
                    return Err(super::DataConnectorError::UnableToGetReadProvider {
                        dataconnector: "debezium".to_string(),
                        source: format!(
                            "incompatible schema change detected on Kafka topic '{topic}': {reason}. `on_schema_change: fail` is set"
                        )
                        .into(),
                        connector_component: ConnectorComponent::from(dataset),
                    });
                }
                SCHEMA_EVOLUTION_FAILED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, "incompatible", "incompatible"),
                );
                tracing::warn!(
                    dataset = %dataset_name,
                    "schema change detected on Kafka topic '{topic}' cannot be applied losslessly: {reason}. Keeping the cached schema — messages with the new shape may fail to parse. To adopt a breaking change, remove the dataset's acceleration data and restart so the dataset re-registers with the new schema"
                );
                return Ok((
                    metadata,
                    merge_inferred_and_declared_schemas(Arc::new(cached_schema), declared_schema),
                ));
            }
        }
    }

    tracing::info!("Detected schema evolution for dataset {dataset_name}. Updating cached schema.");

    let updated_metadata = DebeziumKafkaMetadata {
        consumer_group_id: metadata.consumer_group_id,
        topic: metadata.topic,
        primary_keys: metadata.primary_keys,
        schema_fields: fresh_fields.into_iter().cloned().collect(),
        offsets: metadata.offsets,
    };

    if let Some(debezium_kafka_sys) = debezium_kafka_sys
        && let Err(e) = set_metadata_to_accelerator(debezium_kafka_sys, &updated_metadata).await
    {
        tracing::warn!(
            "Failed to persist updated schema for {dataset_name}: {e}. Using fresh schema in-memory only."
        );
    }

    Ok((
        updated_metadata,
        merge_inferred_and_declared_schemas(Arc::new(fresh_schema), declared_schema),
    ))
}

/// Returns the primary key column names from `acceleration.primary_key`, used as a
/// fallback when no Kafka messages are available to extract Debezium primary keys from.
fn primary_keys_from_acceleration(dataset: &DatasetSpec) -> Vec<String> {
    dataset
        .acceleration
        .as_ref()
        .and_then(|a| a.primary_key.as_ref())
        .map(|pk| pk.iter().map(ToString::to_string).collect())
        .unwrap_or_default()
}

/// The configuration error for a topic whose messages carry no Kafka key. Every
/// acceleration applies updates and deletes by key, so the fix is at the source.
fn keyless_messages_message() -> String {
    "The Debezium messages for this dataset carry no Kafka message key, so updates and deletes cannot be applied to its acceleration. Give the source table a primary key, or set `message.key.columns` in the Debezium connector, so that each message carries a key. For details, visit: https://spiceai.org/docs/components/data-connectors/debezium".to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_keyless_error_names_the_fix_at_the_source_not_a_deprecated_engine() {
        assert_eq!(
            super::keyless_messages_message(),
            "The Debezium messages for this dataset carry no Kafka message key, so updates and deletes cannot be applied to its acceleration. Give the source table a primary key, or set `message.key.columns` in the Debezium connector, so that each message carries a key. For details, visit: https://spiceai.org/docs/components/data-connectors/debezium"
        );
    }
}
