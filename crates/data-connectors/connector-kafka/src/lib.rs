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

//! Apache Kafka data connector for Spice.ai runtime.
#![allow(clippy::missing_errors_doc)]
use std::{any::Any, future::Future, pin::Pin, sync::Arc, time::Duration};

use arrow_schema::SchemaRef;
use async_stream::stream;
use data_components::{
    cdc::{ChangesStream, CommitError},
    kafka::{KafkaConfig, KafkaConsumer, KafkaMetrics, KafkaOffset, KafkaOffsetCommitHook},
};
use data_connector_api::declared_types::with_declared_types;
use data_connector_api::federated::FederatedTableProvider;
use data_connector_api::{
    ConnectorComponent, DataConnector, DataConnectorError, DataConnectorFactory,
    DataConnectorResult, InvalidConfigurationNoSourceSnafu, NewDataConnectorResult,
    UnableToGetReadProviderSnafu,
    parameters::{ConnectorContext, ConnectorParams},
};
use dataformat_json::{SpiceJsonOptions, unnest_struct_schema};
use datafusion::catalog::TableProvider;
use futures::StreamExt;
use runtime_api_types::v1::ComponentType;
use runtime_checkpoint_api::{
    CheckpointError,
    kafka::{KafkaCheckpoint, KafkaCheckpointStore},
};
use runtime_component::dataset::DatasetSpec;
use runtime_component::dataset::acceleration::RefreshMode;
use runtime_datafusion::refresh_sql;
use runtime_metrics::component::{MetricSpec, MetricType, MetricsProvider, ObserveMetricCallback};
use runtime_parameters::{ExposedParamLookup, ParameterSpec, Parameters};
use snafu::prelude::*;
use tonic::async_trait;

/// The name used to identify this connector in configuration.
pub const CONNECTOR_NAME: &str = "kafka";

/// Default max records to scan to infer the schema.
pub const DEFAULT_SCHEMA_INFER_MAX_RECORD: usize = 1;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Missing required parameter: 'kafka_bootstrap_servers'. Specify a value. For details, visit: https://spiceai.org/docs/components/data-connectors/kafka#parameters"
    ))]
    MissingKafkaBootstrapServers,

    #[snafu(display(
        "Invalid Kafka configuration: {msg}. Docs: https://spiceai.org/docs/components/data-connectors/kafka"
    ))]
    InvalidConfiguration { msg: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub struct Kafka {
    config: KafkaConfig,
    json_options: Arc<SpiceJsonOptions>,
    batching: (usize, Duration),
}

impl Kafka {
    #[expect(clippy::needless_pass_by_value)]
    pub fn new(params: Parameters) -> Result<Self> {
        let kafka_config = KafkaConfig {
            brokers: params
                .get("bootstrap_servers")
                .expose()
                .ok()
                .context(MissingKafkaBootstrapServersSnafu)?
                .to_string(),
            security_protocol: params
                .get("security_protocol")
                .expose()
                .ok()
                .unwrap_or("sasl_ssl")
                .to_string(),
            sasl_mechanism: params
                .get("sasl_mechanism")
                .expose()
                .ok()
                .unwrap_or("SCRAM-SHA-512")
                .to_string(),
            sasl_username: params
                .get("sasl_username")
                .expose()
                .ok()
                .map(ToString::to_string),
            sasl_password: params
                .get("sasl_password")
                .expose()
                .ok()
                .map(ToString::to_string),
            ssl_ca_location: params
                .get("ssl_ca_location")
                .expose()
                .ok()
                .map(ToString::to_string),
            ssl_certificate_location: params
                .get("ssl_certificate_location")
                .expose()
                .ok()
                .map(ToString::to_string),
            ssl_key_location: params
                .get("ssl_key_location")
                .expose()
                .ok()
                .map(ToString::to_string),
            ssl_key_password: params
                .get("ssl_key_password")
                .expose()
                .ok()
                .map(ToString::to_string),
            enable_ssl_certificate_verification: params
                .get("enable_ssl_certificate_verification")
                .expose()
                .ok()
                .unwrap_or("true")
                .to_string()
                .parse()
                .unwrap_or(true),
            ssl_endpoint_identification_algorithm: params
                .get("ssl_endpoint_identification_algorithm")
                .expose()
                .ok()
                .unwrap_or("https")
                .try_into()
                .unwrap_or_else(|()| {
                    tracing::warn!("Invalid value for 'kafka_ssl_endpoint_identification_algorithm'. Supported values: 'none', 'https'. Defaulting to 'https'.");
                    data_components::kafka::SslIdentification::Https
                }),
            consumer_group_id: params
                .get("consumer_group_id")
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

        Ok(Self {
            config: kafka_config,
            json_options: get_json_format(&params)?,
            batching: (batch_max_size, batch_max_duration),
        })
    }
}

impl std::fmt::Debug for Kafka {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Kafka")
            .field("config", &self.config)
            .field("batching", &self.batching)
            .finish_non_exhaustive()
    }
}

/// Returns a [`SpiceJsonOptions`] based on the provided [`Parameters`].
fn get_json_format(params: &Parameters) -> Result<Arc<SpiceJsonOptions>> {
    let mut options = SpiceJsonOptions::default();

    if let ExposedParamLookup::Present(infer_max_rec_str) =
        params.get("schema_infer_max_records").expose()
    {
        let Ok(schema_infer_max_rec) = infer_max_rec_str.parse() else {
            return Err(Error::InvalidConfiguration {
                msg: format!(
                    "parameter 'schema_infer_max_records' must be an integer, not {infer_max_rec_str}"
                ),
            });
        };
        options.schema_infer_max_rec = Some(schema_infer_max_rec);
    }

    if let ExposedParamLookup::Present(flatten_json) = params.get("flatten_json").expose()
        && flatten_json.eq_ignore_ascii_case("true")
    {
        options.flatten_json = Some(".".to_string());
    }

    Ok(Arc::new(options))
}

#[derive(Default, Debug, Copy, Clone)]
pub struct KafkaFactory {}

impl KafkaFactory {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

const KAFKA_DOCS: &str = "https://spiceai.org/docs/components/data-connectors/kafka";

/// How long schema sampling waits for the broker to list the topic's partitions.
const SAMPLE_ASSIGN_TIMEOUT: Duration = Duration::from_secs(30);

const PARAMETERS: &[ParameterSpec] = &[
    ParameterSpec::component("bootstrap_servers")
        .required()
        .description(
            "A list of host/port pairs for establishing the initial Kafka cluster connection.",
        )
        .examples(&["broker1.kafka.internal:9092,broker2.kafka.internal:9092"])
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("security_protocol")
        .default("sasl_ssl")
        .description("Security protocol for Kafka connections. Default: 'sasl_ssl'.")
        .one_of_ignore_ascii_case(&["plaintext", "ssl", "sasl_plaintext", "sasl_ssl"])
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("sasl_mechanism")
        .default("SCRAM-SHA-512")
        .description("SASL authentication mechanism. Default: 'SCRAM-SHA-512'.")
        .one_of(&["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"])
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("sasl_username")
        .secret()
        .description("SASL username.")
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("sasl_password")
        .secret()
        .description("SASL password.")
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("ssl_ca_location")
        .secret()
        .description("Path to the SSL/TLS CA certificate file for server verification.")
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("ssl_certificate_location")
        .secret()
        .description("Path to the client SSL/TLS certificate file for mTLS authentication.")
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("ssl_key_location")
        .secret()
        .description("Path to the client SSL/TLS private key file for mTLS authentication.")
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("ssl_key_password")
        .secret()
        .description("Password for the client SSL/TLS private key, if encrypted.")
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("enable_ssl_certificate_verification")
        .default("true")
        .description("Enable SSL/TLS certificate verification. Default: 'true'.")
        .is_boolean()
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("ssl_endpoint_identification_algorithm")
        .default("https")
        .description("SSL/TLS endpoint identification algorithm. Default: 'https'.")
        .one_of(&["none", "https"])
        .help_link(KAFKA_DOCS),
    ParameterSpec::runtime("schema_infer_max_records")
        .default("1")
        .description("Number of Kafka messages to sample for schema inference. Increase if your data has optional fields or varying structure.")
        .help_link(KAFKA_DOCS),
    ParameterSpec::runtime("flatten_json")
        .description("Set true to flatten nested structs in JSON as separate columns.")
        .is_boolean()
        .help_link(KAFKA_DOCS),
    ParameterSpec::component("consumer_group_id")
        .description("Kafka consumer group id to use for this dataset. If not set, a unique id will be generated.")
        .help_link(KAFKA_DOCS),
    ParameterSpec::runtime("batch_max_size")
        .description("Maximum number of change events to batch together before processing.")
        .default("10000")
        .help_link(KAFKA_DOCS),
    ParameterSpec::runtime("batch_max_duration")
        .description("Maximum time to wait for a batch to fill before processing.")
        .default("1s")
        .help_link(KAFKA_DOCS),
];

impl DataConnectorFactory for KafkaFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        _context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
        Box::pin(async move {
            let kafka = Kafka::new(params.parameters)?;
            Ok(Arc::new(kafka) as Arc<dyn DataConnector>)
        })
    }

    fn prefix(&self) -> &'static str {
        CONNECTOR_NAME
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
            &["bootstrap_servers"],
        )))
    }

    fn supports_unsupported_type_action(&self) -> bool {
        false
    }

    fn reserved_keywords(&self) -> &'static [&'static str] {
        &[]
    }
}

#[async_trait]
impl DataConnector for Kafka {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        let Some(acceleration) = dataset
            .acceleration
            .as_ref()
            .filter(|acceleration| acceleration.enabled)
        else {
            return InvalidConfigurationNoSourceSnafu {
                dataconnector: "kafka",
                message: "The Kafka data connector requires an accelerated dataset. For details, visit: https://spiceai.org/docs/components/data-connectors/kafka",
                connector_component: ConnectorComponent::from(dataset),
            }
            .fail();
        };

        ensure!(
            acceleration.refresh_mode == Some(RefreshMode::Append),
            InvalidConfigurationNoSourceSnafu {
                dataconnector: "kafka",
                message: "The Kafka connector is only compatible with refresh mode 'append'. For details, visit: https://spiceai.org/docs/components/data-connectors/kafka",
                connector_component: ConnectorComponent::from(dataset),
            }
        );

        let kafka_sys = if dataset.is_file_accelerated() {
            // A dataset whose offsets cannot be persisted is refused rather than run
            // ephemerally: replaying the topic from the beginning into an append
            // accelerator duplicates every row already there.
            Some(
                context
                    .kafka_checkpoint_store(dataset)
                    .await
                    .boxed()
                    .context(UnableToGetReadProviderSnafu {
                        dataconnector: "kafka",
                        connector_component: ConnectorComponent::from(dataset),
                    })?,
            )
        } else {
            tracing::warn!(
                dataset = %dataset.name,
                "Kafka dataset is not file-accelerated. Connector state is ephemeral and the stream will restart on every runtime restart"
            );
            None
        };

        let topic = dataset.path();

        let (kafka_consumer, schema) = init_kafka_consumer(
            dataset,
            topic,
            &self.config,
            &self.json_options,
            kafka_sys.as_deref(),
        )
        .await?;

        let refresh_sql = dataset.refresh_sql();
        let schema = if let Some(refresh_sql) = &refresh_sql {
            refresh_sql::parse_refresh_sql(dataset.name.clone(), refresh_sql.as_str(), schema)
                .map(|(_, schema)| schema)
                .boxed()
                .map_err(|e| DataConnectorError::InvalidConfiguration {
                    dataconnector: "kafka".to_string(),
                    message: format!("The refresh SQL is invalid: {e}"),
                    connector_component: ConnectorComponent::from(dataset),
                    source: e,
                })?
        } else {
            schema
        };

        let mut kafka = data_components::kafka::Kafka::new(schema, kafka_consumer)
            .with_flatten_json(self.json_options.flatten_json.clone())
            .with_batching(self.batching);

        if let Some(kafka_sys) = kafka_sys {
            kafka =
                kafka.with_offset_commit_hook(Arc::new(SidecarOffsetCommitHook::new(kafka_sys)));
        }

        Ok(Arc::new(kafka))
    }

    fn supports_append_stream(&self) -> bool {
        true
    }

    fn append_stream(
        &self,
        federated_table: Arc<dyn FederatedTableProvider>,
    ) -> Option<ChangesStream> {
        Some(Box::pin(stream! {
            let table_provider = federated_table.table_provider().await;
            let Some(kafka) = table_provider.downcast_ref::<data_components::kafka::Kafka>() else {
                return;
            };

            let mut changes_stream = kafka.stream_changes();

            while let Some(item) = changes_stream.next().await {
                yield item;
            }
        }))
    }

    fn metrics_provider(&self) -> Option<Arc<dyn MetricsProvider>> {
        if let Some(metrics) = self.config.metrics_store.as_ref() {
            Some(Arc::new(KafkaMetricsProvider::new(Arc::clone(metrics))))
        } else {
            None
        }
    }
}

async fn init_kafka_consumer(
    dataset: &DatasetSpec,
    topic: &str,
    kafka_config: &KafkaConfig,
    json_options: &Arc<SpiceJsonOptions>,
    kafka_sys: Option<&dyn KafkaCheckpointStore>,
) -> DataConnectorResult<(KafkaConsumer, SchemaRef)> {
    let metadata = if let Some(kafka_sys) = kafka_sys {
        get_metadata_from_accelerator(kafka_sys)
            .await
            .boxed()
            .context(UnableToGetReadProviderSnafu {
                dataconnector: "kafka",
                connector_component: ConnectorComponent::from(dataset),
            })?
    } else {
        None
    };

    let Some(metadata) = metadata else {
        return bootstrap_new_kafka_consumer(dataset, topic, kafka_config, json_options, kafka_sys)
            .await;
    };

    ensure!(
        topic == metadata.topic,
        InvalidConfigurationNoSourceSnafu {
            dataconnector: "kafka",
            message: format!(
                "Locally accelerated data belongs to a different Kafka topic (was '{}', now '{topic}'). Remove the acceleration file, and the dataset's snapshots when snapshots are enabled, or rename the dataset to proceed.",
                metadata.topic
            ),
            connector_component: ConnectorComponent::from(dataset),
        }
    );

    if let Some(ref group_id) = kafka_config.consumer_group_id {
        ensure!(
            group_id == &metadata.consumer_group_id,
            InvalidConfigurationNoSourceSnafu {
                dataconnector: "kafka",
                message: format!(
                    "Locally accelerated data belongs to a different Kafka consumer group (was '{}', now '{group_id}'). Remove the acceleration file, and the dataset's snapshots when snapshots are enabled, or rename the dataset to proceed.",
                    metadata.consumer_group_id
                ),
                connector_component: ConnectorComponent::from(dataset),
            }
        );
    }

    consumer_for_metadata(dataset, topic, kafka_config, metadata)
}

/// The consumer that reads `topic` for `dataset` as `metadata`, the dataset's
/// recorded checkpoint, says: in its consumer group, from its offsets.
fn consumer_for_metadata(
    dataset: &DatasetSpec,
    topic: &str,
    kafka_config: &KafkaConfig,
    metadata: KafkaMetadata,
) -> DataConnectorResult<(KafkaConsumer, SchemaRef)> {
    let kafka_consumer = KafkaConsumer::create_with_existing_group_id(
        &dataset.name.to_string(),
        &metadata.consumer_group_id,
        kafka_config,
        &metadata.offsets,
    )
    .boxed()
    .context(UnableToGetReadProviderSnafu {
        dataconnector: "kafka",
        connector_component: ConnectorComponent::from(dataset),
    })?;

    // Only the instance that reads the change stream joins the group.
    kafka_consumer.subscribe_on_read(topic);

    Ok((kafka_consumer, metadata.schema))
}

pub(crate) use data_components::kafka::KafkaMetadata;

/// The stored checkpoint, as the consumer speaks it.
///
/// The durable form carries the schema as JSON; the consumer wants an Arrow schema, so
/// the two differ by exactly that conversion.
async fn get_metadata_from_accelerator(
    kafka_sys: &dyn KafkaCheckpointStore,
) -> Result<Option<KafkaMetadata>, CheckpointError> {
    let Some(checkpoint) = kafka_sys.get().await? else {
        return Ok(None);
    };
    let schema =
        arrow_tools::schema::schema_from_json(&checkpoint.schema_json).map_err(|source| {
            CheckpointError::Store {
                source: Box::new(source),
            }
        })?;
    Ok(Some(KafkaMetadata {
        consumer_group_id: checkpoint.consumer_group_id,
        topic: checkpoint.topic,
        schema,
        offsets: checkpoint.offsets,
    }))
}

/// [`KafkaCheckpointStore::get_or_record`], as the consumer speaks it.
async fn record_metadata_to_accelerator(
    kafka_sys: &dyn KafkaCheckpointStore,
    metadata: &KafkaMetadata,
) -> Result<Option<KafkaMetadata>, CheckpointError> {
    let schema_json = arrow_tools::schema::schema_to_json(&metadata.schema).map_err(|source| {
        CheckpointError::Store {
            source: Box::new(source),
        }
    })?;
    let Some(checkpoint) = kafka_sys
        .get_or_record(&KafkaCheckpoint {
            consumer_group_id: metadata.consumer_group_id.clone(),
            topic: metadata.topic.clone(),
            schema_json,
            offsets: metadata.offsets.clone(),
        })
        .await?
    else {
        return Ok(None);
    };
    let schema =
        arrow_tools::schema::schema_from_json(&checkpoint.schema_json).map_err(|source| {
            CheckpointError::Store {
                source: Box::new(source),
            }
        })?;
    Ok(Some(KafkaMetadata {
        consumer_group_id: checkpoint.consumer_group_id,
        topic: checkpoint.topic,
        schema,
        offsets: checkpoint.offsets,
    }))
}

pub(crate) struct SidecarOffsetCommitHook {
    store: Arc<dyn KafkaCheckpointStore>,
}

impl SidecarOffsetCommitHook {
    pub(crate) fn new(store: Arc<dyn KafkaCheckpointStore>) -> Self {
        Self { store }
    }
}

#[async_trait]
impl KafkaOffsetCommitHook for SidecarOffsetCommitHook {
    async fn commit_offsets(&self, offsets: &[KafkaOffset]) -> Result<(), CommitError> {
        self.store
            .upsert_offsets(offsets)
            .await
            .boxed()
            .map_err(|e| CommitError::UnableToCommitChange { source: e })
    }
}

async fn bootstrap_new_kafka_consumer(
    dataset: &DatasetSpec,
    topic: &str,
    kafka_config: &KafkaConfig,
    json_options: &Arc<SpiceJsonOptions>,
    kafka_sys: Option<&dyn KafkaCheckpointStore>,
) -> DataConnectorResult<(KafkaConsumer, SchemaRef)> {
    let dataset_name = dataset.name.to_string();
    // Sample from partitions assigned directly, joining no consumer group: the
    // dataset's group is joined only by the instance that reads the change
    // stream, and sampling needs no permission beyond that group.
    let sampler = Arc::new(
        KafkaConsumer::create_for_sampling(&dataset_name, kafka_config)
            .boxed()
            .context(UnableToGetReadProviderSnafu {
                dataconnector: "kafka",
                connector_component: ConnectorComponent::from(dataset),
            })?,
    );

    KafkaConsumer::assign_from_beginning(&sampler, topic, SAMPLE_ASSIGN_TIMEOUT)
        .await
        .boxed()
        .context(UnableToGetReadProviderSnafu {
            dataconnector: "kafka",
            connector_component: ConnectorComponent::from(dataset),
        })?;

    let schema_inference_sample_count = json_options
        .schema_infer_max_rec
        .unwrap_or(DEFAULT_SCHEMA_INFER_MAX_RECORD);

    // Read schema_inference_sample_count messages to infer schema
    // this is useful when some of the fields could be optional and use 'null'
    let mut sample_values = Vec::with_capacity(schema_inference_sample_count);

    for _ in 0..schema_inference_sample_count {
        match sampler
            .next_json::<serde_json::Value, serde_json::Value>()
            .await
        {
            Ok(Some(msg)) => sample_values.push(msg),
            Ok(None) => {
                return Err(DataConnectorError::UnableToGetReadProvider {
                    dataconnector: "kafka".to_string(),
                    source: "No message received from Kafka.".into(),
                    connector_component: ConnectorComponent::from(dataset),
                });
            }
            Err(e) => {
                return Err(e).boxed().context(UnableToGetReadProviderSnafu {
                    dataconnector: "kafka",
                    connector_component: ConnectorComponent::from(dataset),
                });
            }
        }
    }

    let value_iter = sample_values.into_iter().map(|v| Ok(v.value().clone()));

    // Infer Arrow schema from the JSON value in the message
    let schema: SchemaRef =
        datafusion::arrow::json::reader::infer_json_schema_from_iterator(value_iter)
            .map_err(|e| DataConnectorError::UnableToGetReadProvider {
                dataconnector: "kafka".to_string(),
                source: format!("Failed to infer schema from Kafka message: {e}").into(),
                connector_component: ConnectorComponent::from(dataset),
            })
            .map(|schema| {
                // If flatten_json is set, unnest the schema
                if let Some(separator) = &json_options.flatten_json {
                    unnest_struct_schema(&schema, separator)
                } else {
                    schema
                }
            })?
            .into();
    let schema = with_declared_types(schema, dataset.schema.as_deref());

    drop(sampler);

    let kafka_consumer = KafkaConsumer::create_for_dataset(
        &dataset_name,
        kafka_config.consumer_group_id.clone(),
        kafka_config,
    )
    .boxed()
    .context(UnableToGetReadProviderSnafu {
        dataconnector: "kafka",
        connector_component: ConnectorComponent::from(dataset),
    })?;

    let metadata = KafkaMetadata {
        consumer_group_id: kafka_consumer.group_id().to_string(),
        topic: topic.to_string(),
        schema: Arc::clone(&schema),
        offsets: Vec::new(),
    };

    // Instances that start together on one shared state location each propose
    // a consumer group; the location keeps the first recorded, and an instance
    // whose proposal lost reads as that checkpoint says. A replica records
    // nothing: it never reads the change stream, so it never joins a group,
    // and it reloads the recorded checkpoint when it takes over writing.
    if let Some(kafka_sys) = kafka_sys
        && let Some(recorded) = record_metadata_to_accelerator(kafka_sys, &metadata)
            .await
            .boxed()
            .context(UnableToGetReadProviderSnafu {
                dataconnector: "kafka",
                connector_component: ConnectorComponent::from(dataset),
            })?
    {
        ensure!(
            topic == recorded.topic,
            InvalidConfigurationNoSourceSnafu {
                dataconnector: "kafka",
                message: format!(
                    "Locally accelerated data belongs to a different Kafka topic (was '{}', now '{topic}'). Remove the acceleration file or rename the dataset to proceed.",
                    recorded.topic
                ),
                connector_component: ConnectorComponent::from(dataset),
            }
        );
        // A checkpoint with no offsets holds nothing read yet: this consumer, in
        // the recorded group, starts each partition at the beginning. Otherwise
        // read as the checkpoint says. Either way, with the recorded schema.
        if recorded.consumer_group_id != metadata.consumer_group_id || !recorded.offsets.is_empty()
        {
            return consumer_for_metadata(dataset, topic, kafka_config, recorded);
        }
        kafka_consumer.subscribe_on_read(topic);
        return Ok((kafka_consumer, recorded.schema));
    }

    // Only the instance that reads the change stream joins the group; it starts
    // each partition at the beginning of the topic.
    kafka_consumer.subscribe_on_read(topic);

    Ok((kafka_consumer, schema))
}

#[derive(Debug, Clone)]
pub(crate) struct KafkaMetricsProvider {
    metrics: Arc<KafkaMetrics>,
}

impl KafkaMetricsProvider {
    pub(crate) fn new(metrics: Arc<KafkaMetrics>) -> Self {
        Self { metrics }
    }
}

const METRICS: &[MetricSpec] = &[
    MetricSpec {
        name: "records_consumed_total",
        description: Some("Total number of records consumed"),
        unit: Some("records"),
        metric_type: MetricType::ObservableCounterU64,
        auto_register: false,
    },
    MetricSpec {
        name: "bytes_consumed_total",
        description: Some("Total bytes consumed"),
        unit: Some("bytes"),
        metric_type: MetricType::ObservableCounterU64,
        auto_register: false,
    },
    MetricSpec {
        name: "records_lag",
        description: Some("Total consumer lag across all partitions"),
        unit: Some("records"),
        metric_type: MetricType::ObservableGaugeU64,
        auto_register: false,
    },
];

impl MetricsProvider for KafkaMetricsProvider {
    fn component_type(&self) -> ComponentType {
        ComponentType::Dataset
    }

    fn component_name(&self) -> &'static str {
        CONNECTOR_NAME
    }

    fn available_metrics(&self) -> &'static [MetricSpec] {
        METRICS
    }

    fn callback_to_observe_metric(
        &self,
        metric: &MetricSpec,
        attributes: Vec<opentelemetry::KeyValue>,
    ) -> Option<ObserveMetricCallback> {
        match metric.name {
            "records_consumed_total" => {
                let metrics = Arc::clone(&self.metrics);
                Some(ObserveMetricCallback::U64(Box::new(move |observer| {
                    observer.observe(
                        metrics
                            .records_consumed
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "bytes_consumed_total" => {
                let metrics = Arc::clone(&self.metrics);
                Some(ObserveMetricCallback::U64(Box::new(move |observer| {
                    observer.observe(
                        metrics
                            .bytes_consumed
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "records_lag" => {
                let metrics = Arc::clone(&self.metrics);
                Some(ObserveMetricCallback::U64(Box::new(move |observer| {
                    observer.observe(
                        metrics
                            .records_lag
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            _ => None,
        }
    }
}

/// Returns a new instance of the Kafka connector factory.
#[must_use]
pub fn factory() -> Arc<dyn DataConnectorFactory> {
    KafkaFactory::new_arc()
}

// Self-register into `data-connector-api`'s linkme `DATA_CONNECTOR_REGISTRATIONS` slice. Any binary/tool that
// should see this connector must force-link the crate (`use connector_kafka as _;`) -- a plain
// Cargo dependency won't link the slice static. See `register_data_connector!` docs.
data_connector_api::register_data_connector!(
    register_kafka_connector,
    KAFKA_CONNECTOR_REGISTRATION,
    CONNECTOR_NAME,
    KafkaFactory
);
