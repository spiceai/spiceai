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

use arrow::datatypes::Schema;
use arrow::{datatypes::SchemaRef, json::ReaderBuilder};
use datafusion::common::project_schema;
use datafusion::{
    catalog::Session,
    datasource::{TableProvider, TableType},
    error::Result as DataFusionResult,
    logical_expr::Expr,
    physical_plan::{ExecutionPlan, empty::EmptyExec},
};
use futures::Stream;
use rdkafka::{
    ClientConfig, ClientContext, Message, Offset,
    client::DefaultClientContext,
    config::RDKafkaLogLevel,
    consumer::{BaseConsumer, CommitMode, Consumer, RebalanceProtocol, StreamConsumer},
    error::KafkaError,
    message::{BorrowedMessage, Timestamp},
    metadata::MetadataPartition,
    topic_partition_list::TopicPartitionList,
    types::{RDKafkaErrorCode, RDKafkaRespErr},
    util::get_rdkafka_version,
};
pub use runtime_checkpoint_api::kafka::KafkaOffset;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use snafu::prelude::*;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio_stream::StreamExt;
use tonic::async_trait;

use crate::cdc::{self, ChangeBatch, ChangeEnvelope, ChangesStream, CommitChange, CommitError};

pub use rdkafka;

// Number of messages to fetch in a single burst when scanning backward
// past tombstones. One network round-trip pulls this many records into
// the local buffer, eliminating per-tombstone seek overhead.
const TOMBSTONE_SCAN_WINDOW: i64 = 100;

// Brief pause before polling again after a transient consumption error, in the
// schema peek (`fetch_latest_message`) and in `next_json`. Long enough to avoid
// a tight spin on a reconnecting broker; short enough to stay within either
// caller's time budget.
const TRANSIENT_POLL_BACKOFF: Duration = Duration::from_millis(100);

// How long `next_json` keeps polling after a transient consumption error before
// it returns that error. librdkafka reports a failed connection attempt as a
// consumption error and then tries the next resolved address or reconnects on
// its own, so the first such error says nothing about whether a message will
// arrive. Shorter than the Debezium connector's 30 s schema inference timeout,
// so a broker that stays unreachable surfaces its own error rather than that
// timeout's "no message" one.
const NEXT_MESSAGE_TRANSIENT_BUDGET: Duration = Duration::from_secs(20);

// How long one attempt to read a topic's end offsets waits for each broker reply.
const END_OFFSETS_TIMEOUT: Duration = Duration::from_secs(10);

// The longest wait between attempts to read a topic's end offsets.
const END_OFFSETS_MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to create Kafka consumer: {source}"))]
    UnableToCreateConsumer { source: rdkafka::error::KafkaError },

    #[snafu(display("Unable to subscribe to Kafka topic '{topic}': {source}"))]
    UnableToSubscribeToTopic {
        topic: String,
        source: rdkafka::error::KafkaError,
    },

    #[snafu(display("Unable to receive message from Kafka: {source}"))]
    UnableToReceiveMessage { source: rdkafka::error::KafkaError },

    #[snafu(display(
        "Unable to deserialize JSON message from Kafka topic '{topic}' partition {partition} offset {offset}"
    ))]
    UnableToDeserializeJsonMessage {
        topic: String,
        partition: i32,
        offset: i64,
        source: serde_json::Error,
    },

    #[snafu(display("Unable to mark Kafka message as being processed: {source}"))]
    UnableToCommitMessage { source: rdkafka::error::KafkaError },

    #[snafu(display("Unable to commit Kafka consumer state: {source}"))]
    UnableToCommitConsumerState { source: rdkafka::error::KafkaError },

    #[snafu(display("Unable to restart Kafka offsets {message}: {source}"))]
    UnableToRestartTopic {
        source: rdkafka::error::KafkaError,
        message: String,
    },

    #[snafu(display("The metadata for topic {topic} was not found."))]
    MetadataTopicNotFound { topic: String },

    #[snafu(display("Unable to read the end offsets of Kafka topic '{topic}': {source}"))]
    UnableToReadEndOffsets { topic: String, source: KafkaError },

    #[snafu(display("Received empty batch from Kafka topic. The consumer will retry."))]
    EmptyBatch,

    #[snafu(display(
        "Received Kafka message without payload from topic '{topic}', partition {partition}, offset {offset}"
    ))]
    MessageMissingPayload {
        topic: String,
        partition: i32,
        offset: i64,
    },

    #[snafu(display("Kafka blocking task failed to complete: {source}"))]
    TaskJoin { source: tokio::task::JoinError },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// JSON deserialize failures are skipped per event, not fatal to the poll chunk.
    #[must_use]
    pub fn is_change_decode_error(&self) -> bool {
        matches!(self, Self::UnableToDeserializeJsonMessage { .. })
    }

    /// Payload-free kind for a skipped JSON deserialize failure.
    #[must_use]
    pub fn change_decode_kind(&self) -> Option<&'static str> {
        match self {
            Self::UnableToDeserializeJsonMessage { .. } => Some("json_parse"),
            _ => None,
        }
    }

    /// Topic, partition, and offset of a skipped JSON message, when known.
    #[must_use]
    pub fn kafka_location(&self) -> Option<(&str, i32, i64)> {
        match self {
            Self::UnableToDeserializeJsonMessage {
                topic,
                partition,
                offset,
                ..
            }
            | Self::MessageMissingPayload {
                topic,
                partition,
                offset,
            } => Some((topic.as_str(), *partition, *offset)),
            _ => None,
        }
    }
}

/// Returns `true` when `e` indicates the topic does not exist on the broker yet.
#[must_use]
pub fn is_unknown_topic_or_partition(e: &Error) -> bool {
    use rdkafka::error::KafkaError as RdKafkaError;
    use rdkafka::types::RDKafkaErrorCode;
    matches!(
        e,
        Error::UnableToReceiveMessage {
            source: RdKafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition)
        }
    )
}

/// Returns `true` for Kafka consumption errors that are typically transient during
/// assign/seek polling (e.g. broker reconnect or partition leader election).
#[must_use]
fn is_transient_kafka_consumption_error(error: &rdkafka::error::KafkaError) -> bool {
    use rdkafka::error::KafkaError as RdKafkaError;
    use rdkafka::types::RDKafkaErrorCode;
    matches!(
        error,
        RdKafkaError::MessageConsumption(
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::OperationTimedOut
        )
    )
}

/// Metadata for a Kafka-backed accelerated dataset, as the consumer speaks it.
///
/// The durable form is [`runtime_checkpoint_api::kafka::KafkaCheckpoint`], which
/// differs only in carrying the schema as JSON; the Kafka connector converts between
/// the two.
#[derive(Clone, Serialize, Deserialize)]
pub struct KafkaMetadata {
    pub consumer_group_id: String,
    pub topic: String,
    pub schema: SchemaRef,
    #[serde(default)]
    pub offsets: Vec<KafkaOffset>,
}

#[async_trait]
pub trait KafkaOffsetCommitHook: Send + Sync {
    /// Runs after the refresh task has written a batch but before Kafka offsets are committed.
    /// If this hook fails, Kafka is left uncommitted; plain append accelerations may replay the
    /// batch after restart and should be treated as at-least-once.
    async fn commit_offsets(&self, offsets: &[KafkaOffset])
    -> std::result::Result<(), CommitError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SslIdentification {
    None,
    #[default]
    Https,
}

impl TryFrom<&str> for SslIdentification {
    type Error = ();

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Ok(match value {
            "none" => SslIdentification::None,
            "https" => SslIdentification::Https,
            _ => return Err(()),
        })
    }
}

impl std::fmt::Display for SslIdentification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SslIdentification::None => write!(f, "none"),
            SslIdentification::Https => write!(f, "https"),
        }
    }
}

#[derive(Clone)]
pub struct KafkaConfig {
    pub brokers: String,
    pub security_protocol: String,
    pub sasl_mechanism: String,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
    pub ssl_ca_location: Option<String>,
    pub ssl_certificate_location: Option<String>,
    pub ssl_key_location: Option<String>,
    pub ssl_key_password: Option<String>,
    pub enable_ssl_certificate_verification: bool,
    pub ssl_endpoint_identification_algorithm: SslIdentification,
    pub consumer_group_id: Option<String>,
    pub metrics_store: Option<Arc<KafkaMetrics>>,
}

impl std::fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("brokers", &self.brokers)
            .field("security_protocol", &self.security_protocol)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field(
                "sasl_password",
                &self.sasl_password.as_ref().map(|_| "REDACTED"),
            )
            .field("ssl_ca_location", &self.ssl_ca_location)
            .field("ssl_certificate_location", &self.ssl_certificate_location)
            .field("ssl_key_location", &self.ssl_key_location)
            .field(
                "ssl_key_password",
                &self.ssl_key_password.as_ref().map(|_| "REDACTED"),
            )
            .field(
                "enable_ssl_certificate_verification",
                &self.enable_ssl_certificate_verification,
            )
            .field(
                "ssl_endpoint_identification_algorithm",
                &self.ssl_endpoint_identification_algorithm,
            )
            .field("consumer_group_id", &self.consumer_group_id)
            .field(
                "metrics_store",
                &self.metrics_store.as_ref().map(|_| "Some(KafkaMetrics)"),
            )
            .finish()
    }
}

#[derive(Debug, Default)]
pub struct KafkaMetrics {
    /// Total consumer lag across all partitions
    pub records_lag: AtomicU64,
    /// Total number of messages consumed
    pub records_consumed: AtomicU64,
    /// Total bytes consumed
    pub bytes_consumed: AtomicU64,
}

struct KafkaConsumerContext {
    metrics: Arc<KafkaMetrics>,
    /// The dataset this consumer reads for, named in the lines it logs.
    dataset: String,
    /// Where each partition starts when it is assigned. Set at construction so it is in
    /// place before `subscribe()` can trigger a rebalance.
    start_offsets: std::sync::Mutex<StartOffsets>,
}

/// Where a partition starts reading when it is assigned to a consumer, in place of the
/// group-committed offset.
enum StartOffsets {
    /// The offset to resume each `(topic, partition)` from, restored from the sidecar,
    /// and the partitions assigned so far. The first assignment of a partition starts
    /// at its entry and commits it, or starts at the beginning of its topic if it has
    /// none: the group-committed offset can be one another consumer of the group
    /// committed past the messages the acceleration holds. A later assignment starts
    /// from the group-committed offset.
    Restore {
        offsets: HashMap<(String, i32), i64>,
        assigned: HashSet<(String, i32)>,
    },
    /// Each partition starts after the last offset this consumer stored for it, or at
    /// the beginning of its topic if it has stored none. The group-committed offset is
    /// never used: it can be one an earlier run left ahead of what this run has read,
    /// and resuming there would skip the messages in between. Holds the next offset to
    /// read of each partition this consumer has stored an offset for.
    Stored(HashMap<(String, i32), i64>),
}

impl KafkaConsumerContext {
    fn new(metrics: Arc<KafkaMetrics>, dataset: String, start_offsets: StartOffsets) -> Self {
        Self {
            metrics,
            dataset,
            start_offsets: std::sync::Mutex::new(start_offsets),
        }
    }

    fn lock_start_offsets(&self) -> std::sync::MutexGuard<'_, StartOffsets> {
        self.start_offsets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Sets the start offset of each partition of `assignment` that has one, and
    /// returns the partitions resumed at a restored offset with their offsets.
    fn apply_start_offsets(
        &self,
        assignment: &mut TopicPartitionList,
    ) -> Option<TopicPartitionList> {
        match &mut *self.lock_start_offsets() {
            StartOffsets::Restore { offsets, assigned } => {
                self.apply_restore_offsets(offsets, assigned, assignment)
            }
            StartOffsets::Stored(stored) => {
                self.apply_stored_offsets(stored, assignment);
                None
            }
        }
    }

    /// Sets each partition of `assignment` to start at its next offset in `stored`, or
    /// at [`Offset::Beginning`] if it has none.
    fn apply_stored_offsets(
        &self,
        stored: &HashMap<(String, i32), i64>,
        assignment: &TopicPartitionList,
    ) {
        let dataset = &self.dataset;
        for mut elem in assignment.elements() {
            let key = (elem.topic().to_string(), elem.partition());
            let offset = stored
                .get(&key)
                .map_or(Offset::Beginning, |&next| Offset::Offset(next));
            if let Err(e) = elem.set_offset(offset) {
                let (topic, partition) = key;
                tracing::error!(
                    "Failed to start dataset '{dataset}' at {offset:?} of Kafka topic '{topic}' partition {partition}, so it starts at the consumer group's committed offset and may not load the messages before it. Restart Spice to retry. See: https://spiceai.org/docs/components/data-connectors/kafka. Cause: {e}"
                );
            }
        }
    }

    /// Records that this consumer stored `offset` for a partition, so a later
    /// assignment of the partition starts after it.
    fn record_stored_offset(&self, topic: &str, partition: i32, offset: i64) {
        if let StartOffsets::Stored(stored) = &mut *self.lock_start_offsets() {
            let next = offset.saturating_add(1);
            stored
                .entry((topic.to_string(), partition))
                .and_modify(|current| *current = (*current).max(next))
                .or_insert(next);
        }
    }

    /// Sets the start of each partition of `assignment` assigned for the first time:
    /// its restored offset, or the beginning of its topic if it has none. librdkafka
    /// then starts fetching it there instead of at the group-committed offset. Returns
    /// the partitions resumed at a restored offset, with their offsets.
    ///
    /// This has to happen before `assign`: once a partition is assigned without an
    /// offset, librdkafka asks the group coordinator for the committed one and refuses
    /// a seek until that answer arrives. The group commit is asynchronous and can be
    /// lost (for example while the broker restarts), so the committed offset can lag
    /// what the acceleration already holds; starting from it would read those
    /// messages a second time.
    fn apply_restore_offsets(
        &self,
        restore: &mut HashMap<(String, i32), i64>,
        assigned_before: &mut HashSet<(String, i32)>,
        assignment: &mut TopicPartitionList,
    ) -> Option<TopicPartitionList> {
        let dataset = &self.dataset;
        let assigned: Vec<(String, i32)> = assignment
            .elements()
            .iter()
            .map(|e| (e.topic().to_string(), e.partition()))
            .collect();
        let mut restored = TopicPartitionList::new();
        for (topic, partition) in assigned {
            if !assigned_before.insert((topic.clone(), partition)) {
                continue;
            }
            let Some(offset) = restore.remove(&(topic.clone(), partition)) else {
                if let Err(e) =
                    assignment.set_partition_offset(&topic, partition, Offset::Beginning)
                {
                    tracing::error!(
                        "Failed to start dataset '{dataset}' at the beginning of Kafka topic '{topic}' partition {partition}, which its acceleration holds no offset for, so it starts at the consumer group's committed offset and may not load the messages before it. Restart Spice to retry. See: https://spiceai.org/docs/components/data-connectors/kafka. Cause: {e}"
                    );
                }
                continue;
            };
            match assignment
                .set_partition_offset(&topic, partition, Offset::Offset(offset))
                .and_then(|()| {
                    restored.add_partition_offset(&topic, partition, Offset::Offset(offset))
                }) {
                Ok(()) => {
                    tracing::debug!(
                        "Resuming dataset '{dataset}' at Kafka topic '{topic}' partition {partition} offset {offset}, restored from its acceleration"
                    );
                }
                Err(e) => {
                    tracing::error!(
                        "Failed to resume dataset '{dataset}' at Kafka topic '{topic}' partition {partition} offset {offset}, so it starts at the consumer group's committed offset and may append messages its acceleration already holds a second time. Cause: {e}"
                    );
                }
            }
        }
        if restored.count() == 0 {
            return None;
        }
        tracing::info!(
            "Resuming dataset '{dataset}' from the Kafka offsets stored in its acceleration"
        );
        Some(restored)
    }
}

impl KafkaMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update_records_lag(&self, lag: u64) {
        self.records_lag.store(lag, Ordering::Relaxed);
    }

    pub fn update_records_consumed(&self, count: u64) {
        self.records_consumed.store(count, Ordering::Relaxed);
    }

    pub fn update_bytes_consumed(&self, bytes: u64) {
        self.bytes_consumed.store(bytes, Ordering::Relaxed);
    }
}

impl ClientContext for KafkaConsumerContext {
    fn error(&self, error: KafkaError, reason: &str) {
        // The consumer stream uses partition EOF to track catch-up.
        if matches!(error, KafkaError::Global(RDKafkaErrorCode::PartitionEOF)) {
            tracing::debug!(target: "rdkafka::client", "librdkafka: {error}: {reason}");
        } else {
            DefaultClientContext.error(error, reason);
        }
    }

    #[expect(clippy::cast_sign_loss)]
    fn stats(&self, statistics: rdkafka::Statistics) {
        // Calculate total consumer lag from all topic partitions
        let mut total_lag = 0u64;
        let mut has_valid_partitions = false;

        for topic in statistics.topics.values() {
            for partition in topic.partitions.values() {
                // Skip internal partitions (partition id -1), and only consider partitions with known lag (-1 means unknown)
                if partition.partition >= 0 && partition.consumer_lag >= 0 {
                    total_lag += partition.consumer_lag as u64;
                    has_valid_partitions = true;
                }
            }
        }

        // Update total lag only if we have valid partitions to avoid misleading data
        if has_valid_partitions {
            self.metrics.update_records_lag(total_lag);
        }

        self.metrics
            .update_records_consumed(statistics.rxmsgs as u64);
        self.metrics
            .update_bytes_consumed(statistics.rxmsg_bytes as u64);

        tracing::trace!(
            "Kafka metrics updated for consumer: {}, topics: {:?}, lag: {}, messages: {}, bytes: {}, brokers={:?}, consumer_group_state={:?}",
            statistics.name,
            statistics.topics.keys().collect::<Vec<_>>(),
            total_lag,
            statistics.rxmsgs,
            statistics.rxmsg_bytes,
            statistics
                .brokers
                .values()
                .map(|b| format!("{}:{}", b.name, b.state))
                .collect::<Vec<_>>(),
            statistics.cgrp.as_ref().map(|cgrp| &cgrp.state),
        );
    }
}

impl rdkafka::consumer::ConsumerContext for KafkaConsumerContext {
    /// The default rebalance, with the start offsets of the assigned partitions set
    /// before the assignment is applied (see [`KafkaConsumerContext::apply_start_offsets`]).
    fn rebalance(
        &self,
        base_consumer: &BaseConsumer<Self>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        let dataset = &self.dataset;
        let cooperative = matches!(
            base_consumer.rebalance_protocol(),
            RebalanceProtocol::Cooperative
        );
        let result = match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                let restored = self.apply_start_offsets(tpl);
                let assigned = if cooperative {
                    base_consumer.incremental_assign(tpl)
                } else {
                    base_consumer.assign(tpl)
                };
                // Bring the group's committed offsets up to the restored ones. A
                // partition assigned at an explicit offset never fetches its committed
                // offset, and librdkafka measures consumer lag from it, so without this
                // commit the partition's lag stays unknown until a new message is
                // committed.
                if let (Ok(()), Some(restored)) = (&assigned, restored)
                    && let Err(e) = base_consumer.commit(&restored, CommitMode::Async)
                {
                    tracing::error!(
                        "Failed to commit the Kafka offsets dataset '{dataset}' resumed from, so its consumer lag is not reported until a new message arrives. Cause: {e}"
                    );
                }
                assigned
            }
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                if cooperative {
                    base_consumer.incremental_unassign(tpl)
                } else {
                    base_consumer.unassign()
                }
            }
            _ => {
                let code: RDKafkaErrorCode = err.into();
                tracing::error!(
                    "Kafka consumer group rebalance failed for dataset '{dataset}': {code}"
                );
                if cooperative {
                    base_consumer.incremental_unassign(tpl)
                } else {
                    base_consumer.unassign()
                }
            }
        };
        if let Err(e) = result {
            tracing::warn!(
                "Failed to apply a Kafka consumer group rebalance for dataset '{dataset}', so it may not read the partitions it was assigned until the next rebalance. Cause: {e}"
            );
        }
    }
}

pub struct KafkaConsumer {
    group_id: String,
    consumer: StreamConsumer<KafkaConsumerContext>,
    metrics: Arc<KafkaMetrics>,
    /// The topic passed to [`KafkaConsumer::subscribe`] or
    /// [`KafkaConsumer::subscribe_on_read`].
    topic: OnceLock<String>,
    /// Set by [`KafkaConsumer::subscribe_on_read`] until the change stream
    /// subscribes.
    subscribe_pending: std::sync::atomic::AtomicBool,
    /// How many change streams read this consumer (see [`OpenChangeStream`]).
    open_change_streams: std::sync::atomic::AtomicUsize,
    /// How many acknowledgements of this consumer's messages have not ended (see
    /// [`PendingCommit`]).
    pending_commits: std::sync::atomic::AtomicUsize,
}

/// Held by each [`MessageBatchCommitter`], so that a closing consumer waits for the
/// acknowledgements that outlast its change streams.
struct PendingCommit(&'static KafkaConsumer);

impl PendingCommit {
    fn new(consumer: &'static KafkaConsumer) -> Self {
        consumer.pending_commits.fetch_add(1, Ordering::AcqRel);
        Self(consumer)
    }
}

impl Drop for PendingCommit {
    fn drop(&mut self) {
        self.0.pending_commits.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The consumers whose last change stream has ended and which may still be in their
/// group.
static ENDED_CONSUMERS: parking_lot::Mutex<Vec<&'static KafkaConsumer>> =
    parking_lot::Mutex::new(Vec::new());

/// How long a consumer waits for the one it replaces to leave the group.
const REPLACED_CONSUMER_CLOSE_TIMEOUT: Duration = Duration::from_secs(10);

/// Held by each change stream of a consumer. A consumer that is read by a change stream
/// is never dropped, which is what would otherwise make it leave its group, so once its
/// last stream has ended it leaves, after the last commit, when another consumer replaces
/// it ([`KafkaConsumer::close_replaced`]) or the runtime shuts down.
struct OpenChangeStream(&'static KafkaConsumer);

impl OpenChangeStream {
    /// In place of the number of open streams, once the consumer closes: a stream opened
    /// later would wait forever for messages, so it is refused.
    const CLOSED: usize = usize::MAX;

    fn new(consumer: &'static KafkaConsumer) -> Result<Self> {
        consumer
            .open_change_streams
            .try_update(Ordering::AcqRel, Ordering::Acquire, |open| {
                (open != Self::CLOSED).then(|| open + 1)
            })
            .map(|_| Self(consumer))
            .map_err(|_| Error::UnableToSubscribeToTopic {
                topic: consumer.topic.get().cloned().unwrap_or_default(),
                source: KafkaError::Subscription(format!(
                    "this instance has left consumer group '{}' because it is shutting down",
                    consumer.group_id
                )),
            })
    }
}

impl Drop for OpenChangeStream {
    fn drop(&mut self) {
        if self.0.open_change_streams.fetch_sub(1, Ordering::AcqRel) == 1 {
            let consumer = self.0;
            let mut ended = ENDED_CONSUMERS.lock();
            if !ended.iter().any(|other| std::ptr::eq(*other, consumer)) {
                ended.push(consumer);
            }
            drop(ended);
            cdc::close_at_shutdown(move || consumer.try_close());
        }
    }
}

/// How a polled offset relates to the current backward-scan window end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WindowCollectAction {
    /// Offset is past the window; stop collecting.
    StopBeforePush,
    /// Offset is inside the window; keep collecting.
    Push,
    /// Offset is the window end; push and stop collecting.
    PushAndStop,
}

#[must_use]
fn window_collect_action(offset: i64, window_end: i64) -> WindowCollectAction {
    match offset.cmp(&window_end) {
        std::cmp::Ordering::Greater => WindowCollectAction::StopBeforePush,
        std::cmp::Ordering::Equal => WindowCollectAction::PushAndStop,
        std::cmp::Ordering::Less => WindowCollectAction::Push,
    }
}

/// Whether a burst read finished the `[fetch_start, window_end]` segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BurstScanContinuation {
    /// No messages were returned for the assigned segment.
    NoMessages,
    /// All offsets through `window_end` in this segment were consumed.
    SegmentComplete,
    /// Poll stopped before `window_end`; resume assigning at this offset.
    ResumeFrom(i64),
}

#[must_use]
fn burst_scan_continuation(last_offset: Option<i64>, window_end: i64) -> BurstScanContinuation {
    match last_offset {
        None => BurstScanContinuation::NoMessages,
        Some(last) if last >= window_end => BurstScanContinuation::SegmentComplete,
        Some(last) => BurstScanContinuation::ResumeFrom(last.saturating_add(1)),
    }
}

#[must_use]
fn kafka_record_timestamp(timestamp: Timestamp) -> i64 {
    match timestamp {
        Timestamp::CreateTime(ts) | Timestamp::LogAppendTime(ts) => ts,
        // Prefer any timestamped record over unknown timestamps when comparing candidates.
        Timestamp::NotAvailable => i64::MIN,
    }
}

fn merge_latest_by_timestamp<K, V>(
    best: Option<(Option<K>, V, i64)>,
    candidate: (Option<K>, V, i64),
) -> Option<(Option<K>, V, i64)> {
    let (key, value, timestamp) = candidate;
    match &best {
        Some((_, _, best_ts)) if timestamp <= *best_ts => best,
        _ => Some((key, value, timestamp)),
    }
}

fn deserialize_kafka_json<K: DeserializeOwned, V: DeserializeOwned>(
    key: Option<&[u8]>,
    payload: &[u8],
    topic: &str,
    partition: i32,
    offset: i64,
) -> Result<(Option<K>, V)> {
    let key = match key {
        Some(key_bytes) => Some(serde_json::from_slice(key_bytes).context(
            UnableToDeserializeJsonMessageSnafu {
                topic,
                partition,
                offset,
            },
        )?),
        None => None,
    };
    let value = serde_json::from_slice(payload).context(UnableToDeserializeJsonMessageSnafu {
        topic,
        partition,
        offset,
    })?;
    Ok((key, value))
}

fn parse_non_tombstone_message<K: DeserializeOwned, V: DeserializeOwned>(
    msg: &rdkafka::message::OwnedMessage,
) -> Result<Option<(Option<K>, V, i64)>> {
    let Some(payload) = msg.payload() else {
        return Ok(None);
    };
    let (key, value) = deserialize_kafka_json(
        msg.key(),
        payload,
        msg.topic(),
        msg.partition(),
        msg.offset(),
    )?;
    Ok(Some((key, value, kafka_record_timestamp(msg.timestamp()))))
}

impl KafkaConsumer {
    /// Construct a consumer for an existing consumer group, restoring partition
    /// offsets from the sidecar before any rebalance can fire. Pass an empty
    /// slice for `restore_offsets` when there is nothing to restore.
    pub fn create_with_existing_group_id(
        dataset: &str,
        group_id: impl Into<String>,
        kafka_config: &KafkaConfig,
        restore_offsets: &[KafkaOffset],
    ) -> Result<Self> {
        Self::create(
            dataset,
            group_id.into(),
            kafka_config,
            StartOffsets::Restore {
                offsets: Self::restore_map(restore_offsets),
                assigned: HashSet::new(),
            },
            true,
        )
    }

    /// Construct a consumer for a dataset with no stored offsets. Each partition starts
    /// at the beginning of its topic, whatever the consumer group has committed, and
    /// after a later assignment resumes after the last offset this consumer stored.
    pub fn create_for_dataset(
        dataset: &str,
        group_id: Option<String>,
        kafka_config: &KafkaConfig,
    ) -> Result<Self> {
        Self::create(
            dataset,
            group_id.unwrap_or_else(|| Self::generate_group_id(dataset)),
            kafka_config,
            StartOffsets::Stored(HashMap::new()),
            true,
        )
    }

    /// Construct a consumer that samples a topic's messages (to infer a schema) without
    /// joining any consumer group, as [`KafkaConsumer::fetch_latest_message`] does: it
    /// is given its partitions by [`KafkaConsumer::assign_from_beginning`] rather than
    /// by subscribing, and it commits nothing. See [`Self::unjoined_group_id`] for the
    /// group it names.
    pub fn create_for_sampling(dataset: &str, kafka_config: &KafkaConfig) -> Result<Self> {
        Self::create(
            dataset,
            Self::unjoined_group_id(dataset, kafka_config),
            kafka_config,
            StartOffsets::Stored(HashMap::new()),
            true,
        )
    }

    /// Assign every partition of `topic` to `consumer`, each from its beginning,
    /// without joining a consumer group. For a consumer made by
    /// [`KafkaConsumer::create_for_sampling`].
    ///
    /// # Errors
    /// Returns an error if the topic's partitions cannot be listed within `timeout`, or
    /// the assignment fails.
    pub async fn assign_from_beginning(
        consumer: &Arc<Self>,
        topic: &str,
        timeout: Duration,
    ) -> Result<()> {
        // `fetch_metadata` is a synchronous librdkafka call that blocks for up to
        // `timeout`, so it runs on the blocking pool.
        let partitions = {
            let consumer = Arc::clone(consumer);
            let topic = topic.to_string();
            tokio::task::spawn_blocking(move || -> Result<Vec<i32>> {
                let metadata = consumer
                    .consumer
                    .fetch_metadata(Some(&topic), timeout)
                    .context(UnableToRestartTopicSnafu {
                        message: "Failed to fetch topic metadata".to_string(),
                    })?;
                let topic_metadata = metadata
                    .topics()
                    .iter()
                    .find(|t| t.name() == topic)
                    .context(MetadataTopicNotFoundSnafu {
                        topic: topic.clone(),
                    })?;
                // A topic the broker does not have comes back as an entry with an
                // error and no partitions. Assigning nothing would leave sampling
                // waiting for a message that never arrives, so it is an error.
                if let Some(error) = topic_metadata.error() {
                    return Err(Error::UnableToSubscribeToTopic {
                        topic: topic.clone(),
                        source: KafkaError::MetadataFetch(error.into()),
                    });
                }
                let partitions: Vec<i32> = topic_metadata
                    .partitions()
                    .iter()
                    .map(MetadataPartition::id)
                    .collect();
                ensure!(
                    !partitions.is_empty(),
                    MetadataTopicNotFoundSnafu {
                        topic: topic.clone(),
                    }
                );
                Ok(partitions)
            })
            .await
            .context(TaskJoinSnafu)??
        };
        let mut assignment = TopicPartitionList::new();
        for partition in partitions {
            assignment
                .add_partition_offset(topic, partition, Offset::Beginning)
                .context(UnableToRestartTopicSnafu {
                    message: format!("Failed to configure partition {partition}"),
                })?;
        }
        consumer
            .consumer
            .assign(&assignment)
            .context(UnableToSubscribeToTopicSnafu { topic })?;
        let _ = consumer.topic.set(topic.to_string());
        Ok(())
    }

    #[must_use]
    pub fn group_id(&self) -> &str {
        &self.group_id
    }

    /// Subscribe to `topic`. A consumer reads one topic, so only the first call's
    /// topic is the one [`KafkaConsumer::catch_up`] measures.
    pub fn subscribe(&self, topic: &str) -> Result<()> {
        self.consumer
            .subscribe(&[topic])
            .context(UnableToSubscribeToTopicSnafu { topic })?;
        let _ = self.topic.set(topic.to_string());
        Ok(())
    }

    /// Subscribe to `topic` when the change stream first reads it, rather than now.
    ///
    /// Subscribing joins the consumer group, and a member that never polls holds
    /// the partitions it is assigned and stalls every rebalance of the group
    /// until `max.poll.interval.ms` expels it. An instance that registers a
    /// dataset but does not consume it (a replica of a shared acceleration)
    /// must therefore not join the group: only the instance that reads the
    /// change stream does.
    pub fn subscribe_on_read(&self, topic: &str) {
        let _ = self.topic.set(topic.to_string());
        self.subscribe_pending
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Subscribe to the topic named by [`KafkaConsumer::subscribe_on_read`], if
    /// the consumer has not subscribed yet.
    fn subscribe_if_pending(&self) -> Result<()> {
        if !self
            .subscribe_pending
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Ok(());
        }
        let Some(topic) = self.topic.get() else {
            return Ok(());
        };
        let subscribed = self
            .consumer
            .subscribe(&[topic])
            .context(UnableToSubscribeToTopicSnafu { topic });
        if subscribed.is_err() {
            // The next change stream subscribes again rather than read a
            // consumer that holds no assignment.
            self.subscribe_pending
                .store(true, std::sync::atomic::Ordering::Release);
        }
        subscribed
    }

    /// Has the consumer that read this dataset before, in the same group, leave the group.
    /// A dataset that reloads opens a new consumer, and the group gives it no partition
    /// while the one it replaces is a member, which nothing polls any more: only
    /// `max.poll.interval.ms` would expel it.
    async fn close_replaced(&self) {
        let replaced = || -> Vec<&'static Self> {
            ENDED_CONSUMERS
                .lock()
                .iter()
                .copied()
                .filter(|ended| {
                    !std::ptr::eq(*ended, self)
                        && ended.group_id == self.group_id
                        && ended.consumer.context().dataset == self.consumer.context().dataset
                })
                .collect()
        };
        // One that has not left when the wait ends is closed further by the next consumer.
        let closed = async {
            loop {
                let mut left = replaced();
                left.retain(|ended| ended.try_close());
                ENDED_CONSUMERS
                    .lock()
                    .retain(|ended| !left.iter().any(|left| std::ptr::eq(*left, *ended)));
                if replaced().is_empty() {
                    return;
                }
                tokio::time::sleep(cdc::CLOSE_STEP_INTERVAL).await;
            }
        };
        if tokio::time::timeout(REPLACED_CONSUMER_CLOSE_TIMEOUT, closed)
            .await
            .is_err()
        {
            tracing::warn!(
                "Dataset '{}' reads its Kafka topic again only once the broker has removed its previous consumer from consumer group '{}', because that consumer could not leave the group within {} seconds. Check that the Kafka brokers are reachable.",
                self.consumer.context().dataset,
                self.group_id,
                REPLACED_CONSUMER_CLOSE_TIMEOUT.as_secs()
            );
        }
    }

    /// One step of leaving the consumer group: returns whether nothing is left to do. The
    /// consumer finishes its commits first, and reads nothing afterwards.
    ///
    /// The steps of [`BaseConsumer`]'s `Drop`, for a consumer that is still borrowed.
    fn try_close(&self) -> bool {
        use rdkafka::bindings::{
            rd_kafka_consumer_close_queue, rd_kafka_consumer_closed, rd_kafka_error_code,
            rd_kafka_error_destroy, rd_kafka_queue_destroy, rd_kafka_queue_get_consumer,
        };

        let client = self.consumer.client().native_ptr();
        match self.open_change_streams.load(Ordering::Acquire) {
            OpenChangeStream::CLOSED => {
                // SAFETY: `client` is valid for as long as `self`.
                if unsafe { rd_kafka_consumer_closed(client) } != 0 {
                    return true;
                }
                // Giving up the partitions takes a rebalance, which polling the stream
                // serves.
                let mut stream = self.consumer.stream();
                // A bounded number of messages it still holds are passed over per step.
                for _ in 0..1024 {
                    if futures::FutureExt::now_or_never(stream.next()).is_none() {
                        break;
                    }
                }
                return false;
            }
            0 if self.pending_commits.load(Ordering::Acquire) > 0 => return false,
            0 => {}
            // Opened since the stream whose end registered this. Its own end does so again.
            _ => return true,
        }
        if self
            .open_change_streams
            .compare_exchange(
                0,
                OpenChangeStream::CLOSED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return false;
        }

        // SAFETY: `client` is valid for as long as `self`. The queue reference and the
        // error, if there is one, are owned here and destroyed once each. A null queue is
        // refused by the close, and a null error reads as no error; destroying either does
        // nothing.
        let refused = unsafe {
            let queue = rd_kafka_queue_get_consumer(client);
            let error = rd_kafka_consumer_close_queue(client, queue);
            let code = rd_kafka_error_code(error);
            rd_kafka_error_destroy(error);
            if !queue.is_null() {
                rd_kafka_queue_destroy(queue);
            }
            code
        };
        if refused == RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR {
            return false;
        }
        // Not closed, so nothing waits for it to be.
        self.open_change_streams.store(0, Ordering::Release);
        tracing::debug!(
            "Failed to close the Kafka consumer of dataset '{}', so the broker removes it from consumer group '{}' only after its session timeout: {}",
            self.consumer.context().dataset,
            self.group_id,
            RDKafkaErrorCode::from(refused)
        );
        true
    }

    /// Receive a JSON message from the Kafka topic.
    ///
    /// Transient consumption errors (a refused connection, all brokers
    /// briefly down) are polled through. Once one has been seen, the wait for a
    /// message ends [`NEXT_MESSAGE_TRANSIENT_BUDGET`] after the call started and
    /// returns the last such error; until then it waits for a message as long
    /// as it takes.
    pub async fn next_json<K: DeserializeOwned, V: DeserializeOwned>(
        &self,
    ) -> Result<Option<KafkaMessage<'_, K, V>>> {
        self.next_json_within(NEXT_MESSAGE_TRANSIENT_BUDGET).await
    }

    async fn next_json_within<K: DeserializeOwned, V: DeserializeOwned>(
        &self,
        transient_budget: Duration,
    ) -> Result<Option<KafkaMessage<'_, K, V>>> {
        let deadline = tokio::time::Instant::now() + transient_budget;
        let mut stream = Box::pin(self.stream_json::<K, V>());
        let mut last_transient = None;
        loop {
            let next = match last_transient.take() {
                None => stream.next().await,
                Some(source) => match tokio::time::timeout_at(deadline, stream.next()).await {
                    Ok(next) => next,
                    Err(_elapsed) => return Err(Error::UnableToReceiveMessage { source }),
                },
            };
            match next {
                // Reaching the end of a partition is not a message; keep waiting.
                Some(Err(Error::UnableToReceiveMessage {
                    source: KafkaError::PartitionEOF(_),
                })) => {}
                Some(Err(Error::UnableToReceiveMessage { source }))
                    if is_transient_kafka_consumption_error(&source) =>
                {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(Error::UnableToReceiveMessage { source });
                    }
                    tracing::debug!(
                        "Transient Kafka error while waiting for a message, polling again: {source}"
                    );
                    tokio::time::sleep(TRANSIENT_POLL_BACKOFF).await;
                    last_transient = Some(source);
                }
                next => return next.transpose(),
            }
        }
    }

    /// Stream JSON messages from the Kafka topic.
    pub fn stream_json<K: DeserializeOwned, V: DeserializeOwned>(
        &self,
    ) -> impl Stream<Item = Result<KafkaMessage<'_, K, V>>> {
        self.consumer.stream().filter_map(move |msg| {
            let msg = match msg {
                Ok(msg) => msg,
                Err(e) => return Some(Err(Error::UnableToReceiveMessage { source: e })),
            };

            let topic = msg.topic().to_string();
            let partition = msg.partition();
            let offset = msg.offset();

            let key = match msg.key() {
                Some(key_bytes) => match serde_json::from_slice(key_bytes) {
                    Ok(key) => Some(key),
                    Err(e) => {
                        return Some(Err(Error::UnableToDeserializeJsonMessage {
                            topic,
                            partition,
                            offset,
                            source: e,
                        }));
                    }
                },
                None => None,
            };

            let payload = msg.payload()?;
            let value = match serde_json::from_slice(payload) {
                Ok(value) => value,
                Err(e) => {
                    return Some(Err(Error::UnableToDeserializeJsonMessage {
                        topic,
                        partition,
                        offset,
                        source: e,
                    }));
                }
            };

            Some(Ok(KafkaMessage::new(msg, key, value)))
        })
    }

    /// Stores `offset` as the last processed offset of a partition, to be committed by
    /// [`KafkaConsumer::commit_stored_offsets`].
    pub fn store_offset(&self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        self.consumer
            .store_offset(topic, partition, offset)
            .context(UnableToCommitMessageSnafu)?;
        self.consumer
            .context()
            .record_stored_offset(topic, partition, offset);
        Ok(())
    }

    pub fn commit_stored_offsets(&self) -> Result<()> {
        self.consumer
            .commit_consumer_state(CommitMode::Async)
            .context(UnableToCommitConsumerStateSnafu)
    }

    /// The offset each sidecar `(topic, partition)` resumes reading from.
    fn restore_map(offsets: &[KafkaOffset]) -> HashMap<(String, i32), i64> {
        offsets
            .iter()
            .map(|o| ((o.topic.clone(), o.partition), o.next_read_offset()))
            .collect()
    }

    pub fn restart_topic(&self, topic: &str) -> Result<()> {
        let mut assignment = self
            .consumer
            .assignment()
            .context(UnableToRestartTopicSnafu {
                message: "Failed to get assignment".to_string(),
            })?;

        // Retrieve metadata for the topic to get the list of partitions
        let metadata = self
            .consumer
            .fetch_metadata(Some(topic), std::time::Duration::from_secs(1))
            .context(UnableToRestartTopicSnafu {
                message: "Failed to fetch metadata".to_string(),
            })?;

        let topic_metadata = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .context(MetadataTopicNotFoundSnafu {
                topic: topic.to_string(),
            })?;

        // Assign each partition to start from the beginning
        for partition_metadata in topic_metadata.partitions() {
            tracing::debug!(
                "Resetting partition {} for topic {topic}",
                partition_metadata.id()
            );
            assignment
                .set_partition_offset(topic, partition_metadata.id(), Offset::Beginning)
                .context(UnableToRestartTopicSnafu {
                    message: "Failed to set partition in list".to_string(),
                })?;
            assignment = self
                .consumer
                .seek_partitions(assignment, std::time::Duration::from_secs(1))
                .context(UnableToRestartTopicSnafu {
                    message: "Failed to seek partitions".to_string(),
                })?;
        }

        self.consumer
            .store_offsets(&assignment)
            .context(UnableToRestartTopicSnafu {
                message: "Failed to commit".to_string(),
            })?;

        Ok(())
    }

    /// Returns `true` if the topic has any messages (high watermark > low watermark on any
    /// partition), `false` if every partition is empty, or an error if metadata cannot be
    /// fetched within `timeout`.
    ///
    /// Uses the existing authenticated consumer to avoid a new SASL handshake.
    ///
    /// # Errors
    /// Returns an error if topic metadata or watermarks cannot be fetched within `timeout`.
    pub fn topic_has_messages(&self, topic: &str, timeout: Duration) -> Result<bool> {
        let metadata = self.consumer.fetch_metadata(Some(topic), timeout).context(
            UnableToRestartTopicSnafu {
                message: "Failed to fetch topic metadata".to_string(),
            },
        )?;

        let topic_metadata = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .context(MetadataTopicNotFoundSnafu {
                topic: topic.to_string(),
            })?;

        for partition in topic_metadata.partitions() {
            let (low, high) = self
                .consumer
                .fetch_watermarks(topic, partition.id(), timeout)
                .context(UnableToRestartTopicSnafu {
                    message: format!(
                        "Failed to fetch watermarks for partition {}",
                        partition.id()
                    ),
                })?;
            if high > low {
                return Ok(true);
            }
        }

        Ok(false)
    }

    /// The high watermark of each partition of `topic` that holds a message. A topic
    /// the broker does not know has none.
    fn fetch_end_offsets(&self, topic: &str, timeout: Duration) -> Result<HashMap<i32, i64>> {
        let metadata = self
            .consumer
            .fetch_metadata(Some(topic), timeout)
            .context(UnableToReadEndOffsetsSnafu { topic })?;
        let Some(topic_metadata) = metadata.topics().iter().find(|t| t.name() == topic) else {
            return Ok(HashMap::new());
        };
        if let Some(err) = topic_metadata.error() {
            let code = RDKafkaErrorCode::from(err);
            if code == RDKafkaErrorCode::UnknownTopicOrPartition {
                return Ok(HashMap::new());
            }
            return Err(Error::UnableToReadEndOffsets {
                topic: topic.to_string(),
                source: KafkaError::MetadataFetch(code),
            });
        }
        let mut end_offsets = HashMap::new();
        for partition in topic_metadata.partitions() {
            let (low, high) = self
                .consumer
                .fetch_watermarks(topic, partition.id(), timeout)
                .context(UnableToReadEndOffsetsSnafu { topic })?;
            if high > low {
                end_offsets.insert(partition.id(), high);
            }
        }
        Ok(end_offsets)
    }

    /// What this consumer must read before its dataset is ready: every message on its
    /// topic now. Retries until the broker answers, so a dataset whose topic cannot be
    /// measured stays not ready rather than reporting ready early.
    async fn catch_up(&'static self) -> CatchUp {
        let Some(topic) = self.topic.get() else {
            return CatchUp::new(HashMap::new());
        };
        let dataset = &self.consumer.context().dataset;
        let mut backoff = Duration::from_secs(1);
        loop {
            let read = match tokio::task::spawn_blocking(move || {
                self.fetch_end_offsets(topic, END_OFFSETS_TIMEOUT)
            })
            .await
            {
                Ok(read) => read,
                Err(source) => Err(Error::TaskJoin { source }),
            };
            match read {
                Ok(end_offsets) => return CatchUp::new(end_offsets),
                Err(e) => tracing::warn!(
                    "Failed to read the end offsets of Kafka topic '{topic}', so dataset '{dataset}' stays not ready until they are read; retrying in {backoff:?}. Cause: {e}"
                ),
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(END_OFFSETS_MAX_BACKOFF);
        }
    }

    #[must_use]
    pub fn metrics(&self) -> &Arc<KafkaMetrics> {
        &self.metrics
    }

    /// `report_partition_end` turns on librdkafka's end-of-partition events
    /// (`enable.partition.eof`), which [`CatchUp`] needs and every reader of the
    /// consumer's stream must then skip or handle.
    fn create(
        dataset: &str,
        group_id: String,
        kafka_config: &KafkaConfig,
        start_offsets: StartOffsets,
        report_partition_end: bool,
    ) -> Result<Self> {
        tracing::debug!("Using kafka group_id: {}", group_id);

        let (_, version) = get_rdkafka_version();
        tracing::debug!("rd_kafka_version: {}", version);

        let mut config = ClientConfig::new();
        config
            .set("group.id", group_id.clone())
            .set("bootstrap.servers", &kafka_config.brokers)
            // Explicit statistics emission interval configuration (1s is the default)
            .set("statistics.interval.ms", "1000")
            .set("retry.backoff.ms", "1000")
            .set("retry.backoff.max.ms", "30000")
            .set("reconnect.backoff.ms", "1000")
            .set("reconnect.backoff.max.ms", "30000")
            .set("debug", "broker,cgrp,fetch")
            // For new consumer groups, start reading at the beginning of the topic
            .set("auto.offset.reset", "smallest")
            // Commit offsets only after Spice has written the batch and persisted the sidecar cursor.
            .set("enable.auto.commit", "false")
            // Don't automatically store offsets the library provides to us - we will store them after processing explicitly
            // This is what gives us the "at least once" semantics
            .set("enable.auto.offset.store", "false")
            .set(
                "enable.partition.eof",
                if report_partition_end {
                    "true"
                } else {
                    "false"
                },
            )
            .set("security.protocol", &kafka_config.security_protocol);

        if kafka_config.security_protocol.to_lowercase() != "plaintext" {
            config.set("sasl.mechanism", &kafka_config.sasl_mechanism);
        }

        if let Some(sasl_username) = &kafka_config.sasl_username {
            config.set("sasl.username", sasl_username);
        }
        if let Some(sasl_password) = &kafka_config.sasl_password {
            config.set("sasl.password", sasl_password);
        }
        if let Some(ssl_ca_location) = &kafka_config.ssl_ca_location {
            config.set("ssl.ca.location", ssl_ca_location);
        }
        if let Some(ssl_certificate_location) = &kafka_config.ssl_certificate_location {
            config.set("ssl.certificate.location", ssl_certificate_location);
        }
        if let Some(ssl_key_location) = &kafka_config.ssl_key_location {
            config.set("ssl.key.location", ssl_key_location);
        }
        if let Some(ssl_key_password) = &kafka_config.ssl_key_password {
            config.set("ssl.key.password", ssl_key_password);
        }
        if kafka_config.enable_ssl_certificate_verification {
            config.set("enable.ssl.certificate.verification", "true");
        } else {
            config.set("enable.ssl.certificate.verification", "false");
        }
        config.set(
            "ssl.endpoint.identification.algorithm",
            kafka_config
                .ssl_endpoint_identification_algorithm
                .to_string(),
        );

        let metrics = kafka_config
            .metrics_store
            .clone()
            .unwrap_or(Arc::new(KafkaMetrics::new()));

        let consumer: StreamConsumer<KafkaConsumerContext> = config
            .set_log_level(RDKafkaLogLevel::Debug)
            .create_with_context(KafkaConsumerContext::new(
                Arc::clone(&metrics),
                dataset.to_string(),
                start_offsets,
            ))
            .context(UnableToCreateConsumerSnafu)?;

        Ok(Self {
            group_id,
            consumer,
            metrics,
            topic: OnceLock::new(),
            subscribe_pending: std::sync::atomic::AtomicBool::new(false),
            open_change_streams: std::sync::atomic::AtomicUsize::new(0),
            pending_commits: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn assign_partition_for_peek(
        consumer: &StreamConsumer<KafkaConsumerContext>,
        topic: &str,
        partition_id: i32,
        offset: i64,
    ) -> Result<()> {
        let mut tpl = rdkafka::TopicPartitionList::new();
        tpl.add_partition_offset(topic, partition_id, Offset::Offset(offset))
            .context(UnableToRestartTopicSnafu {
                message: format!(
                    "Failed to configure partition offset for partition {partition_id}"
                ),
            })?;
        consumer.assign(&tpl).context(UnableToRestartTopicSnafu {
            message: format!("Failed to assign partition {partition_id}"),
        })
    }

    /// Poll messages after assigning to `fetch_start` until `window_end` is reached.
    async fn collect_burst_in_window(
        consumer: &StreamConsumer<KafkaConsumerContext>,
        topic: &str,
        partition_id: i32,
        window_end: i64,
        deadline: Instant,
    ) -> Result<Vec<rdkafka::message::OwnedMessage>> {
        let mut stream = Box::pin(consumer.stream());
        let mut burst = Vec::new();
        let window_limit = usize::try_from(TOMBSTONE_SCAN_WINDOW).unwrap_or(0);

        while burst.len() < window_limit {
            let poll_timeout = std::cmp::min(
                Duration::from_secs(5),
                deadline.saturating_duration_since(Instant::now()),
            );

            match tokio::time::timeout(poll_timeout, stream.next()).await {
                Ok(Some(Ok(msg))) => {
                    if msg.topic() != topic || msg.partition() != partition_id {
                        continue;
                    }

                    match window_collect_action(msg.offset(), window_end) {
                        WindowCollectAction::StopBeforePush => break,
                        WindowCollectAction::Push => burst.push(msg.detach()),
                        WindowCollectAction::PushAndStop => {
                            burst.push(msg.detach());
                            break;
                        }
                    }
                }
                Ok(Some(Err(e)))
                    if is_transient_kafka_consumption_error(&e) && Instant::now() < deadline =>
                {
                    tokio::time::sleep(TRANSIENT_POLL_BACKOFF).await;
                }
                Ok(Some(Err(e))) => {
                    return Err(Error::UnableToReceiveMessage { source: e });
                }
                Err(_) if Instant::now() < deadline => {}
                Ok(None) | Err(_) => break,
            }
        }

        Ok(burst)
    }

    async fn scan_partition_for_latest_non_tombstone<K: DeserializeOwned, V: DeserializeOwned>(
        consumer: &StreamConsumer<KafkaConsumerContext>,
        topic: &str,
        partition_id: i32,
        low: i64,
        high: i64,
        deadline: Instant,
    ) -> Result<Option<(Option<K>, V, i64)>> {
        let mut window_end = high.saturating_sub(1);

        while window_end >= low {
            if Instant::now() >= deadline {
                tracing::debug!(
                    "Schema peek timeout budget exhausted for partition {partition_id}"
                );
                break;
            }

            let window_start = std::cmp::max(low, window_end - TOMBSTONE_SCAN_WINDOW + 1);
            let mut fetch_start = window_start;
            let mut window_burst = Vec::new();

            while fetch_start <= window_end {
                if Instant::now() >= deadline {
                    break;
                }

                Self::assign_partition_for_peek(consumer, topic, partition_id, fetch_start)?;
                let segment = Self::collect_burst_in_window(
                    consumer,
                    topic,
                    partition_id,
                    window_end,
                    deadline,
                )
                .await?;

                let continuation = burst_scan_continuation(
                    segment.last().map(rdkafka::Message::offset),
                    window_end,
                );
                window_burst.extend(segment);

                match continuation {
                    BurstScanContinuation::ResumeFrom(next) => fetch_start = next,
                    BurstScanContinuation::SegmentComplete | BurstScanContinuation::NoMessages => {
                        break;
                    }
                }
            }

            for msg in window_burst.iter().rev() {
                if let Some(candidate) = parse_non_tombstone_message::<K, V>(msg)? {
                    return Ok(Some(candidate));
                }
            }

            if window_start <= low {
                break;
            }
            window_end = window_start.saturating_sub(1);
        }

        Ok(None)
    }

    /// Fetch the latest non-tombstone message from a Kafka topic without affecting
    /// any existing consumer group state.
    ///
    /// Creates a temporary consumer, inspects the latest available message on each
    /// partition (skipping tombstones by seeking backward), and returns the message
    /// with the newest record timestamp across all partitions.
    pub async fn fetch_latest_message<K: DeserializeOwned, V: DeserializeOwned>(
        dataset: &str,
        topic: &str,
        kafka_config: &KafkaConfig,
        timeout: Duration,
    ) -> Result<Option<(Option<K>, V)>> {
        let deadline = Instant::now() + timeout;
        let temp_group_id = Self::unjoined_group_id(dataset, kafka_config);
        let mut peek_config = kafka_config.clone();
        peek_config.metrics_store = None; // Avoid skewing real consumer metrics
        // `fetch_metadata`/`fetch_watermarks` are synchronous librdkafka calls
        // that block the calling thread for up to `remaining` (the schema-peek
        // budget, up to ~30s). Run them on the blocking pool so this
        // registration-time path doesn't stall the async runtime thread.
        let temp_consumer = Arc::new(Self::create(
            dataset,
            temp_group_id,
            &peek_config,
            StartOffsets::Restore {
                offsets: HashMap::new(),
                assigned: HashSet::new(),
            },
            false,
        )?);

        let remaining = deadline.saturating_duration_since(Instant::now());
        let partition_ids: Vec<i32> = {
            let temp_consumer = Arc::clone(&temp_consumer);
            let topic = topic.to_string();
            tokio::task::spawn_blocking(move || -> Result<Vec<i32>> {
                let metadata = temp_consumer
                    .consumer
                    .fetch_metadata(Some(&topic), remaining)
                    .context(UnableToRestartTopicSnafu {
                        message: "Failed to fetch topic metadata".to_string(),
                    })?;

                let topic_metadata = metadata
                    .topics()
                    .iter()
                    .find(|t| t.name() == topic)
                    .context(MetadataTopicNotFoundSnafu {
                        topic: topic.clone(),
                    })?;

                // `MetadataPartition` is not `Send` (it holds `*mut i32`), so
                // extract the ids inside the blocking task and return the owned
                // `Vec<i32>`.
                Ok(topic_metadata
                    .partitions()
                    .iter()
                    .map(MetadataPartition::id)
                    .collect())
            })
            .await
            .context(TaskJoinSnafu)??
        };

        let mut best_message: Option<(Option<K>, V, i64)> = None;

        for partition_id in partition_ids {
            if Instant::now() >= deadline {
                tracing::debug!("Schema peek timeout budget exhausted");
                break;
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            let (low, high) = {
                let temp_consumer = Arc::clone(&temp_consumer);
                let topic = topic.to_string();
                tokio::task::spawn_blocking(move || {
                    temp_consumer
                        .consumer
                        .fetch_watermarks(&topic, partition_id, remaining)
                        .context(UnableToRestartTopicSnafu {
                            message: format!(
                                "Failed to fetch watermarks for partition {partition_id}"
                            ),
                        })
                })
                .await
                .context(TaskJoinSnafu)??
            };

            if high <= low {
                continue;
            }

            if let Some(candidate) = Self::scan_partition_for_latest_non_tombstone::<K, V>(
                &temp_consumer.consumer,
                topic,
                partition_id,
                low,
                high,
                deadline,
            )
            .await?
            {
                best_message = merge_latest_by_timestamp(best_message, candidate);
            }

            // Reset manual assignment before scanning the next partition.
            if let Err(e) = temp_consumer.consumer.unassign() {
                tracing::debug!(
                    "Failed to unassign Kafka consumer after peeking partition {partition_id}: {e}"
                );
            }
        }

        Ok(best_message.map(|(k, v, _)| (k, v)))
    }

    /// The group a consumer that is assigned its partitions names in `group.id`.
    /// librdkafka looks up the coordinator of that group even though the consumer never
    /// joins it, and the broker refuses the lookup without permission on the group, so
    /// it is one the dataset needs permission on anyway.
    fn unjoined_group_id(dataset: &str, kafka_config: &KafkaConfig) -> String {
        kafka_config
            .consumer_group_id
            .clone()
            .unwrap_or_else(|| Self::generate_group_id(dataset))
    }

    fn generate_group_id(dataset: &str) -> String {
        format!("spice.ai-{dataset}-{}", uuid::Uuid::new_v4())
    }
}

pub struct KafkaMessage<'a, K, V> {
    msg: BorrowedMessage<'a>,
    key: Option<K>,
    value: V,
}

impl<'a, K, V> KafkaMessage<'a, K, V> {
    fn new(msg: BorrowedMessage<'a>, key: Option<K>, value: V) -> Self {
        Self { msg, key, value }
    }

    pub fn key(&self) -> Option<&K> {
        self.key.as_ref()
    }

    pub fn value(&self) -> &V {
        &self.value
    }

    pub fn topic(&self) -> &str {
        self.msg.topic()
    }

    pub fn partition(&self) -> i32 {
        self.msg.partition()
    }

    pub fn offset(&self) -> i64 {
        self.msg.offset()
    }
}

pub struct MessageBatchCommitter {
    consumer: &'static KafkaConsumer,
    offsets: Vec<KafkaOffset>,
    offset_commit_hook: Option<Arc<dyn KafkaOffsetCommitHook>>,
    _pending: PendingCommit,
}

impl MessageBatchCommitter {
    pub fn from_messages<K, V>(
        consumer: &'static KafkaConsumer,
        messages: &[KafkaMessage<'_, K, V>],
    ) -> Self {
        let offsets = max_kafka_offsets(
            messages
                .iter()
                .map(|msg| (msg.topic(), msg.partition(), msg.offset())),
        );

        Self {
            consumer,
            offsets,
            offset_commit_hook: None,
            _pending: PendingCommit::new(consumer),
        }
    }

    /// Build a committer from explicit topic/partition/offset positions.
    ///
    /// Used when a poll chunk mixed successfully decoded messages with events
    /// that were skipped: both sets must still be committed so a poison-pill
    /// offset is not re-read.
    #[must_use]
    pub fn from_offsets(
        consumer: &'static KafkaConsumer,
        positions: impl IntoIterator<Item = (String, i32, i64)>,
    ) -> Self {
        let owned: Vec<(String, i32, i64)> = positions.into_iter().collect();
        let offsets = max_kafka_offsets(owned.iter().map(|(t, p, o)| (t.as_str(), *p, *o)));

        Self {
            consumer,
            offsets,
            offset_commit_hook: None,
            _pending: PendingCommit::new(consumer),
        }
    }

    #[must_use]
    pub fn from_borrowed_messages(
        consumer: &'static KafkaConsumer,
        messages: &[BorrowedMessage<'_>],
    ) -> Self {
        let offsets = max_kafka_offsets(
            messages
                .iter()
                .map(|msg| (msg.topic(), msg.partition(), msg.offset())),
        );

        Self {
            consumer,
            offsets,
            offset_commit_hook: None,
            _pending: PendingCommit::new(consumer),
        }
    }

    #[must_use]
    pub fn with_offset_commit_hook(
        mut self,
        offset_commit_hook: Option<Arc<dyn KafkaOffsetCommitHook>>,
    ) -> Self {
        self.offset_commit_hook = offset_commit_hook;
        self
    }
}

#[async_trait]
impl CommitChange for MessageBatchCommitter {
    async fn commit(&self) -> Result<(), CommitError> {
        if let Some(offset_commit_hook) = &self.offset_commit_hook {
            offset_commit_hook.commit_offsets(&self.offsets).await?;
        }

        for offset in &self.offsets {
            self.consumer
                .store_offset(&offset.topic, offset.partition, offset.offset)
                .boxed()
                .map_err(|e| CommitError::UnableToCommitChange { source: e })?;
        }

        self.consumer
            .commit_stored_offsets()
            .boxed()
            .map_err(|e| CommitError::UnableToCommitChange { source: e })?;

        Ok(())
    }

    /// The offsets this batch acknowledges, saved by the dataset's offset hook
    /// only. [`Self::commit`] runs the hook again, which keeps the higher offset
    /// and so changes nothing, and then commits the offsets to Kafka.
    fn record_position(
        &self,
    ) -> Option<futures::future::BoxFuture<'static, Result<(), CommitError>>> {
        let hook = Arc::clone(self.offset_commit_hook.as_ref()?);
        let offsets = self.offsets.clone();
        Some(Box::pin(async move { hook.commit_offsets(&offsets).await }))
    }
}

pub struct Kafka {
    schema: SchemaRef,
    consumer: &'static KafkaConsumer,
    flatten_json: Option<String>,
    batching: (usize, Duration),
    offset_commit_hook: Option<Arc<dyn KafkaOffsetCommitHook>>,
}

impl std::fmt::Debug for Kafka {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Kafka")
            .field("schema", &self.schema)
            .field("consumer_group_id", &self.consumer.group_id())
            .field("flatten_json", &self.flatten_json)
            .finish_non_exhaustive()
    }
}

impl Kafka {
    #[must_use]
    pub fn new(schema: SchemaRef, consumer: KafkaConsumer) -> Self {
        Self {
            schema,
            consumer: Box::leak(Box::new(consumer)),
            flatten_json: None,
            batching: (10000, Duration::from_secs(1)),
            offset_commit_hook: None,
        }
    }

    #[must_use]
    pub fn with_flatten_json(mut self, flatten_json: Option<String>) -> Self {
        self.flatten_json = flatten_json;
        self
    }

    #[must_use]
    pub fn with_batching(mut self, batching: (usize, Duration)) -> Self {
        self.batching = batching;
        self
    }

    #[must_use]
    pub fn with_offset_commit_hook(
        mut self,
        offset_commit_hook: Arc<dyn KafkaOffsetCommitHook>,
    ) -> Self {
        self.offset_commit_hook = Some(offset_commit_hook);
        self
    }

    pub fn stream_changes(&self) -> ChangesStream {
        let schema = Arc::clone(&self.schema);
        let flatten_json = self.flatten_json.clone();
        let consumer = self.consumer;
        let offset_commit_hook = self.offset_commit_hook.clone();
        let batching = self.batching;
        changes_after_catch_up(consumer, Arc::clone(&self.schema), move |mut catch_up| {
            let signal_schema = Arc::clone(&schema);
            let push_envelopes = move |items: &mut Vec<Result<ChangeEnvelope, _>>,
                                       messages: &[BorrowedMessage<'static>],
                                       catch_up: &mut CatchUp| {
                let mut decoded = Vec::with_capacity(1);
                let refused = decode_runs(
                    messages,
                    &|run| messages_to_change_batch(run, flatten_json.as_ref(), &schema),
                    &mut decoded,
                );
                let last = decoded.len().saturating_sub(1);
                for (i, (run, change_batch)) in decoded.into_iter().enumerate() {
                    let committer = MessageBatchCommitter::from_borrowed_messages(consumer, run)
                        .with_offset_commit_hook(offset_commit_hook.clone());
                    // Every message here has been observed, so only the last envelope can
                    // say that the messages up to it are handed over.
                    let ready = i == last && catch_up.mark_ready();
                    items.push(Ok(ChangeEnvelope::new(
                        Box::new(committer),
                        change_batch,
                        ready,
                    )));
                }
                items.extend(refused.map(Err));
            };
            let chunks = consumer
                .consumer
                .stream()
                .chunks_timeout(batching.0, batching.1);
            // A batch can hold a consumption error between messages: a broker
            // reconnect reports one while the fetches after it already return
            // messages. The consumer's fetch position has moved past every message
            // in the batch, so each one is delivered here or never again; the error
            // goes out between the envelopes on either side of it, in order.
            futures::StreamExt::flat_map(chunks, move |msgs| {
                if msgs.is_empty() {
                    return futures::stream::iter(vec![Err(cdc::StreamError::Kafka(
                        Error::EmptyBatch,
                    ))]);
                }

                let mut items = Vec::new();
                let mut messages = Vec::new();
                for msg in msgs {
                    match msg {
                        Ok(msg) => {
                            catch_up.observe_message(msg.partition(), msg.offset());
                            messages.push(msg);
                        }
                        Err(KafkaError::PartitionEOF(partition)) => {
                            catch_up.observe_partition_end(partition);
                        }
                        Err(source) => {
                            if !messages.is_empty() {
                                push_envelopes(&mut items, &messages, &mut catch_up);
                                messages.clear();
                            }
                            items.push(Err(cdc::StreamError::Kafka(
                                Error::UnableToReceiveMessage { source },
                            )));
                        }
                    }
                }
                if !messages.is_empty() {
                    push_envelopes(&mut items, &messages, &mut catch_up);
                }
                items.extend(catch_up.ready_signal(&signal_schema));
                futures::stream::iter(items)
            })
        })
    }
}

/// Decodes `messages` into as few batches as it can, each with the messages it holds, in
/// order, and returns the first error. A batch decodes as a whole or not at all, so one that
/// fails is halved until the messages that cannot be decoded are on their own: the consumer
/// has read past every message, so one dropped with a neighbor's error is lost.
fn decode_runs<'m, M, T, E>(
    messages: &'m [M],
    decode: &impl Fn(&[M]) -> Result<T, E>,
    decoded: &mut Vec<(&'m [M], T)>,
) -> Option<E> {
    match decode(messages) {
        Ok(batch) => {
            decoded.push((messages, batch));
            None
        }
        Err(e) if messages.len() <= 1 => Some(e),
        Err(_) => {
            let (first, second) = messages.split_at(messages.len() / 2);
            let error = decode_runs(first, decode, decoded);
            let later_error = decode_runs(second, decode, decoded);
            error.or(later_error)
        }
    }
}

fn messages_to_change_batch(
    messages: &[BorrowedMessage<'_>],
    flatten_json: Option<&String>,
    schema: &Arc<Schema>,
) -> Result<ChangeBatch, cdc::StreamError> {
    let payloads = messages
        .iter()
        .map(message_payload)
        .collect::<Result<Vec<_>, _>>()?;

    if let Some(delimiter) = flatten_json {
        let values = payloads
            .into_iter()
            .zip(messages.iter())
            .map(|(payload, message)| {
                serde_json::from_slice::<Value>(payload).map_err(|e| {
                    cdc::StreamError::Kafka(Error::UnableToDeserializeJsonMessage {
                        topic: message.topic().to_string(),
                        partition: message.partition(),
                        offset: message.offset(),
                        source: e,
                    })
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        return values_to_change_batch(values.iter(), Some(delimiter), schema);
    }

    // Prefer raw payload bytes when flatten is unused (no Value round-trip).
    payloads_to_change_batch(&payloads, schema)
}

fn message_payload<'a>(message: &'a BorrowedMessage<'_>) -> Result<&'a [u8], cdc::StreamError> {
    message.payload().ok_or_else(|| {
        cdc::StreamError::Kafka(Error::MessageMissingPayload {
            topic: message.topic().to_string(),
            partition: message.partition(),
            offset: message.offset(),
        })
    })
}

/// Track max offset per partition for a message batch.
///
/// Single-topic batches (the common case for [`KafkaConsumer::subscribe`]) key
/// by partition only and allocate the topic `String` once. Multi-topic batches
/// intern each distinct topic `&str` once, allocating owned strings only when
/// building the final [`KafkaOffset`] list.
fn max_kafka_offsets<'a>(
    messages: impl IntoIterator<Item = (&'a str, i32, i64)>,
) -> Vec<KafkaOffset> {
    let messages: Vec<(&str, i32, i64)> = messages.into_iter().collect();
    if messages.is_empty() {
        return Vec::new();
    }

    let first_topic = messages[0].0;
    let single_topic = messages.iter().all(|(topic, _, _)| *topic == first_topic);

    if single_topic {
        let mut max_by_partition: HashMap<i32, i64> = HashMap::new();
        for (_, partition, offset) in &messages {
            max_by_partition
                .entry(*partition)
                .and_modify(|existing| {
                    if *offset > *existing {
                        *existing = *offset;
                    }
                })
                .or_insert(*offset);
        }
        let topic = first_topic.to_string();
        return max_by_partition
            .into_iter()
            .map(|(partition, offset)| KafkaOffset {
                topic: topic.clone(),
                partition,
                offset,
            })
            .collect();
    }

    let mut topic_names: Vec<&str> = Vec::new();
    let mut max_offsets: HashMap<(usize, i32), i64> = HashMap::new();
    for (topic, partition, offset) in &messages {
        let topic_idx = if let Some(idx) = topic_names.iter().position(|t| t == topic) {
            idx
        } else {
            topic_names.push(*topic);
            topic_names.len() - 1
        };
        max_offsets
            .entry((topic_idx, *partition))
            .and_modify(|existing| {
                if *offset > *existing {
                    *existing = *offset;
                }
            })
            .or_insert(*offset);
    }

    max_offsets
        .into_iter()
        .map(|((topic_idx, partition), offset)| KafkaOffset {
            topic: topic_names[topic_idx].to_string(),
            partition,
            offset,
        })
        .collect()
}

fn payloads_to_change_batch(
    payloads: &[&[u8]],
    schema: &Arc<Schema>,
) -> Result<ChangeBatch, cdc::StreamError> {
    // Fast path (no flatten): feed the raw JSON payload bytes straight to the
    // Arrow NDJSON reader, skipping the serde_json::Value tree + the
    // re-serialization round-trip that values_to_change_batch performs.
    // arrow-json accepts both newline-delimited and whitespace-separated JSON
    // values, so joining payloads with '\n' is safe even when a producer emits
    // pretty-printed (multi-line) objects.
    if payloads.is_empty() {
        return Err(cdc::StreamError::Arrow(
            "No Kafka message payload found in batch".to_string(),
        ));
    }

    let capacity = payloads
        .iter()
        .map(|p| p.len())
        .sum::<usize>()
        .saturating_add(payloads.len().saturating_sub(1));
    let mut joined = Vec::with_capacity(capacity);
    for (i, payload) in payloads.iter().enumerate() {
        if i > 0 {
            joined.push(b'\n');
        }
        joined.extend_from_slice(payload);
    }

    json_bytes_to_change_batch(&joined, schema)
}

fn values_to_change_batch<'a>(
    values: impl Iterator<Item = &'a Value>,
    flatten_json: Option<&String>,
    schema: &Arc<Schema>,
) -> Result<ChangeBatch, cdc::StreamError> {
    // Stream serialized values into one NDJSON buffer (no intermediate Vec + join).
    let (lower, upper) = values.size_hint();
    let estimate = upper.unwrap_or(lower);
    let mut json_str = String::with_capacity(estimate.saturating_mul(64));
    let mut count = 0usize;
    for value in values {
        if count > 0 {
            json_str.push('\n');
        }
        match flatten_json {
            Some(delimiter) => {
                let flattened = dataformat_json::flatten_json_obj(value, delimiter);
                let _ = write!(json_str, "{flattened}");
            }
            None => {
                let _ = write!(json_str, "{value}");
            }
        }
        count += 1;
    }

    if count == 0 {
        return Err(cdc::StreamError::Arrow(
            "No Kafka message payload found in batch".to_string(),
        ));
    }

    json_bytes_to_change_batch(json_str.as_bytes(), schema)
}

fn json_bytes_to_change_batch(
    json: &[u8],
    schema: &Arc<Schema>,
) -> Result<ChangeBatch, cdc::StreamError> {
    // Convert JSON string to Arrow record batches (ReaderBuilder handles NDJSON).
    // The reader produces batches of up to batch_size rows. Collect all and concatenate
    // to avoid silently dropping rows beyond the first batch.
    let reader = ReaderBuilder::new(Arc::clone(schema))
        .build(std::io::Cursor::new(json))
        .map_err(|e| cdc::StreamError::Arrow(redact_json_decode_error(&e)))?;

    let batches: Vec<_> = reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| cdc::StreamError::Arrow(redact_json_decode_error(&e)))?;

    if batches.is_empty() {
        return Err(cdc::StreamError::Arrow(
            "No record batch found in JSON message".to_string(),
        ));
    }

    let rb = arrow::compute::concat_batches(schema, &batches)
        .map_err(|e| cdc::StreamError::Arrow(e.to_string()))?;

    cdc::wrap_data_as_change_batch(schema, &rb)
        .map_err(|e| cdc::StreamError::SerdeJsonError(e.to_string()))
}

/// Describes a JSON-to-Arrow decode failure without the message values.
///
/// The Arrow JSON reader quotes the offending value (`failed to parse "<v>" as
/// Int64`, `expected { got <v>`) and passes value-carrying parse errors through
/// unchanged. Kafka payloads are source rows that can hold credentials, and
/// stream errors are logged verbatim, so only the field path and the kind of
/// failure are kept.
fn redact_json_decode_error(err: &arrow::error::ArrowError) -> String {
    use arrow::error::ArrowError;

    const NOT_SHOWN: &str = "the value is not shown";
    let message = match err {
        ArrowError::JsonError(message) => message,
        ArrowError::ParseError(_)
        | ArrowError::CastError(_)
        | ArrowError::ComputeError(_)
        | ArrowError::InvalidArgumentError(_) => {
            return format!(
                "Failed to decode a Kafka message: a value could not be converted to its column type ({NOT_SHOWN})"
            );
        }
        other => return other.to_string(),
    };

    let mut rest = message.as_str();
    let mut path = Vec::new();
    while let Some(after) = rest.strip_prefix("whilst decoding field '")
        && let Some(end) = after.find("': ")
    {
        path.push(&after[..end]);
        rest = &after[end + 3..];
    }

    let kind = if rest.starts_with("failed to parse") {
        format!("a value could not be parsed as the column's type ({NOT_SHOWN})")
    } else if let Some(expected) = rest
        .strip_prefix("expected ")
        .and_then(|r| r.split_once(" got "))
        .map(|(expected, _)| expected)
    {
        format!("expected {expected} but found a different JSON value ({NOT_SHOWN})")
    } else if path.is_empty() {
        // Structural reader errors (malformed JSON, schema mismatches) name
        // characters, fields or types, never a decoded value.
        return err.to_string();
    } else {
        format!("the value could not be decoded ({NOT_SHOWN})")
    };

    if path.is_empty() {
        format!("Failed to decode a Kafka message: {kind}")
    } else {
        format!(
            "Failed to decode field '{}' of a Kafka message: {kind}",
            path.join(".")
        )
    }
}

// Public wrappers for benchmarking the two JSON decode paths head-to-head.
#[cfg(feature = "bench")]
pub mod bench_wrappers {
    use super::{
        Arc, ChangeBatch, Error, Schema, Value, cdc, payloads_to_change_batch,
        values_to_change_batch,
    };

    /// Direct path (production): raw payload bytes -> Arrow NDJSON reader.
    pub fn decode_direct(
        payloads: &[&[u8]],
        schema: &Arc<Schema>,
    ) -> Result<ChangeBatch, cdc::StreamError> {
        payloads_to_change_batch(payloads, schema)
    }

    /// Legacy round-trip path: bytes -> serde_json::Value -> to_string() -> Arrow.
    pub fn decode_roundtrip(
        payloads: &[&[u8]],
        schema: &Arc<Schema>,
    ) -> Result<ChangeBatch, cdc::StreamError> {
        let values = payloads
            .iter()
            .map(|p| {
                serde_json::from_slice::<Value>(p).map_err(|e| {
                    cdc::StreamError::Kafka(Error::UnableToDeserializeJsonMessage {
                        topic: String::new(),
                        partition: 0,
                        offset: 0,
                        source: e,
                    })
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        values_to_change_batch(values.iter(), None, schema)
    }
}

#[async_trait]
impl TableProvider for Kafka {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(EmptyExec::new(project_schema(
            &self.schema,
            projection,
        )?)))
    }
}

/// Which partitions of a consumer's topic still hold messages that were there when
/// its changes stream started and have not been handed to the refresh task yet.
///
/// The end of a partition is its high watermark when the stream starts. A partition
/// is read once the stream hands over a message at or past its last offset, or once
/// librdkafka reports reaching the partition's end. The second covers a partition
/// with nothing left to deliver: one resumed at its end, or one whose last records
/// are tombstones or transaction markers that never become change rows. On a busy
/// topic the first ends the wait at the offsets captured at the start, however far
/// the producers have moved on since. librdkafka reports an end only after fetching
/// from where the consumer was last positioned, so on a consumer rewound before its
/// stream starts, a reported end can come before the stream but never before the
/// rewind: every message on the topic at the rewind is handed over first.
///
/// A message that fails to convert counts as read: the stream reports it as an
/// error, and waiting for it would keep the dataset not ready until a restart.
///
/// A dataset is ready once no partition is pending, carried by the envelope that
/// hands over the last pending message, or by a ready signal when nothing is left to
/// hand over. That is the [`cdc::ChangesStream`] readiness contract.
#[derive(Debug)]
pub(crate) struct CatchUp {
    /// The end offset of each partition not yet read.
    pending: HashMap<i32, i64>,
    /// Whether an envelope saying the dataset is ready has been sent.
    signalled: bool,
}

impl CatchUp {
    fn new(end_offsets: HashMap<i32, i64>) -> Self {
        Self {
            pending: end_offsets,
            signalled: false,
        }
    }

    /// Record that the message at `offset` on `partition` is being handed over.
    pub(crate) fn observe_message(&mut self, partition: i32, offset: i64) {
        if self
            .pending
            .get(&partition)
            .is_some_and(|end| offset.saturating_add(1) >= *end)
        {
            self.pending.remove(&partition);
        }
    }

    /// Record that librdkafka reached the end of `partition`, after every message
    /// on it before that point was handed over.
    pub(crate) fn observe_partition_end(&mut self, partition: i32) {
        self.pending.remove(&partition);
    }

    #[must_use]
    pub(crate) fn is_caught_up(&self) -> bool {
        self.pending.is_empty()
    }

    /// The readiness of an envelope about to be sent with the messages observed so
    /// far.
    pub(crate) fn mark_ready(&mut self) -> bool {
        let ready = self.is_caught_up();
        self.signalled |= ready;
        ready
    }

    /// A zero-row envelope saying the dataset is ready, when it is and no envelope has
    /// said so yet.
    pub(crate) fn ready_signal(
        &mut self,
        schema: &SchemaRef,
    ) -> Option<Result<ChangeEnvelope, cdc::StreamError>> {
        if self.signalled || !self.is_caught_up() {
            return None;
        }
        self.signalled = true;
        Some(cdc::build_ready_signal_envelope(schema).map_err(|e| {
            cdc::StreamError::Arrow(format!("failed to build Kafka ready-signal envelope: {e}"))
        }))
    }
}

/// Reads the end offsets of `consumer`'s topic, then streams what `changes` builds
/// from them, after a ready signal when the topic held nothing to read.
pub(crate) fn changes_after_catch_up<S>(
    consumer: &'static KafkaConsumer,
    schema: SchemaRef,
    changes: impl FnOnce(CatchUp) -> S + Send + 'static,
) -> ChangesStream
where
    S: Stream<Item = Result<ChangeEnvelope, cdc::StreamError>> + Send + 'static,
{
    Box::pin(futures::StreamExt::flatten(futures::stream::once(
        async move {
            consumer.close_replaced().await;
            // Only the instance that reads the change stream joins the consumer
            // group (see `KafkaConsumer::subscribe_on_read`).
            let opened = consumer
                .subscribe_if_pending()
                .and_then(|()| OpenChangeStream::new(consumer));
            let open = match opened {
                Ok(open) => open,
                Err(e) => {
                    return futures::StreamExt::boxed(futures::stream::iter([Err(
                        cdc::StreamError::Kafka(e),
                    )]));
                }
            };
            let mut catch_up = consumer.catch_up().await;
            let ready = catch_up.ready_signal(&schema);
            futures::StreamExt::boxed(futures::stream::iter(ready).chain(changes(catch_up)).map(
                move |change| {
                    let _held_until_the_stream_ends = &open;
                    change
                },
            ))
        },
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use serde_json::json;
    use std::sync::Arc;

    fn assignment(partitions: &[i32]) -> TopicPartitionList {
        let mut tpl = TopicPartitionList::new();
        for &partition in partitions {
            tpl.add_partition("t", partition);
        }
        tpl
    }

    fn offsets(tpl: &TopicPartitionList) -> Vec<(i32, Offset)> {
        tpl.elements()
            .iter()
            .map(|e| (e.partition(), e.offset()))
            .collect()
    }

    /// A partition this consumer has stored no offset for starts at the beginning,
    /// and one it has stored an offset for resumes after it, so a re-assignment
    /// neither skips messages nor re-reads the ones this run already processed.
    #[test]
    fn stored_offsets_set_start_of_reassigned_partitions() {
        let context = KafkaConsumerContext::new(
            Arc::new(KafkaMetrics::new()),
            "ds".to_string(),
            StartOffsets::Stored(HashMap::new()),
        );

        let mut first = assignment(&[0, 1]);
        assert!(context.apply_start_offsets(&mut first).is_none());
        assert_eq!(
            offsets(&first),
            vec![(0, Offset::Beginning), (1, Offset::Beginning)]
        );

        context.record_stored_offset("t", 0, 9);
        context.record_stored_offset("t", 0, 4);

        let mut second = assignment(&[0, 1]);
        assert!(context.apply_start_offsets(&mut second).is_none());
        assert_eq!(
            offsets(&second),
            vec![(0, Offset::Offset(10)), (1, Offset::Beginning)]
        );
    }

    /// A restored consumer starts each partition at its restored offset, and one it
    /// has no offset for at the beginning, whatever the group committed: another
    /// consumer of the group can have committed past what the acceleration holds. A
    /// re-assignment starts from the group-committed offset.
    #[test]
    fn restored_offsets_start_partitions_without_one_at_the_beginning() {
        let context = KafkaConsumerContext::new(
            Arc::new(KafkaMetrics::new()),
            "ds".to_string(),
            StartOffsets::Restore {
                offsets: HashMap::from([(("t".to_string(), 0), 5)]),
                assigned: HashSet::new(),
            },
        );

        let mut first = assignment(&[0, 1]);
        let restored = context
            .apply_start_offsets(&mut first)
            .expect("partition 0 resumes at its restored offset");
        assert_eq!(
            offsets(&first),
            vec![(0, Offset::Offset(5)), (1, Offset::Beginning)]
        );
        assert_eq!(offsets(&restored), vec![(0, Offset::Offset(5))]);

        let mut second = assignment(&[0, 1]);
        assert!(context.apply_start_offsets(&mut second).is_none());
        assert_eq!(
            offsets(&second),
            vec![(0, Offset::Invalid), (1, Offset::Invalid)]
        );

        let empty = KafkaConsumerContext::new(
            Arc::new(KafkaMetrics::new()),
            "ds".to_string(),
            StartOffsets::Restore {
                offsets: HashMap::new(),
                assigned: HashSet::new(),
            },
        );
        let mut only = assignment(&[0]);
        assert!(empty.apply_start_offsets(&mut only).is_none());
        assert_eq!(offsets(&only), vec![(0, Offset::Beginning)]);
    }

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    fn test_schema_with_nullable() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int64, true),
        ]))
    }

    #[test]
    fn test_single_message() {
        let schema = test_schema();
        let values = [json!({"id": 1, "name": "alice"})];

        let result = values_to_change_batch(values.iter(), None, &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(batch.record.num_rows(), 1);
    }

    #[test]
    fn test_multiple_messages() {
        let schema = test_schema();
        let values = [
            json!({"id": 1, "name": "alice"}),
            json!({"id": 2, "name": "bob"}),
            json!({"id": 3, "name": "charlie"}),
        ];

        let result = values_to_change_batch(values.iter(), None, &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(batch.record.num_rows(), 3);
    }

    #[test]
    fn test_payloads_to_change_batch_accepts_pretty_json_messages() {
        let schema = test_schema();
        let first = br#"{
            "id": 1,
            "name": "alice"
        }"#;
        let second = br#"{
            "id": 2,
            "name": "bob"
        }"#;

        let result = payloads_to_change_batch(&[first.as_slice(), second.as_slice()], &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(batch.record.num_rows(), 2);
    }

    #[test]
    fn test_empty_messages() {
        let schema = test_schema();
        let values: Vec<serde_json::Value> = vec![];

        let result = values_to_change_batch(values.iter(), None, &schema);

        match result {
            Err(cdc::StreamError::Arrow(msg)) => {
                assert!(
                    msg.contains("No Kafka message payload found"),
                    "unexpected error: {msg}"
                );
            }
            _ => panic!("Expected Arrow error"),
        }
    }

    #[test]
    fn decimal_precision_roundtrip_vs_direct() {
        use arrow::array::Decimal128Array;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amt", DataType::Decimal128(38, 18), false),
        ]));
        // 18 fractional digits → exact scaled i128 = 1234567890123456789
        let exact: i128 = 1_234_567_890_123_456_789;
        let raw_num = br#"{"id":1,"amt":1.234567890123456789}"#;
        let raw_str = br#"{"id":1,"amt":"1.234567890123456789"}"#;

        // ChangeBatch.record is [op, primary_keys, data:Struct{table fields}];
        // amt is field 1 of the nested data struct (col 2).
        let amt = |b: &ChangeBatch| -> i128 {
            b.record
                .column(2)
                .as_any()
                .downcast_ref::<arrow::array::StructArray>()
                .expect("data struct")
                .column(1)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("decimal col")
                .value(0)
        };

        // direct (this PR's fast path), number form
        let direct_num =
            payloads_to_change_batch(&[raw_num.as_slice()], &schema).expect("direct num");
        // current round-trip path, number form
        let v_num = serde_json::from_slice::<Value>(raw_num).expect("parse num");
        let rt_num = values_to_change_batch([v_num].iter(), None, &schema).expect("roundtrip num");
        // direct, string form (decimal-as-string control)
        let direct_str =
            payloads_to_change_batch(&[raw_str.as_slice()], &schema).expect("direct str");

        eprintln!("[decimal-precision] exact          = {exact}");
        eprintln!("[decimal-precision] direct(num)     = {}", amt(&direct_num));
        eprintln!("[decimal-precision] roundtrip(num)  = {}", amt(&rt_num));
        eprintln!("[decimal-precision] direct(str)     = {}", amt(&direct_str));

        // The direct byte path preserves full Decimal128 precision for both
        // number- and string-form JSON.
        assert_eq!(amt(&direct_num), exact, "direct number-form must be exact");
        assert_eq!(amt(&direct_str), exact, "direct string-form must be exact");
        // The old serde_json::Value -> to_string() round-trip widens the number
        // to f64 first and is therefore lossy beyond ~16 significant digits.
        assert_ne!(
            amt(&rt_num),
            exact,
            "round-trip via serde_json::Value is lossy through f64"
        );
    }

    #[test]
    fn test_with_null_fields() {
        let schema = test_schema_with_nullable();
        let values = [
            json!({"id": 1, "name": "alice", "age": 30}),
            json!({"id": 2, "name": null, "age": null}),
            json!({"id": 3, "name": "charlie", "age": 25}),
        ];

        let result = values_to_change_batch(values.iter(), None, &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(batch.record.num_rows(), 3);
    }

    #[test]
    fn test_with_flatten_json() {
        // Schema expects flattened field names
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("address_city", DataType::Utf8, false),
            Field::new("address_zip", DataType::Utf8, false),
        ]));

        let values = [
            json!({"id": 1, "address": {"city": "NYC", "zip": "10001"}}),
            json!({"id": 2, "address": {"city": "LA", "zip": "90001"}}),
        ];

        let result = values_to_change_batch(values.iter(), Some(&"_".to_string()), &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(batch.record.num_rows(), 2);
    }

    #[test]
    fn test_schema_mismatch_returns_error() {
        let schema = test_schema(); // expects id (Int64), name (Utf8)
        let values = [json!({"wrong_field": "value"})];
        // A message without the non-nullable `id` column must be refused, never ingested with a
        // NULL key. Production decodes the raw payload unless `flatten_json` is set, so both
        // decode paths must refuse it, naming the column.
        let expected = "Json error: Encountered unmasked nulls in non-nullable StructArray child: Field { \"id\": Int64 }";

        let err = values_to_change_batch(values.iter(), None, &schema)
            .expect_err("a message missing the non-nullable `id` must be refused");
        assert!(
            matches!(&err, cdc::StreamError::Arrow(message) if message == expected),
            "value decode path returned an unexpected error: {err:?}"
        );

        let payload = values[0].to_string();
        let err = payloads_to_change_batch(&[payload.as_bytes()], &schema)
            .expect_err("a message missing the non-nullable `id` must be refused");
        assert!(
            matches!(&err, cdc::StreamError::Arrow(message) if message == expected),
            "payload decode path returned an unexpected error: {err:?}"
        );
    }

    /// A message whose value does not match its column must not put the value
    /// in the error: payloads are source rows that can hold credentials, and
    /// stream errors are logged verbatim. The field name must still appear.
    #[test]
    fn decode_errors_never_show_message_values() {
        const FAKE_SECRET: &str = "FAKE-api-key-do-not-log-0000";
        let schema = test_schema(); // id Int64, name Utf8
        let cases = [
            json!({"id": FAKE_SECRET, "name": "app"}),
            json!({"id": 1, "name": {"api_key": FAKE_SECRET}}),
            json!({"id": [FAKE_SECRET], "name": "app"}),
        ];
        for value in cases {
            let payload = value.to_string();
            for err in [
                values_to_change_batch(std::iter::once(&value), None, &schema)
                    .expect_err("a mistyped value must be refused"),
                payloads_to_change_batch(&[payload.as_bytes()], &schema)
                    .expect_err("a mistyped value must be refused"),
            ] {
                for rendered in [err.to_string(), format!("{err:?}")] {
                    assert!(!rendered.contains(FAKE_SECRET), "value leaked: {rendered}");
                    assert!(
                        rendered.contains("field 'id'") || rendered.contains("field 'name'"),
                        "the field must be named: {rendered}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_change_batch_has_correct_structure() {
        let schema = test_schema();
        let values = [
            json!({"id": 1, "name": "alice"}),
            json!({"id": 2, "name": "bob"}),
        ];

        let batch = values_to_change_batch(values.iter(), None, &schema).expect("batch");

        // ChangeBatch should have: op, primary_keys, data columns
        let record_batch = batch.record;
        assert_eq!(record_batch.num_columns(), 3);

        // Check op column has "c" for all rows
        let op_col = record_batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("array");
        assert_eq!(op_col.value(0), "c");
        assert_eq!(op_col.value(1), "c");
    }

    #[test]
    fn test_large_batch() {
        let schema = test_schema();
        let values: Vec<Value> = (0..1000)
            .map(|i| json!({"id": i, "name": format!("user_{}", i)}))
            .collect();

        let result = values_to_change_batch(values.iter(), None, &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(batch.record.num_rows(), 1000);
    }

    /// Verifies that batches larger than the Arrow JSON reader's default batch size
    /// (1024 rows) are fully preserved. Before the fix, `.next()` only returned the
    /// first 1024-row batch and silently dropped the rest.
    #[test]
    fn test_batch_exceeding_default_reader_size() {
        let schema = test_schema();
        let values: Vec<Value> = (0..3000)
            .map(|i| json!({"id": i, "name": format!("user_{}", i)}))
            .collect();

        let result = values_to_change_batch(values.iter(), None, &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(
            batch.record.num_rows(),
            3000,
            "All 3000 rows should be preserved (was previously capped at 1024)"
        );
    }

    /// Verifies that exactly 1024 rows works (boundary of the default batch size).
    #[test]
    fn test_batch_at_default_reader_boundary() {
        let schema = test_schema();
        let values: Vec<Value> = (0..1024)
            .map(|i| json!({"id": i, "name": format!("user_{}", i)}))
            .collect();

        let result = values_to_change_batch(values.iter(), None, &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(batch.record.num_rows(), 1024);
    }

    /// Verifies that 1025 rows (one over the boundary) are all preserved.
    #[test]
    fn test_batch_one_over_default_reader_boundary() {
        let schema = test_schema();
        let values: Vec<Value> = (0..1025)
            .map(|i| json!({"id": i, "name": format!("user_{}", i)}))
            .collect();

        let result = values_to_change_batch(values.iter(), None, &schema);

        assert!(result.is_ok());
        let batch = result.expect("batch");
        assert_eq!(
            batch.record.num_rows(),
            1025,
            "1025 rows should not be truncated to 1024"
        );
    }

    #[test]
    fn window_collect_action_orders_offsets() {
        assert_eq!(
            window_collect_action(12, 10),
            WindowCollectAction::StopBeforePush
        );
        assert_eq!(window_collect_action(9, 10), WindowCollectAction::Push);
        assert_eq!(
            window_collect_action(10, 10),
            WindowCollectAction::PushAndStop
        );
    }

    #[test]
    fn burst_scan_continuation_handles_partial_and_complete_segments() {
        assert_eq!(
            burst_scan_continuation(None, 100),
            BurstScanContinuation::NoMessages
        );
        assert_eq!(
            burst_scan_continuation(Some(80), 100),
            BurstScanContinuation::ResumeFrom(81)
        );
        assert_eq!(
            burst_scan_continuation(Some(100), 100),
            BurstScanContinuation::SegmentComplete
        );
        assert_eq!(
            burst_scan_continuation(Some(150), 100),
            BurstScanContinuation::SegmentComplete
        );
    }

    #[test]
    fn kafka_record_timestamp_prefers_real_timestamps_over_not_available() {
        assert_eq!(
            kafka_record_timestamp(Timestamp::CreateTime(1_700_000_000_000)),
            1_700_000_000_000
        );
        assert_eq!(kafka_record_timestamp(Timestamp::NotAvailable), i64::MIN);
    }

    #[test]
    fn merge_latest_by_timestamp_keeps_newest_record() {
        let older =
            merge_latest_by_timestamp(None, (Some("k1".to_string()), json!({"v": 1}), 1_000))
                .expect("first candidate");
        assert_eq!(older.2, 1_000);

        let newer = merge_latest_by_timestamp(Some(older), (None, json!({"v": 2}), 2_000))
            .expect("newer candidate");
        assert_eq!(newer.1, json!({"v": 2}));

        let unchanged = merge_latest_by_timestamp(Some(newer), (None, json!({"v": 3}), 1_500))
            .expect("older candidate ignored");
        assert_eq!(unchanged.1, json!({"v": 2}));
    }

    #[test]
    fn deserialize_kafka_json_parses_key_and_value() {
        let (key, value): (Option<String>, serde_json::Value) =
            deserialize_kafka_json(Some(br#""pk""#), br#"{"id":1}"#, "t", 0, 1)
                .expect("deserialize");
        assert_eq!(key.as_deref(), Some("pk"));
        assert_eq!(value, json!({"id": 1}));

        let (no_key, value): (Option<String>, serde_json::Value) =
            deserialize_kafka_json(None, br#"{"id":2}"#, "t", 0, 2).expect("deserialize");
        assert!(no_key.is_none());
        assert_eq!(value, json!({"id": 2}));
    }

    #[test]
    fn deserialize_kafka_json_rejects_invalid_payload() {
        let err = deserialize_kafka_json::<String, serde_json::Value>(
            None,
            b"s3cr3t-token-value not json",
            "t",
            0,
            7,
        )
        .expect_err("invalid json");
        assert!(matches!(
            err,
            Error::UnableToDeserializeJsonMessage {
                ref topic,
                partition: 0,
                offset: 7,
                ..
            } if topic == "t"
        ));
        let displayed = err.to_string();
        assert!(
            !displayed.contains("s3cr3t-token-value"),
            "deserialize error must not include the payload, got: {displayed}"
        );
        assert!(displayed.contains("topic 't'"));
        assert!(displayed.contains("partition 0"));
        assert!(displayed.contains("offset 7"));
    }

    /// A one-broker mock cluster holding one message on topic `t`, with the
    /// broker taken down, and a consumer subscribed to `t` that has not yet
    /// connected.
    fn consumer_of_a_downed_broker() -> (
        rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        KafkaConsumer,
    ) {
        let cluster = cluster_holding_one_message();
        cluster.broker_down(-1).expect("take broker down");
        let consumer = consumer_subscribed_to_t(&cluster);
        (cluster, consumer)
    }

    /// A one-broker mock cluster holding one message, `{"id": 1}`, on topic `t`.
    fn cluster_holding_one_message()
    -> rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext> {
        cluster_holding(r#"{"id": 1}"#)
    }

    /// A one-broker mock cluster holding one message, `payload`, on topic `t`.
    fn cluster_holding(
        payload: &str,
    ) -> rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext> {
        cluster_holding_payloads(&[payload])
    }

    /// A one-broker mock cluster holding `payloads`, in order, on topic `t`.
    fn cluster_holding_payloads(
        payloads: &[&str],
    ) -> rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext> {
        use rdkafka::mocking::MockCluster;
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("t", 1, 1).expect("create topic");
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("producer");
        for payload in payloads {
            producer
                .send(BaseRecord::<(), str>::to("t").payload(*payload))
                .map_err(|(e, _)| e)
                .expect("enqueue message");
        }
        producer
            .flush(Duration::from_secs(10))
            .expect("flush messages");
        cluster
    }

    /// Produce `{"id": n}` to topic `t` of `cluster` for each `n` in `ids`.
    fn produce_ids(
        cluster: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        ids: std::ops::RangeInclusive<i64>,
    ) {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("producer");
        for id in ids {
            let payload = format!(r#"{{"id": {id}}}"#);
            producer
                .send(BaseRecord::<(), str>::to("t").payload(&payload))
                .map_err(|(e, _)| e)
                .expect("enqueue message");
        }
        producer
            .flush(Duration::from_secs(10))
            .expect("flush messages");
    }

    fn mock_cluster_config(
        cluster: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
    ) -> KafkaConfig {
        KafkaConfig {
            brokers: cluster.bootstrap_servers(),
            security_protocol: "plaintext".to_string(),
            sasl_mechanism: String::new(),
            sasl_username: None,
            sasl_password: None,
            ssl_ca_location: None,
            ssl_certificate_location: None,
            ssl_key_location: None,
            ssl_key_password: None,
            enable_ssl_certificate_verification: false,
            ssl_endpoint_identification_algorithm: SslIdentification::None,
            consumer_group_id: None,
            metrics_store: None,
        }
    }

    /// A consumer of topic `t` on `cluster`, subscribed but not yet connected.
    fn consumer_subscribed_to_t(
        cluster: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
    ) -> KafkaConsumer {
        let consumer = KafkaConsumer::create_for_dataset("t", None, &mock_cluster_config(cluster))
            .expect("consumer");
        consumer.subscribe("t").expect("subscribe");
        consumer
    }

    /// A subscription the change stream could not make is attempted again by the
    /// next stream, rather than treated as made: a retried stream would
    /// otherwise read a consumer with no assignment and wait forever.
    #[tokio::test]
    async fn failed_subscribe_on_read_is_retried() {
        let cluster = cluster_holding_payloads(&[]);
        let consumer = KafkaConsumer::create_for_dataset("t", None, &mock_cluster_config(&cluster))
            .expect("consumer");
        // librdkafka refuses an empty topic name before contacting the cluster.
        consumer.subscribe_on_read("");
        for attempt in 1..=2 {
            let Err(err) = consumer.subscribe_if_pending() else {
                panic!("attempt {attempt}: subscribing to an empty topic name succeeded");
            };
            assert!(
                matches!(&err, Error::UnableToSubscribeToTopic { topic, .. } if topic.is_empty()),
                "attempt {attempt}: {err}"
            );
        }
    }

    /// The next envelope of `stream`.
    async fn next_envelope(stream: &mut ChangesStream) -> ChangeEnvelope {
        tokio::time::timeout(Duration::from_secs(15), stream.next())
            .await
            .expect("an envelope within 15s")
            .expect("the stream continues")
            .expect("no stream error")
    }

    /// The rows of the next envelope of `stream` that is not only a ready signal.
    async fn next_rows(stream: &mut ChangesStream) -> usize {
        loop {
            let rows = next_envelope(stream).await.num_rows_hint();
            if rows > 0 {
                return rows;
            }
        }
    }

    fn id_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    /// The dataset is ready with the envelope that hands over the last message on the
    /// topic when the stream started: not with an earlier batch, and not later because
    /// producers keep writing.
    #[tokio::test(flavor = "multi_thread")]
    async fn ready_with_the_last_message_on_the_topic_at_start() {
        let cluster = cluster_holding_one_message();
        produce_ids(&cluster, 2..=5);
        let kafka = Kafka::new(id_schema(), consumer_subscribed_to_t(&cluster))
            .with_batching((1, Duration::from_secs(1)));
        let mut stream = kafka.stream_changes();

        let mut ready = Vec::new();
        while ready.len() < 10 {
            let envelope = next_envelope(&mut stream).await;
            assert_eq!(
                envelope.num_rows_hint(),
                1,
                "after {ready:?}, got an envelope with no message"
            );
            ready.push(envelope.is_dataset_ready());
            if ready.len() == 1 {
                produce_ids(&cluster, 6..=10);
            }
        }

        assert_eq!(
            ready,
            [
                false, false, false, false, true, true, true, true, true, true
            ],
            "readiness of each of the 10 messages; the first 5 were on the topic at start"
        );
    }

    /// A consumer resuming at the end of its topic has nothing to hand over, and
    /// reports the dataset ready once librdkafka reaches the end of the partition.
    #[tokio::test(flavor = "multi_thread")]
    async fn ready_without_messages_when_resumed_at_the_topic_end() {
        let cluster = cluster_holding_one_message();
        let consumer = KafkaConsumer::create_with_existing_group_id(
            "t",
            "resumed",
            &mock_cluster_config(&cluster),
            &[KafkaOffset {
                topic: "t".to_string(),
                partition: 0,
                offset: 0,
            }],
        )
        .expect("consumer");
        consumer.subscribe("t").expect("subscribe");
        let kafka = Kafka::new(id_schema(), consumer).with_batching((1, Duration::from_secs(1)));
        let mut stream = kafka.stream_changes();

        let envelope = next_envelope(&mut stream).await;
        assert_eq!(
            (envelope.num_rows_hint(), envelope.is_dataset_ready()),
            (0, true),
            "the only message was already read, so the first envelope is the ready signal"
        );
    }

    /// Whether `consumer` has left its group: librdkafka says so once the broker has
    /// answered.
    fn has_left_its_group(consumer: &KafkaConsumer) -> bool {
        // SAFETY: the client pointer is valid for as long as `consumer`.
        unsafe {
            rdkafka::bindings::rd_kafka_consumer_closed(consumer.consumer.client().native_ptr())
                != 0
        }
    }

    /// The offset the broker holds for `group` on the one partition of `t`.
    async fn committed_offset(
        cluster: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        group: &str,
    ) -> Vec<(i32, Offset)> {
        let reader: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", group)
            .create()
            .expect("consumer");
        let committed = tokio::task::spawn_blocking(move || {
            reader.committed_offsets(assignment(&[0]), Duration::from_secs(10))
        })
        .await
        .expect("reader task")
        .expect("committed offsets");
        offsets(&committed)
    }

    /// Reports that a commit has started, and holds it until it is released.
    struct HeldCommit {
        started: tokio::sync::Notify,
        released: tokio::sync::Notify,
    }

    #[async_trait]
    impl KafkaOffsetCommitHook for HeldCommit {
        async fn commit_offsets(
            &self,
            _offsets: &[KafkaOffset],
        ) -> std::result::Result<(), CommitError> {
            self.started.notify_one();
            self.released.notified().await;
            Ok(())
        }
    }

    /// A commit can outlast its change stream. The consumer stays in its group until that
    /// commit has reached the broker.
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_waits_for_a_commit_that_is_still_running() {
        let cluster = cluster_holding_one_message();
        let hook = Arc::new(HeldCommit {
            started: tokio::sync::Notify::new(),
            released: tokio::sync::Notify::new(),
        });
        let kafka = Kafka::new(id_schema(), consumer_subscribed_to_t(&cluster))
            .with_batching((1, Duration::from_secs(1)))
            .with_offset_commit_hook(Arc::clone(&hook) as Arc<dyn KafkaOffsetCommitHook>);
        let mut stream = kafka.stream_changes();
        let last = next_envelope(&mut stream).await;
        let commit = tokio::spawn(last.commit());
        hook.started.notified().await;
        drop(stream);

        // Another runtime in the process shuts down first, and has less time.
        assert_eq!(
            cdc::close_ended_sources(Duration::from_millis(100)).await,
            1
        );
        let closing = tokio::spawn(cdc::close_ended_sources(Duration::from_secs(10)));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!closing.is_finished(), "the commit has not ended");
        assert!(!has_left_its_group(kafka.consumer));

        hook.released.notify_one();
        commit.await.expect("commit task").expect("commit");
        assert_eq!(closing.await.expect("closing task"), 0);
        assert!(has_left_its_group(kafka.consumer));
        assert_eq!(
            committed_offset(&cluster, kafka.consumer.group_id()).await,
            vec![(0, Offset::Offset(1))]
        );
    }

    /// At shutdown, a consumer whose change stream has ended finishes the commit made
    /// just before, so what a dataset acknowledged on its way out is what its group
    /// resumes from, and leaves its group. One whose stream is open, of another runtime
    /// in the process, stays in its group and reads the next message.
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_closes_only_consumers_whose_change_stream_has_ended() {
        let cluster = cluster_holding_one_message();
        let open = || {
            let kafka = Kafka::new(id_schema(), consumer_subscribed_to_t(&cluster))
                .with_batching((1, Duration::from_secs(1)));
            let stream = kafka.stream_changes();
            (kafka, stream)
        };
        let (ended, mut ended_stream) = open();
        let (running, mut running_stream) = open();
        let last = next_envelope(&mut ended_stream).await;
        assert_eq!(next_envelope(&mut running_stream).await.num_rows_hint(), 1);

        drop(ended_stream);
        last.commit().await.expect("commit after the stream ended");
        assert!(!has_left_its_group(ended.consumer), "before the shutdown");
        assert_eq!(cdc::close_ended_sources(Duration::from_secs(10)).await, 0);

        assert!(has_left_its_group(ended.consumer));
        let committed = committed_offset(&cluster, ended.consumer.group_id()).await;
        assert_eq!(committed, vec![(0, Offset::Offset(1))]);

        let refused = ended.stream_changes().next().await;
        assert!(
            matches!(
                &refused,
                Some(Err(cdc::StreamError::Kafka(
                    Error::UnableToSubscribeToTopic { .. }
                )))
            ),
            "a stream of a closed consumer would never yield, so it is refused"
        );

        assert!(!has_left_its_group(running.consumer));
        produce_ids(&cluster, 2..=2);
        assert_eq!(next_envelope(&mut running_stream).await.num_rows_hint(), 1);
    }

    /// A dataset that reloads reads on with a new consumer in the same group, while the
    /// one it replaces, which nothing polls any more, still holds the partitions. (The
    /// mock broker gives them to the new one only after the session timeout.)
    #[tokio::test(flavor = "multi_thread")]
    async fn a_new_consumer_of_a_dataset_makes_the_ended_one_leave_the_group() {
        let cluster = cluster_holding_one_message();
        let mut config = mock_cluster_config(&cluster);
        config.consumer_group_id = Some("reloads".to_string());
        let open = || {
            let consumer =
                KafkaConsumer::create_for_dataset("t", Some("reloads".to_string()), &config)
                    .expect("consumer");
            consumer.subscribe_on_read("t");
            Kafka::new(id_schema(), consumer).with_batching((1, Duration::from_secs(1)))
        };
        let replaced = open();
        let mut stream = replaced.stream_changes();
        let first = next_envelope(&mut stream).await;
        first.commit().await.expect("commit");
        drop(stream);

        let reloaded = open();
        let mut stream = reloaded.stream_changes();
        let left = async {
            while !has_left_its_group(replaced.consumer) {
                let _ = tokio::time::timeout(Duration::from_millis(50), stream.next()).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(15), left)
            .await
            .expect("the ended consumer leaves the group");
        assert!(!has_left_its_group(reloaded.consumer));
    }

    /// An ended consumer that could not leave the group while a reload waited for it,
    /// here for an acknowledgement, leaves at the next reload.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_ended_consumer_that_did_not_leave_in_time_leaves_later() {
        let cluster = cluster_holding_one_message();
        let mut config = mock_cluster_config(&cluster);
        config.consumer_group_id = Some("reloads".to_string());
        let open = || {
            KafkaConsumer::create_for_dataset("late", Some("reloads".to_string()), &config)
                .expect("consumer")
        };
        let ended = open();
        ended.subscribe_on_read("t");
        let ended = Kafka::new(id_schema(), ended).with_batching((1, Duration::from_secs(1)));
        let mut stream = ended.stream_changes();
        let unacknowledged = next_envelope(&mut stream).await;
        drop(stream);

        tokio::time::timeout(Duration::from_millis(200), open().close_replaced())
            .await
            .expect_err("the acknowledgement has not ended");
        drop(unacknowledged);
        open().close_replaced().await;
        assert!(has_left_its_group(ended.consumer));
    }

    /// A consumer read again by a new change stream is not closed by the end of the
    /// first one.
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_does_not_close_a_consumer_read_by_a_second_stream() {
        let cluster = cluster_holding_one_message();
        let kafka = Kafka::new(id_schema(), consumer_subscribed_to_t(&cluster))
            .with_batching((1, Duration::from_secs(1)));
        let mut first = kafka.stream_changes();
        assert_eq!(next_envelope(&mut first).await.num_rows_hint(), 1);
        drop(first);
        let mut second = kafka.stream_changes();
        produce_ids(&cluster, 2..=2);
        assert_eq!(next_rows(&mut second).await, 1);

        assert_eq!(cdc::close_ended_sources(Duration::from_secs(10)).await, 0);

        assert!(!has_left_its_group(kafka.consumer));
        produce_ids(&cluster, 3..=3);
        assert_eq!(next_rows(&mut second).await, 1);
    }

    /// Sampling names a group the dataset needs permission on anyway: the configured
    /// one, or one with the prefix of the group Spice generates for the dataset.
    #[tokio::test]
    async fn sampling_names_the_group_of_its_dataset() {
        let cluster = cluster_holding_one_message();
        let mut config = mock_cluster_config(&cluster);
        let generated = KafkaConsumer::create_for_sampling("t", &config).expect("consumer");
        assert!(
            generated.group_id().starts_with("spice.ai-t-"),
            "{}",
            generated.group_id()
        );
        config.consumer_group_id = Some("orders".to_string());
        let configured = KafkaConsumer::create_for_sampling("t", &config).expect("consumer");
        assert_eq!(configured.group_id(), "orders");
    }

    /// A consumer that samples under the group of a running one takes nothing from it:
    /// the running consumer keeps its partition, and reads the next message.
    #[tokio::test(flavor = "multi_thread")]
    async fn sampling_does_not_disturb_a_running_consumer_of_the_group() {
        let cluster = cluster_holding_one_message();
        let mut config = mock_cluster_config(&cluster);
        config.consumer_group_id = Some("orders".to_string());
        let running = KafkaConsumer::create_for_dataset("t", Some("orders".to_string()), &config)
            .expect("consumer");
        running.subscribe("t").expect("subscribe");
        let running = Kafka::new(id_schema(), running).with_batching((1, Duration::from_secs(1)));
        let mut stream = running.stream_changes();
        assert_eq!(next_envelope(&mut stream).await.num_rows_hint(), 1);

        let sampler = Arc::new(KafkaConsumer::create_for_sampling("t", &config).expect("consumer"));
        KafkaConsumer::assign_from_beginning(&sampler, "t", Duration::from_secs(10))
            .await
            .expect("assign");
        let message = sampler
            .next_json::<Value, Value>()
            .await
            .expect("no error")
            .map(|message| message.value().clone());
        assert_eq!(
            message,
            Some(json!({"id": 1})),
            "the sampler reads the topic"
        );
        tokio::task::spawn_blocking(move || drop(sampler))
            .await
            .expect("drop the sampler");

        produce_ids(&cluster, 2..=2);
        assert_eq!(next_envelope(&mut stream).await.num_rows_hint(), 1);
        assert_eq!(
            running
                .consumer
                .consumer
                .assignment()
                .expect("assignment")
                .count(),
            1,
            "the running consumer still holds the partition"
        );
    }

    /// A broker that refuses the first connection attempts must not fail the
    /// first read: librdkafka reports each refusal as a consumption error and
    /// then retries, as it does when `localhost` resolves to `::1` first and the
    /// broker listens on IPv4 only.
    #[tokio::test(flavor = "multi_thread")]
    async fn next_json_waits_through_a_broker_that_is_down_at_startup() {
        const BROKER_DOWN_FOR: Duration = Duration::from_secs(3);
        let (cluster, consumer) = consumer_of_a_downed_broker();

        // `MockCluster` is neither `Send` nor `Sync`, so the broker comes back
        // from a future polled on this task rather than from another thread.
        let started = Instant::now();
        let (message, ()) = tokio::join!(
            tokio::time::timeout(
                NEXT_MESSAGE_TRANSIENT_BUDGET,
                consumer.next_json::<Value, Value>(),
            ),
            async {
                tokio::time::sleep(BROKER_DOWN_FOR).await;
                cluster.broker_up(-1).expect("bring broker up");
            },
        );
        let message = message
            .expect("a message within the transient budget")
            .expect("no error once the broker is back")
            .expect("a message");

        assert_eq!(message.value(), &json!({"id": 1}));
        assert!(
            started.elapsed() >= BROKER_DOWN_FOR,
            "the message arrived before the broker came back up, so the test never exercised a transient error"
        );
    }

    /// A broker that never comes back still fails the read, with the broker's
    /// own error, once the transient budget has passed.
    #[tokio::test(flavor = "multi_thread")]
    async fn next_json_returns_the_transient_error_once_the_budget_passes() {
        const BUDGET: Duration = Duration::from_secs(2);
        let (_cluster, consumer) = consumer_of_a_downed_broker();

        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(15),
            consumer.next_json_within::<Value, Value>(BUDGET),
        )
        .await
        .expect("next_json_within returns once the budget passes");
        let elapsed = started.elapsed();

        match result {
            Err(Error::UnableToReceiveMessage { source }) => assert!(
                is_transient_kafka_consumption_error(&source),
                "expected a transient broker error, got {source}"
            ),
            Err(e) => panic!("expected UnableToReceiveMessage, got {e}"),
            Ok(m) => panic!(
                "expected an error, got a message: {:?}",
                m.map(|m| m.value().clone())
            ),
        }
        assert!(
            elapsed >= BUDGET,
            "returned after {elapsed:?}, before the {BUDGET:?} budget passed"
        );
    }

    /// A transient consumption error and a message fetched in the same batching
    /// window must not cost the message. The consumer's fetch position has
    /// already moved past it, so a message dropped with the error is never
    /// delivered again until the consumer is recreated from its committed
    /// offsets.
    #[tokio::test(flavor = "multi_thread")]
    async fn stream_changes_keeps_the_messages_batched_with_a_transient_error() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

        // Long enough that the disconnect's error and the message fetched after
        // the reconnect land in one batch.
        const BATCH_WINDOW: Duration = Duration::from_secs(5);
        let cluster = cluster_holding_one_message();
        // The broker drops the connection that sends the first fetch, as a
        // broker restart does mid-stream, and the consumer reconnects and
        // fetches again. Injecting the disconnect keeps the error's timing
        // independent of how long a platform takes to report a refused
        // connection.
        cluster.request_errors(
            RDKafkaApiKey::Fetch,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR__TRANSPORT],
        );
        let consumer = consumer_subscribed_to_t(&cluster);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let kafka = Kafka::new(schema, consumer).with_batching((10_000, BATCH_WINDOW));
        let mut stream = kafka.stream_changes();

        let mut errors_at = Vec::new();
        let deadline = tokio::time::Instant::now() + BATCH_WINDOW * 3;
        let rows_at = loop {
            match tokio::time::timeout_at(deadline, stream.next()).await {
                Err(_) | Ok(None) => break None,
                Ok(Some(Err(cdc::StreamError::Kafka(Error::UnableToReceiveMessage {
                    source,
                }))))
                    if is_transient_kafka_consumption_error(&source) =>
                {
                    errors_at.push(Instant::now());
                }
                Ok(Some(Err(e))) => panic!("unexpected stream error: {e}"),
                Ok(Some(Ok(envelope))) if envelope.num_rows_hint() > 0 => {
                    assert_eq!(envelope.num_rows_hint(), 1, "one message was produced");
                    break Some(Instant::now());
                }
                Ok(Some(Ok(_ready_signal))) => {}
            }
        };

        let rows_at = rows_at.expect(
            "the message fetched after the reconnect was never delivered; \
             it was dropped with the transient error in its batch",
        );
        let last_error_at = errors_at
            .last()
            .expect("the broker dropped the first fetch, so the stream reports a transient error");
        assert!(
            rows_at.duration_since(*last_error_at) < BATCH_WINDOW / 2,
            "the error and the message arrived {:?} apart, so they were not batched together \
             and the test did not exercise a mixed batch",
            rows_at.duration_since(*last_error_at)
        );
    }

    /// A message that does not decode costs only itself: the messages batched with it are
    /// handed over, in order, and the error is reported once however many are refused.
    #[tokio::test(flavor = "multi_thread")]
    async fn stream_changes_keeps_the_messages_batched_with_an_undecodable_one() {
        let cluster = cluster_holding_payloads(&[
            r#"{"id": 1}"#,
            r#"{"id": 2.5}"#,
            r#"{"id": 3}"#,
            r#"{"id": "x"}"#,
            r#"{"id": 5}"#,
        ]);
        let consumer = consumer_subscribed_to_t(&cluster);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let kafka = Kafka::new(schema, consumer).with_batching((5, Duration::from_secs(10)));
        let mut stream = kafka.stream_changes();

        let mut ids = Vec::new();
        let mut errors = Vec::new();
        let mut ready_after = None;
        while errors.is_empty() || ready_after.is_none() {
            let item = tokio::time::timeout(Duration::from_secs(30), stream.next())
                .await
                .expect("an item within 30s")
                .expect("the stream continues");
            match item {
                Ok(envelope) => {
                    ids.extend(change_ids(&envelope));
                    if envelope.is_dataset_ready() {
                        ready_after.get_or_insert(ids.len());
                    }
                }
                Err(e) => errors.push(e.to_string()),
            }
        }

        assert_eq!(ids, [1, 3, 5]);
        assert_eq!(
            errors,
            [
                "Arrow error: Failed to decode field 'id' of a Kafka message: a value could not be parsed as the column's type (the value is not shown)"
            ]
        );
        assert_eq!(
            ready_after,
            Some(3),
            "ready before every message was handed over"
        );
    }

    #[test]
    fn decode_runs_isolates_each_undecodable_message() {
        let decode = |run: &[i32]| match run.iter().find(|m| **m < 0) {
            Some(bad) => Err(*bad),
            None => Ok(run.to_vec()),
        };
        let run = |messages: &[i32]| {
            let mut decoded = Vec::new();
            let error = decode_runs(messages, &decode, &mut decoded);
            for (messages, batch) in &decoded {
                assert_eq!(messages, batch, "a batch is paired with its own messages");
            }
            let kept: Vec<i32> = decoded.into_iter().flat_map(|(_, batch)| batch).collect();
            (kept, error)
        };

        assert_eq!(run(&[1, 2, 3]), (vec![1, 2, 3], None));
        assert_eq!(run(&[1, -2, 3, 4, -5]), (vec![1, 3, 4], Some(-2)));
        assert_eq!(run(&[-1, -2]), (vec![], Some(-1)));
        assert_eq!(run(&[-1]), (vec![], Some(-1)));
    }

    /// A Debezium change fetched in one batching window with a transient consumption
    /// error is handed over, and the dataset is not reported ready before it.
    #[cfg(feature = "debezium")]
    #[tokio::test(flavor = "multi_thread")]
    async fn debezium_hands_over_the_change_batched_with_a_transient_error() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

        // Long enough that the disconnect's error and the message fetched after
        // the reconnect land in one batch.
        const BATCH_WINDOW: Duration = Duration::from_secs(5);
        let cluster = cluster_holding(r#"{"payload": {"after": {"id": 1}, "op": "c"}}"#);
        cluster.request_errors(
            RDKafkaApiKey::Fetch,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR__TRANSPORT],
        );
        let debezium = crate::debezium_kafka::DebeziumKafka::new(
            id_schema(),
            vec!["id".to_string()],
            consumer_subscribed_to_t(&cluster),
            (10_000, BATCH_WINDOW),
            None,
        );
        let mut stream = debezium.stream_changes();

        let mut last_error_at = None;
        let mut ready_before_the_change = false;
        let deadline = tokio::time::Instant::now() + BATCH_WINDOW * 3;
        let change = loop {
            match tokio::time::timeout_at(deadline, stream.next()).await {
                Err(_) | Ok(None) => panic!(
                    "the change fetched after the reconnect was never handed over; \
                     it was dropped with the transient error in its batch"
                ),
                Ok(Some(Err(cdc::StreamError::Kafka(Error::UnableToReceiveMessage {
                    source,
                }))))
                    if is_transient_kafka_consumption_error(&source) =>
                {
                    last_error_at = Some(Instant::now());
                }
                Ok(Some(Err(e))) => panic!("unexpected stream error: {e}"),
                Ok(Some(Ok(envelope))) if envelope.num_rows_hint() > 0 => break envelope,
                Ok(Some(Ok(signal))) => ready_before_the_change |= signal.is_dataset_ready(),
            }
        };

        let last_error_at = last_error_at
            .expect("the broker dropped the first fetch, so the stream reports a transient error");
        assert!(
            last_error_at.elapsed() < BATCH_WINDOW / 2,
            "the error and the change arrived {:?} apart, so they were not batched together \
             and the test did not exercise a mixed batch",
            last_error_at.elapsed()
        );
        assert!(
            !ready_before_the_change,
            "the dataset was reported ready before the change on the topic at start was handed over"
        );
        assert_eq!(
            (change.num_rows_hint(), change.is_dataset_ready()),
            (1, true),
            "the one change on the topic at start, handed over with the readiness it completes"
        );
    }

    #[cfg(feature = "debezium")]
    const SECRET: &str = "s3cr3t-token-value";

    #[cfg(feature = "debezium")]
    fn debezium_create_payload(id: i64) -> String {
        format!(r#"{{"payload": {{"after": {{"id": {id}}}, "op": "c"}}}}"#)
    }

    fn change_ids(envelope: &ChangeEnvelope) -> Vec<i64> {
        use arrow::array::{Array, Int64Array, StructArray};

        let batch = envelope.change_batch().expect("change batch");
        let data = batch
            .record
            .column_by_name("data")
            .expect("data column")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("data is a struct");
        let id = data
            .column_by_name("id")
            .expect("id field")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        id.iter().flatten().collect()
    }

    /// Held by each test that makes the stream skip a change event: every one
    /// reads the process-wide count of skipped events before and after its own
    /// skip, so two of them must not run at once.
    #[cfg(feature = "debezium")]
    static SKIPPED_EVENT_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// A poll chunk with a valid event, a bad event, and another valid event
    /// applies both valid events in order, increments the decode-error metric,
    /// marks the dataset Error, and never puts the payload in the status message.
    #[cfg(feature = "debezium")]
    #[tokio::test(flavor = "multi_thread")]
    async fn debezium_applies_valid_events_when_a_chunk_contains_a_bad_event() {
        const BATCH_WINDOW: Duration = Duration::from_secs(2);
        let _serial = SKIPPED_EVENT_TESTS.lock().await;
        let bad = format!(r#"{{"payload": {{"after": {{"secret": "{SECRET}"}}, "op": "c"}}}}"#);
        let cluster = cluster_holding_payloads(&[
            &debezium_create_payload(1),
            &bad,
            &debezium_create_payload(3),
        ]);
        let dataset = datafusion::common::TableReference::bare("orders");
        let runtime_status = runtime_status::RuntimeStatus::new();
        runtime_status.update_dataset(&dataset, runtime_status::ComponentStatus::Ready);
        let before = runtime_metrics::acceleration::cdc_decode_errors_recorded();
        let debezium = crate::debezium_kafka::DebeziumKafka::new(
            id_schema(),
            vec!["id".to_string()],
            consumer_subscribed_to_t(&cluster),
            (10_000, BATCH_WINDOW),
            None,
        )
        .with_dataset_name(dataset.to_string())
        .with_runtime_status(Arc::clone(&runtime_status));
        let mut stream = debezium.stream_changes();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let mut ids = Vec::new();
        loop {
            match tokio::time::timeout_at(deadline, stream.next()).await {
                Err(_) | Ok(None) => break,
                Ok(Some(Err(e))) => {
                    let displayed = e.to_string();
                    assert!(
                        !displayed.contains(SECRET),
                        "stream error must not include the payload, got: {displayed}"
                    );
                    panic!("decode of one event must not fail the poll chunk: {e}");
                }
                Ok(Some(Ok(envelope))) if envelope.num_rows_hint() > 0 => {
                    ids.extend(change_ids(&envelope));
                    if ids.len() >= 2 {
                        break;
                    }
                }
                Ok(Some(Ok(_))) => {}
            }
        }

        assert_eq!(ids, vec![1, 3], "both valid events must apply, in order");
        assert_eq!(
            runtime_metrics::acceleration::cdc_decode_errors_recorded(),
            before + 1,
            "the skipped event must increment dataset_acceleration_cdc_decode_errors"
        );
        assert!(
            runtime_status.is_changes_decode_degraded(&dataset),
            "a skipped event must set the sticky decode-error condition"
        );
        let status = runtime_status
            .get_dataset_status(&dataset)
            .expect("dataset status");
        assert!(
            status.is_error(),
            "dataset status must be Error after a skipped event, got {status:?}"
        );
        let message = status.error_message().unwrap_or("");
        assert!(
            !message.contains(SECRET),
            "status message must not include the payload, got: {message}"
        );
        assert!(
            message.contains("missing_required_field"),
            "status message must name the error kind, got: {message}"
        );
        assert!(
            message.contains("topic 't'"),
            "status message must name the Kafka topic, got: {message}"
        );

        runtime_status.update_dataset(&dataset, runtime_status::ComponentStatus::Ready);
        assert!(
            runtime_status
                .get_dataset_status(&dataset)
                .expect("status")
                .is_error(),
            "Ready from a later valid CDC apply must not clear the sticky decode error"
        );
        runtime_status.clear_changes_decode_degraded(&dataset);
        runtime_status.update_dataset(&dataset, runtime_status::ComponentStatus::Ready);
        assert_eq!(
            runtime_status.get_dataset_status(&dataset),
            Some(runtime_status::ComponentStatus::Ready)
        );
    }

    /// The `id` and `amount` of each row in `envelope`, a NULL amount as `None`.
    #[cfg(feature = "debezium")]
    fn change_amounts(envelope: &ChangeEnvelope) -> Vec<(i64, Option<f64>)> {
        use arrow::array::{Array, Float64Array, Int64Array, StructArray};

        let batch = envelope.change_batch().expect("change batch");
        let data = batch
            .record
            .column_by_name("data")
            .expect("data column")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("data is a struct");
        let id = data
            .column_by_name("id")
            .expect("id field")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        let amount = data
            .column_by_name("amount")
            .expect("amount field")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("amount is Float64");
        id.iter().flatten().zip(amount.iter()).collect()
    }

    /// Regression test for #17751 on the Kafka path. An event that carries a
    /// string for a `Float64` column was applied with a NULL in that column.
    /// It is skipped like any other event that cannot be decoded: its valid
    /// neighbors apply in order with their values, the decode-error metric
    /// rises by one, and the dataset is Error with a cause that names the
    /// column and both types, and nothing of the row.
    #[cfg(feature = "debezium")]
    #[tokio::test(flavor = "multi_thread")]
    async fn debezium_skips_an_event_whose_value_its_column_cannot_hold() {
        const BATCH_WINDOW: Duration = Duration::from_secs(2);
        let _serial = SKIPPED_EVENT_TESTS.lock().await;
        let order = |id: i64, amount: &str| {
            format!(r#"{{"payload": {{"after": {{"id": {id}, "amount": {amount}}}, "op": "c"}}}}"#)
        };
        let cluster = cluster_holding_payloads(&[
            &order(1, "50.0"),
            &order(2, &format!(r#""{SECRET}""#)),
            &order(3, "75.25"),
        ]);
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Float64, true),
        ]));
        let dataset = datafusion::common::TableReference::bare("orders");
        let runtime_status = runtime_status::RuntimeStatus::new();
        runtime_status.update_dataset(&dataset, runtime_status::ComponentStatus::Ready);
        let before = runtime_metrics::acceleration::cdc_decode_errors_recorded();
        let debezium = crate::debezium_kafka::DebeziumKafka::new(
            schema,
            vec!["id".to_string()],
            consumer_subscribed_to_t(&cluster),
            (10_000, BATCH_WINDOW),
            None,
        )
        .with_dataset_name(dataset.to_string())
        .with_runtime_status(Arc::clone(&runtime_status));
        let mut stream = debezium.stream_changes();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let mut rows = Vec::new();
        loop {
            match tokio::time::timeout_at(deadline, stream.next()).await {
                Err(_) | Ok(None) => break,
                Ok(Some(Err(e))) => panic!("decode of one event must not fail the poll chunk: {e}"),
                Ok(Some(Ok(envelope))) if envelope.num_rows_hint() > 0 => {
                    rows.extend(change_amounts(&envelope));
                    if rows.len() >= 2 {
                        break;
                    }
                }
                Ok(Some(Ok(_))) => {}
            }
        }

        assert_eq!(
            rows,
            vec![(1, Some(50.0)), (3, Some(75.25))],
            "the event with a string amount is skipped, not applied with a NULL amount"
        );
        assert_eq!(
            runtime_metrics::acceleration::cdc_decode_errors_recorded(),
            before + 1,
            "the skipped event must increment dataset_acceleration_cdc_decode_errors"
        );
        assert!(
            runtime_status.is_changes_decode_degraded(&dataset),
            "a skipped event must set the sticky decode-error condition"
        );
        let status = runtime_status
            .get_dataset_status(&dataset)
            .expect("dataset status");
        assert_eq!(
            status.error_message(),
            Some(
                "Failed to decode a change event for dataset 'orders' from Kafka topic 't' partition 0 offset 1, so that event was skipped and the dataset is Error until a full refresh or restart. Cause: column_type_mismatch: column 'amount' is declared `Float64`, but a change event carries a string for it. See: https://spiceai.org/docs/components/data-connectors/debezium"
            ),
            "the status names the column and both types, and nothing of the row"
        );
    }
}
