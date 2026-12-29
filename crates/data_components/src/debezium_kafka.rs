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

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use crate::kafka::{
    CatchUp, KafkaMessage, KafkaOffsetCommitHook, MessageBatchCommitter, changes_after_catch_up,
    rdkafka::error::KafkaError,
};
use crate::{
    cdc::{
        self, ChangeBatch, ChangeEnvelope, ChangesStream, changes_schema, nullable_table_schema,
    },
    debezium::{
        arrow::{ColumnDefaults, changes},
        change_event::{ChangeEvent, ChangeEventKey, Op},
    },
    kafka::{Error, KafkaConsumer},
    schema_projection::SchemaProjection,
};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::{Constraint, Constraints, DFSchema, TableReference, project_schema},
    datasource::{TableProvider, TableType},
    error::Result as DataFusionResult,
    logical_expr::Expr,
    physical_plan::{ExecutionPlan, empty::EmptyExec},
};
use tokio::time::Duration;
use tokio_stream::StreamExt;

pub struct DebeziumKafka {
    schema: SchemaRef,
    primary_keys: Vec<String>,
    constraints: Option<Constraints>,
    consumer: &'static KafkaConsumer,
    batching: (usize, Duration),
    offset_commit_hook: Option<Arc<dyn KafkaOffsetCommitHook>>,
    /// JSON-nesting / declared-schema projection applied to each change row's
    /// `before`/`after` payload before Arrow conversion. `None` ⇒ passthrough.
    projection: Option<SchemaProjection>,
    dataset_name: String,
    runtime_status: Option<Arc<runtime_status::RuntimeStatus>>,
    /// The value a required column takes in an event that predates it.
    column_defaults: Arc<ColumnDefaults>,
}

impl std::fmt::Debug for DebeziumKafka {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DebeziumKafka")
            .field("schema", &self.schema)
            .field("primary_keys", &self.primary_keys)
            .field("constraints", &self.constraints)
            .finish_non_exhaustive()
    }
}

impl DebeziumKafka {
    #[must_use]
    pub fn new(
        schema: SchemaRef,
        primary_keys: Vec<String>,
        consumer: KafkaConsumer,
        batching: (usize, Duration),
        projection: Option<SchemaProjection>,
    ) -> Self {
        let Ok(df_schema) = DFSchema::try_from(Arc::clone(&schema)) else {
            unreachable!("DFSchema::try_from is infallible as of DataFusion 38")
        };

        // Get the indices of primary key columns in the schema
        let pk_indices: Vec<usize> = primary_keys
            .iter()
            .filter_map(|pk| df_schema.index_of_column_by_name(None, pk))
            .collect();

        // Create constraints with the primary key indices
        let constraints = if pk_indices.is_empty() {
            None
        } else {
            Some(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                pk_indices,
            )]))
        };

        Self {
            schema,
            primary_keys,
            constraints,
            consumer: Box::leak(Box::new(consumer)),
            batching,
            offset_commit_hook: None,
            projection,
            dataset_name: String::new(),
            runtime_status: None,
            column_defaults: Arc::new(ColumnDefaults::new()),
        }
    }

    /// Gives a required column an event does not carry the column's default
    /// from the table's event schema (see [`column_defaults`]), instead of
    /// failing the batch that holds the event.
    ///
    /// [`column_defaults`]: crate::debezium::arrow::column_defaults
    #[must_use]
    pub fn with_column_defaults(mut self, column_defaults: ColumnDefaults) -> Self {
        self.column_defaults = Arc::new(column_defaults);
        self
    }

    #[must_use]
    pub fn with_dataset_name(mut self, dataset_name: impl Into<String>) -> Self {
        self.dataset_name = dataset_name.into();
        self
    }

    #[must_use]
    pub fn with_runtime_status(
        mut self,
        runtime_status: Arc<runtime_status::RuntimeStatus>,
    ) -> Self {
        self.runtime_status = Some(runtime_status);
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

    #[must_use]
    pub fn get_primary_keys(&self) -> &Vec<String> {
        &self.primary_keys
    }

    pub fn stream_changes(&self) -> ChangesStream {
        let schemas = ChunkSchemas::new(&self.schema);
        let primary_keys = self.primary_keys.clone();
        let consumer = self.consumer;
        let offset_commit_hook = self.offset_commit_hook.clone();
        let projection = self.projection.clone();
        let column_defaults = Arc::clone(&self.column_defaults);
        let batching = self.batching;
        let dataset_name = self.dataset_name.clone();
        let runtime_status = self.runtime_status.clone();
        runtime_metrics::acceleration::seed_cdc_decode_errors(&dataset_name);
        changes_after_catch_up(consumer, Arc::clone(&self.schema), move |mut catch_up| {
            let signal_schema = Arc::clone(&schemas.table);
            let mut deletes = LastDeletes::new();
            let batches = consumer
                .stream_json_and_tombstones::<ChangeEventKey, ChangeEvent>()
                .chunks_timeout(batching.0, batching.1);
            // The consumer's fetch position has moved past every message in a batch,
            // so each one is delivered here or never again. Receive errors go out
            // between the envelopes on either side; a decode failure skips that
            // event and keeps the rest of the chunk, in order.
            futures::StreamExt::flat_map(batches, move |msgs| {
                if msgs.is_empty() {
                    return futures::stream::iter(vec![Err(cdc::StreamError::Kafka(
                        Error::EmptyBatch,
                    ))]);
                }

                let mut items = Vec::new();
                let mut messages = Vec::new();
                let mut extra_offsets = Vec::new();
                for msg in msgs {
                    match msg {
                        Ok(message) => {
                            catch_up.observe_message(message.partition(), message.offset());
                            messages.push(message);
                        }
                        Err(Error::UnableToReceiveMessage {
                            source: KafkaError::PartitionEOF(partition),
                        }) => catch_up.observe_partition_end(partition),
                        Err(e) if e.is_change_decode_error() => {
                            if let Some((topic, partition, offset)) = e.kafka_location() {
                                catch_up.observe_message(partition, offset);
                                report_skipped_change_event(
                                    dataset_name.as_str(),
                                    topic,
                                    partition,
                                    offset,
                                    e.change_decode_kind().unwrap_or("json_parse"),
                                    runtime_status.as_ref(),
                                );
                                extra_offsets.push((topic.to_string(), partition, offset));
                            }
                        }
                        Err(e) => {
                            if !messages.is_empty() || !extra_offsets.is_empty() {
                                items.push(decode_debezium_chunk(
                                    DecodeChunk {
                                        dataset_name: dataset_name.as_str(),
                                        schemas: &schemas,
                                        primary_keys: &primary_keys,
                                        projection: projection.as_ref(),
                                        column_defaults: &column_defaults,
                                        consumer,
                                        offset_commit_hook: offset_commit_hook.clone(),
                                        runtime_status: runtime_status.as_ref(),
                                    },
                                    &messages,
                                    &extra_offsets,
                                    &mut catch_up,
                                    &mut deletes,
                                ));
                                messages.clear();
                                extra_offsets.clear();
                            }
                            items.push(Err(cdc::StreamError::Kafka(e)));
                        }
                    }
                }
                if !messages.is_empty() || !extra_offsets.is_empty() {
                    items.push(decode_debezium_chunk(
                        DecodeChunk {
                            dataset_name: dataset_name.as_str(),
                            schemas: &schemas,
                            primary_keys: &primary_keys,
                            projection: projection.as_ref(),
                            column_defaults: &column_defaults,
                            consumer,
                            offset_commit_hook: offset_commit_hook.clone(),
                            runtime_status: runtime_status.as_ref(),
                        },
                        &messages,
                        &extra_offsets,
                        &mut catch_up,
                        &mut deletes,
                    ));
                }
                items.extend(catch_up.ready_signal(&signal_schema));
                futures::stream::iter(items)
            })
        })
    }
}

/// The schemas a change stream decodes with. A tombstone gives a deleted row's key and
/// no other column, so every batch of the stream declares its columns nullable: batches
/// are concatenated downstream, which needs one schema.
struct ChunkSchemas {
    /// The dataset's schema, which every event with a row is checked against.
    table: SchemaRef,
    nullable_table: SchemaRef,
    /// The change-event schema of `nullable_table`.
    changes: SchemaRef,
}

impl ChunkSchemas {
    fn new(table: &SchemaRef) -> Self {
        let nullable_table = Arc::new(nullable_table_schema(table));
        Self {
            table: Arc::clone(table),
            changes: Arc::new(changes_schema(&nullable_table)),
            nullable_table,
        }
    }
}

/// The message read last from each partition, where that is a delete event.
///
/// Debezium follows a delete event with a tombstone for the same key, which has nothing
/// to add: the event deleted the row, or was refused. A refused one can name, by its key,
/// another row than the one the source deleted, so its tombstone must not delete either.
type LastDeletes = HashMap<i32, LastDelete>;

struct LastDelete {
    key: serde_json::Value,
    offset: i64,
    /// A refused delete is acknowledged only with the partition's next message, so that a
    /// restart between it and its tombstone reads both again.
    refused: bool,
}

struct DecodeChunk<'a> {
    dataset_name: &'a str,
    schemas: &'a ChunkSchemas,
    primary_keys: &'a [String],
    projection: Option<&'a SchemaProjection>,
    column_defaults: &'a ColumnDefaults,
    consumer: &'static KafkaConsumer,
    offset_commit_hook: Option<Arc<dyn KafkaOffsetCommitHook>>,
    runtime_status: Option<&'a Arc<runtime_status::RuntimeStatus>>,
}

fn event_commit_ts_ms(change: &ChangeEvent) -> i64 {
    let source_ts = change.payload.source.ts_ms;
    if source_ts == 0 {
        change.payload.ts_ms
    } else {
        source_ts
    }
}

/// User-facing skip message: dataset, Kafka location, and the cause, which is
/// the error kind and, for a value its column cannot hold, the column and the
/// two types. Nothing of the row is shown.
#[must_use]
pub(crate) fn skipped_change_event_log(
    dataset: &str,
    topic: &str,
    partition: i32,
    offset: i64,
    cause: &str,
) -> String {
    format!(
        "Failed to decode a change event for dataset '{dataset}' from Kafka topic '{topic}' partition {partition} offset {offset}, so that event was skipped and the dataset is Error until a full refresh or restart. Cause: {cause}. See: https://spiceai.org/docs/components/data-connectors/debezium"
    )
}

fn report_skipped_change_event(
    dataset: &str,
    topic: &str,
    partition: i32,
    offset: i64,
    cause: &str,
    runtime_status: Option<&Arc<runtime_status::RuntimeStatus>>,
) {
    let message = skipped_change_event_log(dataset, topic, partition, offset, cause);
    tracing::error!("{message}");
    runtime_metrics::acceleration::record_cdc_decode_error(dataset);
    if let Some(status) = runtime_status {
        status.mark_changes_decode_degraded(&TableReference::parse_str(dataset), message);
    }
}

/// Decodes one change event, or returns the cause to log for skipping it (see
/// [`crate::debezium::arrow::Error::skip_cause`]).
fn decode_one_change(
    schema: &SchemaRef,
    primary_keys: &[String],
    change: &ChangeEvent,
    projection: Option<&SchemaProjection>,
    column_defaults: &ColumnDefaults,
) -> Result<ChangeBatch, Cow<'static, str>> {
    let source_commit_ts_ms = event_commit_ts_ms(change);
    changes::to_change_batch_with_defaults(
        schema,
        primary_keys,
        change,
        projection,
        column_defaults,
    )
    .map(|batch| batch.with_source_commit_ts_ms(Some(source_commit_ts_ms)))
    .map_err(|e| e.skip_cause())
}

/// Whether the fields of `key` are exactly the `primary_keys` rows are stored by. Only
/// then does a tombstone name the rows to delete: a key with fewer or other fields can
/// match rows the source still has.
fn key_identifies_rows(key: &ChangeEventKey, primary_keys: &[String]) -> bool {
    let fields = key.get_primary_key();
    !primary_keys.is_empty()
        && fields.len() == primary_keys.len()
        && primary_keys.iter().all(|column| fields.contains(column))
}

/// Decodes the delete a tombstone for `key` stands for, as [`decode_one_change`] decodes
/// an event.
fn decode_tombstone(
    schemas: &ChunkSchemas,
    primary_keys: &[String],
    key: &ChangeEventKey,
    projection: Option<&SchemaProjection>,
) -> Result<ChangeBatch, Cow<'static, str>> {
    changes::to_change_batch(
        &schemas.nullable_table,
        primary_keys,
        &ChangeEvent::delete_of_key(key),
        projection,
    )
    .map_err(|e| e.skip_cause())
}

fn concat_decoded_change_batches(
    schema: &SchemaRef,
    primary_keys: &[String],
    projection: Option<&SchemaProjection>,
    mut batches: Vec<ChangeBatch>,
) -> Result<ChangeBatch, cdc::StreamError> {
    match batches.len() {
        0 => changes::vector_to_change_batch(schema, primary_keys, &[], projection).map_err(|e| {
            cdc::StreamError::Connector {
                connector: "Debezium",
                source: Box::new(e),
            }
        }),
        1 => Ok(batches.swap_remove(0)),
        _ => {
            let record_schema = batches[0].record.schema();
            let combined =
                arrow::compute::concat_batches(&record_schema, batches.iter().map(|b| &b.record))
                    .map_err(|e| cdc::StreamError::Arrow(e.to_string()))?;
            let source_commit_ts_ms = batches
                .iter()
                .filter_map(ChangeBatch::source_commit_ts_ms)
                .max();
            ChangeBatch::try_new(combined)
                .map(|batch| batch.with_source_commit_ts_ms(source_commit_ts_ms))
                .map_err(|e| cdc::StreamError::External(e.to_string()))
        }
    }
}

fn decode_debezium_chunk(
    ctx: DecodeChunk<'_>,
    messages: &[KafkaMessage<'static, ChangeEventKey, Option<ChangeEvent>>],
    extra_offsets: &[(String, i32, i64)],
    catch_up: &mut CatchUp,
    deletes: &mut LastDeletes,
) -> Result<ChangeEnvelope, cdc::StreamError> {
    let mut decoded = Vec::with_capacity(messages.len());
    let mut holds_tombstones = false;
    for message in messages {
        let previous = deletes.remove(&message.partition());
        let batch = match (message.value(), message.key()) {
            (Some(change), key) => {
                let batch = decode_one_change(
                    &ctx.schemas.table,
                    ctx.primary_keys,
                    change,
                    ctx.projection,
                    ctx.column_defaults,
                );
                if let (Op::Delete, Some(key)) = (change.payload.op, key) {
                    deletes.insert(
                        message.partition(),
                        LastDelete {
                            key: key.payload.clone(),
                            offset: message.offset(),
                            refused: batch.is_err(),
                        },
                    );
                }
                batch
            }
            (None, Some(key))
                if previous.is_none_or(|delete| delete.key != key.payload)
                    && key_identifies_rows(key, ctx.primary_keys) =>
            {
                holds_tombstones = true;
                decode_tombstone(ctx.schemas, ctx.primary_keys, key, ctx.projection)
            }
            (None, _) => continue,
        };
        match batch {
            Ok(batch) => decoded.push(batch),
            Err(cause) => report_skipped_change_event(
                ctx.dataset_name,
                message.topic(),
                message.partition(),
                message.offset(),
                &cause,
                ctx.runtime_status,
            ),
        }
    }

    let nullable = |batch: ChangeBatch| {
        batch
            .with_nullable_data(&ctx.schemas.changes)
            .map_err(|e| cdc::StreamError::Arrow(e.to_string()))
    };
    // A tombstone's batch is nullable already, and only batches of one schema can be
    // concatenated.
    if holds_tombstones {
        decoded = decoded
            .into_iter()
            .map(nullable)
            .collect::<Result<_, _>>()?;
    }
    let change_batch = nullable(concat_decoded_change_batches(
        &ctx.schemas.nullable_table,
        ctx.primary_keys,
        ctx.projection,
        decoded,
    )?)?;
    let awaits_its_tombstone = |partition: i32, offset: i64| {
        deletes
            .get(&partition)
            .is_some_and(|delete| delete.refused && delete.offset == offset)
    };
    let positions = messages
        .iter()
        .filter(|message| !awaits_its_tombstone(message.partition(), message.offset()))
        .map(|message| {
            (
                message.topic().to_string(),
                message.partition(),
                message.offset(),
            )
        })
        .chain(extra_offsets.iter().cloned());
    let committer = MessageBatchCommitter::from_offsets(ctx.consumer, positions)
        .with_offset_commit_hook(ctx.offset_commit_hook);

    Ok(ChangeEnvelope::new(
        Box::new(committer),
        change_batch,
        catch_up.mark_ready(),
    ))
}

#[async_trait]
impl TableProvider for DebeziumKafka {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.constraints.as_ref()
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(EmptyExec::new(project_schema(
            &self.schema,
            projection,
        )?)))
    }
}

#[cfg(test)]
mod tests {
    use super::{DebeziumKafka, decode_one_change, skipped_change_event_log};
    use crate::cdc::CommitError;
    use crate::debezium::{arrow::ColumnDefaults, change_event::ChangeEvent};
    use crate::kafka::{
        KafkaConsumer, KafkaOffset, KafkaOffsetCommitHook,
        tests::{cluster_holding_messages, mock_cluster_config},
    };
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
    use std::sync::Arc;
    use tokio::time::Duration;
    use tokio_stream::StreamExt;

    const SECRET: &str = "s3cr3t-token-value";

    /// The columns of the test table: a key, and a required column a key does not hold.
    fn orders_schema(key_type: DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", key_type, false),
            Field::new("v", DataType::Utf8, false),
        ]))
    }

    /// A Debezium message key whose one field is `field`, declared as `declared`.
    fn key(field: &str, declared: &serde_json::Value, value: i64) -> String {
        let mut declared = declared.clone();
        declared["field"] = field.into();
        declared["optional"] = false.into();
        serde_json::json!({
            "schema": {"type": "struct", "optional": false, "name": "s.t.Key", "fields": [declared]},
            "payload": {field: value}
        })
        .to_string()
    }

    fn event(op: &str, declared: &serde_json::Value, id: i64) -> String {
        let mut declared = declared.clone();
        declared["field"] = "id".into();
        let row = |image: &str| {
            serde_json::json!({"type": "struct", "optional": true, "field": image, "fields": [
                declared, {"type": "string", "optional": false, "field": "v"}
            ]})
        };
        let image = serde_json::json!({"id": id, "v": "x"});
        let (before, after) = match op {
            "d" => (image, serde_json::Value::Null),
            _ => (serde_json::Value::Null, image),
        };
        serde_json::json!({
            "schema": {"type": "struct", "optional": false, "name": "s.t.Envelope",
                "fields": [row("before"), row("after")]},
            "payload": {"before": before, "after": after, "op": op, "ts_ms": 5, "transaction": null}
        })
        .to_string()
    }

    /// Reads a topic holding `messages` until the dataset is ready, `batch_size` messages
    /// at a time. Returns each change as `op id v`.
    async fn changes_of(
        id_type: DataType,
        batch_size: usize,
        messages: &[(String, Option<String>)],
    ) -> Vec<String> {
        use arrow::util::display::{ArrayFormatter, FormatOptions};

        let messages: Vec<_> = messages
            .iter()
            .map(|(key, payload)| (Some(key.as_str()), payload.as_deref()))
            .collect();
        let cluster = cluster_holding_messages(&messages);
        let consumer = KafkaConsumer::create_for_dataset("t", None, &mock_cluster_config(&cluster))
            .expect("consumer");
        consumer.subscribe("t").expect("subscribe");
        let table = DebeziumKafka::new(
            orders_schema(id_type),
            vec!["id".to_string()],
            consumer,
            (batch_size, Duration::from_millis(500)),
            None,
        );
        let mut stream = table.stream_changes();
        let mut changes = Vec::new();
        loop {
            let envelope = tokio::time::timeout(Duration::from_secs(60), stream.next())
                .await
                .expect("the dataset is ready within a minute")
                .expect("the stream stays open")
                .expect("no stream error");
            let batch = envelope.change_batch().expect("change batch");
            let data = batch.data_batch();
            let options = FormatOptions::default().with_null("NULL");
            let columns: Vec<_> = data
                .columns()
                .iter()
                .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).expect("formatter"))
                .collect();
            for row in 0..batch.record.num_rows() {
                assert_eq!(batch.primary_keys(row), ["id"]);
                changes.push(format!(
                    "{} {} {}",
                    batch.op(row),
                    columns[0].value(row),
                    columns[1].value(row)
                ));
            }
            if envelope.is_dataset_ready() {
                return changes;
            }
        }
    }

    /// Compaction removes the event of a delete and keeps its tombstone, so a tombstone
    /// alone deletes the row of its key. One that follows the event of the same delete
    /// adds nothing, and one whose key is not the table's key names no row to delete.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_tombstone_deletes_the_row_of_its_key() {
        let int64 = serde_json::json!({"type": "int64"});
        let messages = [
            (key("id", &int64, 1), Some(event("c", &int64, 1))),
            (key("id", &int64, 2), Some(event("c", &int64, 2))),
            (key("id", &int64, 1), None),
            (key("id", &int64, 2), Some(event("d", &int64, 2))),
            (key("id", &int64, 2), None),
            (key("other", &int64, 3), None),
            (key("id", &int64, 3), Some(event("c", &int64, 3))),
        ];
        for batch_size in [1, 100] {
            assert_eq!(
                changes_of(DataType::Int64, batch_size, &messages).await,
                ["c 1 x", "c 2 x", "d 1 NULL", "d 2 x", "c 3 x"],
                "batches of {batch_size}"
            );
        }
    }

    /// The tombstone after a delete event that is refused does not delete by the key
    /// alone what the event was refused for: by its key, the event can name another row
    /// than the one the source deleted (see
    /// `a_delete_whose_before_image_cannot_be_read_is_skipped_with_its_cause`).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_tombstone_after_a_refused_delete_deletes_nothing() {
        let int64 = serde_json::json!({"type": "int64"});
        let refused = event("d", &int64, 1).replace(r#""v":"x""#, r#""v":5"#);
        let messages = [
            (key("id", &int64, 1), Some(event("c", &int64, 1))),
            (key("id", &int64, 1), Some(refused)),
            (key("id", &int64, 1), None),
            (key("id", &int64, 2), Some(event("c", &int64, 2))),
        ];
        for batch_size in [1, 100] {
            assert_eq!(
                changes_of(DataType::Int64, batch_size, &messages).await,
                ["c 1 x", "c 2 x"],
                "batches of {batch_size}"
            );
        }
    }

    /// Records the offsets each commit acknowledges.
    #[derive(Default)]
    struct RecordedCommits(parking_lot::Mutex<Vec<Vec<i64>>>);

    #[async_trait::async_trait]
    impl KafkaOffsetCommitHook for RecordedCommits {
        async fn commit_offsets(&self, offsets: &[KafkaOffset]) -> Result<(), CommitError> {
            self.0
                .lock()
                .push(offsets.iter().map(|o| o.offset).collect());
            Ok(())
        }
    }

    /// A refused delete is acknowledged with the partition's next message, so a restart
    /// between it and its tombstone reads both again and the tombstone still deletes
    /// nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_delete_is_acknowledged_with_the_message_after_it() {
        let int64 = serde_json::json!({"type": "int64"});
        let refused = |id| event("d", &int64, id).replace(r#""v":"x""#, r#""v":5"#);
        let messages = [
            (key("id", &int64, 1), Some(refused(1))),
            (key("id", &int64, 1), None),
            (key("id", &int64, 2), Some(event("c", &int64, 2))),
            (key("id", &int64, 2), Some(event("d", &int64, 2))),
            (key("id", &int64, 3), Some(refused(3))),
        ];
        let messages: Vec<_> = messages
            .iter()
            .map(|(key, payload)| (Some(key.as_str()), payload.as_deref()))
            .collect();
        let cluster = cluster_holding_messages(&messages);
        let consumer = KafkaConsumer::create_for_dataset("t", None, &mock_cluster_config(&cluster))
            .expect("consumer");
        consumer.subscribe("t").expect("subscribe");
        let commits = Arc::new(RecordedCommits::default());
        let table = DebeziumKafka::new(
            orders_schema(DataType::Int64),
            vec!["id".to_string()],
            consumer,
            (1, Duration::from_millis(500)),
            None,
        )
        .with_offset_commit_hook(Arc::clone(&commits) as Arc<dyn KafkaOffsetCommitHook>);
        let mut stream = table.stream_changes();
        loop {
            let envelope = tokio::time::timeout(Duration::from_secs(60), stream.next())
                .await
                .expect("the dataset is ready within a minute")
                .expect("the stream stays open")
                .expect("no stream error");
            let ready = envelope.is_dataset_ready();
            envelope.commit().await.expect("commit");
            if ready {
                break;
            }
        }
        assert_eq!(
            *commits.0.lock(),
            [vec![], vec![1], vec![2], vec![3], vec![]]
        );
    }

    /// A key inserted again after its delete is stored: the tombstone applies in the
    /// order of the topic.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_row_inserted_after_its_tombstone_is_kept() {
        let int64 = serde_json::json!({"type": "int64"});
        let messages = [
            (key("id", &int64, 1), None),
            (key("id", &int64, 1), Some(event("c", &int64, 1))),
        ];
        assert_eq!(
            changes_of(DataType::Int64, 100, &messages).await,
            ["d 1 NULL", "c 1 x"]
        );
    }

    /// A tombstone's key is read in the unit its schema gives, as an event's row is.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_tombstone_reads_a_timestamp_key_as_an_event_does() {
        let micros = serde_json::json!(
            {"type": "int64", "name": "io.debezium.time.MicroTimestamp", "version": 1}
        );
        let at = 1_700_000_000_123_456;
        let messages = [
            (key("id", &micros, at), Some(event("c", &micros, at))),
            (key("id", &micros, at), None),
        ];
        assert_eq!(
            changes_of(
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                100,
                &messages
            )
            .await,
            [
                "c 2023-11-14T22:13:20.123456 x",
                "d 2023-11-14T22:13:20.123456 NULL"
            ]
        );
    }

    /// Regression test for #17751 on the Kafka path: an event whose value its
    /// column cannot hold decodes to no batch, so it is skipped and reported,
    /// where it used to be applied with a NULL in that column. The logged cause
    /// names the column and both types, and nothing of the row.
    #[test]
    fn an_event_with_a_value_of_the_wrong_type_is_skipped_with_its_cause() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Float64, true),
        ]));
        let change: ChangeEvent = serde_json::from_value(serde_json::json!({
            "schema": {"type": "struct", "fields": [], "optional": false, "name": "s"},
            "payload": {
                "before": {"id": 20, "amount": 50.0},
                "after": {"id": 20, "amount": SECRET},
                "source": {
                    "version": "x", "connector": "x", "name": "x", "ts_ms": 0,
                    "snapshot": "false", "db": "x", "table": "x"
                },
                "op": "u",
                "ts_ms": 0,
                "transaction": null
            }
        }))
        .expect("valid change event");

        let cause = decode_one_change(
            &schema,
            &["id".to_string()],
            &change,
            None,
            &ColumnDefaults::new(),
        )
        .expect_err("a string must not decode into a Float64 column");
        assert_eq!(
            cause,
            "column_type_mismatch: column 'amount' is declared `Float64`, but a change event carries a string for it"
        );
        assert_eq!(
            skipped_change_event_log("orders", "dbserver1.public.orders", 0, 42, &cause),
            "Failed to decode a change event for dataset 'orders' from Kafka topic 'dbserver1.public.orders' partition 0 offset 42, so that event was skipped and the dataset is Error until a full refresh or restart. Cause: column_type_mismatch: column 'amount' is declared `Float64`, but a change event carries a string for it. See: https://spiceai.org/docs/components/data-connectors/debezium"
        );
    }

    /// A delete is skipped like any other event when its `before` image has a
    /// value its column cannot hold. This is the delete a Debezium connector
    /// sent for the row `(7, 40000)` after its source widened `version` to an
    /// integer and made the primary key `(id, version)`, read with the table's
    /// earlier schema, where `version` is a `smallint` and the key is `id`. By
    /// `id` alone it names the row `(7, 1)`, which the source still has.
    #[test]
    fn a_delete_whose_before_image_cannot_be_read_is_skipped_with_its_cause() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("version", DataType::Int16, false),
        ]));
        let change: ChangeEvent = serde_json::from_value(serde_json::json!({
            "schema": {"type": "struct", "fields": [], "optional": false, "name": "s"},
            "payload": {
                "before": {"id": 7, "version": 40000},
                "after": null,
                "source": {
                    "version": "x", "connector": "x", "name": "x", "ts_ms": 0,
                    "snapshot": "false", "db": "x", "table": "x"
                },
                "op": "d",
                "ts_ms": 0,
                "transaction": null
            }
        }))
        .expect("valid change event");

        let cause = decode_one_change(
            &schema,
            &["id".to_string()],
            &change,
            None,
            &ColumnDefaults::new(),
        )
        .expect_err("a delete must not go by `id` when `version` cannot be read");

        assert_eq!(
            cause,
            "column_type_mismatch: column 'version' is declared `Int16`, but a change event carries an integer outside the range of `Int16` for it"
        );
    }

    #[test]
    fn skipped_change_event_log_names_location_and_kind_without_payload() {
        let log = skipped_change_event_log(
            "orders",
            "dbserver1.public.orders",
            0,
            42,
            "missing_required_field",
        );
        assert!(log.contains("dataset 'orders'"));
        assert!(log.contains("topic 'dbserver1.public.orders'"));
        assert!(log.contains("partition 0"));
        assert!(log.contains("offset 42"));
        assert!(log.contains("missing_required_field"));
        assert!(log.contains("https://spiceai.org/docs/components/data-connectors/debezium"));
        assert!(
            !log.contains(SECRET),
            "skip log must not include payload values, got: {log}"
        );
    }
}
