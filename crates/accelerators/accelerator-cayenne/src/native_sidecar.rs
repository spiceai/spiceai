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

//! The sidecar stores of a dataset in the object-native metastore, which
//! `runtime.params.cayenne_vnext: enabled` selects.
//!
//! The runtime's bookkeeping for a dataset (a CDC connector's applied position, the
//! dataset schema checkpoint) is committed through the same head log as the
//! dataset's metadata, as keyed values in the catalog. A write is durable before
//! the caller moves on, as with the `SQLite` sidecar: on its own it is one commit,
//! and inside a CDC checkpoint it joins the checkpoint's record, so a source
//! position commits with the data it covers.

use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use cayenne::{catalog::CatalogError, metastore::object_native::ObjectNativeCatalog};
use runtime_acceleration::{
    dataset_checkpoint::{
        DatasetCheckpointer, OwedRefresh, OwedRefreshStore, deserialize_schema, serialize_schema,
    },
    sidecar::{AcceleratorSidecar, SourcePositions},
    snapshot::SnapshotBehavior,
};
use runtime_checkpoint_api::{
    BlobCheckpoint, BlobCheckpointStore, CheckpointError,
    debezium::{DebeziumCheckpoint, DebeziumCheckpointStore},
    kafka::{KafkaCheckpoint, KafkaCheckpointStore, KafkaOffset},
    mongodb::{MongoCheckpointMetadata, MongoCheckpointStore},
    mysql_binlog::{MySqlBinlogCheckpoint, MySqlBinlogStore},
};
use serde_json::{Map, Value, json};

const DATASET_CHECKPOINT: &str = "spice_sys_dataset_checkpoint";

fn store_error(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> CheckpointError {
    CheckpointError::Store {
        source: source.into(),
    }
}

/// The keyed-value view of the native catalog both stores write through.
#[derive(Clone)]
struct Values {
    catalog: Arc<ObjectNativeCatalog>,
    key: String,
}

impl Values {
    async fn get(&self) -> Result<Option<Value>, CheckpointError> {
        match self
            .catalog
            .sidecar_value(&self.key)
            .await
            .map_err(store_error)?
        {
            Some(bytes) => Ok(Some(serde_json::from_slice(&bytes).map_err(store_error)?)),
            None => Ok(None),
        }
    }

    /// The value and the per-partition offsets, as one commit.
    async fn set_with_offsets(
        &self,
        value: &Value,
        offsets: &[KafkaOffset],
    ) -> Result<(), CheckpointError> {
        let bytes = serde_json::to_vec(value).map_err(store_error)?;
        self.catalog
            .set_sidecar_value_and_counters(&self.key, Some(Some(bytes)), &offset_counters(offsets))
            .await
            .map_err(store_error)
    }

    /// The value, recording `value` first when there is none and this instance
    /// writes the dataset's log; `None` on a replica when there is none yet.
    async fn get_or_record(&self, value: &Value) -> Result<Option<Value>, CheckpointError> {
        let bytes = serde_json::to_vec(value).map_err(store_error)?;
        self.catalog
            .sidecar_value_or_record(&self.key, || bytes)
            .await
            .map_err(store_error)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(store_error))
            .transpose()
    }

    async fn advance_offsets(&self, offsets: &[KafkaOffset]) -> Result<(), CheckpointError> {
        self.catalog
            .advance_sidecar_counters(&self.key, &offset_counters(offsets))
            .await
            .map_err(store_error)
    }

    async fn offsets(&self) -> Result<Vec<KafkaOffset>, CheckpointError> {
        self.catalog
            .sidecar_counters(&self.key)
            .await
            .map_err(store_error)?
            .into_iter()
            .map(|(name, offset)| {
                let (topic, partition) = name
                    .rsplit_once('/')
                    .ok_or_else(|| store_error(format!("offset name '{name}' has no partition")))?;
                Ok(KafkaOffset {
                    topic: topic.to_string(),
                    partition: partition.parse().map_err(store_error)?,
                    offset,
                })
            })
            .collect()
    }

    async fn set(&self, value: Option<&Value>) -> Result<(), CheckpointError> {
        let bytes = value
            .map(serde_json::to_vec)
            .transpose()
            .map_err(store_error)?;
        self.catalog
            .set_sidecar_value(&self.key, bytes)
            .await
            .map_err(store_error)
    }

    /// Replaces the value with the one `change` makes of it, or keeps it when `change`
    /// returns `None`. No other write of the value lands in between, and a value it
    /// returns is committed even when it is the one held.
    async fn update(
        &self,
        change: impl FnOnce(Option<Map<String, Value>>) -> Option<Map<String, Value>> + Send,
    ) -> Result<(), CheckpointError> {
        let caused_by = |source: serde_json::Error| CatalogError::InvalidOperationCausedBy {
            source: Box::new(source),
        };
        self.catalog
            .update_sidecar_value(&self.key, |held| {
                let held = held
                    .map(serde_json::from_slice)
                    .transpose()
                    .map_err(caused_by)?;
                change(held)
                    .map(|value| serde_json::to_vec(&value))
                    .transpose()
                    .map_err(caused_by)
            })
            .await
            .map_err(store_error)
    }
}

/// Offsets are kept as counters named `<topic>/<partition>`; a Kafka topic name
/// cannot contain `/`. The catalog keeps the higher of two writes, as the SQL
/// stores' `MAX()` does.
fn offset_counters(offsets: &[KafkaOffset]) -> Vec<(String, i64)> {
    offsets
        .iter()
        .map(|o| (format!("{}/{}", o.topic, o.partition), o.offset))
        .collect()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

fn time_of(value: &Value, field: &str) -> Option<SystemTime> {
    value
        .get(field)
        .and_then(Value::as_u64)
        .and_then(|secs| UNIX_EPOCH.checked_add(Duration::from_secs(secs)))
}

/// One dataset's sidecar in the native catalog.
pub(crate) struct NativeSidecar {
    catalog: Arc<ObjectNativeCatalog>,
    dataset_name: String,
}

impl NativeSidecar {
    pub(crate) fn new(catalog: Arc<ObjectNativeCatalog>, dataset_name: String) -> Self {
        Self {
            catalog,
            dataset_name,
        }
    }

    fn values(&self, table: &str) -> Values {
        Values {
            catalog: Arc::clone(&self.catalog),
            key: format!("{table}/{}", self.dataset_name),
        }
    }
}

#[async_trait]
impl AcceleratorSidecar for NativeSidecar {
    fn blob_checkpoint_store(
        &self,
        table_name: &'static str,
    ) -> Result<Arc<dyn BlobCheckpointStore>, CheckpointError> {
        Ok(Arc::new(NativeBlobStore(self.values(table_name))))
    }

    fn kafka_checkpoint_store(&self) -> Result<Arc<dyn KafkaCheckpointStore>, CheckpointError> {
        Ok(Arc::new(NativeKafkaStore(self.values("spice_sys_kafka"))))
    }

    fn debezium_checkpoint_store(
        &self,
    ) -> Result<Arc<dyn DebeziumCheckpointStore>, CheckpointError> {
        Ok(Arc::new(NativeDebeziumStore(
            self.values("spice_sys_debezium"),
        )))
    }

    fn mysql_binlog_store(&self) -> Result<Arc<dyn MySqlBinlogStore>, CheckpointError> {
        Ok(Arc::new(NativeMySqlBinlogStore(
            self.values("spice_sys_mysql_binlog"),
        )))
    }

    fn mongo_checkpoint_store(&self) -> Result<Arc<dyn MongoCheckpointStore>, CheckpointError> {
        Ok(Arc::new(NativeMongoStore(self.values("spice_sys_mongodb"))))
    }

    async fn dataset_checkpointer(
        &self,
        _snapshot_behavior: SnapshotBehavior,
    ) -> Result<Arc<dyn DatasetCheckpointer>, CheckpointError> {
        // Snapshots are not supported under the native catalog, so the behavior is
        // not consulted.
        Ok(Arc::new(NativeDatasetCheckpointer(
            self.values(DATASET_CHECKPOINT),
        )))
    }

    /// Clears nothing: the native catalog keeps Kafka offsets as counters that only
    /// move up, so a cleared position would come back with the next write.
    async fn clear_source_positions(&self) -> Result<(), CheckpointError> {
        Ok(())
    }

    /// Snapshots are not supported under the native catalog.
    async fn export_source_positions(&self) -> Result<Option<SourcePositions>, CheckpointError> {
        Ok(None)
    }

    async fn import_source_positions(
        &self,
        _positions: Option<&SourcePositions>,
    ) -> Result<(), CheckpointError> {
        Err(store_error(
            "the object-native Cayenne metastore does not restore snapshots",
        ))
    }
}

/// `{ "data": <payload>, "updated_at": <unix seconds> }`.
struct NativeBlobStore(Values);

#[async_trait]
impl BlobCheckpointStore for NativeBlobStore {
    async fn get(&self) -> Result<Option<BlobCheckpoint>, CheckpointError> {
        let Some(value) = self.0.get().await? else {
            return Ok(None);
        };
        let data = value
            .get("data")
            .and_then(Value::as_str)
            .ok_or_else(|| store_error("blob checkpoint has no data"))?
            .to_string();
        Ok(Some(BlobCheckpoint {
            data,
            updated_at: time_of(&value, "updated_at"),
        }))
    }

    async fn upsert(&self, data: &str) -> Result<(), CheckpointError> {
        self.0
            .set(Some(&json!({ "data": data, "updated_at": now_secs() })))
            .await
    }

    async fn delete(&self) -> Result<(), CheckpointError> {
        self.0.set(None).await
    }
}

fn text(value: &Value, field: &str) -> Result<String, CheckpointError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .ok_or_else(|| store_error(format!("checkpoint has no '{field}'")))
}

/// `{ "consumer_group_id", "topic", "schema_json" }`, plus one counter per
/// `(topic, partition)` offset.
struct NativeKafkaStore(Values);

#[async_trait]
impl KafkaCheckpointStore for NativeKafkaStore {
    async fn get(&self) -> Result<Option<KafkaCheckpoint>, CheckpointError> {
        let Some(value) = self.0.get().await? else {
            return Ok(None);
        };
        self.checkpoint(&value).await.map(Some)
    }

    async fn upsert(&self, checkpoint: &KafkaCheckpoint) -> Result<(), CheckpointError> {
        self.0
            .set_with_offsets(&kafka_value(checkpoint), &checkpoint.offsets)
            .await
    }

    async fn get_or_record(
        &self,
        checkpoint: &KafkaCheckpoint,
    ) -> Result<Option<KafkaCheckpoint>, CheckpointError> {
        if !checkpoint.offsets.is_empty() {
            return Err(store_error(
                "a recorded Kafka checkpoint starts with no offsets",
            ));
        }
        match self.0.get_or_record(&kafka_value(checkpoint)).await? {
            Some(value) => self.checkpoint(&value).await.map(Some),
            None => Ok(None),
        }
    }

    async fn upsert_offsets(&self, offsets: &[KafkaOffset]) -> Result<(), CheckpointError> {
        self.0.advance_offsets(offsets).await
    }
}

impl NativeKafkaStore {
    async fn checkpoint(&self, value: &Value) -> Result<KafkaCheckpoint, CheckpointError> {
        Ok(KafkaCheckpoint {
            consumer_group_id: text(value, "consumer_group_id")?,
            topic: text(value, "topic")?,
            schema_json: text(value, "schema_json")?,
            offsets: self.0.offsets().await?,
        })
    }
}

fn kafka_value(checkpoint: &KafkaCheckpoint) -> Value {
    json!({
        "consumer_group_id": checkpoint.consumer_group_id,
        "topic": checkpoint.topic,
        "schema_json": checkpoint.schema_json,
    })
}

/// `{ "consumer_group_id", "topic", "primary_keys", "schema_fields_json" }`, plus
/// one counter per `(topic, partition)` offset.
struct NativeDebeziumStore(Values);

#[async_trait]
impl DebeziumCheckpointStore for NativeDebeziumStore {
    async fn get(&self) -> Result<Option<DebeziumCheckpoint>, CheckpointError> {
        let Some(value) = self.0.get().await? else {
            return Ok(None);
        };
        self.checkpoint(&value).await.map(Some)
    }

    async fn upsert(&self, checkpoint: &DebeziumCheckpoint) -> Result<(), CheckpointError> {
        self.0
            .set_with_offsets(&debezium_value(checkpoint), &checkpoint.offsets)
            .await
    }

    async fn get_or_record(
        &self,
        checkpoint: &DebeziumCheckpoint,
    ) -> Result<Option<DebeziumCheckpoint>, CheckpointError> {
        if !checkpoint.offsets.is_empty() {
            return Err(store_error(
                "a recorded Debezium checkpoint starts with no offsets",
            ));
        }
        match self.0.get_or_record(&debezium_value(checkpoint)).await? {
            Some(value) => self.checkpoint(&value).await.map(Some),
            None => Ok(None),
        }
    }

    async fn upsert_offsets(&self, offsets: &[KafkaOffset]) -> Result<(), CheckpointError> {
        self.0.advance_offsets(offsets).await
    }
}

impl NativeDebeziumStore {
    async fn checkpoint(&self, value: &Value) -> Result<DebeziumCheckpoint, CheckpointError> {
        let primary_keys = value
            .get("primary_keys")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(store_error)?
            .ok_or_else(|| store_error("checkpoint has no 'primary_keys'"))?;
        Ok(DebeziumCheckpoint {
            consumer_group_id: text(value, "consumer_group_id")?,
            topic: text(value, "topic")?,
            primary_keys,
            schema_fields_json: text(value, "schema_fields_json")?,
            offsets: self.0.offsets().await?,
        })
    }
}

fn debezium_value(checkpoint: &DebeziumCheckpoint) -> Value {
    json!({
        "consumer_group_id": checkpoint.consumer_group_id,
        "topic": checkpoint.topic,
        "primary_keys": checkpoint.primary_keys,
        "schema_fields_json": checkpoint.schema_fields_json,
    })
}

/// [`MongoCheckpointMetadata`] as JSON, with the store's write time.
struct NativeMongoStore(Values);

#[async_trait]
impl MongoCheckpointStore for NativeMongoStore {
    async fn get(&self) -> Option<MongoCheckpointMetadata> {
        // An unreadable token is reported as absent, as the trait specifies.
        let value = self.0.get().await.ok()??;
        Some(MongoCheckpointMetadata {
            resume_token_json: value.get("resume_token_json")?.as_str()?.to_string(),
            cluster_time_ts: value.get("cluster_time_ts").and_then(Value::as_i64),
            schema_json: value
                .get("schema_json")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            updated_at: time_of(&value, "updated_at"),
        })
    }

    async fn upsert(&self, metadata: &MongoCheckpointMetadata) -> Result<(), CheckpointError> {
        // Saving the token already held commits nothing, so a committer that
        // recorded its token with the data does not commit it again.
        if let Ok(Some(current)) = self.0.get().await
            && current.get("resume_token_json").and_then(Value::as_str)
                == Some(metadata.resume_token_json.as_str())
            && current.get("cluster_time_ts").and_then(Value::as_i64) == metadata.cluster_time_ts
            && current.get("schema_json").and_then(Value::as_str) == metadata.schema_json.as_deref()
        {
            return Ok(());
        }
        self.0
            .set(Some(&json!({
                "resume_token_json": metadata.resume_token_json,
                "cluster_time_ts": metadata.cluster_time_ts,
                "schema_json": metadata.schema_json,
                "updated_at": now_secs(),
            })))
            .await
    }

    async fn delete(&self) -> Result<(), CheckpointError> {
        self.0.set(None).await
    }
}

/// The `SQLite` `spice_sys_mysql_binlog` row's columns, as one JSON object.
struct NativeMySqlBinlogStore(Values);

#[async_trait]
impl MySqlBinlogStore for NativeMySqlBinlogStore {
    async fn get(&self) -> Option<MySqlBinlogCheckpoint> {
        // An unreadable position is reported as absent; see the trait.
        let value = self.0.get().await.ok()??;
        let text = |field: &str| {
            value
                .get(field)
                .and_then(Value::as_str)
                .map(ToString::to_string)
        };
        Some(MySqlBinlogCheckpoint {
            binlog_file: text("binlog_file")?,
            binlog_pos: value.get("binlog_pos").and_then(Value::as_u64)?,
            schema_json: text("schema_json"),
            gtid_executed: text("gtid_executed"),
            cursor_type: text("cursor_type"),
            updated_at: time_of(&value, "updated_at"),
        })
    }

    async fn upsert(&self, checkpoint: &MySqlBinlogCheckpoint) -> Result<(), CheckpointError> {
        self.0
            .set(Some(&json!({
                "binlog_file": checkpoint.binlog_file,
                "binlog_pos": checkpoint.binlog_pos,
                "schema_json": checkpoint.schema_json,
                "gtid_executed": checkpoint.gtid_executed,
                "cursor_type": checkpoint.cursor_type,
                "updated_at": now_secs(),
            })))
            .await
    }

    async fn delete(&self) -> Result<(), CheckpointError> {
        self.0.set(None).await
    }
}

/// The field of a dataset's checkpoint that holds its [`OwedRefresh`].
const REFRESH_OWED: &str = "refresh_owed";

/// `{ "schema_json", "refresh_sql", "updated_at" }`, as the `SQLite` checkpoint row, and
/// [`REFRESH_OWED`] while a requested refresh has not ended.
///
/// Every write changes the fields it is about and keeps the others, those of a newer
/// version included.
struct NativeDatasetCheckpointer(Values);

/// The fields a completed refresh writes.
fn refreshed(
    schema: &SchemaRef,
    refresh_sql: Option<&str>,
) -> runtime_acceleration::dataset_checkpoint::Result<[(String, Value); 3]> {
    Ok([
        ("schema_json".to_string(), serialize_schema(schema)?.into()),
        ("refresh_sql".to_string(), refresh_sql.into()),
        ("updated_at".to_string(), now_secs().into()),
    ])
}

/// `value` with `schema_json`, or `None` when it has it already.
fn with_schema(mut value: Map<String, Value>, schema_json: String) -> Option<Map<String, Value>> {
    let schema_json = Value::String(schema_json);
    if value.get("schema_json") == Some(&schema_json) {
        return None;
    }
    value.insert("schema_json".to_string(), schema_json);
    Some(value)
}

/// `value` with `owed` as its [`REFRESH_OWED`], or without one.
fn with_owed(mut value: Map<String, Value>, owed: Option<Value>) -> Map<String, Value> {
    match owed {
        Some(owed) => value.insert(REFRESH_OWED.to_string(), owed),
        None => value.remove(REFRESH_OWED),
    };
    value
}

#[async_trait]
impl DatasetCheckpointer for NativeDatasetCheckpointer {
    async fn exists(&self) -> bool {
        // A value without `updated_at` holds a schema `record_schema` recorded, not a refresh.
        matches!(self.0.get().await, Ok(Some(value)) if value.get("updated_at").is_some())
    }

    async fn checkpoint(
        &self,
        schema: &SchemaRef,
        refresh_sql: Option<&str>,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        let refreshed = refreshed(schema, refresh_sql)?;
        self.0
            .update(|value| {
                let mut value = value.unwrap_or_default();
                value.extend(refreshed);
                Some(value)
            })
            .await
            .map_err(Into::into)
    }

    async fn get_schema(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<SchemaRef>> {
        let Some(value) = self.0.get().await? else {
            return Ok(None);
        };
        let json = value
            .get("schema_json")
            .and_then(Value::as_str)
            .ok_or_else(|| store_error("dataset checkpoint has no schema"))?;
        Ok(Some(deserialize_schema(json)?))
    }

    async fn last_checkpoint_time(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<SystemTime>> {
        Ok(self
            .0
            .get()
            .await?
            .and_then(|value| time_of(&value, "updated_at")))
    }

    async fn get_refresh_sql(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<String>> {
        Ok(self.0.get().await?.and_then(|value| {
            value
                .get("refresh_sql")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        }))
    }

    async fn set_schema(
        &self,
        schema: &SchemaRef,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        let schema_json = serialize_schema(schema)?;
        self.0
            // An absent checkpoint stays absent, so the refresh clock is not reset.
            .update(|value| with_schema(value?, schema_json))
            .await
            .map_err(Into::into)
    }

    async fn record_schema(
        &self,
        schema: &SchemaRef,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        let schema_json = serialize_schema(schema)?;
        self.0
            // A new value has no `updated_at`: it records the schema, not a refresh. An
            // existing one keeps its refresh time and refresh SQL.
            .update(|value| with_schema(value.unwrap_or_default(), schema_json))
            .await
            .map_err(Into::into)
    }

    async fn delete(&self) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        self.0.set(None).await.map_err(Into::into)
    }

    fn owed_refreshes(&self) -> Option<&dyn OwedRefreshStore> {
        Some(self)
    }
}

#[async_trait]
impl OwedRefreshStore for NativeDatasetCheckpointer {
    async fn owed_refresh(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<OwedRefresh>> {
        let Some(mut value) = self.0.get().await? else {
            return Ok(None);
        };
        let Some(owed) = value.get_mut(REFRESH_OWED) else {
            return Ok(None);
        };
        Ok(serde_json::from_value(owed.take())?)
    }

    async fn set_owed_refresh(
        &self,
        owed: Option<&OwedRefresh>,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        let owed = owed.map(serde_json::to_value).transpose()?;
        self.0
            .update(|value| {
                let value = value.filter(|value| value.contains_key("updated_at"))?;
                if owed.is_none() && !value.contains_key(REFRESH_OWED) {
                    return None;
                }
                Some(with_owed(value, owed))
            })
            .await
            .map_err(Into::into)
    }

    async fn checkpoint_with_owed_refresh(
        &self,
        schema: &SchemaRef,
        refresh_sql: Option<&str>,
        owed: Option<&OwedRefresh>,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        let refreshed = refreshed(schema, refresh_sql)?;
        let owed = owed.map(serde_json::to_value).transpose()?;
        self.0
            .update(|value| {
                let mut value = value.unwrap_or_default();
                value.extend(refreshed);
                Some(with_owed(value, owed))
            })
            .await
            .map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_table_providers::sql::db_connection_pool::{
        JoinPushDown, Mode, sqlitepool::SqliteConnectionPool,
    };
    use object_store::{memory::InMemory, path::Path};
    use runtime_checkpoint_sqlite::{
        SqliteDebeziumCheckpointStore, SqliteKafkaCheckpointStore, SqliteMongoCheckpointStore,
        SqliteMySqlBinlogStore,
    };

    async fn sidecars() -> (NativeSidecar, Arc<SqliteConnectionPool>, tempfile::TempDir) {
        let catalog = ObjectNativeCatalog::create(Arc::new(InMemory::new()), Path::from("catalog"))
            .await
            .expect("native catalog");
        let directory = tempfile::tempdir().expect("tempdir");
        let pool = SqliteConnectionPool::new(
            &directory.path().join("sidecar.db").to_string_lossy(),
            Mode::File,
            JoinPushDown::Disallow,
            Vec::new(),
            Duration::from_secs(5),
        )
        .await
        .expect("sqlite pool");
        (
            NativeSidecar::new(Arc::new(catalog), "orders".to_string()),
            Arc::new(pool),
            directory,
        )
    }

    fn offset(topic: &str, partition: i32, offset: i64) -> KafkaOffset {
        KafkaOffset {
            topic: topic.to_string(),
            partition,
            offset,
        }
    }

    fn sorted(mut offsets: Vec<KafkaOffset>) -> Vec<(String, i32, i64)> {
        offsets.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
        offsets
            .into_iter()
            .map(|o| (o.topic, o.partition, o.offset))
            .collect()
    }

    /// The same Kafka calls through the `SQLite` store and the native one give
    /// the same answers: offsets keep the higher value, and a regressing write
    /// does not move one back.
    #[tokio::test]
    async fn kafka_offsets_match_the_sqlite_store() {
        let (native, pool, _directory) = sidecars().await;
        let sqlite = SqliteKafkaCheckpointStore::new(pool, "orders".to_string());
        let native = native.kafka_checkpoint_store().expect("native kafka store");
        let stores: [&dyn KafkaCheckpointStore; 2] = [&sqlite, native.as_ref()];
        let checkpoint = KafkaCheckpoint {
            consumer_group_id: "group".to_string(),
            topic: "orders".to_string(),
            schema_json: "{}".to_string(),
            offsets: vec![offset("orders", 0, 10), offset("orders", 1, 5)],
        };
        let mut answers = Vec::new();
        for store in stores {
            assert!(store.get().await.expect("get").is_none());
            store.upsert(&checkpoint).await.expect("upsert");
            store
                .upsert_offsets(&[
                    offset("orders", 0, 7),
                    offset("orders", 1, 9),
                    offset("orders", 2, 1),
                ])
                .await
                .expect("upsert offsets");
            let got = store.get().await.expect("get").expect("checkpoint");
            answers.push((
                got.consumer_group_id,
                got.topic,
                got.schema_json,
                sorted(got.offsets),
            ));
        }
        assert_eq!(answers[0], answers[1]);
        assert_eq!(
            answers[1].3,
            [
                ("orders".to_string(), 0, 10),
                ("orders".to_string(), 1, 9),
                ("orders".to_string(), 2, 1)
            ]
        );
    }

    fn kafka_proposal(group: &str) -> KafkaCheckpoint {
        KafkaCheckpoint {
            consumer_group_id: group.to_string(),
            topic: "orders".to_string(),
            schema_json: "{}".to_string(),
            offsets: Vec::new(),
        }
    }

    fn debezium_proposal(group: &str) -> DebeziumCheckpoint {
        DebeziumCheckpoint {
            consumer_group_id: group.to_string(),
            topic: "server.public.orders".to_string(),
            primary_keys: vec!["o_id".to_string()],
            schema_fields_json: "[]".to_string(),
            offsets: Vec::new(),
        }
    }

    const REFUSED_KAFKA: &str =
        "Checkpoint store operation failed: a recorded Kafka checkpoint starts with no offsets";
    const REFUSED_DEBEZIUM: &str =
        "Checkpoint store operation failed: a recorded Debezium checkpoint starts with no offsets";

    /// Offsets written before metadata survive recording the first proposal.
    #[tokio::test]
    async fn kafka_get_or_record_reads_offsets_written_before_metadata() {
        let (native, pool, _directory) = sidecars().await;
        let sqlite = SqliteKafkaCheckpointStore::new(pool, "orders".to_string());
        let native = native.kafka_checkpoint_store().expect("native kafka store");
        let stores: [&dyn KafkaCheckpointStore; 2] = [&sqlite, native.as_ref()];
        let mut answers = Vec::new();
        for store in stores {
            store
                .upsert_offsets(&[offset("orders", 0, 42)])
                .await
                .expect("offsets precede metadata");
            assert!(store.get().await.expect("read without metadata").is_none());
            let got = store
                .get_or_record(&kafka_proposal("first"))
                .await
                .expect("record metadata")
                .expect("a writer records");
            answers.push((got.consumer_group_id, sorted(got.offsets)));
        }
        assert_eq!(answers[0], answers[1]);
        assert_eq!(
            answers[1],
            ("first".to_string(), vec![("orders".to_string(), 0, 42)])
        );
    }

    #[tokio::test]
    async fn debezium_get_or_record_reads_offsets_written_before_metadata() {
        let (native, pool, _directory) = sidecars().await;
        let sqlite = SqliteDebeziumCheckpointStore::new(pool, "orders".to_string());
        let native = native
            .debezium_checkpoint_store()
            .expect("native debezium store");
        let stores: [&dyn DebeziumCheckpointStore; 2] = [&sqlite, native.as_ref()];
        let topic = "server.public.orders";
        let mut answers = Vec::new();
        for store in stores {
            store
                .upsert_offsets(&[offset(topic, 0, 42)])
                .await
                .expect("offsets precede metadata");
            assert!(store.get().await.expect("read without metadata").is_none());
            let got = store
                .get_or_record(&debezium_proposal("first"))
                .await
                .expect("record metadata")
                .expect("a writer records");
            answers.push((got.consumer_group_id, sorted(got.offsets)));
        }
        assert_eq!(answers[0], answers[1]);
        assert_eq!(
            answers[1],
            ("first".to_string(), vec![(topic.to_string(), 0, 42)])
        );
    }

    /// `get_or_record` through the `SQLite` store and the native one gives the
    /// same answers: the first proposal recorded wins, a later proposal reads it
    /// back with the offsets advanced since, and a proposal that carries
    /// offsets is refused.
    #[tokio::test]
    async fn kafka_get_or_record_matches_the_sqlite_store() {
        let (native, pool, _directory) = sidecars().await;
        let sqlite = SqliteKafkaCheckpointStore::new(pool, "orders".to_string());
        let native = native.kafka_checkpoint_store().expect("native kafka store");
        let stores: [&dyn KafkaCheckpointStore; 2] = [&sqlite, native.as_ref()];
        let mut answers = Vec::new();
        for store in stores {
            let mut seen = Vec::new();
            for group in ["first", "second"] {
                let got = store
                    .get_or_record(&kafka_proposal(group))
                    .await
                    .expect("get or record")
                    .expect("a writer records");
                seen.push((got.consumer_group_id, sorted(got.offsets)));
            }
            store
                .upsert_offsets(&[offset("orders", 0, 7), offset("orders", 1, 3)])
                .await
                .expect("upsert offsets");
            let got = store
                .get_or_record(&kafka_proposal("third"))
                .await
                .expect("get or record")
                .expect("stored");
            seen.push((got.consumer_group_id, sorted(got.offsets)));
            let refused = store
                .get_or_record(&KafkaCheckpoint {
                    offsets: vec![offset("orders", 0, 1)],
                    ..kafka_proposal("fourth")
                })
                .await
                .expect_err("a proposal with offsets is refused");
            answers.push((seen, refused.to_string()));
        }
        assert_eq!(answers[0], answers[1]);
        assert_eq!(
            answers[1],
            (
                vec![
                    ("first".to_string(), vec![]),
                    ("first".to_string(), vec![]),
                    (
                        "first".to_string(),
                        vec![("orders".to_string(), 0, 7), ("orders".to_string(), 1, 3)]
                    ),
                ],
                REFUSED_KAFKA.to_string()
            )
        );
    }

    #[tokio::test]
    async fn debezium_get_or_record_matches_the_sqlite_store() {
        let (native, pool, _directory) = sidecars().await;
        let sqlite = SqliteDebeziumCheckpointStore::new(pool, "orders".to_string());
        let native = native
            .debezium_checkpoint_store()
            .expect("native debezium store");
        let stores: [&dyn DebeziumCheckpointStore; 2] = [&sqlite, native.as_ref()];
        let topic = "server.public.orders";
        let mut answers = Vec::new();
        for store in stores {
            let mut seen = Vec::new();
            for group in ["first", "second"] {
                let got = store
                    .get_or_record(&debezium_proposal(group))
                    .await
                    .expect("get or record")
                    .expect("a writer records");
                seen.push((got.consumer_group_id, sorted(got.offsets)));
            }
            store
                .upsert_offsets(&[offset(topic, 0, 42)])
                .await
                .expect("upsert offsets");
            let got = store
                .get_or_record(&debezium_proposal("third"))
                .await
                .expect("get or record")
                .expect("stored");
            seen.push((got.consumer_group_id, sorted(got.offsets)));
            let refused = store
                .get_or_record(&DebeziumCheckpoint {
                    offsets: vec![offset(topic, 0, 1)],
                    ..debezium_proposal("fourth")
                })
                .await
                .expect_err("a proposal with offsets is refused");
            answers.push((seen, refused.to_string()));
        }
        assert_eq!(answers[0], answers[1]);
        assert_eq!(
            answers[1],
            (
                vec![
                    ("first".to_string(), vec![]),
                    ("first".to_string(), vec![]),
                    ("first".to_string(), vec![(topic.to_string(), 0, 42)]),
                ],
                REFUSED_DEBEZIUM.to_string()
            )
        );
    }

    /// A native replica records no checkpoint: `get_or_record` answers `None`
    /// until the writer records one, then the writer's.
    #[tokio::test]
    async fn a_native_replica_records_no_checkpoint() {
        use cayenne::metastore::object_native::{Access, NativeCatalogConfig};
        use object_store::ObjectStore;

        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = ObjectNativeCatalog::create(Arc::clone(&objects), Path::from("catalog"))
            .await
            .expect("writer catalog");
        let replica = ObjectNativeCatalog::open_with_config(
            Arc::clone(&objects),
            Path::from("catalog"),
            NativeCatalogConfig {
                access: Access::Replica,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("replica catalog");
        let writer = NativeSidecar::new(Arc::new(writer), "orders".to_string());
        let replica = NativeSidecar::new(Arc::new(replica), "orders".to_string());

        let replica_kafka = replica.kafka_checkpoint_store().expect("replica kafka");
        let replica_debezium = replica
            .debezium_checkpoint_store()
            .expect("replica debezium");
        assert!(
            replica_kafka
                .get_or_record(&kafka_proposal("replica"))
                .await
                .expect("kafka get or record")
                .is_none(),
            "a replica records no Kafka checkpoint"
        );
        assert!(
            replica_debezium
                .get_or_record(&debezium_proposal("replica"))
                .await
                .expect("debezium get or record")
                .is_none(),
            "a replica records no Debezium checkpoint"
        );
        assert!(
            replica_kafka.get().await.expect("kafka get").is_none(),
            "nothing was recorded"
        );

        writer
            .kafka_checkpoint_store()
            .expect("writer kafka")
            .get_or_record(&kafka_proposal("writer"))
            .await
            .expect("writer records")
            .expect("recorded");
        writer
            .debezium_checkpoint_store()
            .expect("writer debezium")
            .get_or_record(&debezium_proposal("writer"))
            .await
            .expect("writer records")
            .expect("recorded");

        // The replica follows the writer's commits; poll until it has read them.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let (kafka, debezium) = loop {
            let kafka = replica_kafka
                .get_or_record(&kafka_proposal("replica"))
                .await
                .expect("kafka get or record");
            let debezium = replica_debezium
                .get_or_record(&debezium_proposal("replica"))
                .await
                .expect("debezium get or record");
            if (kafka.is_some() && debezium.is_some()) || tokio::time::Instant::now() >= deadline {
                break (kafka, debezium);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(
            kafka.map(|c| c.consumer_group_id),
            Some("writer".to_string()),
            "the replica reads the writer's Kafka checkpoint"
        );
        assert_eq!(
            debezium.map(|c| c.consumer_group_id),
            Some("writer".to_string()),
            "the replica reads the writer's Debezium checkpoint"
        );
    }

    #[tokio::test]
    async fn debezium_checkpoint_matches_the_sqlite_store() {
        let (native, pool, _directory) = sidecars().await;
        let sqlite = SqliteDebeziumCheckpointStore::new(pool, "orders".to_string());
        let native = native
            .debezium_checkpoint_store()
            .expect("native debezium store");
        let stores: [&dyn DebeziumCheckpointStore; 2] = [&sqlite, native.as_ref()];
        let mut answers = Vec::new();
        for store in stores {
            assert!(store.get().await.expect("get").is_none());
            store
                .upsert(&DebeziumCheckpoint {
                    consumer_group_id: "group".to_string(),
                    topic: "server.public.orders".to_string(),
                    primary_keys: vec!["o_id".to_string(), "o_w_id".to_string()],
                    schema_fields_json: "[]".to_string(),
                    offsets: vec![offset("server.public.orders", 0, 42)],
                })
                .await
                .expect("upsert");
            store
                .upsert_offsets(&[offset("server.public.orders", 0, 41)])
                .await
                .expect("upsert offsets");
            let got = store.get().await.expect("get").expect("checkpoint");
            answers.push((
                got.consumer_group_id,
                got.topic,
                got.primary_keys,
                got.schema_fields_json,
                sorted(got.offsets),
            ));
        }
        assert_eq!(answers[0], answers[1]);
        assert_eq!(answers[1].4, [("server.public.orders".to_string(), 0, 42)]);
    }

    #[tokio::test]
    async fn mongo_and_mysql_positions_match_the_sqlite_stores() {
        let (native, pool, _directory) = sidecars().await;
        let sqlite_mongo = SqliteMongoCheckpointStore::new(Arc::clone(&pool), "orders".to_string());
        let native_mongo = native.mongo_checkpoint_store().expect("native mongo store");
        let mut tokens = Vec::new();
        for store in [
            &sqlite_mongo as &dyn MongoCheckpointStore,
            native_mongo.as_ref(),
        ] {
            assert!(store.get().await.is_none());
            store
                .upsert(&MongoCheckpointMetadata {
                    resume_token_json: r#"{"_data":"8263"}"#.to_string(),
                    cluster_time_ts: Some(1_793_400_000),
                    schema_json: Some("{}".to_string()),
                    updated_at: None,
                })
                .await
                .expect("upsert");
            let got = store.get().await.expect("token");
            tokens.push((got.resume_token_json, got.cluster_time_ts, got.schema_json));
            store.delete().await.expect("delete");
            assert!(store.get().await.is_none());
        }
        assert_eq!(tokens[0], tokens[1]);

        let sqlite_mysql = SqliteMySqlBinlogStore::new(pool, "orders".to_string());
        let native_mysql = native.mysql_binlog_store().expect("native mysql store");
        let mut positions = Vec::new();
        for store in [
            &sqlite_mysql as &dyn MySqlBinlogStore,
            native_mysql.as_ref(),
        ] {
            assert!(store.get().await.is_none());
            store
                .upsert(&MySqlBinlogCheckpoint {
                    binlog_file: "binlog.000042".to_string(),
                    binlog_pos: 4_096,
                    schema_json: Some("{}".to_string()),
                    gtid_executed: Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5".to_string()),
                    cursor_type: Some("gtid".to_string()),
                    updated_at: None,
                })
                .await
                .expect("upsert");
            let got = store.get().await.expect("position");
            positions.push((
                got.binlog_file,
                got.binlog_pos,
                got.schema_json,
                got.gtid_executed,
                got.cursor_type,
            ));
            store.delete().await.expect("delete");
            assert!(store.get().await.is_none());
        }
        assert_eq!(positions[0], positions[1]);
    }

    fn schema_of(column: &str) -> SchemaRef {
        Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new(column, arrow::datatypes::DataType::Int64, false),
        ]))
    }

    /// The dataset checkpointer of `orders` in the catalog at `objects`, and the value it
    /// writes, both as a process that opens the catalog now sees them.
    async fn reopened(
        objects: &Arc<dyn object_store::ObjectStore>,
    ) -> (Arc<dyn DatasetCheckpointer>, Values) {
        let catalog = ObjectNativeCatalog::open(Arc::clone(objects), Path::from("catalog"))
            .await
            .expect("native catalog");
        let sidecar = NativeSidecar::new(Arc::new(catalog), "orders".to_string());
        let checkpointer = sidecar
            .dataset_checkpointer(SnapshotBehavior::Disabled)
            .await
            .expect("dataset checkpointer");
        (checkpointer, sidecar.values(DATASET_CHECKPOINT))
    }

    /// Every write of a dataset's checkpoint keeps the fields it is not about, those of a
    /// newer version included. The refresh owed is one of them: only a write that is given
    /// what is owed changes it.
    #[tokio::test]
    async fn every_checkpoint_write_keeps_the_fields_it_is_not_about() {
        type Write = for<'a> fn(
            &'a dyn DatasetCheckpointer,
            &'a OwedRefresh,
        ) -> futures::future::BoxFuture<
            'a,
            runtime_acceleration::dataset_checkpoint::Result<()>,
        >;

        let objects: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        ObjectNativeCatalog::create(Arc::clone(&objects), Path::from("catalog"))
            .await
            .expect("native catalog");
        let owed = json!({
            "refresh_sql": "SELECT * FROM orders",
            "refresh_mode": "append",
            "attempts": 2,
            "of_a_newer_version": [1],
        });
        let recorded: OwedRefresh = serde_json::from_value(owed.clone()).expect("an owed refresh");

        // Each write, and whether a refresh is owed after it.
        let writes: [(&str, Write, bool); 7] = [
            (
                "checkpoint",
                |store, _| Box::pin(async { store.checkpoint(&schema_of("b"), Some("SQL")).await }),
                true,
            ),
            (
                "set_schema",
                |store, _| Box::pin(async { store.set_schema(&schema_of("b")).await }),
                true,
            ),
            (
                "record_schema",
                |store, _| Box::pin(async { store.record_schema(&schema_of("b")).await }),
                true,
            ),
            (
                "set_owed_refresh, owed",
                |store, owed| {
                    Box::pin(async { owed_store(store).set_owed_refresh(Some(owed)).await })
                },
                true,
            ),
            (
                "set_owed_refresh, none",
                |store, _| Box::pin(async { owed_store(store).set_owed_refresh(None).await }),
                false,
            ),
            (
                "checkpoint_with_owed_refresh, owed",
                |store, owed| {
                    Box::pin(async {
                        owed_store(store)
                            .checkpoint_with_owed_refresh(&schema_of("b"), None, Some(owed))
                            .await
                    })
                },
                true,
            ),
            (
                "checkpoint_with_owed_refresh, none",
                |store, _| {
                    Box::pin(async {
                        owed_store(store)
                            .checkpoint_with_owed_refresh(&schema_of("b"), None, None)
                            .await
                    })
                },
                false,
            ),
        ];
        for (name, write, still_owed) in writes {
            let (_, values) = reopened(&objects).await;
            values
                .set(Some(&json!({
                    "schema_json": serialize_schema(&schema_of("a")).expect("schema"),
                    "refresh_sql": null,
                    "updated_at": 1,
                    "refresh_owed": owed,
                    "of_a_newer_version": {"kept": true},
                })))
                .await
                .expect("a value of a newer version");

            let (checkpointer, _) = reopened(&objects).await;
            write(checkpointer.as_ref(), &recorded)
                .await
                .unwrap_or_else(|error| panic!("{name}: {error}"));

            let (checkpointer, values) = reopened(&objects).await;
            let value = values.get().await.expect("get").expect("a value");
            assert_eq!(
                value.get("of_a_newer_version"),
                Some(&json!({"kept": true})),
                "{name} keeps a field it does not know"
            );
            assert_eq!(
                value.get(REFRESH_OWED),
                still_owed.then_some(&owed),
                "{name}: the refresh owed"
            );
            assert_eq!(
                owed_store(checkpointer.as_ref())
                    .owed_refresh()
                    .await
                    .expect("read"),
                still_owed.then(|| recorded.clone()),
                "{name}: the refresh owed, as read back"
            );
            let schema_written = !name.starts_with("set_owed_refresh");
            assert_eq!(
                checkpointer.get_schema().await.expect("schema"),
                Some(schema_of(if schema_written { "b" } else { "a" })),
                "{name}: the schema"
            );
            assert_eq!(
                checkpointer.last_checkpoint_time().await.expect("time")
                    > UNIX_EPOCH.checked_add(Duration::from_secs(1)),
                name.starts_with("checkpoint"),
                "{name}: only a completed refresh moves the refresh time"
            );
        }
    }

    fn owed_store(checkpointer: &dyn DatasetCheckpointer) -> &dyn OwedRefreshStore {
        checkpointer
            .owed_refreshes()
            .expect("the native checkpoint keeps the refresh owed")
    }

    /// An instance that another one took the dataset over from learns so when it records a
    /// refresh, also one equal to the record it left.
    #[tokio::test]
    async fn an_instance_that_was_taken_over_cannot_record_a_refresh() {
        let objects: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        ObjectNativeCatalog::create(Arc::clone(&objects), Path::from("catalog"))
            .await
            .expect("native catalog");
        let owed = OwedRefresh {
            attempts: 1,
            ..OwedRefresh::default()
        };
        let (replaced, _) = reopened(&objects).await;
        replaced
            .checkpoint(&schema_of("a"), None)
            .await
            .expect("checkpoint");
        owed_store(replaced.as_ref())
            .set_owed_refresh(Some(&owed))
            .await
            .expect("recorded");

        let (writer, _) = reopened(&objects).await;
        owed_store(writer.as_ref())
            .set_owed_refresh(None)
            .await
            .expect("removed");
        owed_store(replaced.as_ref())
            .set_owed_refresh(Some(&owed))
            .await
            .expect_err("another instance writes the dataset");
        let (reader, _) = reopened(&objects).await;
        assert_eq!(
            owed_store(reader.as_ref())
                .owed_refresh()
                .await
                .expect("read"),
            None
        );
    }

    /// A dataset without a completed load loads at every start, so nothing is recorded for
    /// it, and what a reader takes for its checkpoint stays absent.
    #[tokio::test]
    async fn no_refresh_is_owed_before_the_first_checkpoint() {
        let (native, _pool, _directory) = sidecars().await;
        let checkpointer = native
            .dataset_checkpointer(SnapshotBehavior::Disabled)
            .await
            .expect("dataset checkpointer");
        let store = owed_store(checkpointer.as_ref());
        let owed = OwedRefresh {
            attempts: 1,
            ..OwedRefresh::default()
        };

        store.set_owed_refresh(Some(&owed)).await.expect("set");
        assert_eq!(store.owed_refresh().await.expect("read"), None);
        assert_eq!(checkpointer.get_schema().await.expect("schema"), None);

        checkpointer
            .record_schema(&schema_of("a"))
            .await
            .expect("record the schema");
        store.set_owed_refresh(Some(&owed)).await.expect("set");
        assert_eq!(store.owed_refresh().await.expect("read"), None);
        assert!(!checkpointer.exists().await, "a schema alone is no load");
    }
}
