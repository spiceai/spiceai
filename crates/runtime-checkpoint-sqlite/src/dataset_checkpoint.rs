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

//! The dataset schema / refresh-SQL checkpoint table.
//!
//! ```sql
//! CREATE TABLE spice_sys_dataset_checkpoint (
//!     dataset_name TEXT PRIMARY KEY,
//!     schema_json TEXT,
//!     refresh_sql TEXT,
//!     created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
//!     updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
//! );
//! ```

use std::{sync::Arc, time::SystemTime};

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion_table_providers::sql::db_connection_pool::{
    dbconnection::sqliteconn::SqliteConnection, sqlitepool::SqliteConnectionPool,
};
use runtime_acceleration::dataset_checkpoint::{
    DatasetCheckpointer, deserialize_schema_and_revision, serialize_schema,
};
use runtime_checkpoint_api::CheckpointError;

use crate::{downcast_failed, store_error};

pub(crate) const CHECKPOINT_TABLE_NAME: &str = "spice_sys_dataset_checkpoint";

/// Dataset schema/refresh-SQL checkpoint backed by a `SQLite` accelerator.
pub struct SqliteDatasetCheckpointer {
    pool: Arc<SqliteConnectionPool>,
    dataset_name: String,
}

impl SqliteDatasetCheckpointer {
    /// Opens the checkpoint table for `dataset_name`, creating and migrating it if
    /// needed.
    ///
    /// # Errors
    ///
    /// Returns [`CheckpointError::Store`] when the table cannot be created or migrated.
    pub async fn try_new(
        pool: Arc<SqliteConnectionPool>,
        dataset_name: String,
    ) -> Result<Self, CheckpointError> {
        Self::init_sqlite(&pool).await?;
        Self::migrate_sqlite(&pool).await?;
        Ok(Self::new(pool, dataset_name))
    }

    /// The checkpointer over an already-initialized table.
    ///
    /// [`Self::try_new`] is the constructor callers want; this one exists for the
    /// migration tests, which have to observe a pre-migration table.
    fn new(pool: Arc<SqliteConnectionPool>, dataset_name: String) -> Self {
        Self { pool, dataset_name }
    }

    async fn init_sqlite(pool: &SqliteConnectionPool) -> Result<(), CheckpointError> {
        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        conn.conn
            .call(move |conn| {
                let create_table = format!(
                    "CREATE TABLE IF NOT EXISTS {CHECKPOINT_TABLE_NAME} (
                        dataset_name TEXT PRIMARY KEY,
                        schema_json TEXT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )"
                );
                conn.execute(&create_table, [])?;

                Ok::<(), rusqlite::Error>(())
            })
            .await
            .map_err(store_error)
    }

    async fn migrate_sqlite(pool: &SqliteConnectionPool) -> Result<(), CheckpointError> {
        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        conn.conn
            .call(move |conn| {
                // Several datasets can share one database file, each migrating it over its
                // own connection at the same time. `BEGIN IMMEDIATE` takes the write lock
                // before the columns are read, so a second migrator waits (up to the busy
                // timeout) and then sees the columns the first one added, instead of
                // adding them again and failing with "duplicate column name".
                let txn =
                    conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                let columns: Vec<String> = txn
                    .prepare(&format!("PRAGMA table_info({CHECKPOINT_TABLE_NAME})"))?
                    .query_map([], |row| row.get::<_, String>(1))?
                    .collect::<std::result::Result<Vec<_>, _>>()?;

                if !columns.contains(&"schema_json".to_string()) {
                    txn.execute(
                        &format!("ALTER TABLE {CHECKPOINT_TABLE_NAME} ADD COLUMN schema_json TEXT"),
                        [],
                    )?;
                }

                if !columns.contains(&"refresh_sql".to_string()) {
                    txn.execute(
                        &format!("ALTER TABLE {CHECKPOINT_TABLE_NAME} ADD COLUMN refresh_sql TEXT"),
                        [],
                    )?;
                }

                txn.commit()
            })
            .await
            .map_err(store_error)
    }

    async fn exists_inner(&self) -> Result<bool, CheckpointError> {
        let pool = &self.pool;
        let dataset_name = self.dataset_name.clone();

        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        conn.conn
            .call(move |conn| {
                let query =
                    format!("SELECT 1 FROM {CHECKPOINT_TABLE_NAME} WHERE dataset_name = ? AND updated_at IS NOT NULL LIMIT 1");
                let mut stmt = conn.prepare(&query)?;
                let mut rows = stmt.query([dataset_name])?;
                Ok::<bool, rusqlite::Error>(rows.next()?.is_some())
            })
            .await
            .map_err(store_error)
    }

    async fn last_checkpoint_time_inner(&self) -> Result<Option<SystemTime>, CheckpointError> {
        let pool = &self.pool;
        let dataset_name = self.dataset_name.clone();

        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        let query = format!(
            "SELECT updated_at FROM {CHECKPOINT_TABLE_NAME} WHERE dataset_name = ? LIMIT 1"
        );
        // A row with no `updated_at` holds a schema `record_schema` recorded, not a refresh.
        let checkpoint_time: Option<DateTime<Utc>> = conn
            .conn
            .call(move |conn| {
                let mut stmt = conn.prepare(&query)?;
                let mut rows = stmt.query([&dataset_name])?;
                Ok::<
                    Option<std::result::Result<Option<DateTime<Utc>>, rusqlite::Error>>,
                    rusqlite::Error,
                >(rows.next()?.map(|row| row.get(0)))
            })
            .await
            .map_err(store_error)?
            .transpose()
            .map_err(store_error)?
            .flatten();

        let checkpoint_time = checkpoint_time.map(Into::into);
        Ok(checkpoint_time)
    }

    async fn checkpoint_inner(
        &self,
        schema: &SchemaRef,
        refresh_sql: Option<&str>,
    ) -> Result<(), CheckpointError> {
        let pool = &self.pool;
        let dataset_name = self.dataset_name.clone();
        let schema_json = serialize_schema(schema).map_err(store_error)?;
        let refresh_sql_owned = refresh_sql.map(ToString::to_string);

        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        conn.conn
            .call(move |conn| {
                let upsert = format!(
                    "INSERT INTO {CHECKPOINT_TABLE_NAME} (dataset_name, schema_json, refresh_sql, updated_at)
                     VALUES (?1, ?2, ?3, CURRENT_TIMESTAMP)
                     ON CONFLICT (dataset_name) DO UPDATE
                     SET schema_json = ?2, refresh_sql = ?3, updated_at = CURRENT_TIMESTAMP"
                );
                conn.execute(&upsert, rusqlite::params![&dataset_name, &schema_json, &refresh_sql_owned])?;

                Ok::<(), rusqlite::Error>(())
            })
            .await
            .map_err(store_error)
    }

    async fn set_schema_inner(&self, schema: &SchemaRef) -> Result<(), CheckpointError> {
        let pool = &self.pool;
        let dataset_name = self.dataset_name.clone();
        let schema_json = serialize_schema(schema).map_err(store_error)?;

        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        conn.conn
            .call(move |conn| {
                // Not an upsert: an absent row must stay absent rather than gain a fresh
                // `updated_at`, which is the deferral this exists to avoid.
                let update = format!(
                    "UPDATE {CHECKPOINT_TABLE_NAME} SET schema_json = ?2 WHERE dataset_name = ?1"
                );
                conn.execute(&update, rusqlite::params![&dataset_name, &schema_json])?;

                Ok::<(), rusqlite::Error>(())
            })
            .await
            .map_err(store_error)
    }

    async fn record_schema_inner(&self, schema: &SchemaRef) -> Result<(), CheckpointError> {
        let pool = &self.pool;
        let dataset_name = self.dataset_name.clone();
        let schema_json = serialize_schema(schema).map_err(store_error)?;

        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        conn.conn
            .call(move |conn| {
                // A new row has no `updated_at`: it records the schema, not a refresh. An
                // existing row keeps its refresh time and refresh SQL.
                let upsert = format!(
                    "INSERT INTO {CHECKPOINT_TABLE_NAME} (dataset_name, schema_json, refresh_sql, updated_at)
                     VALUES (?1, ?2, NULL, NULL)
                     ON CONFLICT (dataset_name) DO UPDATE SET schema_json = ?2"
                );
                conn.execute(&upsert, rusqlite::params![&dataset_name, &schema_json])?;

                Ok::<(), rusqlite::Error>(())
            })
            .await
            .map_err(store_error)
    }

    async fn get_refresh_sql_inner(&self) -> Result<Option<String>, CheckpointError> {
        let pool = &self.pool;
        let dataset_name = self.dataset_name.clone();

        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        conn.conn
            .call(move |conn| {
                let query = format!(
                    "SELECT refresh_sql FROM {CHECKPOINT_TABLE_NAME} WHERE dataset_name = ?"
                );
                let mut stmt = conn.prepare(&query)?;
                let mut rows = stmt.query([dataset_name])?;

                if let Some(row) = rows.next()? {
                    Ok::<Option<String>, rusqlite::Error>(row.get(0)?)
                } else {
                    Ok(None)
                }
            })
            .await
            .map_err(store_error)
    }

    async fn get_schema_inner(&self) -> Result<Option<SchemaRef>, CheckpointError> {
        Ok(self
            .get_schema_and_revision_inner()
            .await?
            .map(|(schema, _)| schema))
    }

    async fn get_schema_and_revision_inner(
        &self,
    ) -> Result<Option<(SchemaRef, Option<u32>)>, CheckpointError> {
        let pool = &self.pool;
        let dataset_name = self.dataset_name.clone();

        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        let schema_json: Option<String> = conn
            .conn
            .call(move |conn| {
                let query = format!(
                    "SELECT schema_json FROM {CHECKPOINT_TABLE_NAME} WHERE dataset_name = ?"
                );
                let mut stmt = conn.prepare(&query)?;
                let mut rows = stmt.query([dataset_name])?;

                if let Some(row) = rows.next()? {
                    Ok::<Option<String>, rusqlite::Error>(Some(row.get(0)?))
                } else {
                    Ok(None)
                }
            })
            .await
            .map_err(store_error)?;

        match schema_json {
            Some(json) => Ok(Some(
                deserialize_schema_and_revision(&json).map_err(store_error)?,
            )),
            None => Ok(None),
        }
    }

    async fn delete_inner(&self) -> Result<(), CheckpointError> {
        let pool = &self.pool;
        let dataset_name = self.dataset_name.clone();

        let conn_sync = pool.connect_sync();
        let Some(conn) = conn_sync.as_any().downcast_ref::<SqliteConnection>() else {
            return Err(downcast_failed());
        };

        conn.conn
            .call(move |conn| {
                let delete = format!("DELETE FROM {CHECKPOINT_TABLE_NAME} WHERE dataset_name = ?1");
                conn.execute(&delete, [&dataset_name])?;
                Ok::<(), rusqlite::Error>(())
            })
            .await
            .map_err(store_error)
    }
}

#[async_trait]
impl DatasetCheckpointer for SqliteDatasetCheckpointer {
    async fn exists(&self) -> bool {
        self.exists_inner().await.unwrap_or(false)
    }

    async fn checkpoint(
        &self,
        schema: &SchemaRef,
        refresh_sql: Option<&str>,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        self.checkpoint_inner(schema, refresh_sql)
            .await
            .map_err(Into::into)
    }

    async fn get_schema(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<SchemaRef>> {
        self.get_schema_inner().await.map_err(Into::into)
    }

    async fn get_type_mapping_revision(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<u32>> {
        Ok(self
            .get_schema_and_revision_inner()
            .await?
            .and_then(|(_, revision)| revision))
    }

    async fn last_checkpoint_time(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<SystemTime>> {
        self.last_checkpoint_time_inner().await.map_err(Into::into)
    }

    async fn get_refresh_sql(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<String>> {
        self.get_refresh_sql_inner().await.map_err(Into::into)
    }

    async fn set_schema(
        &self,
        schema: &SchemaRef,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        self.set_schema_inner(schema).await.map_err(Into::into)
    }

    async fn record_schema(
        &self,
        schema: &SchemaRef,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        self.record_schema_inner(schema).await.map_err(Into::into)
    }

    async fn delete(&self) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        self.delete_inner().await.map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_table_providers::sql::db_connection_pool::{
        Mode, sqlitepool::SqliteConnectionPoolFactory,
    };
    use std::sync::Arc;

    async fn create_in_memory_sqlite_checkpoint() -> SqliteDatasetCheckpointer {
        let pool =
            SqliteConnectionPoolFactory::new("", Mode::Memory, std::time::Duration::from_secs(5))
                .build()
                .await
                .expect("to build in-memory sqlite connection pool");
        SqliteDatasetCheckpointer::init_sqlite(&pool)
            .await
            .expect("Failed to initialize SQLite");
        SqliteDatasetCheckpointer::migrate_sqlite(&pool)
            .await
            .expect("Failed to migrate SQLite");
        SqliteDatasetCheckpointer::new(Arc::new(pool), "test_dataset".to_string())
    }

    async fn create_legacy_sqlite_checkpoint()
    -> (SqliteDatasetCheckpointer, Arc<SqliteConnectionPool>) {
        let pool =
            SqliteConnectionPoolFactory::new("", Mode::Memory, std::time::Duration::from_secs(5))
                .build()
                .await
                .expect("to build in-memory sqlite connection pool");

        // Create legacy table without schema_json column
        let conn_sync = pool.connect_sync();
        let conn = conn_sync
            .as_any()
            .downcast_ref::<SqliteConnection>()
            .expect("sqlite connection");

        conn.conn
            .call(move |conn| {
                conn.execute(
                    &format!(
                        "CREATE TABLE {CHECKPOINT_TABLE_NAME} (
                        dataset_name TEXT PRIMARY KEY,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )"
                    ),
                    [],
                )?;

                // Insert legacy data
                conn.execute(
                    &format!("INSERT INTO {CHECKPOINT_TABLE_NAME} (dataset_name) VALUES (?)"),
                    ["legacy_dataset"],
                )?;

                Ok::<(), rusqlite::Error>(())
            })
            .await
            .expect("Failed to create legacy table");

        (
            SqliteDatasetCheckpointer::new(
                Arc::new(pool.try_clone().await.expect("to clone pool")),
                "legacy_dataset".to_string(),
            ),
            Arc::new(pool),
        )
    }

    #[tokio::test]
    async fn test_sqlite_migration() {
        let (checkpoint, pool) = create_legacy_sqlite_checkpoint().await;

        // Run migration
        SqliteDatasetCheckpointer::migrate_sqlite(&pool)
            .await
            .expect("Migration failed");

        // Verify schema column exists by trying to use it
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let schema_ref = std::sync::Arc::new(schema.clone());

        checkpoint
            .checkpoint(&schema_ref, None)
            .await
            .expect("Failed to save schema after migration");

        let retrieved_schema = checkpoint
            .get_schema()
            .await
            .expect("Failed to get schema")
            .expect("Schema should exist");

        assert_eq!(&schema, retrieved_schema.as_ref());

        // Verify old data still exists
        assert!(checkpoint.exists().await);
    }

    #[tokio::test]
    async fn test_sqlite_schema_roundtrip() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;

        // Create a test schema
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let schema_ref = std::sync::Arc::new(schema.clone());

        // Save the schema
        checkpoint
            .checkpoint(&schema_ref, None)
            .await
            .expect("Failed to save schema");

        // Retrieve the schema
        let retrieved_schema = checkpoint
            .get_schema()
            .await
            .expect("Failed to get schema")
            .expect("Schema should exist");

        assert_eq!(&schema, retrieved_schema.as_ref());
    }

    /// A checkpoint written before Spice recorded which type mappings it read its
    /// source with carries no revision, and Spice takes the difference to the types it
    /// reads now as its own change; a checkpoint this build writes carries the current
    /// revision. Neither returns the key in the schema it stores.
    #[tokio::test]
    async fn test_sqlite_type_mapping_revision() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;
        let schema = Schema::new(vec![Field::new("x", DataType::Float32, true)]);
        let legacy_json =
            serde_json::to_string(&schema).expect("a schema serializes to JSON");
        assert!(
            !legacy_json.contains(arrow_tools::type_mapping::TYPE_MAPPING_REVISION_KEY),
            "the legacy row must not carry the revision: {legacy_json}"
        );
        let pool = Arc::clone(&checkpoint.pool);
        let conn_sync = pool.connect_sync();
        let conn = conn_sync
            .as_any()
            .downcast_ref::<SqliteConnection>()
            .expect("sqlite connection");
        conn.conn
            .call(move |conn| {
                conn.execute(
                    &format!(
                        "INSERT INTO {CHECKPOINT_TABLE_NAME} (dataset_name, schema_json) VALUES (?1, ?2)"
                    ),
                    ["test_dataset", legacy_json.as_str()],
                )?;
                Ok::<(), rusqlite::Error>(())
            })
            .await
            .expect("Failed to write the legacy checkpoint");

        assert_eq!(
            checkpoint
                .get_type_mapping_revision()
                .await
                .expect("Failed to read the revision"),
            None
        );
        assert_eq!(
            checkpoint
                .get_schema()
                .await
                .expect("Failed to get schema")
                .expect("Schema should exist")
                .as_ref(),
            &schema
        );

        checkpoint
            .checkpoint(&Arc::new(schema.clone()), None)
            .await
            .expect("Failed to save schema");
        assert_eq!(
            checkpoint
                .get_type_mapping_revision()
                .await
                .expect("Failed to read the revision"),
            Some(arrow_tools::type_mapping::TYPE_MAPPING_REVISION)
        );
        let stored = checkpoint
            .get_schema()
            .await
            .expect("Failed to get schema")
            .expect("Schema should exist");
        assert_eq!(stored.as_ref(), &schema);
        assert!(stored.metadata().is_empty());
    }

    #[tokio::test]
    async fn test_sqlite_checkpoint_exists() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;

        // Initially, the checkpoint should not exist
        assert!(!checkpoint.exists().await);

        // Create a test schema
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let schema_ref = std::sync::Arc::new(schema.clone());

        // Create the checkpoint with schema
        checkpoint
            .checkpoint(&schema_ref, None)
            .await
            .expect("Failed to create checkpoint");

        // Now the checkpoint should exist
        assert!(checkpoint.exists().await);

        // Verify schema was saved
        let retrieved_schema = checkpoint
            .get_schema()
            .await
            .expect("Failed to get schema")
            .expect("Schema should exist");
        assert_eq!(&schema, retrieved_schema.as_ref());
    }

    #[tokio::test]
    async fn test_sqlite_checkpoint_update() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;

        // Create initial schema
        let schema1 = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let schema_ref1 = std::sync::Arc::new(schema1.clone());

        // Create the initial checkpoint
        checkpoint
            .checkpoint(&schema_ref1, None)
            .await
            .expect("Failed to create initial checkpoint");

        // Age the row by a week, so the update below provably moves `updated_at`
        // forward despite SQLite's one-second timestamp resolution, and so any
        // rewrite of `created_at` shows.
        backdate_both_timestamps_by_seven_days(&checkpoint).await;
        let (created_before, updated_before) = stored_timestamps(&checkpoint).await;
        assert_eq!(
            created_before, updated_before,
            "both timestamps were backdated to the same instant"
        );

        // Create updated schema
        let schema2 = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let schema_ref2 = std::sync::Arc::new(schema2.clone());

        // Update the checkpoint with new schema
        checkpoint
            .checkpoint(&schema_ref2, None)
            .await
            .expect("Failed to update checkpoint");

        // Verify the schema was updated
        let retrieved_schema = checkpoint
            .get_schema()
            .await
            .expect("Failed to get schema")
            .expect("Schema should exist");
        assert_eq!(&schema2, retrieved_schema.as_ref());

        // The update refreshes `updated_at` and leaves `created_at` as it was. Both
        // are `YYYY-MM-DD HH:MM:SS` text, so string order is time order.
        let (created_after, updated_after) = stored_timestamps(&checkpoint).await;
        assert_eq!(
            created_after, created_before,
            "an update must not rewrite created_at"
        );
        assert!(
            updated_after > updated_before,
            "an update must move updated_at forward: {updated_before} -> {updated_after}"
        );
    }

    #[tokio::test]
    async fn test_sqlite_refresh_sql_roundtrip() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;

        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let schema_ref = std::sync::Arc::new(schema);

        // Store a refresh_sql
        checkpoint
            .checkpoint(&schema_ref, Some("SELECT * FROM source_table"))
            .await
            .expect("Failed to store checkpoint with refresh_sql");

        let stored = checkpoint
            .get_refresh_sql()
            .await
            .expect("Failed to get refresh_sql")
            .expect("refresh_sql should be Some");
        assert_eq!(stored, "SELECT * FROM source_table");

        // Update to a different refresh_sql
        checkpoint
            .checkpoint(
                &schema_ref,
                Some("SELECT id FROM source_table WHERE id > 10"),
            )
            .await
            .expect("Failed to update refresh_sql");

        let updated = checkpoint
            .get_refresh_sql()
            .await
            .expect("Failed to get updated refresh_sql")
            .expect("refresh_sql should still be Some");
        assert_eq!(updated, "SELECT id FROM source_table WHERE id > 10");

        // Clear refresh_sql by passing None — should overwrite (no COALESCE)
        checkpoint
            .checkpoint(&schema_ref, None)
            .await
            .expect("Failed to clear refresh_sql");

        let cleared = checkpoint
            .get_refresh_sql()
            .await
            .expect("Failed to get cleared refresh_sql");
        assert!(
            cleared.is_none(),
            "refresh_sql should be None after passing None (no COALESCE)"
        );
    }

    #[tokio::test]
    async fn test_sqlite_last_checkpoint_time() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;

        // Initially, there should be no checkpoint time
        assert!(
            checkpoint
                .last_checkpoint_time()
                .await
                .expect("Unexpected checkpoint failure")
                .is_none()
        );

        // Create a test schema
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let schema_ref = std::sync::Arc::new(schema);

        // Create the checkpoint
        checkpoint
            .checkpoint(&schema_ref, None)
            .await
            .expect("Failed to create checkpoint");

        // Now there should be a checkpoint time
        let checkpoint_time = checkpoint
            .last_checkpoint_time()
            .await
            .expect("Failed to get checkpoint time")
            .expect("Checkpoint time should exist");

        // Verify the checkpoint time is recent. SQLite stamps it from the same wall
        // clock at one-second resolution, so a few seconds is the tolerance.
        let now = SystemTime::now();
        let time_diff = now
            .duration_since(checkpoint_time)
            .expect("Time difference should be positive");
        assert!(time_diff.as_secs() < 5, "Checkpoint time should be recent");

        // Backdate the recorded refresh by a week: the clock reports exactly that,
        // and the next checkpoint must move it forward again, with no wait on
        // SQLite's one-second timestamp resolution.
        backdate_checkpoint_by_seven_days(&checkpoint).await;
        let backdated = checkpoint
            .last_checkpoint_time()
            .await
            .expect("Failed to get backdated checkpoint time")
            .expect("Backdated checkpoint time should exist");
        assert_a_week_apart(backdated, checkpoint_time);

        // Update the checkpoint
        checkpoint
            .checkpoint(&schema_ref, None)
            .await
            .expect("Failed to update checkpoint");

        // Get the new checkpoint time
        let new_checkpoint_time = checkpoint
            .last_checkpoint_time()
            .await
            .expect("Failed to get new checkpoint time")
            .expect("New checkpoint time should exist");

        // The update stamps the current time over the backdated one.
        assert_a_week_apart(backdated, new_checkpoint_time);
    }

    /// `later` is seven days after `earlier`, within the few seconds that
    /// one-second timestamps and the statements between them account for.
    fn assert_a_week_apart(earlier: SystemTime, later: SystemTime) {
        const WEEK: std::time::Duration = std::time::Duration::from_hours(7 * 24);
        let gap = later
            .duration_since(earlier)
            .expect("the later time is after the earlier one");
        assert!(
            gap.abs_diff(WEEK) <= std::time::Duration::from_secs(5),
            "expected the times a week apart, got {gap:?}"
        );
    }

    /// A schema repair must correct the recorded schema without telling the refresh
    /// scheduler the data was just refreshed. Regression test for #13817.
    #[tokio::test]
    async fn set_schema_rewrites_the_schema_without_touching_the_freshness_clock() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;

        let original = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        // What a repair writes back: the same columns, `name` no longer nullable.
        let repaired = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        checkpoint
            .checkpoint(&original, Some("SELECT 1"))
            .await
            .expect("seed checkpoint");

        backdate_checkpoint_by_seven_days(&checkpoint).await;

        let before = checkpoint
            .last_checkpoint_time()
            .await
            .expect("read checkpoint time")
            .expect("checkpoint time present");

        checkpoint
            .set_schema(&repaired)
            .await
            .expect("schema-only write");

        // Read back through a fresh checkpointer over the same store: acceptance is what
        // the row holds, not what the call returned.
        let reader = SqliteDatasetCheckpointer::new(
            Arc::clone(&checkpoint.pool),
            checkpoint.dataset_name.clone(),
        );

        let after = reader
            .last_checkpoint_time()
            .await
            .expect("read checkpoint time")
            .expect("checkpoint time present");
        assert_eq!(
            after, before,
            "a schema-only write must leave the freshness clock alone"
        );

        assert_eq!(
            reader
                .get_schema()
                .await
                .expect("read schema")
                .expect("schema present"),
            repaired,
            "the repaired schema must be the one stored"
        );

        assert_eq!(
            reader.get_refresh_sql().await.expect("read refresh sql"),
            Some("SELECT 1".to_string()),
            "a schema-only write must preserve the stored refresh SQL"
        );
    }

    /// A dataset with no checkpoint must not gain one — a row created here would carry a
    /// fresh `updated_at`, which is the deferral the schema-only write exists to avoid.
    #[tokio::test]
    async fn set_schema_leaves_an_absent_checkpoint_absent() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;

        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

        checkpoint
            .set_schema(&schema)
            .await
            .expect("schema-only write on an absent checkpoint");

        assert!(
            !checkpoint.exists().await,
            "a schema-only write must not create a checkpoint row"
        );
        assert!(
            checkpoint
                .last_checkpoint_time()
                .await
                .expect("read checkpoint time")
                .is_none(),
            "an absent checkpoint must not gain a freshness timestamp"
        );
    }

    /// A dataset that is never refreshed records its schema without a refresh: the
    /// schema is readable, but no reader may take the row for a completed load.
    #[tokio::test]
    async fn record_schema_on_an_absent_checkpoint_records_no_refresh() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;
        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

        checkpoint
            .record_schema(&schema)
            .await
            .expect("record the schema of an absent checkpoint");

        let reader = SqliteDatasetCheckpointer::new(
            Arc::clone(&checkpoint.pool),
            checkpoint.dataset_name.clone(),
        );
        assert!(
            !reader.exists().await,
            "a recorded schema must not read as a completed refresh"
        );
        assert_eq!(
            reader
                .last_checkpoint_time()
                .await
                .expect("read checkpoint time"),
            None,
            "a recorded schema must carry no refresh time"
        );
        assert_eq!(
            reader.get_refresh_sql().await.expect("read refresh sql"),
            None
        );
        assert_eq!(
            reader
                .get_schema()
                .await
                .expect("read schema")
                .expect("schema present"),
            schema
        );

        // A later refresh completes the row as usual.
        checkpoint
            .checkpoint(&schema, Some("SELECT 1"))
            .await
            .expect("checkpoint after the recorded schema");
        assert!(reader.exists().await);
        assert!(
            reader
                .last_checkpoint_time()
                .await
                .expect("read checkpoint time")
                .is_some()
        );
    }

    /// Recording a schema over a completed checkpoint changes only the schema: the
    /// refresh time and refresh SQL stay those of the last refresh.
    #[tokio::test]
    async fn record_schema_over_a_completed_checkpoint_keeps_its_refresh() {
        let checkpoint = create_in_memory_sqlite_checkpoint().await;
        let original =
            std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let widened = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));

        checkpoint
            .checkpoint(&original, Some("SELECT 1"))
            .await
            .expect("seed checkpoint");
        backdate_checkpoint_by_seven_days(&checkpoint).await;
        let before = checkpoint
            .last_checkpoint_time()
            .await
            .expect("read checkpoint time")
            .expect("checkpoint time present");

        checkpoint
            .record_schema(&widened)
            .await
            .expect("record the widened schema");

        let reader = SqliteDatasetCheckpointer::new(
            Arc::clone(&checkpoint.pool),
            checkpoint.dataset_name.clone(),
        );
        assert!(reader.exists().await, "the completed refresh must remain");
        assert_eq!(
            reader
                .last_checkpoint_time()
                .await
                .expect("read checkpoint time"),
            Some(before),
            "recording a schema must leave the refresh time alone"
        );
        assert_eq!(
            reader.get_refresh_sql().await.expect("read refresh sql"),
            Some("SELECT 1".to_string()),
            "recording a schema must keep the refresh SQL"
        );
        assert_eq!(
            reader
                .get_schema()
                .await
                .expect("read schema")
                .expect("schema present"),
            widened
        );
    }

    /// Backdates the checkpoint's recorded refresh by seven days, as a dataset
    /// bootstrapping from a legacy snapshot would be.
    async fn backdate_checkpoint_by_seven_days(checkpoint: &SqliteDatasetCheckpointer) {
        let conn_sync = checkpoint.pool.connect_sync();
        let conn = conn_sync
            .as_any()
            .downcast_ref::<SqliteConnection>()
            .expect("sqlite connection");
        conn.conn
            .call(move |conn| {
                conn.execute(
                    &format!(
                        "UPDATE {CHECKPOINT_TABLE_NAME} SET updated_at = datetime('now', '-7 days')"
                    ),
                    [],
                )?;
                Ok::<(), rusqlite::Error>(())
            })
            .await
            .expect("backdate updated_at");
    }

    /// Backdates both of the checkpoint's timestamps by seven days, as a row first
    /// written a week ago would read.
    async fn backdate_both_timestamps_by_seven_days(checkpoint: &SqliteDatasetCheckpointer) {
        let conn_sync = checkpoint.pool.connect_sync();
        let conn = conn_sync
            .as_any()
            .downcast_ref::<SqliteConnection>()
            .expect("sqlite connection");
        conn.conn
            .call(move |conn| {
                // One statement, so both read the same 'now'.
                conn.execute(
                    &format!(
                        "UPDATE {CHECKPOINT_TABLE_NAME} SET created_at = datetime('now', '-7 days'), updated_at = datetime('now', '-7 days')"
                    ),
                    [],
                )?;
                Ok::<(), rusqlite::Error>(())
            })
            .await
            .expect("backdate created_at and updated_at");
    }

    /// The checkpoint row's `created_at` and `updated_at`, as `SQLite` stores them.
    async fn stored_timestamps(checkpoint: &SqliteDatasetCheckpointer) -> (String, String) {
        let dataset_name = checkpoint.dataset_name.clone();
        let conn_sync = checkpoint.pool.connect_sync();
        let conn = conn_sync
            .as_any()
            .downcast_ref::<SqliteConnection>()
            .expect("sqlite connection");
        conn.conn
            .call(move |conn| {
                let query = format!(
                    "SELECT created_at, updated_at FROM {CHECKPOINT_TABLE_NAME} WHERE dataset_name = ?",
                );
                let mut stmt = conn.prepare(&query)?;
                let mut rows = stmt.query([&dataset_name])?;

                if let Some(row) = rows.next()? {
                    let created_at: String = row.get(0)?;
                    let updated_at: String = row.get(1)?;
                    Ok((created_at, updated_at))
                } else {
                    Err(rusqlite::Error::QueryReturnedNoRows)
                }
            })
            .await
            .expect("read the checkpoint timestamps")
    }

    /// Datasets sharing one database file (Cayenne's metastore) each open the checkpoint
    /// table over their own connection, and they do so concurrently when they bootstrap
    /// from snapshots together. Every one of them must come up, not only the first to
    /// add the migrated columns.
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_migrations_of_one_file_all_succeed() {
        const CONNECTIONS: usize = 8;
        const ROUNDS: usize = 20;

        for round in 0..ROUNDS {
            let dir = tempfile::tempdir().expect("create temp dir");
            let path: Arc<str> = Arc::from(dir.path().join("cayenne.db").to_string_lossy());

            let mut pools = Vec::with_capacity(CONNECTIONS);
            for _ in 0..CONNECTIONS {
                pools.push(Arc::new(
                    SqliteConnectionPoolFactory::new(
                        &path,
                        Mode::File,
                        std::time::Duration::from_secs(5),
                    )
                    .build()
                    .await
                    .expect("to build file sqlite connection pool"),
                ));
            }

            let mut migrations = tokio::task::JoinSet::new();
            for (i, pool) in pools.into_iter().enumerate() {
                migrations.spawn(async move {
                    SqliteDatasetCheckpointer::try_new(pool, format!("dataset_{i}"))
                        .await
                        .map(|_| ())
                });
            }
            let failures = migrations
                .join_all()
                .await
                .into_iter()
                .filter_map(Result::err)
                .map(|err| err.to_string())
                .collect::<Vec<_>>();
            assert!(
                failures.is_empty(),
                "round {round}: {} of {CONNECTIONS} concurrent checkpoint openings failed: {failures:?}",
                failures.len()
            );
        }
    }
}
