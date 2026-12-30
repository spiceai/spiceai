/*
Copyright 2025 The Spice.ai OSS Authors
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

use std::{pin::Pin, sync::Arc, time::SystemTime};

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::acceleration::RefreshMode;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[async_trait]
pub trait DatasetCheckpointer: Send + Sync {
    /// Whether a refresh has checkpointed this dataset. A schema recorded with
    /// [`Self::record_schema`] alone is not one.
    async fn exists(&self) -> bool;
    async fn checkpoint(&self, schema: &SchemaRef, refresh_sql: Option<&str>) -> Result<()>;
    async fn get_schema(&self) -> Result<Option<SchemaRef>>;
    async fn last_checkpoint_time(&self) -> Result<Option<SystemTime>>;
    async fn get_refresh_sql(&self) -> Result<Option<String>>;

    /// Rewrites the recorded schema without recording a refresh.
    ///
    /// `checkpoint` writes the schema and the refresh timestamp together, so a caller
    /// that only needs to correct a stored schema — a repair on the snapshot restore
    /// path, say — would also tell the refresh scheduler the data was just refreshed.
    /// `RefreshTask::startup_next_refresh` reads that timestamp under
    /// [`RefreshMode::Full`], so an overdue dataset would be deferred by up to a full
    /// `refresh_check_interval`. This writes `schema_json` alone, leaving the refresh
    /// timestamp, the stored refresh SQL, and the creation time as they were.
    ///
    /// A dataset with no checkpoint row is left without one: creating a row here would
    /// stamp it with a fresh timestamp, which is the deferral this exists to avoid.
    ///
    /// Deliberately has no default implementation. This trait reaches its call sites as
    /// `Arc<dyn DatasetCheckpointer>`, and a defaulted method that implementations
    /// silently inherit compiles and then does nothing at runtime.
    ///
    /// [`RefreshMode::Full`]: https://spiceai.org/docs/components/data-accelerators#refresh-mode
    async fn set_schema(&self, schema: &SchemaRef) -> Result<()>;

    /// Records `schema` as the dataset's schema without recording a refresh, for an
    /// acceleration that no refresh loads (`refresh_mode: disabled`, such as a `sink`):
    /// a start reads it back with [`Self::get_schema`] and registers the stored rows.
    ///
    /// Creates a row with no refresh time when none exists, and otherwise rewrites only
    /// the schema. Such a row is not a load: [`Self::exists`] and
    /// [`Self::last_checkpoint_time`] report no checkpoint until a refresh writes one,
    /// so a dataset whose refresh mode later changes loads from its source instead of
    /// treating the recorded schema as a completed load.
    ///
    /// Deliberately has no default implementation, for the reason [`Self::set_schema`]
    /// gives.
    async fn record_schema(&self, schema: &SchemaRef) -> Result<()>;

    /// Discards this dataset's checkpoint, so the next refresh treats the accelerated
    /// table as fresh.
    ///
    /// Called when a schema change forces the table to be recreated: a checkpoint
    /// describing the old schema would otherwise make the refresh believe the new,
    /// empty table is already populated.
    async fn delete(&self) -> Result<()>;

    /// Where a requested refresh is recorded until it ends, or `None` for a store that
    /// keeps no such record: a refresh cut off there runs again only when asked for.
    ///
    /// Deliberately has no default implementation, for the reason [`Self::set_schema`]
    /// gives.
    fn owed_refreshes(&self) -> Option<&dyn OwedRefreshStore>;
}

/// A refresh that was requested and has not ended: the next instance to write the
/// dataset runs it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OwedRefresh {
    /// The one-off `refresh_sql` of the request.
    pub refresh_sql: Option<String>,
    /// The one-off `refresh_mode` of the request.
    pub refresh_mode: Option<RefreshMode>,
    /// How many times the refresh was started or is about to be.
    pub attempts: u32,
    /// Fields a newer version recorded, kept as they are.
    #[serde(flatten)]
    pub other: serde_json::Map<String, serde_json::Value>,
}

/// Keeps a dataset's [`OwedRefresh`] with its checkpoint. A dataset has at most one.
#[async_trait]
pub trait OwedRefreshStore: Send + Sync {
    async fn owed_refresh(&self) -> Result<Option<OwedRefresh>>;

    /// Records `owed` in place of what is recorded, or removes the record. Does nothing
    /// for a dataset with no checkpoint, which loads from its source at every start until
    /// it has one.
    async fn set_owed_refresh(&self, owed: Option<&OwedRefresh>) -> Result<()>;

    /// [`DatasetCheckpointer::checkpoint`] and [`Self::set_owed_refresh`] as one write.
    async fn checkpoint_with_owed_refresh(
        &self,
        schema: &SchemaRef,
        refresh_sql: Option<&str>,
        owed: Option<&OwedRefresh>,
    ) -> Result<()>;
}

type CheckpointerFuture =
    Pin<Box<dyn Future<Output = Result<Arc<dyn DatasetCheckpointer>>> + Send>>;

pub type DatasetCheckpointerFactory = Arc<dyn Fn() -> CheckpointerFuture + Send + Sync>;

// Helper to turn any async closure into the factory type without boxing call-sites.
pub fn make_checkpointer_factory<F, Fut>(f: F) -> DatasetCheckpointerFactory
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Arc<dyn DatasetCheckpointer>>> + Send + 'static,
{
    Arc::new(move || Box::pin(f()))
}

/// Encodes a schema for the checkpoint's `schema_json` column.
///
/// # Errors
///
/// Returns the serde failure when the schema cannot be encoded.
pub fn serialize_schema(schema: &SchemaRef) -> Result<String> {
    serde_json::to_string(schema).map_err(|source| Box::new(source) as _)
}

/// Decodes a schema previously written by [`serialize_schema`].
///
/// # Errors
///
/// Returns the serde failure when the stored JSON is not a schema.
pub fn deserialize_schema(schema_json: &str) -> Result<SchemaRef> {
    let schema: arrow::datatypes::Schema = serde_json::from_str(schema_json)
        .map_err(|source| -> Box<dyn std::error::Error + Send + Sync> { Box::new(source) })?;
    Ok(Arc::new(schema))
}
