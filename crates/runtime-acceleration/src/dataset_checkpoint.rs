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

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[async_trait]
pub trait DatasetCheckpointer: Send + Sync {
    /// Whether a refresh has checkpointed this dataset. A schema recorded with
    /// [`Self::record_schema`] alone is not one.
    async fn exists(&self) -> bool;
    async fn checkpoint(&self, schema: &SchemaRef, refresh_sql: Option<&str>) -> Result<()>;
    async fn get_schema(&self) -> Result<Option<SchemaRef>>;

    /// The revision of the mappings from source types to Arrow types the recorded schema
    /// was read with ([`arrow_tools::type_mapping::TYPE_MAPPING_REVISION`]): `None` when no
    /// schema is recorded, or it was recorded before any revision. Tells a column the
    /// connector now reads as another type from a column whose source changed.
    ///
    /// Deliberately has no default implementation, for the reason [`Self::set_schema`]
    /// gives: a default `None` would take every checkpoint for one written before any
    /// revision.
    async fn get_type_mapping_revision(&self) -> Result<Option<u32>>;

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

/// Encodes a schema for the checkpoint's `schema_json` column, with the revision of the
/// type mappings this build reads with
/// ([`arrow_tools::type_mapping::stamp_type_mapping_revision`]).
///
/// # Errors
///
/// Returns the serde failure when the schema cannot be encoded.
pub fn serialize_schema(schema: &SchemaRef) -> Result<String> {
    serde_json::to_string(&arrow_tools::type_mapping::stamp_type_mapping_revision(
        schema,
    ))
    .map_err(|source| Box::new(source) as _)
}

/// Decodes a schema previously written by [`serialize_schema`], without the revision it
/// recorded.
///
/// # Errors
///
/// Returns the serde failure when the stored JSON is not a schema.
pub fn deserialize_schema(schema_json: &str) -> Result<SchemaRef> {
    deserialize_schema_and_revision(schema_json).map(|(schema, _)| schema)
}

/// Decodes a schema previously written by [`serialize_schema`], and the revision of the type
/// mappings it was read with: `None` for one written before any revision.
///
/// # Errors
///
/// Returns the serde failure when the stored JSON is not a schema.
pub fn deserialize_schema_and_revision(schema_json: &str) -> Result<(SchemaRef, Option<u32>)> {
    let schema: arrow::datatypes::Schema = serde_json::from_str(schema_json)
        .map_err(|source| -> Box<dyn std::error::Error + Send + Sync> { Box::new(source) })?;
    let (schema, revision) = arrow_tools::type_mapping::take_type_mapping_revision(schema);
    Ok((Arc::new(schema), revision))
}
