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

use std::collections::HashMap;

#[cfg(feature = "schemars")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Nameable, WithDependsOn, embeddings::ColumnEmbeddingConfig, is_default};
use crate::acceleration::{Acceleration, Mode};
use crate::component::access::AccessMode;
use crate::drasi::Drasi as DrasiConfig;
use crate::fts::FtsStore;
use crate::metadata::metadata_value_to_string;
use crate::metric::Metrics;
use crate::param::Params;
use crate::semantic::Column;
use crate::vector::VectorStore;

#[derive(Debug, Clone, Serialize, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum TimeFormat {
    #[default]
    Timestamp,
    Timestamptz,
    UnixSeconds,
    UnixMillis,
    UnixNanos,
    #[serde(rename = "ISO8601")]
    ISO8601,
    Date,
}

impl<'de> serde::Deserialize<'de> for TimeFormat {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        match s.to_lowercase().as_str() {
            "timestamp" => Ok(TimeFormat::Timestamp),
            "timestamptz" => Ok(TimeFormat::Timestamptz),
            "unix_seconds" => Ok(TimeFormat::UnixSeconds),
            "unix_millis" => Ok(TimeFormat::UnixMillis),
            "unix_nanos" => Ok(TimeFormat::UnixNanos),
            "iso8601" => Ok(TimeFormat::ISO8601),
            "date" => Ok(TimeFormat::Date),
            _ => Err(serde::de::Error::unknown_variant(
                &s,
                &[
                    "timestamp",
                    "timestamptz",
                    "unix_seconds",
                    "unix_millis",
                    "unix_nanos",
                    "ISO8601",
                    "date",
                ],
            )),
        }
    }
}

impl std::fmt::Display for TimeFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum UnsupportedTypeAction {
    #[default]
    Error,
    Warn,
    Ignore,
    String,
}

/// Policy for handling source schema changes after the dataset is registered.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum OnSchemaChange {
    /// Block schema changes from being applied automatically. The dataset stays healthy and
    /// continues serving queries using the registered schema.
    #[default]
    Block,
    /// Fail when the projected source schema diverges from the registered dataset schema.
    Fail,
    /// Add new source columns to the registered schema; reject removals and incompatible changes.
    AppendNewColumns,
    /// Keep the registered dataset schema synchronized with the projected source schema.
    SyncAllColumns,
    /// Recreate the accelerated table with the new schema when a source schema change cannot be applied in place. Widening changes are still applied in place; otherwise the table is dropped and recreated. Recreation is destructive and only occurs with `refresh_mode: full`.
    DropAndRecreate,
}

impl std::fmt::Display for OnSchemaChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OnSchemaChange::Block => write!(f, "block"),
            OnSchemaChange::Fail => write!(f, "fail"),
            OnSchemaChange::AppendNewColumns => write!(f, "append_new_columns"),
            OnSchemaChange::SyncAllColumns => write!(f, "sync_all_columns"),
            OnSchemaChange::DropAndRecreate => write!(f, "drop_and_recreate"),
        }
    }
}

/// Controls when the dataset is marked ready for queries.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ReadyState {
    /// The table is ready once the initial load completes, or immediately when an existing
    /// acceleration from a previous run can serve it.
    #[default]
    OnLoad,
    /// The table is ready immediately on registration. Until the initial load completes, queries
    /// are served from an existing acceleration if there is one, and otherwise fall back to the
    /// federated source.
    OnRegistration,
    /// The table is ready once the federated source's schema has been resolved (which also implies access
    /// to the source has been verified), without waiting for the initial data refresh to complete. Queries
    /// are served from an existing acceleration if there is one, and otherwise fall back to the federated
    /// source until the initial load completes. Subsequent refresh failures are still reported via dataset
    /// status and metrics.
    OnSchemaResolved,
}

/// Controls whether the federated table periodically has its availability checked.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum CheckAvailability {
    /// The dataset is checked for availability if it isn't accelerated.
    #[default]
    Auto,
    /// The dataset is not checked for availability.
    Disabled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
#[serde(try_from = "DatasetDeserializer")]
pub struct Dataset {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub from: String,

    pub name: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub metadata: HashMap<String, Value>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<Column>,

    #[serde(default, skip_serializing_if = "is_default", alias = "mode")]
    pub access: AccessMode,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Params>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_metadata_table: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication: Option<replication::Replication>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_column: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_format: Option<TimeFormat>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_partition_column: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_partition_format: Option<TimeFormat>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceleration: Option<Acceleration>,

    #[serde(rename = "embeddings", default, skip_serializing_if = "Vec::is_empty")]
    pub embeddings: Vec<ColumnEmbeddingConfig>,

    #[serde(rename = "dependsOn", default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsupported_type_action: Option<UnsupportedTypeAction>,

    /// Controls how the runtime handles source schema changes after the dataset is registered.
    ///
    /// Options: `block` / `fail` / `append_new_columns` / `sync_all_columns`.
    ///
    /// `block` (default) keeps the dataset healthy and queryable using the registered schema.
    #[serde(default, skip_serializing_if = "is_default")]
    pub on_schema_change: OnSchemaChange,

    #[serde(default, skip_serializing_if = "is_default")]
    pub ready_state: ReadyState,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<Metrics>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vectors: Option<VectorStore>,

    /// Dataset-level full-text search store configuration.
    /// When present, overrides the per-column `index_store` setting and routes
    /// FTS through the specified external engine (e.g. `elasticsearch`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_text_search: Option<FtsStore>,

    /// Forwards this dataset's change-data-capture stream to a Drasi source, so
    /// Drasi continuous queries observe the same changes the runtime applies to
    /// the local accelerator. Requires `acceleration.refresh_mode: changes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drasi: Option<DrasiConfig>,

    /// Configures whether the dataset availability monitor is enabled for this dataset.
    /// When enabled, the runtime will periodically check dataset availability
    /// and report metrics. Dataset availability is only checked if the dataset is not accelerated.
    #[serde(default, skip_serializing_if = "is_default")]
    pub check_availability: CheckAvailability,

    /// How often the runtime probes the (non-accelerated) source backing this
    /// dataset to confirm it is still reachable. Accepts a duration string
    /// (e.g. `60s`, `5m`). Availability monitoring is **opt-in**: leave this
    /// unset and the dataset is not monitored. Only applies to non-accelerated
    /// datasets with `check_availability: auto`. When a probe fails the dataset
    /// is marked `Error` (visible via `GET /v1/datasets?status=true`) until a
    /// later probe succeeds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_availability_interval: Option<String>,
}

impl Nameable for Dataset {
    fn name(&self) -> &str {
        &self.name
    }
}

impl Dataset {
    #[must_use]
    pub fn new(from: impl Into<String>, name: impl Into<String>) -> Self {
        Dataset {
            from: from.into(),
            name: name.into(),
            description: None,
            metadata: HashMap::default(),
            columns: Vec::default(),
            access: AccessMode::default(),
            params: None,
            has_metadata_table: None,
            replication: None,
            time_column: None,
            time_format: None,
            time_partition_column: None,
            time_partition_format: None,
            acceleration: None,
            embeddings: Vec::default(),
            depends_on: Vec::default(),
            unsupported_type_action: None,
            on_schema_change: OnSchemaChange::default(),
            ready_state: ReadyState::default(),
            metrics: None,
            vectors: None,
            full_text_search: None,
            drasi: None,
            check_availability: CheckAvailability::default(),
            check_availability_interval: None,
        }
    }

    /// Sets the `mode` of an `acceleration` block that names none to the default of this
    /// dataset's connector ([`Mode::unset_for_connector`]), when that default is not `memory`.
    /// A block that names a mode keeps it, and a dataset with no block gets none.
    ///
    /// Everything that reads the block's mode afterwards reads the mode the dataset runs
    /// with; [`Acceleration::mode`] alone would resolve the unset one to `memory`. The
    /// Spicepod is not changed: an unset `mode` is written back out unset.
    pub fn fill_unset_acceleration_mode(&mut self) {
        // The connector splits from its path as the runtime splits it. A `from` with no
        // delimiter names no connector that has a default of its own.
        let Some((end, _)) = super::find_first_delimiter(&self.from) else {
            return;
        };
        let unset = Mode::unset_for_connector(&self.from[..end]);
        if unset == Mode::default() {
            return;
        }
        if let Some(acceleration) = self.acceleration.as_mut() {
            acceleration.mode.get_or_insert(unset);
        }
    }

    #[must_use]
    pub fn with_params(self, params: Params) -> Self {
        Self {
            params: Some(params),
            ..self
        }
    }

    #[must_use]
    pub fn has_embeddings(&self) -> bool {
        !self.embeddings.is_empty() || self.columns.iter().any(|c| !c.embeddings.is_empty())
    }

    /// Find any primary keys explicitly defined in the [`Dataset`]. Order of precedence:
    ///  1. Primary key defined in `.columns[].embeddings[].row_id`
    ///  2. Primary key defined in `.columns[].full_text_search[].row_id`
    ///  3. Primary key defined in `.embeddings[].column_pk` (on the path to deprecation)
    pub fn primary_key_override(&self) -> Option<Vec<String>> {
        let pks_from_embeddings: Option<Vec<String>> =
            self.embeddings.iter().find_map(|e| e.primary_keys.clone());

        let mut pks_from_columns: Option<Vec<String>> = self
            .columns
            .iter()
            .find_map(|c| c.embeddings.iter().find_map(|e| e.row_ids.clone()));

        let pks_from_fts: Option<Vec<String>> = self
            .columns
            .iter()
            .find_map(|c| c.full_text_search.as_ref().and_then(|f| f.row_ids.clone()));

        pks_from_columns = pks_from_columns.or(pks_from_fts);

        let primary_keys = match (pks_from_columns, pks_from_embeddings) {
            (Some(pks), None) | (None, Some(pks)) => pks,
            (Some(pks), Some(_)) => {
                tracing::warn!(
                    "Dataset '{}' provided primary keys in both `.columns[].embeddings[].row_id` and `.embeddings[].primary_keys`. Using the former.",
                    self.name
                );
                pks
            }
            (None, None) => return None,
        };

        Some(primary_keys)
    }

    #[must_use]
    pub fn metadata(&self) -> HashMap<String, String> {
        let mut metadata = HashMap::new();
        if let Some(d) = self.description.as_ref() {
            metadata.insert("description".to_string(), d.clone());
        }
        for (k, v) in &self.metadata {
            metadata.insert(k.clone(), metadata_value_to_string(v));
        }
        metadata
    }
}

impl WithDependsOn<Dataset> for Dataset {
    fn depends_on(&self, depends_on: &[String]) -> Dataset {
        Dataset {
            from: self.from.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            metadata: self.metadata.clone(),
            columns: self.columns.clone(),
            access: self.access.clone(),
            params: self.params.clone(),
            has_metadata_table: self.has_metadata_table,
            replication: self.replication.clone(),
            time_column: self.time_column.clone(),
            time_format: self.time_format.clone(),
            time_partition_column: self.time_partition_column.clone(),
            time_partition_format: self.time_partition_format.clone(),
            acceleration: self.acceleration.clone(),
            embeddings: self.embeddings.clone(),
            depends_on: depends_on.to_vec(),
            unsupported_type_action: self.unsupported_type_action,
            on_schema_change: self.on_schema_change,
            ready_state: self.ready_state,
            metrics: self.metrics.clone(),
            vectors: self.vectors.clone(),
            full_text_search: self.full_text_search.clone(),
            drasi: self.drasi.clone(),
            check_availability: self.check_availability,
            check_availability_interval: self.check_availability_interval.clone(),
        }
    }
}

pub mod replication {
    #[cfg(feature = "schemars")]
    use schemars::JsonSchema;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    #[cfg_attr(feature = "schemars", derive(JsonSchema))]
    pub struct Replication {
        #[serde(default)]
        pub enabled: bool,
    }
}

/// This is deprecated, use `unsupported_type_action` instead.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum InvalidTypeAction {
    Error,
    Warn,
    Ignore,
}

/// Helper struct for deserializing Dataset with custom logic for handling `InvalidTypeAction` migration
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DatasetDeserializer {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    from: String,
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    metadata: HashMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    columns: Vec<Column>,
    #[serde(default, skip_serializing_if = "is_default", alias = "mode")]
    access: AccessMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    params: Option<Params>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    has_metadata_table: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replication: Option<replication::Replication>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time_format: Option<TimeFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time_partition_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time_partition_format: Option<TimeFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acceleration: Option<Acceleration>,
    #[serde(rename = "embeddings", default, skip_serializing_if = "Vec::is_empty")]
    embeddings: Vec<ColumnEmbeddingConfig>,
    #[serde(rename = "dependsOn", default, skip_serializing_if = "Vec::is_empty")]
    depends_on: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[deprecated(since = "1.0.3", note = "Use `unsupported_type_action` instead.")]
    invalid_type_action: Option<InvalidTypeAction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unsupported_type_action: Option<UnsupportedTypeAction>,
    #[serde(default, skip_serializing_if = "is_default")]
    on_schema_change: OnSchemaChange,
    #[serde(default, skip_serializing_if = "is_default")]
    ready_state: ReadyState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metrics: Option<Metrics>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    vectors: Option<VectorStore>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    full_text_search: Option<FtsStore>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    drasi: Option<DrasiConfig>,
    #[serde(default, skip_serializing_if = "is_default")]
    check_availability: CheckAvailability,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    check_availability_interval: Option<String>,
}

#[expect(deprecated)]
impl TryFrom<DatasetDeserializer> for Dataset {
    type Error = String;

    fn try_from(deserializer: DatasetDeserializer) -> Result<Self, Self::Error> {
        // If unsupported_type_action is set, use it directly
        // If invalid_type_action is set but unsupported_type_action isn't, convert invalid_type_action
        let unsupported_type_action = match (
            deserializer.unsupported_type_action,
            deserializer.invalid_type_action,
        ) {
            (Some(unsupported), _) => Some(unsupported), // Prefer unsupported_type_action if present
            (None, Some(invalid)) => {
                // Convert from InvalidTypeAction to UnsupportedTypeAction
                tracing::warn!(
                    "{}: `dataset.invalid_type_action` is deprecated, use `dataset.unsupported_type_action` instead",
                    deserializer.name
                );
                Some(match invalid {
                    InvalidTypeAction::Error => UnsupportedTypeAction::Error,
                    InvalidTypeAction::Warn => UnsupportedTypeAction::Warn,
                    InvalidTypeAction::Ignore => UnsupportedTypeAction::Ignore,
                })
            }
            (None, None) => None,
        };

        Ok(Dataset {
            from: deserializer.from,
            name: deserializer.name,
            description: deserializer.description,
            metadata: deserializer.metadata,
            columns: deserializer.columns,
            access: deserializer.access,
            params: deserializer.params,
            has_metadata_table: deserializer.has_metadata_table,
            replication: deserializer.replication,
            time_column: deserializer.time_column,
            time_format: deserializer.time_format,
            time_partition_column: deserializer.time_partition_column,
            time_partition_format: deserializer.time_partition_format,
            acceleration: deserializer.acceleration,
            embeddings: deserializer.embeddings,
            depends_on: deserializer.depends_on,
            unsupported_type_action,
            on_schema_change: deserializer.on_schema_change,
            ready_state: deserializer.ready_state,
            metrics: deserializer.metrics,
            vectors: deserializer.vectors,
            full_text_search: deserializer.full_text_search,
            drasi: deserializer.drasi,
            check_availability: deserializer.check_availability,
            check_availability_interval: deserializer.check_availability_interval,
        })
    }
}

#[cfg(test)]
mod check_availability_tests {
    use super::*;
    use yaml;

    #[test]
    fn test_check_availability_enabled_by_default() {
        let yaml = r"
            name: test
            from: file://test.csv
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.check_availability, CheckAvailability::Auto);
    }

    #[test]
    fn test_check_availability_disabled_via_config() {
        let yaml = r"
            name: test
            from: file://test.csv
            check_availability: disabled
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.check_availability, CheckAvailability::Disabled);
    }

    #[test]
    fn test_check_availability_enabled_via_config() {
        let yaml = r"
            name: test
            from: file://test.csv
            check_availability: auto
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.check_availability, CheckAvailability::Auto);
    }

    #[test]
    fn test_check_availability_interval_unset_by_default() {
        let yaml = r"
            name: test
            from: file://test.csv
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.check_availability_interval, None);
    }

    #[test]
    fn test_check_availability_interval_parsed_from_config() {
        let yaml = r"
            name: test
            from: file://test.csv
            check_availability_interval: 30s
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.check_availability_interval.as_deref(), Some("30s"));
    }
}

#[cfg(test)]
mod schema_inference_removed_tests {
    use super::*;
    use yaml;

    /// `schema_inference` was removed; because `DatasetDeserializer` denies unknown
    /// fields, a Spicepod still specifying it must fail to parse rather than be
    /// silently ignored. Guards the breaking-change behavior.
    #[test]
    fn schema_inference_field_is_rejected() {
        let yaml = r"
            name: test
            from: postgres:public.orders
            schema_inference: extended
        ";
        let err = yaml::from_str::<Dataset>(yaml)
            .expect_err("`schema_inference` must be rejected as an unknown field");
        // Assert it failed for the RIGHT reason — the deny_unknown_fields rejection
        // naming `schema_inference` — not some unrelated YAML/serde error.
        let msg = err.to_string();
        assert!(
            msg.contains("unknown field") && msg.contains("schema_inference"),
            "expected an unknown-field error naming `schema_inference`, got: {msg}"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use yaml;

    #[test]
    fn a_disabled_acceleration_block_reports_what_the_dataset_will_ignore() {
        // The shape the runtime reads this through: the whole dataset as
        // written, its acceleration block still optional. Asserted here so the
        // caller's expression is exercised against the same types it uses.
        let yaml = r"
            name: api_data
            from: https://api.example.com
            acceleration:
              enabled: false
              engine: duckdb
              refresh_mode: caching
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        let ignored = dataset
            .acceleration
            .as_ref()
            .map_or_default(Acceleration::fields_ignored_when_disabled);
        assert_eq!(
            ignored.join(", "),
            "engine, refresh_mode",
            "a dataset that turns acceleration off has to say what it dropped"
        );
    }

    /// The mode a dataset written as `yaml` runs with once its unset mode is filled in:
    /// `None` when it has no `acceleration` block.
    fn mode_after_fill(yaml: &str) -> Option<Mode> {
        let mut dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        dataset.fill_unset_acceleration_mode();
        dataset.acceleration.as_ref().map(Acceleration::mode)
    }

    #[test]
    fn an_otlp_dataset_whose_acceleration_names_no_mode_is_stored_in_a_file() {
        // The acceleration is the only copy of an OpenTelemetry signal's records, so a
        // block that sets everything but the mode must not leave them in memory.
        for from in [
            "otlp:logs",
            "otlp:metrics",
            "otlp:traces",
            "otlp:profiles",
            "otlp://logs",
            "otlp/logs",
        ] {
            let yaml = format!(
                "
                name: signal
                from: {from}
                acceleration:
                  engine: cayenne
                  refresh_mode: append
                "
            );
            assert_eq!(mode_after_fill(&yaml), Some(Mode::File), "from: {from}");
        }
    }

    #[test]
    fn an_otlp_dataset_keeps_the_mode_its_acceleration_names() {
        for (written, mode) in [
            ("memory", Mode::Memory),
            ("file", Mode::File),
            ("file_create", Mode::FileCreate),
            ("file_update", Mode::FileUpdate),
        ] {
            let yaml = format!(
                "
                name: signal
                from: otlp:logs
                acceleration:
                  engine: cayenne
                  mode: {written}
                "
            );
            assert_eq!(mode_after_fill(&yaml), Some(mode), "mode: {written}");
        }
    }

    #[test]
    fn an_unset_otlp_mode_is_written_back_out_unset() {
        // A Spicepod that is written out and read again must not carry `mode: memory` for a
        // block that never named a mode: a named `memory` is kept, so the rewrite would
        // move the dataset's records into memory.
        let yaml = "
            name: signal
            from: otlp:logs
            acceleration:
              retention_period: 7d
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        let written = yaml::to_string(&dataset).expect("Failed to write Dataset");
        let mut read: Dataset = yaml::from_str(&written).expect("Failed to parse Dataset");
        assert_eq!(
            read.acceleration
                .as_ref()
                .map(|acceleration| &acceleration.mode),
            Some(&None),
            "{written}"
        );
        read.fill_unset_acceleration_mode();
        assert_eq!(
            read.acceleration.as_ref().map(Acceleration::mode),
            Some(Mode::File)
        );
        assert_eq!(
            read.acceleration
                .as_ref()
                .and_then(|acceleration| acceleration.retention_period.as_deref()),
            Some("7d")
        );
    }

    #[test]
    fn filling_an_unset_mode_adds_no_acceleration_block() {
        let yaml = "
            name: signal
            from: otlp:logs
        ";
        assert_eq!(mode_after_fill(yaml), None);
    }

    #[test]
    fn datasets_of_other_connectors_keep_an_unset_mode_in_memory() {
        // `otlp` with no delimiter is a dataset path, not the connector, and `sink:otlp`
        // names the sink connector.
        for from in [
            "sink",
            "sink:otlp",
            "otlp",
            "postgres:public.otlp",
            "s3://otlp/logs/",
        ] {
            let yaml = format!(
                "
                name: other
                from: {from}
                acceleration:
                  engine: cayenne
                "
            );
            let mut dataset: Dataset = yaml::from_str(&yaml).expect("Failed to parse Dataset");
            dataset.fill_unset_acceleration_mode();
            let acceleration = dataset.acceleration.expect("the block is kept");
            assert_eq!(acceleration.mode, None, "from: {from}");
            assert_eq!(acceleration.mode(), Mode::Memory, "from: {from}");
        }
    }

    #[test]
    fn a_dataset_with_no_acceleration_block_reports_nothing() {
        let yaml = r"
            name: api_data
            from: https://api.example.com
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(
            dataset
                .acceleration
                .as_ref()
                .map_or_default(Acceleration::fields_ignored_when_disabled),
            [] as [String; 0]
        );
    }

    #[test]
    fn test_invalid_type_action_migration() {
        // Test when only invalid_type_action is present
        let yaml = r"
            name: test
            from: test
            invalid_type_action: warn
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(
            dataset.unsupported_type_action,
            Some(UnsupportedTypeAction::Warn)
        );

        // Test when only unsupported_type_action is present
        let yaml = r"
            name: test
            from: test
            unsupported_type_action: warn
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(
            dataset.unsupported_type_action,
            Some(UnsupportedTypeAction::Warn)
        );

        // Test when both are present - unsupported_type_action should take precedence
        let yaml = r"
            name: test
            from: test
            invalid_type_action: error
            unsupported_type_action: warn
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(
            dataset.unsupported_type_action,
            Some(UnsupportedTypeAction::Warn)
        );

        // Test when neither is present
        let yaml = r"
            name: test
            from: test
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.unsupported_type_action, None);
    }

    #[test]
    fn test_time_format_case_insensitive_iso8601() {
        // Uppercase ISO8601 (original format)
        let yaml = r"
            name: test
            from: test
            time_format: ISO8601
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::ISO8601));

        // Lowercase iso8601
        let yaml = r"
            name: test
            from: test
            time_format: iso8601
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::ISO8601));

        // Mixed case Iso8601
        let yaml = r"
            name: test
            from: test
            time_format: Iso8601
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::ISO8601));
    }

    #[test]
    fn test_deserialize_default_on_schema_change() {
        let yaml = r"
            name: test
            from: test
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.on_schema_change, OnSchemaChange::Block);
    }

    #[test]
    fn test_deserialize_all_on_schema_change_modes() {
        for (yaml_value, expected) in [
            ("block", OnSchemaChange::Block),
            ("fail", OnSchemaChange::Fail),
            ("append_new_columns", OnSchemaChange::AppendNewColumns),
            ("sync_all_columns", OnSchemaChange::SyncAllColumns),
            ("drop_and_recreate", OnSchemaChange::DropAndRecreate),
        ] {
            let yaml = format!(
                r"
                    name: test
                    from: test
                    on_schema_change: {yaml_value}
                "
            );
            let dataset: Dataset = yaml::from_str(&yaml)
                .unwrap_or_else(|_| panic!("should parse on_schema_change '{yaml_value}'"));
            assert_eq!(
                dataset.on_schema_change, expected,
                "unexpected parse for '{yaml_value}'"
            );
        }
    }

    #[test]
    fn test_time_format_case_insensitive_other_variants() {
        // Uppercase TIMESTAMP
        let yaml = r"
            name: test
            from: test
            time_format: TIMESTAMP
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::Timestamp));

        // Mixed case Unix_Seconds
        let yaml = r"
            name: test
            from: test
            time_format: Unix_Seconds
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::UnixSeconds));

        // Uppercase UNIX_MILLIS
        let yaml = r"
            name: test
            from: test
            time_format: UNIX_MILLIS
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::UnixMillis));

        // Mixed case Unix_Nanos
        let yaml = r"
            name: test
            from: test
            time_format: Unix_Nanos
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::UnixNanos));

        // Mixed case Timestamptz
        let yaml = r"
            name: test
            from: test
            time_format: Timestamptz
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::Timestamptz));

        // Uppercase DATE
        let yaml = r"
            name: test
            from: test
            time_format: DATE
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_format, Some(TimeFormat::Date));
    }

    #[test]
    fn test_time_format_invalid_value() {
        let yaml = r"
            name: test
            from: test
            time_format: invalid_format
        ";
        let result: Result<Dataset, _> = yaml::from_str(yaml);
        // The accepted values are listed by the custom `TimeFormat` deserializer, so
        // they are pinned here exactly as a user sees them.
        assert_eq!(
            result
                .expect_err("invalid time_format should fail to parse")
                .to_string(),
            "unknown variant `invalid_format`, expected one of `timestamp`, `timestamptz`, `unix_seconds`, `unix_millis`, `unix_nanos`, `ISO8601`, `date`"
        );
    }

    #[test]
    fn test_time_partition_format_case_insensitive() {
        // Verify time_partition_format also benefits from case-insensitive parsing
        let yaml = r"
            name: test
            from: test
            time_partition_format: iso8601
        ";
        let dataset: Dataset = yaml::from_str(yaml).expect("Failed to parse Dataset");
        assert_eq!(dataset.time_partition_format, Some(TimeFormat::ISO8601));
    }
}
