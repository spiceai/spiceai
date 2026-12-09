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

use crate::component::dataset::acceleration::OnConflictBehavior;
use crate::datafusion::SPICE_RUNTIME_SCHEMA;
use crate::dataupdate::UpdateType;
use crate::internal_table::{create_internal_accelerated_table, internal_acceleration};
use crate::{Runtime, status};
use crate::{component::dataset::TimeFormat, secrets::Secrets};
use arrow::array::{ArrayBuilder, MapBuilder, RecordBatch, StringArray, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow_schema::ArrowError;
use data_components::arrow::struct_builder::StructBuilder;
use datafusion::common::TableReference;
use datafusion_table_providers::util::column_reference::ColumnReference;
use datafusion_table_providers::util::constraints::UpsertOptions;
use futures::TryStreamExt;
use runtime_query_engine::query_engine::{QueryEngine, QueryRequest};
use snafu::prelude::*;
use snafu::{ResultExt, Snafu};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::RwLock;

use crate::accelerated::{AcceleratedTable, Retention};

pub mod correlation;
pub mod federated;
pub mod otel_exporter;
pub mod otlp_export;

pub const DEFAULT_TASK_HISTORY_TABLE: &str = "task_history";
/// Internal table name for the local (non-federated) task history table.
/// Used by cluster RPC handlers to query local data without triggering federated fan-out.
pub const LOCAL_TASK_HISTORY_TABLE: &str = "local_task_history";
pub const DEFAULT_TASK_HISTORY_RETENTION_PERIOD_SECS: u64 = 8 * 60 * 60; // 8 hours
pub const DEFAULT_TASK_HISTORY_RETENTION_CHECK_INTERVAL_SECS: u64 = 15 * 60; // 15 minutes

/// The most bytes `task_history` stores for one text value: `input`, `captured_output`,
/// `error_message`, or a label key or value. A longer value is cut at a character boundary and
/// ends with `...[truncated]`, so a large request cannot keep that much memory for the
/// retention period.
const MAX_STORED_TEXT_BYTES: usize = 1024 * 1024;

/// `value` cut to [`MAX_STORED_TEXT_BYTES`].
fn stored_text(value: &str) -> Cow<'_, str> {
    if value.len() <= MAX_STORED_TEXT_BYTES {
        return Cow::Borrowed(value);
    }
    let suffix = otel_exporter::TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX;
    let end = value.floor_char_boundary(MAX_STORED_TEXT_BYTES - suffix.len());
    Cow::Owned(format!("{}{suffix}", &value[..end]))
}

/// [`TaskSpan`] records information about the execution of a given task. On [`finish`], it will write to the datafusion.
#[derive(Clone)]
pub struct TaskSpan {
    pub(crate) trace_id: Arc<str>,

    /// A user-defined trace id that can be used to override the default trace id when exported.
    /// This is useful for when a trace id wants to be known before its eventually written to an exporter.
    /// If this isn't a valid 16-byte array (in 32 character hexadecimal representation), it will be ignored.
    pub(crate) trace_id_override: Option<Arc<str>>,

    /// An identifier for the top level [`TaskSpan`] that this [`TaskSpan`] occurs in.
    pub(crate) span_id: Arc<str>,

    /// An identifier to the [`TaskSpan`] that directly started this [`TaskSpan`].
    pub(crate) parent_span_id: Option<Arc<str>>,

    /// A span id that came from a client-initiated trace. When set, it indicates this span is the child of a trace for a broader, distributed system (i.e. greater than just `spiced` used for distributed tracing).
    ///
    /// Only used if `parent_span_id` is `None`.
    pub(crate) distributed_parent_id: Option<Arc<str>>,

    pub(crate) task: Arc<str>,
    pub(crate) input: Arc<str>,
    pub(crate) captured_output: Option<Arc<str>>,

    pub(crate) start_time: SystemTime,
    pub(crate) end_time: SystemTime,
    pub(crate) execution_duration_ms: f64,
    pub(crate) error_message: Option<Arc<str>>,
    pub(crate) labels: HashMap<Arc<str>, Arc<str>>,

    /// The node ID (advertise address) of the node that executed this task.
    /// Only populated in cluster mode.
    pub(crate) node_id: Option<Arc<str>>,
    // For top-level HTTP tasks, have a label:
    // - "http_status" (200, 400)
}

impl TaskSpan {
    pub async fn instantiate_table(
        status: Arc<status::RuntimeStatus>,
        retention_period_secs: u64,
        retention_check_interval_secs: u64,
        runtime: Arc<Runtime>,
        is_cluster_mode: bool,
    ) -> Result<Arc<AcceleratedTable>, Error> {
        let time_column = Some("start_time".to_string());
        let time_format = Some(TimeFormat::UnixSeconds);

        tracing::debug!("Task history retention period: {retention_period_secs} seconds");
        tracing::debug!(
            "Task history retention check interval: {retention_check_interval_secs} seconds"
        );

        let retention = Retention::builder(
            TableReference::partial(SPICE_RUNTIME_SCHEMA, DEFAULT_TASK_HISTORY_TABLE).to_string(),
        )
        .time_column(time_column.clone())
        .time_format(time_format)
        .time_period(Some(Duration::from_secs(retention_period_secs)))
        .check_interval(Some(Duration::from_secs(retention_check_interval_secs)))
        .enabled(true)
        .build();

        let tbl_reference =
            TableReference::partial(SPICE_RUNTIME_SCHEMA, DEFAULT_TASK_HISTORY_TABLE);

        let acceleration_settings = internal_acceleration().with_on_conflict(
            [(
                ColumnReference::new(vec!["span_id".to_string()]),
                OnConflictBehavior::Upsert(UpsertOptions::default()),
            )]
            .into(),
        );

        create_internal_accelerated_table(
            status,
            tbl_reference,
            Arc::new(TaskSpan::table_schema(is_cluster_mode)),
            Some(vec!["span_id".to_string()]),
            acceleration_settings,
            retention,
            Arc::new(RwLock::new(Secrets::default())),
            runtime,
        )
        .await
        .boxed()
        .context(UnableToRegisterTableSnafu)
    }

    fn table_schema(is_cluster_mode: bool) -> Schema {
        let mut fields = vec![
            Field::new("trace_id", DataType::Utf8, false),
            Field::new("span_id", DataType::Utf8, false),
            Field::new("parent_span_id", DataType::Utf8, true),
            Field::new("task", DataType::Utf8, false),
            Field::new("input", DataType::Utf8, false),
            Field::new("captured_output", DataType::Utf8, true),
            Field::new(
                "start_time",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ), // Note: Used for time column of Retention
            Field::new(
                "end_time",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("execution_duration_ms", DataType::Float64, false),
            Field::new("error_message", DataType::Utf8, true),
            Field::new(
                "labels",
                DataType::Map(
                    Arc::new(Field::new_struct(
                        "entries",
                        vec![
                            Arc::new(Field::new("keys", DataType::Utf8, false)),
                            Arc::new(Field::new("values", DataType::Utf8, false)),
                        ],
                        false,
                    )),
                    false,
                ),
                false,
            ),
        ];

        // Add node_id column only in cluster mode
        if is_cluster_mode {
            fields.push(Field::new("node_id", DataType::Utf8, false));
        }

        Schema::new(fields)
    }

    pub async fn write(df: Arc<dyn QueryEngine>, spans: Vec<TaskSpan>) -> Result<(), Error> {
        let overrides: Vec<_> = spans
            .iter()
            .filter_map(|s| {
                s.trace_id_override
                    .as_ref()
                    .filter(|new_trace| new_trace.as_ref() != s.trace_id.as_ref())
                    .map(|new_trace| (Arc::clone(&s.trace_id), Arc::clone(new_trace)))
            })
            .collect();

        // Get the schema from the registered table to ensure we use the correct schema
        // (with or without node_id depending on cluster mode)
        let table_ref = TableReference::partial(SPICE_RUNTIME_SCHEMA, DEFAULT_TASK_HISTORY_TABLE);
        let table_provider = df.get_table(&table_ref).await.context(TableNotFoundSnafu)?;
        let schema = table_provider.schema();

        let data = Self::to_record_batch(spans, schema.as_ref())
            .boxed()
            .context(UnableToWriteToTableSnafu)?;

        df.write_data(&table_ref, schema, vec![data], UpdateType::Append)
            .await
            .boxed()
            .map_err(|source| Error::UnableToWriteToTable { source })?;

        // Override trace_ids if necessary. Must be after above write so that it also handles override this batch of spans.
        for (from, to) in overrides {
            Self::override_trace_id(Arc::clone(&df), from, to)
                .await
                .boxed()
                .context(UnableToUpdateTracesSnafu)?;
        }

        Ok(())
    }

    async fn override_trace_id(
        df: Arc<dyn QueryEngine>,
        from: Arc<str>,
        to: Arc<str>,
    ) -> Result<(), Error> {
        let table_ref = TableReference::partial(SPICE_RUNTIME_SCHEMA, DEFAULT_TASK_HISTORY_TABLE);

        let sql = format!(
            "SELECT * FROM {} where trace_id = '{from}'",
            table_ref.to_quoted_string()
        );
        let overriden: Vec<_> = df
            .execute_query(QueryRequest::new(sql))
            .await
            .boxed()
            .map_err(|source| Error::UnableToUpdateTraces { source })?
            .try_collect::<Vec<RecordBatch>>()
            .await
            .boxed()
            .context(UnableToUpdateTracesSnafu)?
            .into_iter()
            .filter_map(|rb| {
                // Replace the trace id column with the new `to` trace id.
                let (idx, _) = rb.schema().column_with_name("trace_id")?;
                let mut cols = rb.columns().to_vec();

                cols[idx] = Arc::new(StringArray::from(vec![to.to_string(); rb.num_rows()]));
                Some(RecordBatch::try_new(rb.schema(), cols))
            })
            .collect::<Result<_, ArrowError>>()
            .boxed()
            .context(UnableToUpdateTracesSnafu)?;

        // Get the schema from the registered table
        let table_provider = df.get_table(&table_ref).await.context(TableNotFoundSnafu)?;
        let schema = table_provider.schema();

        df.write_data(&table_ref, schema, overriden, UpdateType::Changes)
            .await
            .boxed()
            .map_err(|source| Error::UnableToUpdateTraces { source })?;

        Ok(())
    }

    #[expect(clippy::cast_possible_truncation)]
    fn to_record_batch(spans: Vec<TaskSpan>, schema: &Schema) -> Result<RecordBatch, Error> {
        let mut struct_builder = StructBuilder::from_fields(schema.fields().clone(), spans.len());

        for span in spans {
            struct_builder.append(true);

            for (col_idx, field) in schema.fields().iter().enumerate() {
                let field_builder = struct_builder.field_builder_array(col_idx);
                match field.name().as_str() {
                    "trace_id" => {
                        let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                        str_builder.append_value(&span.trace_id);
                    }
                    "span_id" => {
                        let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                        str_builder.append_value(&span.span_id);
                    }
                    "parent_span_id" => {
                        let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                        match (&span.parent_span_id, &span.distributed_parent_id) {
                            (Some(parent_span_id), _) => str_builder.append_value(parent_span_id),
                            (None, Some(parent_id)) => str_builder.append_value(parent_id),
                            (None, None) => str_builder.append_null(),
                        }
                    }
                    "task" => {
                        let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                        str_builder.append_value(&span.task);
                    }
                    "input" => {
                        let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                        str_builder.append_value(stored_text(&span.input));
                    }
                    "captured_output" => {
                        let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                        match &span.captured_output {
                            Some(captured_output) => {
                                str_builder.append_value(stored_text(captured_output));
                            }
                            None => str_builder.append_null(),
                        }
                    }
                    "start_time" => {
                        let timestamp_builder = downcast_builder::<
                            arrow::array::TimestampNanosecondBuilder,
                        >(field_builder)?;
                        let start_time = span
                            .start_time
                            .duration_since(SystemTime::UNIX_EPOCH)
                            .boxed()
                            .context(UnableToCreateRowSnafu)?;
                        timestamp_builder.append_value(start_time.as_nanos() as i64);
                    }
                    "end_time" => {
                        let timestamp_builder = downcast_builder::<
                            arrow::array::TimestampNanosecondBuilder,
                        >(field_builder)?;
                        let end_time = span
                            .end_time
                            .duration_since(SystemTime::UNIX_EPOCH)
                            .boxed()
                            .context(UnableToCreateRowSnafu)?;
                        timestamp_builder.append_value(end_time.as_nanos() as i64);
                    }
                    "execution_duration_ms" => {
                        let float_builder =
                            downcast_builder::<arrow::array::Float64Builder>(field_builder)?;
                        float_builder.append_value(span.execution_duration_ms);
                    }
                    "error_message" => {
                        let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                        match &span.error_message {
                            Some(error_message) => {
                                str_builder.append_value(stored_text(error_message));
                            }
                            None => str_builder.append_null(),
                        }
                    }
                    "labels" => {
                        let map_builder = downcast_builder::<
                            MapBuilder<Box<dyn ArrayBuilder>, Box<dyn ArrayBuilder>>,
                        >(field_builder)?;
                        let (keys_field, values_field) = map_builder.entries();
                        let keys_field = downcast_builder::<StringBuilder>(keys_field)?;
                        let values_field = downcast_builder::<StringBuilder>(values_field)?;
                        for (key, value) in &span.labels {
                            keys_field.append_value(stored_text(key));
                            values_field.append_value(stored_text(value));
                        }
                        map_builder
                            .append(true)
                            .boxed()
                            .context(UnableToCreateRowSnafu)?;
                    }
                    "node_id" => {
                        let str_builder = downcast_builder::<StringBuilder>(field_builder)?;
                        match &span.node_id {
                            Some(node_id) => str_builder.append_value(node_id),
                            None => {
                                return Err(Error::MissingColumnsInRow {
                                    columns: "node_id".to_string(),
                                });
                            }
                        }
                    }
                    name => unreachable!("unexpected field name: {name}"),
                }
            }
        }

        Ok(struct_builder.finish().into())
    }
}

pub(crate) fn downcast_builder<T: ArrayBuilder>(
    builder: &mut dyn ArrayBuilder,
) -> Result<&mut T, Error> {
    builder
        .as_any_mut()
        .downcast_mut::<T>()
        .ok_or_else(|| Error::DowncastBuilder {
            expected: std::any::type_name::<T>(),
        })
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Error registering `task_history` table: {source}"))]
    UnableToRegisterTable {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Error writing to `task_history` table: {source}"))]
    UnableToWriteToTable {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Unable to update `trace_id` column in the `task_history` table: {source}"))]
    UnableToUpdateTraces {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Error creating `task_history` row: {source}"))]
    UnableToCreateRow {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Error validating `task_history` row. Columns {columns} are required but missing"
    ))]
    MissingColumnsInRow { columns: String },

    #[snafu(display("Unable to get table provider for `task_history` table: {source}"))]
    UnableToGetTableProvider {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("The `task_history` table was not found"))]
    TableNotFound,

    #[snafu(display("Unable to downcast ArrayBuilder to expected type {expected}"))]
    DowncastBuilder { expected: &'static str },

    #[snafu(display("Invalid `task_history` configuration: {source}"))]
    InvalidConfiguration {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::AsArray;

    fn span_with_text(text: &Arc<str>) -> TaskSpan {
        TaskSpan {
            trace_id: "1".repeat(32).into(),
            trace_id_override: None,
            span_id: "1".repeat(16).into(),
            parent_span_id: None,
            distributed_parent_id: None,
            task: "sql_query".into(),
            input: Arc::clone(text),
            captured_output: Some(Arc::clone(text)),
            start_time: SystemTime::UNIX_EPOCH,
            end_time: SystemTime::UNIX_EPOCH,
            execution_duration_ms: 0.0,
            error_message: Some(Arc::clone(text)),
            labels: HashMap::from([(Arc::clone(text), Arc::clone(text))]),
            node_id: None,
        }
    }

    #[test]
    fn each_stored_text_value_is_cut_to_the_byte_limit() {
        let suffix = otel_exporter::TRUNCATED_TASK_HISTORY_CONTEXT_SUFFIX;
        // One byte, then two-byte characters: the cut at an even offset falls inside a character
        // and steps back one byte to its start.
        let long: Arc<str> = format!("a{}", "é".repeat(MAX_STORED_TEXT_BYTES / 2)).into();
        let short: Arc<str> = "SELECT 1".into();
        let batch = TaskSpan::to_record_batch(
            vec![span_with_text(&long), span_with_text(&short)],
            &TaskSpan::table_schema(false),
        )
        .expect("task history rows");

        let column = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap_or_else(|| panic!("column {name}"))
                .as_string::<i32>()
                .clone()
        };
        let labels = batch
            .column_by_name("labels")
            .expect("column labels")
            .as_map()
            .clone();
        let stored = [
            ("input", column("input")),
            ("captured_output", column("captured_output")),
            ("error_message", column("error_message")),
            ("label key", labels.keys().as_string::<i32>().clone()),
            ("label value", labels.values().as_string::<i32>().clone()),
        ];
        for (name, values) in stored {
            let cut = values.value(0);
            assert!(
                cut.len() <= MAX_STORED_TEXT_BYTES,
                "{name} keeps {} bytes",
                cut.len()
            );
            let kept = cut
                .strip_suffix(suffix)
                .unwrap_or_else(|| panic!("{name} ends with {suffix}"));
            assert!(
                long.starts_with(kept),
                "{name} keeps the start of the value"
            );
            assert_eq!(
                kept.len(),
                MAX_STORED_TEXT_BYTES - suffix.len() - 1,
                "{name} is cut at the character boundary before the limit"
            );
            assert_eq!(values.value(1), "SELECT 1", "{name} keeps a short value");
        }
    }
}
