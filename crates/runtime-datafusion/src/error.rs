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

//! Spice specific errors that are returned as part of `DataFusionError::External`.

use std::{fmt::Display, sync::Arc};

use arrow_schema::ArrowError;
use datafusion::error::DataFusionError;
use datafusion_table_providers::util::retriable_error::RetriableError;
pub use util::{
    DATAFUSION_BUG_REPORT_MESSAGE, format_datafusion_error, sanitize_datafusion_error_message,
};

/// How a column a query was planned with differs from the table it reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlannedColumnChange {
    /// The column has another type or nullability.
    Retyped {
        old_type: arrow_schema::DataType,
        old_nullable: bool,
        new_type: arrow_schema::DataType,
        new_nullable: bool,
    },
    /// The table no longer has the column.
    Removed,
    /// The table has a column the query was not planned with.
    Added,
    /// The table has the column at another position.
    Moved,
}

/// The message of a query refused because a table it reads changed schema while the
/// query was planned, whichever check found the change ([`ScanSchemaChanged`],
/// [`PlannedSchemaChanged`]). Nothing ran, and the same query planned again reads the
/// table's current columns.
#[must_use]
pub fn schema_changed_while_planning_message(
    table: &str,
    column: &str,
    change: &PlannedColumnChange,
) -> String {
    let cause = match change {
        PlannedColumnChange::Retyped {
            old_type,
            old_nullable,
            new_type,
            new_nullable,
        } => {
            let nullability = |nullable: bool| match (old_nullable == new_nullable, nullable) {
                (true, _) => "",
                (false, true) => " (nullable)",
                (false, false) => " (not nullable)",
            };
            format!(
                "column '{column}' changed from `{old_type}`{} to `{new_type}`{}",
                nullability(*old_nullable),
                nullability(*new_nullable)
            )
        }
        PlannedColumnChange::Removed => format!("column '{column}' was removed"),
        PlannedColumnChange::Added => format!("column '{column}' was added"),
        PlannedColumnChange::Moved => format!("column '{column}' moved to another position"),
    };
    format!(
        "Failed to run the query on dataset '{table}', so it returned no rows. Cause: {cause} while the query was planned. Retry the query: it is planned again with the dataset's current columns. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change"
    )
}

/// A scan captured a column whose values cannot safely be presented with the
/// schema bound by its caller. The origin identifies that exact provider instance.
#[derive(Debug, snafu::Snafu)]
#[snafu(display(
    "{}",
    schema_changed_while_planning_message(
        table,
        column,
        &PlannedColumnChange::Retyped {
            old_type: old_type.clone(),
            old_nullable: *old_nullable,
            new_type: new_type.clone(),
            new_nullable: *new_nullable,
        }
    )
))]
pub struct ScanSchemaChanged {
    pub table: String,
    pub column: String,
    pub old_type: arrow_schema::DataType,
    pub new_type: arrow_schema::DataType,
    pub old_nullable: bool,
    pub new_nullable: bool,
    pub planned: arrow_schema::SchemaRef,
    pub captured: arrow_schema::SchemaRef,
    pub origin: Option<std::sync::Weak<dyn datafusion::catalog::TableProvider>>,
}

/// A query planned with columns a table it reads no longer has, found once the query
/// was planned and before any of it ran.
#[derive(Debug, snafu::Snafu)]
#[snafu(display("{}", schema_changed_while_planning_message(table, column, change)))]
pub struct PlannedSchemaChanged {
    pub table: String,
    pub column: String,
    pub change: PlannedColumnChange,
}

/// The refusal `e` is, or wraps, of a query planned while a table it reads changed
/// schema ([`ScanSchemaChanged`], [`PlannedSchemaChanged`]). Nothing ran and the same
/// query planned again can succeed, so HTTP answers it with 409 Conflict and Flight
/// with `ABORTED`, as it answers another optimistic-concurrency conflict.
#[must_use]
pub fn schema_changed_while_planning(
    e: &DataFusionError,
) -> Option<&(dyn std::error::Error + Send + Sync + 'static)> {
    match e {
        DataFusionError::External(source) => {
            if source.is::<ScanSchemaChanged>() || source.is::<PlannedSchemaChanged>() {
                Some(source.as_ref())
            } else if let Some(inner) = source.downcast_ref::<DataFusionError>() {
                schema_changed_while_planning(inner)
            } else if let Some(inner) = source.downcast_ref::<Arc<DataFusionError>>() {
                schema_changed_while_planning(inner)
            } else {
                None
            }
        }
        DataFusionError::Context(_, source) | DataFusionError::Diagnostic(_, source) => {
            schema_changed_while_planning(source)
        }
        DataFusionError::Shared(source) => schema_changed_while_planning(source),
        DataFusionError::Collection(errors) => {
            errors.first().and_then(schema_changed_while_planning)
        }
        DataFusionError::ArrowError(source, _) => match source.as_ref() {
            ArrowError::ExternalError(source) => source
                .downcast_ref::<DataFusionError>()
                .and_then(schema_changed_while_planning),
            _ => None,
        },
        _ => None,
    }
}

#[derive(Debug)]
pub enum SpiceExternalError {
    AccelerationNotReady {
        dataset_name: String,
    },
    /// A cluster scheduler cannot route the query to executors that have loaded
    /// the data it reads. Retrying later can succeed.
    PartitionsUnavailable {
        message: String,
    },
}

impl SpiceExternalError {
    #[must_use]
    pub fn acceleration_not_ready(
        dataset_name: String,
    ) -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(Self::AccelerationNotReady { dataset_name })
    }

    #[must_use]
    pub fn partitions_unavailable(message: String) -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(Self::PartitionsUnavailable { message })
    }
}

impl std::error::Error for SpiceExternalError {}

impl Display for SpiceExternalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SpiceExternalError::AccelerationNotReady { dataset_name } => write!(
                f,
                "Acceleration not ready; loading initial data for {dataset_name}"
            ),
            SpiceExternalError::PartitionsUnavailable { message } => write!(f, "{message}"),
        }
    }
}

#[must_use]
pub fn get_spice_df_error(e: &DataFusionError) -> Option<&SpiceExternalError> {
    match e {
        DataFusionError::External(e) => {
            if let Some(spice_err) = e.downcast_ref::<SpiceExternalError>() {
                Some(spice_err)
            } else if let Some(retry_err) = e.downcast_ref::<RetriableError>() {
                match retry_err {
                    RetriableError::DataRetrievalError {
                        source: DataFusionError::External(e),
                    } => e.downcast_ref::<SpiceExternalError>(),
                    _ => None,
                }
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Whether `e`, or an error it wraps, is [`SpiceExternalError::PartitionsUnavailable`].
#[must_use]
pub fn is_partitions_unavailable(e: &DataFusionError) -> bool {
    match e {
        DataFusionError::External(source) => source
            .downcast_ref::<SpiceExternalError>()
            .is_some_and(|e| matches!(e, SpiceExternalError::PartitionsUnavailable { .. })),
        DataFusionError::Context(_, source) | DataFusionError::Diagnostic(_, source) => {
            is_partitions_unavailable(source)
        }
        DataFusionError::Shared(source) => is_partitions_unavailable(source),
        DataFusionError::Collection(errors) => {
            errors.first().is_some_and(is_partitions_unavailable)
        }
        _ => false,
    }
}

/// Finds the root `DataFusionError` if multiple errors are nested, maintaining ownership of the `DataFusionError`.
/// We implement a custom matcher because we need to retain ownership of the `DataFusionError`, but `DataFusionError::find_root()` returns a reference.
///
/// This function does not unnest `Box<Arc<DataFusionError>>` because it cannot take ownership of the inner `DataFusionError`.
#[must_use]
pub fn find_datafusion_root(e: DataFusionError) -> DataFusionError {
    let mut last_error = e;

    tracing::debug!("Finding root of DataFusionError: {:?}", last_error);

    loop {
        match last_error {
            DataFusionError::External(err) => match err.downcast::<DataFusionError>() {
                Ok(inner) => last_error = *inner,
                Err(err) => match err.downcast::<Arc<DataFusionError>>() {
                    Ok(inner) => {
                        tracing::debug!("Found Arc<DataFusionError> in External: {:?}", inner);
                        return DataFusionError::External(inner);
                    }
                    Err(err) => return DataFusionError::External(err),
                },
            },
            DataFusionError::Context(_, err) => last_error = *err,

            // Attempt to convert `ArrowError`'s internal error into first `DataFusionError`, then `Arc<DataFusionError>`.
            DataFusionError::ArrowError(err_box, ref message) => {
                let possibly_df_err = if let ArrowError::ExternalError(e) = *err_box {
                    e.downcast::<DataFusionError>().map(|e| *e)
                } else {
                    // Return `last_error`. This should match the `_ => ...` arm below. We cannot pattern match since inner error is `Box<T>`.
                    return DataFusionError::ArrowError(err_box, message.clone());
                };
                match possibly_df_err {
                    Ok(df_err) => last_error = df_err,
                    Err(err) => match err.downcast::<Arc<DataFusionError>>().map(|e| *e) {
                        Ok(df_err) => {
                            return DataFusionError::ArrowError(
                                Box::new(ArrowError::ExternalError(Box::new(df_err))),
                                message.clone(),
                            );
                        }
                        Err(err) => {
                            return DataFusionError::ArrowError(
                                Box::new(ArrowError::ExternalError(err)),
                                message.clone(),
                            );
                        }
                    },
                }
            }
            _ => return last_error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, TimeUnit};

    fn scan_like(scan: &ScanSchemaChanged) -> ScanSchemaChanged {
        ScanSchemaChanged {
            table: scan.table.clone(),
            column: scan.column.clone(),
            old_type: scan.old_type.clone(),
            new_type: scan.new_type.clone(),
            old_nullable: scan.old_nullable,
            new_nullable: scan.new_nullable,
            planned: Arc::clone(&scan.planned),
            captured: Arc::clone(&scan.captured),
            origin: None,
        }
    }

    fn utc_micros() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    }

    /// One wording, naming the dataset and the column and saying what to do, for every
    /// change either check finds.
    #[test]
    fn a_schema_change_while_planning_names_the_dataset_the_column_and_the_retry() {
        let tail = "while the query was planned. Retry the query: it is planned again with the dataset's current columns. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change";
        let head = "Failed to run the query on dataset 'ev', so it returned no rows. Cause:";
        for (column, change, cause) in [
            (
                "ts",
                PlannedColumnChange::Retyped {
                    old_type: DataType::Timestamp(TimeUnit::Microsecond, None),
                    old_nullable: true,
                    new_type: utc_micros(),
                    new_nullable: true,
                },
                "column 'ts' changed from `Timestamp(µs)` to `Timestamp(µs, \"UTC\")`",
            ),
            (
                "x",
                PlannedColumnChange::Retyped {
                    old_type: DataType::Float32,
                    old_nullable: false,
                    new_type: DataType::Float32,
                    new_nullable: true,
                },
                "column 'x' changed from `Float32` (not nullable) to `Float32` (nullable)",
            ),
            ("x", PlannedColumnChange::Removed, "column 'x' was removed"),
            ("y", PlannedColumnChange::Added, "column 'y' was added"),
            (
                "x",
                PlannedColumnChange::Moved,
                "column 'x' moved to another position",
            ),
        ] {
            assert_eq!(
                schema_changed_while_planning_message("ev", column, &change),
                format!("{head} {cause} {tail}")
            );
        }
    }

    /// Both refusals carry the same text, and are found through the wrappers the
    /// planner and the executor put around them.
    #[test]
    fn both_refusals_are_found_through_their_wrappers() {
        let scan = ScanSchemaChanged {
            table: "ev".to_string(),
            column: "ts".to_string(),
            old_type: DataType::Timestamp(TimeUnit::Microsecond, None),
            new_type: utc_micros(),
            old_nullable: true,
            new_nullable: true,
            planned: Arc::new(arrow_schema::Schema::empty()),
            captured: Arc::new(arrow_schema::Schema::empty()),
            origin: None,
        };
        let planned = PlannedSchemaChanged {
            table: "ev".to_string(),
            column: "ts".to_string(),
            change: PlannedColumnChange::Retyped {
                old_type: DataType::Timestamp(TimeUnit::Microsecond, None),
                old_nullable: true,
                new_type: utc_micros(),
                new_nullable: true,
            },
        };
        assert_eq!(scan.to_string(), planned.to_string());
        let text = planned.to_string();
        // Each wrapper around the one before: the bare refusal, then inside an Arrow
        // error, a collection, a shared error, another external error and a context.
        let wrapped = |error: Box<dyn std::error::Error + Send + Sync>| {
            let bare = DataFusionError::External(error);
            let arrow = DataFusionError::ArrowError(
                Box::new(ArrowError::ExternalError(Box::new(bare))),
                None,
            );
            let collection = DataFusionError::Collection(vec![arrow]);
            let shared =
                DataFusionError::Shared(Arc::new(DataFusionError::External(Box::new(collection))));
            DataFusionError::Context("planning".to_string(), Box::new(shared))
        };
        for error in [
            DataFusionError::External(Box::new(scan_like(&scan))),
            wrapped(Box::new(scan)),
            wrapped(Box::new(planned)),
        ] {
            assert_eq!(
                schema_changed_while_planning(&error).map(ToString::to_string),
                Some(text.clone()),
                "{error}"
            );
        }
        assert!(
            schema_changed_while_planning(&DataFusionError::Plan(text.clone())).is_none(),
            "only the typed refusal, never its text"
        );
    }
}
