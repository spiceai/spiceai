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

/// A scan captured a column whose values cannot safely be presented with the
/// schema bound by its caller. The origin identifies that exact provider instance.
#[derive(Debug, snafu::Snafu)]
#[snafu(display(
    "Column '{column}' of table '{table}' changed from {old_type} (nullable: {old_nullable}) to {new_type} (nullable: {new_nullable}) during query planning. Plan the query again with the current schema. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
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
    /// A table the query reads changed its schema between binding the query and
    /// capturing its scans, and the query could not be planned again. Retrying
    /// the query plans it against the new schema.
    SchemaChangedDuringPlanning {
        table: String,
    },
    /// An acknowledged ingest-log record is unreadable, so this dataset cannot
    /// answer a complete query until its log is repaired.
    IngestLogUnreadable {
        message: String,
    },
    /// The full-text index of a dataset cannot be built until its source can be read
    /// with the schema the acceleration holds. Retrying later can succeed.
    FullTextIndexAwaitsSource {
        dataset_name: String,
        cause: String,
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

    #[must_use]
    pub fn schema_changed_during_planning(
        table: String,
    ) -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(Self::SchemaChangedDuringPlanning { table })
    }

    #[must_use]
    pub fn full_text_index_awaits_source(
        dataset_name: String,
        cause: String,
    ) -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(Self::FullTextIndexAwaitsSource {
            dataset_name,
            cause,
        })
    }

    #[must_use]
    pub fn ingest_log_unreadable(message: String) -> Box<dyn std::error::Error + Send + Sync> {
        Box::new(Self::IngestLogUnreadable { message })
    }
}

/// The same recovery instruction for a writer and every replica of an
/// affected Cayenne dataset.
#[must_use]
pub fn unreadable_ingest_log_message(dataset: &str, seq: u64, path: &std::path::Path) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): acknowledged ingest log record {seq} of '{}' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        path.display()
    )
}

/// Refuse queries between loading a dataset and verifying the acknowledged
/// exports that its ingest log may still hold.
#[must_use]
pub fn unrecovered_ingest_log_message(dataset: &str) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): its acknowledged ingest log has not been recovered, so a complete result cannot be returned. Retry after recovery. If the dataset stays unavailable, inspect `/v1/datasets?status=true` and restore the named log file from backup. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

impl std::error::Error for SpiceExternalError {}

impl Display for SpiceExternalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SpiceExternalError::AccelerationNotReady { dataset_name } => write!(
                f,
                "Acceleration not ready; loading initial data for {dataset_name}"
            ),
            SpiceExternalError::PartitionsUnavailable { message }
            | SpiceExternalError::IngestLogUnreadable { message } => write!(f, "{message}"),
            SpiceExternalError::SchemaChangedDuringPlanning { table } => write!(
                f,
                "Table '{table}' changed schema while planning the query, so no result rows were returned. Retry the query to read the table with its new schema."
            ),
            SpiceExternalError::FullTextIndexAwaitsSource {
                dataset_name,
                cause,
            } => write!(
                f,
                "Failed to search dataset {dataset_name}: its full-text index is built once its source can be read with the schema the acceleration holds. Restore the source, then retry. Cause: {cause}"
            ),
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
    has_external_cause(e, &|source| {
        source
            .downcast_ref::<SpiceExternalError>()
            .is_some_and(|e| matches!(e, SpiceExternalError::PartitionsUnavailable { .. }))
    })
}

/// Whether a query would omit an acknowledged export from a damaged ingest log.
#[must_use]
pub fn is_ingest_log_unreadable(e: &DataFusionError) -> bool {
    has_external_cause(e, &|source| {
        source
            .downcast_ref::<SpiceExternalError>()
            .is_some_and(|e| matches!(e, SpiceExternalError::IngestLogUnreadable { .. }))
    })
}

/// Whether `e`, or an error it wraps, says that a table changed its schema while
/// the query was planned: [`SpiceExternalError::SchemaChangedDuringPlanning`] or
/// [`ScanSchemaChanged`]. The condition clears by itself, so a retry can succeed.
#[must_use]
pub fn is_schema_changed_during_planning(e: &DataFusionError) -> bool {
    has_external_cause(e, &|source| {
        source.is::<ScanSchemaChanged>()
            || source
                .downcast_ref::<SpiceExternalError>()
                .is_some_and(|e| {
                    matches!(e, SpiceExternalError::SchemaChangedDuringPlanning { .. })
                })
    })
}

/// Whether `e`, or an error it wraps, is a [`SpiceExternalError::FullTextIndexAwaitsSource`].
#[must_use]
pub fn is_full_text_index_awaiting_source(e: &DataFusionError) -> bool {
    has_external_cause(e, &|source| {
        source
            .downcast_ref::<SpiceExternalError>()
            .is_some_and(|e| matches!(e, SpiceExternalError::FullTextIndexAwaitsSource { .. }))
    })
}

/// Whether an `External` error in `e`, or in an error it wraps, satisfies `matches`.
/// A `Collection` is decided by its first error, as its status is.
fn has_external_cause(
    e: &DataFusionError,
    matches: &dyn Fn(&(dyn std::error::Error + Send + Sync + 'static)) -> bool,
) -> bool {
    match e {
        DataFusionError::External(source) => match source.downcast_ref::<DataFusionError>() {
            Some(inner) => has_external_cause(inner, matches),
            None => matches(source.as_ref()),
        },
        DataFusionError::Context(_, source) | DataFusionError::Diagnostic(_, source) => {
            has_external_cause(source, matches)
        }
        DataFusionError::Shared(source) => has_external_cause(source, matches),
        DataFusionError::Collection(errors) => errors
            .first()
            .is_some_and(|first| has_external_cause(first, matches)),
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
