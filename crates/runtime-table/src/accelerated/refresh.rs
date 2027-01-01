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
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Weak};

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::refresh_task_runner::RefreshTaskRunner;
use super::synchronized_table::SynchronizedTable;
use super::{SnapshotCreateTrigger, SnapshotCreationConfig, metrics};
use crate::accelerated::refresh_completion::{RefreshCompletion, RefreshRequestId};
use crate::accelerated::refresh_task::{
    RefreshOutcome, RefreshTask, append_cursor::AppendCursorStore,
};
use crate::accelerated::snapshots::{
    SnapshotCallback, canonical_checkpoint_schema, create_checkpoint_and_snapshot,
    create_periodic_snapshot_callback, spawn_snapshot_interval_task,
};
use crate::federated::FederatedTable;
use arrow::datatypes::Schema;
use cache::Caching;
use data_accelerator_api::BootstrapStatus;
use data_components::cdc::ChangesStream;
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use futures::future::BoxFuture;
use opentelemetry::KeyValue;
use rand::RngExt;
use runtime_acceleration::dataset_checkpoint::DatasetCheckpointer;
use runtime_acceleration::snapshot::ForceCreate;
use runtime_component::dataset::TimeFormat;
use runtime_component::dataset::acceleration::{RefreshMode, RefreshOnStartup};
use runtime_status as status;
use serde::{Deserialize, Serialize};
use snafu::prelude::*;
use spicepod::metric::Metrics;
use tokio::runtime::Handle;
use tokio::select;
use tokio::sync::mpsc::Receiver;
use tokio::sync::{RwLock, Semaphore, watch};
use tokio::time::{Instant, Sleep, sleep};
use tokio_util::sync::CancellationToken;

// The refresh-SQL types travel with their parser in `runtime-datafusion`: the
// parser produces them, and it sits below `runtime` so connectors can call it.
pub use runtime_datafusion::refresh_sql::{RefreshSQL, RefreshSQLColumns};

const TIME_FORMAT_DOCS: &str = "https://spiceai.org/docs/reference/spicepod/datasets#time_format";

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("{message}"))]
    TimeFormatMismatch { message: String },

    #[snafu(display("time_column '{time_column}' was not found in dataset {table_name}"))]
    NoTimeColumnFound {
        table_name: String,
        time_column: String,
    },
}

/// Why the overrides of an on-demand refresh were rejected before the refresh was queued.
#[derive(Debug, Snafu)]
pub enum InvalidRefreshOverrides {
    #[snafu(display(
        "refresh_mode '{mode}' is not supported for an on-demand refresh. Valid modes are 'full' or 'append'."
    ))]
    UnsupportedMode { mode: &'static str },

    #[snafu(display("Invalid refresh_sql: {source}"))]
    InvalidSql {
        source: runtime_datafusion::refresh_sql::Error,
    },

    /// The `refresh_sql` leaves out the dataset's `time_column`, or selects it with a
    /// type its `time_format` cannot read.
    #[snafu(display("Invalid refresh_sql: {source}"))]
    TimeColumnInvalid { source: Error },

    /// An append override on a dataset that is not itself refreshed in append mode and
    /// has neither a `time_column` nor a primary key: the append would read the whole
    /// source again and insert every row a second time.
    #[snafu(display(
        "Append mode requires either `time_column` or `primary_key` to be specified in the dataset configuration. For details, visit: https://spiceai.org/docs/components/data-accelerators/data-refresh#append"
    ))]
    AppendRequiresTimeColumnOrPrimaryKey,

    /// A refresh other than `append` of a dataset whose source reads no rows (`sink`,
    /// `otlp`): it would replace every row written to the dataset with none.
    #[snafu(display(
        "A '{mode}' refresh of dataset '{dataset}' would replace every row written to it with its source's, and its source holds none. Refresh it with `refresh_mode: append`. See: https://spiceai.org/docs/components/data-accelerators/data-refresh"
    ))]
    ReplacesWrittenRows { dataset: String, mode: &'static str },
}

/// The name a refresh mode is written with in a spicepod or a refresh request.
#[must_use]
pub const fn refresh_mode_name(mode: RefreshMode) -> &'static str {
    match mode {
        RefreshMode::Disabled => "disabled",
        RefreshMode::Full => "full",
        RefreshMode::Append => "append",
        RefreshMode::Changes => "changes",
        RefreshMode::Caching => "caching",
        RefreshMode::Snapshot => "snapshot",
    }
}

/// How a refresh that keeps each key's newest version by `time_column` resolves it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VersionsByTime {
    /// The accelerator resolves a full refresh's repeated keys as it writes them, by
    /// the row versions the refresh supplies. An append's first load into an empty
    /// table gets them too when the accelerator says it would take it.
    pub versions_resolved_after_write: bool,
}

#[derive(Clone, Debug)]
pub struct Refresh {
    pub(crate) time_column: Option<String>,
    pub(crate) time_format: Option<TimeFormat>,
    pub(crate) time_partition_column: Option<String>,
    pub(crate) time_partition_format: Option<TimeFormat>,
    pub(crate) check_interval: Option<Duration>,
    pub(crate) max_jitter: Option<Duration>,
    pub sql: Option<RefreshSQL>,
    /// Raw SQL string from an override request, not yet parsed.
    /// When set, this should be parsed into a `RefreshSQL` before use.
    pub(crate) override_sql_raw: Option<String>,
    /// A reload is owed: see [`Self::owe_reload`].
    pub(crate) reload: bool,
    /// Counts [`Self::owe_reload`] calls, so a reload settles only the debt it was started for.
    pub(crate) reload_generation: u64,
    pub(crate) mode: RefreshMode,
    pub(crate) period: Option<Duration>,
    /// `period` stands in for `retention_period` (no `refresh_data_window` is set), so
    /// the load window also keeps rows whose `time_column` is NULL: retention never
    /// deletes them (`NULL < cutoff` is not true), and dropping them at load would make
    /// the loaded set disagree with what retention keeps.
    pub(crate) period_keeps_null_time: bool,
    pub(crate) append_overlap: Option<Duration>,
    /// Keep each key's newest version by `time_column`: only rows newer than the
    /// version of their key already kept (see `refresh_task::latest_by_time`), resolved as the
    /// accelerator needs.
    pub(crate) versions_by_time: Option<VersionsByTime>,
    pub(crate) retry_enabled: bool,
    pub(crate) retry_max_attempts: Option<usize>,
    /// TTL for cache entries. Data older than this is considered stale.
    pub(crate) caching_ttl: Option<Duration>,
}

/// [`RefreshOverrides`] specifies the configurable options for a individual run of a refresh task.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RefreshOverrides {
    /// The SQL statement used for this refresh. Defaults to the `refresh_sql` specified in the spicepod, if any.
    #[serde(default, rename = "refresh_sql")]
    pub sql: Option<String>,

    /// The refresh mode to use for this refresh: `full` or `append`. Defaults to the `refresh_mode` specified in the spicepod, or `full`.
    #[serde(
        default,
        rename = "refresh_mode",
        deserialize_with = "parse_override_mode"
    )]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<OnDemandRefreshMode>))]
    pub mode: Option<RefreshMode>,

    /// The maximum amount of jitter to add to the refresh. Defaults to the `refresh_jitter_max` specified in the spicepod, or 10% of the `refresh_check_interval`.
    #[serde(
        default,
        rename = "refresh_jitter_max",
        deserialize_with = "parse_max_jitter"
    )]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>, example = "10s"))]
    pub max_jitter: Option<Duration>,
}

/// The `refresh_mode` values an on-demand refresh accepts, as documented in the API
/// schema. Requests are read as a [`RefreshMode`] and checked by
/// [`RefreshOverrides::validate_mode`].
#[cfg(feature = "openapi")]
#[derive(utoipa::ToSchema)]
#[schema(rename_all = "lowercase")]
#[expect(dead_code, reason = "only describes the API schema")]
enum OnDemandRefreshMode {
    Full,
    Append,
}

/// Reads `refresh_mode`. An unknown value is rejected naming only the modes an
/// on-demand refresh supports; a known but unsupported one is read, and rejected by
/// [`RefreshOverrides::validate_mode`] with its own message.
fn parse_override_mode<'de, D>(deserializer: D) -> Result<Option<RefreshMode>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(value) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };
    serde_json::from_value(serde_json::Value::String(value.clone()))
        .map(Some)
        .map_err(|_| {
            serde::de::Error::custom(format!(
                "unknown refresh_mode '{value}'. Valid modes are 'full' or 'append'."
            ))
        })
}

impl RefreshOverrides {
    /// Checks that the requested `refresh_mode`, if any, is one an on-demand refresh can
    /// run: `full` or `append`. The others are driven by their own workers (`changes`,
    /// `caching`, `snapshot`) or never refresh (`disabled`).
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRefreshOverrides::UnsupportedMode`] for any other mode.
    pub fn validate_mode(&self) -> Result<(), InvalidRefreshOverrides> {
        match self.mode {
            None | Some(RefreshMode::Full | RefreshMode::Append) => Ok(()),
            Some(mode) => UnsupportedModeSnafu {
                mode: refresh_mode_name(mode),
            }
            .fail(),
        }
    }

    /// Checks that an `append` override can run on a dataset that is not configured with
    /// `refresh_mode: append`, which the dataset's startup check has not seen. The spicepod
    /// rule applies: an append needs a `time_column` or a primary key, since otherwise it
    /// has no watermark and no key, and re-inserts the whole source.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRefreshOverrides::AppendRequiresTimeColumnOrPrimaryKey`] when it
    /// has neither.
    pub fn validate_append_keys(
        &self,
        refresh: &Refresh,
        has_primary_key: bool,
    ) -> Result<(), InvalidRefreshOverrides> {
        if self.mode == Some(RefreshMode::Append)
            && refresh.mode != RefreshMode::Append
            && refresh.time_column.is_none()
            && !has_primary_key
        {
            return AppendRequiresTimeColumnOrPrimaryKeySnafu.fail();
        }
        Ok(())
    }

    /// Checks that the refresh keeps the rows of a dataset whose source reads none
    /// (`sink`, `otlp`): its mode, or the dataset's own when the overrides set none, is
    /// `append`, which adds the source's rows (none) to those written. Any other mode
    /// replaces the written rows with the source's, deleting them all.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRefreshOverrides::ReplacesWrittenRows`] for any other mode.
    pub fn validate_keeps_written_rows(
        &self,
        dataset_name: &TableReference,
        refresh: &Refresh,
    ) -> Result<(), InvalidRefreshOverrides> {
        let mode = self.mode.unwrap_or(refresh.mode);
        if mode != RefreshMode::Append {
            return ReplacesWrittenRowsSnafu {
                dataset: dataset_name.to_string(),
                mode: refresh_mode_name(mode),
            }
            .fail();
        }
        Ok(())
    }

    /// Checks the overrides against the dataset they refresh, before the refresh is
    /// queued: the mode (see [`Self::validate_mode`]), that the `refresh_sql` parses
    /// against `source_schema`, and that the columns it selects carry the dataset's
    /// `time_column` (and `time_partition_column`) with a compatible format, as a
    /// spicepod `refresh_sql` must at startup. Without the time column, an append
    /// writes rows with a NULL time that the next append reads again.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRefreshOverrides`] naming the first check that fails.
    pub fn validate_for(
        &self,
        dataset_name: &TableReference,
        refresh: &Refresh,
        source_schema: Arc<Schema>,
    ) -> Result<(), InvalidRefreshOverrides> {
        self.validate_mode()?;
        let Some(sql) = self.sql.as_deref() else {
            return Ok(());
        };
        let (_, refresh_schema) = runtime_datafusion::refresh_sql::parse_refresh_sql(
            dataset_name.clone(),
            sql,
            source_schema,
        )
        .context(InvalidSqlSnafu)?;
        refresh
            .validate_time_format_inner(&dataset_name.to_string(), &refresh_schema, false)
            .context(TimeColumnInvalidSnafu)
    }
}

fn parse_max_jitter<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<String> = Option::deserialize(deserializer)?;
    match opt {
        Some(s) => fundu::parse_duration(&s)
            .map(Some)
            .map_err(serde::de::Error::custom),
        None => Ok(None),
    }
}

#[derive(Debug)]
pub(crate) enum NextRefresh {
    WaitFor(Duration),
    Disabled,
}

impl Refresh {
    #[must_use]
    pub fn new(mode: RefreshMode) -> Self {
        Self {
            mode,
            ..Default::default()
        }
    }

    #[must_use]
    pub fn time_column(mut self, time_column: String) -> Self {
        self.time_column = Some(time_column);
        self
    }

    #[must_use]
    pub fn time_format(mut self, time_format: TimeFormat) -> Self {
        self.time_format = Some(time_format);
        self
    }

    #[must_use]
    pub fn time_partition_column(mut self, time_partition_column: String) -> Self {
        self.time_partition_column = Some(time_partition_column);
        self
    }

    #[must_use]
    pub fn time_partition_format(mut self, time_partition_format: TimeFormat) -> Self {
        self.time_partition_format = Some(time_partition_format);
        self
    }

    #[must_use]
    pub fn check_interval(mut self, check_interval: Duration) -> Self {
        self.check_interval = Some(check_interval);
        self
    }

    #[must_use]
    pub fn max_jitter(mut self, max_jitter: Duration) -> Self {
        self.max_jitter = Some(max_jitter);
        self
    }

    #[must_use]
    pub fn refresh_sql(mut self, sql: RefreshSQL) -> Self {
        self.sql = Some(sql);
        self
    }

    /// Get the display SQL string for logging/status purposes.
    #[must_use]
    pub fn display_sql(&self) -> Option<String> {
        self.sql.as_ref().map(RefreshSQL::display_sql)
    }

    #[must_use]
    pub fn period(mut self, period: Duration) -> Self {
        self.period = Some(period);
        self
    }

    /// Mark `period` as derived from `retention_period`, so the load window also keeps
    /// rows whose `time_column` is NULL (retention never deletes them).
    #[must_use]
    pub fn period_keeps_null_time(mut self, keeps_null_time: bool) -> Self {
        self.period_keeps_null_time = keeps_null_time;
        self
    }

    #[must_use]
    pub fn append_overlap(mut self, append_overlap: Duration) -> Self {
        self.append_overlap = Some(append_overlap);
        self
    }

    #[must_use]
    pub fn versions_by_time(mut self, versions_by_time: Option<VersionsByTime>) -> Self {
        self.versions_by_time = versions_by_time;
        self
    }

    #[must_use]
    pub fn caching_ttl(mut self, caching_ttl: Duration) -> Self {
        self.caching_ttl = Some(caching_ttl);
        self
    }

    #[must_use]
    pub fn with_retry(mut self, enabled: bool, max_attempts: Option<usize>) -> Self {
        self.retry_enabled = enabled;
        self.retry_max_attempts = max_attempts;
        self
    }

    /// Apply overrides from a refresh request.
    ///
    /// Note: if the override includes a `sql` string, it is stored as the raw override.
    /// The caller is responsible for parsing it into a `RefreshSQL` using
    /// `runtime_datafusion::refresh_sql::parse_refresh_sql` before use
    /// (this requires table name and schema context).
    #[must_use]
    pub fn with_overrides(mut self, overrides: &RefreshOverrides) -> Self {
        if let Some(sql_str) = &overrides.sql {
            self.override_sql_raw = Some(sql_str.clone());
        }
        if let Some(mode) = overrides.mode {
            self.mode = mode;
        }
        if let Some(max_jitter) = overrides.max_jitter {
            self.max_jitter = Some(max_jitter);
        }
        self
    }

    /// Records that the acceleration must be loaded again in full: its partition filters
    /// changed, so it lacks the rows of newly assigned partitions and still holds those of
    /// removed ones. A refresh that skips an unchanged source, or an append that reads only
    /// rows newer than the acceleration's, would leave it so.
    pub(crate) fn owe_reload(&mut self) {
        self.reload = true;
        self.reload_generation += 1;
    }

    /// Records that a reload started for `generation` succeeded. A reload owed since then
    /// stays owed.
    pub(crate) fn reload_succeeded(&mut self, generation: u64) {
        if self.reload_generation == generation {
            self.reload = false;
        }
    }

    /// The refresh to run for this request. While a reload is owed, a full or append refresh
    /// runs as the reload: in full, and without a one-off `refresh_sql`, so that no other
    /// refresh can complete in its place with fewer rows.
    #[must_use]
    pub(crate) fn for_run(mut self) -> Self {
        if self.reload && matches!(self.mode, RefreshMode::Full | RefreshMode::Append) {
            self.mode = RefreshMode::Full;
            self.override_sql_raw = None;
        } else {
            self.reload = false;
        }
        self
    }

    /// Checks that the dataset's `time_column` exists in `schema` and that its
    /// Arrow type is compatible with the configured `time_format`.
    ///
    /// A string `time_format` such as `iso8601` on a column that is already a
    /// native timestamp or date is accepted: the format is ignored and a single
    /// warning is logged. Genuinely incompatible pairs remain errors.
    ///
    /// # Errors
    ///
    /// Returns an error if the time column is absent from the schema, or if its
    /// type cannot represent the declared `time_format`.
    pub fn validate_time_format(
        &self,
        dataset_name: &str,
        schema: &Arc<Schema>,
    ) -> Result<(), Error> {
        self.validate_time_format_inner(dataset_name, schema, true)
    }

    /// Same checks as [`Self::validate_time_format`], without logging when a
    /// string `time_format` is ignored on a native temporal column.
    ///
    /// Append refresh re-validates on every pass; the ignored-format warning
    /// belongs at dataset setup so it is emitted once.
    pub(crate) fn validate_time_format_inner(
        &self,
        dataset_name: &str,
        schema: &Arc<Schema>,
        log_ignored: bool,
    ) -> Result<(), Error> {
        let Some(time_column) = self.time_column.as_deref() else {
            return Ok(());
        };

        let Some((_, field)) = schema.column_with_name(time_column) else {
            return Err(Error::NoTimeColumnFound {
                table_name: dataset_name.to_string(),
                time_column: time_column.to_string(),
            });
        };

        validate_time_format_for_column(
            field.data_type(),
            dataset_name,
            time_column,
            self.time_format,
            TIME_COLUMN_FORMAT_KEYS,
            log_ignored,
        )?;

        let Some(time_partition_column) = self.time_partition_column.as_deref() else {
            return Ok(());
        };

        let Some((_, field)) = schema.column_with_name(time_partition_column) else {
            return Err(Error::NoTimeColumnFound {
                table_name: dataset_name.to_string(),
                time_column: time_partition_column.to_string(),
            });
        };

        validate_time_format_for_column(
            field.data_type(),
            dataset_name,
            time_partition_column,
            self.time_partition_format,
            TIME_PARTITION_FORMAT_KEYS,
            log_ignored,
        )
    }

    /// Determine the next refresh when Spice starts based on the refresh mode and the last checkpoint.
    pub(crate) async fn startup_next_refresh(
        &self,
        refresh_on_startup: RefreshOnStartup,
        last_checkpoint: Option<Arc<dyn DatasetCheckpointer>>,
    ) -> NextRefresh {
        tracing::debug!(
            "startup_next_refresh called with mode: {:?}, check_interval: {:?}",
            self.mode,
            self.check_interval
        );
        let previous_checkpoint = match self.mode {
            RefreshMode::Full => {
                // If there is no checkpoint, we need to start a refresh.
                let Some(ref last_checkpoint) = last_checkpoint else {
                    return NextRefresh::WaitFor(Duration::ZERO);
                };
                last_checkpoint.last_checkpoint_time().await.ok().flatten()
            }
            // Snapshot mode is interval-based and does not depend on the
            // dataset checkpoint (snapshot poll cadence is governed solely by
            // `check_interval`). The first poll happens immediately on startup
            // so we pick up any snapshot newer than what is on local disk.
            // Append and Changes modes are always refreshed since they stream changes from the source table.
            RefreshMode::Snapshot | RefreshMode::Append | RefreshMode::Changes => {
                return NextRefresh::WaitFor(Duration::ZERO);
            }
            // Caching mode handles refreshes in two ways:
            // 1. On-demand through cache misses (primary)
            // 2. Periodic background refresh of stale data (if refresh_check_interval is set)
            RefreshMode::Caching => {
                // refresh_on_startup=always schedules a startup refresh regardless of
                // whether a check_interval is configured. The actual execution time may still
                // be subject to downstream scheduling such as refresh jitter.
                if refresh_on_startup == RefreshOnStartup::Always {
                    tracing::info!(
                        "Caching mode with refresh_on_startup=always - scheduling startup refresh"
                    );
                    return NextRefresh::WaitFor(Duration::ZERO);
                }
                // If refresh_check_interval is set, enable periodic refresh for stale data
                if let Some(check_interval) = self.check_interval {
                    tracing::info!(
                        "Caching mode with refresh_check_interval={:?} - enabling periodic stale data refresh",
                        check_interval
                    );
                    // Start the periodic timer - the first refresh will happen after check_interval
                    return NextRefresh::WaitFor(check_interval);
                }
                tracing::debug!(
                    "Caching mode without refresh_check_interval - on-demand refresh only"
                );
                return NextRefresh::Disabled;
            }
            RefreshMode::Disabled => return NextRefresh::Disabled,
        };

        // If there is no previous checkpoint, we need to start a refresh.
        let Some(prev_checkpoint_time) = previous_checkpoint else {
            return NextRefresh::WaitFor(Duration::ZERO);
        };

        // Check if the refresh_sql has changed since the last checkpoint.
        // If it has, we need to re-run the refresh to apply the new SQL.
        if let Some(ref checkpointer) = last_checkpoint {
            match checkpointer.get_refresh_sql().await {
                Ok(stored_refresh_sql) => {
                    let current_refresh_sql = self.sql.as_ref().map(RefreshSQL::to_sql);
                    if stored_refresh_sql != current_refresh_sql {
                        tracing::info!(
                            "refresh_sql has changed since last checkpoint, triggering refresh"
                        );
                        return NextRefresh::WaitFor(Duration::ZERO);
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        "Failed to retrieve stored refresh_sql from checkpoint, triggering refresh: {e}"
                    );
                    return NextRefresh::WaitFor(Duration::ZERO);
                }
            }
        }

        // If the refresh interval is set, we need to start a refresh if the elapsed time since the last checkpoint is greater than the refresh interval.
        // Otherwise, we don't need to start a refresh.
        if let Some(check_interval) = self.check_interval {
            let elapsed_time_since_checkpoint = SystemTime::now()
                .duration_since(prev_checkpoint_time)
                .unwrap_or(Duration::ZERO);
            if elapsed_time_since_checkpoint > check_interval {
                // The elapsed time since the last checkpoint is greater than the refresh interval, so we need to refresh now.
                NextRefresh::WaitFor(Duration::ZERO)
            } else {
                match refresh_on_startup {
                    // The elapsed time since the last checkpoint is less than the refresh interval, so we need to wait for the refresh interval to pass.
                    RefreshOnStartup::Auto => NextRefresh::WaitFor(
                        check_interval
                            .checked_sub(elapsed_time_since_checkpoint)
                            .unwrap_or(Duration::ZERO),
                    ),
                    // The refresh mode is `Always`, so we need to refresh now.
                    RefreshOnStartup::Always => NextRefresh::WaitFor(Duration::ZERO),
                }
            }
        } else {
            match refresh_on_startup {
                // We have a previous checkpoint, but no refresh interval, so we don't need to refresh.
                RefreshOnStartup::Auto => NextRefresh::Disabled,
                // We have a previous checkpoint, but the refresh mode is `Always`, so we need to refresh now.
                RefreshOnStartup::Always => NextRefresh::WaitFor(Duration::ZERO),
            }
        }
    }
}

/// Spicepod keys for the column and format being validated.
#[derive(Clone, Copy)]
struct TimeFormatConfigKeys {
    column: &'static str,
    format: &'static str,
}

const TIME_COLUMN_FORMAT_KEYS: TimeFormatConfigKeys = TimeFormatConfigKeys {
    column: "time_column",
    format: "time_format",
};

const TIME_PARTITION_FORMAT_KEYS: TimeFormatConfigKeys = TimeFormatConfigKeys {
    column: "time_partition_column",
    format: "time_partition_format",
};

const fn time_format_spicepod_name(time_format: TimeFormat) -> &'static str {
    match time_format {
        TimeFormat::Timestamp => "timestamp",
        TimeFormat::Timestamptz => "timestamptz",
        TimeFormat::UnixSeconds => "unix_seconds",
        TimeFormat::UnixMillis => "unix_millis",
        TimeFormat::UnixNanos => "unix_nanos",
        TimeFormat::ISO8601 => "iso8601",
        TimeFormat::Date => "date",
    }
}

const fn is_string_time_format(time_format: TimeFormat) -> bool {
    matches!(time_format, TimeFormat::ISO8601)
}

fn is_native_temporal_type(data_type: &arrow::datatypes::DataType) -> bool {
    matches!(
        data_type,
        arrow::datatypes::DataType::Timestamp(_, _)
            | arrow::datatypes::DataType::Date32
            | arrow::datatypes::DataType::Date64
    )
}

fn native_temporal_kind(data_type: &arrow::datatypes::DataType) -> Option<&'static str> {
    match data_type {
        arrow::datatypes::DataType::Timestamp(_, _) => Some("timestamp"),
        arrow::datatypes::DataType::Date32 | arrow::datatypes::DataType::Date64 => Some("date"),
        _ => None,
    }
}

/// Advice after ignoring a string format on a native temporal column.
///
/// A timezone-naive timestamp matches the default `timestamp` format, so the
/// setting can be removed. Date and timezone-aware timestamps do not: the
/// default would reject them, so recommend `date` or `timestamptz`.
fn ignored_string_time_format_advice(
    data_type: &arrow::datatypes::DataType,
    format_key: &str,
) -> String {
    match data_type {
        arrow::datatypes::DataType::Timestamp(_, Some(_)) => {
            format!("Set `{format_key}` to `timestamptz`.")
        }
        arrow::datatypes::DataType::Date32 | arrow::datatypes::DataType::Date64 => {
            format!("Set `{format_key}` to `date`.")
        }
        _ => format!("Remove `{format_key}` from the dataset configuration."),
    }
}

fn ignored_string_time_format_warning(
    dataset_name: &str,
    column_name: &str,
    time_format: TimeFormat,
    data_type: &arrow::datatypes::DataType,
    keys: TimeFormatConfigKeys,
) -> String {
    let kind = native_temporal_kind(data_type).unwrap_or("timestamp");
    format!(
        "Dataset '{dataset_name}' ignores `{format_key}: {format}` on `{column_key}` '{column_name}' because the column is already a {kind} ({data_type}). {advice} See: {TIME_FORMAT_DOCS}",
        format_key = keys.format,
        format = time_format_spicepod_name(time_format),
        column_key = keys.column,
        advice = ignored_string_time_format_advice(data_type, keys.format),
    )
}

fn time_format_mismatch_fix(data_type: &arrow::datatypes::DataType, format_key: &str) -> String {
    match data_type {
        arrow::datatypes::DataType::Utf8
        | arrow::datatypes::DataType::LargeUtf8
        | arrow::datatypes::DataType::Utf8View => {
            format!(
                "Set `{format_key}` to `iso8601` to parse string timestamps, or change the column to an integer or timestamp type that matches a different `{format_key}`."
            )
        }
        arrow::datatypes::DataType::Int8
        | arrow::datatypes::DataType::Int16
        | arrow::datatypes::DataType::Int32
        | arrow::datatypes::DataType::Int64
        | arrow::datatypes::DataType::UInt8
        | arrow::datatypes::DataType::UInt16
        | arrow::datatypes::DataType::UInt32
        | arrow::datatypes::DataType::UInt64
        | arrow::datatypes::DataType::Float16
        | arrow::datatypes::DataType::Float32
        | arrow::datatypes::DataType::Float64 => {
            format!(
                "Set `{format_key}` to `unix_seconds`, `unix_millis`, or `unix_nanos` to match the integer epoch column."
            )
        }
        arrow::datatypes::DataType::Timestamp(_, None) => {
            format!(
                "Set `{format_key}` to `timestamp`, or remove `{format_key}` if the column is already a timestamp."
            )
        }
        arrow::datatypes::DataType::Timestamp(_, Some(_)) => {
            format!("Set `{format_key}` to `timestamptz`.")
        }
        arrow::datatypes::DataType::Date32 | arrow::datatypes::DataType::Date64 => {
            format!("Set `{format_key}` to `date`.")
        }
        _ => {
            "Use `iso8601` for string columns, `unix_seconds`/`unix_millis`/`unix_nanos` for integer columns, `timestamp`/`timestamptz` for timestamp columns, or `date` for date columns."
                .to_string()
        }
    }
}

/// The format a time column is read with when its Spicepod sets none.
const DEFAULT_TIME_FORMAT: TimeFormat = TimeFormat::Timestamp;

/// The error for a time column whose data type does not match its format: `time_format` is the
/// format the Spicepod sets, or `None` when it sets none and [`DEFAULT_TIME_FORMAT`] applies.
fn time_format_mismatch_message(
    table_name: &str,
    column_name: &str,
    time_format: Option<TimeFormat>,
    data_type: &arrow::datatypes::DataType,
    keys: TimeFormatConfigKeys,
) -> String {
    let format_key = keys.format;
    let configured = match time_format {
        Some(format) => format!(
            "`{format_key}` is configured as '{}'",
            time_format_spicepod_name(format)
        ),
        None => format!(
            "`{format_key}` is not set, so it defaults to '{}'",
            time_format_spicepod_name(DEFAULT_TIME_FORMAT)
        ),
    };
    format!(
        "`{column_key}` '{column_name}' in dataset '{table_name}' has data type '{data_type}', but {configured}. {fix} See: {TIME_FORMAT_DOCS}",
        column_key = keys.column,
        fix = time_format_mismatch_fix(data_type, format_key),
    )
}

fn time_format_matches_data_type(
    data_type: &arrow::datatypes::DataType,
    time_format: TimeFormat,
) -> bool {
    match data_type {
        arrow::datatypes::DataType::Utf8
        | arrow::datatypes::DataType::LargeUtf8
        | arrow::datatypes::DataType::Utf8View => time_format == TimeFormat::ISO8601,
        arrow::datatypes::DataType::Int8
        | arrow::datatypes::DataType::Int16
        | arrow::datatypes::DataType::Int32
        | arrow::datatypes::DataType::Int64
        | arrow::datatypes::DataType::UInt8
        | arrow::datatypes::DataType::UInt16
        | arrow::datatypes::DataType::UInt32
        | arrow::datatypes::DataType::UInt64
        | arrow::datatypes::DataType::Float16
        | arrow::datatypes::DataType::Float32
        | arrow::datatypes::DataType::Float64 => matches!(
            time_format,
            TimeFormat::UnixSeconds | TimeFormat::UnixMillis | TimeFormat::UnixNanos
        ),
        arrow::datatypes::DataType::Timestamp(_, None) => time_format == TimeFormat::Timestamp,
        arrow::datatypes::DataType::Timestamp(_, Some(_)) => time_format == TimeFormat::Timestamptz,
        arrow::datatypes::DataType::Date32 | arrow::datatypes::DataType::Date64 => {
            time_format == TimeFormat::Date
        }
        _ => false,
    }
}

fn validate_time_format_for_column(
    data_type: &arrow::datatypes::DataType,
    dataset_name: &str,
    column_name: &str,
    time_format: Option<TimeFormat>,
    keys: TimeFormatConfigKeys,
    log_ignored: bool,
) -> Result<(), Error> {
    if let Some(time_format) = time_format
        && is_native_temporal_type(data_type)
        && is_string_time_format(time_format)
    {
        if log_ignored {
            tracing::warn!(
                "{}",
                ignored_string_time_format_warning(
                    dataset_name,
                    column_name,
                    time_format,
                    data_type,
                    keys
                )
            );
        }
        return Ok(());
    }

    if time_format_matches_data_type(data_type, time_format.unwrap_or(DEFAULT_TIME_FORMAT)) {
        return Ok(());
    }

    Err(Error::TimeFormatMismatch {
        message: time_format_mismatch_message(
            dataset_name,
            column_name,
            time_format,
            data_type,
            keys,
        ),
    })
}

impl Default for Refresh {
    fn default() -> Self {
        Self {
            time_column: None,
            time_format: None,
            time_partition_column: None,
            time_partition_format: None,
            check_interval: None,
            max_jitter: None,
            sql: None,
            override_sql_raw: None,
            reload: false,
            reload_generation: 0,
            mode: RefreshMode::Full,
            period: None,
            period_keeps_null_time: false,
            append_overlap: None,
            versions_by_time: None,
            retry_enabled: false,
            retry_max_attempts: None,
            caching_ttl: None,
        }
    }
}

pub enum AccelerationRefreshMode {
    Disabled,
    Full(Receiver<Option<RefreshOverrides>>),
    Append(Receiver<Option<RefreshOverrides>>),
    /// A change stream, and for a stream scoped to a cluster executor's
    /// partitions, the requests that reload those partitions.
    Changes(
        ChangesStream,
        Option<Receiver<super::refresh_completion::RefreshRequestId>>,
    ),
    Caching(Receiver<Option<RefreshOverrides>>),
    /// Snapshot mode: refreshes are driven by polling the snapshot store for
    /// snapshots newer than the currently loaded one.
    Snapshot(Receiver<Option<RefreshOverrides>>),
}

pub struct Refresher {
    runtime_status: Arc<status::RuntimeStatus>,
    dataset_name: TableReference,
    metrics: Option<Metrics>,
    federated: Arc<FederatedTable>,
    federated_source: Option<String>,
    refresh: Arc<RwLock<Refresh>>,
    accelerator: Arc<dyn TableProvider>,
    change_sink: Option<runtime_acceleration::change_sink::ChangeSink>,
    cache_write_sender: Option<super::caching::CacheWriteSender>,
    // `Weak` reference to `Caching` is used to prevent blocking cache cleanup during runtime termination.
    caching: Option<Weak<Caching>>,
    /// The caching accelerator's claim set, forwarded to the refresh task so
    /// its periodic stale-row refresh claims the keys it replaces.
    in_flight_revalidations: Option<crate::accelerated::caching::InFlightRevalidations>,
    refresh_task_runner: Option<RefreshTaskRunner>,
    checkpointer: Option<Arc<dyn DatasetCheckpointer>>,
    refresh_on_startup: RefreshOnStartup,
    synchronize_with: Option<SynchronizedTable>,
    snapshot_config: Option<SnapshotCreationConfig>,
    snapshot_refresh_state: Option<crate::accelerated::snapshots::SnapshotRefreshState>,
    snapshot_task: Option<tokio::task::JoinHandle<()>>,
    initial_snapshot: Option<InitialSnapshot>,

    initial_load_completed: Arc<watch::Sender<bool>>,
    /// A client's write to the source and the acceleration has committed, so queries
    /// are answered from it whether or not the initial load has completed.
    written_directly: AtomicBool,
    disable_federation: bool,
    semaphore: Option<Arc<Semaphore>>,
    /// Records each completed refresh so callers can wait for one. `None` when
    /// no refresh runs for this table in this process.
    refresh_completion: Option<RefreshCompletion>,
    cpu_runtime: Option<Handle>,
    /// Dedicated nice-0 runtime for the CDC changes-apply loop; falls back to
    /// `cpu_runtime` when unset.
    cdc_apply_runtime: Option<Handle>,
    io_runtime: Handle,
    resource_monitor: Option<runtime_resources::ResourceMonitor>,
    /// The runtime's query `RuntimeEnv`: its memory pool bounds what a refresh holds in
    /// memory, and its disk manager is where the refresh spills. `None` uses an unbounded
    /// default.
    query_runtime_env: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
    /// Mutex to protect concurrent access to the accelerator during insert/update/delete/cache/snapshot operations
    /// Shared with `DataConnector` and `CachingAccelerationScanExec`.
    accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    /// Saves and the drain are exclusive. Sibling copies can take their
    /// initial snapshots concurrently, ordered against this generation's saves.
    pub(super) refresh_write: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    /// Whether this instance has yet to replay the rows another instance committed
    /// into its search indexes.
    awaits_index_replay: AtomicBool,
    /// The bootstrap status from dataset initialization.
    bootstrap_status: BootstrapStatus,
    /// Timestamp (milliseconds since epoch) of the last `insert_into` operation.
    /// Shared with `AcceleratedTable`.
    last_updated_at: Arc<AtomicI64>,
    /// Whether the acceleration uses S3 Express One Zone storage.
    is_s3_express_acceleration: bool,
    /// The acceleration engine's own type rewrites, forwarded to the refresh sink.
    engine_type_rewrites: arrow_tools::type_rewrite::TypeRewriteRules,
    /// Per-dataset `cdc_*` parameter overrides drawn from `dataset.acceleration.params`.
    cdc_param_overrides: Option<Arc<HashMap<String, String>>>,
    /// The status an existing acceleration starts with, applied by [`Self::start`] once the
    /// dataset's indexes have been rebuilt from it, and before any refresh can report its own.
    initial_status: Option<status::ComponentStatus>,
    /// Where an append refresh keeps the source snapshot it last loaded.
    append_cursor_store: Option<AppendCursorStore>,
    /// Forwards committed append refreshes to the dataset's `DoExchange`
    /// subscribers.
    data_update_publisher: Option<runtime_acceleration::dataupdate::DataUpdatePublisher>,
    /// Lets a full refresh take a source schema change the dataset's
    /// `on_schema_change` policy evolves; the checkpoint after it records the source
    /// schema it read.
    source_schema_evolution: Option<super::refresh_task::SourceSchemaEvolution>,
}

impl std::fmt::Debug for Refresher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Refresher")
            .field("dataset_name", &self.dataset_name)
            .field("federated", &self.federated)
            .field("federated_source", &self.federated_source)
            .field("refresh", &self.refresh)
            .field("accelerator", &self.accelerator)
            .finish_non_exhaustive()
    }
}

impl Refresher {
    /// The runtime's status, which tells whether it is shutting down.
    pub(crate) fn runtime_status(&self) -> &Arc<status::RuntimeStatus> {
        &self.runtime_status
    }

    #[expect(clippy::too_many_arguments)]
    pub fn new(
        runtime_status: Arc<status::RuntimeStatus>,
        dataset_name: TableReference,
        federated: Arc<FederatedTable>,
        federated_source: Option<String>,
        refresh: Arc<RwLock<Refresh>>,
        accelerator: Arc<dyn TableProvider>,
        cpu_runtime: Option<Handle>,
        cdc_apply_runtime: Option<Handle>,
        io_runtime: Handle,
        accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    ) -> Self {
        Self {
            runtime_status,
            dataset_name,
            federated,
            federated_source,
            refresh,
            accelerator,
            change_sink: None,
            cache_write_sender: None,
            caching: None,
            in_flight_revalidations: None,
            refresh_task_runner: None,
            checkpointer: None,
            refresh_on_startup: RefreshOnStartup::default(),
            synchronize_with: None,
            initial_load_completed: Arc::new(watch::Sender::new(false)),
            written_directly: AtomicBool::new(false),
            disable_federation: false,
            semaphore: None,
            refresh_completion: None,
            snapshot_config: None,
            snapshot_refresh_state: None,
            snapshot_task: None,
            initial_snapshot: None,
            metrics: None,
            cpu_runtime,
            cdc_apply_runtime,
            io_runtime,
            resource_monitor: None,
            query_runtime_env: None,
            accelerator_write_mutex,
            refresh_write: Arc::default(),
            awaits_index_replay: AtomicBool::new(false),
            bootstrap_status: BootstrapStatus::none(),
            last_updated_at: Arc::new(AtomicI64::from(0)),
            is_s3_express_acceleration: false,
            engine_type_rewrites: &[],
            cdc_param_overrides: None,
            data_update_publisher: None,
            initial_status: None,
            append_cursor_store: None,
            source_schema_evolution: None,
        }
    }

    /// Where an append refresh keeps the source snapshot it last loaded.
    pub fn with_append_cursor_store(&mut self, store: Option<AppendCursorStore>) -> &mut Self {
        self.append_cursor_store = store;
        self
    }

    pub fn in_flight_revalidations(
        &mut self,
        in_flight_revalidations: crate::accelerated::caching::InFlightRevalidations,
    ) -> &mut Self {
        self.in_flight_revalidations = Some(in_flight_revalidations);
        self
    }

    pub fn with_change_sink(
        &mut self,
        sink: Option<runtime_acceleration::change_sink::ChangeSink>,
    ) -> &mut Self {
        self.change_sink = sink;
        self
    }

    pub fn with_cache_write_sender(
        &mut self,
        sender: Option<super::caching::CacheWriteSender>,
    ) -> &mut Self {
        self.cache_write_sender = sender;
        self
    }

    pub fn caching(&mut self, caching: &Option<Arc<Caching>>) -> &mut Self {
        self.caching = caching.as_ref().map(Arc::downgrade);
        // The engine may answer a query from the table as it was up to a lag before
        // (a view it reuses across writes). The caches ask the table for that lag
        // each time they record a change of it, whichever write made the change,
        // for as long as this table lives: a table built to replace it answers
        // beside it, not in its place.
        if let Some(caching) = caching {
            caching.add_table_read_lag(
                &self.dataset_name,
                cache::ReadLag::of(&self.accelerator, |table| {
                    data_accelerator_api::read_lag(table, spice_table::LayerWalk::Write)
                }),
            );
        }
        // On an instance that follows this dataset instead of writing it, the engine
        // table switches to each committed version on its own. The caches hear of
        // each switch through the table.
        if let (Some(caching), Some(store)) = (
            &self.caching,
            data_accelerator_api::find_engine_store(
                self.accelerator.as_ref(),
                spice_table::LayerWalk::Write,
            ),
        ) {
            store.publication_slot().follow(
                "caches",
                Arc::new(super::refresh_task::FollowedVersions::new(
                    Weak::clone(caching),
                    self.dataset_name.clone(),
                )),
            );
        }
        self
    }

    pub fn checkpointer(
        &mut self,
        checkpointer: Option<Arc<dyn DatasetCheckpointer>>,
    ) -> &mut Self {
        self.checkpointer = checkpointer;
        self
    }

    pub fn refresh_on_startup(&mut self, refresh_on_startup: RefreshOnStartup) -> &mut Self {
        self.refresh_on_startup = refresh_on_startup;
        self
    }

    /// Synchronize further refreshes with an existing accelerated table after the initial load completes
    pub fn synchronize_with(&mut self, synchronized_table: SynchronizedTable) -> &mut Self {
        self.synchronize_with = Some(synchronized_table);
        self
    }

    /// Disable refresh queries federation for this refresher
    pub fn disable_federation(&mut self, disable: bool) -> &mut Self {
        self.disable_federation = disable;
        self
    }

    pub fn semaphore(&mut self, semaphore: Arc<Semaphore>) -> &mut Self {
        self.semaphore = Some(semaphore);
        self
    }

    /// Mark the accelerated table as changed now.
    ///
    /// For a write path that only learns whether its write is allowed once it
    /// executes: it stamps the table itself when the write lands, so a refused one
    /// leaves the freshness timestamp alone.
    pub fn mark_updated_now(&self) {
        crate::accelerated::AcceleratedTable::set_timestamp_to_now(&self.last_updated_at);
    }

    pub fn with_last_updated_at(&mut self, last_updated_at: Arc<AtomicI64>) -> &mut Self {
        self.last_updated_at = last_updated_at;
        self
    }

    pub fn with_refresh_completion(&mut self, refresh_completion: RefreshCompletion) -> &mut Self {
        self.refresh_completion = Some(refresh_completion);
        self
    }

    pub fn with_metrics(&mut self, metrics: Option<Metrics>) -> &mut Self {
        self.metrics = metrics;
        self
    }

    pub fn with_snapshot_creation_config(
        &mut self,
        snapshot_config: Option<SnapshotCreationConfig>,
    ) -> &mut Self {
        self.snapshot_config = snapshot_config;
        self
    }

    /// Configure per-dataset state for `RefreshMode::Snapshot`. Required when
    /// the refresh mode is Snapshot.
    pub fn with_snapshot_refresh_state(
        &mut self,
        state: Option<crate::accelerated::snapshots::SnapshotRefreshState>,
    ) -> &mut Self {
        self.snapshot_refresh_state = state;
        self
    }

    /// Set the bootstrap status from dataset initialization.
    pub fn set_bootstrap_status(&mut self, bootstrap_status: BootstrapStatus) -> &mut Self {
        self.bootstrap_status = bootstrap_status;
        self
    }

    /// Sets the status [`Self::start`] reports for the dataset once its indexes are rebuilt.
    pub fn set_initial_status(
        &mut self,
        initial_status: Option<status::ComponentStatus>,
    ) -> &mut Self {
        self.initial_status = initial_status;
        self
    }

    /// The refresh-completion signal for this table, or `None` when no refresh
    /// runs here. Callers pick the question they are asking:
    /// [`RefreshCompletion::any`] for the initial load, or
    /// [`RefreshCompletion::next`] for a refresh they are about to trigger.
    #[must_use]
    pub fn refresh_completion(&self) -> Option<RefreshCompletion> {
        self.refresh_completion.clone()
    }

    pub fn set_initial_load_completed(&self, initial_load_completed: bool) {
        self.initial_load_completed
            .send_replace(initial_load_completed);
    }

    /// Whether queries are answered from the acceleration: its initial load has
    /// completed, or a client has written to it.
    #[must_use]
    pub fn initial_load_completed(&self) -> bool {
        self.loaded() || self.written_directly.load(Ordering::Acquire)
    }

    /// Whether the initial load itself has completed. Only this may be recorded for
    /// other instances: a direct write says nothing of the source's rows.
    pub(super) fn loaded(&self) -> bool {
        *self.initial_load_completed.borrow()
    }

    pub(super) fn set_written_directly(&self) {
        self.written_directly.store(true, Ordering::Release);
    }

    /// Answers queries as `previous` does, for a table that takes over its rows.
    /// Returns whether it answers them.
    pub fn continue_from(&self, previous: &Self) -> bool {
        if previous.written_directly.load(Ordering::Acquire) {
            self.set_written_directly();
        }
        if previous.loaded() {
            self.set_initial_load_completed(true);
        }
        self.initial_load_completed()
    }

    /// Returns once the initial load itself has completed.
    pub(super) async fn wait_for_initial_load(&self) {
        // The sender lives as long as `self`, so the wait cannot fail.
        let _ = self
            .initial_load_completed
            .subscribe()
            .wait_for(|completed| *completed)
            .await;
    }

    #[must_use]
    pub async fn refresh_mode(&self) -> RefreshMode {
        self.refresh.read().await.mode
    }

    pub fn with_resource_monitor(
        &mut self,
        monitor: runtime_resources::ResourceMonitor,
    ) -> &mut Self {
        self.resource_monitor = Some(monitor);
        self
    }

    pub fn with_query_runtime_env(
        &mut self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) -> &mut Self {
        self.query_runtime_env = Some(runtime_env);
        self
    }

    /// Set whether the acceleration uses S3 Express One Zone storage.
    pub fn with_s3_express_acceleration(&mut self, is_s3_express: bool) -> &mut Self {
        self.is_s3_express_acceleration = is_s3_express;
        self
    }

    /// Lets each full refresh read the source's schema again and take a change the
    /// dataset's `on_schema_change` policy evolves.
    pub fn with_source_schema_evolution(
        &mut self,
        evolution: Option<super::refresh_task::SourceSchemaEvolution>,
    ) -> &mut Self {
        self.source_schema_evolution = evolution;
        self
    }

    /// Declare the acceleration engine's own type rewrites.
    pub fn with_engine_type_rewrites(
        &mut self,
        rules: arrow_tools::type_rewrite::TypeRewriteRules,
    ) -> &mut Self {
        self.engine_type_rewrites = rules;
        self
    }

    /// Forward each committed append refresh to the dataset's `DoExchange`
    /// subscribers.
    pub fn with_data_update_publisher(
        &mut self,
        publisher: Option<runtime_acceleration::dataupdate::DataUpdatePublisher>,
    ) -> &mut Self {
        self.data_update_publisher = publisher;
        self
    }

    /// Provide per-dataset `cdc_*` parameter overrides drawn from
    /// `dataset.acceleration.params`.
    pub fn with_cdc_param_overrides(
        &mut self,
        overrides: Option<Arc<HashMap<String, String>>>,
    ) -> &mut Self {
        self.cdc_param_overrides = overrides;
        self
    }

    /// Compute a specific delay based on `period +- rand(0, max_jitter)`.
    fn compute_delay(period: Duration, max_jitter: Option<Duration>) -> Duration {
        match max_jitter {
            Some(max_jitter) if !max_jitter.is_zero() => {
                let jitter = rand::rng().random_range(Duration::from_secs(0)..max_jitter);
                if rand::rng().random_bool(0.5) {
                    period + jitter
                } else {
                    period.saturating_sub(jitter)
                }
            }
            Some(_) | None => period,
        }
    }

    /// Replays the rows the accelerator holds through every index of this dataset that
    /// reports [`spice_table::Index::requires_rebuild`].
    ///
    /// Holds the accelerator write lock, so no write lands in the accelerator between the
    /// scan and the indexes it feeds.
    ///
    /// A caching-mode dataset is left alone: its accelerator holds every principal's cached
    /// rows in one table, scoped only by the hidden `__spice_cache_namespace` column, and no
    /// index carries that scope, so a replay would let a search answer one principal with the
    /// row ids and match counts of rows another principal cached. Cached rows never reach these
    /// indexes through the caching write path either.
    async fn rebuild_indexes_from_accelerator(&self) -> super::Result<()> {
        if self.refresh_mode().await == RefreshMode::Caching {
            return Ok(());
        }

        let indexes = crate::accelerated::refresh_task::collect_all_indexes(
            &self.accelerator,
            &self.federated,
        );
        if !indexes.iter().any(|index| index.requires_rebuild()) {
            return Ok(());
        }

        let _write_guard = self.accelerator_write_mutex.lock().await;
        let start = std::time::Instant::now();
        let dataset_name = self.dataset_name.clone();
        let accelerator = Arc::clone(&self.accelerator);
        // The runtime's query environment carries the object-store registrations an
        // object-store-backed acceleration is read through, and the memory pool that bounds it.
        let runtime_env = self.query_runtime_env.clone().unwrap_or_else(|| {
            runtime_object_store::registry::default_runtime_env(self.io_runtime.clone())
        });
        let rebuild = async move {
            super::index_rebuild::rebuild_indexes_from_accelerator(
                &dataset_name,
                &accelerator,
                &indexes,
                runtime_env,
            )
            .await
        };
        let result = match &self.cpu_runtime {
            Some(cpu_runtime) => cpu_runtime
                .spawn(tracing::Instrument::instrument(
                    rebuild,
                    tracing::Span::current(),
                ))
                .await
                .unwrap_or_else(|e| Err(datafusion::error::DataFusionError::External(Box::new(e)))),
            None => rebuild.await,
        };

        match result {
            Ok(Some(rows)) => {
                tracing::debug!(
                    "Rebuilt the search index of dataset '{}' from {rows} accelerated row(s) in {}ms.",
                    self.dataset_name,
                    start.elapsed().as_millis()
                );
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(source) => Err(super::Error::FailedToRebuildIndex {
                dataset_name: self.dataset_name.to_string(),
                source,
            }),
        }
    }

    /// A replica never starts this dataset's change stream. Indexes that skip a
    /// replacing window while a stream is attached must clear that attachment
    /// before the replica replays the committed acceleration.
    pub(crate) fn prepare_replica_indexes(&self) {
        for index in crate::accelerated::refresh_task::collect_all_indexes(
            &self.accelerator,
            &self.federated,
        ) {
            index.replica_has_no_stream();
        }
    }

    /// The indexes of this dataset a replica keeps in step with the committed
    /// acceleration ([`spice_table::Index::follows_committed_accelerator`]).
    fn replica_following_indexes(&self) -> Vec<Arc<dyn spice_table::Index + Send + Sync>> {
        crate::accelerated::refresh_task::collect_all_indexes(&self.accelerator, &self.federated)
            .into_iter()
            .filter(|index| index.follows_committed_accelerator())
            .collect()
    }

    pub(crate) fn await_index_replay(&self, awaits: bool) {
        self.awaits_index_replay.store(awaits, Ordering::Release);
    }

    /// Whether a search index lacks rows a scan returns. Looks at the indexes each
    /// time, since those of a deferred source attach once it resolves.
    pub(crate) fn search_indexes_behind(&self) -> bool {
        self.awaits_index_replay.load(Ordering::Acquire) && self.has_replica_following_indexes()
    }

    /// Whether the source provider is still deferred, so indexes layered over it
    /// have not attached yet.
    pub(crate) fn source_pending(&self) -> bool {
        self.federated.try_table_provider_sync().is_none()
    }

    /// Waits for a source provider that was deferred at the replica's first look
    /// to resolve. Returns `true` when it resolved to a real provider, whether
    /// this call waited for it or another task resolved it first, so the caller
    /// looks again for indexes layered over the source. `false` when it fell back
    /// (cancelled during shutdown, or the task panicked).
    pub(crate) async fn resolve_deferred_source(&self) -> bool {
        self.federated.try_wait_table_provider().await.is_ok()
    }

    /// Whether any index of this dataset needs a replica to replay the
    /// committed acceleration into it. When none does, the replica has nothing
    /// to follow beyond what Cayenne's own view refresh already does.
    pub(crate) fn has_replica_following_indexes(&self) -> bool {
        !self.replica_following_indexes().is_empty()
    }

    /// Confirm the object-native dataset head and return the catalog revision
    /// this acceleration now holds. `Ok(None)` when the accelerator has no
    /// engine store (it is not Cayenne).
    pub(crate) async fn follow_committed_revision(
        &self,
    ) -> std::result::Result<Option<u64>, data_accelerator_api::store::BoxError> {
        let Some(store) = data_accelerator_api::find_engine_store(
            self.accelerator.as_ref(),
            spice_table::LayerWalk::Write,
        ) else {
            return Ok(None);
        };
        store.follow_committed_revision().await.map(Some)
    }

    /// Replays the rows the accelerator holds through every index of this dataset
    /// that reports [`spice_table::Index::follows_committed_accelerator`], in a
    /// replacing window so a later writer refresh is not merged into a stale
    /// replica index.
    pub(crate) async fn replace_sidecar_indexes_from_accelerator(&self) -> super::Result<()> {
        if self.refresh_mode().await == RefreshMode::Caching {
            return Ok(());
        }

        let indexes = self.replica_following_indexes();
        if indexes.is_empty() {
            return Ok(());
        }
        // Until this replay ends the index answers from before the version the
        // table already shows, so a result read through it must not be kept as one
        // read after that version. Dropped, and the change recorded, however the
        // replay ends.
        let _replayed = self
            .caching
            .as_ref()
            .and_then(Weak::upgrade)
            .map(|caching| caching.begin_refresh_publication(vec![self.dataset_name.clone()]));
        // Only replicas replay here. An index that attached since the last look
        // (over a source that resolved late) is put in replica mode before its
        // first window, so it never reaches a shared tier or re-embeds.
        for index in &indexes {
            index.replica_has_no_stream();
        }

        let _write_guard = self.accelerator_write_mutex.lock().await;
        let start = std::time::Instant::now();
        let dataset_name = self.dataset_name.clone();
        let accelerator = Arc::clone(&self.accelerator);
        let runtime_env = self.query_runtime_env.clone().unwrap_or_else(|| {
            runtime_object_store::registry::default_runtime_env(self.io_runtime.clone())
        });
        let replace = async move {
            super::index_rebuild::replace_indexes_from_accelerator(
                &dataset_name,
                &accelerator,
                &indexes,
                runtime_env,
            )
            .await
        };
        let result = match &self.cpu_runtime {
            // Owned so that aborting the follower (table shutdown) aborts the replay
            // too, rather than detaching it past the write guard it runs under.
            Some(cpu_runtime) => tokio_util::task::AbortOnDropHandle::new(cpu_runtime.spawn(
                tracing::Instrument::instrument(replace, tracing::Span::current()),
            ))
            .await
            .unwrap_or_else(|e| Err(datafusion::error::DataFusionError::External(Box::new(e)))),
            None => replace.await,
        };

        match result {
            Ok(Some(rows)) => {
                tracing::debug!(
                    "Rebuilt the search index of dataset '{}' from {rows} committed row(s) in {}ms.",
                    self.dataset_name,
                    start.elapsed().as_millis()
                );
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(source) => Err(super::Error::FailedToFollowReplicaIndex {
                dataset_name: self.dataset_name.to_string(),
                source,
            }),
        }
    }

    /// Starts the refresh loop for `acceleration_refresh_mode`, returning the
    /// spawned task handle when the mode runs one.
    ///
    /// # Errors
    ///
    /// Returns an error if the refresh task cannot be started — the refresh SQL
    /// does not plan against the dataset's schema, or the changes stream the mode
    /// requires is unavailable.
    pub async fn start(
        &mut self,
        acceleration_refresh_mode: AccelerationRefreshMode,
    ) -> super::Result<Option<tokio::task::JoinHandle<()>>> {
        let dataset_name = self.dataset_name.clone();

        // Before any refresh or change stream writes to it, give every index that holds none
        // of the accelerator's rows the ones it already has. The refresh that follows a
        // restart loads only what the accelerator is missing, or nothing at all, so an index
        // that starts empty would otherwise never catch up (#14618).
        self.rebuild_indexes_from_accelerator().await?;

        // An existing acceleration is servable from here on, but not before: reporting it ready
        // earlier would let `/v1/ready` answer while the dataset is still unregistered and its
        // rebuild still running. Reported before the refresh starts, so a refresh that runs
        // reports `Refreshing` over it rather than being overwritten by it.
        if let Some(initial_status) = self.initial_status.take() {
            self.runtime_status
                .update_dataset(&self.dataset_name, initial_status);
        }

        let time_column = self.refresh.read().await.time_column.clone();
        let initial_refresh_delay = {
            let refresh = self.refresh.read().await;

            // If the table already has an existing acceleration and the refresh options wouldn't start a new refresh,
            // we can exit early.
            match refresh
                .startup_next_refresh(self.refresh_on_startup, self.checkpointer.clone())
                .await
            {
                NextRefresh::Disabled => {
                    tracing::debug!(
                        "Skipped refresh for {}: existing acceleration is available",
                        self.dataset_name
                    );
                    // No scheduled refresh this process. Answer the initial-load
                    // question so callers (results-cache warmup) do not wait for
                    // a completion that will never be recorded. Do not close():
                    // a later manual trigger still has to answer its own `next`
                    // waiter.
                    if let Some(completion) = &self.refresh_completion {
                        completion.record_untriggered();
                    }
                    None
                }
                NextRefresh::WaitFor(duration) => {
                    if !duration.is_zero() {
                        tracing::info!(
                            "{dataset_name}: Waiting {}s until next refresh",
                            duration.as_secs()
                        );
                    }
                    Some(duration)
                }
            }
        };

        // The acceleration's last refresh, as its checkpoint records it, is reported
        // from startup rather than only after the first refresh in this process. Only
        // a refresh writes the checkpoint of a dataset that neither creates snapshots
        // (whose interval checkpoints without refreshing) nor was restored from one
        // (whose checkpoint is the snapshot's); for those, the last refresh is
        // reported once one completes.
        // A schema recorded for an acceleration no refresh loads carries no refresh time,
        // so it reports none.
        if self.snapshot_config.is_none()
            && !self.bootstrap_status.is_bootstrapped()
            && let Some(checkpointer) = &self.checkpointer
            && let Ok(Some(last_refresh)) = checkpointer.last_checkpoint_time().await
        {
            self.runtime_status
                .record_dataset_last_refresh(&dataset_name, last_refresh);
            record_last_refresh_metric(&dataset_name, &self.refresh, last_refresh).await;
        }

        let (snapshot_manager, snapshot_trigger) = match self.snapshot_config.as_ref() {
            Some(SnapshotCreationConfig {
                manager,
                create_trigger,
            }) => (Some(Arc::clone(manager)), Some(create_trigger)),
            None => (None, None),
        };

        let checkpointer = self.checkpointer.clone();
        // Checkpoints (and snapshot metadata) persist the canonical registration
        // schema — accelerator field order minus the hidden cache-namespace storage
        // column — not the source-order federated schema, so that evolved column
        // order is durable across restarts (engines can only append columns).
        // Captured once for the start-time checkpoint schema AND threaded into the
        // snapshot tasks so they can re-derive the canonical schema from the LIVE
        // accelerator at each checkpoint (live schema evolution under CDC).
        // The checkpoint also records the primary key the acceleration was built
        // with, so a registration without the source can rebuild it (see
        // `checkpoint_primary_key`).
        let federated_schema = super::checkpoint_primary_key::with_acceleration_primary_key(
            self.federated.schema(),
            &self.accelerator,
        );
        let checkpoint_schema =
            canonical_checkpoint_schema(&self.accelerator.schema(), &federated_schema);

        let full_refresh = matches!(acceleration_refresh_mode, AccelerationRefreshMode::Full(_));
        let mut on_start_refresh_external = match (acceleration_refresh_mode, time_column) {
            (AccelerationRefreshMode::Disabled, _) => {
                // No refresh will checkpoint this acceleration, so its schema is recorded
                // here: a start finds it and serves the stored rows (a `sink` registers
                // from it) instead of waiting for the next write.
                if let Some(checkpointer) = &checkpointer
                    && !self.bootstrap_status.is_bootstrapped()
                    && let Err(error) = checkpointer.record_schema(&checkpoint_schema).await
                {
                    tracing::warn!(
                        "{}",
                        unrecorded_schema_warning(&dataset_name, &error.to_string())
                    );
                }
                return Ok(None);
            }
            (
                AccelerationRefreshMode::Append(receiver)
                | AccelerationRefreshMode::Full(receiver)
                | AccelerationRefreshMode::Caching(receiver)
                | AccelerationRefreshMode::Snapshot(receiver),
                _,
            ) => receiver,
            (AccelerationRefreshMode::Changes(stream, reload_requests), _) => {
                let (snapshot_task, on_batch_process_callback) = match snapshot_trigger {
                    None | Some(SnapshotCreateTrigger::RefreshComplete) => (None, None),
                    Some(SnapshotCreateTrigger::Interval(duration)) => (
                        spawn_snapshot_interval_task(
                            Some(*duration),
                            checkpointer.clone(),
                            snapshot_manager.clone(),
                            Arc::clone(&self.accelerator_write_mutex),
                            dataset_name.clone(),
                            Arc::clone(&checkpoint_schema),
                            Arc::clone(&federated_schema),
                            Arc::clone(&self.runtime_status),
                            self.bootstrap_status.clone(),
                            Arc::clone(&self.last_updated_at),
                            Some(Arc::clone(&self.accelerator)),
                            Arc::clone(&self.refresh),
                        ),
                        None,
                    ),
                    Some(SnapshotCreateTrigger::Batches(batches)) => {
                        create_periodic_snapshot_callback(
                            *batches,
                            checkpointer.clone(),
                            snapshot_manager,
                            Arc::clone(&self.accelerator_write_mutex),
                            &self.dataset_name,
                            Arc::clone(&checkpoint_schema),
                            Arc::clone(&federated_schema),
                            Arc::clone(&self.runtime_status),
                            self.bootstrap_status.clone(),
                            Arc::clone(&self.last_updated_at),
                            Some(Arc::clone(&self.accelerator)),
                            Arc::clone(&self.refresh),
                        )
                        .unzip()
                    }
                };
                self.snapshot_task = snapshot_task;

                return Ok(Some(self.start_changes_stream(
                    stream,
                    on_batch_process_callback,
                    reload_requests,
                )));
            }
        };

        let mut refresh_task_runner = RefreshTaskRunner::builder(
            Arc::clone(&self.runtime_status),
            self.dataset_name.clone(),
            Arc::clone(&self.federated),
            self.federated_source.clone(),
            Arc::clone(&self.refresh),
            Arc::clone(&self.accelerator),
            self.io_runtime.clone(),
            Arc::clone(&self.accelerator_write_mutex),
        )
        .with_disable_federation(self.disable_federation)
        .with_last_updated_at(Arc::clone(&self.last_updated_at));

        if let Some(semaphore) = &self.semaphore {
            refresh_task_runner = refresh_task_runner.with_semaphore(Arc::clone(semaphore));
        }

        refresh_task_runner = refresh_task_runner
            .with_metrics(self.metrics.clone())
            .with_change_sink(self.change_sink.clone())
            .with_cache_write_sender(self.cache_write_sender.clone());

        refresh_task_runner = refresh_task_runner
            .with_cpu_runtime(self.cpu_runtime.clone())
            .with_data_update_publisher(self.data_update_publisher.clone())
            .with_caching(self.caching.clone());

        if let Some(ref resource_monitor) = self.resource_monitor {
            refresh_task_runner =
                refresh_task_runner.with_resource_monitor(resource_monitor.clone());
        }

        if let Some(ref runtime_env) = self.query_runtime_env {
            refresh_task_runner =
                refresh_task_runner.with_query_runtime_env(Arc::clone(runtime_env));
        }

        refresh_task_runner =
            refresh_task_runner.with_s3_express_acceleration(self.is_s3_express_acceleration);

        refresh_task_runner =
            refresh_task_runner.with_engine_type_rewrites(self.engine_type_rewrites);

        refresh_task_runner =
            refresh_task_runner.with_source_schema_evolution(self.source_schema_evolution.clone());

        refresh_task_runner =
            refresh_task_runner.with_snapshot_refresh_state(self.snapshot_refresh_state.clone());

        refresh_task_runner =
            refresh_task_runner.with_append_cursor_store(self.append_cursor_store.clone());

        refresh_task_runner = refresh_task_runner
            .with_initial_load_completed(Arc::clone(&self.initial_load_completed));

        if let Some(in_flight_revalidations) = &self.in_flight_revalidations {
            refresh_task_runner = refresh_task_runner
                .with_in_flight_revalidations(Arc::clone(in_flight_revalidations));
        }

        // The completion loop owns the handoff. Cancelling the loop must
        // release the parent even if the child provider is still referenced.
        let initial_copy = self
            .synchronize_with
            .as_ref()
            .filter(|_| full_refresh)
            .map(|copy| {
                Arc::new(super::refresh_task::InitialCopy::new(
                    &copy.refresher().refresh_write,
                ))
            });
        let mut refresh_task_runner = refresh_task_runner.build_with_refresh_write(
            Arc::clone(&self.refresh_write),
            initial_copy.as_ref().map(Arc::downgrade),
        );

        let (start_refresh, mut on_refresh_complete) = refresh_task_runner.start()?;
        // Handle for the refresh-completion handler below: cache invalidation
        // must cover the live set of dataset names (self + synchronized
        // children), which grows as children finish their initial loads.
        let refresh_task = Arc::clone(refresh_task_runner.refresh_task());
        self.refresh_task_runner = Some(refresh_task_runner);

        let refresh_completion = self.refresh_completion.clone();
        let refresh = Arc::clone(&self.refresh);

        let caching = self.caching.clone();
        let refresh_check_interval = self.refresh.read().await.check_interval;
        let max_jitter = self.refresh.read().await.max_jitter;
        let snapshot_mutex = Arc::clone(&self.accelerator_write_mutex);

        let initial_load_completed = Arc::clone(&self.initial_load_completed);
        let last_updated_at = Arc::clone(&self.last_updated_at);
        let accelerator = Arc::clone(&self.accelerator);
        let source_schema_evolution = self.source_schema_evolution.clone();

        let synchronize_with = self.synchronize_with.clone();

        let (snapshot_task, create_checkpoint_snapshot_after_refresh) = match snapshot_trigger {
            // This will only create checkpoint - default behavior when snapshots are not configured
            #[expect(clippy::match_same_arms)]
            None => (None, true),
            Some(SnapshotCreateTrigger::Batches(_)) => (None, false),
            Some(SnapshotCreateTrigger::RefreshComplete) => (None, true),
            Some(SnapshotCreateTrigger::Interval(duration)) => (
                spawn_snapshot_interval_task(
                    Some(*duration),
                    checkpointer.clone(),
                    snapshot_manager.clone(),
                    Arc::clone(&self.accelerator_write_mutex),
                    dataset_name.clone(),
                    Arc::clone(&checkpoint_schema),
                    Arc::clone(&federated_schema),
                    Arc::clone(&self.runtime_status),
                    self.bootstrap_status.clone(),
                    Arc::clone(&self.last_updated_at),
                    Some(Arc::clone(&self.accelerator)),
                    Arc::clone(&self.refresh),
                ),
                false,
            ),
        };
        self.snapshot_task = snapshot_task;

        // Gates when checkpoint counting/creation can start after runtime is ready.
        // Set to true immediately when snapshots are not configured, or after the initial
        // snapshot task completes (regardless of success) when snapshots are configured.
        let checkpoint_counting_enabled = Arc::new(AtomicBool::new(snapshot_manager.is_none()));
        let bootstrap_status = self.bootstrap_status.clone();

        if create_checkpoint_snapshot_after_refresh && snapshot_manager.is_some() {
            tracing::info!(
                "Snapshots for dataset {dataset_name} will be created after every refresh"
            );

            // Spawn a task to create initial snapshot once runtime is ready
            if let Some(checkpointer) = checkpointer.clone() {
                let checkpoint_counting_enabled_clone = Arc::clone(&checkpoint_counting_enabled);
                let runtime_status_clone = Arc::clone(&self.runtime_status);
                let snapshot_manager_clone = snapshot_manager.clone();
                let checkpoint_schema_clone = Arc::clone(&checkpoint_schema);
                let accelerator_write_mutex_clone = Arc::clone(&self.accelerator_write_mutex);
                let dataset_name_clone = dataset_name.clone();
                let last_updated_at_clone = Arc::clone(&self.last_updated_at);
                let accelerator_clone = Arc::clone(&self.accelerator);
                let refresh_clone = Arc::clone(&self.refresh);
                let not_started = CancellationToken::new();
                let start_gate = not_started.clone();

                let task = tokio::spawn(async move {
                    // A shutdown or drain before readiness means the initial
                    // load never completed — checkpointing a partial
                    // accelerator would publish it as a complete snapshot.
                    let outcome = select! {
                        biased;
                        outcome = runtime_status_clone.wait_for_ready() => outcome,
                        () = start_gate.cancelled() => return,
                    };
                    if outcome == runtime_status::WaitOutcome::ShuttingDown {
                        return;
                    }
                    if !bootstrap_status.is_bootstrapped() {
                        let refresh_sql = refresh_clone
                            .read()
                            .await
                            .sql
                            .as_ref()
                            .map(RefreshSQL::to_sql);
                        create_checkpoint_and_snapshot(
                            &checkpointer,
                            snapshot_manager_clone.as_ref(),
                            &checkpoint_schema_clone,
                            &accelerator_write_mutex_clone,
                            &dataset_name_clone,
                            &last_updated_at_clone,
                            ForceCreate(true),
                            Some(&accelerator_clone),
                            // Non-changes path: no live evolution, so the
                            // start-time checkpoint schema is current.
                            None,
                            refresh_sql.as_deref(),
                        )
                        .await;
                    }
                    checkpoint_counting_enabled_clone.store(true, Ordering::Release);
                    tracing::debug!(
                        "Refresh-based snapshot creation for {dataset_name_clone} starting after runtime ready"
                    );
                });
                self.initial_snapshot = Some(InitialSnapshot {
                    task: Some(task),
                    not_started,
                });
            }
        }

        // Spawns a tasks that both periodically refreshes the dataset, and upon request, will manually refresh the dataset.
        // The `select!` block waits on
        //   1. The manual refresh [`Receiver`] channel `on_start_refresh_external`
        //   2. The sleep [`future`] `scheduled_refresh_future`
        //   3. A manual refresh's jitter wait, `delayed_trigger_due`
        //   4. Refresh completions, `on_refresh_complete`.
        //
        // Doing it in this way stops
        //   1. Periodic and manual refreshes happening at the same time
        //   2. The periodic refresh happening less than `refresh_check_interval` after a manual
        //        refresh (the sleep future is reset when a manual refresh completes).
        let refresh_status = Arc::clone(&self.runtime_status);
        // Schedules the next periodic refresh after `delay` plus jitter, and records
        // when it is due for a dataset with a refresh schedule.
        let schedule_refresh = {
            let runtime_status = Arc::clone(&self.runtime_status);
            let dataset_name = dataset_name.clone();
            move |delay: Duration| {
                let delay = Self::compute_delay(delay, max_jitter);
                if refresh_check_interval.is_some() {
                    runtime_status
                        .record_dataset_next_refresh(&dataset_name, SystemTime::now() + delay);
                }
                sleep(delay)
            }
        };
        Ok(Some(tokio::spawn(async move {
            let mut next_scheduled_refresh_timer: Option<Pin<Box<Sleep>>> =
                initial_refresh_delay.map(|delay| Box::pin(schedule_refresh(delay)));
            // An external trigger waiting out its jitter, with its overrides. The loop keeps
            // serving timers, triggers and completions while it waits.
            let mut delayed_trigger: Option<(Pin<Box<Sleep>>, Option<RefreshOverrides>)> = None;

            loop {
                let scheduled_refresh_future: BoxFuture<()> =
                    match next_scheduled_refresh_timer.as_mut() {
                        Some(timer) => Box::pin(timer.as_mut()),
                        None => Box::pin(std::future::pending()),
                    };
                let delayed_trigger_due: BoxFuture<()> = match delayed_trigger.as_mut() {
                    Some((due, _)) => Box::pin(due.as_mut()),
                    None => Box::pin(std::future::pending()),
                };

                select! {
                    () = scheduled_refresh_future => {
                        next_scheduled_refresh_timer = None;
                        tracing::debug!("Starting scheduled refresh");
                        let request_id = issue_refresh_request(refresh_completion.as_ref());
                        if let Err(err) = start_refresh.send((request_id, None)).await {
                            if refresh_status.is_shutdown() {
                                return;
                            }
                            tracing::error!("Failed to execute refresh: {err}");
                        }
                    },
                    Some(overrides_opt) = on_start_refresh_external.recv() => {
                        tracing::debug!("Received external trigger to start refresh");

                        // Apply jitter on manual refreshes. For periodic refreshes, jitter
                        // is added to the timer, `next_scheduled_refresh_timer`.
                        let override_jitter = overrides_opt.as_ref().and_then(|o| o.max_jitter);
                        let delay = Self::compute_delay(Duration::ZERO, override_jitter.or(max_jitter));
                        let mut due = Box::pin(sleep(delay));
                        // A trigger replaces one still waiting out its jitter, overrides included,
                        // and starts no later than it, so a caller waiting on either is answered
                        // by its refresh.
                        if let Some((earlier, _)) = delayed_trigger.take()
                            && earlier.deadline() < due.deadline()
                        {
                            due = earlier;
                        }
                        let next_due = earliest_due(&due, next_scheduled_refresh_timer.as_deref());
                        refresh_status.record_dataset_next_refresh(&dataset_name, system_time_at(next_due));
                        delayed_trigger = Some((due, overrides_opt));
                    },
                    () = delayed_trigger_due => {
                        // An external trigger's refresh replaces the interval timer, which
                        // restarts when the refresh completes.
                        next_scheduled_refresh_timer = None;
                        let overrides_opt = delayed_trigger.take().and_then(|(_, overrides)| overrides);
                        // Numbered here rather than at the trigger: a caller
                        // takes its waiter before triggering, so an id issued
                        // now is one the waiter has not seen and a refresh
                        // already running cannot claim.
                        let request_id = issue_refresh_request(refresh_completion.as_ref());
                        if let Err(err) = start_refresh.send((request_id, overrides_opt)).await {
                            if refresh_status.is_shutdown() {
                                return;
                            }
                            tracing::error!("Failed to execute refresh: {err}");
                        }
                    },
                    Some((request_id, res)) = on_refresh_complete.recv() => {
                        tracing::debug!("Received refresh task completion callback for request {request_id}: {res:?}");

                        let interrupted = matches!(res, Ok(RefreshOutcome::Interrupted));
                        let refresh_succeeded = res.is_ok() && !interrupted;
                        // A copy can fail after the parent and other copies committed.
                        // Invalidate their derived caches even on that failure.
                        // An `UpToDate` refresh wrote nothing, so cached results stay valid.
                        let refresh_changed_accelerator = refresh_result_changed_accelerator(&res);

                        if refresh_succeeded {
                            let completed_at = SystemTime::now();
                            for refreshed_dataset in refresh_task.get_dataset_names().await {
                                refresh_status.record_dataset_last_refresh(&refreshed_dataset, completed_at);
                            }
                        }
                        after_refresh_task_completed(
                            refresh_succeeded,
                            &initial_load_completed,
                            async {
                                if refresh_changed_accelerator && let Some(cache_provider_ref) = caching.as_ref() {
                                    // No cache provider means runtime is shutting down and cache is already cleaned up
                                    if let Some(cache_provider) = cache_provider_ref.upgrade() {
                                        // The refresh rewrote every synchronized (e.g. localpod) child's
                                        // accelerator along with this dataset's, so their plans and search
                                        // caches must be invalidated as well (#12887). Children
                                        // attach after their own initial load completes, so the set is
                                        // resolved live rather than captured when this loop started.
                                        for table_name in refresh_task.get_dataset_names().await {
                                            if let Err(e) = cache_provider.invalidate_for_refresh(table_name.clone()).await {
                                                tracing::warn!("Failed to invalidate cached query plans and search results for dataset {table_name} after a refresh, so they may reflect the previous data until they expire: {e}");
                                            }
                                        }
                                    }
                                }
                            },
                            async {
                                if let Some(refresh_completion) = &refresh_completion {
                                    record_refresh_done(
                                        &dataset_name,
                                        &refresh,
                                        refresh_completion,
                                        request_id,
                                        refresh_succeeded,
                                    )
                                    .await;
                                }
                            },
                            // Waiters see an interrupted refresh as they see one that
                            // shutdown aborts: unanswered until the table is dropped.
                            interrupted || retry_is_scheduled(
                                refresh_check_interval,
                                synchronize_with.is_none(),
                            ),
                        ).await;

                        if refresh_succeeded && checkpoint_counting_enabled.load(Ordering::Acquire) && create_checkpoint_snapshot_after_refresh && let Some(checkpointer) = &checkpointer {
                            let refresh_sql = refresh.read().await.sql.as_ref().map(RefreshSQL::to_sql);
                            // Once a full refresh took a new source schema (evolving the table
                            // to it), the checkpoint records that schema, as a restart would.
                            let checkpoint_schema = match source_schema_evolution
                                .as_ref()
                                .and_then(super::refresh_task::SourceSchemaEvolution::adopted_schema)
                            {
                                Some(adopted_schema) => canonical_checkpoint_schema(
                                    &accelerator.schema(),
                                    &super::checkpoint_primary_key::with_acceleration_primary_key(
                                        adopted_schema,
                                        &accelerator,
                                    ),
                                ),
                                None => Arc::clone(&checkpoint_schema),
                            };
                            create_checkpoint_and_snapshot(
                                checkpointer,
                                snapshot_manager.as_ref(),
                                &checkpoint_schema,
                                &snapshot_mutex,
                                &dataset_name,
                                &last_updated_at,
                                ForceCreate(false),
                                Some(&accelerator),
                                None,
                                refresh_sql.as_deref(),
                            ).await;
                        }

                        // The initial load has completed, let's synchronize further refreshes with the existing table and shutdown this refresher
                        if let Some(synchronize_with) = &synchronize_with {
                            synchronize_with
                                .refresher()
                                .add_synchronized_table(synchronize_with.clone())
                                .await;
                            // A later parent save will now select this copy.
                            drop(initial_copy);
                            return;
                        }

                        // Restart periodic refresh timer (after either cron or manual dataset refresh).
                        // For datasets with no periodic refresh, this will be a no-op. The next
                        // refresh is due an interval after the last successful one, so a failed
                        // refresh retries on the timer but leaves the recorded due time, now past,
                        // unless a trigger waits out its jitter.
                        if refresh_check_interval.is_none() && refresh_succeeded && delayed_trigger.is_none() {
                            refresh_status.clear_dataset_next_refresh(&dataset_name);
                        }
                        if let Some(refresh_check_interval) = refresh_check_interval {
                            next_scheduled_refresh_timer = Some(Box::pin(if refresh_succeeded {
                                schedule_refresh(refresh_check_interval)
                            } else {
                                sleep(Self::compute_delay(refresh_check_interval, max_jitter))
                            }));
                        }
                        if let Some((due, _)) = &delayed_trigger {
                            let next_due = earliest_due(due, next_scheduled_refresh_timer.as_deref());
                            refresh_status.record_dataset_next_refresh(&dataset_name, system_time_at(next_due));
                        }
                    }
                }
            }
        })))
    }

    /// Subscribes a new table provider to receive refresh notifications from an existing full refresh mode accelerated table
    ///
    /// # Panics
    ///
    /// Panics if this function is called on an accelerated table that is not configured with a full refresh mode
    pub async fn add_synchronized_table(&self, synchronized_table: SynchronizedTable) {
        if !matches!(self.refresh.read().await.mode, RefreshMode::Full) {
            unreachable!(
                "Only tables configured with a full refresh mode can subscribe to new table providers - this is an implementation bug"
            );
        }

        if let Some(refresh_task_runner) = &self.refresh_task_runner {
            let child = synchronized_table.child_dataset_name();
            let parent = synchronized_table.parent_dataset_name();
            refresh_task_runner
                .add_synchronized_table(synchronized_table)
                .await;
            self.runtime_status
                .record_dataset_refresh_source(&child, &parent);
        } else {
            unreachable!(
                "Only tables configured with a full refresh mode can subscribe to new table providers - this is an implementation bug"
            );
        }
    }

    /// Transfer every nested worker to the table generation's drain owner.
    pub(crate) fn take_background_tasks(&mut self) -> Vec<tokio::task::JoinHandle<()>> {
        let mut tasks = Vec::with_capacity(2);
        if let Some(task) = self
            .refresh_task_runner
            .as_mut()
            .and_then(RefreshTaskRunner::take_task)
        {
            tasks.push(task);
        }
        if let Some(task) = self.snapshot_task.take() {
            tasks.push(task);
        }
        tasks
    }

    /// Transfer the initial-load snapshot to the table generation's drain owner.
    pub(crate) fn take_initial_snapshot(&mut self) -> Option<InitialSnapshot> {
        self.initial_snapshot.take()
    }

    fn start_changes_stream(
        &mut self,
        changes_stream: ChangesStream,
        on_batch_process_callback: Option<SnapshotCallback>,
        reload_requests: Option<Receiver<super::refresh_completion::RefreshRequestId>>,
    ) -> tokio::task::JoinHandle<()> {
        let refresh_task_builder = RefreshTask::builder(
            Arc::clone(&self.runtime_status),
            self.dataset_name.clone(),
            Arc::clone(&self.federated),
            self.federated_source.clone(),
            Arc::clone(&self.accelerator),
            self.io_runtime.clone(),
            Arc::clone(&self.accelerator_write_mutex),
        )
        .with_disable_federation(self.disable_federation)
        .with_cpu_runtime(self.cpu_runtime.clone())
        .with_metrics(self.metrics.clone())
        .with_on_stream_batch_process_callback(on_batch_process_callback)
        .with_last_updated_at(Arc::clone(&self.last_updated_at))
        .with_s3_express_acceleration(self.is_s3_express_acceleration)
        .with_engine_type_rewrites(self.engine_type_rewrites)
        .with_initial_load_completed(Arc::clone(&self.initial_load_completed))
        .with_cdc_param_overrides(self.cdc_param_overrides.clone())
        .with_reload_requests(reload_requests)
        .with_change_sink(self.change_sink.clone())
        .with_cache_write_sender(self.cache_write_sender.clone())
        .with_caching(self.caching.clone());

        let caching = self.caching.clone();
        let refresh = Arc::clone(&self.refresh);
        let initial_load_completed = Arc::clone(&self.initial_load_completed);

        let refresh_completion = self.refresh_completion.clone();
        let refresh_write = Arc::clone(&self.refresh_write);
        let changes_task = async move {
            let refresh_task = refresh_task_builder.build_with_refresh_write(refresh_write, None);
            if let Err(err) = refresh_task
                .start_changes_stream(
                    refresh,
                    changes_stream,
                    caching,
                    refresh_completion,
                    initial_load_completed,
                )
                .await
            {
                tracing::error!("Changes stream failed with error: {err}");
            }
        };

        // Run the CDC changes-apply loop on the dedicated nice-0 apply runtime when
        // available so it isn't scheduler-deprioritized behind queries/compaction on an
        // oversubscribed host. Fall back to the cpu/refresh runtime, then ambient.
        if let Some(runtime) = self
            .cdc_apply_runtime
            .clone()
            .or_else(|| self.cpu_runtime.clone())
        {
            runtime.spawn(changes_task)
        } else {
            tokio::spawn(changes_task)
        }
    }
}

impl Drop for Refresher {
    fn drop(&mut self) {
        if let Some(mut refresh_task_runner) = self.refresh_task_runner.take() {
            refresh_task_runner.abort();
        }
        if let Some(task) = self.snapshot_task.take() {
            task.abort();
        }
    }
}

/// The one-shot snapshot of the initial load. It stops if its owner goes away
/// before the runtime is ready; once it has started, it runs to completion, so
/// a drain waits for it rather than cutting a snapshot off part-way.
pub(crate) struct InitialSnapshot {
    task: Option<tokio::task::JoinHandle<()>>,
    not_started: CancellationToken,
}

impl InitialSnapshot {
    /// Stop the snapshot if it has not started, otherwise wait for it to finish.
    pub(crate) async fn finish(mut self) -> Result<(), tokio::task::JoinError> {
        self.not_started.cancel();
        match self.task.take() {
            Some(task) => task.await,
            None => Ok(()),
        }
    }
}

impl Drop for InitialSnapshot {
    fn drop(&mut self) {
        self.not_started.cancel();
    }
}

/// `time` as nanoseconds since 1970, negative for a time before it.
pub(crate) fn get_timestamp(time: SystemTime) -> i128 {
    let nanos = |duration: Duration| i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX);
    match time.duration_since(UNIX_EPOCH) {
        Ok(since_epoch) => nanos(since_epoch),
        Err(before_epoch) => -nanos(before_epoch.duration()),
    }
}

fn refresh_result_changed_accelerator(result: &super::Result<RefreshOutcome>) -> bool {
    matches!(
        result,
        Ok(RefreshOutcome::Refreshed | RefreshOutcome::Interrupted)
            | Err(super::Error::RefreshFailedAfterCommit { .. })
    )
}

/// After a refresh task finishes: invalidate plans and search caches, then publish
/// `initial_load_completed`, then record the outcome.
///
/// Results-cache warmup waits on the outcome recorded here after the first
/// full/append refresh. Publishing the flag after derived-cache invalidation
/// lets warmup plan against refreshed state. SQL results age independently. The flag still
/// precedes `record_done`, so a waiter woken by a successful completion
/// observes the initial load as done — the same pairing as
/// `RefreshTask::signal_dataset_ready`.
///
/// A failed refresh does not publish the ready flag and does not record a
/// successful completion. If `leave_unanswered` is true
/// (`refresh_check_interval` will fire again, or shutdown interrupted the
/// refresh), no outcome is recorded so
/// warmup does not claim the once-only replay on a transient error. A
/// one-shot failure records a terminal-failure outcome so warmup and the
/// ready-hold do not wait forever, without answering success waiters (hot
/// reload, `PartitionsLoaded`).
async fn after_refresh_task_completed(
    refresh_succeeded: bool,
    initial_load_completed: &watch::Sender<bool>,
    invalidate: impl std::future::Future<Output = ()>,
    record_done: impl std::future::Future<Output = ()>,
    leave_unanswered: bool,
) {
    invalidate.await;
    if refresh_succeeded {
        initial_load_completed.send_replace(true);
        record_done.await;
    } else if !leave_unanswered {
        record_done.await;
    }
}

/// Whether this refresher will run another attempt after the current one.
///
/// A `refresh_check_interval` only retries if the loop stays alive. A
/// `synchronize_with` child returns after the first completion and never
/// resets that timer, so an interval there is not a scheduled retry.
fn retry_is_scheduled(
    refresh_check_interval: Option<Duration>,
    refresher_stays_alive: bool,
) -> bool {
    refresh_check_interval.is_some() && refresher_stays_alive
}

/// Numbers a refresh about to be requested, so its completion can be told from
/// that of a refresh already running.
///
/// A table with no completion signal has nobody waiting on it, so the id is
/// unused and any value will do.
fn issue_refresh_request(refresh_completion: Option<&RefreshCompletion>) -> RefreshRequestId {
    refresh_completion.map_or(0, RefreshCompletion::issue)
}

/// The due time recorded while a trigger waits out its jitter: the earlier of the
/// trigger's and the interval timer's.
fn earliest_due(trigger: &Sleep, timer: Option<&Sleep>) -> Instant {
    timer.map_or(trigger.deadline(), |timer| {
        timer.deadline().min(trigger.deadline())
    })
}

/// The wall-clock time of a timer's `deadline`.
fn system_time_at(deadline: Instant) -> SystemTime {
    SystemTime::now() + deadline.saturating_duration_since(Instant::now())
}

/// Publishes `at` as `dataset_name`'s last refresh time, with the labels a completed
/// refresh publishes it with.
async fn record_last_refresh_metric(
    dataset_name: &TableReference,
    refresh: &Arc<RwLock<Refresh>>,
    at: SystemTime,
) {
    let mut labels = vec![KeyValue::new("dataset", dataset_name.to_string())];
    if let Some(sql) = &refresh.read().await.sql {
        labels.push(KeyValue::new("sql", sql.display_sql()));
    }
    let at = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    metrics::LAST_REFRESH_TIME_MS.record(at.as_secs_f64() * 1000.0, &labels);
}

/// Records a completed refresh under the request that started it.
///
/// A successful refresh records a completion: releases callers waiting on
/// that request as a successful answer and publishes the last-refresh metric
/// (the time the load reached Ready).
///
/// A failed refresh records a terminal-failure outcome so warmup and the
/// ready-hold can settle, without publishing the last-refresh metric or
/// answering success waiters.
async fn record_refresh_done(
    dataset_name: &TableReference,
    refresh: &Arc<RwLock<Refresh>>,
    refresh_completion: &RefreshCompletion,
    request_id: RefreshRequestId,
    refresh_succeeded: bool,
) -> bool {
    if refresh_succeeded {
        refresh_completion.record(request_id);
        record_last_refresh_metric(dataset_name, refresh, SystemTime::now()).await;
        return true;
    }

    refresh_completion.record_terminal_failure(request_id);
    false
}

/// The warning for an acceleration no refresh writes whose schema could not be recorded.
fn unrecorded_schema_warning(dataset: &TableReference, cause: &str) -> String {
    format!(
        "Failed to record the schema of dataset '{dataset}', so after a restart its stored rows are not served until the next write to it. Check that Spice can write the acceleration's metastore: `runtime.state.location`, or the `.spice/data` directory. See: https://spiceai.org/docs/components/data-accelerators. Cause: {cause}"
    )
}

#[cfg(test)]
mod tests {
    /// The warning names the dataset and what the user observes, with the cause.
    #[test]
    fn unrecorded_schema_warning_names_the_dataset_and_its_effect() {
        assert_eq!(
            super::unrecorded_schema_warning(&TableReference::bare("kept"), "disk full"),
            "Failed to record the schema of dataset 'kept', so after a restart its stored rows are not served until the next write to it. Check that Spice can write the acceleration's metastore: `runtime.state.location`, or the `.spice/data` directory. See: https://spiceai.org/docs/components/data-accelerators. Cause: disk full"
        );
    }

    use arrow::{
        array::{
            Array, ArrowNativeTypeOp, RecordBatch, StringArray, StructArray, TimestampSecondArray,
            UInt64Array,
        },
        datatypes::{DataType, Field, Fields, Schema, TimeUnit},
    };
    use data_components::arrow::write::MemTable;
    use datafusion::{
        catalog::Session, datasource::TableType, physical_plan::ExecutionPlan,
        physical_plan::collect, prelude::SessionContext,
    };
    use prometheus::proto::MetricType;
    use tokio::{
        sync::{mpsc, watch},
        time::timeout,
    };

    use arrow::datatypes::SchemaRef;
    use async_trait::async_trait;
    use cache::QueryResultsCacheProvider;
    use runtime_status as status;
    use spicepod::component::caching::SQLResultsCacheConfig;

    use super::*;

    fn test_refresh_sql() -> RefreshSQL {
        RefreshSQL::new(
            TableReference::bare("t"),
            RefreshSQLColumns::All,
            vec![],
            None,
        )
    }

    fn effective(sql: &RefreshSQL) -> Vec<datafusion_expr::Expr> {
        let mut out = vec![];
        sql.extend_effective_partition_filters(&mut out);
        out
    }

    #[test]
    fn an_on_demand_refresh_accepts_only_full_or_append() {
        let with_mode = |mode| RefreshOverrides {
            sql: None,
            mode,
            max_jitter: None,
        };
        for mode in [None, Some(RefreshMode::Full), Some(RefreshMode::Append)] {
            with_mode(mode)
                .validate_mode()
                .expect("the mode is accepted");
        }
        for mode in [
            RefreshMode::Disabled,
            RefreshMode::Changes,
            RefreshMode::Caching,
            RefreshMode::Snapshot,
        ] {
            let err = with_mode(Some(mode))
                .validate_mode()
                .expect_err("the mode is rejected");
            let message = err.to_string();
            assert!(
                message.contains(&format!("'{}'", refresh_mode_name(mode)))
                    && message.contains("Valid modes are 'full' or 'append'"),
                "{message}"
            );
        }
    }

    #[test]
    fn an_append_override_needs_a_time_column_or_primary_key() {
        let append = RefreshOverrides {
            sql: None,
            mode: Some(RefreshMode::Append),
            max_jitter: None,
        };
        let full = Refresh::new(RefreshMode::Full);
        let err = append
            .validate_append_keys(&full, false)
            .expect_err("an append with no watermark and no key is rejected");
        assert!(
            matches!(
                err,
                InvalidRefreshOverrides::AppendRequiresTimeColumnOrPrimaryKey
            ) && err
                .to_string()
                .contains("Append mode requires either `time_column` or `primary_key`"),
            "{err}"
        );
        append
            .validate_append_keys(&full, true)
            .expect("a primary key is enough");
        append
            .validate_append_keys(&full.clone().time_column("ts".to_string()), false)
            .expect("a time column is enough");
        // A dataset refreshed in append mode passed the startup check, as did its
        // changes stream.
        append
            .validate_append_keys(&Refresh::new(RefreshMode::Append), false)
            .expect("checked at startup");
        for mode in [None, Some(RefreshMode::Full)] {
            RefreshOverrides {
                mode,
                ..append.clone()
            }
            .validate_append_keys(&full, false)
            .expect("only an append override is checked");
        }
    }

    /// A dataset whose rows all arrive by write keeps them only through an append, which
    /// adds its source's rows (none); any other mode replaces them with none.
    #[test]
    fn a_refresh_of_written_rows_must_append() {
        let dataset = TableReference::bare("otel_traces");
        let overrides = |mode| RefreshOverrides {
            sql: None,
            mode,
            max_jitter: None,
        };
        let append = Refresh::new(RefreshMode::Append);
        for mode in [None, Some(RefreshMode::Append)] {
            overrides(mode)
                .validate_keeps_written_rows(&dataset, &append)
                .expect("an append keeps the written rows");
        }
        let err = overrides(Some(RefreshMode::Full))
            .validate_keeps_written_rows(&dataset, &append)
            .expect_err("a full refresh would replace them");
        assert_eq!(
            err.to_string(),
            "A 'full' refresh of dataset 'otel_traces' would replace every row written to it with its source's, and its source holds none. Refresh it with `refresh_mode: append`. See: https://spiceai.org/docs/components/data-accelerators/data-refresh"
        );
        // With no mode of its own, the refresh runs in the dataset's.
        let err = overrides(None)
            .validate_keeps_written_rows(&dataset, &Refresh::new(RefreshMode::Full))
            .expect_err("the dataset refreshes in full");
        assert!(
            matches!(
                err,
                InvalidRefreshOverrides::ReplacesWrittenRows { mode: "full", .. }
            ),
            "{err}"
        );
        overrides(Some(RefreshMode::Append))
            .validate_keeps_written_rows(&dataset, &Refresh::new(RefreshMode::Full))
            .expect("an append override keeps them");
    }

    #[test]
    fn an_unknown_override_refresh_mode_names_only_the_supported_modes() {
        let err = serde_json::from_str::<RefreshOverrides>(r#"{"refresh_mode":"bogus"}"#)
            .expect_err("an unknown mode does not parse");
        let message = err.to_string();
        assert!(
            message.contains("unknown refresh_mode 'bogus'")
                && message.contains("Valid modes are 'full' or 'append'")
                && !message.contains("changes"),
            "{message}"
        );

        let parsed = serde_json::from_str::<RefreshOverrides>(r#"{"refresh_mode":"changes"}"#)
            .expect("a known mode parses, to be rejected by validate_mode");
        assert_eq!(parsed.mode, Some(RefreshMode::Changes));
        let parsed = serde_json::from_str::<RefreshOverrides>(r#"{"refresh_mode":null}"#)
            .expect("a null mode parses");
        assert_eq!(parsed.mode, None);
        let parsed = serde_json::from_str::<RefreshOverrides>("{}").expect("no mode parses");
        assert_eq!(parsed.mode, None);

        let round_trip = serde_json::to_string(&RefreshOverrides {
            sql: None,
            mode: Some(RefreshMode::Append),
            max_jitter: None,
        })
        .expect("serializes");
        let parsed = serde_json::from_str::<RefreshOverrides>(&round_trip)
            .expect("a forwarded request parses");
        assert_eq!(parsed.mode, Some(RefreshMode::Append));
    }

    #[test]
    fn an_override_refresh_sql_must_select_the_time_column() {
        let schema = Arc::new(Schema::new(vec![
            arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
            arrow::datatypes::Field::new("payload", arrow::datatypes::DataType::Utf8, true),
            arrow::datatypes::Field::new("ts", arrow::datatypes::DataType::Int64, true),
        ]));
        let dataset = TableReference::bare("events");
        let refresh = Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .time_format(TimeFormat::UnixSeconds);
        let with_sql = |sql: &str| RefreshOverrides {
            sql: Some(sql.to_string()),
            mode: None,
            max_jitter: None,
        };

        let err = with_sql("SELECT id, payload FROM events")
            .validate_for(&dataset, &refresh, Arc::clone(&schema))
            .expect_err("a refresh_sql without the time column is rejected");
        assert!(
            matches!(err, InvalidRefreshOverrides::TimeColumnInvalid { .. })
                && err.to_string().contains("time_column 'ts' was not found"),
            "{err}"
        );
        // A full refresh writes its rows with the same NULL time, as the spicepod
        // check at startup rejects whatever the mode.
        let full = Refresh::new(RefreshMode::Full).time_column("ts".to_string());
        with_sql("SELECT id FROM events")
            .validate_for(&dataset, &full, Arc::clone(&schema))
            .expect_err("rejected in full mode too");

        for sql in [
            "SELECT * FROM events",
            "SELECT id, ts FROM events WHERE id > 50",
        ] {
            with_sql(sql)
                .validate_for(&dataset, &refresh, Arc::clone(&schema))
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        // A dataset without a time column accepts any projection.
        with_sql("SELECT id FROM events")
            .validate_for(
                &dataset,
                &Refresh::new(RefreshMode::Full),
                Arc::clone(&schema),
            )
            .expect("no time column to select");

        let err = with_sql("SELECT * FROM other_table")
            .validate_for(&dataset, &refresh, Arc::clone(&schema))
            .expect_err("a refresh_sql over another table is rejected");
        assert!(
            matches!(err, InvalidRefreshOverrides::InvalidSql { .. }),
            "{err}"
        );
    }

    #[test]
    fn while_a_reload_is_owed_every_refresh_runs_as_one() {
        let owing = |mode| {
            let mut refresh = Refresh::new(mode);
            refresh.owe_reload();
            refresh
        };
        let narrowed = RefreshOverrides {
            sql: Some("SELECT * FROM t WHERE id > 100".to_string()),
            mode: Some(RefreshMode::Append),
            max_jitter: None,
        };

        let run = owing(RefreshMode::Append)
            .with_overrides(&narrowed)
            .for_run();
        assert!(run.reload);
        assert_eq!(run.mode, RefreshMode::Full);
        assert!(run.override_sql_raw.is_none());

        let run = owing(RefreshMode::Full).for_run();
        assert!(run.reload);
        assert_eq!(run.mode, RefreshMode::Full);

        let run = owing(RefreshMode::Changes).for_run();
        assert!(!run.reload);
        assert_eq!(run.mode, RefreshMode::Changes);

        let run = Refresh::new(RefreshMode::Append)
            .with_overrides(&narrowed)
            .for_run();
        assert!(!run.reload);
        assert_eq!(run.mode, RefreshMode::Append);
        assert!(run.override_sql_raw.is_some());
    }

    #[test]
    fn a_reload_settles_only_the_debt_it_was_started_for() {
        let mut refresh = Refresh::new(RefreshMode::Full);
        refresh.owe_reload();
        let started_for = refresh.reload_generation;
        refresh.owe_reload();
        refresh.reload_succeeded(started_for);
        assert!(
            refresh.reload,
            "filters changed again after the reload started"
        );
        refresh.reload_succeeded(refresh.reload_generation);
        assert!(!refresh.reload);
    }

    #[test]
    fn partition_filters_none_applies_no_predicate() {
        let sql = test_refresh_sql();
        assert!(sql.partition_filters().is_none());
        assert!(
            effective(&sql).is_empty(),
            "None must retrieve everything (no predicate)"
        );
        assert_eq!(sql.display_sql(), "SELECT * FROM t");
    }

    #[test]
    fn partition_filters_empty_some_applies_false_predicate() {
        let mut sql = test_refresh_sql();
        sql.set_partition_filters(Some(vec![]));
        assert_eq!(
            effective(&sql),
            vec![datafusion_expr::lit(false)],
            "an executor with no assigned partition must load no rows"
        );
        assert!(sql.display_sql().contains("no partitions assigned"));
    }

    #[test]
    fn partition_filters_non_empty_some_applies_assigned_predicate() {
        let mut sql = test_refresh_sql();
        let predicate = datafusion_expr::col("bucket").eq(datafusion_expr::lit(0_i64));
        sql.set_partition_filters(Some(vec![predicate.clone()]));
        assert_eq!(effective(&sql), vec![predicate]);
        assert!(sql.display_sql().contains("+1 partition filter(s)"));
    }

    #[test]
    fn extend_effective_partition_filters_appends_without_clearing() {
        let mut sql = test_refresh_sql();
        sql.set_partition_filters(Some(vec![]));
        let existing = datafusion_expr::col("a").eq(datafusion_expr::lit(1_i64));
        let mut out = vec![existing.clone()];
        sql.extend_effective_partition_filters(&mut out);
        assert_eq!(out, vec![existing, datafusion_expr::lit(false)]);
    }

    // Mock implementation of DatasetCheckpointer trait
    struct MockCheckpointer {
        exists_value: bool,
        last_checkpoint_time: Option<SystemTime>,
        stored_refresh_sql: Option<String>,
        checkpoints: std::sync::atomic::AtomicUsize,
    }

    impl MockCheckpointer {
        fn new_arc(
            exists_value: bool,
            last_checkpoint_time: Option<SystemTime>,
        ) -> Arc<dyn DatasetCheckpointer> {
            Arc::new(Self {
                exists_value,
                last_checkpoint_time,
                stored_refresh_sql: None,
                checkpoints: 0.into(),
            })
        }

        fn new_arc_with_refresh_sql(
            exists_value: bool,
            last_checkpoint_time: Option<SystemTime>,
            stored_refresh_sql: Option<String>,
        ) -> Arc<dyn DatasetCheckpointer> {
            Arc::new(Self {
                exists_value,
                last_checkpoint_time,
                stored_refresh_sql,
                checkpoints: 0.into(),
            })
        }
    }

    #[async_trait]
    impl DatasetCheckpointer for MockCheckpointer {
        async fn exists(&self) -> bool {
            self.exists_value
        }

        async fn checkpoint(
            &self,
            _schema: &SchemaRef,
            _refresh_sql: Option<&str>,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.checkpoints.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn get_schema(
            &self,
        ) -> Result<Option<SchemaRef>, Box<dyn std::error::Error + Send + Sync>> {
            // Not needed for this test
            Ok(None)
        }

        async fn set_schema(
            &self,
            _schema: &SchemaRef,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            // Not needed for this test
            Ok(())
        }
        async fn record_schema(
            &self,
            _schema: &SchemaRef,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }

        async fn last_checkpoint_time(
            &self,
        ) -> Result<Option<SystemTime>, Box<dyn std::error::Error + Send + Sync>> {
            Ok(self.last_checkpoint_time)
        }

        async fn get_refresh_sql(
            &self,
        ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
            Ok(self.stored_refresh_sql.clone())
        }

        async fn delete(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
    }

    /// Regression test for #14178. Results-cache warmup polls
    /// `initial_load_completed`; that flag must stay down until
    /// invalidation finishes so a store cannot be evicted by this
    /// same completion.
    #[tokio::test]
    async fn after_refresh_task_completed_invalidates_before_ready_flag() {
        let initial_load_completed = watch::Sender::new(false);
        let invalidated = AtomicBool::new(false);
        let recorded = AtomicBool::new(false);

        after_refresh_task_completed(
            true,
            &initial_load_completed,
            async {
                assert!(
                    !*initial_load_completed.borrow(),
                    "the ready flag must stay down while invalidation is running"
                );
                invalidated.store(true, Ordering::Relaxed);
            },
            async {
                assert!(
                    *initial_load_completed.borrow(),
                    "the ready flag must be stored before the completion is recorded"
                );
                assert!(
                    invalidated.load(Ordering::Relaxed),
                    "invalidation must finish before the completion is recorded"
                );
                recorded.store(true, Ordering::Relaxed);
            },
            false,
        )
        .await;

        assert!(invalidated.load(Ordering::Relaxed), "invalidation must run");
        assert!(
            *initial_load_completed.borrow(),
            "successful refresh must publish the ready flag"
        );
        assert!(
            recorded.load(Ordering::Relaxed),
            "successful refresh must record the completion"
        );
    }

    /// A poller that waits on `initial_load_completed` (warmup) must
    /// observe invalidation as already finished, so a store after the
    /// flag cannot be evicted by this completion.
    #[tokio::test]
    async fn after_refresh_task_completed_warmup_store_survives_invalidation() {
        let initial_load_completed = Arc::new(watch::Sender::new(false));
        let invalidated = Arc::new(AtomicBool::new(false));

        let flag = Arc::clone(&initial_load_completed);
        let inv = Arc::clone(&invalidated);
        let warmup = tokio::spawn(async move {
            while !*flag.borrow() {
                tokio::task::yield_now().await;
            }
            inv.load(Ordering::Relaxed)
        });

        after_refresh_task_completed(
            true,
            &initial_load_completed,
            async {
                invalidated.store(true, Ordering::Relaxed);
            },
            async {},
            false,
        )
        .await;

        let warmed_entry_survived = warmup.await.expect("warmup poller finishes");
        assert!(
            warmed_entry_survived,
            "warmup that starts after the ready flag must see invalidation already done"
        );
    }

    #[tokio::test]
    async fn after_refresh_task_completed_failed_refresh_invalidates_without_ready_flag() {
        let initial_load_completed = watch::Sender::new(false);
        let invalidated = AtomicBool::new(false);
        let recorded = AtomicBool::new(false);

        after_refresh_task_completed(
            false,
            &initial_load_completed,
            async {
                invalidated.store(true, Ordering::Relaxed);
            },
            async {
                recorded.store(true, Ordering::Relaxed);
            },
            true,
        )
        .await;

        assert!(
            invalidated.load(Ordering::Relaxed),
            "a failed refresh that rewrote the accelerator must still invalidate"
        );
        assert!(
            !*initial_load_completed.borrow(),
            "a failed refresh must not publish the ready flag"
        );
        assert!(
            !recorded.load(Ordering::Relaxed),
            "a failed refresh that will retry must not record completion"
        );
    }

    #[tokio::test]
    async fn after_refresh_task_completed_oneshot_failure_records_without_ready_flag() {
        let initial_load_completed = watch::Sender::new(false);
        let invalidated = AtomicBool::new(false);
        let recorded = AtomicBool::new(false);

        after_refresh_task_completed(
            false,
            &initial_load_completed,
            async {
                invalidated.store(true, Ordering::Relaxed);
            },
            async {
                recorded.store(true, Ordering::Relaxed);
            },
            false,
        )
        .await;

        assert!(
            invalidated.load(Ordering::Relaxed),
            "a failed one-shot refresh must still invalidate"
        );
        assert!(
            !*initial_load_completed.borrow(),
            "a failed refresh must not publish the ready flag"
        );
        assert!(
            recorded.load(Ordering::Relaxed),
            "a one-shot failure must record a terminal-failure outcome so warmup does not hang"
        );
    }

    #[tokio::test]
    async fn record_refresh_done_oneshot_failure_does_not_publish_last_refresh_metric() {
        let completion = RefreshCompletion::new();
        let request_id = completion.issue();
        let refresh = Arc::new(RwLock::new(Refresh::default()));
        let dataset = TableReference::bare("orders");

        let last_refresh_metric_recorded =
            record_refresh_done(&dataset, &refresh, &completion, request_id, false).await;
        eprintln!(
            "failed_one_shot: completion_recorded={} terminal_failure={} last_refresh_metric_recorded={last_refresh_metric_recorded}",
            completion.has_recorded(),
            completion.has_terminal_failure()
        );
        assert!(
            !completion.has_recorded(),
            "a one-shot failure must not look like a successful completion"
        );
        assert!(
            completion.has_terminal_failure(),
            "a one-shot failure must record a terminal-failure outcome for warmup"
        );
        assert!(
            !last_refresh_metric_recorded,
            "a failed refresh must not publish dataset_acceleration_last_refresh_unix_time_ms"
        );

        let request_id = completion.issue();
        let last_refresh_metric_recorded =
            record_refresh_done(&dataset, &refresh, &completion, request_id, true).await;
        assert!(
            last_refresh_metric_recorded,
            "a successful refresh must publish the last-refresh metric"
        );
    }

    #[test]
    fn retry_is_scheduled_only_when_this_refresher_stays_alive() {
        let interval = Some(Duration::from_mins(1));
        let completion_recorded = !retry_is_scheduled(interval, false);
        let loop_returned = true;
        let periodic_timer_reset = false;
        let warmup_settled = completion_recorded;
        eprintln!(
            "synchronize_with failed refresh: completion_recorded={completion_recorded} loop_returned={loop_returned} periodic_timer_reset={periodic_timer_reset} warmup_settled={warmup_settled}"
        );
        assert!(
            retry_is_scheduled(interval, true),
            "a live refresher with an interval will retry"
        );
        assert!(
            !retry_is_scheduled(interval, false),
            "a synchronize_with child exits after the first completion; the interval cannot retry"
        );
        assert!(
            !retry_is_scheduled(None, true),
            "no interval means no automatic retry"
        );
        assert!(
            completion_recorded && loop_returned && !periodic_timer_reset && warmup_settled,
            "failed initial refresh on a synchronized child must record so warmup can settle"
        );
    }

    #[test]
    fn test_refresh_result_changed_accelerator() {
        assert!(refresh_result_changed_accelerator(&Ok(
            RefreshOutcome::Refreshed
        )));
        assert!(refresh_result_changed_accelerator(&Ok(
            RefreshOutcome::Interrupted
        )));
        assert!(!refresh_result_changed_accelerator(&Ok(
            RefreshOutcome::UpToDate
        )));

        assert!(refresh_result_changed_accelerator(&Err(
            super::super::Error::RefreshFailedAfterCommit {
                source: Box::new(super::super::Error::FailedToWriteData {
                    source: datafusion::error::DataFusionError::Execution(
                        "copy refused write".into()
                    ),
                }),
            }
        )));
        assert!(!refresh_result_changed_accelerator(&Err(
            super::super::Error::FailedToRefreshDataset {
                source: datafusion::error::DataFusionError::Execution(
                    "source refresh failed before write".to_string(),
                ),
            }
        )));
    }

    /// Build a started `Full`-mode refresher over a one-row source, returning its
    /// completion signal, its refresh trigger, and the handle that keeps the
    /// refresh task alive.
    async fn started_full_refresher(
        status: Arc<status::RuntimeStatus>,
    ) -> (
        Arc<Refresher>,
        RefreshCompletion,
        mpsc::Sender<Option<RefreshOverrides>>,
        Option<tokio::task::JoinHandle<()>>,
    ) {
        started_refresher(status, Refresh::new(RefreshMode::Full)).await
    }

    /// [`started_full_refresher`] with the given refresh settings.
    async fn started_refresher(
        status: Arc<status::RuntimeStatus>,
        refresh: Refresh,
    ) -> (
        Arc<Refresher>,
        RefreshCompletion,
        mpsc::Sender<Option<RefreshOverrides>>,
        Option<tokio::task::JoinHandle<()>>,
    ) {
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "time_in_string",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["1970-01-01"]))],
        )
        .expect("source batch builds");
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![batch]]).expect("source table builds"),
        )));
        let accelerator =
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("accelerator table builds"))
                as Arc<dyn TableProvider>;

        let refresh_completion = RefreshCompletion::new();
        let mut refresher = Refresher::new(
            status,
            TableReference::bare("test"),
            federated,
            Some("mem_table".to_string()),
            Arc::new(RwLock::new(refresh)),
            accelerator,
            None,
            None,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        );
        refresher.with_refresh_completion(refresh_completion.clone());

        let (trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
        let refresh_handle = refresher
            .start(AccelerationRefreshMode::Full(receiver))
            .await
            .expect("refresh task starts");

        (
            Arc::new(refresher),
            refresh_completion,
            trigger,
            refresh_handle,
        )
    }

    #[tokio::test]
    async fn a_trigger_waiting_out_its_jitter_does_not_hold_back_later_triggers() {
        let (_refresher, completion, trigger, handle) =
            started_full_refresher(status::RuntimeStatus::new()).await;
        let jittered = Some(RefreshOverrides {
            sql: None,
            mode: None,
            max_jitter: Some(Duration::from_secs(3600)),
        });
        timeout(Duration::from_secs(10), async {
            // A trigger waits out its jitter half the time, so some of these wait.
            for _ in 0..20 {
                trigger
                    .send(jittered.clone())
                    .await
                    .expect("refresher takes the trigger");
            }
            let refreshed = completion.next();
            trigger
                .send(None)
                .await
                .expect("refresher takes the trigger");
            assert_eq!(
                refreshed.wait().await,
                crate::accelerated::refresh_completion::RefreshCompletionOutcome::Answered
            );
        })
        .await
        .expect("a trigger without jitter refreshes while earlier ones wait out theirs");
        if let Some(handle) = handle {
            handle.abort();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_scheduler_stops_after_the_runner_drains_at_shutdown() {
        for (manual, shutdown) in [(false, false), (true, false), (false, true), (true, true)] {
            let status = status::RuntimeStatus::new();
            let mut refresh = Refresh::new(RefreshMode::Full);
            if !manual {
                refresh = refresh.check_interval(Duration::from_secs(1));
            }
            let (mut refresher, completion, trigger, scheduler) =
                started_refresher(Arc::clone(&status), refresh).await;
            assert_eq!(
                timeout(Duration::from_secs(5), completion.any().wait())
                    .await
                    .expect("initial load completes"),
                crate::accelerated::refresh_completion::RefreshCompletionOutcome::Answered
            );

            if shutdown {
                status.mark_shutdown();
            }
            let mut tasks = Arc::get_mut(&mut refresher)
                .expect("unique refresher")
                .take_background_tasks();
            let runner = tasks.pop().expect("refresh runner");
            runner.abort();
            assert!(runner.await.expect_err("runner was aborted").is_cancelled());

            if manual {
                trigger.send(None).await.expect("trigger reaches scheduler");
            }
            let mut scheduler = scheduler.expect("scheduler");
            let result = timeout(Duration::from_secs(2), &mut scheduler).await;
            if shutdown {
                result
                    .expect("the scheduler stops when the runner has drained")
                    .expect("the scheduler exits normally");
            } else {
                assert!(
                    result.is_err(),
                    "a live scheduler must keep accepting triggers"
                );
                scheduler.abort();
            }
        }
    }

    #[tokio::test]
    async fn interval_refreshes_continue_while_a_trigger_waits_out_its_jitter() {
        let (_refresher, completion, trigger, handle) = started_refresher(
            status::RuntimeStatus::new(),
            Refresh::new(RefreshMode::Full).check_interval(Duration::from_millis(100)),
        )
        .await;
        let jittered = Some(RefreshOverrides {
            sql: None,
            mode: None,
            max_jitter: Some(Duration::from_secs(3600)),
        });
        timeout(Duration::from_secs(10), async {
            // A trigger waits out its jitter half the time; a refresh must still land after
            // each one.
            for _ in 0..10 {
                trigger
                    .send(jittered.clone())
                    .await
                    .expect("refresher takes the trigger");
                assert_eq!(
                    completion.next().wait().await,
                    crate::accelerated::refresh_completion::RefreshCompletionOutcome::Answered
                );
            }
        })
        .await
        .expect("interval refreshes land while a trigger waits out its jitter");
        if let Some(handle) = handle {
            handle.abort();
        }
    }

    #[tokio::test]
    async fn snapshot_task_ownership_transfers_once_or_aborts_on_drop() {
        timeout(Duration::from_secs(5), async {
            for transfer in [false, true] {
                let (mut refresher, _, _, outer) =
                    started_full_refresher(status::RuntimeStatus::new()).await;
                let (started_tx, started) = tokio::sync::oneshot::channel();
                let (lifetime, cancelled) = tokio::sync::oneshot::channel::<()>();
                let (ping, receive_ping) =
                    tokio::sync::oneshot::channel::<tokio::sync::oneshot::Sender<()>>();
                let snapshot = tokio::spawn(async move {
                    let _lifetime = lifetime;
                    started_tx.send(()).expect("snapshot started");
                    if let Ok(reply) = receive_ping.await {
                        let _ = reply.send(());
                    }
                    std::future::pending::<()>().await;
                });
                let snapshot_id = snapshot.id();
                let refresher_mut = Arc::get_mut(&mut refresher).expect("unique refresher");
                refresher_mut.snapshot_task = Some(snapshot);
                started.await.expect("snapshot is running");
                let tasks = if transfer {
                    let tasks = refresher_mut.take_background_tasks();
                    assert_eq!(tasks.len(), 2, "refresh and snapshot workers");
                    assert!(tasks.iter().any(|task| task.id() == snapshot_id));
                    assert!(refresher_mut.take_background_tasks().is_empty());
                    tasks
                } else {
                    Vec::new()
                };
                drop(refresher);
                if transfer {
                    let (reply, alive) = tokio::sync::oneshot::channel();
                    ping.send(reply)
                        .expect("transferred snapshot remains owned");
                    alive.await.expect("snapshot survives refresher drop");
                    for task in tasks {
                        let is_snapshot = task.id() == snapshot_id;
                        task.abort();
                        let result = task.await;
                        if is_snapshot {
                            assert!(result.expect_err("aborted snapshot").is_cancelled());
                        }
                    }
                }
                assert!(cancelled.await.is_err(), "snapshot future is destroyed");
                if let Some(task) = outer {
                    task.abort();
                    let _ = task.await;
                }
            }
        })
        .await
        .expect("snapshot ownership must settle");
    }

    /// A source that holds its scan open until the test lets it through, and
    /// reports when a scan has entered.
    ///
    /// A refresh over a `MemTable` finishes inside one scheduler pass, so a
    /// waiter taken "while it runs" is really taken after it: the interleaving
    /// #13544 needs cannot be produced by timing alone. Gating the scan makes
    /// the refresh provably in flight instead.
    #[derive(Debug)]
    struct GatedSource {
        inner: Arc<dyn TableProvider>,
        /// Set once, to release every waiting scan.
        open: watch::Sender<bool>,
        /// Scans entered so far, so the test can await one rather than spin.
        entered: watch::Sender<u32>,
    }

    #[async_trait]
    impl TableProvider for GatedSource {
        fn schema(&self) -> SchemaRef {
            self.inner.schema()
        }

        fn table_type(&self) -> TableType {
            self.inner.table_type()
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&[usize]>,
            filters: &[datafusion_expr::Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            self.entered.send_modify(|n| *n = n.saturating_add(1));
            let mut open = self.open.subscribe();
            while !*open.borrow_and_update() {
                if open.changed().await.is_err() {
                    break;
                }
            }
            self.inner.scan(state, projection, filters, limit).await
        }
    }

    /// Where the first load of a [`FailingSource`] fails.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum LoadFails {
        Never,
        /// The source cannot be read.
        Acquiring,
        /// The source fails after its first rows, as they are written.
        Writing,
    }

    #[derive(Debug)]
    struct FailingSource {
        schema: SchemaRef,
        fails: LoadFails,
    }

    impl datafusion::physical_plan::streaming::PartitionStream for FailingSource {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(
            &self,
            _ctx: Arc<datafusion::execution::TaskContext>,
        ) -> datafusion::execution::SendableRecordBatchStream {
            let rows = RecordBatch::try_new(
                Arc::clone(&self.schema),
                vec![Arc::new(StringArray::from(vec!["1970-01-01"]))],
            )
            .expect("source batch builds");
            let mut items = vec![Ok(rows)];
            if self.fails == LoadFails::Writing {
                items.push(Err(datafusion::error::DataFusionError::Execution(
                    "the source went away".to_string(),
                )));
            }
            Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    futures::stream::iter(items),
                ),
            )
        }
    }

    #[async_trait]
    impl TableProvider for FailingSource {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&[usize]>,
            filters: &[datafusion_expr::Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            if self.fails == LoadFails::Acquiring {
                return Err(datafusion::error::DataFusionError::Execution(
                    "the source refused the read".to_string(),
                ));
            }
            datafusion::catalog::streaming::StreamingTable::try_new(
                Arc::clone(&self.schema),
                vec![Arc::new(Self {
                    schema: Arc::clone(&self.schema),
                    fails: self.fails,
                })],
            )?
            .scan(state, projection, filters, limit)
            .await
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Waiters {
        Unanswered,
        Answered,
        ToldItFailed,
    }

    /// What a first load left behind.
    #[derive(Debug, PartialEq, Eq)]
    struct FirstLoad {
        initial_load_completed: bool,
        checkpoints: usize,
        waiters: Waiters,
        dataset_error: bool,
        stored_rows: usize,
    }

    /// Runs a first load that the runtime's shutdown overtakes, if `shutdown`.
    async fn first_load(fails: LoadFails, shutdown: bool) -> FirstLoad {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "time_in_string",
            DataType::Utf8,
            false,
        )]));
        let open = watch::Sender::new(false);
        let entered = watch::Sender::new(0);
        let mut entered_rx = entered.subscribe();
        let source = GatedSource {
            inner: Arc::new(FailingSource {
                schema: Arc::clone(&schema),
                fails,
            }),
            open: open.clone(),
            entered,
        };
        let accelerator =
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("accelerator table builds"))
                as Arc<dyn TableProvider>;
        let checkpointer = Arc::new(MockCheckpointer {
            exists_value: false,
            last_checkpoint_time: None,
            stored_refresh_sql: None,
            checkpoints: 0.into(),
        });
        let status = status::RuntimeStatus::new();
        let dataset = TableReference::bare("first_load");
        let completion = RefreshCompletion::new();
        let mut refresher = Refresher::new(
            Arc::clone(&status),
            dataset.clone(),
            Arc::new(FederatedTable::new_unchecked(Arc::new(source))),
            None,
            Arc::new(RwLock::new(
                Refresh::new(RefreshMode::Full).with_retry(false, None),
            )),
            Arc::clone(&accelerator),
            None,
            None,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        );
        refresher.with_refresh_completion(completion.clone());
        refresher.checkpointer(Some(Arc::clone(&checkpointer) as _));
        let (_trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
        let _refresh = refresher
            .start(AccelerationRefreshMode::Full(receiver))
            .await
            .expect("refresh task starts");
        timeout(
            Duration::from_secs(30),
            entered_rx.wait_for(|scans| *scans > 0),
        )
        .await
        .expect("the first load reads the source")
        .expect("the source outlives the scan");
        if shutdown {
            status.mark_shutdown();
        }
        open.send_replace(true);
        // The clock is paused, so this returns once the load has settled.
        tokio::time::sleep(Duration::from_secs(60)).await;

        let stored_rows = SessionContext::new()
            .read_table(accelerator)
            .expect("the acceleration reads")
            .count()
            .await
            .expect("the acceleration counts");
        FirstLoad {
            initial_load_completed: refresher.initial_load_completed(),
            checkpoints: checkpointer.checkpoints.load(Ordering::SeqCst),
            waiters: match (completion.has_recorded(), completion.has_terminal_failure()) {
                (false, false) => Waiters::Unanswered,
                (true, false) => Waiters::Answered,
                (false, true) => Waiters::ToldItFailed,
                (true, true) => panic!("a load both completed and failed"),
            },
            dataset_error: status
                .get_dataset_status(&dataset)
                .is_some_and(|status| status.is_error()),
            stored_rows,
        }
    }

    /// A first load that fails while the runtime shuts down did not complete. If it
    /// were checkpointed, the next start would serve the empty table as loaded.
    #[tokio::test(start_paused = true)]
    async fn a_first_load_that_fails_during_shutdown_is_not_complete() {
        for fails in [LoadFails::Acquiring, LoadFails::Writing] {
            assert_eq!(
                first_load(fails, true).await,
                FirstLoad {
                    initial_load_completed: false,
                    checkpoints: 0,
                    waiters: Waiters::Unanswered,
                    // A failed write sets the status whether or not the runtime is
                    // shutting down.
                    dataset_error: fails == LoadFails::Writing,
                    stored_rows: 0,
                },
                "{fails:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_load_that_fails_while_running_is_reported() {
        for fails in [LoadFails::Acquiring, LoadFails::Writing] {
            assert_eq!(
                first_load(fails, false).await,
                FirstLoad {
                    initial_load_completed: false,
                    checkpoints: 0,
                    waiters: Waiters::ToldItFailed,
                    dataset_error: true,
                    stored_rows: 0,
                },
                "{fails:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_load_that_lands_during_shutdown_is_complete() {
        for shutdown in [true, false] {
            assert_eq!(
                first_load(LoadFails::Never, shutdown).await,
                FirstLoad {
                    initial_load_completed: true,
                    checkpoints: 1,
                    waiters: Waiters::Answered,
                    dataset_error: false,
                    stored_rows: 1,
                },
                "shutdown: {shutdown}"
            );
        }
    }

    /// Regression test for #13544. A refresh that was already running when a
    /// waiter was taken must not answer it: on the partition-assignment path
    /// that completion acked `PartitionsLoaded` for partitions the refresh
    /// carrying their filters had not yet loaded, so the scheduler routed
    /// queries to an executor that answered them incompletely.
    ///
    /// Both halves are asserted from one refresher, because the property is a
    /// pair: the in-flight refresh must not answer, and the next one must.
    #[tokio::test]
    async fn test_a_refresh_already_running_does_not_answer_a_later_waiter() {
        // Held, not used: dropping the refresher aborts the task running the
        // refreshes this test drives.
        let (_refresher, refresh_completion, trigger, open, entered, refresh_handle) =
            started_gated_refresher().await;

        // A full refresher with no checkpoint schedules a startup refresh, which
        // races a trigger sent now. Let it finish with the gate open first, so
        // the refresh the gate holds below is the one this test triggers, and
        // its id is issued before the waiters are taken.
        open.send_replace(true);
        assert_eq!(
            timeout(Duration::from_secs(5), refresh_completion.any().wait())
                .await
                .expect("the startup refresh completes"),
            crate::accelerated::refresh_completion::RefreshCompletionOutcome::Answered,
            "the startup refresh succeeds"
        );
        open.send_replace(false);
        let settled = refresh_completion.completed_requests();
        assert_eq!(
            refresh_completion.issued_requests(),
            settled,
            "no refresh may be pending once the startup refresh has completed"
        );

        // Taken before the trigger, so it is answered by the triggered refresh
        // itself: how the test knows that refresh finished without polling.
        let first_done = refresh_completion.next();

        // Trigger the first refresh and wait until it is inside the source scan,
        // where the gate holds it. It cannot complete from here.
        let mut entered_rx = entered.subscribe();
        trigger.send(None).await.expect("trigger is accepted");
        timeout(Duration::from_secs(5), entered_rx.changed())
            .await
            .expect("the first refresh reaches the source")
            .expect("the source outlives the scan");

        // Independent waiters, both taken with that refresh in flight: one to
        // prove it does not answer them, one left for the refresh triggered
        // afterwards.
        let in_flight_waiter = refresh_completion.next();
        let next_request_waiter = refresh_completion.next();
        assert_eq!(
            (
                refresh_completion.issued_requests(),
                refresh_completion.completed_requests()
            ),
            (settled + 1, settled),
            "the held refresh must be the triggered one, numbered before its waiters were taken and not yet complete"
        );

        open.send_replace(true);
        assert_eq!(
            timeout(Duration::from_secs(5), first_done.wait())
                .await
                .expect("the released refresh completes"),
            crate::accelerated::refresh_completion::RefreshCompletionOutcome::Answered,
            "the released refresh succeeds"
        );

        let _ = timeout(Duration::from_millis(500), in_flight_waiter.wait())
            .await
            .expect_err("a refresh already running when the waiter was taken must not answer it");

        trigger.send(None).await.expect("trigger is accepted");
        assert_eq!(
            timeout(Duration::from_secs(5), next_request_waiter.wait())
                .await
                .expect("the refresh requested after the waiter must answer it"),
            crate::accelerated::refresh_completion::RefreshCompletionOutcome::Answered,
            "the refresh requested after the waiter succeeds"
        );

        drop(refresh_handle);
    }

    /// `started_full_refresher` over a source whose scan the test controls.
    /// Returns the gate and the scan counter alongside the usual handles.
    async fn started_gated_refresher() -> (
        Arc<Refresher>,
        RefreshCompletion,
        mpsc::Sender<Option<RefreshOverrides>>,
        watch::Sender<bool>,
        watch::Sender<u32>,
        Option<tokio::task::JoinHandle<()>>,
    ) {
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "time_in_string",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["1970-01-01"]))],
        )
        .expect("source batch builds");
        let open = watch::Sender::new(false);
        let entered = watch::Sender::new(0);
        let source = Arc::new(GatedSource {
            inner: Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                    .expect("source table builds"),
            ),
            open: open.clone(),
            entered: entered.clone(),
        });
        let federated = Arc::new(FederatedTable::new_unchecked(source));
        let accelerator =
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("accelerator table builds"))
                as Arc<dyn TableProvider>;

        let refresh_completion = RefreshCompletion::new();
        let mut refresher = Refresher::new(
            status::RuntimeStatus::new(),
            TableReference::bare("gated"),
            federated,
            Some("mem_table".to_string()),
            Arc::new(RwLock::new(Refresh::new(RefreshMode::Full))),
            accelerator,
            None,
            None,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        );
        refresher.with_refresh_completion(refresh_completion.clone());

        let (trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
        let refresh_handle = refresher
            .start(AccelerationRefreshMode::Full(receiver))
            .await
            .expect("refresh task starts");

        (
            Arc::new(refresher),
            refresh_completion,
            trigger,
            open,
            entered,
            refresh_handle,
        )
    }

    fn results_cache() -> Arc<QueryResultsCacheProvider> {
        Arc::new(
            QueryResultsCacheProvider::try_new(&SQLResultsCacheConfig::default(), Box::new([]))
                .expect("valid results cache"),
        )
    }

    async fn store_warmup_entry(cache: &QueryResultsCacheProvider, table: &str, key: u64) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        cache
            .put_raw_key(
                &cache::key::RawCacheKey::new(key),
                cache::result::query::CachedQueryResult::new_raw(
                    vec![RecordBatch::new_empty(Arc::clone(&schema))],
                    schema,
                    Arc::new(std::collections::HashSet::from([TableReference::bare(
                        table,
                    )])),
                    std::time::Instant::now(),
                    std::time::Instant::now(),
                ),
            )
            .await
            .expect("store warmup entry");
    }

    async fn warmup_entry_present(cache: &QueryResultsCacheProvider, key: u64) -> bool {
        cache.run_pending_tasks().await;
        cache
            .get_raw_key(&cache::key::RawCacheKey::new(key))
            .await
            .expect("read warmup entry")
            .is_some()
    }

    /// Checkpoint-backed Full table whose startup refresh is held in the
    /// source scan, with a results cache attached so invalidation is observable.
    ///
    /// The `Caching` `Arc` must stay alive: the refresher holds only a `Weak`
    /// and skips invalidation when it cannot upgrade.
    async fn started_gated_checkpoint_always_refresher() -> (
        Arc<Refresher>,
        RefreshCompletion,
        watch::Sender<bool>,
        Arc<QueryResultsCacheProvider>,
        Arc<Caching>,
        Option<tokio::task::JoinHandle<()>>,
    ) {
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "time_in_string",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["1970-01-01"]))],
        )
        .expect("source batch builds");
        let open = watch::Sender::new(false);
        let entered = watch::Sender::new(0);
        let source = Arc::new(GatedSource {
            inner: Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                    .expect("source table builds"),
            ),
            open: open.clone(),
            entered: entered.clone(),
        });
        let federated = Arc::new(FederatedTable::new_unchecked(source));
        let accelerator =
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("accelerator table builds"))
                as Arc<dyn TableProvider>;

        let cache = results_cache();
        let caching = Arc::new(Caching::new().with_results_cache(Arc::clone(&cache)));
        let refresh_completion = RefreshCompletion::new();
        let mut refresher = Refresher::new(
            status::RuntimeStatus::new(),
            TableReference::bare("orders"),
            federated,
            Some("mem_table".to_string()),
            Arc::new(RwLock::new(Refresh::new(RefreshMode::Full))),
            accelerator,
            None,
            None,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        );
        refresher.with_refresh_completion(refresh_completion.clone());
        refresher.caching(&Some(Arc::clone(&caching)));
        refresher.checkpointer(Some(MockCheckpointer::new_arc(
            true,
            Some(SystemTime::now()),
        )));
        refresher.refresh_on_startup(RefreshOnStartup::Always);
        refresher.set_initial_load_completed(true);

        let mut entered_rx = entered.subscribe();
        let (_trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
        let refresh_handle = refresher
            .start(AccelerationRefreshMode::Full(receiver))
            .await
            .expect("refresh task starts");
        timeout(Duration::from_secs(5), entered_rx.changed())
            .await
            .expect("Always + checkpoint must start a refresh that reaches the source")
            .expect("the source outlives the scan");

        (
            Arc::new(refresher),
            refresh_completion,
            open,
            cache,
            caching,
            refresh_handle,
        )
    }

    /// Warmup vs checkpoint-backed startup refresh: the reusable
    /// `initial_load_completed` flag is already true, so a poller that waits on
    /// it stores while this process's first refresh is still in flight. The
    /// refresh does not invalidate SQL results, so the warmed entry survives it
    /// and ages out on `item_ttl` like any other entry.
    #[tokio::test]
    async fn checkpoint_ready_flag_lets_warmup_store_before_startup_refresh() {
        const WARMUP_KEY: u64 = 7;
        let (refresher, refresh_completion, open, cache, _caching, refresh_handle) =
            started_gated_checkpoint_always_refresher().await;

        assert!(
            refresher.initial_load_completed(),
            "checkpoint-backed tables publish the reusable flag at construction"
        );
        assert_eq!(
            refresh_completion.completed_requests(),
            0,
            "this process has not completed a refresh yet"
        );

        store_warmup_entry(&cache, "orders", WARMUP_KEY).await;
        assert!(
            warmup_entry_present(&cache, WARMUP_KEY).await,
            "warmup that trusted the reusable flag stored before this refresh finished"
        );

        open.send_replace(true);
        timeout(Duration::from_secs(5), refresh_completion.any().wait())
            .await
            .expect("the gated startup refresh completes after the source opens");

        assert!(
            warmup_entry_present(&cache, WARMUP_KEY).await,
            "a refresh leaves cached SQL results to age out on item_ttl"
        );

        drop(refresh_handle);
    }

    /// The wait warmup uses: a store after the per-process completion reads
    /// the refreshed data and stays cached.
    #[tokio::test]
    async fn warmup_store_after_refresh_completion_survives_startup_refresh() {
        const WARMUP_KEY: u64 = 11;
        let (refresher, refresh_completion, open, cache, _caching, refresh_handle) =
            started_gated_checkpoint_always_refresher().await;

        assert!(
            refresher.initial_load_completed(),
            "the reusable flag is already true for a checkpoint-backed table"
        );
        assert!(
            !refresh_completion.has_recorded(),
            "this process's startup refresh has not finished"
        );

        open.send_replace(true);
        timeout(Duration::from_secs(5), refresh_completion.any().wait())
            .await
            .expect("the gated startup refresh completes after the source opens");
        assert!(
            refresh_completion.has_recorded(),
            "any() and has_recorded must agree after the refresh"
        );

        store_warmup_entry(&cache, "orders", WARMUP_KEY).await;
        assert!(
            warmup_entry_present(&cache, WARMUP_KEY).await,
            "a store after the completion is recorded stays cached"
        );

        drop(refresh_handle);
    }

    /// Full + checkpoint + Auto + no interval schedules no refresh. Warmup
    /// waiting on `any()` must not hang, and a later `next` waiter must still
    /// wait for a manual trigger.
    #[tokio::test]
    async fn disabled_startup_answers_any_without_closing_next() {
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "time_in_string",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["1970-01-01"]))],
        )
        .expect("source batch builds");
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![batch]]).expect("source table builds"),
        )));
        let accelerator =
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("accelerator table builds"))
                as Arc<dyn TableProvider>;

        let refresh_completion = RefreshCompletion::new();
        let mut refresher = Refresher::new(
            status::RuntimeStatus::new(),
            TableReference::bare("orders"),
            federated,
            Some("mem_table".to_string()),
            Arc::new(RwLock::new(Refresh::new(RefreshMode::Full))),
            accelerator,
            None,
            None,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        );
        refresher.with_refresh_completion(refresh_completion.clone());
        refresher.checkpointer(Some(MockCheckpointer::new_arc(
            true,
            Some(SystemTime::now()),
        )));
        refresher.refresh_on_startup(RefreshOnStartup::Auto);
        refresher.set_initial_load_completed(true);

        let (trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
        let refresh_handle = refresher
            .start(AccelerationRefreshMode::Full(receiver))
            .await
            .expect("refresh task starts");

        timeout(Duration::from_secs(2), refresh_completion.any().wait())
            .await
            .expect("Disabled startup must answer any() so warmup cannot hang");
        assert!(
            refresh_completion.has_recorded(),
            "record_untriggered must satisfy the initial-load poll"
        );

        let next = refresh_completion.next();
        let _ = timeout(Duration::from_millis(200), next.wait())
            .await
            .expect_err("a later next() waiter must still wait for a manual trigger");

        let next = refresh_completion.next();
        trigger
            .send(None)
            .await
            .expect("manual trigger is accepted");
        timeout(Duration::from_secs(5), next.wait())
            .await
            .expect("a manual trigger after Disabled startup must still answer next()");

        drop(refresh_handle);
    }

    /// Poll `initial_load_completed` rather than sleeping, so the refresh is
    /// known to have finished before the wait below is entered.
    async fn await_initial_load(refresher: &Refresher) {
        timeout(Duration::from_secs(5), async {
            while !refresher.initial_load_completed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the triggered refresh completes");
    }

    /// Regression test for #13086. A caller asking about the initial load after
    /// it has already finished — the shape every registration path has, since
    /// the refresh starts inside the table build — must be told it finished.
    /// An edge-triggered signal has nothing left to report by then, so the
    /// caller waits for a refresh that already happened.
    #[tokio::test]
    async fn test_completion_taken_after_the_refresh_still_reports_it() {
        let (refresher, refresh_completion, trigger, refresh_handle) =
            started_full_refresher(status::RuntimeStatus::new()).await;

        trigger.send(None).await.expect("trigger is accepted");
        await_initial_load(&refresher).await;

        timeout(Duration::from_secs(5), refresh_completion.any().wait())
            .await
            .expect("a refresh that already completed must satisfy a waiter taken afterwards");

        drop(refresh_handle);
    }

    /// Regression test for #13086. A caller that triggers a refresh takes its
    /// waiter first and awaits it after the trigger returns; the refresh may
    /// finish inside that window, and the waiter must still resolve.
    #[tokio::test]
    async fn test_completion_taken_before_a_trigger_survives_the_window() {
        let (refresher, refresh_completion, trigger, refresh_handle) =
            started_full_refresher(status::RuntimeStatus::new()).await;

        let waiter = refresh_completion.next();
        trigger.send(None).await.expect("trigger is accepted");
        await_initial_load(&refresher).await;

        timeout(Duration::from_secs(5), waiter.wait())
            .await
            .expect("a refresh completing before the wait must still resolve it");

        drop(refresh_handle);
    }

    /// The flag a caller pairs with the completion must already be observable
    /// when the completion is reported, or the pairing reports a load that has
    /// not been published yet.
    #[tokio::test]
    async fn test_initial_load_flag_is_stored_before_the_completion_is_recorded() {
        let (refresher, refresh_completion, trigger, refresh_handle) =
            started_full_refresher(status::RuntimeStatus::new()).await;

        let waiter = refresh_completion.next();
        trigger.send(None).await.expect("trigger is accepted");
        timeout(Duration::from_secs(5), waiter.wait())
            .await
            .expect("the triggered refresh reports its completion");

        assert!(
            refresher.initial_load_completed(),
            "a caller woken by the completion must observe the initial load as done"
        );

        drop(refresh_handle);
    }

    /// Records the dataset's status each time the startup rebuild writes through it.
    #[derive(Debug)]
    struct StatusProbeIndex {
        status: Arc<status::RuntimeStatus>,
        dataset: TableReference,
        seen: parking_lot::Mutex<Vec<Option<status::ComponentStatus>>>,
    }

    #[async_trait]
    impl spice_table::Index for StatusProbeIndex {
        async fn prepare_publish(
            &self,
        ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
            Ok(None)
        }

        fn publication(&self, _window: spice_table::WriteWindow) -> spice_table::IndexPublication {
            spice_table::IndexPublication::AsItWrites
        }
        fn name(&self) -> &'static str {
            "status_probe"
        }

        fn required_columns(&self) -> Vec<String> {
            vec!["time_in_string".to_string()]
        }

        async fn compute_index(
            &self,
            batches: Vec<RecordBatch>,
        ) -> Result<Vec<RecordBatch>, datafusion::error::DataFusionError> {
            self.seen
                .lock()
                .push(self.status.get_dataset_status(&self.dataset));
            Ok(batches)
        }

        fn requires_rebuild(&self) -> bool {
            true
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    /// An existing acceleration's initial status is reported only once its search indexes are
    /// rebuilt: reported earlier, `/v1/ready` answers while the rebuild still runs and before
    /// the dataset is registered, so every query against it fails (#14618).
    #[tokio::test]
    async fn the_initial_status_is_reported_only_after_the_index_rebuild() {
        let status = status::RuntimeStatus::new();
        let dataset = TableReference::bare("docs");
        status.update_dataset(&dataset, status::ComponentStatus::Refreshing);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "time_in_string",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["1970-01-01"]))],
        )
        .expect("data should be created");
        let probe = Arc::new(StatusProbeIndex {
            status: Arc::clone(&status),
            dataset: dataset.clone(),
            seen: parking_lot::Mutex::new(Vec::new()),
        });
        let accelerator = spice_table::SpiceTable::over(
            Arc::new(spice_table::IndexLayer::with_indexes(vec![
                Arc::clone(&probe) as Arc<dyn spice_table::Index + Send + Sync>,
            ])),
            Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                    .expect("mem table should be created"),
            ),
        );
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::new(
            MemTable::try_new(schema, vec![]).expect("mem table should be created"),
        )));

        let mut refresher = Refresher::new(
            Arc::clone(&status),
            dataset.clone(),
            federated,
            Some("mem_table".to_string()),
            Arc::new(RwLock::new(Refresh::new(RefreshMode::Full))),
            accelerator,
            None,
            None,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        );
        refresher.set_initial_status(Some(status::ComponentStatus::Ready));
        refresher
            .start(AccelerationRefreshMode::Disabled)
            .await
            .expect("the refresher starts");

        assert_eq!(
            *probe.seen.lock(),
            vec![Some(status::ComponentStatus::Refreshing)],
            "the dataset must not be reported ready while its index is still being rebuilt"
        );
        assert_eq!(
            status.get_dataset_status(&dataset),
            Some(status::ComponentStatus::Ready),
            "once rebuilt, the existing acceleration reports its initial status"
        );
    }

    /// Follows the committed acceleration, and holds the end of its replay
    /// until released, saying when the replay has reached it.
    #[derive(Debug)]
    struct HeldReplayIndex {
        finalizing: watch::Sender<bool>,
        release: watch::Sender<bool>,
    }

    #[async_trait]
    impl spice_table::Index for HeldReplayIndex {
        async fn prepare_publish(
            &self,
        ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
            Ok(None)
        }

        fn publication(&self, _window: spice_table::WriteWindow) -> spice_table::IndexPublication {
            spice_table::IndexPublication::AsItWrites
        }

        fn name(&self) -> &'static str {
            "held_replay"
        }

        fn required_columns(&self) -> Vec<String> {
            vec!["time_in_string".to_string()]
        }

        async fn compute_index(
            &self,
            batches: Vec<RecordBatch>,
        ) -> Result<Vec<RecordBatch>, datafusion::error::DataFusionError> {
            Ok(batches)
        }

        async fn on_write_complete(&self) -> Result<(), datafusion::error::DataFusionError> {
            self.finalizing.send_replace(true);
            self.release
                .subscribe()
                .wait_for(|released| *released)
                .await
                .map(drop)
                .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))
        }

        fn follows_committed_accelerator(&self) -> bool {
            true
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    /// A replica's replay of its search index keeps the results read through a
    /// search function over the dataset out of the results cache for as long as
    /// it runs, and records a change as it ends: until then the index answers
    /// from before the version the table shows.
    #[tokio::test]
    async fn a_replicas_index_replay_holds_the_results_cache_until_it_ends() {
        let dataset = TableReference::bare("notes");
        let schema = Arc::new(Schema::new(vec![Field::new(
            "time_in_string",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["1970-01-01"]))],
        )
        .expect("data should be created");
        let finalizing = watch::Sender::new(false);
        let release = watch::Sender::new(false);
        let accelerator = spice_table::SpiceTable::over(
            Arc::new(spice_table::IndexLayer::with_indexes(vec![
                Arc::new(HeldReplayIndex {
                    finalizing: finalizing.clone(),
                    release: release.clone(),
                }) as Arc<dyn spice_table::Index + Send + Sync>,
            ])),
            Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                    .expect("mem table should be created"),
            ),
        );
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::new(
            MemTable::try_new(schema, vec![]).expect("mem table should be created"),
        )));
        let cache = results_cache();
        let caching = Arc::new(Caching::new().with_results_cache(Arc::clone(&cache)));
        let mut refresher = Refresher::new(
            status::RuntimeStatus::new(),
            dataset.clone(),
            federated,
            Some("mem_table".to_string()),
            Arc::new(RwLock::new(Refresh::new(RefreshMode::Full))),
            accelerator,
            None,
            None,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        );
        refresher.caching(&Some(Arc::clone(&caching)));
        let refresher = Arc::new(refresher);

        let read = std::collections::HashSet::from([cache::search_function_dependency(&dataset)]);
        let before = std::time::Instant::now();
        let an_hour_on = before + Duration::from_secs(3_600);
        assert!(!cache.tables_changed_since(&read, before));

        let mut reached = finalizing.subscribe();
        let replay = tokio::spawn({
            let refresher = Arc::clone(&refresher);
            async move { refresher.replace_sidecar_indexes_from_accelerator().await }
        });
        timeout(
            Duration::from_secs(30),
            reached.wait_for(|reached| *reached),
        )
        .await
        .expect("the replay reaches the end of the index's window")
        .expect("the index outlives the replay");
        assert!(
            cache.tables_changed_since(&read, an_hour_on),
            "while the replay runs, a result read through the index is neither served nor kept, whenever its read began"
        );
        let during = std::time::Instant::now();

        release.send_replace(true);
        timeout(Duration::from_secs(30), replay)
            .await
            .expect("the replay ends once the index is released")
            .expect("the replay does not panic")
            .expect("the replay succeeds");
        assert!(
            cache.tables_changed_since(&read, during),
            "a result whose read began while the replay ran is not kept after it"
        );
        assert!(
            !cache.tables_changed_since(&read, an_hour_on),
            "the replay's hold on the cache ends with it"
        );
    }

    async fn setup_and_test(
        status: Arc<status::RuntimeStatus>,
        dataset: &TableReference,
        source_data: Vec<&str>,
        existing_data: Vec<&str>,
        expected_size: usize,
    ) {
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "time_in_string",
            DataType::Utf8,
            false,
        )]));
        let arr = StringArray::from(source_data);

        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
            .expect("data should be created");

        let mem_table = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                .expect("mem table should be created"),
        );
        let federated = Arc::new(FederatedTable::new_unchecked(mem_table));

        let arr = StringArray::from(existing_data);

        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
            .expect("data should be created");

        let accelerator = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;

        let refresh = Refresh::new(RefreshMode::Full);

        let refresh_completion = RefreshCompletion::new();
        let mut refresher = Refresher::new(
            status,
            dataset.clone(),
            federated,
            Some("mem_table".to_string()),
            Arc::new(RwLock::new(refresh)),
            Arc::clone(&accelerator),
            None,
            None,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        );

        refresher.with_refresh_completion(refresh_completion.clone());
        let (trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
        let acceleration_refresh_mode = AccelerationRefreshMode::Full(receiver);
        let refresh_handle = refresher
            .start(acceleration_refresh_mode)
            .await
            .expect("Should start refresh task");

        trigger
            .send(None)
            .await
            .expect("trigger sent correctly to refresh");

        timeout(Duration::from_secs(2), refresh_completion.any().wait())
            .await
            .expect("finish before the timeout");

        let ctx = SessionContext::new();
        let state = ctx.state();

        let plan = accelerator
            .scan(&state, None, &[], None)
            .await
            .expect("Scan plan can be constructed");

        let result = collect(plan, ctx.task_ctx())
            .await
            .expect("Query successful");

        assert_eq!(expected_size, result.first().expect("result").num_rows());

        drop(refresh_handle);
    }

    #[tokio::test]
    async fn test_refresh_full() {
        let status = status::RuntimeStatus::new();
        setup_and_test(
            Arc::clone(&status),
            &TableReference::bare("test"),
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            vec![],
            3,
        )
        .await;
        setup_and_test(
            Arc::clone(&status),
            &TableReference::bare("test"),
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            vec![
                "1970-01-01",
                "2012-12-01T11:11:11Z",
                "2012-12-01T11:11:12Z",
                "2012-12-01T11:11:15Z",
            ],
            3,
        )
        .await;
        setup_and_test(
            Arc::clone(&status),
            &TableReference::bare("test"),
            vec![],
            vec![
                "1970-01-01",
                "2012-12-01T11:11:11Z",
                "2012-12-01T11:11:12Z",
                "2012-12-01T11:11:15Z",
            ],
            0,
        )
        .await;
    }

    #[tokio::test]
    async fn test_refresh_status_change_to_ready() {
        /// `dataset_load_state` is labelled by dataset and the meter provider is
        /// global, so the family holds one series per dataset any concurrently
        /// running test has registered. Select the series by its `dataset`
        /// label — reading the first one makes this assertion depend on which
        /// other tests happen to be in flight. The label value must also be
        /// unique to this test: every test's `RuntimeStatus` records into the
        /// same series for a given name, so a sibling refreshing a dataset
        /// called `test` overwrites this one's `Ready` (regression test for
        /// #13708).
        async fn wait_until_ready_status(
            registry: &prometheus::Registry,
            dataset: &str,
            desired: status::ComponentStatus,
            max_attempts: usize,
            delay: Duration,
        ) -> bool {
            for _attempt in 0..max_attempts {
                let Ok(desired_discriminant) = u8::try_from(desired.discriminant()) else {
                    return false;
                };

                let metrics = registry.gather();
                if let Some(family) = metrics.iter().find(|m| {
                    m.name() == "dataset_load_state" && m.get_field_type() == MetricType::GAUGE
                }) && let Some(series) = family.get_metric().iter().find(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == "dataset" && l.value() == dataset)
                }) && let Some(gauge) = series.get_gauge().as_ref()
                    && gauge.value().is_eq(f64::from(desired_discriminant))
                {
                    return true;
                }
                tokio::time::sleep(delay).await;
            }
            false
        }

        let registry = crate::accelerated::refresh_task::test_prometheus_registry().clone();

        let dataset = TableReference::bare("refresh_status_change_to_ready");
        let status = status::RuntimeStatus::new();
        status.update_dataset(&dataset, status::ComponentStatus::Refreshing);

        setup_and_test(
            Arc::clone(&status),
            &dataset,
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            vec![],
            3,
        )
        .await;

        // Use more attempts with shorter delays for better test performance
        assert!(
            wait_until_ready_status(
                &registry,
                dataset.table(),
                status::ComponentStatus::Ready,
                60,
                Duration::from_millis(50)
            )
            .await,
            "Status did not change to Ready within timeout"
        );

        status.update_dataset(&dataset, status::ComponentStatus::Refreshing);

        setup_and_test(Arc::clone(&status), &dataset, vec![], vec![], 0).await;

        assert!(
            wait_until_ready_status(
                &registry,
                dataset.table(),
                status::ComponentStatus::Ready,
                60,
                Duration::from_millis(50)
            )
            .await,
            "Status did not change to Ready within timeout"
        );
    }

    #[tokio::test]
    async fn test_refresh_append_batch_for_iso8601() {
        async fn test(
            source_data: Vec<&str>,
            existing_data: Vec<&str>,
            expected_size: usize,
            message: &str,
        ) {
            let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
                "time_in_string",
                DataType::Utf8,
                false,
            )]));
            let arr = StringArray::from(source_data);

            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                .expect("data should be created");

            let mem_table = Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                    .expect("mem table should be created"),
            );
            let federated = Arc::new(FederatedTable::new_unchecked(mem_table));

            let arr = StringArray::from(existing_data);

            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                .expect("data should be created");

            let accelerator = Arc::new(
                MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
            ) as Arc<dyn TableProvider>;

            let refresh = Refresh::new(RefreshMode::Append)
                .time_column("time_in_string".to_string())
                .time_format(TimeFormat::ISO8601);

            let refresh_completion = RefreshCompletion::new();
            let mut refresher = Refresher::new(
                status::RuntimeStatus::new(),
                TableReference::bare("test"),
                federated,
                Some("mem_table".to_string()),
                Arc::new(RwLock::new(refresh)),
                Arc::clone(&accelerator),
                None,
                None,
                Handle::current(),
                Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
            );

            refresher.with_refresh_completion(refresh_completion.clone());
            let (trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
            let acceleration_refresh_mode = AccelerationRefreshMode::Append(receiver);
            let refresh_handle = refresher
                .start(acceleration_refresh_mode)
                .await
                .expect("Should start refresh task");

            trigger
                .send(None)
                .await
                .expect("trigger sent correctly to refresh");

            timeout(Duration::from_secs(2), refresh_completion.any().wait())
                .await
                .expect("finish before the timeout");

            let ctx = SessionContext::new();
            let state = ctx.state();

            let plan = accelerator
                .scan(&state, None, &[], None)
                .await
                .expect("Scan plan can be constructed");

            let result = collect(plan, ctx.task_ctx())
                .await
                .expect("Query successful");

            assert_eq!(
                expected_size,
                result.into_iter().map(|f| f.num_rows()).sum::<usize>(),
                "{message}"
            );

            drop(refresh_handle);
        }

        test(
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            vec![],
            3,
            "should insert all data into empty accelerator",
        )
        .await;
        test(
            vec!["1970-01-01", "2012-12-01T11:11:11Z", "2012-12-01T11:11:12Z"],
            vec![
                "1970-01-01",
                "2012-12-01T11:11:11Z",
                "2012-12-01T11:11:12Z",
                "2012-12-01T11:11:15Z",
            ],
            4,
            "should not insert any stale data and keep original size",
        )
        .await;
        test(
            vec![],
            vec![
                "1970-01-01",
                "2012-12-01T11:11:11Z",
                "2012-12-01T11:11:12Z",
                "2012-12-01T11:11:15Z",
            ],
            4,
            "should keep original data of accelerator when no new data is found",
        )
        .await;
        test(
            vec!["2012-12-01T11:11:16Z", "2012-12-01T11:11:17Z"],
            vec![
                "1970-01-01",
                "2012-12-01T11:11:11Z",
                "2012-12-01T11:11:12Z",
                "2012-12-01T11:11:15Z",
            ],
            6,
            "should apply new data onto existing data",
        )
        .await;

        // The source holds `11:11:15Z` twice against the one copy the accelerator stored, so
        // the multiset subtraction cancels one and appends the other: 4 + 1 = 5. Set
        // subtraction used to drop both and leave 4, which is the defect in #12499 - the
        // second copy is a row the source really does have and the accelerator really is
        // missing. Sibling coverage for the `UnixMillis` case below.
        test(
            vec!["2012-12-01T11:11:15Z", "2012-12-01T11:11:15Z"],
            vec![
                "1970-01-01",
                "2012-12-01T11:11:11Z",
                "2012-12-01T11:11:12Z",
                "2012-12-01T11:11:15Z",
            ],
            5,
            "should apply the incoming copy the accelerator does not already hold",
        )
        .await;
    }

    #[tokio::test]
    async fn test_refresh_append_batch_for_native_timestamp_with_iso8601_time_format() {
        async fn test(
            source_data: Vec<i64>,
            existing_data: Vec<i64>,
            expected_timestamps: Vec<i64>,
            message: &str,
        ) {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Second, None),
                false,
            )]));
            let arr = TimestampSecondArray::from(source_data);

            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                .expect("data should be created");

            let mem_table = Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                    .expect("mem table should be created"),
            );
            let federated = Arc::new(FederatedTable::new_unchecked(mem_table));

            let arr = TimestampSecondArray::from(existing_data);

            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                .expect("data should be created");

            let accelerator = Arc::new(
                MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
            ) as Arc<dyn TableProvider>;

            let refresh = Refresh::new(RefreshMode::Append)
                .time_column("ts".to_string())
                .time_format(TimeFormat::ISO8601);

            let refresh_completion = RefreshCompletion::new();
            let mut refresher = Refresher::new(
                status::RuntimeStatus::new(),
                TableReference::bare("test"),
                federated,
                Some("mem_table".to_string()),
                Arc::new(RwLock::new(refresh)),
                Arc::clone(&accelerator),
                None,
                None,
                Handle::current(),
                Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
            );

            refresher.with_refresh_completion(refresh_completion.clone());
            let (trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
            let acceleration_refresh_mode = AccelerationRefreshMode::Append(receiver);
            let refresh_handle = refresher
                .start(acceleration_refresh_mode)
                .await
                .expect("Should start refresh task");

            trigger
                .send(None)
                .await
                .expect("trigger sent correctly to refresh");

            timeout(Duration::from_secs(2), refresh_completion.any().wait())
                .await
                .expect("finish before the timeout");

            let ctx = SessionContext::new();
            let state = ctx.state();

            let plan = accelerator
                .scan(&state, None, &[], None)
                .await
                .expect("Scan plan can be constructed");

            let result = collect(plan, ctx.task_ctx())
                .await
                .expect("Query successful");

            let mut actual = Vec::new();
            for batch in &result {
                let array = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .expect("ts column is Timestamp(s)");
                actual.extend(array.values().iter().copied());
            }
            let mut expected = expected_timestamps;
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected, "{message}");

            drop(refresh_handle);
        }

        // 1970-01-01, 2012-12-01T11:11:11Z, 2012-12-01T11:11:12Z
        test(
            vec![0, 1_354_360_271, 1_354_360_272],
            vec![],
            vec![0, 1_354_360_271, 1_354_360_272],
            "should insert all data into empty accelerator",
        )
        .await;
        test(
            vec![0, 1_354_360_271, 1_354_360_272],
            vec![0, 1_354_360_271, 1_354_360_272, 1_354_360_275],
            vec![0, 1_354_360_271, 1_354_360_272, 1_354_360_275],
            "should not insert any stale data and keep original size",
        )
        .await;
        test(
            vec![1_354_360_276, 1_354_360_277],
            vec![0, 1_354_360_271, 1_354_360_272, 1_354_360_275],
            vec![
                0,
                1_354_360_271,
                1_354_360_272,
                1_354_360_275,
                1_354_360_276,
                1_354_360_277,
            ],
            "should apply new data onto existing data",
        )
        .await;
    }

    #[tokio::test]
    async fn test_refresh_append_batch_for_timestamp() {
        async fn test(
            source_data: Vec<u64>,
            existing_data: Vec<u64>,
            expected_size: usize,
            time_format: Option<TimeFormat>,
            append_overlap: Option<Duration>,
            message: &str,
        ) {
            let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
                "time",
                DataType::UInt64,
                false,
            )]));
            let arr = UInt64Array::from(source_data);

            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                .expect("data should be created");

            let mem_table = Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                    .expect("mem table should be created"),
            );
            let federated = Arc::new(FederatedTable::new_unchecked(mem_table));

            let arr = UInt64Array::from(existing_data);

            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                .expect("data should be created");

            let accelerator = Arc::new(
                MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
            ) as Arc<dyn TableProvider>;

            let mut refresh = Refresh::new(RefreshMode::Append).time_column("time".to_string());

            if let Some(time_format) = time_format {
                refresh = refresh.time_format(time_format);
            }

            if let Some(append_overlap) = append_overlap {
                refresh = refresh.append_overlap(append_overlap);
            }

            let refresh_completion = RefreshCompletion::new();
            let mut refresher = Refresher::new(
                status::RuntimeStatus::new(),
                TableReference::bare("test"),
                federated,
                Some("mem_table".to_string()),
                Arc::new(RwLock::new(refresh)),
                Arc::clone(&accelerator),
                None,
                None,
                Handle::current(),
                Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
            );

            refresher.with_refresh_completion(refresh_completion.clone());
            let (trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
            let acceleration_refresh_mode = AccelerationRefreshMode::Append(receiver);
            let refresh_handle = refresher
                .start(acceleration_refresh_mode)
                .await
                .expect("Should start refresh task");

            trigger
                .send(None)
                .await
                .expect("trigger sent correctly to refresh");

            timeout(Duration::from_secs(2), refresh_completion.any().wait())
                .await
                .expect("finish before the timeout");

            let ctx = SessionContext::new();
            let state = ctx.state();

            let plan = accelerator
                .scan(&state, None, &[], None)
                .await
                .expect("Scan plan can be constructed");

            let result = collect(plan, ctx.task_ctx())
                .await
                .expect("Query successful");

            assert_eq!(
                expected_size,
                result.into_iter().map(|f| f.num_rows()).sum::<usize>(),
                "{message}"
            );

            drop(refresh_handle);
        }

        test(
            vec![1, 2, 3],
            vec![],
            3,
            Some(TimeFormat::UnixSeconds),
            None,
            "should insert all data into empty accelerator",
        )
        .await;
        test(
            vec![1, 2, 3],
            vec![2, 3, 4, 5],
            4,
            Some(TimeFormat::UnixSeconds),
            None,
            "should not insert any stale data and keep original size",
        )
        .await;
        test(
            vec![],
            vec![1, 2, 3, 4],
            4,
            Some(TimeFormat::UnixSeconds),
            None,
            "should keep original data of accelerator when no new data is found",
        )
        .await;
        test(
            vec![5, 6],
            vec![1, 2, 3, 4],
            6,
            Some(TimeFormat::UnixSeconds),
            None,
            "should apply new data onto existing data",
        )
        .await;

        // Known limitation, doesn't dedup
        test(
            vec![4, 4],
            vec![1, 2, 3, 4],
            4,
            Some(TimeFormat::UnixSeconds),
            None,
            "should not apply same timestamp data",
        )
        .await;

        test(
            vec![4, 5, 6, 7, 8, 9, 10],
            vec![1, 2, 3, 9],
            10,
            Some(TimeFormat::UnixSeconds),
            Some(Duration::from_secs(10)),
            "should apply late arrival and new data onto existing data",
        )
        .await;

        test(
            vec![4, 5, 6, 7, 8, 9, 10],
            vec![1, 2, 3, 9],
            7, // 1, 2, 3, 7, 8, 9, 10
            Some(TimeFormat::UnixSeconds),
            Some(Duration::from_secs(3)),
            "should apply late arrival within the append overlap period and new data onto existing data",
        )
        .await;

        test(
            vec![4, 5, 6, 7, 8, 9, 10],
            vec![1, 2, 3, 9],
            10, // all the data
            Some(TimeFormat::UnixMillis),
            Some(Duration::from_secs(3)),
            "should fetch all data as 3 seconds is enough to cover all time span in source with millis",
        )
        .await;
    }

    #[tokio::test]
    async fn test_refresh_append_batch_for_timestamp_with_more_complicated_structs() {
        async fn test(
            source_data: Vec<u64>,
            existing_data: Vec<u64>,
            expected_size: usize,
            time_format: Option<TimeFormat>,
            append_overlap: Option<Duration>,
            duplicated_incoming_data: bool,
            message: &str,
        ) {
            let original_schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
                "time",
                DataType::UInt64,
                false,
            )]));
            let arr = UInt64Array::from(source_data);
            let batch =
                RecordBatch::try_new(Arc::clone(&original_schema), vec![Arc::new(arr.clone())])
                    .expect("data should be created");

            let struct_array = StructArray::from(batch);
            let schema = Arc::new(Schema::new(vec![
                arrow::datatypes::Field::new("time", DataType::UInt64, false),
                arrow::datatypes::Field::new(
                    "struct",
                    DataType::Struct(Fields::from(vec![arrow::datatypes::Field::new(
                        "time",
                        DataType::UInt64,
                        false,
                    )])),
                    false,
                ),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(arr), Arc::new(struct_array)],
            )
            .expect("data should be created");

            let mut data = vec![vec![batch.clone()]];
            if duplicated_incoming_data {
                data = vec![vec![batch.clone()], vec![batch]];
            }

            let mem_table = Arc::new(
                MemTable::try_new(Arc::clone(&schema), data).expect("mem table should be created"),
            );
            let federated = Arc::new(FederatedTable::new_unchecked(mem_table));

            let arr = UInt64Array::from(existing_data);
            let batch =
                RecordBatch::try_new(Arc::clone(&original_schema), vec![Arc::new(arr.clone())])
                    .expect("data should be created");
            let struct_array = StructArray::from(batch);
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(arr), Arc::new(struct_array)],
            )
            .expect("data should be created");

            let accelerator = Arc::new(
                MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
            ) as Arc<dyn TableProvider>;

            let mut refresh = Refresh::new(RefreshMode::Append).time_column("time".to_string());

            if let Some(time_format) = time_format {
                refresh = refresh.time_format(time_format);
            }

            if let Some(append_overlap) = append_overlap {
                refresh = refresh.append_overlap(append_overlap);
            }

            let refresh_completion = RefreshCompletion::new();
            let mut refresher = Refresher::new(
                status::RuntimeStatus::new(),
                TableReference::bare("test"),
                federated,
                Some("mem_table".to_string()),
                Arc::new(RwLock::new(refresh)),
                Arc::clone(&accelerator),
                None,
                None,
                Handle::current(),
                Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
            );

            refresher.with_refresh_completion(refresh_completion.clone());
            let (trigger, receiver) = mpsc::channel::<Option<RefreshOverrides>>(1);
            let acceleration_refresh_mode = AccelerationRefreshMode::Append(receiver);
            let refresh_handle = refresher
                .start(acceleration_refresh_mode)
                .await
                .expect("Should start refresh task");
            trigger
                .send(None)
                .await
                .expect("trigger sent correctly to refresh");

            timeout(Duration::from_secs(2), refresh_completion.any().wait())
                .await
                .expect("finish before the timeout");

            let ctx = SessionContext::new();
            let state = ctx.state();

            let plan = accelerator
                .scan(&state, None, &[], None)
                .await
                .expect("Scan plan can be constructed");

            let result = collect(plan, ctx.task_ctx())
                .await
                .expect("Query successful");

            assert_eq!(
                expected_size,
                result.into_iter().map(|f| f.num_rows()).sum::<usize>(),
                "{message}"
            );

            drop(refresh_handle);
        }

        test(
            vec![1, 2, 3],
            vec![],
            3,
            Some(TimeFormat::UnixSeconds),
            None,
            false,
            "should insert all data into empty accelerator",
        )
        .await;
        test(
            vec![1, 2, 3],
            vec![2, 3, 4, 5],
            4,
            Some(TimeFormat::UnixSeconds),
            None,
            false,
            "should not insert any stale data and keep original size",
        )
        .await;
        test(
            vec![],
            vec![1, 2, 3, 4],
            4,
            Some(TimeFormat::UnixSeconds),
            None,
            false,
            "should keep original data of accelerator when no new data is found",
        )
        .await;
        test(
            vec![5, 6],
            vec![1, 2, 3, 4],
            6,
            Some(TimeFormat::UnixSeconds),
            None,
            false,
            "should apply new data onto existing data",
        )
        .await;

        // Known limitation, doesn't dedup
        test(
            vec![4, 4],
            vec![1, 2, 3, 4],
            4,
            Some(TimeFormat::UnixSeconds),
            None,
            false,
            "should not apply same timestamp data",
        )
        .await;

        test(
            vec![4, 5, 6, 7, 8, 9, 10],
            vec![1, 2, 3, 9],
            10,
            Some(TimeFormat::UnixSeconds),
            Some(Duration::from_secs(10)),
            false,
            "should apply late arrival and new data onto existing data",
        )
        .await;

        test(
            vec![4, 5, 6, 7, 8, 9, 10],
            vec![1, 2, 3, 9],
            7, // 1, 2, 3, 7, 8, 9, 10
            Some(TimeFormat::UnixSeconds),
            Some(Duration::from_secs(3)),
            false,
            "should apply late arrival within the append overlap period and new data onto existing data",
        )
        .await;

        test(
            vec![4, 5, 6, 7, 8, 9, 10],
            vec![1, 2, 3, 9],
            10, // all the data
            Some(TimeFormat::UnixMillis),
            Some(Duration::from_secs(3)),
            false,
            "should fetch all data as 3 seconds is enough to cover all time span in source with millis",
        )
        .await;
        // `duplicated_incoming_data` serves the source batch twice, so the source holds two
        // copies of every row in 4..=10 - 14 rows - against the four already stored. Only
        // `9` is stored, and the dedup subtracts the stored rows as a multiset, so it
        // cancels *one* of the two incoming `9`s and the other is appended: 4 + 13 = 17.
        // Regression coverage for #12499.
        test(
            vec![4, 5, 6, 7, 8, 9, 10],
            vec![1, 2, 3, 9],
            17, // all the data, with one of the two incoming `9`s cancelled by the stored one
            Some(TimeFormat::UnixMillis),
            Some(Duration::from_secs(3)),
            true,
            "should fetch all data from all fetched record batches as 3 seconds is enough to cover all time span in source with millis",
        )
        .await;
    }

    #[test]
    fn test_validate_time_column_when_no_time_column() {
        let refresh = Refresh::new(RefreshMode::Full);
        let schema = Arc::new(Schema::empty());
        refresh
            .validate_time_format("dataset_name", &schema)
            .expect("should validate successfully");
    }

    #[test]
    fn test_validate_time_column_when_time_column_not_found() {
        let refresh = Refresh::new(RefreshMode::Append).time_column("time".to_string());

        let schema = Arc::new(Schema::empty());
        assert!(matches!(
            refresh.validate_time_format("test_dataset", &schema),
            Err(Error::NoTimeColumnFound { .. })
        ));
    }

    #[test]
    fn test_validate_time_column_when_iso8601_mismatch() {
        for format in [
            TimeFormat::UnixSeconds,
            TimeFormat::UnixMillis,
            TimeFormat::UnixNanos,
            TimeFormat::Timestamp,
            TimeFormat::Timestamptz,
            TimeFormat::Date,
        ] {
            let refresh = Refresh::new(RefreshMode::Full)
                .time_column("time".to_string())
                .time_format(format);
            let schema = Arc::new(Schema::new(vec![Field::new("time", DataType::Utf8, false)]));
            assert!(matches!(
                refresh.validate_time_format("test_dataset", &schema),
                Err(Error::TimeFormatMismatch { .. })
            ));
        }
    }

    #[test]
    fn test_validate_time_column_when_unix_timestamp_mismatch() {
        for format in [
            TimeFormat::Timestamp,
            TimeFormat::Timestamptz,
            TimeFormat::ISO8601,
            TimeFormat::Date,
        ] {
            let refresh = Refresh::new(RefreshMode::Full)
                .time_column("time".to_string())
                .time_format(format);

            let schema = Arc::new(Schema::new(vec![Field::new(
                "time",
                DataType::Int64,
                false,
            )]));
            assert!(matches!(
                refresh.validate_time_format("test_dataset", &schema),
                Err(Error::TimeFormatMismatch { .. })
            ));
        }
    }

    #[test]
    fn test_validate_time_column_when_timestamp_mismatch() {
        for format in [
            TimeFormat::UnixMillis,
            TimeFormat::UnixSeconds,
            TimeFormat::UnixNanos,
            TimeFormat::Timestamptz,
            TimeFormat::Date,
        ] {
            let refresh = Refresh::new(RefreshMode::Full)
                .time_column("time".to_string())
                .time_format(format);

            let schema = Arc::new(Schema::new(vec![Field::new(
                "time",
                DataType::Timestamp(TimeUnit::Second, None),
                false,
            )]));
            assert!(matches!(
                refresh.validate_time_format("test_dataset", &schema),
                Err(Error::TimeFormatMismatch { .. })
            ));
        }
    }

    #[test]
    fn test_validate_time_column_when_timestamptz_mismatch() {
        for format in [
            TimeFormat::UnixMillis,
            TimeFormat::UnixSeconds,
            TimeFormat::UnixNanos,
            TimeFormat::Timestamp,
            TimeFormat::Date,
        ] {
            let refresh = Refresh::new(RefreshMode::Full)
                .time_column("time".to_string())
                .time_format(format);

            let schema = Arc::new(Schema::new(vec![Field::new(
                "time",
                DataType::Timestamp(TimeUnit::Second, Some("+00:00".into())),
                false,
            )]));
            assert!(matches!(
                refresh.validate_time_format("test_dataset", &schema),
                Err(Error::TimeFormatMismatch { .. })
            ));
        }
    }

    #[test]
    fn test_validate_time_column_when_iso8601_match() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("time".to_string())
            .time_format(TimeFormat::ISO8601);

        let schema = Arc::new(Schema::new(vec![Field::new("time", DataType::Utf8, false)]));
        refresh
            .validate_time_format("dataset_name", &schema)
            .expect("should validate successfully");
    }

    #[test]
    fn test_validate_time_column_when_unix_timestamp_match() {
        for format in [
            TimeFormat::UnixMillis,
            TimeFormat::UnixSeconds,
            TimeFormat::UnixNanos,
        ] {
            let refresh = Refresh::new(RefreshMode::Full)
                .time_column("time".to_string())
                .time_format(format);

            let schema = Arc::new(Schema::new(vec![Field::new(
                "time",
                DataType::Int64,
                false,
            )]));
            refresh
                .validate_time_format("dataset_name", &schema)
                .expect("should validate successfully");
        }
    }

    #[test]
    fn test_validate_time_column_when_timestamp_match() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("time".to_string())
            .time_format(TimeFormat::Timestamp);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Second, None),
            false,
        )]));
        refresh
            .validate_time_format("dataset_name", &schema)
            .expect("should validate successfully");
    }

    #[test]
    fn test_validate_time_column_when_timestamptz_match() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("time".to_string())
            .time_format(TimeFormat::Timestamptz);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Second, Some("+00:00".into())),
            false,
        )]));
        refresh
            .validate_time_format("dataset_name", &schema)
            .expect("should validate successfully");
    }

    #[test]
    fn test_validate_time_column_when_date_match() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("time".to_string())
            .time_format(TimeFormat::Date);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "time",
            DataType::Date32,
            false,
        )]));
        refresh
            .validate_time_format("dataset_name", &schema)
            .expect("should validate successfully");
    }

    #[test]
    fn test_validate_time_column_when_date_mismatch() {
        for format in [
            TimeFormat::UnixMillis,
            TimeFormat::UnixSeconds,
            TimeFormat::UnixNanos,
            TimeFormat::Timestamp,
            TimeFormat::Timestamptz,
        ] {
            let refresh = Refresh::new(RefreshMode::Full)
                .time_column("time".to_string())
                .time_format(format);

            let schema = Arc::new(Schema::new(vec![Field::new(
                "time",
                DataType::Date32,
                false,
            )]));
            assert!(matches!(
                refresh.validate_time_format("test_dataset", &schema),
                Err(Error::TimeFormatMismatch { .. })
            ));
        }
    }

    #[test]
    fn test_validate_time_column_when_iso8601_on_native_timestamp() {
        for data_type in [
            DataType::Timestamp(TimeUnit::Second, None),
            DataType::Timestamp(TimeUnit::Millisecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Timestamp(TimeUnit::Second, Some("+00:00".into())),
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            DataType::Timestamp(TimeUnit::Microsecond, Some("America/Los_Angeles".into())),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        ] {
            let refresh = Refresh::new(RefreshMode::Full)
                .time_column("ts".to_string())
                .time_format(TimeFormat::ISO8601);
            let schema = Arc::new(Schema::new(vec![Field::new("ts", data_type, false)]));
            refresh
                .validate_time_format("events", &schema)
                .expect("iso8601 on a native timestamp must be accepted");
        }
    }

    #[test]
    fn test_validate_time_column_when_iso8601_on_date() {
        for data_type in [DataType::Date32, DataType::Date64] {
            let refresh = Refresh::new(RefreshMode::Full)
                .time_column("ts".to_string())
                .time_format(TimeFormat::ISO8601);
            let schema = Arc::new(Schema::new(vec![Field::new("ts", data_type, false)]));
            refresh
                .validate_time_format("events", &schema)
                .expect("iso8601 on a date column must be accepted");
        }
    }

    #[test]
    fn test_validate_time_column_when_date_on_date64() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("ts".to_string())
            .time_format(TimeFormat::Date);
        let schema = Arc::new(Schema::new(vec![Field::new("ts", DataType::Date64, false)]));
        refresh
            .validate_time_format("events", &schema)
            .expect("date format matches a Date64 column");
    }

    #[test]
    fn test_validate_time_column_unix_seconds_on_utf8_says_how_to_fix() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("ts".to_string())
            .time_format(TimeFormat::UnixSeconds);
        let schema = Arc::new(Schema::new(vec![Field::new("ts", DataType::Utf8, false)]));
        let err = refresh
            .validate_time_format("events", &schema)
            .expect_err("unix_seconds on a string column is incompatible");
        let message = err.to_string();
        assert_eq!(
            message,
            time_format_mismatch_message(
                "events",
                "ts",
                Some(TimeFormat::UnixSeconds),
                &DataType::Utf8,
                TIME_COLUMN_FORMAT_KEYS,
            )
        );
        assert!(
            message.contains("Set `time_format` to `iso8601`"),
            "{message}"
        );
        assert!(message.contains(TIME_FORMAT_DOCS), "{message}");
    }

    #[test]
    fn test_validate_time_column_unix_seconds_on_timestamp_says_how_to_fix() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("ts".to_string())
            .time_format(TimeFormat::UnixSeconds);
        let data_type = DataType::Timestamp(TimeUnit::Second, None);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            data_type.clone(),
            false,
        )]));
        let err = refresh
            .validate_time_format("events", &schema)
            .expect_err("unix_seconds on a timestamp column is incompatible");
        let message = err.to_string();
        assert_eq!(
            message,
            time_format_mismatch_message(
                "events",
                "ts",
                Some(TimeFormat::UnixSeconds),
                &data_type,
                TIME_COLUMN_FORMAT_KEYS,
            )
        );
        assert!(
            message.contains("Set `time_format` to `timestamp`"),
            "{message}"
        );
    }

    #[test]
    fn test_ignored_string_time_format_warning_names_the_dataset_and_fix() {
        let message = ignored_string_time_format_warning(
            "events",
            "ts",
            TimeFormat::ISO8601,
            &DataType::Timestamp(TimeUnit::Second, None),
            TIME_COLUMN_FORMAT_KEYS,
        );
        assert_eq!(
            message,
            "Dataset 'events' ignores `time_format: iso8601` on `time_column` 'ts' because the column is already a timestamp (Timestamp(s)). Remove `time_format` from the dataset configuration. See: https://spiceai.org/docs/reference/spicepod/datasets#time_format"
        );
    }

    #[test]
    fn test_ignored_string_time_format_warning_for_date() {
        let message = ignored_string_time_format_warning(
            "events",
            "day",
            TimeFormat::ISO8601,
            &DataType::Date32,
            TIME_COLUMN_FORMAT_KEYS,
        );
        assert_eq!(
            message,
            "Dataset 'events' ignores `time_format: iso8601` on `time_column` 'day' because the column is already a date (Date32). Set `time_format` to `date`. See: https://spiceai.org/docs/reference/spicepod/datasets#time_format"
        );
    }

    #[test]
    fn test_ignored_string_time_format_warning_for_timestamptz() {
        let data_type = DataType::Timestamp(TimeUnit::Second, Some("+00:00".into()));
        let message = ignored_string_time_format_warning(
            "events",
            "ts",
            TimeFormat::ISO8601,
            &data_type,
            TIME_COLUMN_FORMAT_KEYS,
        );
        assert_eq!(
            message,
            format!(
                "Dataset 'events' ignores `time_format: iso8601` on `time_column` 'ts' because the column is already a timestamp ({data_type}). Set `time_format` to `timestamptz`. See: https://spiceai.org/docs/reference/spicepod/datasets#time_format"
            )
        );
    }

    #[test]
    fn test_ignored_string_time_format_warning_for_partition() {
        let message = ignored_string_time_format_warning(
            "events",
            "day",
            TimeFormat::ISO8601,
            &DataType::Date32,
            TIME_PARTITION_FORMAT_KEYS,
        );
        assert_eq!(
            message,
            "Dataset 'events' ignores `time_partition_format: iso8601` on `time_partition_column` 'day' because the column is already a date (Date32). Set `time_partition_format` to `date`. See: https://spiceai.org/docs/reference/spicepod/datasets#time_format"
        );
    }

    #[test]
    fn test_validate_time_partition_iso8601_on_date_is_accepted() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("ts".to_string())
            .time_format(TimeFormat::ISO8601)
            .time_partition_column("day".to_string())
            .time_partition_format(TimeFormat::ISO8601);
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Utf8, false),
            Field::new("day", DataType::Date32, false),
        ]));
        refresh
            .validate_time_format("events", &schema)
            .expect("iso8601 on a Date32 partition column must be accepted");
    }

    #[test]
    fn test_validate_time_partition_format_mismatch_names_partition_keys() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("ts".to_string())
            .time_format(TimeFormat::ISO8601)
            .time_partition_column("day".to_string())
            .time_partition_format(TimeFormat::UnixSeconds);
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Utf8, false),
            Field::new("day", DataType::Date32, false),
        ]));
        let err = refresh
            .validate_time_format("events", &schema)
            .expect_err("unix_seconds on a Date32 partition column is incompatible");
        let message = err.to_string();
        assert_eq!(
            message,
            time_format_mismatch_message(
                "events",
                "day",
                Some(TimeFormat::UnixSeconds),
                &DataType::Date32,
                TIME_PARTITION_FORMAT_KEYS,
            )
        );
        assert!(
            message.contains("Set `time_partition_format` to `date`"),
            "{message}"
        );
        assert!(
            !message.contains("Set `time_format` to `date`"),
            "{message}"
        );
        assert!(
            message.contains("`time_partition_column` 'day'"),
            "{message}"
        );
    }

    /// A Spicepod that sets no `time_format` is not told it configured the default.
    #[test]
    fn test_validate_time_column_without_time_format_says_it_defaulted() {
        let refresh = Refresh::new(RefreshMode::Append).time_column("ts".to_string());
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        )]));
        let err = refresh
            .validate_time_format("events", &schema)
            .expect_err("the default `timestamp` format does not match a timestamptz column");
        assert_eq!(
            err.to_string(),
            "`time_column` 'ts' in dataset 'events' has data type 'Timestamp(µs, \"UTC\")', but `time_format` is not set, so it defaults to 'timestamp'. Set `time_format` to `timestamptz`. See: https://spiceai.org/docs/reference/spicepod/datasets#time_format"
        );
    }

    #[test]
    fn test_time_format_mismatch_fix_does_not_recommend_removal_for_date_or_timestamptz() {
        assert_eq!(
            time_format_mismatch_fix(&DataType::Date32, "time_format"),
            "Set `time_format` to `date`."
        );
        assert_eq!(
            time_format_mismatch_fix(
                &DataType::Timestamp(TimeUnit::Second, Some("+00:00".into())),
                "time_format"
            ),
            "Set `time_format` to `timestamptz`."
        );
        assert_eq!(
            time_format_mismatch_fix(&DataType::Timestamp(TimeUnit::Second, None), "time_format"),
            "Set `time_format` to `timestamp`, or remove `time_format` if the column is already a timestamp."
        );
    }

    #[tokio::test]
    async fn test_startup_next_refresh() {
        struct TestCase {
            description: &'static str,
            refresh_mode: RefreshMode,
            refresh_on_startup: RefreshOnStartup,
            checkpoint: Option<Arc<dyn DatasetCheckpointer>>,
            check_interval: Option<Duration>,
            assert_fn: Box<dyn Fn(NextRefresh) -> bool>,
        }

        let now = SystemTime::now();
        let checkpoint = MockCheckpointer::new_arc(true, Some(now));
        let non_existing_checkpoint = MockCheckpointer::new_arc(false, None);

        let test_cases = vec![
            TestCase {
                description: "No checkpoint, Full mode should refresh immediately",
                refresh_mode: RefreshMode::Full,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: None,
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "No checkpoint, Append mode should refresh immediately",
                refresh_mode: RefreshMode::Append,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: None,
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "No checkpoint, Changes mode should refresh immediately",
                refresh_mode: RefreshMode::Changes,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: None,
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "No checkpoint, Disabled mode should be disabled",
                refresh_mode: RefreshMode::Disabled,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: None,
                check_interval: None,
                assert_fn: Box::new(|result| matches!(result, NextRefresh::Disabled)),
            },
            TestCase {
                description: "Checkpoint exists, Append mode should refresh immediately",
                refresh_mode: RefreshMode::Append,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: Some(Arc::clone(&checkpoint)),
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "Checkpoint exists, Changes mode should refresh immediately",
                refresh_mode: RefreshMode::Changes,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: Some(Arc::clone(&checkpoint)),
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "Checkpoint exists, Disabled mode should be disabled",
                refresh_mode: RefreshMode::Disabled,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: Some(Arc::clone(&checkpoint)),
                check_interval: None,
                assert_fn: Box::new(|result| matches!(result, NextRefresh::Disabled)),
            },
            TestCase {
                description: "Checkpoint exists, Full mode with no check interval should be disabled",
                refresh_mode: RefreshMode::Full,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: Some(Arc::clone(&checkpoint)),
                check_interval: None,
                assert_fn: Box::new(|result| matches!(result, NextRefresh::Disabled)),
            },
            TestCase {
                description: "Checkpoint exists, Full mode with check interval should wait appropriate time",
                refresh_mode: RefreshMode::Full,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: Some(Arc::clone(&checkpoint)),
                check_interval: Some(Duration::from_mins(1)),
                assert_fn: Box::new(|result| {
                    if let NextRefresh::WaitFor(duration) = result {
                        duration <= Duration::from_mins(1) && duration > Duration::ZERO
                    } else {
                        false
                    }
                }),
            },
            TestCase {
                description: "Non-existent checkpoint, Full mode should refresh immediately",
                refresh_mode: RefreshMode::Full,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: Some(non_existing_checkpoint),
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "Checkpoint exists, Full mode with RefreshOnStartup::Always should refresh immediately",
                refresh_mode: RefreshMode::Full,
                refresh_on_startup: RefreshOnStartup::Always,
                checkpoint: Some(Arc::clone(&checkpoint)),
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "No checkpoint, Full mode with RefreshOnStartup::Always should refresh immediately",
                refresh_mode: RefreshMode::Full,
                refresh_on_startup: RefreshOnStartup::Always,
                checkpoint: None,
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "Checkpoint exists, Full mode with check interval and RefreshOnStartup::Always should refresh immediately",
                refresh_mode: RefreshMode::Full,
                refresh_on_startup: RefreshOnStartup::Always,
                checkpoint: Some(checkpoint),
                check_interval: Some(Duration::from_mins(1)),
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "Caching mode with RefreshOnStartup::Always and no check_interval should refresh immediately",
                refresh_mode: RefreshMode::Caching,
                refresh_on_startup: RefreshOnStartup::Always,
                checkpoint: None,
                check_interval: None,
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "Caching mode with RefreshOnStartup::Always and check_interval should refresh immediately",
                refresh_mode: RefreshMode::Caching,
                refresh_on_startup: RefreshOnStartup::Always,
                checkpoint: None,
                check_interval: Some(Duration::from_mins(15)),
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration.is_zero()),
                ),
            },
            TestCase {
                description: "Caching mode with RefreshOnStartup::Auto and check_interval should wait check_interval",
                refresh_mode: RefreshMode::Caching,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: None,
                check_interval: Some(Duration::from_mins(15)),
                assert_fn: Box::new(
                    |result| matches!(result, NextRefresh::WaitFor(duration) if duration == Duration::from_mins(15)),
                ),
            },
            TestCase {
                description: "Caching mode with RefreshOnStartup::Auto and no check_interval should be disabled",
                refresh_mode: RefreshMode::Caching,
                refresh_on_startup: RefreshOnStartup::Auto,
                checkpoint: None,
                check_interval: None,
                assert_fn: Box::new(|result| matches!(result, NextRefresh::Disabled)),
            },
        ];

        for case in test_cases {
            let mut refresh = Refresh::new(case.refresh_mode);
            if let Some(check_interval) = case.check_interval {
                refresh = refresh.check_interval(check_interval);
            }

            let result = refresh
                .startup_next_refresh(case.refresh_on_startup, case.checkpoint)
                .await;

            assert!(
                (case.assert_fn)(result),
                "Test case failed: {}",
                case.description
            );
        }
    }

    #[tokio::test]
    async fn test_startup_next_refresh_sql_change_detection() {
        let now = SystemTime::now();

        // Build a simple RefreshSQL using RefreshSQL::new
        let table_ref = TableReference::bare("test_table");
        let refresh_sql = RefreshSQL::new(table_ref.clone(), RefreshSQLColumns::All, vec![], None);

        // Case 1: stored refresh_sql matches current → no forced refresh (should wait or be disabled)
        let stored_sql = refresh_sql.to_sql();
        let checkpoint_matching =
            MockCheckpointer::new_arc_with_refresh_sql(true, Some(now), Some(stored_sql.clone()));
        let mut refresh_with_matching_sql = Refresh::new(RefreshMode::Full);
        refresh_with_matching_sql = refresh_with_matching_sql.refresh_sql(refresh_sql.clone());
        let result = refresh_with_matching_sql
            .startup_next_refresh(RefreshOnStartup::Auto, Some(checkpoint_matching))
            .await;
        assert!(
            matches!(result, NextRefresh::Disabled),
            "When stored refresh_sql matches current, should not force immediate refresh; got {result:?}"
        );

        // Case 2: stored refresh_sql differs from current → forced refresh
        let checkpoint_different = MockCheckpointer::new_arc_with_refresh_sql(
            true,
            Some(now),
            Some("SELECT * FROM other_table".to_string()),
        );
        let mut refresh_with_changed_sql = Refresh::new(RefreshMode::Full);
        refresh_with_changed_sql = refresh_with_changed_sql.refresh_sql(refresh_sql.clone());
        let result = refresh_with_changed_sql
            .startup_next_refresh(RefreshOnStartup::Auto, Some(checkpoint_different))
            .await;
        assert!(
            matches!(result, NextRefresh::WaitFor(d) if d.is_zero()),
            "When stored refresh_sql differs from current, should trigger immediate refresh; got {result:?}"
        );

        // Case 3: stored refresh_sql is Some, current is None → forced refresh
        let checkpoint_had_sql =
            MockCheckpointer::new_arc_with_refresh_sql(true, Some(now), Some(stored_sql));
        let refresh_no_sql = Refresh::new(RefreshMode::Full);
        let result = refresh_no_sql
            .startup_next_refresh(RefreshOnStartup::Auto, Some(checkpoint_had_sql))
            .await;
        assert!(
            matches!(result, NextRefresh::WaitFor(d) if d.is_zero()),
            "When stored refresh_sql is Some but current is None, should trigger immediate refresh; got {result:?}"
        );

        // Case 4: stored refresh_sql is None, current is Some → forced refresh
        let checkpoint_no_sql = MockCheckpointer::new_arc_with_refresh_sql(true, Some(now), None);
        let mut refresh_with_sql = Refresh::new(RefreshMode::Full);
        refresh_with_sql = refresh_with_sql.refresh_sql(refresh_sql);
        let result = refresh_with_sql
            .startup_next_refresh(RefreshOnStartup::Auto, Some(checkpoint_no_sql))
            .await;
        assert!(
            matches!(result, NextRefresh::WaitFor(d) if d.is_zero()),
            "When stored refresh_sql is None but current is Some, should trigger immediate refresh; got {result:?}"
        );
    }

    #[tokio::test]
    async fn test_startup_next_refresh_wait_time() {
        struct TestCase {
            description: &'static str,
            last_checkpoint_time: SystemTime,
            check_interval: Duration,
            expected_wait_time: Duration,
        }

        let now = SystemTime::now();
        let test_cases = vec![
            TestCase {
                description: "Checkpoint just happened, should wait full interval",
                last_checkpoint_time: now,
                check_interval: Duration::from_mins(1),
                expected_wait_time: Duration::from_mins(1),
            },
            TestCase {
                description: "Checkpoint happened 30 seconds ago, should wait 30 seconds",
                last_checkpoint_time: now - Duration::from_secs(30),
                check_interval: Duration::from_mins(1),
                expected_wait_time: Duration::from_secs(30),
            },
            TestCase {
                description: "Checkpoint happened 45 seconds ago, should wait 15 seconds",
                last_checkpoint_time: now - Duration::from_secs(45),
                check_interval: Duration::from_mins(1),
                expected_wait_time: Duration::from_secs(15),
            },
            TestCase {
                description: "Checkpoint happened 59 seconds ago, should wait 1 second",
                last_checkpoint_time: now - Duration::from_secs(59),
                check_interval: Duration::from_mins(1),
                expected_wait_time: Duration::from_secs(1),
            },
            TestCase {
                description: "Checkpoint happened more than interval ago, should refresh immediately",
                last_checkpoint_time: now - Duration::from_secs(61),
                check_interval: Duration::from_mins(1),
                expected_wait_time: Duration::ZERO,
            },
        ];

        for case in test_cases {
            let checkpoint = MockCheckpointer::new_arc(true, Some(case.last_checkpoint_time));
            let refresh = Refresh::new(RefreshMode::Full).check_interval(case.check_interval);

            let result = refresh
                .startup_next_refresh(RefreshOnStartup::Auto, Some(Arc::clone(&checkpoint)))
                .await;

            match result {
                NextRefresh::WaitFor(duration) => {
                    // Allow for a small margin of error due to test execution time
                    let margin = Duration::from_millis(100);
                    let min_expected = case.expected_wait_time.saturating_sub(margin);
                    let max_expected = case.expected_wait_time + margin;
                    assert!(
                        duration >= min_expected && duration <= max_expected,
                        "Test case failed: {}. Expected wait time between {:?} and {:?}, got {:?}",
                        case.description,
                        min_expected,
                        max_expected,
                        duration
                    );
                }
                NextRefresh::Disabled => {
                    assert!(
                        case.expected_wait_time.is_zero(),
                        "Test case failed: {}. Expected wait time of {:?}, got Disabled",
                        case.description,
                        case.expected_wait_time
                    );
                }
            }
        }
    }
}
